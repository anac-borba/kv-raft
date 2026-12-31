// O roteador recebe os pedidos de chave e manda cada um ao grupo que cuida dela.
package main

import (
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/anac-borba/kv-raft/grupos"
	"github.com/anac-borba/kv-raft/kv"
)

const (
	maxValor     = 1 << 20
	maxTransacao = 4 << 20
)

func lerURLs(txt string) ([]string, error) {
	var l []string
	for _, u := range strings.Split(txt, ",") {
		if u = strings.TrimRight(strings.TrimSpace(u), "/"); !strings.HasPrefix(u, "http://") && !strings.HasPrefix(u, "https://") {
			return nil, fmt.Errorf("endereço inválido: %q", u)
		}
		l = append(l, u)
	}
	return l, nil
}

func lerGrupos(txt string, novo func([]string) grupos.Grupo) (map[int]grupos.Grupo, error) {
	r := map[int]grupos.Grupo{}
	for _, parte := range strings.Split(txt, ";") {
		id, urls, _ := strings.Cut(strings.TrimSpace(parte), "=")
		n, err := strconv.Atoi(id)
		if err != nil || n < 1 || r[n] != nil {
			return nil, fmt.Errorf("grupo inválido ou repetido: %q (use 1=url,url;2=url,url)", parte)
		}
		l, err := lerURLs(urls)
		if err != nil {
			return nil, err
		}
		r[n] = novo(l)
	}
	return r, nil
}

func cliente(pasta string) (*http.Client, error) {
	t := &http.Transport{MaxIdleConnsPerHost: 32, IdleConnTimeout: 90 * time.Second}
	if pasta != "" {
		par, err := tls.LoadX509KeyPair(filepath.Join(pasta, "admin.crt"), filepath.Join(pasta, "admin.key"))
		if err != nil {
			return nil, err
		}
		ca, err := os.ReadFile(filepath.Join(pasta, "ca.crt"))
		if err != nil {
			return nil, err
		}
		raizes := x509.NewCertPool()
		if !raizes.AppendCertsFromPEM(ca) {
			return nil, errors.New("ca.crt não é um certificado")
		}
		t.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{par}, RootCAs: raizes}
	}
	return &http.Client{Transport: t, Timeout: 8 * time.Second}, nil
}

func rotas(d *grupos.Distribuidor, segredo string) http.Handler {
	mux := http.NewServeMux()
	falhou := func(w http.ResponseWriter, err error) { http.Error(w, err.Error(), http.StatusServiceUnavailable) }
	mapa := func(w http.ResponseWriter) {
		m, err := d.Mapa()
		if err != nil {
			falhou(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(m)
	}
	administrar := func(h http.HandlerFunc) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if segredo == "" || subtle.ConstantTimeCompare([]byte(r.Header.Get("X-Cluster-Segredo")), []byte(segredo)) != 1 {
				http.Error(w, "este pedido precisa do segredo do cluster", http.StatusForbidden)
				return
			}
			h(w, r)
		}
	}
	mux.HandleFunc("GET /mapa", func(w http.ResponseWriter, r *http.Request) { mapa(w) })
	mux.HandleFunc("POST /iniciar/{dono}", administrar(func(w http.ResponseWriter, r *http.Request) {
		dono, _ := strconv.Atoi(r.PathValue("dono"))
		if err := d.Iniciar(dono); err != nil {
			falhou(w, err)
			return
		}
		mapa(w)
	}))
	mux.HandleFunc("POST /mover/{faixa}/{para}", administrar(func(w http.ResponseWriter, r *http.Request) {
		faixa, err1 := strconv.Atoi(r.PathValue("faixa"))
		para, err2 := strconv.Atoi(r.PathValue("para"))
		if err1 != nil || err2 != nil {
			http.Error(w, "use /mover/faixa/grupo", http.StatusBadRequest)
			return
		}
		if err := d.Mover(faixa, para); err != nil {
			falhou(w, err)
			return
		}
		mapa(w)
	}))
	mux.HandleFunc("POST /equilibrar", administrar(func(w http.ResponseWriter, r *http.Request) {
		if _, err := d.Equilibrar(); err != nil {
			falhou(w, err)
			return
		}
		mapa(w)
	}))
	mux.HandleFunc("/kv/{chave}", func(w http.ResponseWriter, r *http.Request) {
		ops := map[string]string{http.MethodGet: "get", http.MethodPut: "put", http.MethodDelete: "del"}
		c := kv.Comando{Op: ops[r.Method], Chave: r.PathValue("chave")}
		if c.Op == "" {
			http.Error(w, "método não suportado", http.StatusMethodNotAllowed)
			return
		}
		if !utf8.ValidString(c.Chave) {
			http.Error(w, "a chave precisa ser texto UTF-8", http.StatusBadRequest)
			return
		}
		if c.Op == "put" {
			b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxValor))
			if grande := new(http.MaxBytesError); errors.As(err, &grande) {
				http.Error(w, "o valor passa do limite de 1 MB", http.StatusRequestEntityTooLarge)
				return
			}
			if err != nil {
				http.Error(w, "o envio foi interrompido; nada foi gravado", http.StatusBadRequest)
				return
			}
			c.Valor = string(b)
			if c.Prazo, err = kv.PrazoDoPedido(r.URL.Query()); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
		}
		res, err := d.Executar(c, 5*time.Second)
		if err != nil {
			falhou(w, err)
			return
		}
		if c.Op == "get" && !res.Existe {
			http.Error(w, "chave não encontrada", http.StatusNotFound)
			return
		}
		io.WriteString(w, res.Valor)
	})
	mux.HandleFunc("GET /kv", func(w http.ResponseWriter, r *http.Request) {
		de, ate, limite, err := kv.TrechoDoPedido(r.URL.Query())
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		p, err := d.Listar(de, ate, limite, 5*time.Second)
		if err != nil {
			falhou(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(p)
	})
	mux.HandleFunc("POST /transacao", func(w http.ResponseWriter, r *http.Request) {
		var p struct {
			Se      map[string]*string `json:"se"`
			Escreve map[string]*string `json:"escreve"`
		}
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxTransacao))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&p); err != nil || len(p.Escreve) == 0 {
			http.Error(w, `envie {"se": {"a": "1"}, "escreve": {"a": "0", "b": "1"}}; null é a falta da chave`, http.StatusBadRequest)
			return
		}
		foi, err := d.Tentar(celulas(p.Se), celulas(p.Escreve), 5*time.Second)
		if err != nil {
			falhou(w, err)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if !foi {
			w.WriteHeader(http.StatusConflict)
		}
		json.NewEncoder(w).Encode(map[string]bool{"feita": foi})
	})
	return mux
}

func celulas(m map[string]*string) map[string]kv.Celula {
	r := map[string]kv.Celula{}
	for k, v := range m {
		if v == nil {
			r[k] = kv.Celula{}
		} else {
			r[k] = kv.Celula{Valor: *v, Existe: true}
		}
	}
	return r
}

func main() {
	addr := flag.String("addr", ":8000", "endereço em que o roteador ouve")
	registro := flag.String("registro", "", "nós do cluster que guarda o mapa das faixas: url,url,url")
	gruposTxt := flag.String("grupos", "", "clusters de dados: 1=url,url,url;2=url,url,url")
	certs := flag.String("certs", "", "pasta com ca.crt, admin.crt e admin.key, se os nós usam TLS")
	flag.Parse()
	segredo := os.Getenv("KVRAFT_SEGREDO")
	h, err := cliente(*certs)
	if err != nil {
		log.Fatal(err)
	}
	novo := func(urls []string) grupos.Grupo { return &grupos.Remoto{URLs: urls, Segredo: segredo, HTTP: h} }
	urls, err := lerURLs(*registro)
	if err != nil {
		log.Fatal("-registro: ", err)
	}
	gs, err := lerGrupos(*gruposTxt, novo)
	if err != nil {
		log.Fatal("-grupos: ", err)
	}
	s := &http.Server{Addr: *addr, Handler: rotas(grupos.Novo(novo(urls), gs), segredo), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 2 * time.Minute, MaxHeaderBytes: 1 << 16}
	log.Printf("roteador ouvindo em %s, com %d grupos", *addr, len(gs))
	log.Fatal(s.ListenAndServe())
}
