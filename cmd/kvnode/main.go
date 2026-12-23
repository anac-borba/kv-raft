// kvnode roda um nó do banco chave-valor como processo próprio, falando Raft por HTTP.
//
//	go run ./cmd/kvnode -id 1 -addr :8001 -pares 2=http://localhost:8002,3=http://localhost:8003
package main

import (
	"bytes"
	"crypto/subtle"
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

	"github.com/anac-borba/kv-raft/kv"
	"github.com/anac-borba/kv-raft/raft"
)

type transporteHTTP struct {
	enderecos map[int]string
	cliente   *http.Client
	segredo   string // compartilhado entre os nós; vazio desliga a verificação
}

const cabecalhoSegredo = "X-Cluster-Segredo"

// soDoCluster recusa mensagens Raft de quem não conhece o segredo do cluster.
// Sem isso, qualquer máquina na rede poderia pedir votos ou anexar entradas falsas.
func soDoCluster(segredo string, h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if segredo != "" && subtle.ConstantTimeCompare([]byte(r.Header.Get(cabecalhoSegredo)), []byte(segredo)) != 1 {
			http.Error(w, "não autorizado", http.StatusUnauthorized)
			return
		}
		h(w, r)
	}
}

func (t *transporteHTTP) chamar(para int, rota string, pedido, resposta any) error {
	base, ok := t.enderecos[para]
	if !ok {
		return errors.New("par desconhecido")
	}
	b, _ := json.Marshal(pedido)
	req, err := http.NewRequest(http.MethodPost, base+rota, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if t.segredo != "" {
		req.Header.Set(cabecalhoSegredo, t.segredo)
	}
	r, err := t.cliente.Do(req)
	if err != nil {
		return err
	}
	defer r.Body.Close()
	if r.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", r.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(r.Body, 8<<20)).Decode(resposta)
}

func (t *transporteHTTP) PedirVoto(para int, p raft.PedidoVoto) (r raft.RespostaVoto, err error) {
	err = t.chamar(para, "/raft/voto", p, &r)
	return
}

func (t *transporteHTTP) Anexar(para int, p raft.PedidoAnexar) (r raft.RespostaAnexar, err error) {
	err = t.chamar(para, "/raft/anexar", p, &r)
	return
}

func (t *transporteHTTP) InstalarFoto(para int, p raft.PedidoFoto) (r raft.RespostaFoto, err error) {
	err = t.chamar(para, "/raft/foto", p, &r)
	return
}

func main() {
	id := flag.Int("id", 1, "identificador deste nó (inteiro a partir de 1)")
	addr := flag.String("addr", ":8001", "endereço HTTP deste nó")
	paresTxt := flag.String("pares", "", "outros nós: id=url separados por vírgula")
	dados := flag.String("dados", "dados", "pasta onde o estado durável é gravado")
	flag.Parse()

	enderecos := map[int]string{}
	var pares []int
	for _, p := range strings.Split(*paresTxt, ",") {
		if p = strings.TrimSpace(p); p == "" {
			continue
		}
		partes := strings.SplitN(p, "=", 2)
		pid, err := strconv.Atoi(partes[0])
		if err != nil || len(partes) != 2 {
			log.Fatalf("par inválido: %q", p)
		}
		enderecos[pid] = strings.TrimRight(partes[1], "/")
		pares = append(pares, pid)
	}

	loja := kv.NovaLoja()
	armazem := &raft.ArmazemArquivo{Caminho: filepath.Join(*dados, fmt.Sprintf("no%d.json", *id))}
	segredo := os.Getenv("KVRAFT_SEGREDO")
	if segredo == "" {
		log.Print("aviso: KVRAFT_SEGREDO não definido; as mensagens entre nós não são verificadas")
	}
	t := &transporteHTTP{enderecos: enderecos, cliente: &http.Client{Timeout: 500 * time.Millisecond}, segredo: segredo}
	no, err := raft.Novo(*id, pares, t, armazem, loja.Aplicar, raft.ConfigPadrao())
	if err != nil {
		log.Fatal(err)
	}
	loja.Conectar(no)
	loja.LimiteLog = 1000
	no.AoRestaurar(loja.Restaurar)
	no.AoMudar(func(e raft.Evento) { log.Printf("nó %d agora é %s no termo %d", e.No, e.Papel, e.Termo) })
	no.Iniciar()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /raft/voto", soDoCluster(segredo, func(w http.ResponseWriter, r *http.Request) {
		var p raft.PedidoVoto
		if json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&p) != nil {
			http.Error(w, "pedido inválido", 400)
			return
		}
		json.NewEncoder(w).Encode(no.TratarPedidoVoto(p))
	}))
	mux.HandleFunc("POST /raft/anexar", soDoCluster(segredo, func(w http.ResponseWriter, r *http.Request) {
		var p raft.PedidoAnexar
		if json.NewDecoder(io.LimitReader(r.Body, 8<<20)).Decode(&p) != nil {
			http.Error(w, "pedido inválido", 400)
			return
		}
		json.NewEncoder(w).Encode(no.TratarAnexar(p))
	}))
	mux.HandleFunc("POST /raft/foto", soDoCluster(segredo, func(w http.ResponseWriter, r *http.Request) {
		var p raft.PedidoFoto
		if json.NewDecoder(io.LimitReader(r.Body, 64<<20)).Decode(&p) != nil {
			http.Error(w, "pedido inválido", 400)
			return
		}
		json.NewEncoder(w).Encode(no.TratarInstalarFoto(p))
	}))
	mux.HandleFunc("GET /estado", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(no.Situacao())
	})
	mux.HandleFunc("/kv/{chave}", func(w http.ResponseWriter, r *http.Request) {
		c := kv.Comando{Chave: r.PathValue("chave")}
		switch r.Method {
		case http.MethodGet:
			c.Op = "get"
		case http.MethodDelete:
			c.Op = "del"
		case http.MethodPut:
			b, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
			c.Op, c.Valor = "put", string(b)
		default:
			http.Error(w, "método não suportado", 405)
			return
		}
		res, err := loja.Executar(c, 3*time.Second)
		if errors.Is(err, kv.ErrNaoLider) {
			// Redireciona para o líder, se este nó souber quem é.
			if l := no.Situacao().Lider; l > 0 && enderecos[l] != "" {
				http.Redirect(w, r, enderecos[l]+r.URL.Path, http.StatusTemporaryRedirect)
				return
			}
			http.Error(w, "sem líder no momento, tente de novo", 503)
			return
		}
		if err != nil {
			http.Error(w, err.Error(), 503)
			return
		}
		if c.Op == "get" && !res.Existe {
			http.Error(w, "chave não encontrada", 404)
			return
		}
		io.WriteString(w, res.Valor)
	})
	log.Printf("nó %d ouvindo em %s", *id, *addr)
	log.Fatal(http.ListenAndServe(*addr, mux))
}
