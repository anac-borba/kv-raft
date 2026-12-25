package main

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/anac-borba/kv-raft/kv"
	"github.com/anac-borba/kv-raft/raft"
)

type transporteHTTP struct {
	endereco func(int) string
	cliente  *http.Client
	segredo  string
}

const (
	cabecalhoSegredo = "X-Cluster-Segredo"
	maxValor         = 1 << 20
	maxAnexar        = 32 << 20
	maxFoto          = 256 << 20
)

func soDoCluster(segredo string, h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if segredo != "" && subtle.ConstantTimeCompare([]byte(r.Header.Get(cabecalhoSegredo)), []byte(segredo)) != 1 {
			http.Error(w, "não autorizado", http.StatusUnauthorized)
			return
		}
		h(w, r)
	}
}

func (t *transporteHTTP) chamar(para int, rota string, prazo time.Duration, pedido, resposta any) error {
	base := t.endereco(para)
	if base == "" {
		return errors.New("par desconhecido")
	}
	b, _ := json.Marshal(pedido)
	ctx, cancelar := context.WithTimeout(context.Background(), prazo)
	defer cancelar()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+rota, bytes.NewReader(b))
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
	err = t.chamar(para, "/raft/voto", 500*time.Millisecond, p, &r)
	return
}

func (t *transporteHTTP) Anexar(para int, p raft.PedidoAnexar) (r raft.RespostaAnexar, err error) {
	err = t.chamar(para, "/raft/anexar", 2*time.Second, p, &r)
	return
}

func (t *transporteHTTP) InstalarFoto(para int, p raft.PedidoFoto) (r raft.RespostaFoto, err error) {
	err = t.chamar(para, "/raft/foto", 30*time.Second, p, &r)
	return
}

type opcoes struct {
	id      int
	url     string
	pares   map[int]string
	entrar  bool
	dados   string
	segredo string
}

type servidor struct {
	op   opcoes
	no   *raft.No
	loja *kv.Loja
}

func novoServidor(op opcoes) (*servidor, error) {
	s := &servidor{op: op, loja: kv.NovaLoja()}
	enderecos := map[int]string{op.id: op.url}
	var pares []int
	for id, u := range op.pares {
		enderecos[id] = u
		pares = append(pares, id)
	}
	t := &transporteHTTP{endereco: func(id int) string { return s.no.Endereco(id) }, cliente: &http.Client{}, segredo: op.segredo}
	cfg := raft.ConfigPadrao()
	cfg.Entrar, cfg.Enderecos = op.entrar, enderecos
	base := filepath.Join(op.dados, fmt.Sprintf("no%d", op.id))
	armazem := &raft.ArmazemWAL{Caminho: base + ".wal"}
	if err := armazem.MigrarDe(&raft.ArmazemArquivo{Caminho: base + ".json"}); err != nil {
		return nil, fmt.Errorf("ao converter %s.json: %w", base, err)
	}
	no, err := raft.Novo(op.id, pares, t, armazem, s.loja.Aplicar, cfg)
	if err != nil {
		return nil, err
	}
	s.no = no
	s.loja.Conectar(no)
	s.loja.LimiteLog = 1000
	no.AoRestaurar(s.loja.Restaurar)
	no.AoMudar(func(e raft.Evento) { log.Printf("nó %d agora é %s no termo %d", e.No, e.Papel, e.Termo) })
	return s, nil
}

func ler[P, R any](limite int64, tratar func(P) R) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var p P
		if json.NewDecoder(io.LimitReader(r.Body, limite)).Decode(&p) != nil {
			http.Error(w, "pedido inválido", http.StatusBadRequest)
			return
		}
		responder(w, tratar(p))
	}
}

func responder(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(v)
}

func (s *servidor) rotas() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /raft/voto", soDoCluster(s.op.segredo, ler(1<<16, s.no.TratarPedidoVoto)))
	mux.HandleFunc("POST /raft/anexar", soDoCluster(s.op.segredo, ler(maxAnexar, s.no.TratarAnexar)))
	mux.HandleFunc("POST /raft/foto", soDoCluster(s.op.segredo, ler(maxFoto, s.no.TratarInstalarFoto)))
	mux.HandleFunc("GET /saude", s.saude)
	mux.HandleFunc("GET /estado", func(w http.ResponseWriter, r *http.Request) { responder(w, s.no.Situacao()) })
	mux.HandleFunc("GET /membros", func(w http.ResponseWriter, r *http.Request) { responder(w, s.membros()) })
	mux.HandleFunc("POST /membros", s.administrar(s.adicionar))
	mux.HandleFunc("DELETE /membros/{id}", s.administrar(s.remover))
	mux.HandleFunc("/kv/{chave}", s.chave)
	return mux
}

func (s *servidor) saude(w http.ResponseWriter, r *http.Request) {
	st := s.no.Situacao()
	w.Header().Set("Content-Type", "application/json")
	if st.Parado || st.Lider < 1 {
		w.WriteHeader(http.StatusServiceUnavailable)
	}
	json.NewEncoder(w).Encode(map[string]any{"pronto": !st.Parado && st.Lider >= 1, "papel": st.Papel, "lider": st.Lider, "atraso": st.Commit - st.Aplicado})
}

type membro struct {
	ID    int    `json:"id"`
	URL   string `json:"url"`
	Lider bool   `json:"lider"`
}

func (s *servidor) membros() []membro {
	st := s.no.Situacao()
	l := make([]membro, 0, len(st.Membros))
	for _, id := range st.Membros {
		l = append(l, membro{ID: id, URL: s.no.Endereco(id), Lider: id == st.Lider})
	}
	return l
}

func (s *servidor) administrar(h http.HandlerFunc) http.HandlerFunc {
	if s.op.segredo == "" {
		return func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "defina KVRAFT_SEGREDO para mudar os membros do cluster", http.StatusForbidden)
		}
	}
	return soDoCluster(s.op.segredo, h)
}

func (s *servidor) irAoLider(w http.ResponseWriter, r *http.Request) {
	if l := s.no.Situacao().Lider; l > 0 && l != s.op.id {
		if u := s.no.Endereco(l); u != "" {
			http.Redirect(w, r, u+r.URL.EscapedPath(), http.StatusTemporaryRedirect)
			return
		}
	}
	http.Error(w, "sem líder no momento, tente de novo", http.StatusServiceUnavailable)
}

func (s *servidor) adicionar(w http.ResponseWriter, r *http.Request) {
	var m membro
	if json.NewDecoder(io.LimitReader(r.Body, 1<<16)).Decode(&m) != nil || m.ID < 1 {
		http.Error(w, "envie {\"id\": 4, \"url\": \"http://...\"}", http.StatusBadRequest)
		return
	}
	base, err := lerURL(m.URL)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	s.mudar(w, r, func() (uint64, error) { return s.no.AdicionarMembro(m.ID, base) })
}

func (s *servidor) remover(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.Atoi(r.PathValue("id"))
	if err != nil || id < 1 {
		http.Error(w, "identificador inválido", http.StatusBadRequest)
		return
	}
	s.mudar(w, r, func() (uint64, error) { return s.no.MudarMembros(0, id) })
}

func (s *servidor) mudar(w http.ResponseWriter, r *http.Request, propor func() (uint64, error)) {
	if s.no.Situacao().Papel != raft.Lider.String() {
		s.irAoLider(w, r)
		return
	}
	idx, err := propor()
	if err != nil {
		http.Error(w, err.Error(), http.StatusConflict)
		return
	}
	termo := s.no.Situacao().Termo
	for fim := time.Now().Add(5 * time.Second); time.Now().Before(fim); time.Sleep(10 * time.Millisecond) {
		st := s.no.Situacao()
		if st.Termo != termo {
			break
		}
		if st.Commit >= idx {
			responder(w, s.membros())
			return
		}
	}
	http.Error(w, "mudança enviada, mas ainda não confirmada; confira em GET /membros", http.StatusGatewayTimeout)
}

func (s *servidor) chave(w http.ResponseWriter, r *http.Request) {
	c := kv.Comando{Chave: r.PathValue("chave")}
	if !utf8.ValidString(c.Chave) {
		http.Error(w, "a chave precisa ser texto UTF-8", http.StatusBadRequest)
		return
	}
	switch r.Method {
	case http.MethodGet:
		c.Op = "get"
	case http.MethodDelete:
		c.Op = "del"
	case http.MethodPut:
		b, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxValor))
		if grande := new(http.MaxBytesError); errors.As(err, &grande) {
			http.Error(w, "o valor passa do limite de 1 MB", http.StatusRequestEntityTooLarge)
			return
		}
		if err != nil {
			http.Error(w, "o envio foi interrompido; nada foi gravado", http.StatusBadRequest)
			return
		}
		c.Op, c.Valor = "put", string(b)
	default:
		http.Error(w, "método não suportado", http.StatusMethodNotAllowed)
		return
	}
	res, err := s.loja.Executar(c, 3*time.Second)
	if errors.Is(err, kv.ErrNaoLider) {
		s.irAoLider(w, r)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	if c.Op == "get" && !res.Existe {
		http.Error(w, "chave não encontrada", http.StatusNotFound)
		return
	}
	io.WriteString(w, res.Valor)
}

func lerURL(t string) (string, error) {
	u, err := url.Parse(strings.TrimRight(strings.TrimSpace(t), "/"))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return "", fmt.Errorf("endereço inválido: %q (use http://maquina:porta)", t)
	}
	return u.String(), nil
}

func lerPares(txt string) (map[int]string, error) {
	pares := map[int]string{}
	for _, p := range strings.Split(txt, ",") {
		if p = strings.TrimSpace(p); p == "" {
			continue
		}
		id, end, ok := strings.Cut(p, "=")
		n, err := strconv.Atoi(id)
		if err != nil || !ok {
			return nil, fmt.Errorf("par inválido: %q", p)
		}
		if pares[n], err = lerURL(end); err != nil {
			return nil, err
		}
	}
	return pares, nil
}

func main() {
	id := flag.Int("id", 1, "identificador deste nó (inteiro a partir de 1)")
	addr := flag.String("addr", ":8001", "endereço em que este nó ouve")
	publico := flag.String("url", "", "endereço que os outros nós usam para chegar aqui (padrão: http://localhost + porta)")
	paresTxt := flag.String("pares", "", "outros nós: id=url separados por vírgula")
	entrar := flag.Bool("entrar", false, "começa vazio e espera ser adicionado a um cluster que já existe")
	dados := flag.String("dados", "dados", "pasta onde o estado durável é gravado")
	flag.Parse()

	pares, err := lerPares(*paresTxt)
	if err != nil {
		log.Fatal(err)
	}
	if *entrar && len(pares) > 0 {
		log.Fatal("use -entrar sem -pares: o nó novo recebe a lista do líder")
	}
	if *publico == "" {
		_, porta, err := net.SplitHostPort(*addr)
		if err != nil {
			log.Fatal(err)
		}
		*publico = "http://localhost:" + porta
	}
	base, err := lerURL(*publico)
	if err != nil {
		log.Fatal(err)
	}
	segredo := os.Getenv("KVRAFT_SEGREDO")
	if segredo == "" {
		log.Print("aviso: KVRAFT_SEGREDO não definido; as mensagens entre nós não são verificadas e os membros não podem mudar")
	}
	s, err := novoServidor(opcoes{id: *id, url: base, pares: pares, entrar: *entrar, dados: *dados, segredo: segredo})
	if err != nil {
		log.Fatal(err)
	}
	s.no.AoFalhar(func(err error) { log.Fatalf("não consegui gravar em disco, parando o nó: %v", err) })
	h := &http.Server{Addr: *addr, Handler: s.rotas(), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 2 * time.Minute, MaxHeaderBytes: 1 << 16}
	sinal, soltar := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer soltar()
	fim := make(chan struct{})
	go func() {
		defer close(fim)
		<-sinal.Done()
		log.Print("desligando")
		ctx, cancelar := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelar()
		h.Shutdown(ctx)
		s.no.Parar()
	}()
	s.no.Iniciar()
	log.Printf("nó %d ouvindo em %s", *id, *addr)
	if err := h.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
	<-fim
}
