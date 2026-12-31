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
	"maps"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/anac-borba/kv-raft/kv"
	"github.com/anac-borba/kv-raft/raft"
)

type transporteHTTP struct {
	endereco func(int) string
	cliente  func(int) *http.Client
	segredo  string
	medir    *medidas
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

func (t *transporteHTTP) chamar(para int, rota string, prazo time.Duration, pedido, resposta any) (err error) {
	inicio := time.Now()
	defer func() {
		t.medir.entreNos.Observar(time.Since(inicio), strings.TrimPrefix(rota, "/raft/"))
		if err != nil {
			t.medir.falhas.Somar(strconv.Itoa(para))
		}
	}()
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
	r, err := t.cliente(para).Do(req)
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
	id       int
	url      string
	pares    map[int]string
	entrar   bool
	dados    string
	segredo  string
	seg      *seguranca
	mudancas int
	// soIdentificados exige certificado também de quem lê e grava chaves.
	soIdentificados bool
}

type servidor struct {
	op   opcoes
	no   *raft.No
	loja *kv.Loja

	medir    *medidas
	clientes func(int) *http.Client
}

func novoServidor(op opcoes) (*servidor, error) {
	s := &servidor{op: op, loja: kv.NovaLoja(), medir: novasMedidas(), clientes: clientes(op.seg)}
	enderecos := map[int]string{op.id: op.url}
	var pares []int
	for id, u := range op.pares {
		enderecos[id] = u
		pares = append(pares, id)
	}
	t := &transporteHTTP{endereco: func(id int) string { return s.no.Endereco(id) }, cliente: s.clientes, segredo: op.segredo, medir: s.medir}
	cfg := raft.ConfigPadrao()
	cfg.Entrar, cfg.Enderecos = op.entrar, enderecos
	base := filepath.Join(op.dados, fmt.Sprintf("no%d", op.id))
	armazem := &raft.ArmazemWAL{Caminho: base + ".wal"}
	if err := armazem.MigrarDe(&raft.ArmazemArquivo{Caminho: base + ".json"}); err != nil {
		return nil, fmt.Errorf("ao converter %s.json: %w", base, err)
	}
	no, err := raft.Novo(op.id, pares, t, armazemMedido{armazem, s.medir}, s.loja.Aplicar, cfg)
	if err != nil {
		return nil, err
	}
	s.no = no
	s.loja.Conectar(no)
	s.loja.LimiteLog, s.loja.LimiteMudancas = 1000, op.mudancas
	no.AoRestaurar(s.loja.Restaurar)
	no.AoMudar(func(e raft.Evento) { log.Printf("nó %d agora é %s no termo %d", e.No, e.Papel, e.Termo) })
	return s, nil
}

func clientes(seg *seguranca) func(int) *http.Client {
	if seg == nil {
		c := &http.Client{}
		return func(int) *http.Client { return c }
	}
	var mu sync.Mutex
	por := map[int]*http.Client{}
	return func(id int) *http.Client {
		mu.Lock()
		defer mu.Unlock()
		if por[id] == nil {
			por[id] = seg.cliente(id)
		}
		return por[id]
	}
}

// ler decodifica a mensagem e, com certificados, confere que o remetente é o nó que ela diz ser.
func ler[P, R any](seg *seguranca, limite int64, de func(P) int, tratar func(P) R) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var p P
		if json.NewDecoder(io.LimitReader(r.Body, limite)).Decode(&p) != nil {
			http.Error(w, "pedido inválido", http.StatusBadRequest)
			return
		}
		if seg != nil {
			if _, id := seg.quem(r); id != de(p) {
				http.Error(w, "o certificado é de outro nó", http.StatusForbidden)
				return
			}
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
	mux.HandleFunc("POST /raft/voto", s.entreNos(ler(s.op.seg, 1<<16, func(p raft.PedidoVoto) int { return p.Candidato }, s.no.TratarPedidoVoto)))
	mux.HandleFunc("POST /raft/anexar", s.entreNos(ler(s.op.seg, maxAnexar, func(p raft.PedidoAnexar) int { return p.Lider }, s.no.TratarAnexar)))
	mux.HandleFunc("POST /raft/foto", s.entreNos(ler(s.op.seg, maxFoto, func(p raft.PedidoFoto) int { return p.Lider }, s.no.TratarInstalarFoto)))
	mux.HandleFunc("GET /saude", s.saude)
	mux.HandleFunc("GET /estado", func(w http.ResponseWriter, r *http.Request) { responder(w, s.no.Situacao()) })
	mux.HandleFunc("GET /membros", func(w http.ResponseWriter, r *http.Request) { responder(w, s.membros()) })
	mux.HandleFunc("POST /membros", s.administrar(s.adicionar))
	mux.HandleFunc("DELETE /membros/{id}", s.administrar(s.remover))
	mux.HandleFunc("GET /metrics", s.identificado(s.metricas))
	mux.HandleFunc("GET /medidas", s.identificado(func(w http.ResponseWriter, r *http.Request) { responder(w, s.resumo()) }, "no"))
	mux.HandleFunc("GET /painel", s.identificado(pagina))
	mux.HandleFunc("GET /painel.json", s.identificado(s.painel))
	mux.HandleFunc("/kv/{chave}", s.identificado(s.medirPedido(s.chave)))
	mux.HandleFunc("GET /kv", s.identificado(s.medirPedido(s.listar)))
	mux.HandleFunc("GET /mudancas", s.identificado(s.mudancas))
	mux.HandleFunc("GET /retrato", s.identificado(func(w http.ResponseWriter, r *http.Request) { responder(w, s.loja.Retrato()) }))
	mux.HandleFunc("POST /grupo", s.administrar(s.comandoDeGrupo))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Cross-Origin-Resource-Policy", "same-origin")
		mux.ServeHTTP(w, r)
	})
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

func (s *servidor) comPapel(h http.HandlerFunc, papeis ...string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if papel, _ := s.op.seg.quem(r); !slices.Contains(papeis, papel) {
			http.Error(w, "este pedido precisa de um certificado de "+strings.Join(papeis, " ou "), http.StatusForbidden)
			return
		}
		h(w, r)
	}
}

// entreNos recusa antes de ler o corpo, que pode ter centenas de megabytes.
func (s *servidor) entreNos(h http.HandlerFunc) http.HandlerFunc {
	if s.op.seg != nil {
		h = s.comPapel(h, "no")
	}
	return soDoCluster(s.op.segredo, h)
}

func (s *servidor) identificado(h http.HandlerFunc, outros ...string) http.HandlerFunc {
	if s.op.seg == nil || !s.op.soIdentificados {
		return h
	}
	return s.comPapel(h, append(outros, "cliente", "admin")...)
}

func (s *servidor) administrar(h http.HandlerFunc) http.HandlerFunc {
	if s.op.seg != nil {
		return soDoCluster(s.op.segredo, s.comPapel(h, "admin"))
	}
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
			http.Redirect(w, r, u+r.URL.RequestURI(), http.StatusTemporaryRedirect)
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
	if s.op.seg != nil && !strings.HasPrefix(base, "https://") {
		http.Error(w, "este cluster usa certificados; o endereço precisa ser https", http.StatusBadRequest)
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
		if c.Prazo, err = kv.PrazoDoPedido(r.URL.Query()); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
	default:
		http.Error(w, "método não suportado", http.StatusMethodNotAllowed)
		return
	}
	res, err := s.loja.Executar(c, 3*time.Second)
	if ocupada(w, err) {
		return
	}
	if errors.Is(err, kv.ErrNaoLider) {
		s.irAoLider(w, r)
		return
	}
	if errors.Is(err, kv.ErrFora) {
		http.Error(w, err.Error(), http.StatusMisdirectedRequest)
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

func (s *servidor) listar(w http.ResponseWriter, r *http.Request) {
	de, ate, limite, err := kv.TrechoDoPedido(r.URL.Query())
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	p, err := s.loja.Listar(de, ate, limite, 3*time.Second)
	if ocupada(w, err) {
		return
	}
	if errors.Is(err, kv.ErrNaoLider) {
		s.irAoLider(w, r)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	p.Faixas = nil
	responder(w, p)
}

// limparVencidas roda em todos os nós, mas só o líder consegue propor.
func (s *servidor) limparVencidas(parar <-chan struct{}) {
	for t := time.NewTicker(250 * time.Millisecond); ; {
		select {
		case <-parar:
			t.Stop()
			return
		case <-t.C:
			if s.no.Situacao().Papel == raft.Lider.String() {
				s.loja.Vencer(2 * time.Second)
			}
		}
	}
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
		if n < 1 {
			return nil, fmt.Errorf("o identificador precisa ser 1 ou mais: %q", p)
		}
		if _, repetido := pares[n]; repetido {
			return nil, fmt.Errorf("o nó %d aparece duas vezes em -pares", n)
		}
		if pares[n], err = lerURL(end); err != nil {
			return nil, err
		}
	}
	return pares, nil
}

// mudancas entrega o que foi confirmado depois de ?desde=. Com ?esperar=, segura a resposta até aparecer algo novo.
func (s *servidor) mudancas(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	numero := func(nome string, padrao, maximo uint64) (uint64, bool) {
		if q.Get(nome) == "" {
			return padrao, true
		}
		n, err := strconv.ParseUint(q.Get(nome), 10, 64)
		return min(n, maximo), err == nil
	}
	desde, a := numero("desde", 0, math.MaxUint64)
	limite, b := numero("limite", 500, 5000)
	esperar, c := numero("esperar", 0, 30)
	if !a || !b || !c {
		http.Error(w, "desde, limite e esperar são números a partir de 0", http.StatusBadRequest)
		return
	}
	ctx, cancelar := context.WithTimeout(r.Context(), time.Duration(esperar)*time.Second)
	defer cancelar()
	ms, err := s.loja.Mudancas(ctx, desde, int(limite))
	if err != nil {
		http.Error(w, err.Error()+" (GET /retrato)", http.StatusGone)
		return
	}
	if ms == nil {
		ms = []kv.Mudanca{}
	}
	responder(w, ms)
}

// ocupada responde 423 com a transação que segura a chave, para quem pediu poder terminá-la se o coordenador caiu.
func ocupada(w http.ResponseWriter, err error) bool {
	o := new(kv.Ocupada)
	if !errors.As(err, &o) {
		return false
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusLocked)
	json.NewEncoder(w).Encode(o.Trava)
	return true
}

// comandoDeGrupo recebe do roteador os comandos que dividem as chaves entre os grupos.
func (s *servidor) comandoDeGrupo(w http.ResponseWriter, r *http.Request) {
	var c kv.Comando
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxAnexar)).Decode(&c); err != nil ||
		!slices.Contains([]string{"get", "trocar", "particionar", "soltar", "receber", "esquecer", "preparar", "terminar", "listar"}, c.Op) {
		http.Error(w, "comando de grupo inválido", http.StatusBadRequest)
		return
	}
	res, err := s.loja.Executar(c, 5*time.Second)
	if ocupada(w, err) {
		return
	}
	if errors.Is(err, kv.ErrNaoLider) {
		s.irAoLider(w, r)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	responder(w, res)
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "certs" {
		if err := comandoCerts(os.Args[2:], os.Stdout); err != nil && !errors.Is(err, flag.ErrHelp) {
			log.Fatal(err)
		}
		return
	}
	id := flag.Int("id", 1, "identificador deste nó (inteiro a partir de 1)")
	addr := flag.String("addr", ":8001", "endereço em que este nó ouve")
	publico := flag.String("url", "", "endereço que os outros nós usam para chegar aqui (padrão: http://localhost + porta)")
	paresTxt := flag.String("pares", "", "outros nós: id=url separados por vírgula")
	entrar := flag.Bool("entrar", false, "começa vazio e espera ser adicionado a um cluster que já existe")
	dados := flag.String("dados", "dados", "pasta onde o estado durável é gravado")
	pastaCerts := flag.String("certs", "", "pasta com ca.crt e o certificado deste nó; liga TLS com os dois lados identificados")
	soIdentificados := flag.Bool("so-identificados", false, "com -certs, só lê e grava chaves para quem tem certificado")
	mudancas := flag.Int("mudancas", 5000, "quantas mudanças ficam guardadas para GET /mudancas; 0 desliga; use o mesmo número em todos os nós")
	flag.Parse()

	pares, err := lerPares(*paresTxt)
	if err != nil {
		log.Fatal(err)
	}
	if *id < 1 {
		log.Fatal("-id precisa ser 1 ou mais")
	}
	if _, eu := pares[*id]; eu {
		log.Fatalf("-pares lista os outros nós, e o %d é este", *id)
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
		if *pastaCerts != "" {
			*publico = "https://localhost:" + porta
		}
	}
	base, err := lerURL(*publico)
	if err != nil {
		log.Fatal(err)
	}
	var seg *seguranca
	if *pastaCerts != "" {
		if seg, err = abrirSeguranca(*pastaCerts, *id); err != nil {
			log.Fatal(err)
		}
		for _, u := range append(slices.Collect(maps.Values(pares)), base) {
			if !strings.HasPrefix(u, "https://") {
				log.Fatalf("com -certs, todos os endereços precisam ser https: %s", u)
			}
		}
	} else if *soIdentificados {
		log.Fatal("-so-identificados precisa de -certs")
	}
	segredo := os.Getenv("KVRAFT_SEGREDO")
	if segredo == "" && seg == nil {
		log.Print("aviso: KVRAFT_SEGREDO não definido; as mensagens entre nós não são verificadas e os membros não podem mudar")
	}
	s, err := novoServidor(opcoes{id: *id, url: base, pares: pares, entrar: *entrar, dados: *dados, segredo: segredo, seg: seg, soIdentificados: *soIdentificados, mudancas: *mudancas})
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
	go s.limparVencidas(sinal.Done())
	log.Printf("nó %d ouvindo em %s", *id, *addr)
	ouvir := h.ListenAndServe
	if seg != nil {
		h.TLSConfig = seg.servidor()
		ouvir = func() error { return h.ListenAndServeTLS("", "") }
	}
	if err := ouvir(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
	<-fim
}
