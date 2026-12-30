package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/anac-borba/kv-raft/metricas"
	"github.com/anac-borba/kv-raft/raft"
)

//go:embed painel.html
var painelHTML []byte

var politica = func() string {
	_, script, _ := bytes.Cut(painelHTML, []byte("<script>"))
	script, _, _ = bytes.Cut(script, []byte("</script>"))
	soma := sha256.Sum256(script)
	return "default-src 'none'; style-src 'unsafe-inline'; script-src 'sha256-" + base64.StdEncoding.EncodeToString(soma[:]) + "'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"
}()

type medidas struct{ pedidos, disco, entreNos, falhas *metricas.Medida }

func novasMedidas() *medidas {
	return &medidas{
		pedidos:  &metricas.Medida{Nome: "kvraft_pedidos_segundos", Ajuda: "Tempo de cada pedido de chave, por operação e resposta", Limites: metricas.Segundos, Rotulos: []string{"op", "resposta"}},
		disco:    &metricas.Medida{Nome: "kvraft_disco_segundos", Ajuda: "Tempo de gravar e sincronizar o log no disco", Limites: metricas.Segundos},
		entreNos: &metricas.Medida{Nome: "kvraft_entre_nos_segundos", Ajuda: "Tempo das mensagens que este nó mandou aos outros", Limites: metricas.Segundos, Rotulos: []string{"tipo"}},
		falhas:   &metricas.Medida{Nome: "kvraft_entre_nos_falhas_total", Ajuda: "Mensagens a outro nó que ficaram sem resposta boa", Rotulos: []string{"no"}},
	}
}

type armazemMedido struct {
	raft.Armazem
	medir *medidas
}

func (a armazemMedido) Salvar(ed raft.EstadoDuravel, log []raft.Entrada) error {
	defer func(inicio time.Time) { a.medir.disco.Observar(time.Since(inicio)) }(time.Now())
	return a.Armazem.Salvar(ed, log)
}

type comCodigo struct {
	http.ResponseWriter
	codigo int
}

func (c *comCodigo) WriteHeader(codigo int) { c.codigo = codigo; c.ResponseWriter.WriteHeader(codigo) }

func (s *servidor) medirPedido(h http.HandlerFunc) http.HandlerFunc {
	ops := map[string]string{http.MethodGet: "ler", http.MethodPut: "gravar", http.MethodDelete: "apagar"}
	return func(w http.ResponseWriter, r *http.Request) {
		c, inicio := &comCodigo{w, http.StatusOK}, time.Now()
		h(c, r)
		if op := ops[r.Method]; op != "" && c.codigo != http.StatusTemporaryRedirect {
			s.medir.pedidos.Observar(time.Since(inicio), op, strconv.Itoa(c.codigo))
		}
	}
}

func (s *servidor) metricas(w http.ResponseWriter, r *http.Request) {
	m := s.no.Medidas()
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	sim := func(b bool) float64 {
		if b {
			return 1
		}
		return 0
	}
	metricas.Nivel(w, "kvraft_lider", "1 se este nó é o líder", sim(m.Papel == raft.Lider.String()))
	metricas.Nivel(w, "kvraft_conhece_lider", "1 se este nó sabe quem é o líder", sim(m.Lider >= 1))
	metricas.Nivel(w, "kvraft_parado", "1 se o disco falhou e o nó parou", sim(m.Parado))
	metricas.Nivel(w, "kvraft_termo", "Termo atual", float64(m.Termo))
	metricas.Nivel(w, "kvraft_membros", "Quantos nós votam", float64(len(m.Membros)))
	metricas.Nivel(w, "kvraft_confirmadas", "Índice da última entrada confirmada", float64(m.Commit))
	metricas.Nivel(w, "kvraft_por_aplicar", "Entradas confirmadas que ainda não chegaram ao banco", float64(m.Commit-min(m.Aplicado, m.Commit)))
	metricas.Nivel(w, "kvraft_entradas_no_log", "Entradas no log desde a última fotografia", float64(m.NoLog))
	metricas.Nivel(w, "kvraft_transacoes_presas", "Transações no meio do caminho neste grupo", float64(s.loja.Presas()))
	faltam := map[int]float64{}
	for id, n := range m.Faltam {
		faltam[id] = float64(n)
	}
	metricas.Niveis(w, "kvraft_seguidor_faltam", "No líder, entradas que ainda faltam em cada seguidor", "no", faltam)
	metricas.Niveis(w, "kvraft_seguidor_sem_contato_segundos", "No líder, há quanto tempo cada seguidor respondeu", "no", m.SemContato)
	for _, h := range []*metricas.Medida{s.medir.pedidos, s.medir.disco, s.medir.entreNos, s.medir.falhas} {
		h.Escrever(w)
	}
}

type resumo struct {
	raft.Medidas
	Presas    int     `json:"presas"`
	DiscoMs   float64 `json:"disco_ms"`
	PedidosMs float64 `json:"pedidos_ms"`
}

func (s *servidor) resumo() resumo {
	ms := func(m *metricas.Medida) float64 { return float64(m.Percentil(0.99).Microseconds()) / 1000 }
	return resumo{s.no.Medidas(), s.loja.Presas(), ms(s.medir.disco), ms(s.medir.pedidos)}
}

func pagina(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Content-Security-Policy", politica)
	w.Header().Set("Cross-Origin-Opener-Policy", "same-origin")
	w.Header().Set("Permissions-Policy", "camera=(), geolocation=(), microphone=()")
	w.Write(painelHTML)
}

type noDoPainel struct {
	ID       int     `json:"id"`
	Responde bool    `json:"responde"`
	Medidas  *resumo `json:"medidas,omitempty"`
}

// painel pergunta as medidas a cada membro, para uma página só mostrar o cluster inteiro.
func (s *servidor) painel(w http.ResponseWriter, r *http.Request) {
	ids := s.no.Medidas().Membros
	nos := make([]noDoPainel, len(ids))
	var wg sync.WaitGroup
	for i, id := range ids {
		nos[i].ID = id
		if id == s.op.id {
			eu := s.resumo()
			nos[i] = noDoPainel{id, true, &eu}
			continue
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancelar := context.WithTimeout(r.Context(), 800*time.Millisecond)
			defer cancelar()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(s.no.Endereco(id), "/")+"/medidas", nil)
			if err != nil {
				return
			}
			resp, err := s.clientes(id).Do(req)
			if err != nil {
				return
			}
			defer resp.Body.Close()
			var m resumo
			if resp.StatusCode == http.StatusOK && json.NewDecoder(io.LimitReader(resp.Body, 1<<16)).Decode(&m) == nil {
				nos[i].Responde, nos[i].Medidas = true, &m
			}
		}()
	}
	wg.Wait()
	responder(w, nos)
}
