// Package sim monta um cluster Raft dentro de um processo, com uma rede simulada
// que tem atraso, nós que caem e partições. É usado nos testes e na demonstração.
package sim

import (
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"time"

	"github.com/anac-borba/kv-raft/kv"
	"github.com/anac-borba/kv-raft/raft"
)

var ErrInacessivel = errors.New("nó inacessível")

type Opcoes struct {
	Nos                  int
	AtrasoMin, AtrasoMax time.Duration
	Raft                 raft.Config
	LimiteLog            int // compacta o log a cada tantas entradas (0: nunca)
}

type membro struct {
	no      *raft.No
	loja    *kv.Loja
	armazem *raft.ArmazemMemoria
	vivo    bool
	entrou  bool // criado depois, por AdicionarNo: começa esperando a configuração do líder
}

type Cluster struct {
	mu      sync.Mutex
	op      Opcoes
	ids     []int
	membros map[int]*membro
	grupo   map[int]int // nós em grupos diferentes não se comunicam
	aleat   *rand.Rand
	eventos []string
	envios  int
	msgs    []Mensagem
}

// Mensagem em trânsito, para a animação da demonstração.
type Mensagem struct {
	De     int    `json:"de"`
	Para   int    `json:"para"`
	Tipo   string `json:"tipo"`
	Inicio int64  `json:"inicio"` // ms desde 1970
	Dur    int64  `json:"dur"`
}

func (c *Cluster) mensagem(de, para int, tipo string, d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.membros[de].vivo {
		return
	}
	agora := time.Now().UnixMilli()
	c.msgs = append(c.msgs, Mensagem{de, para, tipo, agora, d.Milliseconds()})
	// Guarda só as mensagens dos últimos segundos.
	i := 0
	for i < len(c.msgs) && c.msgs[i].Inicio+c.msgs[i].Dur < agora-1000 {
		i++
	}
	c.msgs = c.msgs[i:]
}

func Novo(op Opcoes) *Cluster {
	c := &Cluster{op: op, membros: map[int]*membro{}, grupo: map[int]int{}, aleat: rand.New(rand.NewSource(time.Now().UnixNano()))}
	for i := 1; i <= op.Nos; i++ {
		c.ids = append(c.ids, i)
		c.membros[i] = &membro{armazem: &raft.ArmazemMemoria{}}
	}
	for _, id := range c.ids {
		c.ligarNo(id)
	}
	return c
}

func (c *Cluster) pares(id int) []int {
	var p []int
	for _, o := range c.ids {
		if o != id {
			p = append(p, o)
		}
	}
	return p
}

// ligarNo cria o nó a partir do estado durável guardado: é assim que ele "volta" de uma queda.
func (c *Cluster) ligarNo(id int) {
	m := c.membros[id]
	loja := kv.NovaLoja()
	cfg := c.op.Raft
	cfg.Entrar = m.entrou
	n, err := raft.Novo(id, c.pares(id), &transporte{c: c, de: id}, m.armazem, loja.Aplicar, cfg)
	if err != nil {
		panic(err)
	}
	loja.Conectar(n)
	loja.LimiteLog = c.op.LimiteLog
	n.AoRestaurar(loja.Restaurar)
	n.AoMudar(func(e raft.Evento) {
		if e.Papel == raft.Lider {
			c.registrar(fmt.Sprintf("Nó %d virou líder no termo %d", e.No, e.Termo))
		} else if e.Papel == raft.Candidato {
			c.registrar(fmt.Sprintf("Nó %d pediu votos no termo %d", e.No, e.Termo))
		}
	})
	m.no, m.loja, m.vivo = n, loja, true
	n.Iniciar()
}

func (c *Cluster) registrar(s string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.eventos = append(c.eventos, time.Now().Format("15:04:05")+" · "+s)
	if len(c.eventos) > 40 {
		c.eventos = c.eventos[len(c.eventos)-40:]
	}
}

// ---------- Rede simulada ----------

func (c *Cluster) atraso() time.Duration {
	c.mu.Lock()
	defer c.mu.Unlock()
	d := c.op.AtrasoMax - c.op.AtrasoMin
	return c.op.AtrasoMin + time.Duration(c.aleat.Int63n(int64(d)+1))
}

func (c *Cluster) alcanca(de, para int) (*raft.No, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	a, b := c.membros[de], c.membros[para]
	if !a.vivo || !b.vivo || c.grupo[de] != c.grupo[para] {
		return nil, false
	}
	c.envios++
	return b.no, true
}

type transporte struct {
	c  *Cluster
	de int
}

func (t *transporte) PedirVoto(para int, p raft.PedidoVoto) (raft.RespostaVoto, error) {
	d := t.c.atraso()
	t.c.mensagem(t.de, para, "voto", d)
	time.Sleep(d)
	n, ok := t.c.alcanca(t.de, para)
	if !ok {
		return raft.RespostaVoto{}, ErrInacessivel
	}
	r := n.TratarPedidoVoto(p)
	d = t.c.atraso()
	tipo := "negado"
	if r.Votou {
		tipo = "votou"
	}
	t.c.mensagem(para, t.de, tipo, d)
	time.Sleep(d)
	if _, ok := t.c.alcanca(para, t.de); !ok {
		return raft.RespostaVoto{}, ErrInacessivel
	}
	return r, nil
}

func (t *transporte) Anexar(para int, p raft.PedidoAnexar) (raft.RespostaAnexar, error) {
	d := t.c.atraso()
	tipo := "batimento"
	if len(p.Entradas) > 0 {
		tipo = "anexar"
	}
	t.c.mensagem(t.de, para, tipo, d)
	time.Sleep(d)
	n, ok := t.c.alcanca(t.de, para)
	if !ok {
		return raft.RespostaAnexar{}, ErrInacessivel
	}
	r := n.TratarAnexar(p)
	d = t.c.atraso()
	t.c.mensagem(para, t.de, "ok", d)
	time.Sleep(d)
	if _, ok := t.c.alcanca(para, t.de); !ok {
		return raft.RespostaAnexar{}, ErrInacessivel
	}
	return r, nil
}

func (t *transporte) InstalarFoto(para int, p raft.PedidoFoto) (raft.RespostaFoto, error) {
	d := t.c.atraso()
	t.c.mensagem(t.de, para, "foto", d)
	time.Sleep(d)
	n, ok := t.c.alcanca(t.de, para)
	if !ok {
		return raft.RespostaFoto{}, ErrInacessivel
	}
	r := n.TratarInstalarFoto(p)
	d = t.c.atraso()
	t.c.mensagem(para, t.de, "ok", d)
	time.Sleep(d)
	if _, ok := t.c.alcanca(para, t.de); !ok {
		return raft.RespostaFoto{}, ErrInacessivel
	}
	return r, nil
}

// ---------- Falhas ----------

func (c *Cluster) Derrubar(id int) {
	c.mu.Lock()
	m := c.membros[id]
	if !m.vivo {
		c.mu.Unlock()
		return
	}
	m.vivo = false
	c.mu.Unlock()
	m.no.Parar()
	c.registrar(fmt.Sprintf("Nó %d caiu", id))
}

func (c *Cluster) Religar(id int) {
	c.mu.Lock()
	vivo := c.membros[id].vivo
	c.mu.Unlock()
	if vivo {
		return
	}
	c.mu.Lock()
	c.ligarNo(id)
	c.mu.Unlock()
	c.registrar(fmt.Sprintf("Nó %d voltou", id))
}

// Particionar separa os nós listados do resto do cluster.
func (c *Cluster) Particionar(isolados ...int) {
	c.mu.Lock()
	for _, id := range c.ids {
		c.grupo[id] = 0
	}
	for _, id := range isolados {
		c.grupo[id] = 1
	}
	c.mu.Unlock()
	c.registrar(fmt.Sprintf("Rede dividida: %v isolados do resto", isolados))
}

func (c *Cluster) Curar() {
	c.mu.Lock()
	for _, id := range c.ids {
		c.grupo[id] = 0
	}
	c.mu.Unlock()
	c.registrar("Rede restaurada")
}

// ---------- Cliente ----------

// Lider devolve o nó vivo que se considera líder no maior termo (0 se não houver).
func (c *Cluster) Lider() int {
	melhor, termo := 0, uint64(0)
	for _, s := range c.Situacoes() {
		if !s.Parado && s.Papel == raft.Lider.String() && s.Termo >= termo {
			melhor, termo = s.ID, s.Termo
		}
	}
	return melhor
}

// Executar envia o comando ao líder, tentando de novo enquanto a eleição acontece.
func (c *Cluster) Executar(cmd kv.Comando, limite time.Duration) (kv.Resultado, int, error) {
	fim := time.Now().Add(limite)
	var ultimo error = kv.ErrNaoLider
	for time.Now().Before(fim) {
		id := c.Lider()
		if id == 0 {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		c.mu.Lock()
		loja := c.membros[id].loja
		c.mu.Unlock()
		r, err := loja.Executar(cmd, time.Until(fim))
		if err == nil {
			return r, id, nil
		}
		ultimo = err
		time.Sleep(20 * time.Millisecond)
	}
	return kv.Resultado{}, 0, ultimo
}

// ---------- Inspeção ----------

type Estado struct {
	Nos       []NoEstado `json:"nos"`
	Eventos   []string   `json:"eventos"`
	Lider     int        `json:"lider"`
	Envios    int        `json:"envios"`
	Mensagens []Mensagem `json:"mensagens"`
}

type NoEstado struct {
	raft.Situacao
	Vivo  bool              `json:"vivo"`
	Grupo int               `json:"grupo"`
	Dados map[string]string `json:"dados"`
}

func (c *Cluster) Situacoes() []raft.Situacao {
	c.mu.Lock()
	ms := make([]*membro, 0, len(c.ids))
	for _, id := range c.ids {
		ms = append(ms, c.membros[id])
	}
	c.mu.Unlock()
	out := make([]raft.Situacao, 0, len(ms))
	for _, m := range ms {
		out = append(out, m.no.Situacao())
	}
	return out
}

func (c *Cluster) Estado() Estado {
	sits := c.Situacoes()
	c.mu.Lock()
	defer c.mu.Unlock()
	e := Estado{Eventos: append([]string(nil), c.eventos...), Envios: c.envios, Mensagens: append([]Mensagem(nil), c.msgs...)}
	for _, s := range sits {
		m := c.membros[s.ID]
		e.Nos = append(e.Nos, NoEstado{Situacao: s, Vivo: m.vivo, Grupo: c.grupo[s.ID], Dados: m.loja.Copia()})
	}
	sort.Slice(e.Nos, func(i, j int) bool { return e.Nos[i].ID < e.Nos[j].ID })
	for _, n := range e.Nos {
		if n.Vivo && n.Papel == raft.Lider.String() && (e.Lider == 0 || n.Termo > e.Nos[e.Lider-1].Termo) {
			e.Lider = n.ID
		}
	}
	return e
}

func (c *Cluster) Encerrar() {
	c.mu.Lock()
	ms := c.membros
	c.mu.Unlock()
	for _, m := range ms {
		m.no.Parar()
	}
}

// ---------- Mudança de membros ----------

// AdicionarNo liga um nó novo, vazio, e pede ao líder para incluí-lo na configuração.
// Devolve o id do nó quando a mudança foi confirmada.
func (c *Cluster) AdicionarNo(limite time.Duration) (int, error) {
	c.mu.Lock()
	id := 1
	for _, o := range c.ids {
		if o >= id {
			id = o + 1
		}
	}
	c.ids = append(c.ids, id)
	c.membros[id] = &membro{armazem: &raft.ArmazemMemoria{}, entrou: true}
	c.mu.Unlock()
	c.ligarNo(id)
	c.registrar(fmt.Sprintf("Nó %d ligado, esperando entrar no cluster", id))
	return id, c.mudar(id, 0, limite)
}

// RemoverNo pede ao líder para tirar o nó da configuração. O nó continua ligado, mas
// sem pedir votos nem contar na maioria; pode ser derrubado depois.
func (c *Cluster) RemoverNo(id int, limite time.Duration) error {
	return c.mudar(0, id, limite)
}

func (c *Cluster) mudar(adicionar, remover int, limite time.Duration) error {
	fim := time.Now().Add(limite)
	var ultimo error = kv.ErrNaoLider
	for time.Now().Before(fim) {
		l := c.Lider()
		if l == 0 {
			time.Sleep(20 * time.Millisecond)
			continue
		}
		c.mu.Lock()
		n := c.membros[l].no
		c.mu.Unlock()
		idx, err := n.MudarMembros(adicionar, remover)
		if err != nil {
			ultimo = err
			time.Sleep(20 * time.Millisecond)
			continue
		}
		for time.Now().Before(fim) {
			s := n.Situacao()
			if s.Commit >= idx {
				if adicionar != 0 {
					c.registrar(fmt.Sprintf("Nó %d entrou no cluster", adicionar))
				} else {
					c.registrar(fmt.Sprintf("Nó %d saiu do cluster", remover))
				}
				return nil
			}
			if s.Papel != raft.Lider.String() {
				break // perdeu a liderança antes de confirmar: tenta de novo com o novo líder
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	return fmt.Errorf("mudança de membros não confirmada: %w", ultimo)
}
