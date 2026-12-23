// Package kv é a máquina de estados: um mapa chave-valor alimentado pelo log do Raft.
package kv

import (
	"encoding/json"
	"errors"
	"sync"
	"time"

	"github.com/anac-borba/kv-raft/raft"
)

var (
	ErrNaoLider = errors.New("este nó não é o líder")
	ErrTempo    = errors.New("tempo esgotado esperando a confirmação")
	ErrPerdeu   = errors.New("a liderança mudou antes da confirmação")
)

type Comando struct {
	Op    string `json:"op"` // "put", "del" ou "get"
	Chave string `json:"chave"`
	Valor string `json:"valor,omitempty"`
	// Cliente e Seq identificam o pedido. Quando um cliente tenta de novo depois de um
	// tempo esgotado, o comando pode já ter entrado no log; com o mesmo (Cliente, Seq)
	// a segunda cópia é ignorada e o pedido só tem efeito uma vez.
	Cliente string `json:"cliente,omitempty"`
	Seq     uint64 `json:"seq,omitempty"`
}

// ultimoPedido guarda o último pedido aplicado de cada cliente e a resposta dada.
type ultimoPedido struct {
	Seq uint64    `json:"seq"`
	Res Resultado `json:"res"`
}

// foto é o que vai para a fotografia: os dados e a tabela de pedidos já aplicados,
// sem a qual um nó restaurado aplicaria de novo um pedido repetido.
type foto struct {
	Dados    map[string]string       `json:"dados"`
	Clientes map[string]ultimoPedido `json:"clientes"`
}

type Resultado struct {
	Valor  string
	Existe bool
}

type espera struct {
	termo uint64
	ch    chan Resultado
}

type Loja struct {
	mu       sync.Mutex
	dados    map[string]string
	clientes map[string]ultimoPedido
	esperas  map[uint64]espera
	no       *raft.No
	aplicado uint64

	// LimiteLog: depois de quantas entradas aplicadas desde a última fotografia o log é
	// compactado. Zero desliga a compactação.
	LimiteLog  int
	ultimaFoto uint64
}

func NovaLoja() *Loja {
	return &Loja{dados: map[string]string{}, clientes: map[string]ultimoPedido{}, esperas: map[uint64]espera{}}
}

func (l *Loja) Conectar(n *raft.No) { l.mu.Lock(); l.no = n; l.mu.Unlock() }

// Aplicar é passado ao raft.Novo; roda em ordem para cada entrada confirmada.
func (l *Loja) Aplicar(indice, termo uint64, cmd []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.aplicado = indice
	var res Resultado
	var c Comando
	if len(cmd) > 0 && json.Unmarshal(cmd, &c) == nil {
		if u, ok := l.clientes[c.Cliente]; c.Cliente != "" && ok && c.Seq <= u.Seq {
			// Pedido repetido: devolve a resposta da primeira vez sem mexer nos dados.
			res = u.Res
			goto responder
		}
		switch c.Op {
		case "put":
			l.dados[c.Chave] = c.Valor
			res = Resultado{Valor: c.Valor, Existe: true}
		case "del":
			_, res.Existe = l.dados[c.Chave]
			delete(l.dados, c.Chave)
		case "get":
			res.Valor, res.Existe = l.dados[c.Chave]
		}
		if c.Cliente != "" {
			l.clientes[c.Cliente] = ultimoPedido{Seq: c.Seq, Res: res}
		}
	}
responder:
	if e, ok := l.esperas[indice]; ok {
		delete(l.esperas, indice)
		if e.termo == termo {
			e.ch <- res
		} else {
			close(e.ch) // outra entrada ocupou este índice: a proposta se perdeu
		}
	}
	if l.LimiteLog > 0 && l.no != nil && indice-l.ultimaFoto >= uint64(l.LimiteLog) {
		l.ultimaFoto = indice
		f, _ := json.Marshal(foto{Dados: l.dados, Clientes: l.clientes})
		l.no.Compactar(indice, f)
	}
}

// Restaurar troca o mapa pelo de uma fotografia recebida do líder ou guardada em disco.
func (l *Loja) Restaurar(b []byte) {
	f := foto{}
	if json.Unmarshal(b, &f) != nil || f.Dados == nil {
		// Fotografias antigas guardavam só o mapa.
		f = foto{Dados: map[string]string{}}
		if json.Unmarshal(b, &f.Dados) != nil {
			return
		}
	}
	if f.Clientes == nil {
		f.Clientes = map[string]ultimoPedido{}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dados, l.clientes = f.Dados, f.Clientes
}

// Ler responde a uma leitura por ReadIndex: confirma a liderança com uma rodada de
// batimentos, espera a aplicação chegar no índice confirmado e lê o mapa local.
// Não grava nada no log, mas continua linearizável.
func (l *Loja) Ler(chave string, limite time.Duration) (Resultado, error) {
	l.mu.Lock()
	n := l.no
	l.mu.Unlock()
	if n == nil {
		return Resultado{}, ErrNaoLider
	}
	fim := time.Now().Add(limite)
	for {
		ri, ok := n.LerIndice(time.Until(fim))
		if ok {
			for time.Now().Before(fim) {
				l.mu.Lock()
				if l.aplicado >= ri {
					v, existe := l.dados[chave]
					l.mu.Unlock()
					return Resultado{Valor: v, Existe: existe}, nil
				}
				l.mu.Unlock()
				time.Sleep(2 * time.Millisecond)
			}
			return Resultado{}, ErrTempo
		}
		if n.Situacao().Papel != raft.Lider.String() {
			return Resultado{}, ErrNaoLider
		}
		// Líder recém-eleito: espera a entrada vazia do seu termo ser confirmada.
		if time.Now().After(fim) {
			return Resultado{}, ErrTempo
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// Executar propõe o comando e espera ele ser confirmado e aplicado.
// Leituras vão por Ler (ReadIndex), sem passar pelo log.
func (l *Loja) Executar(c Comando, limite time.Duration) (Resultado, error) {
	if c.Op == "get" {
		return l.Ler(c.Chave, limite)
	}
	b, _ := json.Marshal(c)
	l.mu.Lock()
	n := l.no
	l.mu.Unlock()
	if n == nil {
		return Resultado{}, ErrNaoLider
	}
	// A espera é registrada antes de propor, com a trava, para não perder uma aplicação rápida.
	l.mu.Lock()
	idx, termo, ok := n.Propor(b)
	if !ok {
		l.mu.Unlock()
		return Resultado{}, ErrNaoLider
	}
	ch := make(chan Resultado, 1)
	l.esperas[idx] = espera{termo: termo, ch: ch}
	l.mu.Unlock()

	select {
	case r, ok := <-ch:
		if !ok {
			return Resultado{}, ErrPerdeu
		}
		return r, nil
	case <-time.After(limite):
		l.mu.Lock()
		delete(l.esperas, idx)
		l.mu.Unlock()
		return Resultado{}, ErrTempo
	}
}

// Copia devolve o conteúdo atual do mapa (para inspeção).
func (l *Loja) Copia() map[string]string {
	l.mu.Lock()
	defer l.mu.Unlock()
	c := make(map[string]string, len(l.dados))
	for k, v := range l.dados {
		c[k] = v
	}
	return c
}
