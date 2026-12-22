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
	esperas  map[uint64]espera
	no       *raft.No
	aplicado uint64
}

func NovaLoja() *Loja {
	return &Loja{dados: map[string]string{}, esperas: map[uint64]espera{}}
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
	}
	if e, ok := l.esperas[indice]; ok {
		delete(l.esperas, indice)
		if e.termo == termo {
			e.ch <- res
		} else {
			close(e.ch) // outra entrada ocupou este índice: a proposta se perdeu
		}
	}
}

// Executar propõe o comando e espera ele ser confirmado e aplicado.
// Leituras também passam pelo log, o que as torna linearizáveis.
func (l *Loja) Executar(c Comando, limite time.Duration) (Resultado, error) {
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
