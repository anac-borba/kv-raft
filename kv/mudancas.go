package kv

import (
	"context"
	"encoding/json"
	"errors"
)

// ErrAtrasado avisa que as mudanças pedidas já foram descartadas. É preciso pegar um retrato e seguir dele.
var ErrAtrasado = errors.New("essas mudanças já foram descartadas; comece de um retrato")

const maxBytesMudancas = 16 << 20

// Mudanca é uma escrita confirmada. Para a mesma chave, vale a de maior Epoca e, na mesma época, a de maior Indice.
type Mudanca struct {
	Indice uint64
	Epoca  uint64
	Op     string
	Chave  string
	Valor  string
}

type mudancaJSON struct {
	Indice uint64 `json:"indice"`
	Epoca  uint64 `json:"epoca,omitempty"`
	Op     string `json:"op"`
	Chave  string `json:"chave"`
	Valor  texto  `json:"valor,omitempty"`
}

func (m Mudanca) MarshalJSON() ([]byte, error) {
	return json.Marshal(mudancaJSON{m.Indice, m.Epoca, m.Op, m.Chave, texto(m.Valor)})
}

func (m *Mudanca) UnmarshalJSON(b []byte) error {
	var j mudancaJSON
	err := json.Unmarshal(b, &j)
	*m = Mudanca{j.Indice, j.Epoca, j.Op, j.Chave, string(j.Valor)}
	return err
}

func (m Mudanca) Depois(o Mudanca) bool {
	return m.Epoca > o.Epoca || (m.Epoca == o.Epoca && m.Indice > o.Indice)
}

type historico struct {
	lista        []Mudanca
	bytes        int
	descartadas  uint64
	desconhecido bool
	aviso        chan struct{}
}

type historicoSalvo struct {
	Lista       []Mudanca `json:"lista"`
	Descartadas uint64    `json:"descartadas"`
}

func (h *historico) salvar() *historicoSalvo {
	if h.lista == nil {
		return nil
	}
	return &historicoSalvo{h.lista, h.descartadas}
}

func (h *historico) restaurar(s *historicoSalvo, indice uint64) {
	h.lista, h.bytes, h.descartadas, h.desconhecido = nil, 0, indice, indice == 0
	if s != nil {
		h.lista, h.descartadas, h.desconhecido = s.Lista, s.Descartadas, false
		for _, m := range s.Lista {
			h.bytes += m.tamanho()
		}
	}
	h.avisar()
}

// comecar resolve o caso da fotografia antiga, que não dizia em que ponto do log foi tirada.
func (h *historico) comecar(indice uint64) {
	if h.desconhecido {
		h.descartadas, h.desconhecido = indice-1, false
	}
}

func (h *historico) avisar() {
	if h.aviso != nil {
		close(h.aviso)
		h.aviso = nil
	}
}

func (m Mudanca) tamanho() int { return len(m.Chave) + len(m.Valor) + 48 }

func (l *Loja) gravar(indice uint64, chave, valor string) {
	if _, existe := l.dados[chave]; !existe {
		l.ordem = nil
	}
	l.dados[chave] = texto(valor)
	delete(l.prazos, chave)
	l.anotar(Mudanca{Indice: indice, Op: "put", Chave: chave, Valor: valor})
}

func (l *Loja) anotar(m Mudanca) {
	h := &l.historico
	if l.LimiteMudancas <= 0 {
		h.lista, h.descartadas = nil, m.Indice
		return
	}
	m.Epoca = l.divisao.epoca(m.Chave)
	h.lista = append(h.lista, m)
	h.bytes += m.tamanho()
	sobra := 0
	for len(h.lista)-sobra > l.LimiteMudancas || (h.bytes > maxBytesMudancas && len(h.lista)-sobra > 1) {
		h.descartadas = h.lista[sobra].Indice
		h.bytes -= h.lista[sobra].tamanho()
		h.lista[sobra] = Mudanca{}
		sobra++
	}
	h.lista = h.lista[sobra:]
	h.avisar()
}

// Mudancas devolve cerca de limite mudanças confirmadas depois do índice desde, sem cortar no meio as que entraram juntas. Sem nada novo, espera até ctx acabar e devolve vazio.
func (l *Loja) Mudancas(ctx context.Context, desde uint64, limite int) ([]Mudanca, error) {
	for {
		l.mu.Lock()
		h := &l.historico
		if desde < h.descartadas || h.desconhecido {
			l.mu.Unlock()
			return nil, ErrAtrasado
		}
		i := len(h.lista)
		for i > 0 && h.lista[i-1].Indice > desde {
			i--
		}
		if i < len(h.lista) {
			fim := min(len(h.lista), i+max(limite, 1))
			for fim < len(h.lista) && h.lista[fim].Indice == h.lista[fim-1].Indice {
				fim++
			}
			r := append([]Mudanca(nil), h.lista[i:fim]...)
			l.mu.Unlock()
			return r, nil
		}
		if h.aviso == nil {
			h.aviso = make(chan struct{})
		}
		aviso := h.aviso
		l.mu.Unlock()
		select {
		case <-aviso:
		case <-ctx.Done():
			return nil, nil
		}
	}
}

// Retrato é o banco inteiro num ponto do log. Quem parte dele continua pelas mudanças depois de Indice.
type Retrato struct {
	Indice uint64    `json:"indice"`
	Dados  []Mudanca `json:"dados"`
}

func (l *Loja) Retrato() Retrato {
	l.mu.Lock()
	defer l.mu.Unlock()
	r := Retrato{Indice: l.aplicado, Dados: make([]Mudanca, 0, len(l.dados))}
	for k, v := range l.dados {
		r.Dados = append(r.Dados, Mudanca{Indice: l.aplicado, Epoca: l.divisao.epoca(k), Op: "put", Chave: k, Valor: string(v)})
	}
	return r
}
