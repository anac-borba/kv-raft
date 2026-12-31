package kv

import (
	"cmp"
	"encoding/json"
	"maps"
	"slices"
	"time"
)

// MaxLista é quantas chaves cabem numa página, e maxBytesLista, quantos bytes de valores.
const (
	MaxLista      = 1000
	maxBytesLista = 4 << 20
)

type Item struct {
	Chave   string
	Valor   string
	VenceEm int64
}

type itemJSON struct {
	Chave   string `json:"chave"`
	Valor   texto  `json:"valor"`
	VenceEm int64  `json:"vence_em,omitempty"`
}

func (i Item) MarshalJSON() ([]byte, error) {
	return json.Marshal(itemJSON{i.Chave, texto(i.Valor), i.VenceEm})
}

func (i *Item) UnmarshalJSON(b []byte) error {
	var j itemJSON
	err := json.Unmarshal(b, &j)
	*i = Item{j.Chave, string(j.Valor), j.VenceEm}
	return err
}

// Pagina é um trecho das chaves em ordem. Proxima é de onde pedir o resto, e fica vazia no fim.
type Pagina struct {
	Dados   []Item         `json:"dados"`
	Proxima string         `json:"proxima,omitempty"`
	Faixas  map[int]uint64 `json:"faixas,omitempty"`
}

func ordenadas[K cmp.Ordered, V any](m map[K]V) []K { return slices.Sorted(maps.Keys(m)) }

// Listar devolve as chaves de "de" até antes de "ate", como estavam num mesmo instante. Com "ate" vazio, vai até o fim.
func (l *Loja) Listar(de, ate string, quantas int, limite time.Duration) (p Pagina, err error) {
	if quantas <= 0 || quantas > MaxLista {
		quantas = MaxLista
	}
	falhou := l.noPresente(limite, func() {
		if l.ordem == nil {
			l.ordem = ordenadas(l.dados)
		}
		if l.divisao != nil {
			p.Faixas = maps.Clone(l.divisao.Donas)
		}
		p.Dados = []Item{}
		for _, t := range l.transacoes.Presas {
			for k := range t.Escreve {
				if k >= de && (ate == "" || k < ate) {
					err = &Ocupada{t.Trava}
					return
				}
			}
		}
		i, _ := slices.BinarySearch(l.ordem, de)
		for bytes := 0; i < len(l.ordem) && (ate == "" || l.ordem[i] < ate); i++ {
			k := l.ordem[i]
			if v := l.dados[k]; len(p.Dados) == quantas || (bytes+len(v) > maxBytesLista && len(p.Dados) > 0) {
				p.Proxima = k
				return
			} else {
				bytes += len(v)
				p.Dados = append(p.Dados, Item{k, string(v), l.prazos[k]})
			}
		}
	})
	if falhou != nil {
		return Pagina{}, falhou
	}
	return p, err
}

// FimDoPrefixo é a primeira chave depois de todas as que começam com o prefixo. Vazio quer dizer que não há fim.
func FimDoPrefixo(prefixo string) string {
	b := []byte(prefixo)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xff {
			b[i]++
			return string(b[:i+1])
		}
	}
	return ""
}
