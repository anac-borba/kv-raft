package kv

import (
	"encoding/json"
	"hash/fnv"
	"maps"
)

// Faixas é em quantas partes as chaves se dividem. Cada faixa pertence a um grupo de cada vez.
const Faixas = 64

// MaxFaixa é o maior tamanho que uma faixa pode ter para mudar de grupo, porque ela viaja inteira numa entrada do log.
const MaxFaixa = 8 << 20

func FaixaDe(chave string) int {
	h := fnv.New32a()
	h.Write([]byte(chave))
	return int(h.Sum32() % Faixas)
}

type pacote struct {
	Epoca    uint64                  `json:"epoca"`
	Dados    map[string]texto        `json:"dados"`
	Clientes map[string]ultimoPedido `json:"clientes"`
	Prazos   map[string]int64        `json:"prazos,omitempty"`
}

// divisao diz de quais faixas este grupo cuida. Nula quer dizer que o banco não está dividido.
type divisao struct {
	Donas  map[int]uint64 `json:"donas"`
	Vistas map[int]uint64 `json:"vistas"`
	Saindo map[int]pacote `json:"saindo"`
}

func (d *divisao) tem(chave string) bool {
	if d == nil {
		return true
	}
	_, ok := d.Donas[FaixaDe(chave)]
	return ok
}

func (d *divisao) epoca(chave string) uint64 {
	if d == nil {
		return 0
	}
	return d.Donas[FaixaDe(chave)]
}

func ehDeChave(op string) bool {
	return op == "put" || op == "del" || op == "get" || op == "trocar"
}

func (l *Loja) mudarDivisao(c Comando) Resultado {
	if c.Op == "particionar" {
		if l.divisao == nil {
			l.divisao = &divisao{Donas: map[int]uint64{}, Vistas: map[int]uint64{}, Saindo: map[int]pacote{}}
			for f := 0; f < Faixas && c.Valor == "todas"; f++ {
				l.divisao.Donas[f], l.divisao.Vistas[f] = 1, 1
			}
		}
		return Resultado{Existe: true}
	}
	d := l.divisao
	if d == nil || c.Faixa < 0 || c.Faixa >= Faixas {
		return Resultado{Valor: "este grupo não foi dividido em faixas"}
	}
	switch c.Op {
	case "soltar":
		if p, ok := d.Saindo[c.Faixa]; ok && p.Epoca == c.Epoca {
			return emPacote(p)
		}
		if e, minha := d.Donas[c.Faixa]; !minha || e >= c.Epoca {
			return Resultado{Valor: "a faixa não é mais deste grupo"}
		}
		for k := range l.transacoes.donos {
			if FaixaDe(k) == c.Faixa {
				return Resultado{trava: &l.transacoes.trava(k).Trava}
			}
		}
		p := pacote{Epoca: c.Epoca, Dados: map[string]texto{}, Clientes: maps.Clone(l.clientes), Prazos: map[string]int64{}}
		for k, v := range l.dados {
			if FaixaDe(k) == c.Faixa {
				p.Dados[k] = v
				if t, vence := l.prazos[k]; vence {
					p.Prazos[k] = t
				}
			}
		}
		r := emPacote(p)
		if len(r.Valor) > MaxFaixa {
			return Resultado{Valor: "a faixa passa de 8 MB e não cabe numa entrada do log"}
		}
		for k := range p.Dados {
			delete(l.dados, k)
			delete(l.prazos, k)
		}
		l.ordem = nil
		delete(d.Donas, c.Faixa)
		d.Saindo[c.Faixa] = p
		return r
	case "receber":
		if c.Epoca <= d.Vistas[c.Faixa] {
			return Resultado{Existe: d.Donas[c.Faixa] >= c.Epoca, Valor: "a faixa já passou por aqui"}
		}
		var p pacote
		if json.Unmarshal([]byte(c.Valor), &p) != nil || p.Epoca != c.Epoca {
			return Resultado{Valor: "pacote inválido"}
		}
		maps.Copy(l.dados, p.Dados)
		maps.Copy(l.prazos, p.Prazos)
		l.ordem = nil
		for cliente, u := range p.Clientes {
			if meu, ok := l.clientes[cliente]; !ok || u.Seq > meu.Seq {
				l.clientes[cliente] = u
			}
		}
		d.Donas[c.Faixa], d.Vistas[c.Faixa] = c.Epoca, c.Epoca
		return Resultado{Existe: true}
	default:
		if p, ok := d.Saindo[c.Faixa]; ok && p.Epoca == c.Epoca {
			delete(d.Saindo, c.Faixa)
		}
		return Resultado{Existe: true}
	}
}

func emPacote(p pacote) Resultado {
	b, _ := json.Marshal(p)
	return Resultado{Valor: string(b), Existe: true}
}
