package kv

import (
	"fmt"
	"maps"
	"slices"
)

// Celula é o valor de uma chave, ou a falta dele.
type Celula struct {
	Valor  string
	Existe bool
}

type celulaJSON struct {
	Valor  texto `json:"valor,omitempty"`
	Existe bool  `json:"existe,omitempty"`
}

// Trava diz qual transação segura uma chave e em quais grupos ela mexe, para qualquer um conseguir terminá-la.
type Trava struct {
	Dona   string `json:"dona"`
	N      uint64 `json:"n"`
	Grupos []int  `json:"grupos"`
}

func (t Trava) id() string { return fmt.Sprintf("%s/%d", t.Dona, t.N) }

// Transacao é a parte de uma transação que cabe a um grupo. Quem coordena usa um nome só dele e numera as suas em ordem.
type Transacao struct {
	Trava
	Compara    map[string]Celula
	Escreve    map[string]Celula
	Confirmada bool
}

type transacaoJSON struct {
	Trava
	Compara    map[string]celulaJSON `json:"compara,omitempty"`
	Escreve    map[string]celulaJSON `json:"escreve,omitempty"`
	Confirmada bool                  `json:"confirmada,omitempty"`
}

// Ocupada é o erro de quem esbarrou numa chave presa por uma transação. Nada foi gravado.
type Ocupada struct{ Trava }

func (o *Ocupada) Error() string { return "a chave está no meio de uma transação; tente de novo" }

const (
	Preparada = "preparada"
	Mudou     = "mudou"
	Encerrada = "encerrada"
)

func (t *Transacao) chaves() []string {
	todas := maps.Clone(t.Compara)
	if todas == nil {
		todas = map[string]Celula{}
	}
	maps.Copy(todas, t.Escreve)
	return slices.Sorted(maps.Keys(todas))
}

func (t *Transacao) paraJSON() *transacaoJSON {
	if t == nil {
		return nil
	}
	return &transacaoJSON{t.Trava, trocarTipo(t.Compara, func(c Celula) celulaJSON { return celulaJSON{texto(c.Valor), c.Existe} }),
		trocarTipo(t.Escreve, func(c Celula) celulaJSON { return celulaJSON{texto(c.Valor), c.Existe} }), t.Confirmada}
}

func (j *transacaoJSON) deJSON() *Transacao {
	if j == nil {
		return nil
	}
	volta := func(c celulaJSON) Celula { return Celula{string(c.Valor), c.Existe} }
	return &Transacao{j.Trava, trocarTipo(j.Compara, volta), trocarTipo(j.Escreve, volta), j.Confirmada}
}

func trocarTipo[A, B any](m map[string]A, f func(A) B) map[string]B {
	r := make(map[string]B, len(m))
	for k, v := range m {
		r[k] = f(v)
	}
	return r
}

// transacoes guarda o que está preso neste grupo. Fechos lembra a última transação encerrada de cada coordenador,
// para um pedido de preparo que chega atrasado não prender nada de novo.
type transacoes struct {
	Presas map[string]*transacaoJSON `json:"presas,omitempty"`
	Fechos map[string]uint64         `json:"fechos,omitempty"`

	donos map[string]string
}

func (t *transacoes) preparar() {
	if t.Presas == nil {
		t.Presas = map[string]*transacaoJSON{}
	}
	if t.Fechos == nil {
		t.Fechos = map[string]uint64{}
	}
	t.donos = map[string]string{}
	for id, p := range t.Presas {
		for _, k := range p.deJSON().chaves() {
			t.donos[k] = id
		}
	}
}

func (t *transacoes) trava(chave string) *transacaoJSON { return t.Presas[t.donos[chave]] }

// bloqueia diz se o comando precisa esperar. Ler uma chave que a transação só comparou não atrapalha ninguém.
func (t *transacoes) bloqueia(op, chave string) *Trava {
	p := t.trava(chave)
	if p == nil {
		return nil
	}
	if _, escreve := p.Escreve[chave]; op == "get" && !escreve {
		return nil
	}
	return &p.Trava
}

func (l *Loja) transacionar(indice uint64, c Comando) (r Resultado) {
	t, ts := c.Tx, &l.transacoes
	if t == nil || t.Dona == "" {
		return Resultado{Valor: "transação inválida"}
	}
	id := t.id()
	if c.Op == "terminar" {
		if p := ts.Presas[id]; p != nil {
			presa := p.deJSON()
			for _, k := range presa.chaves() {
				delete(ts.donos, k)
				if nova, escreve := presa.Escreve[k]; escreve && t.Confirmada {
					if nova.Existe {
						l.gravar(indice, k, nova.Valor)
					} else {
						l.apagar(indice, k)
					}
				}
			}
			delete(ts.Presas, id)
		}
		ts.Fechos[t.Dona] = max(ts.Fechos[t.Dona], t.N)
		return Resultado{Valor: Encerrada, Existe: true}
	}
	if ts.Presas[id] != nil {
		return Resultado{Valor: Preparada, Existe: true}
	}
	if t.N <= ts.Fechos[t.Dona] {
		return Resultado{Valor: Encerrada}
	}
	chaves := t.chaves()
	for _, k := range chaves {
		if !l.divisao.tem(k) {
			return Resultado{fora: true}
		}
	}
	for _, k := range chaves {
		if p := ts.trava(k); p != nil {
			return Resultado{trava: &p.Trava}
		}
	}
	for k, esperada := range t.Compara {
		if v, existe := l.dados[k]; existe != esperada.Existe || string(v) != esperada.Valor {
			return Resultado{Valor: Mudou}
		}
	}
	ts.Presas[id] = t.paraJSON()
	for _, k := range chaves {
		ts.donos[k] = id
	}
	return Resultado{Valor: Preparada, Existe: true}
}

func (l *Loja) apagar(indice uint64, chave string) bool {
	_, existe := l.dados[chave]
	if existe {
		delete(l.dados, chave)
		delete(l.prazos, chave)
		l.ordem = nil
		l.anotar(Mudanca{Indice: indice, Op: "del", Chave: chave})
	}
	return existe
}

// Presas é quantas transações estão no meio do caminho neste grupo.
func (l *Loja) Presas() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.transacoes.Presas)
}
