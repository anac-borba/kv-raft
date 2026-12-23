// Package lin verifica se um histórico de operações num banco chave-valor é
// linearizável: se existe uma ordem única das operações, compatível com o tempo
// real (quem terminou antes de outra começar vem antes), em que cada leitura
// devolve o último valor escrito.
//
// O algoritmo é o de Wing e Gong, com a memória de estados de Lowe (o mesmo que o
// Porcupine e o Knossos usam): tenta linearizar as operações em ordem, volta atrás
// quando uma escolha não dá certo e lembra das combinações já testadas para não
// repetir trabalho. Cada chave é verificada sozinha, porque operações em chaves
// diferentes não interferem umas nas outras.
package lin

import (
	"math"
	"sort"
	"strings"
)

// Op é uma operação vista por um cliente: quando ele pediu, quando recebeu a
// resposta e o que recebeu.
type Op struct {
	Cliente int
	Inicio  int64  // nanossegundos
	Fim     int64  // nanossegundos; use Pendente quando a resposta nunca chegou
	Tipo    string // "put", "del" ou "get"
	Chave   string
	Valor   string // put: o valor escrito; get: o valor lido
	Existe  bool   // get e del: a chave existia?
	// SemResposta marca uma escrita cujo resultado o cliente não soube (tempo
	// esgotado). Ela pode ter acontecido em qualquer momento depois do Inicio, ou
	// nunca; a saída dela não é conferida.
	SemResposta bool
}

// Pendente é o Fim de uma operação que nunca terminou.
const Pendente = math.MaxInt64

type estado struct {
	valor  string
	existe bool
}

// passo aplica a operação ao estado e diz se a resposta observada é possível.
func passo(e estado, o Op) (estado, bool) {
	switch o.Tipo {
	case "put":
		return estado{o.Valor, true}, true
	case "del":
		return estado{}, o.SemResposta || o.Existe == e.existe
	default: // get
		if o.Existe != e.existe {
			return e, false
		}
		return e, !e.existe || o.Valor == e.valor
	}
}

// Resultado da verificação.
type Resultado struct {
	Ok bool
	// Chave em que o histórico deixou de ser linearizável (vazia quando Ok).
	Chave string
	// Operações verificadas.
	Total int
}

// Verificar confere o histórico inteiro, chave por chave.
func Verificar(ops []Op) Resultado {
	porChave := map[string][]Op{}
	for _, o := range ops {
		porChave[o.Chave] = append(porChave[o.Chave], o)
	}
	chaves := make([]string, 0, len(porChave))
	for k := range porChave {
		chaves = append(chaves, k)
	}
	sort.Strings(chaves)
	for _, k := range chaves {
		if !verificarChave(porChave[k]) {
			return Resultado{Ok: false, Chave: k, Total: len(ops)}
		}
	}
	return Resultado{Ok: true, Total: len(ops)}
}

// evento é o início ou o fim de uma operação, numa lista ligada em ordem de tempo.
type evento struct {
	op        int
	fim       bool
	tempo     int64
	ant, prox *evento
	par       *evento // o início aponta para o seu fim
}

func verificarChave(ops []Op) bool {
	// Monta a lista de eventos. Em empate de tempo, inícios vêm antes de fins: duas
	// operações que se tocam contam como concorrentes, o que é a leitura mais
	// generosa e evita falso alarme por precisão do relógio.
	evs := make([]*evento, 0, 2*len(ops))
	for i, o := range ops {
		ini := &evento{op: i, tempo: o.Inicio}
		fim := &evento{op: i, fim: true, tempo: o.Fim}
		ini.par = fim
		evs = append(evs, ini, fim)
	}
	sort.SliceStable(evs, func(a, b int) bool {
		if evs[a].tempo != evs[b].tempo {
			return evs[a].tempo < evs[b].tempo
		}
		return !evs[a].fim && evs[b].fim
	})
	cabeca := &evento{}
	atual := cabeca
	for _, e := range evs {
		atual.prox, e.ant = e, atual
		atual = e
	}

	remover := func(ini *evento) {
		ini.ant.prox = ini.prox
		if ini.prox != nil {
			ini.prox.ant = ini.ant
		}
		f := ini.par
		f.ant.prox = f.prox
		if f.prox != nil {
			f.prox.ant = f.ant
		}
	}
	// Recoloca na ordem inversa da remoção: os vizinhos guardados continuam válidos.
	recolocar := func(ini *evento) {
		f := ini.par
		f.ant.prox = f
		if f.prox != nil {
			f.prox.ant = f
		}
		ini.ant.prox = ini
		if ini.prox != nil {
			ini.prox.ant = ini
		}
	}

	type passoFeito struct {
		ini   *evento
		antes estado
	}
	feitos := make([]bool, len(ops))
	vistos := map[string]bool{}
	chave := func(e estado) string {
		var b strings.Builder
		for _, f := range feitos {
			if f {
				b.WriteByte('1')
			} else {
				b.WriteByte('0')
			}
		}
		b.WriteByte('|')
		if e.existe {
			b.WriteString("1" + e.valor)
		} else {
			b.WriteByte('0')
		}
		return b.String()
	}

	var pilha []passoFeito
	est := estado{}
	e := cabeca.prox
	for cabeca.prox != nil {
		if e != nil && !e.fim {
			novo, ok := passo(est, ops[e.op])
			if ok {
				feitos[e.op] = true
				k := chave(novo)
				if !vistos[k] {
					vistos[k] = true
					pilha = append(pilha, passoFeito{e, est})
					est = novo
					remover(e)
					e = cabeca.prox
					continue
				}
				feitos[e.op] = false
			}
			e = e.prox
			continue
		}
		// Chegou ao fim de uma operação ainda não linearizada (ou ao fim da lista):
		// a escolha anterior não serve, volta atrás.
		if len(pilha) == 0 {
			return false
		}
		topo := pilha[len(pilha)-1]
		pilha = pilha[:len(pilha)-1]
		est = topo.antes
		feitos[topo.ini.op] = false
		recolocar(topo.ini)
		e = topo.ini.prox
	}
	return true
}
