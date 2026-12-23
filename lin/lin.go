package lin

import (
	"math"
	"sort"
	"strings"
)

type Op struct {
	Cliente int
	Inicio  int64
	Fim     int64
	Tipo    string
	Chave   string
	Valor   string
	Existe  bool

	SemResposta bool
}

const Pendente = math.MaxInt64

type estado struct {
	valor  string
	existe bool
}

func passo(e estado, o Op) (estado, bool) {
	switch o.Tipo {
	case "put":
		return estado{o.Valor, true}, true
	case "del":
		return estado{}, o.SemResposta || o.Existe == e.existe
	default:
		if o.Existe != e.existe {
			return e, false
		}
		return e, !e.existe || o.Valor == e.valor
	}
}

type Resultado struct {
	Ok bool

	Chave string

	Total int
}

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

type evento struct {
	op        int
	fim       bool
	tempo     int64
	ant, prox *evento
	par       *evento
}

func verificarChave(ops []Op) bool {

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
