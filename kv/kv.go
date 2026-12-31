package kv

import (
	"encoding/json"
	"errors"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/anac-borba/kv-raft/raft"
)

var (
	ErrNaoLider = errors.New("este nó não é o líder")
	ErrTempo    = errors.New("tempo esgotado esperando a confirmação")
	ErrPerdeu   = errors.New("a liderança mudou antes da confirmação")
	ErrFora     = errors.New("esta chave pertence a outro grupo")
)

type Comando struct {
	Op    string `json:"op"`
	Chave string `json:"chave"`
	Valor string `json:"valor,omitempty"`

	Cliente string `json:"cliente,omitempty"`
	Seq     uint64 `json:"seq,omitempty"`

	Antes string `json:"antes,omitempty"`
	Faixa int    `json:"faixa,omitempty"`
	Epoca uint64 `json:"epoca,omitempty"`

	// Prazo é em quantos milissegundos a chave vence, e Agora, o relógio de quem recebeu o pedido.
	Prazo int64 `json:"prazo,omitempty"`
	Agora int64 `json:"agora,omitempty"`

	Ate    string `json:"ate,omitempty"`
	Limite int    `json:"limite,omitempty"`

	Tx *Transacao
}

type texto string

func (t texto) MarshalJSON() ([]byte, error) {
	if utf8.ValidString(string(t)) {
		return json.Marshal(string(t))
	}
	return json.Marshal(map[string][]byte{"b64": []byte(t)})
}

func (t *texto) UnmarshalJSON(b []byte) error {
	if len(b) > 0 && b[0] == '{' {
		var m struct {
			B64 []byte `json:"b64"`
		}
		err := json.Unmarshal(b, &m)
		*t = texto(m.B64)
		return err
	}
	return json.Unmarshal(b, (*string)(t))
}

type comandoJSON struct {
	Op      string `json:"op"`
	Chave   string `json:"chave"`
	Valor   texto  `json:"valor,omitempty"`
	Cliente string `json:"cliente,omitempty"`
	Seq     uint64 `json:"seq,omitempty"`
	Antes   texto  `json:"antes,omitempty"`
	Faixa   int    `json:"faixa,omitempty"`
	Epoca   uint64 `json:"epoca,omitempty"`
	Prazo   int64  `json:"prazo,omitempty"`
	Agora   int64  `json:"agora,omitempty"`
	Ate     string `json:"ate,omitempty"`
	Limite  int    `json:"limite,omitempty"`

	Tx *transacaoJSON `json:"tx,omitempty"`
}

func (c Comando) MarshalJSON() ([]byte, error) {
	return json.Marshal(comandoJSON{c.Op, c.Chave, texto(c.Valor), c.Cliente, c.Seq, texto(c.Antes), c.Faixa, c.Epoca, c.Prazo, c.Agora, c.Ate, c.Limite, c.Tx.paraJSON()})
}

func (c *Comando) UnmarshalJSON(b []byte) error {
	var j comandoJSON
	err := json.Unmarshal(b, &j)
	*c = Comando{j.Op, j.Chave, string(j.Valor), j.Cliente, j.Seq, string(j.Antes), j.Faixa, j.Epoca, j.Prazo, j.Agora, j.Ate, j.Limite, j.Tx.deJSON()}
	return err
}

type ultimoPedido struct {
	Seq uint64    `json:"seq"`
	Res Resultado `json:"res"`
}

type foto struct {
	Dados    map[string]texto        `json:"dados"`
	Clientes map[string]ultimoPedido `json:"clientes"`

	Indice    uint64          `json:"indice,omitempty"`
	Divisao   *divisao        `json:"divisao,omitempty"`
	Historico *historicoSalvo `json:"historico,omitempty"`

	Transacoes *transacoes `json:"transacoes,omitempty"`

	Prazos  map[string]int64 `json:"prazos,omitempty"`
	Relogio int64            `json:"relogio,omitempty"`
}

type Resultado struct {
	Valor  string
	Existe bool

	fora  bool
	trava *Trava
}

type resultadoJSON struct {
	Valor  texto
	Existe bool
}

func (r Resultado) MarshalJSON() ([]byte, error) {
	return json.Marshal(resultadoJSON{texto(r.Valor), r.Existe})
}

func (r *Resultado) UnmarshalJSON(b []byte) error {
	var j resultadoJSON
	err := json.Unmarshal(b, &j)
	*r = Resultado{Valor: string(j.Valor), Existe: j.Existe}
	return err
}

type espera struct {
	termo uint64
	ch    chan Resultado
}

type Loja struct {
	mu       sync.Mutex
	dados    map[string]texto
	clientes map[string]ultimoPedido
	esperas  map[uint64]espera
	no       *raft.No
	aplicado uint64

	divisao    *divisao
	historico  historico
	transacoes transacoes

	prazos  map[string]int64
	relogio int64
	ordem   []string

	LimiteLog  int
	ultimaFoto uint64

	// LimiteMudancas é quantas mudanças ficam guardadas para quem acompanha o banco. Zero desliga.
	LimiteMudancas int
}

func NovaLoja() *Loja {
	l := &Loja{dados: map[string]texto{}, clientes: map[string]ultimoPedido{}, esperas: map[uint64]espera{}, prazos: map[string]int64{}}
	l.transacoes.preparar()
	return l
}

func (l *Loja) Conectar(n *raft.No) { l.mu.Lock(); l.no = n; l.mu.Unlock() }

func (l *Loja) Aplicar(indice, termo uint64, cmd []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.aplicado = indice
	l.historico.comecar(indice)
	var res Resultado
	var c Comando
	if len(cmd) > 0 && json.Unmarshal(cmd, &c) == nil {
		if u, ok := l.clientes[c.Cliente]; c.Cliente != "" && ok && c.Seq <= u.Seq {

			res = u.Res
			goto responder
		}
		if ehDeChave(c.Op) && !l.divisao.tem(c.Chave) {
			res.fora = true
			goto responder
		}
		if ehDeChave(c.Op) {
			if res.trava = l.transacoes.bloqueia(c.Op, c.Chave); res.trava != nil {
				goto responder
			}
		}
		switch c.Op {
		case "put":
			l.gravar(indice, c.Chave, c.Valor)
			l.marcarPrazo(c)
			res = Resultado{Valor: c.Valor, Existe: true}
		case "vencer":
			l.vencer(indice, c.Agora)
		case "trocar":
			atual := l.dados[c.Chave]
			if res = (Resultado{Valor: string(atual)}); string(atual) == c.Antes {
				l.gravar(indice, c.Chave, c.Valor)
				res = Resultado{Valor: c.Valor, Existe: true}
			}
		case "del":
			res.Existe = l.apagar(indice, c.Chave)
		case "preparar", "terminar":
			res = l.transacionar(indice, c)
		case "particionar", "soltar", "receber", "esquecer":
			res = l.mudarDivisao(c)
		case "get":
			v, existe := l.dados[c.Chave]
			res = Resultado{Valor: string(v), Existe: existe}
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
			close(e.ch)
		}
	}
	if l.LimiteLog > 0 && l.no != nil && indice-l.ultimaFoto >= uint64(l.LimiteLog) {
		l.ultimaFoto = indice
		f, _ := json.Marshal(foto{Dados: l.dados, Clientes: l.clientes, Indice: indice, Divisao: l.divisao, Historico: l.historico.salvar(), Transacoes: &l.transacoes, Prazos: l.prazos, Relogio: l.relogio})
		l.no.Compactar(indice, f)
	}
}

func (l *Loja) Restaurar(b []byte) {
	f := foto{}
	if json.Unmarshal(b, &f) != nil || f.Dados == nil {

		f = foto{Dados: map[string]texto{}}
		if json.Unmarshal(b, &f.Dados) != nil {
			return
		}
	}
	if f.Clientes == nil {
		f.Clientes = map[string]ultimoPedido{}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.dados, l.clientes, l.divisao = f.Dados, f.Clientes, f.Divisao
	l.prazos, l.relogio, l.ordem = f.Prazos, f.Relogio, nil
	if l.prazos == nil {
		l.prazos = map[string]int64{}
	}
	l.transacoes = transacoes{}
	if f.Transacoes != nil {
		l.transacoes = *f.Transacoes
	}
	l.transacoes.preparar()
	l.historico.restaurar(f.Historico, f.Indice)
	l.aplicado = max(l.aplicado, f.Indice)
}

func (l *Loja) Ler(chave string, limite time.Duration) (r Resultado, err error) {
	falhou := l.noPresente(limite, func() {
		v, existe := l.dados[chave]
		if r = (Resultado{Valor: string(v), Existe: existe}); !l.divisao.tem(chave) {
			r, err = Resultado{}, ErrFora
		} else if trava := l.transacoes.bloqueia("get", chave); trava != nil {
			r, err = Resultado{}, &Ocupada{*trava}
		}
	})
	if falhou != nil {
		return Resultado{}, falhou
	}
	return r, err
}

// noPresente chama ver com a trava na mão, depois de confirmar que este nó ainda é o líder e já aplicou tudo o que foi confirmado até o pedido.
func (l *Loja) noPresente(limite time.Duration, ver func()) error {
	l.mu.Lock()
	n := l.no
	l.mu.Unlock()
	if n == nil {
		return ErrNaoLider
	}
	fim := time.Now().Add(limite)
	for {
		ri, ok := n.LerIndice(time.Until(fim))
		if ok {
			for time.Now().Before(fim) {
				l.mu.Lock()
				if l.aplicado >= ri {
					ver()
					l.mu.Unlock()
					return nil
				}
				l.mu.Unlock()
				time.Sleep(2 * time.Millisecond)
			}
			return ErrTempo
		}
		if n.Situacao().Papel != raft.Lider.String() {
			return ErrNaoLider
		}

		if time.Now().After(fim) {
			return ErrTempo
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (l *Loja) Executar(c Comando, limite time.Duration) (Resultado, error) {
	if c.Op == "get" {
		return l.Ler(c.Chave, limite)
	}
	if c.Op == "listar" {
		p, err := l.Listar(c.Chave, c.Ate, c.Limite, limite)
		if err != nil {
			return Resultado{}, err
		}
		b, err := json.Marshal(p)
		return Resultado{Valor: string(b), Existe: true}, err
	}
	if c.Prazo > 0 {
		c.Agora = time.Now().UnixMilli()
	}
	b, _ := json.Marshal(c)
	l.mu.Lock()
	n := l.no
	l.mu.Unlock()
	if n == nil {
		return Resultado{}, ErrNaoLider
	}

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
		if r.fora {
			return Resultado{}, ErrFora
		}
		if r.trava != nil {
			return Resultado{}, &Ocupada{*r.trava}
		}
		return r, nil
	case <-time.After(limite):
		l.mu.Lock()
		delete(l.esperas, idx)
		l.mu.Unlock()
		return Resultado{}, ErrTempo
	}
}

func (l *Loja) Copia() map[string]string {
	l.mu.Lock()
	defer l.mu.Unlock()
	c := make(map[string]string, len(l.dados))
	for k, v := range l.dados {
		c[k] = string(v)
	}
	return c
}
