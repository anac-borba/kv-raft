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
)

type Comando struct {
	Op    string `json:"op"`
	Chave string `json:"chave"`
	Valor string `json:"valor,omitempty"`

	Cliente string `json:"cliente,omitempty"`
	Seq     uint64 `json:"seq,omitempty"`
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
}

func (c Comando) MarshalJSON() ([]byte, error) {
	return json.Marshal(comandoJSON{c.Op, c.Chave, texto(c.Valor), c.Cliente, c.Seq})
}

func (c *Comando) UnmarshalJSON(b []byte) error {
	var j comandoJSON
	err := json.Unmarshal(b, &j)
	*c = Comando{j.Op, j.Chave, string(j.Valor), j.Cliente, j.Seq}
	return err
}

type ultimoPedido struct {
	Seq uint64    `json:"seq"`
	Res Resultado `json:"res"`
}

type foto struct {
	Dados    map[string]texto        `json:"dados"`
	Clientes map[string]ultimoPedido `json:"clientes"`
}

type Resultado struct {
	Valor  string
	Existe bool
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
	*r = Resultado{string(j.Valor), j.Existe}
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

	LimiteLog  int
	ultimaFoto uint64
}

func NovaLoja() *Loja {
	return &Loja{dados: map[string]texto{}, clientes: map[string]ultimoPedido{}, esperas: map[uint64]espera{}}
}

func (l *Loja) Conectar(n *raft.No) { l.mu.Lock(); l.no = n; l.mu.Unlock() }

func (l *Loja) Aplicar(indice, termo uint64, cmd []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.aplicado = indice
	var res Resultado
	var c Comando
	if len(cmd) > 0 && json.Unmarshal(cmd, &c) == nil {
		if u, ok := l.clientes[c.Cliente]; c.Cliente != "" && ok && c.Seq <= u.Seq {

			res = u.Res
			goto responder
		}
		switch c.Op {
		case "put":
			l.dados[c.Chave] = texto(c.Valor)
			res = Resultado{Valor: c.Valor, Existe: true}
		case "del":
			_, res.Existe = l.dados[c.Chave]
			delete(l.dados, c.Chave)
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
		f, _ := json.Marshal(foto{Dados: l.dados, Clientes: l.clientes})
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
	l.dados, l.clientes = f.Dados, f.Clientes
}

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
					return Resultado{Valor: string(v), Existe: existe}, nil
				}
				l.mu.Unlock()
				time.Sleep(2 * time.Millisecond)
			}
			return Resultado{}, ErrTempo
		}
		if n.Situacao().Papel != raft.Lider.String() {
			return Resultado{}, ErrNaoLider
		}

		if time.Now().After(fim) {
			return Resultado{}, ErrTempo
		}
		time.Sleep(5 * time.Millisecond)
	}
}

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

func (l *Loja) Copia() map[string]string {
	l.mu.Lock()
	defer l.mu.Unlock()
	c := make(map[string]string, len(l.dados))
	for k, v := range l.dados {
		c[k] = string(v)
	}
	return c
}
