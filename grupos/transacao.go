package grupos

import (
	"crypto/rand"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/anac-borba/kv-raft/kv"
)

// ErrIncerta quer dizer que a decisão foi enviada e ninguém confirmou que chegou. A transação pode ter valido ou não.
var ErrIncerta = errors.New("não deu para saber se a transação foi confirmada")

// ErrDisputa quer dizer que o prazo acabou com outros mexendo nas mesmas chaves. Nada foi gravado.
var ErrDisputa = errors.New("muita gente mexendo nas mesmas chaves; nada foi gravado")

const (
	confirmada = "confirmada"
	desfeita   = "desfeita"
)

// coordenador faz uma transação por vez. A decisão da última fica no registro, na chave dele.
type coordenador struct {
	dona   string
	n      uint64
	ultima string
}

type visto map[string]time.Time

func (d *Distribuidor) pegar() *coordenador {
	d.mu.Lock()
	defer d.mu.Unlock()
	if n := len(d.livres); n > 0 {
		c := d.livres[n-1]
		d.livres = d.livres[:n-1]
		return c
	}
	return &coordenador{dona: rand.Text()}
}

func (d *Distribuidor) devolver(c *coordenador) {
	d.mu.Lock()
	d.livres = append(d.livres, c)
	d.mu.Unlock()
}

func chaveDecisao(dona string) string { return "tx-" + dona }

func lerDecisao(v string) (n uint64, decisao string) {
	a, b, _ := strings.Cut(v, ":")
	n, _ = strconv.ParseUint(a, 10, 64)
	return n, b
}

// decidir grava a decisão, se ninguém gravou outra antes. O registro é um cluster Raft, então a primeira vale para todos.
func (d *Distribuidor) decidir(dona string, n uint64, ultima, decisao string) (valeu string, atual string, err error) {
	quero := fmt.Sprintf("%d:%s", n, decisao)
	for {
		r, err := d.registro.Executar(kv.Comando{Op: "trocar", Chave: chaveDecisao(dona), Antes: ultima, Valor: quero}, d.Limite)
		if err != nil {
			return "", "", err
		}
		m, ja := lerDecisao(r.Valor)
		switch {
		case m == n:
			return ja, r.Valor, nil
		case m > n:
			return "", r.Valor, nil
		}
		ultima = r.Valor
	}
}

func emTodos(ids []int, f func(int) error) error {
	erros := make([]error, len(ids))
	var wg sync.WaitGroup
	for i, id := range ids {
		wg.Add(1)
		go func() { defer wg.Done(); erros[i] = f(id) }()
	}
	wg.Wait()
	return errors.Join(erros...)
}

func (d *Distribuidor) terminar(t kv.Trava, foi bool) error {
	return emTodos(t.Grupos, func(id int) error {
		g, err := d.grupo(id)
		if err != nil {
			return err
		}
		_, err = g.Executar(kv.Comando{Op: "terminar", Tx: &kv.Transacao{Trava: t, Confirmada: foi}}, d.Limite)
		return err
	})
}

// resolver termina a transação de outro cliente: segue a decisão que houver ou, se não houver nenhuma, desfaz.
func (d *Distribuidor) resolver(t kv.Trava) error {
	r, err := d.registro.Executar(kv.Comando{Op: "get", Chave: chaveDecisao(t.Dona)}, d.Limite)
	if err != nil {
		return err
	}
	n, valeu := lerDecisao(r.Valor)
	if n < t.N {
		if valeu, _, err = d.decidir(t.Dona, t.N, r.Valor, desfeita); err != nil {
			return err
		}
	}
	if n > t.N || valeu == "" {
		return nil
	}
	return d.terminar(t, valeu == confirmada)
}

func (d *Distribuidor) esperarTrava(t kv.Trava, vista visto, espera time.Duration) error {
	id := fmt.Sprint(t.Dona, "/", t.N)
	if vista[id].IsZero() {
		vista[id] = time.Now()
	}
	if time.Since(vista[id]) >= d.Paciencia {
		return d.resolver(t)
	}
	time.Sleep(espera/2 + mrand.N(espera))
	return nil
}

// Tentar grava tudo de uma vez se todas as comparações valerem no mesmo instante. Devolve falso, sem gravar nada, se alguma não valer.
func (d *Distribuidor) Tentar(compara, escreve map[string]kv.Celula, limite time.Duration) (bool, error) {
	if len(compara)+len(escreve) == 0 {
		return true, nil
	}
	fim, vista := time.Now().Add(limite), visto{}
	d.mu.Lock()
	m := d.mapa
	d.mu.Unlock()
	for espera := 2 * time.Millisecond; time.Now().Before(fim); espera = min(2*espera, 50*time.Millisecond) {
		if m == nil {
			var err error
			if m, _, err = d.ler(); err != nil {
				return false, err
			}
		}
		feita, mudou, err := d.umaVez(m, compara, escreve, fim)
		if err == nil && (feita || mudou) {
			return feita, nil
		}
		if o := new(kv.Ocupada); errors.As(err, &o) {
			if err := d.esperarTrava(o.Trava, vista, espera); err != nil {
				return false, err
			}
			continue
		}
		if err != nil && !errors.Is(err, kv.ErrFora) {
			return false, err
		}
		time.Sleep(espera)
		m = nil
	}
	return false, ErrDisputa
}

func (d *Distribuidor) umaVez(m *Mapa, compara, escreve map[string]kv.Celula, fim time.Time) (feita, mudou bool, err error) {
	partes := map[int]*kv.Transacao{}
	parte := func(chave string) *kv.Transacao {
		id := m.Donos[kv.FaixaDe(chave)]
		if partes[id] == nil {
			partes[id] = &kv.Transacao{Compara: map[string]kv.Celula{}, Escreve: map[string]kv.Celula{}}
		}
		return partes[id]
	}
	for k, v := range compara {
		parte(k).Compara[k] = v
	}
	for k, v := range escreve {
		parte(k).Escreve[k] = v
	}
	t := kv.Trava{}
	for id := range partes {
		if _, err := d.grupo(id); err != nil {
			return false, false, err
		}
		t.Grupos = append(t.Grupos, id)
	}

	c := d.pegar()
	c.n++
	t.Dona, t.N = c.dona, c.n
	encerrar := func(foi bool) {
		if d.terminar(t, foi) == nil {
			d.devolver(c)
		}
	}
	var mu sync.Mutex
	err = emTodos(t.Grupos, func(id int) error {
		p := partes[id]
		p.Trava = t
		r, err := d.grupos[id].Executar(kv.Comando{Op: "preparar", Tx: p}, min(d.Limite, time.Until(fim)))
		if err == nil && r.Valor == kv.Mudou {
			mu.Lock()
			mudou = true
			mu.Unlock()
		} else if err == nil && r.Valor != kv.Preparada {
			return fmt.Errorf("%w: %s", kv.ErrFora, r.Valor)
		}
		return err
	})
	if queda := d.passo("preparou"); queda != nil {
		return false, false, queda
	}
	if err != nil || mudou {
		encerrar(false)
		return false, mudou, err
	}
	valeu, atual, err := d.decidir(c.dona, c.n, c.ultima, confirmada)
	if err != nil {
		return false, false, fmt.Errorf("%w: %w", ErrIncerta, err)
	}
	if queda := d.passo("decidiu"); queda != nil {
		return false, false, queda
	}
	c.ultima = atual
	encerrar(valeu == confirmada)
	return valeu == confirmada, false, nil
}

// Tx junta o que foi lido e o que vai ser gravado. Nada sai daqui antes do fim da função que a recebeu.
type Tx struct {
	d       *Distribuidor
	fim     time.Time
	lidas   map[string]kv.Celula
	escreve map[string]kv.Celula
}

func (t *Tx) Ler(chave string) (kv.Celula, error) {
	if v, ok := t.escreve[chave]; ok {
		return v, nil
	}
	if v, ok := t.lidas[chave]; ok {
		return v, nil
	}
	r, err := t.d.Executar(kv.Comando{Op: "get", Chave: chave}, time.Until(t.fim))
	if err != nil {
		return kv.Celula{}, err
	}
	t.lidas[chave] = kv.Celula{Valor: r.Valor, Existe: r.Existe}
	return t.lidas[chave], nil
}

func (t *Tx) Gravar(chave, valor string) { t.escreve[chave] = kv.Celula{Valor: valor, Existe: true} }
func (t *Tx) Apagar(chave string)        { t.escreve[chave] = kv.Celula{} }

// Transacao roda f e grava tudo de uma vez. Se algo que f leu mudou no meio, roda f de novo.
func (d *Distribuidor) Transacao(limite time.Duration, f func(*Tx) error) error {
	fim := time.Now().Add(limite)
	for espera := time.Millisecond; time.Now().Before(fim); espera = min(2*espera, 40*time.Millisecond) {
		t := &Tx{d: d, fim: fim, lidas: map[string]kv.Celula{}, escreve: map[string]kv.Celula{}}
		if err := f(t); err != nil {
			return err
		}
		if foi, err := d.Tentar(t.lidas, t.escreve, time.Until(fim)); foi || err != nil {
			return err
		}
		time.Sleep(mrand.N(2 * espera))
	}
	return ErrDisputa
}
