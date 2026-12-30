// Package grupos divide as chaves entre vários clusters Raft independentes e move faixas de um para outro sem perder escrita.
package grupos

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/anac-borba/kv-raft/kv"
)

const chaveMapa = "mapa"

var ErrSemMapa = errors.New("as chaves ainda não foram divididas entre os grupos")

// Grupo é um cluster Raft inteiro, visto de fora.
type Grupo interface {
	Executar(c kv.Comando, limite time.Duration) (kv.Resultado, error)
}

type Movimento struct {
	Faixa int    `json:"faixa"`
	De    int    `json:"de"`
	Para  int    `json:"para"`
	Epoca uint64 `json:"epoca"`
}

type Mapa struct {
	Versao  uint64            `json:"versao"`
	Donos   [kv.Faixas]int    `json:"donos"`
	Epocas  [kv.Faixas]uint64 `json:"epocas"`
	Movendo *Movimento        `json:"movendo,omitempty"`
}

type Distribuidor struct {
	registro Grupo
	grupos   map[int]Grupo
	Limite   time.Duration

	mu   sync.Mutex
	mapa *Mapa

	// parar interrompe a mudança depois de cada passo, para os testes derrubarem quem está movendo.
	parar func(passo string) error

	// Paciencia é quanto tempo uma transação alheia pode segurar uma chave antes de outro cliente terminá-la.
	Paciencia time.Duration
	livres    []*coordenador
}

func Novo(registro Grupo, grupos map[int]Grupo) *Distribuidor {
	return &Distribuidor{registro: registro, grupos: grupos, Limite: 5 * time.Second, Paciencia: time.Second}
}

func (d *Distribuidor) grupo(id int) (Grupo, error) {
	if g, ok := d.grupos[id]; ok {
		return g, nil
	}
	return nil, fmt.Errorf("não conheço o grupo %d", id)
}

func (d *Distribuidor) ler() (*Mapa, string, error) {
	r, err := d.registro.Executar(kv.Comando{Op: "get", Chave: chaveMapa}, d.Limite)
	if err != nil {
		return nil, "", err
	}
	if !r.Existe {
		return nil, "", ErrSemMapa
	}
	m := &Mapa{}
	if err := json.Unmarshal([]byte(r.Valor), m); err != nil {
		return nil, "", err
	}
	d.lembrar(m)
	return m, r.Valor, nil
}

func (d *Distribuidor) lembrar(m *Mapa) {
	d.mu.Lock()
	if d.mapa == nil || m.Versao > d.mapa.Versao {
		d.mapa = m
	}
	d.mu.Unlock()
}

func (d *Distribuidor) Mapa() (*Mapa, error) {
	m, _, err := d.ler()
	return m, err
}

func (d *Distribuidor) trocar(antes string, m *Mapa) (bool, error) {
	m.Versao++
	b, _ := json.Marshal(m)
	r, err := d.registro.Executar(kv.Comando{Op: "trocar", Chave: chaveMapa, Antes: antes, Valor: string(b)}, d.Limite)
	if err != nil {
		return false, err
	}
	if r.Valor == string(b) {
		d.lembrar(m)
		return true, nil
	}
	return false, nil
}

// Iniciar divide as chaves pela primeira vez. O grupo dono fica com todas as faixas, inclusive com o que já guardava.
func (d *Distribuidor) Iniciar(dono int) error {
	if _, err := d.grupo(dono); err != nil {
		return err
	}
	if _, _, err := d.ler(); !errors.Is(err, ErrSemMapa) {
		return err
	}
	for id, g := range d.grupos {
		c := kv.Comando{Op: "particionar", Valor: "nenhuma"}
		if id == dono {
			c.Valor = "todas"
		}
		if _, err := g.Executar(c, d.Limite); err != nil {
			return err
		}
	}
	m := &Mapa{}
	for f := range m.Donos {
		m.Donos[f], m.Epocas[f] = dono, 1
	}
	_, err := d.trocar("", m)
	return err
}

// Executar manda o comando ao grupo que cuida da chave. Se a faixa mudou de lugar, procura o dono novo.
func (d *Distribuidor) Executar(c kv.Comando, limite time.Duration) (kv.Resultado, error) {
	fim, faixa := time.Now().Add(limite), kv.FaixaDe(c.Chave)
	d.mu.Lock()
	m := d.mapa
	d.mu.Unlock()
	vista := visto{}
	for espera := 2 * time.Millisecond; ; espera = min(2*espera, 50*time.Millisecond) {
		if m == nil {
			var err error
			if m, _, err = d.ler(); err != nil {
				return kv.Resultado{}, err
			}
		}
		g, err := d.grupo(m.Donos[faixa])
		if err != nil {
			return kv.Resultado{}, err
		}
		r, err := g.Executar(c, time.Until(fim))
		if o := new(kv.Ocupada); errors.As(err, &o) && time.Now().Add(espera).Before(fim) {
			if err := d.esperarTrava(o.Trava, vista, espera); err != nil {
				return kv.Resultado{}, err
			}
			continue
		}
		if !errors.Is(err, kv.ErrFora) || time.Now().Add(espera).After(fim) {
			return r, err
		}
		time.Sleep(espera)
		m = nil
	}
}

// Mover passa uma faixa para outro grupo. Se alguém parou no meio de uma mudança, termina a dele primeiro.
func (d *Distribuidor) Mover(faixa, para int) error {
	if faixa < 0 || faixa >= kv.Faixas {
		return fmt.Errorf("a faixa vai de 0 a %d", kv.Faixas-1)
	}
	if _, err := d.grupo(para); err != nil {
		return err
	}
	for {
		m, antes, err := d.ler()
		if err != nil {
			return err
		}
		if m.Movendo != nil {
			if err := d.concluir(*m.Movendo); err != nil {
				return err
			}
			continue
		}
		if m.Donos[faixa] == para {
			return nil
		}
		novo := *m
		mov := Movimento{Faixa: faixa, De: m.Donos[faixa], Para: para, Epoca: m.Epocas[faixa] + 1}
		novo.Movendo = &mov
		foi, err := d.trocar(antes, &novo)
		if err != nil {
			return err
		}
		if foi {
			if err := d.passo("anunciou"); err != nil {
				return err
			}
			return d.concluir(mov)
		}
	}
}

// Retomar termina a mudança que ficou pela metade, se houver uma.
func (d *Distribuidor) Retomar() error {
	m, _, err := d.ler()
	if err != nil || m.Movendo == nil {
		return err
	}
	return d.concluir(*m.Movendo)
}

func (d *Distribuidor) passo(nome string) error {
	if d.parar == nil {
		return nil
	}
	return d.parar(nome)
}

func (d *Distribuidor) terminou(mov Movimento) (bool, error) {
	m, _, err := d.ler()
	return err == nil && (m.Movendo == nil || *m.Movendo != mov), err
}

func (d *Distribuidor) concluir(mov Movimento) error {
	de, err := d.grupo(mov.De)
	if err != nil {
		return err
	}
	para, err := d.grupo(mov.Para)
	if err != nil {
		return err
	}
	saiu, err := de.Executar(kv.Comando{Op: "soltar", Faixa: mov.Faixa, Epoca: mov.Epoca}, d.Limite)
	vista, fim := visto{}, time.Now().Add(d.Limite)
	for o := new(kv.Ocupada); errors.As(err, &o) && time.Now().Before(fim); {
		if err := d.esperarTrava(o.Trava, vista, 5*time.Millisecond); err != nil {
			return err
		}
		saiu, err = de.Executar(kv.Comando{Op: "soltar", Faixa: mov.Faixa, Epoca: mov.Epoca}, d.Limite)
	}
	if err != nil {
		return err
	}
	if !saiu.Existe {
		if fim, err := d.terminou(mov); fim || err != nil {
			return err
		}
		return d.desistir(mov, errors.New(saiu.Valor))
	}
	if err := d.passo("soltou"); err != nil {
		return err
	}
	chegou, err := para.Executar(kv.Comando{Op: "receber", Faixa: mov.Faixa, Epoca: mov.Epoca, Valor: saiu.Valor}, d.Limite)
	if err != nil {
		return err
	}
	if !chegou.Existe {
		if fim, err := d.terminou(mov); fim || err != nil {
			return err
		}
		return errors.New(chegou.Valor)
	}
	if err := d.passo("recebeu"); err != nil {
		return err
	}
	for {
		m, antes, err := d.ler()
		if err != nil {
			return err
		}
		if m.Movendo == nil || *m.Movendo != mov {
			break
		}
		novo := *m
		novo.Donos[mov.Faixa], novo.Epocas[mov.Faixa], novo.Movendo = mov.Para, mov.Epoca, nil
		if foi, err := d.trocar(antes, &novo); err != nil {
			return err
		} else if foi {
			break
		}
	}
	if err := d.passo("registrou"); err != nil {
		return err
	}
	_, err = de.Executar(kv.Comando{Op: "esquecer", Faixa: mov.Faixa, Epoca: mov.Epoca}, d.Limite)
	return err
}

// desistir desfaz o anúncio de uma mudança que o grupo de origem recusou. Nada saiu do lugar.
func (d *Distribuidor) desistir(mov Movimento, motivo error) error {
	m, antes, err := d.ler()
	if err != nil {
		return err
	}
	if m.Movendo != nil && *m.Movendo == mov {
		novo := *m
		novo.Movendo = nil
		if _, err := d.trocar(antes, &novo); err != nil {
			return err
		}
	}
	return motivo
}

// Equilibrar deixa os grupos com o mesmo número de faixas, movendo o mínimo possível. Devolve quantas mudaram.
func (d *Distribuidor) Equilibrar() (int, error) {
	if err := d.Retomar(); err != nil {
		return 0, err
	}
	for n := 0; ; n++ {
		m, _, err := d.ler()
		if err != nil {
			return n, err
		}
		conta := map[int][]int{}
		for id := range d.grupos {
			conta[id] = nil
		}
		for f, dono := range m.Donos {
			conta[dono] = append(conta[dono], f)
		}
		cheio, vazio := -1, -1
		for id, fs := range conta {
			if cheio < 0 || len(fs) > len(conta[cheio]) || (len(fs) == len(conta[cheio]) && id < cheio) {
				cheio = id
			}
			if vazio < 0 || len(fs) < len(conta[vazio]) || (len(fs) == len(conta[vazio]) && id < vazio) {
				vazio = id
			}
		}
		if len(conta[cheio])-len(conta[vazio]) <= 1 {
			return n, nil
		}
		if err := d.Mover(conta[cheio][0], vazio); err != nil {
			return n, err
		}
	}
}
