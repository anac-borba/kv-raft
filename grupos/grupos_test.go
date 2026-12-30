package grupos

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anac-borba/kv-raft/kv"
	"github.com/anac-borba/kv-raft/lin"
	"github.com/anac-borba/kv-raft/raft"
	"github.com/anac-borba/kv-raft/sim"
)

type simulado struct{ *sim.Cluster }

func (s simulado) Executar(c kv.Comando, limite time.Duration) (kv.Resultado, error) {
	fim := time.Now().Add(limite)
	ultimo := kv.ErrTempo
	for time.Now().Before(fim) {
		id := s.Lider()
		if id == 0 {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		r, err := s.Loja(id).Executar(c, min(time.Until(fim), 500*time.Millisecond))
		if err == nil || errors.Is(err, kv.ErrFora) || errors.As(err, new(*kv.Ocupada)) {
			return r, err
		}
		ultimo = err
		time.Sleep(10 * time.Millisecond)
	}
	return kv.Resultado{}, ultimo
}

func montar(t testing.TB, n int) (*Distribuidor, map[int]simulado) {
	t.Helper()
	novo := func() simulado {
		c := sim.Novo(sim.Opcoes{Nos: 3, AtrasoMin: time.Millisecond, AtrasoMax: 3 * time.Millisecond, LimiteLog: 200, LimiteMudancas: 100_000,
			Raft: raft.Config{EleicaoMin: 150 * time.Millisecond, EleicaoMax: 300 * time.Millisecond, Batimento: 30 * time.Millisecond, MaxEntradasPorEnvio: 64}})
		t.Cleanup(c.Encerrar)
		return simulado{c}
	}
	clusters, gs := map[int]simulado{}, map[int]Grupo{}
	for i := 1; i <= n; i++ {
		clusters[i] = novo()
		gs[i] = clusters[i]
	}
	d := Novo(novo(), gs)
	if err := d.Iniciar(1); err != nil {
		t.Fatal(err)
	}
	return d, clusters
}

func deve(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func gravar(t testing.TB, d *Distribuidor, chave, valor string) {
	t.Helper()
	_, err := d.Executar(kv.Comando{Op: "put", Chave: chave, Valor: valor}, 3*time.Second)
	deve(t, err)
}

func TestEquilibrarEspalhaEGuardaTudo(t *testing.T) {
	d, clusters := montar(t, 3)
	for i := range 200 {
		gravar(t, d, fmt.Sprint("chave", i), fmt.Sprint(i))
	}
	n, err := d.Equilibrar()
	deve(t, err)
	if n != 42 {
		t.Errorf("moveu %d faixas, e o mínimo são 42", n)
	}
	for i := range 200 {
		r, err := d.Executar(kv.Comando{Op: "get", Chave: fmt.Sprint("chave", i)}, 3*time.Second)
		deve(t, err)
		if r.Valor != fmt.Sprint(i) {
			t.Fatalf("chave%d voltou como %q", i, r.Valor)
		}
	}
	total := 0
	for id, c := range clusters {
		tem := len(c.Loja(c.Lider()).Copia())
		if tem < 30 {
			t.Errorf("grupo %d ficou só com %d chaves", id, tem)
		}
		total += tem
	}
	if total != 200 {
		t.Errorf("os grupos guardam %d chaves no total, e deviam ser 200", total)
	}
}

func TestQuedaDeQuemMoveEmQualquerPasso(t *testing.T) {
	d, _ := montar(t, 2)
	caiu := errors.New("caiu")
	for i, passo := range []string{"anunciou", "soltou", "recebeu", "registrou"} {
		chave := fmt.Sprint("k", i)
		faixa := kv.FaixaDe(chave)
		gravar(t, d, chave, "antes")
		d.parar = func(p string) error {
			if p == passo {
				return caiu
			}
			return nil
		}
		if err := d.Mover(faixa, 2); !errors.Is(err, caiu) {
			t.Fatalf("%s: esperava a queda, veio %v", passo, err)
		}
		outro := Novo(d.registro, d.grupos)
		deve(t, outro.Retomar())
		r, err := outro.Executar(kv.Comando{Op: "get", Chave: chave}, 3*time.Second)
		deve(t, err)
		m, err := outro.Mapa()
		deve(t, err)
		if r.Valor != "antes" || m.Donos[faixa] != 2 || m.Movendo != nil {
			t.Errorf("queda depois de %q: valor %q, dono %d, movendo %v", passo, r.Valor, m.Donos[faixa], m.Movendo)
		}
		d.parar = nil
	}
}

func TestPedidoRepetidoDepoisDaMudancaNaoContaDuasVezes(t *testing.T) {
	d, _ := montar(t, 2)
	pedido := kv.Comando{Op: "put", Chave: "x", Valor: "1", Cliente: "ana", Seq: 1}
	_, err := d.Executar(pedido, 3*time.Second)
	deve(t, err)
	_, err = d.Executar(kv.Comando{Op: "put", Chave: "x", Valor: "2", Cliente: "bia", Seq: 1}, 3*time.Second)
	deve(t, err)
	deve(t, d.Mover(kv.FaixaDe("x"), 2))
	_, err = d.Executar(pedido, 3*time.Second)
	deve(t, err)
	r, err := d.Executar(kv.Comando{Op: "get", Chave: "x"}, 3*time.Second)
	deve(t, err)
	if r.Valor != "2" {
		t.Errorf("a repetição do pedido antigo apagou uma escrita mais nova: %q", r.Valor)
	}
}

type recusaSoltar struct{ Grupo }

func (g recusaSoltar) Executar(c kv.Comando, limite time.Duration) (kv.Resultado, error) {
	if c.Op == "soltar" {
		return kv.Resultado{Valor: "a faixa é grande demais"}, nil
	}
	return g.Grupo.Executar(c, limite)
}

func TestMudancaRecusadaNaoTravaAsOutras(t *testing.T) {
	d, _ := montar(t, 2)
	gravar(t, d, "x", "1")
	bom := d.grupos[1]
	d.grupos[1] = recusaSoltar{bom}
	if err := d.Mover(kv.FaixaDe("x"), 2); err == nil || !strings.Contains(err.Error(), "grande demais") {
		t.Fatalf("esperava o motivo da recusa, veio %v", err)
	}
	d.grupos[1] = bom
	r, err := d.Executar(kv.Comando{Op: "get", Chave: "x"}, 3*time.Second)
	deve(t, err)
	if r.Valor != "1" {
		t.Error("a chave sumiu depois da recusa")
	}
	deve(t, d.Mover(kv.FaixaDe("x"), 2))
}

func em(wg *sync.WaitGroup, f func()) {
	wg.Add(1)
	go func() { defer wg.Done(); f() }()
}

type espelho struct {
	mu    sync.Mutex
	dados map[string]kv.Mudanca
	fora  int
}

func (e *espelho) receber(m kv.Mudanca) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if atual, ok := e.dados[m.Chave]; ok && !m.Depois(atual) {
		e.fora++
		return
	}
	e.dados[m.Chave] = m
}

func (e *espelho) vivos() map[string]string {
	e.mu.Lock()
	defer e.mu.Unlock()
	r := map[string]string{}
	for k, m := range e.dados {
		if m.Op == "put" {
			r[k] = m.Valor
		}
	}
	return r
}

func (e *espelho) seguir(ctx context.Context, c simulado) error {
	for desde, no := uint64(0), 1; ctx.Err() == nil; no = no%3 + 1 {
		espera, cancelar := context.WithTimeout(ctx, 40*time.Millisecond)
		ms, err := c.Loja(no).Mudancas(espera, desde, 50)
		cancelar()
		if err != nil {
			return err
		}
		for _, m := range ms {
			e.receber(m)
			desde = m.Indice
		}
	}
	return nil
}

func TestLinearizavelMudandoFaixasComFalhas(t *testing.T) {
	if testing.Short() {
		t.Skip("teste longo")
	}
	d, clusters := montar(t, 3)
	inicio := time.Now()
	agora := func() int64 { return int64(time.Since(inicio)) }
	chaves := []string{"a", "b", "c", "d"}

	copia := &espelho{dados: map[string]kv.Mudanca{}}
	ctx, encerrar := context.WithCancel(context.Background())
	var leitores sync.WaitGroup
	for _, c := range clusters {
		em(&leitores, func() {
			if err := copia.seguir(ctx, c); err != nil {
				t.Error(err)
			}
		})
	}

	var mu sync.Mutex
	var historico []lin.Op
	parar := make(chan struct{})
	var wg sync.WaitGroup
	for cli := 1; cli <= 5; cli++ {
		em(&wg, func() {
			aleat := rand.New(rand.NewSource(int64(cli)))
			meu := Novo(d.registro, d.grupos)
			for seq := uint64(1); ; seq++ {
				select {
				case <-parar:
					return
				default:
				}
				c := kv.Comando{Op: "get", Chave: chaves[aleat.Intn(len(chaves))], Cliente: fmt.Sprint("c", cli), Seq: seq}
				if cli > 3 {
					time.Sleep(4 * time.Millisecond)
				} else if r := aleat.Intn(10); r < 4 {
					c.Op, c.Valor = "put", fmt.Sprintf("%d-%d", cli, seq)
				} else if r == 4 {
					c.Op = "del"
				}
				op := lin.Op{Cliente: cli, Inicio: agora(), Tipo: c.Op, Chave: c.Chave, Valor: c.Valor}
				r, err := meu.Executar(c, time.Second)
				op.Fim, op.Existe = agora(), r.Existe
				if err != nil {
					if c.Op == "get" {
						continue
					}
					op.Fim, op.SemResposta = lin.Pendente, true
				} else if c.Op == "get" {
					op.Valor = r.Valor
				}
				mu.Lock()
				historico = append(historico, op)
				mu.Unlock()
			}
		})
	}

	mudou := 0
	em(&wg, func() {
		aleat := rand.New(rand.NewSource(7))
		for {
			select {
			case <-parar:
				return
			default:
			}
			quem := Novo(d.registro, d.grupos)
			quem.parar = func(string) error {
				if aleat.Intn(6) == 0 {
					return errors.New("caiu")
				}
				return nil
			}
			if quem.Mover(kv.FaixaDe(chaves[aleat.Intn(len(chaves))]), 1+aleat.Intn(3)) == nil {
				mudou++
			}
			time.Sleep(30 * time.Millisecond)
		}
	})

	aleat := rand.New(rand.NewSource(42))
	for time.Since(inicio) < 6*time.Second {
		time.Sleep(500 * time.Millisecond)
		c := clusters[1+aleat.Intn(3)]
		switch aleat.Intn(3) {
		case 0:
			c.Derrubar(1 + aleat.Intn(3))
		case 1:
			c.Particionar(1 + aleat.Intn(3))
		default:
			c.Curar()
			for id := 1; id <= 3; id++ {
				c.Religar(id)
			}
		}
	}
	for _, c := range clusters {
		c.Curar()
		for id := 1; id <= 3; id++ {
			c.Religar(id)
		}
	}
	close(parar)
	wg.Wait()
	deve(t, d.Retomar())

	r := lin.Verificar(historico)
	t.Logf("%d operações e %d mudanças de faixa", r.Total, mudou)
	if len(historico) < 300 || mudou < 10 {
		t.Fatal("poucas operações ou mudanças para concluir algo")
	}
	if !r.Ok {
		t.Fatalf("o histórico não é linearizável na chave %q", r.Chave)
	}

	certo := map[string]string{}
	for _, chave := range chaves {
		v, err := d.Executar(kv.Comando{Op: "get", Chave: chave}, 5*time.Second)
		deve(t, err)
		if v.Existe {
			certo[chave] = v.Valor
		}
	}
	for fim := time.Now().Add(5 * time.Second); !maps.Equal(copia.vivos(), certo) && time.Now().Before(fim); {
		time.Sleep(20 * time.Millisecond)
	}
	encerrar()
	leitores.Wait()
	if v := copia.vivos(); !maps.Equal(v, certo) {
		t.Errorf("a cópia feita pelas mudanças ficou %v, e o banco tem %v", v, certo)
	}
}
