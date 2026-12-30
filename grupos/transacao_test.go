package grupos

import (
	"errors"
	"fmt"
	"math/rand"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anac-borba/kv-raft/kv"
)

func espalhar(t testing.TB, n int) (*Distribuidor, map[int]simulado) {
	t.Helper()
	d, clusters := montar(t, n)
	_, err := d.Equilibrar()
	deve(t, err)
	return d, clusters
}

func emGruposDiferentes(t testing.TB, d *Distribuidor) (string, string) {
	t.Helper()
	m, err := d.Mapa()
	deve(t, err)
	for i := 0; ; i++ {
		if k := fmt.Sprint("k", i); m.Donos[kv.FaixaDe(k)] != m.Donos[kv.FaixaDe("a")] {
			return "a", k
		}
	}
}

func valor(t testing.TB, d *Distribuidor, chave string) string {
	t.Helper()
	r, err := d.Executar(kv.Comando{Op: "get", Chave: chave}, 5*time.Second)
	deve(t, err)
	return r.Valor
}

func transferir(d *Distribuidor, de, para string, n int, limite time.Duration) error {
	return d.Transacao(limite, func(t *Tx) error {
		saldos := [2]int{}
		for i, k := range []string{de, para} {
			v, err := t.Ler(k)
			if err != nil {
				return err
			}
			saldos[i], _ = strconv.Atoi(v.Valor)
		}
		t.Gravar(de, fmt.Sprint(saldos[0]-n))
		t.Gravar(para, fmt.Sprint(saldos[1]+n))
		return nil
	})
}

func TestTransacaoGravaTudoOuNada(t *testing.T) {
	d, _ := espalhar(t, 3)
	a, b := emGruposDiferentes(t, d)
	gravar(t, d, a, "100")
	gravar(t, d, b, "0")
	deve(t, transferir(d, a, b, 30, 5*time.Second))
	if va, vb := valor(t, d, a), valor(t, d, b); va != "70" || vb != "30" {
		t.Fatalf("saldos %s e %s", va, vb)
	}
	foi, err := d.Tentar(map[string]kv.Celula{a: {Valor: "70", Existe: true}, b: {Valor: "errado", Existe: true}}, map[string]kv.Celula{a: {Valor: "0", Existe: true}}, 5*time.Second)
	if foi || err != nil || valor(t, d, a) != "70" {
		t.Fatalf("gravou sem a comparação valer: %v %v", foi, err)
	}
	deve(t, d.Transacao(5*time.Second, func(t *Tx) error { t.Apagar(a); t.Gravar(b, "31"); return nil }))
	if r, _ := d.Executar(kv.Comando{Op: "get", Chave: a}, 5*time.Second); r.Existe || valor(t, d, b) != "31" {
		t.Fatal("apagar dentro da transação não valeu")
	}
}

func TestQuedaDeQuemCoordenaEmQualquerPasso(t *testing.T) {
	d, clusters := espalhar(t, 3)
	a, b := emGruposDiferentes(t, d)
	caiu := errors.New("caiu")
	for passo, certo := range map[string]string{"preparou": "antes", "decidiu": "depois"} {
		gravar(t, d, a, "antes")
		gravar(t, d, b, "antes")
		cai := Novo(d.registro, d.grupos)
		cai.parar = func(p string) error {
			if p == passo {
				return caiu
			}
			return nil
		}
		if err := cai.Transacao(5*time.Second, func(t *Tx) error { t.Gravar(a, "depois"); t.Gravar(b, "depois"); return nil }); !errors.Is(err, caiu) {
			t.Fatalf("%s: esperava a queda, veio %v", passo, err)
		}
		d.Paciencia = 50 * time.Millisecond
		if va, vb := valor(t, d, a), valor(t, d, b); va != certo || vb != certo {
			t.Errorf("queda depois de %q: ficou %q e %q, e deviam ser %q", passo, va, vb, certo)
		}
		gravar(t, d, a, "livre")
		for id, c := range clusters {
			for fim := time.Now().Add(2 * time.Second); c.Loja(c.Lider()).Presas() != 0; time.Sleep(5 * time.Millisecond) {
				if time.Now().After(fim) {
					t.Fatalf("%s: o grupo %d ficou com uma transação presa", passo, id)
				}
			}
		}
	}
}

func TestPreparoAtrasadoNaoPrendeNada(t *testing.T) {
	d, clusters := espalhar(t, 2)
	a, _ := emGruposDiferentes(t, d)
	m, err := d.Mapa()
	deve(t, err)
	dono := m.Donos[kv.FaixaDe(a)]
	tr := &kv.Transacao{Trava: kv.Trava{Dona: "x", N: 1, Grupos: []int{dono}}, Escreve: map[string]kv.Celula{a: {Valor: "1", Existe: true}}}
	mandar := func(op string, foi bool) string {
		c := *tr
		c.Confirmada = foi
		r, err := clusters[dono].Executar(kv.Comando{Op: op, Tx: &c}, 3*time.Second)
		deve(t, err)
		return r.Valor
	}
	if v := mandar("preparar", false); v != kv.Preparada {
		t.Fatal(v)
	}
	mandar("terminar", true)
	gravar(t, d, a, "2")
	if v := mandar("preparar", false); v != kv.Encerrada {
		t.Errorf("o preparo repetido respondeu %q", v)
	}
	mandar("terminar", true)
	if v := valor(t, d, a); v != "2" {
		t.Errorf("a transação antiga passou por cima de uma escrita mais nova: %q", v)
	}
}

func TestFaixaComTransacaoEsperaParaMudar(t *testing.T) {
	d, _ := espalhar(t, 2)
	a, b := emGruposDiferentes(t, d)
	cai := Novo(d.registro, d.grupos)
	cai.parar = func(p string) error {
		if p == "decidiu" {
			return errors.New("caiu")
		}
		return nil
	}
	cai.Transacao(5*time.Second, func(t *Tx) error { t.Gravar(a, "1"); t.Gravar(b, "1"); return nil })
	d.Paciencia = 50 * time.Millisecond
	m, _ := d.Mapa()
	deve(t, d.Mover(kv.FaixaDe(a), 3-m.Donos[kv.FaixaDe(a)]))
	if va, vb := valor(t, d, a), valor(t, d, b); va != "1" || vb != "1" {
		t.Fatalf("a mudança de faixa perdeu a transação: %q e %q", va, vb)
	}
}

func TestDinheiroNaoApareceNemSomeComFalhas(t *testing.T) {
	if testing.Short() {
		t.Skip("teste longo")
	}
	d, clusters := espalhar(t, 3)
	contas := []string{"a", "b", "c", "d", "e", "f"}
	for _, k := range contas {
		gravar(t, d, k, "100")
	}
	parar, inicio := make(chan struct{}), time.Now()
	var wg sync.WaitGroup
	var feitas, quedas, somas atomic.Int64
	viva := func() bool {
		select {
		case <-parar:
			return false
		default:
			return true
		}
	}
	for cli := range 3 {
		em(&wg, func() {
			aleat := rand.New(rand.NewSource(int64(cli)))
			for viva() {
				meu := Novo(d.registro, d.grupos)
				meu.Paciencia = 100 * time.Millisecond
				meu.parar = func(string) error {
					if aleat.Intn(14) == 0 {
						return errors.New("caiu")
					}
					return nil
				}
				for viva() {
					time.Sleep(time.Duration(aleat.Intn(60)) * time.Millisecond)
					i := aleat.Intn(len(contas))
					j := i/3*3 + (i+1+aleat.Intn(2))%3
					if err := transferir(meu, contas[i], contas[j], 1+aleat.Intn(20), 2*time.Second); err == nil {
						feitas.Add(1)
					} else if err.Error() == "caiu" {
						quedas.Add(1)
						break
					}
				}
			}
		})
	}
	em(&wg, func() {
		meu := Novo(d.registro, d.grupos)
		meu.Paciencia = 100 * time.Millisecond
		for vez := 0; viva(); vez++ {
			soma, lidas := 0, map[string]string{}
			err := meu.Transacao(3*time.Second, func(t *Tx) error {
				soma = 0
				for _, k := range contas[vez%2*3:][:3] {
					v, err := t.Ler(k)
					if err != nil {
						return err
					}
					n, _ := strconv.Atoi(v.Valor)
					soma, lidas[k] = soma+n, v.Valor
				}
				return nil
			})
			if err == nil {
				if somas.Add(1); soma != 300 {
					t.Errorf("uma leitura viu %d no total: %v", soma, lidas)
				}
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
	em(&wg, func() {
		aleat := rand.New(rand.NewSource(7))
		for viva() {
			quem := Novo(d.registro, d.grupos)
			quem.Paciencia = 100 * time.Millisecond
			quem.Mover(kv.FaixaDe(contas[aleat.Intn(len(contas))]), 1+aleat.Intn(3))
			time.Sleep(60 * time.Millisecond)
		}
	})
	aleat := rand.New(rand.NewSource(42))
	for time.Since(inicio) < 8*time.Second {
		time.Sleep(400 * time.Millisecond)
		c := clusters[1+aleat.Intn(3)]
		switch aleat.Intn(3) {
		case 0:
			c.Derrubar(1 + aleat.Intn(3))
		case 1:
			c.Particionar(1 + aleat.Intn(3))
		default:
			curar(c)
		}
	}
	for _, c := range clusters {
		curar(c)
	}
	close(parar)
	wg.Wait()
	d.Paciencia = 50 * time.Millisecond
	deve(t, d.Retomar())
	soma := 0
	for _, k := range contas {
		n, _ := strconv.Atoi(valor(t, d, k))
		soma += n
	}
	t.Logf("%d transferências, %d quedas de quem coordenava, %d somas conferidas no meio", feitas.Load(), quedas.Load(), somas.Load())
	if soma != 600 {
		t.Errorf("começou com 600 e terminou com %d", soma)
	}
	if feitas.Load() < 30 || quedas.Load() < 3 || somas.Load() < 5 {
		t.Error("pouca coisa aconteceu para concluir algo")
	}
}

func curar(c simulado) {
	c.Curar()
	for id := 1; id <= 3; id++ {
		c.Religar(id)
	}
}
