package sim

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anac-borba/kv-raft/kv"
	"github.com/anac-borba/kv-raft/lin"
	"github.com/anac-borba/kv-raft/raft"
)

// TestTrocarTodosOsNos troca o cluster inteiro, um nó por vez, sem parar de escrever:
// começa com 1, 2 e 3, adiciona 4 e 5, remove 1 e 2 (um deles costuma ser o líder) e
// confere que nenhuma escrita confirmada se perdeu e que os nós novos têm tudo.
func TestTrocarTodosOsNos(t *testing.T) {
	c := cluster(t, 3)
	esperarLider(t, c)

	escritas := map[string]string{}
	escrever := func(n int) {
		for i := 0; i < n; i++ {
			k, v := fmt.Sprint("k", len(escritas)), fmt.Sprint("v", len(escritas))
			if _, _, err := c.Executar(kv.Comando{Op: "put", Chave: k, Valor: v}, 3*time.Second); err != nil {
				t.Fatalf("escrita %s falhou: %v", k, err)
			}
			escritas[k] = v
		}
	}
	escrever(20)
	for i := 0; i < 2; i++ {
		id, err := c.AdicionarNo(5 * time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Logf("nó %d entrou", id)
		escrever(10)
	}
	for _, id := range []int{1, 2} {
		eraLider := c.Lider() == id
		if err := c.RemoverNo(id, 5*time.Second); err != nil {
			t.Fatal(err)
		}
		t.Logf("nó %d saiu (era o líder: %v)", id, eraLider)
		c.Derrubar(id)
		escrever(10)
	}

	// Com 1 e 2 fora, a maioria agora é de {3, 4, 5}: derrubar um deles não pode parar o cluster.
	c.Derrubar(3)
	escrever(5)

	for _, id := range []int{4, 5} {
		c.mu.Lock()
		n, loja := c.membros[id].no, c.membros[id].loja
		c.mu.Unlock()
		if m := n.Situacao().Membros; fmt.Sprint(m) != "[3 4 5]" {
			t.Fatalf("nó %d com configuração %v, esperava [3 4 5]", id, m)
		}
		prazo := time.Now().Add(3 * time.Second)
		for time.Now().Before(prazo) && len(loja.Copia()) < len(escritas) {
			time.Sleep(20 * time.Millisecond)
		}
		dados := loja.Copia()
		for k, v := range escritas {
			if dados[k] != v {
				t.Fatalf("nó %d: %s = %q, esperava %q", id, k, dados[k], v)
			}
		}
	}
}

func TestMudancaRecusada(t *testing.T) {
	c := cluster(t, 3)
	esperarLider(t, c)
	l := c.Lider()
	c.mu.Lock()
	n := c.membros[l].no
	seguidor := c.membros[l%3+1].no
	c.mu.Unlock()
	time.Sleep(200 * time.Millisecond) // deixa o no-op do termo ser confirmado
	casos := []struct {
		no        *raft.No
		adic, rem int
		motivo    string
	}{
		{seguidor, 9, 0, "não é o líder"},
		{n, 2, 0, "já faz parte"},
		{n, 0, 9, "não faz parte"},
		{n, 4, 1, "uma mudança por vez"},
	}
	for _, cs := range casos {
		if _, err := cs.no.MudarMembros(cs.adic, cs.rem); err == nil || !strings.Contains(err.Error(), cs.motivo) {
			t.Errorf("MudarMembros(%d, %d): esperava recusa %q, veio %v", cs.adic, cs.rem, cs.motivo, err)
		}
	}
}

// TestLinearizavelTrocandoNos: clientes leem e escrevem sem parar enquanto o cluster
// troca 1 e 2 por 4 e 5 e o líder é isolado no meio. O histórico tem que ser linearizável.
func TestLinearizavelTrocandoNos(t *testing.T) {
	if testing.Short() {
		t.Skip("teste longo")
	}
	c := cluster(t, 3)
	esperarLider(t, c)
	inicio := time.Now()
	agora := func() int64 { return int64(time.Since(inicio)) }
	var mu sync.Mutex
	var historico []lin.Op
	parar := make(chan struct{})
	var wg sync.WaitGroup
	for cli := 1; cli <= 4; cli++ {
		wg.Add(1)
		go func(cli int) {
			defer wg.Done()
			conhecido := 0
			for seq := uint64(1); ; seq++ {
				select {
				case <-parar:
					return
				default:
				}
				cmd := kv.Comando{Chave: fmt.Sprint("k", seq%3), Cliente: fmt.Sprint("c", cli), Seq: seq}
				if cli%2 == 0 || seq%3 == 0 {
					cmd.Op = "get"
					time.Sleep(3 * time.Millisecond)
				} else {
					cmd.Op, cmd.Valor = "put", fmt.Sprintf("%d-%d", cli, seq)
				}
				op := lin.Op{Cliente: cli, Inicio: agora(), Tipo: cmd.Op, Chave: cmd.Chave, Valor: cmd.Valor}
				res, err := executarComo(c, &conhecido, cmd, 600*time.Millisecond)
				op.Fim = agora()
				if err != nil {
					if cmd.Op == "get" {
						continue
					}
					op.Fim, op.SemResposta = lin.Pendente, true
				} else {
					op.Existe = res.Existe
					if cmd.Op == "get" {
						op.Valor = res.Valor
					}
				}
				mu.Lock()
				historico = append(historico, op)
				mu.Unlock()
			}
		}(cli)
	}
	passo := func(nome string, f func() error) {
		time.Sleep(300 * time.Millisecond)
		if err := f(); err != nil {
			t.Fatalf("%s: %v", nome, err)
		}
	}
	passo("adicionar 4", func() error { _, err := c.AdicionarNo(5 * time.Second); return err })
	passo("isolar o líder", func() error {
		if l := c.Lider(); l != 0 {
			c.Particionar(l)
		}
		time.Sleep(600 * time.Millisecond)
		c.Curar()
		return nil
	})
	passo("adicionar 5", func() error { _, err := c.AdicionarNo(5 * time.Second); return err })
	passo("remover 1", func() error { return c.RemoverNo(1, 5*time.Second) })
	passo("remover 2", func() error { return c.RemoverNo(2, 5*time.Second) })
	time.Sleep(500 * time.Millisecond)
	close(parar)
	wg.Wait()
	r := lin.Verificar(historico)
	t.Logf("%d operações durante 4 mudanças de membros e uma partição", r.Total)
	if r.Total < 100 {
		t.Fatalf("poucas operações: %d", r.Total)
	}
	if !r.Ok {
		t.Fatalf("histórico não é linearizável na chave %q", r.Chave)
	}
}
