package sim

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/anac-borba/kv-raft/kv"
	"github.com/anac-borba/kv-raft/raft"
)

func limparSempre(t *testing.T, c *Cluster) {
	parar := make(chan struct{})
	t.Cleanup(func() { close(parar) })
	go func() {
		for {
			select {
			case <-parar:
				return
			case <-time.After(20 * time.Millisecond):
				if id := c.Lider(); id > 0 {
					c.Loja(id).Vencer(200 * time.Millisecond)
				}
			}
		}
	}()
}

func TestChaveVencidaNaoVoltaComLiderNovo(t *testing.T) {
	c := Novo(Opcoes{Nos: 3, AtrasoMin: time.Millisecond, AtrasoMax: 4 * time.Millisecond, LimiteLog: 40,
		Raft: raft.Config{EleicaoMin: 150 * time.Millisecond, EleicaoMax: 300 * time.Millisecond, Batimento: 30 * time.Millisecond, MaxEntradasPorEnvio: 64}})
	defer c.Encerrar()
	limparSempre(t, c)
	gravadas := time.Now()
	for i := range 60 {
		if _, _, err := c.Executar(kv.Comando{Op: "put", Chave: fmt.Sprintf("s%02d", i), Valor: "x", Prazo: 900}, 3*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := c.Executar(kv.Comando{Op: "put", Chave: "fica", Valor: "x"}, 3*time.Second); err != nil {
		t.Fatal(err)
	}
	sumiram := map[string]bool{}
	for volta := 0; len(sumiram) < 60; volta++ {
		if time.Since(gravadas) > 20*time.Second {
			t.Fatalf("só %d chaves venceram", len(sumiram))
		}
		if id := c.Lider(); volta%12 == 6 && id > 0 {
			c.Derrubar(id)
			defer c.Religar(id)
			time.AfterFunc(400*time.Millisecond, func() { c.Religar(id) })
		}
		id := c.Lider()
		if id == 0 {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		p, err := c.Loja(id).Listar("", "", 1000, 300*time.Millisecond)
		if err != nil {
			continue
		}
		vivas := map[string]bool{}
		for _, i := range p.Dados {
			vivas[i.Chave] = true
			if sumiram[i.Chave] {
				t.Fatalf("%s venceu e depois voltou", i.Chave)
			}
		}
		if !vivas["fica"] {
			t.Fatal("sumiu uma chave sem prazo")
		}
		for i := range 60 {
			if k := fmt.Sprintf("s%02d", i); !vivas[k] {
				if time.Since(gravadas) < 900*time.Millisecond {
					t.Fatalf("%s venceu antes da hora", k)
				}
				sumiram[k] = true
			}
		}
	}
}

func TestListarEmPaginas(t *testing.T) {
	c := Novo(Opcoes{Nos: 1, Raft: raft.Config{EleicaoMin: 50 * time.Millisecond, EleicaoMax: 100 * time.Millisecond, Batimento: 20 * time.Millisecond, MaxEntradasPorEnvio: 64}})
	defer c.Encerrar()
	for _, i := range []int{7, 3, 11, 0, 9, 5, 1, 10, 2, 8, 4, 6} {
		if _, _, err := c.Executar(kv.Comando{Op: "put", Chave: fmt.Sprintf("filme/%02d", i), Valor: fmt.Sprint(i)}, 3*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	c.Executar(kv.Comando{Op: "put", Chave: "filmo", Valor: "fora"}, time.Second)
	var vistas []string
	for de := "filme/"; ; {
		p, err := c.Loja(1).Listar(de, kv.FimDoPrefixo("filme/"), 5, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		for _, i := range p.Dados {
			vistas = append(vistas, i.Valor)
		}
		if de = p.Proxima; de == "" {
			break
		}
	}
	if s := strings.Join(vistas, " "); s != "0 1 2 3 4 5 6 7 8 9 10 11" {
		t.Fatal(s)
	}
}
