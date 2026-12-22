package sim

import (
	"fmt"
	"testing"
	"time"

	"github.com/anac-borba/kv-raft/kv"
	"github.com/anac-borba/kv-raft/raft"
)

func cluster(t *testing.T, n int) *Cluster {
	t.Helper()
	c := Novo(Opcoes{Nos: n, AtrasoMin: time.Millisecond, AtrasoMax: 5 * time.Millisecond, Raft: raft.Config{
		EleicaoMin: 120 * time.Millisecond, EleicaoMax: 240 * time.Millisecond, Batimento: 30 * time.Millisecond, MaxEntradasPorEnvio: 64}})
	t.Cleanup(c.Encerrar)
	return c
}

func esperarLider(t *testing.T, c *Cluster) int {
	t.Helper()
	fim := time.Now().Add(3 * time.Second)
	for time.Now().Before(fim) {
		if id := c.Lider(); id != 0 {
			return id
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("nenhum líder eleito em 3 s")
	return 0
}

func put(t *testing.T, c *Cluster, k, v string) {
	t.Helper()
	if _, _, err := c.Executar(kv.Comando{Op: "put", Chave: k, Valor: v}, 3*time.Second); err != nil {
		t.Fatalf("put %s: %v", k, err)
	}
}

func get(t *testing.T, c *Cluster, k string) kv.Resultado {
	t.Helper()
	r, _, err := c.Executar(kv.Comando{Op: "get", Chave: k}, 3*time.Second)
	if err != nil {
		t.Fatalf("get %s: %v", k, err)
	}
	return r
}

// Nunca pode haver dois líderes no mesmo termo (segurança da eleição).
func TestUmLiderPorTermo(t *testing.T) {
	c := cluster(t, 5)
	esperarLider(t, c)
	for i := 0; i < 50; i++ {
		lideres := map[uint64]int{}
		for _, s := range c.Situacoes() {
			if s.Papel == raft.Lider.String() {
				if outro, ok := lideres[s.Termo]; ok {
					t.Fatalf("dois líderes no termo %d: %d e %d", s.Termo, outro, s.ID)
				}
				lideres[s.Termo] = s.ID
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestReplicaEmTodos(t *testing.T) {
	c := cluster(t, 3)
	esperarLider(t, c)
	for i := 0; i < 20; i++ {
		put(t, c, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
	}
	time.Sleep(300 * time.Millisecond)
	for _, n := range c.Estado().Nos {
		if len(n.Dados) != 20 || n.Dados["k7"] != "v7" {
			t.Fatalf("nó %d tem %d chaves", n.ID, len(n.Dados))
		}
	}
	if r := get(t, c, "k3"); !r.Existe || r.Valor != "v3" {
		t.Fatalf("get k3 = %+v", r)
	}
}

// O que foi confirmado sobrevive à queda do líder.
func TestQuedaDoLider(t *testing.T) {
	c := cluster(t, 5)
	l := esperarLider(t, c)
	put(t, c, "filme", "Blade Runner")
	c.Derrubar(l)
	novo := esperarLider(t, c)
	if novo == l {
		t.Fatal("o nó derrubado continua líder")
	}
	if r := get(t, c, "filme"); r.Valor != "Blade Runner" {
		t.Fatalf("valor perdido após troca de líder: %+v", r)
	}
	put(t, c, "diretor", "Ridley Scott")
	c.Religar(l)
	time.Sleep(600 * time.Millisecond)
	for _, n := range c.Estado().Nos {
		if n.Dados["diretor"] != "Ridley Scott" {
			t.Fatalf("nó %d não recebeu a escrita feita enquanto estava fora", n.ID)
		}
	}
}

// Uma minoria isolada não consegue confirmar nada; ao voltar, descarta o que não foi confirmado.
func TestParticaoMinoria(t *testing.T) {
	c := cluster(t, 5)
	l := esperarLider(t, c)
	outro := 1
	if outro == l {
		outro = 2
	}
	c.Particionar(l, outro)
	// O antigo líder aceita a proposta, mas não tem maioria para confirmar.
	c.mu.Lock()
	lojaAntiga := c.membros[l].loja
	c.mu.Unlock()
	if _, err := lojaAntiga.Executar(kv.Comando{Op: "put", Chave: "x", Valor: "minoria"}, 400*time.Millisecond); err == nil {
		t.Fatal("a minoria confirmou uma escrita")
	}
	// A maioria elege outro líder e segue funcionando.
	time.Sleep(500 * time.Millisecond)
	fim := time.Now().Add(3 * time.Second)
	for {
		if _, _, err := c.Executar(kv.Comando{Op: "put", Chave: "x", Valor: "maioria"}, 500*time.Millisecond); err == nil {
			break
		}
		if time.Now().After(fim) {
			t.Fatal("a maioria não conseguiu escrever")
		}
	}
	c.Curar()
	time.Sleep(800 * time.Millisecond)
	for _, n := range c.Estado().Nos {
		if n.Dados["x"] != "maioria" {
			t.Fatalf("nó %d ficou com x=%q", n.ID, n.Dados["x"])
		}
	}
}

// Todos os nós terminam com logs idênticos até o índice confirmado.
func TestLogsIguais(t *testing.T) {
	c := cluster(t, 5)
	esperarLider(t, c)
	for i := 0; i < 15; i++ {
		put(t, c, fmt.Sprintf("a%d", i), "1")
		if i == 5 {
			c.Derrubar(c.Lider())
		}
		if i == 10 {
			for id := 1; id <= 5; id++ {
				c.Religar(id)
			}
		}
	}
	time.Sleep(800 * time.Millisecond)
	sits := c.Situacoes()
	base := sits[0]
	for _, s := range sits[1:] {
		n := min(base.Commit, s.Commit)
		for i := uint64(0); i < n; i++ {
			if base.Log[i].Termo != s.Log[i].Termo || string(base.Log[i].Comando) != string(s.Log[i].Comando) {
				t.Fatalf("logs diferentes no índice %d entre nós %d e %d", i+1, base.ID, s.ID)
			}
		}
	}
}

// Com a compactação ligada, o log encolhe e um nó que ficou fora recebe a fotografia.
func TestCompactacaoEFotografia(t *testing.T) {
	c := Novo(Opcoes{Nos: 3, AtrasoMin: time.Millisecond, AtrasoMax: 5 * time.Millisecond, LimiteLog: 5, Raft: raft.Config{
		EleicaoMin: 120 * time.Millisecond, EleicaoMax: 240 * time.Millisecond, Batimento: 30 * time.Millisecond, MaxEntradasPorEnvio: 64}})
	t.Cleanup(c.Encerrar)
	l := esperarLider(t, c)
	fora := 1
	if fora == l {
		fora = 2
	}
	c.Derrubar(fora)
	for i := 0; i < 40; i++ {
		put(t, c, fmt.Sprintf("k%d", i), fmt.Sprintf("v%d", i))
	}
	for _, s := range c.Situacoes() {
		if s.ID == c.Lider() && (s.Base == 0 || len(s.Log) > 10) {
			t.Fatalf("o líder não compactou o log: base %d, %d entradas", s.Base, len(s.Log))
		}
	}
	c.Religar(fora)
	fim := time.Now().Add(3 * time.Second)
	for {
		var dados map[string]string
		for _, n := range c.Estado().Nos {
			if n.ID == fora {
				dados = n.Dados
			}
		}
		if len(dados) == 40 && dados["k39"] == "v39" {
			break
		}
		if time.Now().After(fim) {
			t.Fatalf("o nó %d voltou com %d chaves", fora, len(dados))
		}
		time.Sleep(20 * time.Millisecond)
	}
	if r := get(t, c, "k0"); r.Valor != "v0" {
		t.Fatalf("get depois da compactação: %+v", r)
	}
}

// Uma leitura por ReadIndex não grava nada no log.
func TestLeituraNaoGravaNoLog(t *testing.T) {
	c := cluster(t, 3)
	esperarLider(t, c)
	put(t, c, "planeta", "Gigante Verde")
	antes := 0
	for _, s := range c.Situacoes() {
		if s.ID == c.Lider() {
			antes = len(s.Log)
		}
	}
	for i := 0; i < 10; i++ {
		if r := get(t, c, "planeta"); r.Valor != "Gigante Verde" {
			t.Fatalf("get = %+v", r)
		}
	}
	for _, s := range c.Situacoes() {
		if s.ID == c.Lider() && len(s.Log) != antes {
			t.Fatalf("as leituras gravaram no log: %d -> %d entradas", antes, len(s.Log))
		}
	}
}

// Um líder isolado numa minoria não consegue responder leituras.
func TestLiderIsoladoNaoLe(t *testing.T) {
	c := cluster(t, 5)
	l := esperarLider(t, c)
	put(t, c, "x", "1")
	c.Particionar(l)
	c.mu.Lock()
	loja := c.membros[l].loja
	c.mu.Unlock()
	if _, err := loja.Ler("x", 400*time.Millisecond); err == nil {
		t.Fatal("o líder isolado respondeu uma leitura sem confirmar a liderança")
	}
}
