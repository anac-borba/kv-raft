package sim

import (
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	"github.com/anac-borba/kv-raft/kv"
	"github.com/anac-borba/kv-raft/lin"
)

// TestLinearizavelComFalhas roda clientes concorrentes enquanto nós caem, voltam e a
// rede se parte, grava o que cada cliente viu e confere com lin.Verificar que existe
// uma ordem única que explica todas as respostas.
func TestLinearizavelComFalhas(t *testing.T) {
	if testing.Short() {
		t.Skip("teste longo")
	}
	c := cluster(t, 5)
	esperarLider(t, c)

	const clientes, duracao = 5, 6 * time.Second
	chaves := []string{"a", "b", "c"}
	inicio := time.Now()
	agora := func() int64 { return int64(time.Since(inicio)) }

	var mu sync.Mutex
	var historico []lin.Op
	parar := make(chan struct{})
	var wg sync.WaitGroup

	for cli := 1; cli <= clientes; cli++ {
		wg.Add(1)
		go func(cli int) {
			defer wg.Done()
			aleat := rand.New(rand.NewSource(int64(cli)))
			conhecido := 0 // como um cliente real: guarda quem achou que era o líder
			for seq := uint64(1); ; seq++ {
				select {
				case <-parar:
					return
				default:
				}
				chave := chaves[aleat.Intn(len(chaves))]
				cmd := kv.Comando{Chave: chave, Cliente: fmt.Sprint("c", cli), Seq: seq}
				// Os clientes 4 e 5 só leem, com uma pausa entre pedidos: ficam presos a um
				// líder antigo durante a partição inteira, se ele continuar respondendo.
				leitor := cli >= 4
				if leitor {
					time.Sleep(5 * time.Millisecond)
				}
				switch r := aleat.Intn(10); {
				case leitor || r < 6:
					cmd.Op = "get"
				case r < 9:
					cmd.Op, cmd.Valor = "put", fmt.Sprintf("%d-%d", cli, seq)
				default:
					cmd.Op = "del"
				}
				op := lin.Op{Cliente: cli, Inicio: agora(), Tipo: cmd.Op, Chave: chave, Valor: cmd.Valor}
				res, err := executarComo(c, &conhecido, cmd, 700*time.Millisecond)
				op.Fim = agora()
				if err != nil {
					if cmd.Op == "get" {
						continue // leitura sem resposta não diz nada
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

	// O "nêmesis": a cada 600 ms isola o líder numa partição, derruba um nó ou conserta tudo.
	aleat := rand.New(rand.NewSource(42))
	falhas := 0
	for time.Since(inicio) < duracao {
		time.Sleep(600 * time.Millisecond)
		switch aleat.Intn(3) {
		case 0:
			c.Derrubar(1 + aleat.Intn(5))
		case 1:
			// Isolar o líder atual é o caso mais difícil: ele pode continuar achando
			// que manda enquanto a maioria elege outro.
			if l := c.Lider(); l != 0 {
				c.Particionar(l, 1+aleat.Intn(5))
			}
		default:
			c.Curar()
			for id := 1; id <= 5; id++ {
				c.Religar(id)
			}
		}
		falhas++
	}
	c.Curar()
	for id := 1; id <= 5; id++ {
		c.Religar(id)
	}
	close(parar)
	wg.Wait()

	escritas, leituras := 0, 0
	for _, o := range historico {
		if o.Tipo == "get" {
			leituras++
		} else {
			escritas++
		}
	}
	if leituras < 50 || escritas < 30 {
		t.Fatalf("poucas operações para concluir algo: %d leituras, %d escritas", leituras, escritas)
	}
	r := lin.Verificar(historico)
	t.Logf("%d operações (%d leituras, %d escritas) com %d falhas injetadas", r.Total, leituras, escritas, falhas)
	if !r.Ok {
		t.Fatalf("histórico não é linearizável na chave %q", r.Chave)
	}
}

// executarComo manda o pedido ao nó que o cliente acha que é o líder e só troca de nó
// quando ele recusa. Assim um líder antigo isolado numa partição ainda recebe pedidos,
// que é exatamente o caso em que uma leitura sem ReadIndex devolveria dado velho.
func executarComo(c *Cluster, conhecido *int, cmd kv.Comando, limite time.Duration) (kv.Resultado, error) {
	fim := time.Now().Add(limite)
	var ultimo error = kv.ErrNaoLider
	for time.Now().Before(fim) {
		if *conhecido == 0 {
			*conhecido = c.Lider()
			if *conhecido == 0 {
				time.Sleep(20 * time.Millisecond)
				continue
			}
		}
		c.mu.Lock()
		m := c.membros[*conhecido]
		vivo := m.vivo
		c.mu.Unlock()
		if !vivo {
			*conhecido = 0
			continue
		}
		r, err := m.loja.Executar(cmd, time.Until(fim))
		if err == nil {
			return r, nil
		}
		ultimo = err
		*conhecido = 0
		time.Sleep(20 * time.Millisecond)
	}
	return kv.Resultado{}, ultimo
}
