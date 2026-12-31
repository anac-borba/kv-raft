package grupos

import (
	"fmt"
	"testing"
	"time"

	"github.com/anac-borba/kv-raft/kv"
)

func TestListarNaoPerdeNadaEnquantoAsFaixasMudam(t *testing.T) {
	d, _ := montar(t, 3)
	const total = 150
	for i := range total {
		if _, err := d.Executar(kv.Comando{Op: "put", Chave: fmt.Sprintf("k%03d", i), Valor: fmt.Sprint(i)}, 5*time.Second); err != nil {
			t.Fatal(err)
		}
	}
	fim := make(chan error, 1)
	parar := make(chan struct{})
	go func() {
		for n := 0; ; n++ {
			select {
			case <-parar:
				fim <- nil
				return
			default:
				if err := d.Mover(n%kv.Faixas, 1+n%3); err != nil {
					fim <- err
					return
				}
			}
		}
	}()
	inteiras := 0
	for prazo := time.Now().Add(4 * time.Second); time.Now().Before(prazo); {
		var vistas int
		for de := ""; ; {
			p, err := d.Listar(de, "", 40, 5*time.Second)
			if err != nil {
				t.Fatal(err)
			}
			for _, i := range p.Dados {
				if quer := fmt.Sprintf("k%03d", vistas); i.Chave != quer {
					t.Fatalf("veio %s no lugar de %s", i.Chave, quer)
				}
				vistas++
			}
			if de = p.Proxima; de == "" {
				break
			}
		}
		if vistas != total {
			t.Fatalf("faltaram %d chaves", total-vistas)
		}
		inteiras++
	}
	close(parar)
	if err := <-fim; err != nil {
		t.Fatal(err)
	}
	t.Logf("%d listagens inteiras", inteiras)
}

func TestListarEsperaATransacao(t *testing.T) {
	d, _ := montar(t, 2)
	d.Equilibrar()
	for i := range 20 {
		d.Executar(kv.Comando{Op: "put", Chave: fmt.Sprintf("c%02d", i), Valor: "0"}, 5*time.Second)
	}
	go func() {
		for v := 1; v <= 40; v++ {
			escreve := map[string]kv.Celula{}
			for i := range 20 {
				escreve[fmt.Sprintf("c%02d", i)] = kv.Celula{Valor: fmt.Sprint(v), Existe: true}
			}
			d.Tentar(nil, escreve, 5*time.Second)
		}
	}()
	for range 30 {
		p, err := d.Listar("c", "d", 100, 5*time.Second)
		if err != nil || len(p.Dados) != 20 {
			t.Fatal(len(p.Dados), err)
		}
	}
}
