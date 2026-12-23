package sim

import (
	"sync"
	"testing"
	"time"
)

func TestConsultaDuranteQuedas(t *testing.T) {
	c := cluster(t, 3)
	parar := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-parar:
					return
				default:
					c.Lider()
					c.Estado()
				}
			}
		}()
	}
	for i := 0; i < 60; i++ {
		id := 1 + i%3
		c.Derrubar(id)
		c.Religar(id)
	}
	_, err := c.AdicionarNo(5 * time.Second)
	close(parar)
	wg.Wait()
	if err != nil {
		t.Fatal(err)
	}
	if n := len(c.Situacoes()); n != 4 {
		t.Fatalf("esperava 4 nós, vieram %d", n)
	}
}
