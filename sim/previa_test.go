package sim

import (
	"testing"
	"time"
)

func TestNoIsoladoVoltaSemDerrubarOLider(t *testing.T) {
	c := cluster(t, 5)
	esperarLider(t, c)
	put(t, c, "a", "1")
	lider := c.Lider()
	isolado := lider%5 + 1
	termo := func() uint64 {
		for _, s := range c.Situacoes() {
			if s.ID == lider {
				return s.Termo
			}
		}
		return 0
	}
	antes := termo()
	for i := 0; i < 3; i++ {
		c.Particionar(isolado)
		time.Sleep(900 * time.Millisecond)
		c.Curar()
		time.Sleep(400 * time.Millisecond)
	}
	if c.Lider() != lider || termo() != antes {
		t.Fatalf("o cluster trocou de líder ou de termo por causa de um nó isolado: líder %d→%d, termo %d→%d", lider, c.Lider(), antes, termo())
	}
}
