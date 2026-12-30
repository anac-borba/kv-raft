package metricas

import (
	"strings"
	"testing"
	"time"
)

func TestFormatoDoPrometheus(t *testing.T) {
	h := &Medida{Nome: "pedidos_segundos", Ajuda: "Tempo", Limites: []float64{0.001, 0.01}, Rotulos: []string{"op"}}
	h.Observar(time.Millisecond, "put")
	h.Observar(5*time.Millisecond, "put")
	h.Observar(time.Second, `a"b`)
	c := &Medida{Nome: "falhas_total", Ajuda: "Falhas"}
	c.Somar()
	c.Somar()
	var b strings.Builder
	h.Escrever(&b)
	c.Escrever(&b)
	Niveis(&b, "atraso", "Atraso", "no", map[int]float64{3: 1.5, 2: 0})
	certo := `# HELP pedidos_segundos Tempo
# TYPE pedidos_segundos histogram
pedidos_segundos_bucket{op="a\"b",le="0.001"} 0
pedidos_segundos_bucket{op="a\"b",le="0.01"} 0
pedidos_segundos_bucket{op="a\"b",le="+Inf"} 1
pedidos_segundos_sum{op="a\"b"} 1
pedidos_segundos_count{op="a\"b"} 1
pedidos_segundos_bucket{op="put",le="0.001"} 1
pedidos_segundos_bucket{op="put",le="0.01"} 2
pedidos_segundos_bucket{op="put",le="+Inf"} 2
pedidos_segundos_sum{op="put"} 0.006
pedidos_segundos_count{op="put"} 2
# HELP falhas_total Falhas
# TYPE falhas_total counter
falhas_total 2
# HELP atraso Atraso
# TYPE atraso gauge
atraso{no="2"} 0
atraso{no="3"} 1.5
`
	if b.String() != certo {
		t.Errorf("saiu:\n%s", b.String())
	}
	if p := h.Percentil(0.5); p != 10*time.Millisecond {
		t.Errorf("mediana %v", p)
	}
}
