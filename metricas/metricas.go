// Package metricas escreve contadores e histogramas no formato de texto do Prometheus, sem biblioteca de fora.
package metricas

import (
	"fmt"
	"io"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Segundos vai de um quarto de milissegundo a quatro segundos, dobrando.
var Segundos = func() []float64 {
	l := make([]float64, 15)
	for i := range l {
		l[i] = 0.00025 * math.Pow(2, float64(i))
	}
	return l
}()

type serie struct {
	faixas []uint64
	soma   float64
	total  uint64
}

// Medida é um histograma ou, sem limites, um contador. Os rótulos formam séries separadas.
type Medida struct {
	Nome, Ajuda string
	Limites     []float64
	Rotulos     []string

	mu     sync.Mutex
	series map[string]*serie
}

func (m *Medida) serie(valores []string) *serie {
	partes := make([]string, len(m.Rotulos))
	for i, r := range m.Rotulos {
		partes[i] = r + "=" + strconv.Quote(valores[i])
	}
	id := strings.Join(partes, ",")
	if m.series == nil {
		m.series = map[string]*serie{}
	}
	if m.series[id] == nil {
		m.series[id] = &serie{faixas: make([]uint64, len(m.Limites))}
	}
	return m.series[id]
}

func (m *Medida) Somar(valores ...string) {
	m.mu.Lock()
	m.serie(valores).total++
	m.mu.Unlock()
}

func (m *Medida) Observar(d time.Duration, valores ...string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	s, v := m.serie(valores), d.Seconds()
	s.total++
	s.soma += v
	if i, _ := slices.BinarySearch(m.Limites, v); i < len(s.faixas) {
		s.faixas[i]++
	}
}

// Percentil junta todas as séries e devolve o limite da faixa em que ele cai.
func (m *Medida) Percentil(p float64) time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	total, juntas := uint64(0), make([]uint64, len(m.Limites))
	for _, s := range m.series {
		total += s.total
		for i, n := range s.faixas {
			juntas[i] += n
		}
	}
	if total == 0 {
		return 0
	}
	falta := uint64(math.Ceil(p * float64(total)))
	for i, n := range juntas {
		if n >= falta {
			return time.Duration(m.Limites[i] * float64(time.Second))
		}
		falta -= n
	}
	return time.Duration(m.Limites[len(m.Limites)-1] * float64(time.Second))
}

func numero(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }

func linha(w io.Writer, nome, rotulos string, v string) {
	if rotulos = strings.Trim(rotulos, ","); rotulos != "" {
		rotulos = "{" + rotulos + "}"
	}
	fmt.Fprintf(w, "%s%s %s\n", nome, rotulos, v)
}

func (m *Medida) Escrever(w io.Writer) {
	m.mu.Lock()
	defer m.mu.Unlock()
	tipo := "counter"
	if m.Limites != nil {
		tipo = "histogram"
	}
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", m.Nome, m.Ajuda, m.Nome, tipo)
	for _, id := range slices.Sorted(maps.Keys(m.series)) {
		s := m.series[id]
		if m.Limites == nil {
			linha(w, m.Nome, id, fmt.Sprint(s.total))
			continue
		}
		ate := uint64(0)
		for i, l := range m.Limites {
			ate += s.faixas[i]
			linha(w, m.Nome+"_bucket", id+`,le="`+numero(l)+`"`, fmt.Sprint(ate))
		}
		linha(w, m.Nome+"_bucket", id+`,le="+Inf"`, fmt.Sprint(s.total))
		linha(w, m.Nome+"_sum", id, numero(s.soma))
		linha(w, m.Nome+"_count", id, fmt.Sprint(s.total))
	}
}

// Nivel escreve um valor que sobe e desce, lido na hora.
func Nivel(w io.Writer, nome, ajuda string, v float64) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n%s %s\n", nome, ajuda, nome, nome, numero(v))
}

// Niveis é o mesmo, com um rótulo por nó.
func Niveis(w io.Writer, nome, ajuda, rotulo string, vs map[int]float64) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n", nome, ajuda, nome)
	for _, k := range slices.Sorted(maps.Keys(vs)) {
		linha(w, nome, fmt.Sprintf("%s=%q", rotulo, fmt.Sprint(k)), numero(vs[k]))
	}
}
