package main

import (
	"fmt"
	"os"
	"sort"
	"sync"
	"time"

	"github.com/anac-borba/kv-raft/kv"
	"github.com/anac-borba/kv-raft/raft"
	"github.com/anac-borba/kv-raft/sim"
)

func medir(nos, clientes int, op string, dur time.Duration) (float64, time.Duration, time.Duration) {
	c := sim.Novo(sim.Opcoes{Nos: nos, AtrasoMin: time.Millisecond, AtrasoMax: 5 * time.Millisecond, LimiteLog: 1000,
		Raft: raft.Config{EleicaoMin: 150 * time.Millisecond, EleicaoMax: 300 * time.Millisecond, Batimento: 30 * time.Millisecond, MaxEntradasPorEnvio: 128}})
	defer c.Encerrar()
	for c.Lider() == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	c.Executar(kv.Comando{Op: "put", Chave: "k", Valor: "v"}, time.Second)

	var mu sync.Mutex
	var lat []time.Duration
	fim := time.Now().Add(dur)
	var wg sync.WaitGroup
	for i := 0; i < clientes; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for seq := uint64(1); time.Now().Before(fim); seq++ {
				cmd := kv.Comando{Op: op, Chave: fmt.Sprint("k", i%8), Valor: "v", Cliente: fmt.Sprint(i), Seq: seq}
				t0 := time.Now()
				if _, _, err := c.Executar(cmd, time.Second); err != nil {
					continue
				}
				d := time.Since(t0)
				mu.Lock()
				lat = append(lat, d)
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	sort.Slice(lat, func(a, b int) bool { return lat[a] < lat[b] })
	if len(lat) == 0 {
		return 0, 0, 0
	}
	return float64(len(lat)) / dur.Seconds(), lat[len(lat)/2], lat[len(lat)*99/100]
}

func main() {
	if len(os.Args) > 1 && os.Args[1] == "grupos" {
		fmt.Println("grupos,escritas_por_s")
		for _, n := range []int{1, 2, 4} {
			fmt.Printf("%d,%.0f\n", n, medirGrupos(n, 256, 4*time.Second))
		}
		return
	}
	fmt.Println("nos,clientes,operacao,ops_por_s,p50_ms,p99_ms")
	for _, nos := range []int{3, 5} {
		for _, cli := range []int{1, 4, 16, 64} {
			for _, op := range []string{"put", "get"} {
				vz, p50, p99 := medir(nos, cli, op, 2*time.Second)
				fmt.Printf("%d,%d,%s,%.0f,%.2f,%.2f\n", nos, cli, op, vz, float64(p50.Microseconds())/1000, float64(p99.Microseconds())/1000)
				fmt.Fprintf(os.Stderr, ".")
			}
		}
	}
	fmt.Fprintln(os.Stderr)
}
