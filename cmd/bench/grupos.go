package main

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anac-borba/kv-raft/grupos"
	"github.com/anac-borba/kv-raft/kv"
	"github.com/anac-borba/kv-raft/raft"
	"github.com/anac-borba/kv-raft/sim"
)

type simulado struct{ *sim.Cluster }

func (s simulado) Executar(c kv.Comando, limite time.Duration) (kv.Resultado, error) {
	for {
		if id := s.Lider(); id != 0 {
			r, err := s.Loja(id).Executar(c, limite)
			if !errors.Is(err, kv.ErrNaoLider) {
				return r, err
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func medirGrupos(quantos, clientes int, dur time.Duration) float64 {
	novo := func() simulado {
		return simulado{sim.Novo(sim.Opcoes{Nos: 3, AtrasoMin: 5 * time.Millisecond, AtrasoMax: 15 * time.Millisecond, LimiteLog: 5000,
			Raft: raft.Config{EleicaoMin: 300 * time.Millisecond, EleicaoMax: 600 * time.Millisecond, Batimento: 60 * time.Millisecond, MaxEntradasPorEnvio: 16}})}
	}
	registro, gs := novo(), map[int]grupos.Grupo{}
	defer registro.Encerrar()
	for i := 1; i <= quantos; i++ {
		c := novo()
		defer c.Encerrar()
		gs[i] = c
	}
	d := grupos.Novo(registro, gs)
	if err := d.Iniciar(1); err != nil {
		panic(err)
	}
	if _, err := d.Equilibrar(); err != nil {
		panic(err)
	}
	var feitas atomic.Int64
	var wg sync.WaitGroup
	fim := time.Now().Add(dur)
	for i := range clientes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for n := 0; time.Now().Before(fim); n++ {
				if _, err := d.Executar(kv.Comando{Op: "put", Chave: fmt.Sprint(i, "-", n), Valor: "v"}, 2*time.Second); err == nil {
					feitas.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	return float64(feitas.Load()) / dur.Seconds()
}
