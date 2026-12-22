//go:build js && wasm

// Roda o cluster simulado dentro do navegador e expõe controles ao JavaScript.
package main

import (
	"encoding/json"
	"syscall/js"
	"time"

	"github.com/anac-borba/kv-raft/kv"
	"github.com/anac-borba/kv-raft/raft"
	"github.com/anac-borba/kv-raft/sim"
)

func main() {
	// Tempos mais lentos que os reais, para dar tempo de ver cada mensagem.
	c := sim.Novo(sim.Opcoes{Nos: 5, AtrasoMin: 260 * time.Millisecond, AtrasoMax: 520 * time.Millisecond, Raft: raft.Config{
		EleicaoMin: 2200 * time.Millisecond, EleicaoMax: 4200 * time.Millisecond, Batimento: 1100 * time.Millisecond, MaxEntradasPorEnvio: 64}})

	promessa := func(f func() (string, error)) js.Value {
		return js.Global().Get("Promise").New(js.FuncOf(func(_ js.Value, a []js.Value) any {
			resolver, rejeitar := a[0], a[1]
			go func() {
				s, err := f()
				if err != nil {
					rejeitar.Invoke(err.Error())
					return
				}
				resolver.Invoke(s)
			}()
			return nil
		}))
	}
	ids := func(a []js.Value) []int {
		var out []int
		for _, v := range a {
			out = append(out, v.Int())
		}
		return out
	}

	api := map[string]any{
		"estado": js.FuncOf(func(js.Value, []js.Value) any {
			b, _ := json.Marshal(c.Estado())
			return string(b)
		}),
		"derrubar":    js.FuncOf(func(_ js.Value, a []js.Value) any { go c.Derrubar(a[0].Int()); return nil }),
		"religar":     js.FuncOf(func(_ js.Value, a []js.Value) any { go c.Religar(a[0].Int()); return nil }),
		"particionar": js.FuncOf(func(_ js.Value, a []js.Value) any { go c.Particionar(ids(a)...); return nil }),
		"curar":       js.FuncOf(func(js.Value, []js.Value) any { go c.Curar(); return nil }),
		"escrever": js.FuncOf(func(_ js.Value, a []js.Value) any {
			k, v := a[0].String(), a[1].String()
			return promessa(func() (string, error) {
				_, _, err := c.Executar(kv.Comando{Op: "put", Chave: k, Valor: v}, 15*time.Second)
				return v, err
			})
		}),
		"ler": js.FuncOf(func(_ js.Value, a []js.Value) any {
			k := a[0].String()
			return promessa(func() (string, error) {
				r, _, err := c.Executar(kv.Comando{Op: "get", Chave: k}, 15*time.Second)
				if err == nil && !r.Existe {
					return "", nil
				}
				return r.Valor, err
			})
		}),
	}
	js.Global().Set("raft", js.ValueOf(api))
	js.Global().Call("dispatchEvent", js.Global().Get("Event").New("raft-pronto"))
	select {}
}
