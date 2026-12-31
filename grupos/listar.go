package grupos

import (
	"cmp"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"time"

	"github.com/anac-borba/kv-raft/kv"
)

// Listar junta as chaves de todos os grupos, em ordem. Cada grupo responde por um instante só, mas os instantes de dois
// grupos podem ser diferentes. Se uma faixa estiver no caminho entre dois grupos, tenta de novo, para nenhuma chave sumir da lista.
func (d *Distribuidor) Listar(de, ate string, quantas int, limite time.Duration) (kv.Pagina, error) {
	if quantas <= 0 || quantas > kv.MaxLista {
		quantas = kv.MaxLista
	}
	fim, vista := time.Now().Add(limite), visto{}
	for espera := 2 * time.Millisecond; ; espera = min(2*espera, 50*time.Millisecond) {
		partes, err := d.perguntar(kv.Comando{Op: "listar", Chave: de, Ate: ate, Limite: quantas}, time.Until(fim))
		if o := new(kv.Ocupada); errors.As(err, &o) && time.Now().Add(espera).Before(fim) {
			if err := d.esperarTrava(o.Trava, vista, espera); err != nil {
				return kv.Pagina{}, err
			}
			continue
		}
		if err != nil {
			return kv.Pagina{}, err
		}
		if inteira(partes) {
			return juntar(partes, quantas), nil
		}
		if time.Now().Add(espera).After(fim) {
			return kv.Pagina{}, errors.New("uma faixa está mudando de grupo; tente de novo")
		}
		time.Sleep(espera)
	}
}

func (d *Distribuidor) perguntar(c kv.Comando, limite time.Duration) ([]kv.Pagina, error) {
	var mu sync.Mutex
	var todos sync.WaitGroup
	var partes []kv.Pagina
	var erros []error
	for _, g := range d.grupos {
		todos.Add(1)
		go func() {
			defer todos.Done()
			r, err := g.Executar(c, limite)
			var p kv.Pagina
			if err == nil {
				err = json.Unmarshal([]byte(r.Valor), &p)
			}
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				erros = append(erros, err)
				return
			}
			partes = append(partes, p)
		}()
	}
	todos.Wait()
	for _, err := range erros {
		if o := new(kv.Ocupada); errors.As(err, &o) {
			return nil, err
		}
	}
	return partes, errors.Join(erros...)
}

func inteira(partes []kv.Pagina) bool {
	donas := map[int]int{}
	for _, p := range partes {
		for f := range p.Faixas {
			donas[f]++
		}
	}
	for f := range kv.Faixas {
		if donas[f] != 1 {
			return false
		}
	}
	return true
}

func juntar(partes []kv.Pagina, quantas int) kv.Pagina {
	r := kv.Pagina{Dados: []kv.Item{}}
	for _, p := range partes {
		r.Dados = append(r.Dados, p.Dados...)
		if p.Proxima != "" && (r.Proxima == "" || p.Proxima < r.Proxima) {
			r.Proxima = p.Proxima
		}
	}
	slices.SortFunc(r.Dados, func(a, b kv.Item) int { return cmp.Compare(a.Chave, b.Chave) })
	if r.Proxima != "" {
		i, _ := slices.BinarySearchFunc(r.Dados, r.Proxima, func(i kv.Item, k string) int { return cmp.Compare(i.Chave, k) })
		r.Dados = r.Dados[:i]
	}
	if len(r.Dados) > quantas {
		r.Proxima, r.Dados = r.Dados[quantas].Chave, r.Dados[:quantas]
	}
	return r
}
