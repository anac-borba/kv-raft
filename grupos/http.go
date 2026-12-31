package grupos

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/anac-borba/kv-raft/kv"
)

// Remoto fala com um cluster de processos kvnode. Qualquer nó serve, porque eles mandam o pedido ao líder.
type Remoto struct {
	URLs    []string
	Segredo string
	HTTP    *http.Client

	ultimo atomic.Int64
}

func (g *Remoto) Executar(c kv.Comando, limite time.Duration) (kv.Resultado, error) {
	metodo, rota, corpo := http.MethodPost, "/grupo", []byte(nil)
	switch c.Op {
	case "put", "del", "get":
		if c.Op != "get" || c.Chave != chaveMapa {
			metodo, rota, corpo = map[string]string{"put": http.MethodPut, "del": http.MethodDelete, "get": http.MethodGet}[c.Op], "/kv/"+url.PathEscape(c.Chave), []byte(c.Valor)
		}
	}
	if c.Op == "put" && c.Prazo > 0 {
		rota += fmt.Sprintf("?vence=%dms", c.Prazo)
	}
	if rota == "/grupo" {
		corpo, _ = json.Marshal(c)
	}
	fim := time.Now().Add(limite)
	ultimo := errors.New("nenhum nó do grupo respondeu")
	for volta := 0; time.Now().Before(fim); volta++ {
		i := (int(g.ultimo.Load()) + volta) % len(g.URLs)
		req, err := http.NewRequest(metodo, g.URLs[i]+rota, bytes.NewReader(corpo))
		if err != nil {
			return kv.Resultado{}, err
		}
		req.Header.Set("X-Cluster-Segredo", g.Segredo)
		r, err := g.HTTP.Do(req)
		if err != nil {
			ultimo = err
			// Uma escrita sem resposta pode ter entrado. Repetir aqui poderia passar por cima de outra mais nova.
			if (c.Op == "put" || c.Op == "del") && !naoSaiu(err) {
				return kv.Resultado{}, err
			}
			time.Sleep(20 * time.Millisecond)
			continue
		}
		b, err := io.ReadAll(r.Body)
		r.Body.Close()
		if err != nil {
			return kv.Resultado{}, err
		}
		g.ultimo.Store(int64(i))
		switch {
		case r.StatusCode == http.StatusOK && rota == "/grupo":
			var res kv.Resultado
			return res, json.Unmarshal(b, &res)
		case r.StatusCode == http.StatusOK:
			return kv.Resultado{Valor: string(b), Existe: true}, nil
		case r.StatusCode == http.StatusNotFound && c.Op == "get":
			return kv.Resultado{}, nil
		case r.StatusCode == http.StatusMisdirectedRequest:
			return kv.Resultado{}, kv.ErrFora
		case r.StatusCode == http.StatusLocked:
			o := &kv.Ocupada{}
			if err := json.Unmarshal(b, &o.Trava); err != nil {
				return kv.Resultado{}, err
			}
			return kv.Resultado{}, o
		case r.StatusCode == http.StatusServiceUnavailable:
			ultimo = errors.New(strings.TrimSpace(string(b)))
			if (c.Op == "put" || c.Op == "del") && !strings.Contains(ultimo.Error(), "sem líder") {
				return kv.Resultado{}, ultimo
			}
			time.Sleep(50 * time.Millisecond)
		default:
			return kv.Resultado{}, fmt.Errorf("o grupo respondeu %d: %s", r.StatusCode, strings.TrimSpace(string(b)))
		}
	}
	return kv.Resultado{}, ultimo
}

func naoSaiu(err error) bool { return strings.Contains(err.Error(), "connection refused") }
