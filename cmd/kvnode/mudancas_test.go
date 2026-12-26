package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/anac-borba/kv-raft/kv"
)

func TestMudancasPorHTTP(t *testing.T) {
	s := &servidor{op: opcoes{segredo: "s"}, loja: kv.NovaLoja()}
	s.loja.LimiteMudancas = 2
	for i, v := range []string{"1", "2", "3"} {
		b, _ := json.Marshal(kv.Comando{Op: "put", Chave: "a", Valor: v})
		s.loja.Aplicar(uint64(i+1), 1, b)
	}
	for rota, quer := range map[string]struct {
		codigo int
		trecho string
	}{
		"/mudancas?desde=1":            {200, `"valor":"2"`},
		"/mudancas?desde=1&limite=1":   {200, `[{"indice":2`},
		"/mudancas?desde=3":            {200, `[]`},
		"/mudancas":                    {410, "retrato"},
		"/mudancas?desde=-1":           {400, "números"},
		"/mudancas?desde=1&esperar=um": {400, "números"},
	} {
		w := httptest.NewRecorder()
		s.mudancas(w, httptest.NewRequest("GET", rota, nil))
		if w.Code != quer.codigo || !strings.Contains(w.Body.String(), quer.trecho) {
			t.Errorf("%s: %d %s", rota, w.Code, w.Body)
		}
	}
	h := httptest.NewServer(s.administrar(s.comandoDeGrupo))
	defer h.Close()
	r, err := http.Post(h.URL, "", strings.NewReader(`{"op":"soltar"}`))
	if err != nil {
		t.Fatal(err)
	}
	io.Copy(io.Discard, r.Body)
	r.Body.Close()
	if r.StatusCode != http.StatusUnauthorized {
		t.Errorf("sem o segredo, veio %d", r.StatusCode)
	}
}
