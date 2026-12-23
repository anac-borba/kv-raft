package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestSoDoClusterRecusaQuemNaoTemOSegredo(t *testing.T) {
	ok := soDoCluster("abc", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	casos := map[string]int{"": 401, "errado": 401, "abc": 200}
	for enviado, esperado := range casos {
		r := httptest.NewRequest("POST", "/raft/voto", nil)
		if enviado != "" {
			r.Header.Set(cabecalhoSegredo, enviado)
		}
		w := httptest.NewRecorder()
		ok(w, r)
		if w.Code != esperado {
			t.Errorf("segredo %q: esperava %d, veio %d", enviado, esperado, w.Code)
		}
	}
}
