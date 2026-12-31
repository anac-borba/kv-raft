package main

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func noUnico(t *testing.T) *httptest.Server {
	t.Helper()
	s, err := novoServidor(opcoes{id: 1, url: "http://localhost:1", pares: map[int]string{}, dados: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	s.no.Iniciar()
	t.Cleanup(s.no.Parar)
	h := httptest.NewServer(s.rotas())
	t.Cleanup(h.Close)
	for fim := time.Now().Add(3 * time.Second); time.Now().Before(fim) && s.no.Situacao().Papel != "líder"; {
		time.Sleep(10 * time.Millisecond)
	}
	return h
}

func enviarCorpo(t *testing.T, metodo, url string, corpo io.Reader) (int, string) {
	t.Helper()
	req, err := http.NewRequest(metodo, url, corpo)
	if err != nil {
		t.Fatal(err)
	}
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer r.Body.Close()
	b, _ := io.ReadAll(r.Body)
	return r.StatusCode, string(b)
}

func TestValorGrandeDemaisEhRecusadoEmVezDeCortado(t *testing.T) {
	h := noUnico(t)
	if st, _ := enviarCorpo(t, http.MethodPut, h.URL+"/kv/a", strings.NewReader(strings.Repeat("x", 1<<20))); st != http.StatusOK {
		t.Fatalf("1 MB exato: %d", st)
	}
	if st, _ := enviarCorpo(t, http.MethodPut, h.URL+"/kv/b", strings.NewReader(strings.Repeat("x", 1<<20+1))); st != http.StatusRequestEntityTooLarge {
		t.Fatalf("1 MB + 1: %d", st)
	}
	if st, _ := enviarCorpo(t, http.MethodGet, h.URL+"/kv/b", nil); st != http.StatusNotFound {
		t.Fatalf("gravou um valor cortado: %d", st)
	}
}

func TestValorBinarioNaoEhGravadoErrado(t *testing.T) {
	h := noUnico(t)
	original := []byte{0xff, 0xfe, 'o', 'k'}
	st, _ := enviarCorpo(t, http.MethodPut, h.URL+"/kv/foto", bytes.NewReader(original))
	_, lido := enviarCorpo(t, http.MethodGet, h.URL+"/kv/foto", nil)
	if st == http.StatusOK && lido != string(original) {
		t.Fatalf("respondeu 200 e gravou %q no lugar de %q", lido, original)
	}
}

type corpoCortado struct{ lido bool }

func (c *corpoCortado) Read(p []byte) (int, error) {
	if c.lido {
		return 0, io.ErrUnexpectedEOF
	}
	c.lido = true
	return copy(p, "met"), nil
}

func TestConexaoCortadaNaoGravaMetadeDoValor(t *testing.T) {
	h := noUnico(t)
	enviarCorpo(t, http.MethodPut, h.URL+"/kv/c", &corpoCortado{})
	time.Sleep(100 * time.Millisecond)
	if st, v := enviarCorpo(t, http.MethodGet, h.URL+"/kv/c", nil); st != http.StatusNotFound {
		t.Fatalf("gravou metade: %d %q", st, v)
	}
}

func TestNoAtrasadoAlcancaMesmoComValoresGrandes(t *testing.T) {
	var servidores [3]atomic.Pointer[servidor]
	var https [3]*httptest.Server
	urls := map[int]string{}
	for i := range https {
		https[i] = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if s := servidores[i].Load(); s != nil {
				s.rotas().ServeHTTP(w, r)
				return
			}
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		t.Cleanup(https[i].Close)
		urls[i+1] = https[i].URL
	}
	ligar := func(i int) {
		pares := map[int]string{}
		for id, u := range urls {
			if id != i+1 {
				pares[id] = u
			}
		}
		s, err := novoServidor(opcoes{id: i + 1, url: urls[i+1], pares: pares, dados: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		servidores[i].Store(s)
		t.Cleanup(s.no.Parar)
	}
	ligar(0)
	ligar(1)
	servidores[0].Load().no.Iniciar()
	servidores[1].Load().no.Iniciar()
	valor := strings.Repeat("x", 300_000)
	for k := 0; k < 40; k++ {
		ok := false
		for fim := time.Now().Add(10 * time.Second); time.Now().Before(fim) && !ok; {
			st, _ := enviarCorpo(t, http.MethodPut, fmt.Sprintf("%s/kv/k%d", urls[1], k), strings.NewReader(valor))
			ok = st == http.StatusOK
		}
		if !ok {
			t.Fatalf("não gravou k%d", k)
		}
	}
	ligar(2)
	servidores[2].Load().no.Iniciar()
	for fim := time.Now().Add(20 * time.Second); time.Now().Before(fim); time.Sleep(50 * time.Millisecond) {
		if servidores[2].Load().loja.Copia()["k39"] == valor {
			return
		}
	}
	t.Fatalf("o nó atrasado nunca alcançou os outros: %d chaves", len(servidores[2].Load().loja.Copia()))
}

func TestVencerEListarPorHTTP(t *testing.T) {
	h := noUnico(t)
	for rota, quer := range map[string]int{"/kv/filme%2Fa?vence=1h": 200, "/kv/filme%2Fb": 200, "/kv/x?vence=ontem": 400, "/kv/serie%2Fa": 200} {
		if st, corpo := enviarCorpo(t, http.MethodPut, h.URL+rota, strings.NewReader("v")); st != quer {
			t.Errorf("%s: %d %s", rota, st, corpo)
		}
	}
	st, corpo := enviarCorpo(t, http.MethodGet, h.URL+"/kv?prefixo=filme/&limite=1", nil)
	if st != 200 || !strings.Contains(corpo, `"chave":"filme/a"`) || !strings.Contains(corpo, `"vence_em":`) || !strings.Contains(corpo, `"proxima":"filme/b"`) || strings.Contains(corpo, "faixas") {
		t.Errorf("%d %s", st, corpo)
	}
	if st, _ := enviarCorpo(t, http.MethodGet, h.URL+"/kv?limite=5000", nil); st != 400 {
		t.Errorf("limite grande demais: %d", st)
	}
}
