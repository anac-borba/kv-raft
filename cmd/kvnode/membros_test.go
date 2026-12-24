package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

const segredoTeste = "segredo-do-teste"

type processo struct {
	op  opcoes
	s   *servidor
	web *httptest.Server
}

func (p *processo) ligar(t *testing.T) {
	t.Helper()
	s, err := novoServidor(p.op)
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", strings.TrimPrefix(p.op.url, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	p.s = s
	p.web = &httptest.Server{Listener: l, Config: &http.Server{Handler: s.rotas()}}
	p.web.Start()
	s.no.Iniciar()
}

func (p *processo) desligar() {
	p.s.no.Parar()
	p.web.CloseClientConnections()
	p.web.Close()
}

func porta(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return "http://" + l.Addr().String()
}

func pedir(t *testing.T, metodo, url, corpo, segredo string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(metodo, url, bytes.NewReader([]byte(corpo)))
	if segredo != "" {
		req.Header.Set(cabecalhoSegredo, segredo)
	}
	r, err := (&http.Client{Timeout: 8 * time.Second}).Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer r.Body.Close()
	b, _ := io.ReadAll(r.Body)
	return r.StatusCode, strings.TrimSpace(string(b))
}

func insistir(t *testing.T, metodo, url, corpo string) string {
	t.Helper()
	var cod int
	var txt string
	for fim := time.Now().Add(15 * time.Second); time.Now().Before(fim); time.Sleep(50 * time.Millisecond) {
		if cod, txt = pedir(t, metodo, url, corpo, segredoTeste); cod == 200 {
			return txt
		}
	}
	t.Fatalf("%s %s: %d %s", metodo, url, cod, txt)
	return ""
}

func TestMudarMembrosPeloHTTP(t *testing.T) {
	urls := map[int]string{}
	for id := 1; id <= 4; id++ {
		urls[id] = porta(t)
	}
	ps := map[int]*processo{}
	for id := 1; id <= 4; id++ {
		op := opcoes{id: id, url: urls[id], dados: t.TempDir(), segredo: segredoTeste, entrar: id == 4, pares: map[int]string{}}
		for o := 1; o <= 3 && id != 4; o++ {
			if o != id {
				op.pares[o] = urls[o]
			}
		}
		ps[id] = &processo{op: op}
		ps[id].ligar(t)
	}
	t.Cleanup(func() {
		for _, p := range ps {
			p.desligar()
		}
	})

	insistir(t, "PUT", urls[1]+"/kv/diretor", "Bergman")
	lider := 0
	for id := 1; id <= 3; id++ {
		if l := ps[id].s.no.Situacao().Lider; l > 0 {
			lider = l
		}
	}
	seguidor := lider%3 + 1

	novo := fmt.Sprintf(`{"id":4,"url":%q}`, urls[4])
	if cod, _ := pedir(t, "POST", urls[seguidor]+"/membros", novo, ""); cod != 401 {
		t.Fatalf("sem o segredo: esperava 401, veio %d", cod)
	}
	if cod, _ := pedir(t, "POST", urls[seguidor]+"/membros", `{"id":4,"url":"ftp://x"}`, segredoTeste); cod != 400 {
		t.Fatalf("endereço inválido: esperava 400, veio %d", cod)
	}
	insistir(t, "POST", urls[seguidor]+"/membros", novo)

	insistir(t, "DELETE", urls[seguidor]+fmt.Sprintf("/membros/%d", lider), "")
	ps[lider].desligar()
	insistir(t, "PUT", urls[4]+"/kv/filme", "Persona")

	ps[4].desligar()
	ps[4].ligar(t)
	ps[seguidor].desligar()
	ps[seguidor].op.pares = nil
	ps[seguidor].ligar(t)

	for chave, esperado := range map[string]string{"diretor": "Bergman", "filme": "Persona"} {
		if v := insistir(t, "GET", urls[4]+"/kv/"+chave, ""); v != esperado {
			t.Errorf("%s: esperava %q, veio %q", chave, esperado, v)
		}
	}
	var ms []membro
	json.Unmarshal([]byte(insistir(t, "GET", urls[4]+"/membros", "")), &ms)
	if len(ms) != 3 {
		t.Fatalf("esperava 3 membros, vieram %v", ms)
	}
	for _, m := range ms {
		if m.ID == lider || m.URL != urls[m.ID] {
			t.Errorf("membro errado: %+v", m)
		}
	}
}

func TestSemSegredoNaoMudaMembros(t *testing.T) {
	p := &processo{op: opcoes{id: 1, url: porta(t), dados: t.TempDir()}}
	p.ligar(t)
	defer p.desligar()
	if cod, _ := pedir(t, "POST", p.op.url+"/membros", `{"id":2,"url":"http://localhost:1"}`, ""); cod != 403 {
		t.Fatalf("esperava 403, veio %d", cod)
	}
}

func TestLerPares(t *testing.T) {
	m, err := lerPares("2=http://a:1/, 3=https://b")
	if err != nil || m[2] != "http://a:1" || m[3] != "https://b" {
		t.Fatalf("%v %v", m, err)
	}
	for _, ruim := range []string{"x=http://a", "2", "2=a:1"} {
		if _, err := lerPares(ruim); err == nil {
			t.Errorf("%q deveria falhar", ruim)
		}
	}
}
