package main

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anac-borba/kv-raft/raft"
)

func certs(t *testing.T, pasta string, args ...string) {
	t.Helper()
	if err := comandoCerts(append([]string{"-pasta", pasta}, args...), io.Discard); err != nil {
		t.Fatal(err)
	}
}

func navegador(t *testing.T, pastaCA, pastaCert, nome string) *http.Client {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(pastaCA, arquivoCA))
	if err != nil {
		t.Fatal(err)
	}
	raizes := x509.NewCertPool()
	raizes.AppendCertsFromPEM(b)
	c := &tls.Config{RootCAs: raizes}
	if nome != "" {
		par, err := tls.LoadX509KeyPair(filepath.Join(pastaCert, nome+".crt"), filepath.Join(pastaCert, nome+".key"))
		if err != nil {
			t.Fatal(err)
		}
		c.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) { return &par, nil }
	}
	return &http.Client{Timeout: 8 * time.Second, Transport: &http.Transport{TLSClientConfig: c}}
}

func falar(c *http.Client, metodo, url, corpo string) (int, string) {
	req, _ := http.NewRequest(metodo, url, bytes.NewReader([]byte(corpo)))
	r, err := c.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer r.Body.Close()
	b, _ := io.ReadAll(r.Body)
	return r.StatusCode, strings.TrimSpace(string(b))
}

func ate200(t *testing.T, c *http.Client, metodo, url, corpo string) string {
	t.Helper()
	var cod int
	var txt string
	for fim := time.Now().Add(15 * time.Second); time.Now().Before(fim); time.Sleep(50 * time.Millisecond) {
		if cod, txt = falar(c, metodo, url, corpo); cod == 200 {
			return txt
		}
	}
	t.Fatalf("%s %s: %d %s", metodo, url, cod, txt)
	return ""
}

func ligarTLS(t *testing.T, op opcoes) *processo {
	t.Helper()
	s, err := novoServidor(op)
	if err != nil {
		t.Fatal(err)
	}
	l, err := net.Listen("tcp", strings.TrimPrefix(op.url, "https://"))
	if err != nil {
		t.Fatal(err)
	}
	web := &httptest.Server{Listener: l, TLS: op.seg.servidor(), Config: &http.Server{Handler: s.rotas()}}
	web.StartTLS()
	s.no.Iniciar()
	p := &processo{op: op, s: s, web: web}
	t.Cleanup(p.desligar)
	return p
}

func TestClusterComCertificados(t *testing.T) {
	pasta, outra := t.TempDir(), t.TempDir()
	certs(t, pasta, "-nos", "1,2,3,4", "-admin", "-cliente", "ana")
	certs(t, outra, "-nos", "1", "-admin")

	urls := map[int]string{}
	for id := 1; id <= 4; id++ {
		urls[id] = strings.Replace(porta(t), "http://", "https://", 1)
	}
	ps := map[int]*processo{}
	for id := 1; id <= 4; id++ {
		seg, err := abrirSeguranca(pasta, id)
		if err != nil {
			t.Fatal(err)
		}
		op := opcoes{id: id, url: urls[id], dados: t.TempDir(), entrar: id == 4, pares: map[int]string{}, seg: seg, soIdentificados: true}
		for o := 1; o <= 3 && id != 4; o++ {
			if o != id {
				op.pares[o] = urls[o]
			}
		}
		ps[id] = ligarTLS(t, op)
	}
	ana, admin, anonimo := navegador(t, pasta, pasta, "cliente-ana"), navegador(t, pasta, pasta, "admin"), navegador(t, pasta, "", "")
	ate200(t, ana, "PUT", urls[1]+"/kv/diretor", "Bergman")

	voto := func(candidato int) string {
		b, _ := json.Marshal(raft.PedidoVoto{Termo: 999, Candidato: candidato, UltimoIndice: 999, UltimoTermo: 999})
		return string(b)
	}
	quatro := fmt.Sprintf(`{"id":4,"url":%q}`, urls[4])
	antes := ps[1].s.no.Situacao().Termo
	for nome, c := range map[string]struct {
		quem         *http.Client
		metodo, rota string
		corpo        string
		cod          int
		recusaNoTLS  bool
	}{
		"sem certificado não vota":             {anonimo, "POST", "/raft/voto", voto(2), 403, false},
		"cliente não se passa por nó":          {ana, "POST", "/raft/voto", voto(2), 403, false},
		"admin não se passa por nó":            {admin, "POST", "/raft/voto", voto(2), 403, false},
		"nó 3 não fala em nome do nó 2":        {navegador(t, pasta, pasta, "no3"), "POST", "/raft/voto", voto(2), 403, false},
		"nó de outra autoridade é recusado":    {navegador(t, pasta, outra, "no1"), "POST", "/raft/voto", voto(1), 0, true},
		"admin de outra autoridade é recusado": {navegador(t, pasta, outra, "admin"), "POST", "/membros", quatro, 0, true},
		"cliente não muda membros":             {ana, "POST", "/membros", quatro, 403, false},
		"nó não muda membros":                  {navegador(t, pasta, pasta, "no3"), "POST", "/membros", quatro, 403, false},
		"sem certificado não lê":               {anonimo, "GET", "/kv/diretor", "", 403, false},
		"membro novo não pode ser http":        {admin, "POST", "/membros", `{"id":4,"url":"http://localhost:1"}`, 400, false},
	} {
		cod, txt := falar(c.quem, c.metodo, urls[1]+c.rota, c.corpo)
		if cod != c.cod || (c.recusaNoTLS && !strings.Contains(txt, "tls:") && !strings.Contains(txt, "connection reset") && !strings.Contains(txt, "broken pipe")) {
			t.Errorf("%s: esperava %d, veio %d %s", nome, c.cod, cod, txt)
		}
	}
	if depois := ps[1].s.no.Situacao().Termo; depois >= 999 {
		t.Fatalf("um pedido recusado mudou o termo de %d para %d", antes, depois)
	}

	ate200(t, admin, "POST", urls[1]+"/membros", quatro)
	if v := ate200(t, ana, "GET", urls[4]+"/kv/diretor", ""); v != "Bergman" {
		t.Fatalf("o nó novo devolveu %q", v)
	}

	certs(t, pasta, "-revogar", "cliente-ana")
	if cod, _ := falar(ana, "GET", urls[1]+"/kv/diretor", ""); cod == 200 {
		t.Fatal("o certificado revogado continuou valendo numa conexão já aberta")
	}
	certs(t, pasta, "-revogar", "no3")
	if cod, _ := falar(navegador(t, pasta, pasta, "no3"), "POST", urls[1]+"/raft/voto", voto(3)); cod == 200 {
		t.Fatal("o nó revogado ainda foi ouvido")
	}
	certs(t, pasta, "-cliente", "bia")
	ate200(t, navegador(t, pasta, pasta, "cliente-bia"), "PUT", urls[1]+"/kv/filme", "Persona")
}

func TestNoSoFalaComQuemEsperava(t *testing.T) {
	pasta := t.TempDir()
	certs(t, pasta, "-nos", "1,2,3")
	tres, err := abrirSeguranca(pasta, 3)
	if err != nil {
		t.Fatal(err)
	}
	impostor := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "{}") }))
	impostor.TLS = tres.servidor()
	impostor.StartTLS()
	defer impostor.Close()
	um, _ := abrirSeguranca(pasta, 1)
	if _, err := um.cliente(2).Get(impostor.URL); err == nil || !strings.Contains(err.Error(), "esperava o nó 2") {
		t.Fatalf("esperava recusa, veio %v", err)
	}
	if r, err := um.cliente(3).Get(impostor.URL); err != nil {
		t.Fatal(err)
	} else {
		r.Body.Close()
	}
}

func TestCertificadosNoDisco(t *testing.T) {
	pasta := t.TempDir()
	certs(t, pasta, "-nos", "1")
	for _, n := range []string{"ca.key", "no1.key"} {
		if i, _ := os.Stat(filepath.Join(pasta, n)); i.Mode().Perm() != 0o600 {
			t.Errorf("%s está com permissão %v", n, i.Mode().Perm())
		}
	}
	for _, ruim := range [][]string{{"-nos", "1"}, {"-nos", "x"}, {"-nos", "0"}, {"-cliente", "../fora"}, {"-revogar", "no9"}} {
		if err := comandoCerts(append([]string{"-pasta", pasta}, ruim...), io.Discard); err == nil {
			t.Errorf("%v deveria falhar", ruim)
		}
	}
	os.Rename(filepath.Join(pasta, "no1.crt"), filepath.Join(pasta, "no2.crt"))
	os.Rename(filepath.Join(pasta, "no1.key"), filepath.Join(pasta, "no2.key"))
	if _, err := abrirSeguranca(pasta, 2); err == nil {
		t.Error("o nó 2 subiu com o certificado do nó 1")
	}
}
