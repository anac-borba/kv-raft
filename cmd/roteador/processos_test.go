package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anac-borba/kv-raft/grupos"
	"github.com/anac-borba/kv-raft/kv"
)

func porta(t *testing.T) string {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return fmt.Sprint(l.Addr().(*net.TCPAddr).Port)
}

type processos struct {
	t     *testing.T
	pasta string
}

func (p processos) ligar(nome string, args ...string) *exec.Cmd {
	c := exec.Command(filepath.Join(p.pasta, nome), args...)
	c.Env = append(os.Environ(), "KVRAFT_SEGREDO=teste")
	if err := c.Start(); err != nil {
		p.t.Fatal(err)
	}
	p.t.Cleanup(func() { c.Process.Kill(); c.Wait() })
	return c
}

func (p processos) cluster(nome string) ([]string, []*exec.Cmd) {
	portas, urls, nos := []string{porta(p.t), porta(p.t), porta(p.t)}, []string{}, []*exec.Cmd{}
	for _, x := range portas {
		urls = append(urls, "http://127.0.0.1:"+x)
	}
	for i := range portas {
		var pares []string
		for j, u := range urls {
			if j != i {
				pares = append(pares, fmt.Sprintf("%d=%s", j+1, u))
			}
		}
		nos = append(nos, p.ligar("kvnode", "-id", fmt.Sprint(i+1), "-addr", "127.0.0.1:"+portas[i], "-url", urls[i], "-pares", strings.Join(pares, ","), "-dados", filepath.Join(p.pasta, nome)))
	}
	return urls, nos
}

func pedir(t *testing.T, metodo, url, corpo string) (int, string) {
	t.Helper()
	req, _ := http.NewRequest(metodo, url, strings.NewReader(corpo))
	req.Header.Set("X-Cluster-Segredo", "teste")
	r, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Body.Close()
	b, _ := io.ReadAll(r.Body)
	return r.StatusCode, string(b)
}

func ate(t *testing.T, o string, f func() bool) {
	t.Helper()
	for fim := time.Now().Add(20 * time.Second); time.Now().Before(fim); time.Sleep(50 * time.Millisecond) {
		if f() {
			return
		}
	}
	t.Fatal("esperei demais: ", o)
}

func TestDoisGruposDeProcessosComQuedaEEspelho(t *testing.T) {
	if testing.Short() {
		t.Skip("liga dez processos")
	}
	p := processos{t, t.TempDir()}
	if b, err := exec.Command("go", "build", "-o", p.pasta, "../kvnode", ".", "../espelho").CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, b)
	}
	registro, _ := p.cluster("registro")
	um, nosUm := p.cluster("um")
	dois, _ := p.cluster("dois")
	lista := "1=" + strings.Join(um, ",") + ";2=" + strings.Join(dois, ",")
	x := porta(t)
	base := "http://127.0.0.1:" + x
	p.ligar("roteador", "-addr", "127.0.0.1:"+x, "-registro", strings.Join(registro, ","), "-grupos", lista)
	espelhado := filepath.Join(p.pasta, "mudancas")
	p.ligar("espelho", "-grupos", lista, "-pasta", espelhado)

	ate(t, "o roteador dividir as chaves", func() bool {
		r, err := http.NewRequest("POST", base+"/iniciar/1", nil)
		if err != nil {
			return false
		}
		r.Header.Set("X-Cluster-Segredo", "teste")
		resp, err := http.DefaultClient.Do(r)
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == 200
	})
	if r, err := http.Post(base+"/equilibrar", "", nil); err != nil || r.StatusCode != http.StatusForbidden {
		t.Error("equilibrar sem o segredo devia ser recusado")
	}
	certo := map[string]string{}
	for i := range 40 {
		k, v := fmt.Sprint("chave ", i), fmt.Sprintf("valor %d\x00\xff", i)
		if c, b := pedir(t, "PUT", base+"/kv/"+strings.ReplaceAll(k, " ", "%20"), v); c != 200 {
			t.Fatalf("PUT respondeu %d: %s", c, b)
		}
		certo[k] = v
	}
	nosUm[0].Process.Kill()
	ate(t, "equilibrar com um nó a menos", func() bool { c, _ := pedir(t, "POST", base+"/equilibrar", ""); return c == 200 })
	_, corpo := pedir(t, "GET", base+"/mapa", "")
	var m grupos.Mapa
	if err := json.Unmarshal([]byte(corpo), &m); err != nil {
		t.Fatal(err)
	}
	conta := map[int]int{}
	for _, d := range m.Donos {
		conta[d]++
	}
	if conta[1] != 32 || conta[2] != 32 {
		t.Errorf("a divisão ficou %v", conta)
	}
	for i := range 40 {
		k := fmt.Sprint("chave ", i)
		rota := base + "/kv/" + strings.ReplaceAll(k, " ", "%20")
		if i%4 == 0 {
			if c, b := pedir(t, "DELETE", rota, ""); c != 200 {
				t.Fatalf("DELETE respondeu %d: %s", c, b)
			}
			delete(certo, k)
			if c, _ := pedir(t, "GET", rota, ""); c != 404 {
				t.Errorf("%s devia ter sumido, e veio %d", k, c)
			}
		} else if c, v := pedir(t, "GET", rota, ""); c != 200 || v != certo[k] {
			t.Errorf("%s voltou %d %q", k, c, v)
		}
	}
	fora := ""
	for k := range certo {
		if m.Donos[kv.FaixaDe(k)] == 2 {
			fora = k
		}
	}
	if c, _ := pedir(t, "GET", um[1]+"/kv/"+strings.ReplaceAll(fora, " ", "%20"), ""); c != http.StatusMisdirectedRequest {
		t.Errorf("o grupo 1 devia recusar uma chave do grupo 2, e veio %d", c)
	}

	deUm, deDois := "", fora
	for k := range certo {
		if m.Donos[kv.FaixaDe(k)] == 1 {
			deUm = k
		}
	}
	transacao := func(se, escreve map[string]string) (int, string) {
		b, _ := json.Marshal(map[string]any{"se": se, "escreve": escreve})
		return pedir(t, "POST", base+"/transacao", string(b))
	}
	if c, b := transacao(nil, map[string]string{deUm: "10", deDois: "0"}); c != 200 {
		t.Fatalf("a transação entre os dois grupos respondeu %d: %s", c, b)
	}
	if c, _ := transacao(map[string]string{deUm: "11"}, map[string]string{deUm: "0", deDois: "11"}); c != http.StatusConflict {
		t.Errorf("a comparação não valia, e veio %d", c)
	}
	if c, _ := pedir(t, "POST", base+"/transacao", `{"escreva":{}}`); c != http.StatusBadRequest {
		t.Errorf("um pedido errado devia dar 400, e veio %d", c)
	}
	certo[deUm], certo[deDois] = "10", "0"
	largado := &grupos.Remoto{URLs: dois, Segredo: "teste", HTTP: http.DefaultClient}
	if _, err := largado.Executar(kv.Comando{Op: "preparar", Tx: &kv.Transacao{Trava: kv.Trava{Dona: "sumiu", N: 1, Grupos: []int{1, 2}}, Escreve: map[string]kv.Celula{deDois: {Valor: "x", Existe: true}}}}, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if c, v := pedir(t, "GET", base+"/kv/"+strings.ReplaceAll(deDois, " ", "%20"), ""); c != 200 || v != "0" {
		t.Errorf("a transação largada no meio travou a chave: %d %q", c, v)
	}

	ate(t, "o espelho alcançar o banco", func() bool {
		ultimas := map[string]kv.Mudanca{}
		for _, g := range []string{"1", "2"} {
			f, err := os.Open(filepath.Join(espelhado, g+".jsonl"))
			if err != nil {
				return false
			}
			for s := bufio.NewScanner(f); s.Scan(); {
				var x kv.Mudanca
				if json.Unmarshal(s.Bytes(), &x) != nil {
					break
				}
				if a, ok := ultimas[x.Chave]; !ok || x.Depois(a) {
					ultimas[x.Chave] = x
				}
			}
			f.Close()
		}
		vivas := 0
		for k, x := range ultimas {
			if x.Op == "put" {
				if vivas++; certo[k] != x.Valor {
					return false
				}
			}
		}
		return vivas == len(certo)
	})
}
