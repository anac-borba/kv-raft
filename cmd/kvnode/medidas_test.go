package main

import (
	"encoding/json"
	"net/http"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestMetricasTemTudoQueOsAlertasUsam(t *testing.T) {
	h := noUnico(t)
	enviarCorpo(t, http.MethodPut, h.URL+"/kv/a", strings.NewReader("1"))
	enviarCorpo(t, http.MethodGet, h.URL+"/kv/nada", nil)
	_, txt := enviarCorpo(t, http.MethodGet, h.URL+"/metrics", nil)
	alertas, err := os.ReadFile("../../docs/operacao/alertas.yml")
	if err != nil {
		t.Fatal(err)
	}
	for _, nome := range regexp.MustCompile(`kvraft_\w+`).FindAllString(string(alertas), -1) {
		if !strings.Contains(txt, "\n"+nome) && !strings.Contains(txt, "# TYPE "+nome+" ") {
			t.Errorf("o alerta usa %s, que não existe em /metrics", nome)
		}
	}
	for _, linha := range []string{"kvraft_lider 1", `kvraft_pedidos_segundos_count{op="gravar",resposta="200"} 1`, `kvraft_pedidos_segundos_count{op="ler",resposta="404"} 1`} {
		if !strings.Contains(txt, linha+"\n") {
			t.Errorf("faltou %q", linha)
		}
	}
	bom := regexp.MustCompile(`^(# (HELP|TYPE) kvraft_\w+ .+|kvraft_\w+(\{(\w+="[^"]*",?)+\})? [-+.\deInf]+)$`)
	for _, l := range strings.Split(strings.TrimSpace(txt), "\n") {
		if !bom.MatchString(l) {
			t.Errorf("linha fora do formato: %q", l)
		}
	}
}

func TestPainelMostraQuemNaoResponde(t *testing.T) {
	urls, ps := map[int]string{1: porta(t), 2: porta(t), 3: porta(t)}, map[int]*processo{}
	for id := range urls {
		pares := map[int]string{}
		for o, u := range urls {
			if o != id {
				pares[o] = u
			}
		}
		ps[id] = &processo{op: opcoes{id: id, url: urls[id], pares: pares, dados: t.TempDir()}}
		ps[id].ligar(t)
	}
	defer ps[1].desligar()
	defer ps[2].desligar()
	ps[3].desligar()
	var nos []noDoPainel
	for fim := time.Now().Add(10 * time.Second); time.Now().Before(fim); time.Sleep(50 * time.Millisecond) {
		_, txt := enviarCorpo(t, http.MethodGet, urls[1]+"/painel.json", nil)
		if json.Unmarshal([]byte(txt), &nos) == nil && len(nos) == 3 && nos[1].Responde && nos[1].Medidas.Lider > 0 {
			break
		}
	}
	if len(nos) != 3 || !nos[0].Responde || !nos[1].Responde || nos[2].Responde {
		t.Fatalf("painel: %+v", nos)
	}
	if _, txt := enviarCorpo(t, http.MethodGet, urls[2]+"/painel", nil); !strings.Contains(txt, "Saúde do cluster") {
		t.Error("a página não abriu")
	}
}
