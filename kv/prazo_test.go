package kv

import (
	"encoding/json"
	"net/url"
	"reflect"
	"strings"
	"testing"
)

func TestChaveVenceNoLogENaoNoRelogioDeCadaNo(t *testing.T) {
	l := NovaLoja()
	l.LimiteMudancas = 100
	aplicarTx(l, 1, Comando{Op: "put", Chave: "a", Valor: "1", Prazo: 1000, Agora: 5000})
	aplicarTx(l, 2, Comando{Op: "put", Chave: "b", Valor: "2", Prazo: 9000, Agora: 4000})
	if l.prazos["b"] != 14000 {
		t.Fatalf("um líder com o relógio atrasado não pode encurtar o prazo: %d", l.prazos["b"])
	}
	aplicarTx(l, 3, Comando{Op: "vencer", Agora: 5999})
	if len(l.dados) != 2 {
		t.Fatal("venceu antes da hora")
	}
	aplicarTx(l, 4, Comando{Op: "vencer", Agora: 6000})
	if _, viva := l.dados["a"]; viva || len(l.prazos) != 1 {
		t.Fatal("a chave não venceu")
	}
	if ult := l.historico.lista[len(l.historico.lista)-1]; ult.Op != "del" || ult.Chave != "a" || ult.Indice != 4 {
		t.Fatalf("quem acompanha as mudanças precisa saber: %+v", ult)
	}
}

func TestGravarDeNovoOuApagarTiraOPrazo(t *testing.T) {
	for _, c := range []Comando{{Op: "put", Chave: "a", Valor: "2"}, {Op: "trocar", Chave: "a", Antes: "1", Valor: "2"}} {
		l := NovaLoja()
		aplicarTx(l, 1, Comando{Op: "put", Chave: "a", Valor: "1", Prazo: 10, Agora: 1})
		aplicarTx(l, 2, c)
		aplicarTx(l, 3, Comando{Op: "vencer", Agora: 99999})
		if l.dados["a"] != "2" {
			t.Errorf("%s: o prazo antigo apagou o valor novo", c.Op)
		}
	}
	l := NovaLoja()
	aplicarTx(l, 1, Comando{Op: "put", Chave: "a", Valor: "1", Prazo: 10, Agora: 1})
	aplicarTx(l, 2, Comando{Op: "del", Chave: "a"})
	aplicarTx(l, 3, Comando{Op: "put", Chave: "a", Valor: "2"})
	aplicarTx(l, 4, Comando{Op: "vencer", Agora: 99999})
	if l.dados["a"] != "2" {
		t.Error("o prazo sobreviveu à chave apagada")
	}
}

func TestPrazoSobreviveAFotografiaEAMudancaDeGrupo(t *testing.T) {
	de, para := NovaLoja(), NovaLoja()
	aplicarTx(de, 1, Comando{Op: "particionar", Valor: "todas"})
	aplicarTx(para, 1, Comando{Op: "particionar", Valor: "nenhuma"})
	aplicarTx(de, 2, Comando{Op: "put", Chave: "a", Valor: "1", Prazo: 1000, Agora: 1000})
	b, _ := json.Marshal(foto{Dados: de.dados, Clientes: de.clientes, Indice: 2, Divisao: de.divisao, Transacoes: &de.transacoes, Prazos: de.prazos, Relogio: de.relogio})
	outra := NovaLoja()
	outra.Restaurar(b)
	if outra.prazos["a"] != 2000 || outra.relogio != 1000 {
		t.Fatalf("a fotografia perdeu o prazo: %v %d", outra.prazos, outra.relogio)
	}
	f := FaixaDe("a")
	pacote := outra.mudarDivisao(Comando{Op: "soltar", Faixa: f, Epoca: 2})
	aplicarTx(para, 2, Comando{Op: "receber", Faixa: f, Epoca: 2, Valor: pacote.Valor})
	if para.prazos["a"] != 2000 || len(outra.prazos) != 0 {
		t.Fatalf("a faixa mudou de grupo sem o prazo: %v, e deixou %v", para.prazos, outra.prazos)
	}
}

func TestVencerEsperaATransacaoAcabar(t *testing.T) {
	l := NovaLoja()
	aplicarTx(l, 1, Comando{Op: "put", Chave: "a", Valor: "1", Prazo: 10, Agora: 1})
	tx := &Transacao{Trava: Trava{Dona: "x", N: 1}, Compara: map[string]Celula{"a": {Valor: "1", Existe: true}}, Escreve: map[string]Celula{"b": {Valor: "2", Existe: true}}}
	aplicarTx(l, 2, Comando{Op: "preparar", Tx: tx})
	aplicarTx(l, 3, Comando{Op: "vencer", Agora: 99999})
	if _, viva := l.dados["a"]; !viva {
		t.Fatal("a chave sumiu no meio da transação que conferiu o valor dela")
	}
	if l.temVencida(99999) {
		t.Fatal("o líder ficaria propondo vencer sem parar")
	}
	aplicarTx(l, 4, Comando{Op: "terminar", Tx: tx})
	if !l.temVencida(99999) {
		t.Fatal("depois da transação, a chave precisa vencer")
	}
}

func TestPedidos(t *testing.T) {
	for txt, quer := range map[string]int64{"": 0, "vence=30s": 30000, "vence=1h30m": 5400000, "vence=0s": -1, "vence=-1s": -1, "vence=30": -1, "vence=999999h": -1} {
		q, _ := url.ParseQuery(txt)
		if n, err := PrazoDoPedido(q); (err != nil) != (quer < 0) || (err == nil && n != quer) {
			t.Errorf("%q: %d %v", txt, n, err)
		}
	}
	for txt, quer := range map[string][2]string{"prefixo=filme/": {"filme/", "filme0"}, "prefixo=%C3%BF&de=a": {"ÿ", "\xc3\xc0"}, "de=b&ate=c": {"b", "c"}, "prefixo=a&de=ab": {"ab", "b"}} {
		q, _ := url.ParseQuery(txt)
		if de, ate, n, err := TrechoDoPedido(q); err != nil || n != 100 || !reflect.DeepEqual([2]string{de, ate}, quer) {
			t.Errorf("%q: %q %q %v", txt, de, ate, err)
		}
	}
	for _, txt := range []string{"limite=0", "limite=1001", "limite=x", "prefixo=a&ate=b", "de=%ff"} {
		q, _ := url.ParseQuery(txt)
		if _, _, _, err := TrechoDoPedido(q); err == nil {
			t.Errorf("%q devia ser recusado", txt)
		}
	}
	if FimDoPrefixo("\xff\xff") != "" || FimDoPrefixo("a\xff") != "b" {
		t.Error("fim do prefixo errado")
	}
}

func TestItemBinario(t *testing.T) {
	b, _ := json.Marshal(Item{"a", "\xff", 0})
	var i Item
	if json.Unmarshal(b, &i) != nil || i.Valor != "\xff" || strings.Contains(string(b), "vence") {
		t.Errorf("%s %+v", b, i)
	}
}
