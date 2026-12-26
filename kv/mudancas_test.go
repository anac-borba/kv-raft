package kv

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func aplicar(l *Loja, i uint64, c Comando) {
	b, _ := json.Marshal(c)
	l.Aplicar(i, 1, b)
}

func TestMudancasSoDoQueMudou(t *testing.T) {
	l := NovaLoja()
	l.LimiteMudancas = 10
	put := Comando{Op: "put", Chave: "a", Valor: "1", Cliente: "c", Seq: 1}
	aplicar(l, 1, put)
	aplicar(l, 2, put)
	aplicar(l, 3, Comando{Op: "del", Chave: "nada"})
	aplicar(l, 4, Comando{Op: "trocar", Chave: "a", Antes: "9", Valor: "2"})
	aplicar(l, 5, Comando{Op: "trocar", Chave: "a", Antes: "1", Valor: "3"})
	aplicar(l, 6, Comando{Op: "del", Chave: "a"})
	ms, err := l.Mudancas(context.Background(), 0, 10)
	if err != nil {
		t.Fatal(err)
	}
	var veio []string
	for _, m := range ms {
		veio = append(veio, fmt.Sprint(m.Indice, m.Op, m.Chave, m.Valor))
	}
	if fmt.Sprint(veio) != "[1puta1 5puta3 6dela]" {
		t.Errorf("veio %v", veio)
	}
}

func TestQuemFicaParaTrasPrecisaDeRetrato(t *testing.T) {
	l := NovaLoja()
	l.LimiteMudancas = 3
	for i := uint64(1); i <= 10; i++ {
		aplicar(l, i, Comando{Op: "put", Chave: fmt.Sprint(i), Valor: "v"})
	}
	if _, err := l.Mudancas(context.Background(), 6, 10); !errors.Is(err, ErrAtrasado) {
		t.Fatalf("esperava ErrAtrasado, veio %v", err)
	}
	if ms, err := l.Mudancas(context.Background(), 7, 10); err != nil || len(ms) != 3 {
		t.Fatalf("esperava as 3 últimas, vieram %d, %v", len(ms), err)
	}
	r := l.Retrato()
	if r.Indice != 10 || len(r.Dados) != 10 {
		t.Errorf("retrato no índice %d com %d chaves", r.Indice, len(r.Dados))
	}
}

func TestFotografiaLevaAsMudancas(t *testing.T) {
	a := NovaLoja()
	a.LimiteMudancas = 5
	for i := uint64(1); i <= 8; i++ {
		aplicar(a, i, Comando{Op: "put", Chave: "k", Valor: fmt.Sprint(i)})
	}
	f, _ := json.Marshal(foto{Dados: a.dados, Clientes: a.clientes, Indice: 8, Historico: a.historico.salvar()})
	b := NovaLoja()
	b.LimiteMudancas = 5
	b.Restaurar(f)
	for _, l := range []*Loja{a, b} {
		aplicar(l, 9, Comando{Op: "put", Chave: "k", Valor: "9"})
	}
	x, _ := a.Mudancas(context.Background(), 4, 100)
	y, err := b.Mudancas(context.Background(), 4, 100)
	if err != nil || fmt.Sprint(x) != fmt.Sprint(y) {
		t.Errorf("as mudanças do nó restaurado são outras: %v e %v (%v)", x, y, err)
	}
	antiga := NovaLoja()
	antiga.LimiteMudancas = 5
	antiga.Restaurar([]byte(`{"dados":{"k":"1"},"clientes":{}}`))
	if _, err := antiga.Mudancas(context.Background(), 0, 1); !errors.Is(err, ErrAtrasado) {
		t.Errorf("uma fotografia antiga não sabe o que mudou antes dela, e veio %v", err)
	}
}

func TestMudancasEsperaAProxima(t *testing.T) {
	l := NovaLoja()
	l.LimiteMudancas = 5
	go func() {
		time.Sleep(20 * time.Millisecond)
		aplicar(l, 1, Comando{Op: "put", Chave: "a", Valor: "1"})
	}()
	ctx, cancelar := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelar()
	if ms, err := l.Mudancas(ctx, 0, 1); err != nil || len(ms) != 1 {
		t.Errorf("veio %v, %v", ms, err)
	}
}

func TestFaixaGrandeDemaisFicaOndeEsta(t *testing.T) {
	l := NovaLoja()
	aplicar(l, 1, Comando{Op: "particionar", Valor: "todas"})
	l.dados["g"] = texto(strings.Repeat("a", MaxFaixa))
	r := l.mudarDivisao(Comando{Op: "soltar", Faixa: FaixaDe("g"), Epoca: 2})
	if r.Existe || !strings.Contains(r.Valor, "8 MB") || !l.divisao.tem("g") || len(l.dados["g"]) != MaxFaixa {
		t.Errorf("a faixa saiu do lugar: %v %q", r.Existe, r.Valor)
	}
}

func TestPacoteAtrasadoNaoVoltaNoTempo(t *testing.T) {
	a, b := NovaLoja(), NovaLoja()
	aplicar(a, 1, Comando{Op: "particionar", Valor: "todas"})
	aplicar(b, 1, Comando{Op: "particionar", Valor: "nenhuma"})
	aplicar(a, 2, Comando{Op: "put", Chave: "k", Valor: "velho"})
	f := FaixaDe("k")
	velho := a.mudarDivisao(Comando{Op: "soltar", Faixa: f, Epoca: 2}).Valor
	receber := Comando{Op: "receber", Faixa: f, Epoca: 2, Valor: velho}
	aplicar(b, 2, receber)
	aplicar(b, 3, Comando{Op: "put", Chave: "k", Valor: "novo"})
	aplicar(b, 4, receber)
	if v := b.Copia()["k"]; v != "novo" {
		t.Errorf("o pacote repetido trouxe %q de volta", v)
	}
	b.mudarDivisao(Comando{Op: "soltar", Faixa: f, Epoca: 3})
	aplicar(b, 5, receber)
	if b.divisao.tem("k") {
		t.Error("o pacote atrasado devolveu a faixa a quem já tinha soltado")
	}
}
