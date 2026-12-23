package lin

import "testing"

func TestLinearizavel(t *testing.T) {
	// A escreve 1; B lê enquanto a escrita acontece (pode ver 0 ou 1); C lê depois e vê 1.
	h := []Op{
		{Cliente: 1, Inicio: 0, Fim: 10, Tipo: "put", Chave: "x", Valor: "1"},
		{Cliente: 2, Inicio: 5, Fim: 6, Tipo: "get", Chave: "x"},
		{Cliente: 3, Inicio: 11, Fim: 12, Tipo: "get", Chave: "x", Valor: "1", Existe: true},
	}
	if r := Verificar(h); !r.Ok {
		t.Fatalf("deveria ser linearizável: %+v", r)
	}
}

func TestLeituraVelha(t *testing.T) {
	// A escrita de 2 terminou antes da leitura começar, mas a leitura ainda viu 1.
	h := []Op{
		{Cliente: 1, Inicio: 0, Fim: 1, Tipo: "put", Chave: "x", Valor: "1"},
		{Cliente: 1, Inicio: 2, Fim: 3, Tipo: "put", Chave: "x", Valor: "2"},
		{Cliente: 2, Inicio: 4, Fim: 5, Tipo: "get", Chave: "x", Valor: "1", Existe: true},
	}
	if r := Verificar(h); r.Ok || r.Chave != "x" {
		t.Fatalf("leitura velha deveria ser recusada: %+v", r)
	}
}

func TestValorQueVoltou(t *testing.T) {
	// O valor 1 aparece, some (2) e volta: uma escrita repetida aplicada duas vezes.
	h := []Op{
		{Cliente: 1, Inicio: 0, Fim: 100, Tipo: "put", Chave: "x", Valor: "1"},
		{Cliente: 2, Inicio: 1, Fim: 2, Tipo: "put", Chave: "x", Valor: "2"},
		{Cliente: 3, Inicio: 3, Fim: 4, Tipo: "get", Chave: "x", Valor: "1", Existe: true},
		{Cliente: 3, Inicio: 5, Fim: 6, Tipo: "get", Chave: "x", Valor: "2", Existe: true},
		{Cliente: 3, Inicio: 7, Fim: 8, Tipo: "get", Chave: "x", Valor: "1", Existe: true},
	}
	if r := Verificar(h); r.Ok {
		t.Fatalf("1 → 2 → 1 com uma escrita só de 1 não é linearizável")
	}
}

func TestEscritaSemResposta(t *testing.T) {
	// A escrita deu tempo esgotado: pode ter acontecido bem depois, ou nunca.
	h := []Op{
		{Cliente: 1, Inicio: 0, Fim: Pendente, Tipo: "put", Chave: "x", Valor: "1", SemResposta: true},
		{Cliente: 2, Inicio: 50, Fim: 51, Tipo: "get", Chave: "x"},
		{Cliente: 2, Inicio: 60, Fim: 61, Tipo: "get", Chave: "x", Valor: "1", Existe: true},
	}
	if r := Verificar(h); !r.Ok {
		t.Fatalf("deveria aceitar a escrita atrasada: %+v", r)
	}
}

func TestChavesIndependentes(t *testing.T) {
	h := []Op{
		{Cliente: 1, Inicio: 0, Fim: 1, Tipo: "put", Chave: "a", Valor: "1"},
		{Cliente: 1, Inicio: 2, Fim: 3, Tipo: "get", Chave: "b"},
		{Cliente: 1, Inicio: 4, Fim: 5, Tipo: "del", Chave: "a", Existe: true},
		{Cliente: 1, Inicio: 6, Fim: 7, Tipo: "get", Chave: "a"},
	}
	if r := Verificar(h); !r.Ok || r.Total != 4 {
		t.Fatalf("%+v", r)
	}
}
