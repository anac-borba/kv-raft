package kv

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

func aplicarTx(l *Loja, indice uint64, c Comando) {
	b, _ := json.Marshal(c)
	l.Aplicar(indice, 1, b)
}

func TestTransacaoSobreviveAFotografiaEPublicaJunto(t *testing.T) {
	l := NovaLoja()
	l.LimiteMudancas = 100
	aplicarTx(l, 1, Comando{Op: "put", Chave: "a", Valor: "1"})
	tx := &Transacao{Trava: Trava{Dona: "x", N: 1, Grupos: []int{1}}, Compara: map[string]Celula{"c": {}},
		Escreve: map[string]Celula{"a": {Valor: "\xff", Existe: true}, "b": {Valor: "2", Existe: true}}}
	aplicarTx(l, 2, Comando{Op: "preparar", Tx: tx})
	aplicarTx(l, 3, Comando{Op: "put", Chave: "a", Valor: "atropelou"})

	b, err := json.Marshal(foto{Dados: l.dados, Clientes: l.clientes, Indice: 3, Historico: l.historico.salvar(), Transacoes: &l.transacoes})
	if err != nil {
		t.Fatal(err)
	}
	outra := NovaLoja()
	outra.LimiteMudancas = 100
	outra.Restaurar(b)
	for op, preso := range map[string][3]bool{"get": {true, true, false}, "put": {true, true, true}} {
		for i, k := range []string{"a", "b", "c"} {
			if (outra.transacoes.bloqueia(op, k) != nil) != preso[i] {
				t.Errorf("%s em %q: a trava ficou errada depois da fotografia", op, k)
			}
		}
	}
	fim := *tx
	fim.Confirmada = true
	aplicarTx(outra, 4, Comando{Op: "terminar", Tx: &fim})
	if c := outra.Copia(); c["a"] != "\xff" || c["b"] != "2" || outra.Presas() != 0 {
		t.Fatalf("ficou %q", c)
	}
	ctx, cancelar := context.WithTimeout(context.Background(), time.Second)
	defer cancelar()
	ms, err := outra.Mudancas(ctx, 3, 1)
	if err != nil || len(ms) != 2 {
		t.Errorf("as duas escritas da transação precisam sair juntas: %v %v", ms, err)
	}
}
