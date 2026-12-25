package raft

import (
	"errors"
	"testing"
)

type armazemQuebrado struct {
	ArmazemMemoria
	quebrado bool
}

func (a *armazemQuebrado) Salvar(ed EstadoDuravel, log []Entrada) error {
	if a.quebrado {
		return errors.New("disco cheio")
	}
	return a.ArmazemMemoria.Salvar(ed, log)
}

func noComDisco(t *testing.T) (*No, *armazemQuebrado) {
	t.Helper()
	a := &armazemQuebrado{}
	n, err := Novo(1, []int{2, 3}, nil, a, nil, ConfigPadrao())
	if err != nil {
		t.Fatal(err)
	}
	n.TratarAnexar(PedidoAnexar{Termo: 1, Lider: 2})
	a.quebrado = true
	return n, a
}

func TestDiscoComDefeitoNaoConfirmaEntrada(t *testing.T) {
	n, _ := noComDisco(t)
	if r := n.TratarAnexar(PedidoAnexar{Termo: 1, Lider: 2, Entradas: []Entrada{{Termo: 1, Comando: []byte("x")}}}); r.Sucesso {
		t.Fatal("confirmou uma entrada que não foi gravada")
	}
}

func TestDiscoComDefeitoNaoVota(t *testing.T) {
	n, _ := noComDisco(t)
	if r := n.TratarPedidoVoto(PedidoVoto{Termo: 2, Candidato: 3, UltimoIndice: 5, UltimoTermo: 1}); r.Votou {
		t.Fatal("deu um voto que não foi gravado e poderia votar de novo depois de reiniciar")
	}
}

func TestDiscoComDefeitoRecusaFotografia(t *testing.T) {
	n, _ := noComDisco(t)
	foto := PedidoFoto{Termo: 1, Lider: 2, IndiceFoto: 9, TermoFoto: 1, Dados: []byte("{}"), Membros: []int{1, 2, 3}}
	for i := 0; i < 2; i++ {
		if r := n.TratarInstalarFoto(foto); !r.Recusou {
			t.Fatalf("tentativa %d: o líder contaria a fotografia como gravada", i+1)
		}
	}
}

func TestDiscoComDefeitoNaoAceitaProposta(t *testing.T) {
	a := &armazemQuebrado{}
	n, _ := Novo(1, nil, nil, a, nil, ConfigPadrao())
	n.mu.Lock()
	n.iniciarEleicao()
	n.mu.Unlock()
	a.quebrado = true
	if _, _, ok := n.Propor([]byte("x")); ok {
		t.Fatal("aceitou uma proposta que não foi gravada")
	}
}
