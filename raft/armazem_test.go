package raft

import (
	"path/filepath"
	"testing"
)

func TestArmazemArquivoSobreviveReinicio(t *testing.T) {
	a := &ArmazemArquivo{Caminho: filepath.Join(t.TempDir(), "no1", "raft.json")}
	ed, log, err := a.Carregar()
	if err != nil || ed.VotouEm != -1 || log != nil {
		t.Fatalf("arquivo novo: %+v %v %v", ed, log, err)
	}
	entradas := []Entrada{{Termo: 0}, {Termo: 1, Comando: []byte(`{"op":"put"}`)}, {Termo: 2}}
	if err := a.Salvar(EstadoDuravel{Termo: 2, VotouEm: 3}, entradas); err != nil {
		t.Fatal(err)
	}
	b := &ArmazemArquivo{Caminho: a.Caminho}
	ed, log, err = b.Carregar()
	if err != nil || ed.Termo != 2 || ed.VotouEm != 3 || len(log) != 3 || string(log[1].Comando) != `{"op":"put"}` {
		t.Fatalf("lido: %+v %+v %v", ed, log, err)
	}
}

// Um nó sozinho se elege e confirma as próprias entradas.
func TestNoUnico(t *testing.T) {
	aplicadas := make(chan uint64, 10)
	n, _ := Novo(1, nil, nil, &ArmazemMemoria{}, func(i, _ uint64, _ []byte) { aplicadas <- i }, ConfigPadrao())
	n.Iniciar()
	defer n.Parar()
	<-aplicadas // no-op do líder
	if _, _, ok := n.Propor([]byte("x")); !ok {
		t.Fatal("nó único não virou líder")
	}
	if i := <-aplicadas; i != 2 {
		t.Fatalf("aplicou índice %d", i)
	}
}
