package raft

import (
	"testing"
	"time"
)

type semRede struct{}

func (semRede) PedirVoto(int, PedidoVoto) (RespostaVoto, error) {
	return RespostaVoto{}, ErrMudanca("")
}
func (semRede) Anexar(int, PedidoAnexar) (RespostaAnexar, error) {
	return RespostaAnexar{}, ErrMudanca("")
}
func (semRede) InstalarFoto(int, PedidoFoto) (RespostaFoto, error) {
	return RespostaFoto{}, ErrMudanca("")
}

func TestEnderecosSobrevivemAFotografiaEAoReinicio(t *testing.T) {
	cfg := ConfigPadrao()
	cfg.Enderecos = map[int]string{1: "http://um"}
	a := &ArmazemMemoria{}
	n, err := Novo(1, nil, semRede{}, a, func(uint64, uint64, []byte) {}, cfg)
	if err != nil {
		t.Fatal(err)
	}
	n.Iniciar()
	defer n.Parar()
	esperar := func(ok func(Situacao) bool) Situacao {
		t.Helper()
		for fim := time.Now().Add(3 * time.Second); time.Now().Before(fim); time.Sleep(5 * time.Millisecond) {
			if s := n.Situacao(); ok(s) {
				return s
			}
		}
		t.Fatal("tempo esgotado")
		return Situacao{}
	}
	esperar(func(s Situacao) bool { return s.Papel == Lider.String() && s.Aplicado > 0 })
	if _, err := n.AdicionarMembro(2, "http://dois"); err != nil {
		t.Fatal(err)
	}

	foto := PedidoFoto{Termo: 99, Lider: 2, IndiceFoto: 50, TermoFoto: 98, Membros: []int{1, 2}, Enderecos: map[int]string{1: "http://um", 2: "http://dois"}}
	novo, _ := Novo(3, nil, semRede{}, &ArmazemMemoria{}, func(uint64, uint64, []byte) {}, Config{Entrar: true, Enderecos: map[int]string{3: "http://tres"}})
	novo.TratarInstalarFoto(foto)
	if e := novo.Endereco(2); e != "http://dois" {
		t.Errorf("depois da fotografia: %q", e)
	}

	de, _ := Novo(1, nil, semRede{}, a, func(uint64, uint64, []byte) {}, ConfigPadrao())
	if e := de.Endereco(2); e != "http://dois" {
		t.Errorf("depois de reiniciar: %q", e)
	}
	if len(de.Situacao().Membros) != 2 {
		t.Errorf("membros: %v", de.Situacao().Membros)
	}
}
