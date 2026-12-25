package raft

import (
	"errors"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func walNovo(t testing.TB) *ArmazemWAL {
	return &ArmazemWAL{Caminho: filepath.Join(t.TempDir(), "no", "no1.wal")}
}

func entradas(termos ...uint64) []Entrada {
	l := []Entrada{{}}
	for i, tm := range termos {
		l = append(l, Entrada{Termo: tm, Comando: []byte(fmt.Sprintf("c%d-%d", i+1, tm))})
	}
	return l
}

func mustSalvar(t testing.TB, a Armazem, ed EstadoDuravel, log []Entrada) {
	t.Helper()
	if err := a.Salvar(ed, log); err != nil {
		t.Fatal(err)
	}
}

func conferir(t *testing.T, caminho string, ed EstadoDuravel, log []Entrada) {
	t.Helper()
	a := &ArmazemWAL{Caminho: caminho}
	defer a.Fechar()
	e, l, err := a.Carregar()
	if err != nil {
		t.Fatal(err)
	}
	if e.Termo != ed.Termo || e.VotouEm != ed.VotouEm || e.Base != ed.Base || string(e.Foto) != string(ed.Foto) || !reflect.DeepEqual(l, log) {
		t.Fatalf("lido %+v %v, esperava %+v %v", e, l, ed, log)
	}
}

func TestWALSobreviveReinicioETruncamento(t *testing.T) {
	a := walNovo(t)
	if ed, log, err := a.Carregar(); err != nil || ed.VotouEm != -1 || log != nil {
		t.Fatalf("arquivo novo: %+v %v %v", ed, log, err)
	}
	mustSalvar(t, a, EstadoDuravel{Termo: 1, VotouEm: 1}, entradas(1, 1, 1))
	mustSalvar(t, a, EstadoDuravel{Termo: 2, VotouEm: -1}, entradas(1, 1, 1))
	mustSalvar(t, a, EstadoDuravel{Termo: 2, VotouEm: -1}, entradas(1, 2))
	conferir(t, a.Caminho, EstadoDuravel{Termo: 2, VotouEm: -1}, entradas(1, 2))
}

func TestWALQuedaEmQualquerByteVoltaAoUltimoEstadoInteiro(t *testing.T) {
	a := walNovo(t)
	type ponto struct {
		tam int64
		ed  EstadoDuravel
		log []Entrada
	}
	var pontos []ponto
	log := entradas(1)
	for i := uint64(1); i <= 5; i++ {
		log = append(log, Entrada{Termo: i, Comando: []byte("valor")})
		ed := EstadoDuravel{Termo: i, VotouEm: int(i)}
		mustSalvar(t, a, ed, log)
		info, _ := os.Stat(a.Caminho)
		pontos = append(pontos, ponto{info.Size(), ed, append([]Entrada(nil), log...)})
	}
	inteiro, _ := os.ReadFile(a.Caminho)
	for corte := pontos[0].tam; corte <= int64(len(inteiro)); corte++ {
		caminho := filepath.Join(t.TempDir(), "c.wal")
		if err := os.WriteFile(caminho, inteiro[:corte], 0o644); err != nil {
			t.Fatal(err)
		}
		esperado := pontos[0]
		for _, p := range pontos {
			if p.tam <= corte {
				esperado = p
			}
		}
		conferir(t, caminho, esperado.ed, esperado.log)
		b := &ArmazemWAL{Caminho: caminho}
		b.Carregar()
		novo := append(append([]Entrada(nil), esperado.log...), Entrada{Termo: 9})
		mustSalvar(t, b, EstadoDuravel{Termo: 9, VotouEm: 2}, novo)
		conferir(t, caminho, EstadoDuravel{Termo: 9, VotouEm: 2}, novo)
	}
}

func TestWALCorrompidoNoMeioParaEmVezDePerderDados(t *testing.T) {
	a := walNovo(t)
	mustSalvar(t, a, EstadoDuravel{Termo: 1}, entradas(1))
	primeiro, _ := os.Stat(a.Caminho)
	mustSalvar(t, a, EstadoDuravel{Termo: 1}, entradas(1, 1))
	mustSalvar(t, a, EstadoDuravel{Termo: 1}, entradas(1, 1, 1))
	bom, _ := os.ReadFile(a.Caminho)
	for _, pos := range []int64{cabecalhoRegistro + 3, 5, primeiro.Size() + cabecalhoRegistro + 2} {
		ruim := append([]byte(nil), bom...)
		ruim[pos] ^= 0xff
		os.WriteFile(a.Caminho, ruim, 0o644)
		if _, _, err := (&ArmazemWAL{Caminho: a.Caminho}).Carregar(); !errors.Is(err, ErrCorrompido) {
			t.Fatalf("byte %d trocado: erro %v", pos, err)
		}
	}
}

func TestWALIgualAoModeloEmSequenciasAleatorias(t *testing.T) {
	for semente := int64(0); semente < 60; semente++ {
		al := rand.New(rand.NewSource(semente))
		a := walNovo(t)
		ed, log, termo := EstadoDuravel{VotouEm: -1}, []Entrada{{}}, uint64(1)
		for passo := 0; passo < 60; passo++ {
			switch al.Intn(6) {
			case 0:
				termo++
				ed.Termo, ed.VotouEm = termo, al.Intn(5)-1
			case 1:
				if len(log) > 1 {
					log = append([]Entrada(nil), log[:1+al.Intn(len(log)-1)]...)
				}
				termo++
				ed.Termo = termo
			case 2:
				if len(log) > 3 {
					k := 1 + al.Intn(len(log)-2)
					ed.Base += uint64(k)
					ed.Foto = []byte(fmt.Sprint("foto", ed.Base))
					log = append([]Entrada{{Termo: log[k].Termo}}, log[k+1:]...)
				}
			default:
				for i := al.Intn(4); i >= 0; i-- {
					log = append(log, Entrada{Termo: termo, Comando: []byte(fmt.Sprint(semente, passo, i))})
				}
			}
			mustSalvar(t, a, ed, log)
			if al.Intn(8) == 0 {
				a.Fechar()
				a = &ArmazemWAL{Caminho: a.Caminho}
				if _, _, err := a.Carregar(); err != nil {
					t.Fatal(err)
				}
			}
		}
		conferir(t, a.Caminho, ed, log)
		a.Fechar()
	}
}

func TestWALAssumeOArquivoDaVersaoAntiga(t *testing.T) {
	antigo := &ArmazemArquivo{Caminho: filepath.Join(t.TempDir(), "no1.json")}
	mustSalvar(t, antigo, EstadoDuravel{Termo: 3, VotouEm: 2}, entradas(1, 3))
	a := walNovo(t)
	if err := a.MigrarDe(antigo); err != nil {
		t.Fatal(err)
	}
	mustSalvar(t, a, EstadoDuravel{Termo: 4, VotouEm: 1}, entradas(1, 3, 4))
	if err := a.MigrarDe(antigo); err != nil {
		t.Fatal(err)
	}
	conferir(t, a.Caminho, EstadoDuravel{Termo: 4, VotouEm: 1}, entradas(1, 3, 4))
}

func FuzzWAL(f *testing.F) {
	a := walNovo(f)
	mustSalvar(f, a, EstadoDuravel{Termo: 1}, entradas(1))
	mustSalvar(f, a, EstadoDuravel{Termo: 2}, entradas(1, 2))
	b, _ := os.ReadFile(a.Caminho)
	f.Add(b)
	f.Add([]byte{0, 0, 0, 0})
	f.Fuzz(func(t *testing.T, b []byte) {
		c := filepath.Join(t.TempDir(), "x.wal")
		os.WriteFile(c, b, 0o644)
		w := &ArmazemWAL{Caminho: c}
		if _, _, err := w.Carregar(); err == nil {
			w.Fechar()
		}
	})
}

func BenchmarkGravar(b *testing.B) {
	for _, n := range []int{100, 1000} {
		for nome, novo := range map[string]func() Armazem{
			"arquivo inteiro": func() Armazem { return &ArmazemArquivo{Caminho: filepath.Join(b.TempDir(), "a.json")} },
			"log anexado":     func() Armazem { return &ArmazemWAL{Caminho: filepath.Join(b.TempDir(), "a.wal")} },
		} {
			b.Run(fmt.Sprintf("%s/%d entradas", nome, n), func(b *testing.B) {
				a := novo()
				log := []Entrada{{}}
				for i := 0; i < n; i++ {
					log = append(log, Entrada{Termo: 1, Comando: make([]byte, 100)})
				}
				mustSalvar(b, a, EstadoDuravel{Termo: 1}, log)
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					log = append(log[:n:n], Entrada{Termo: uint64(i + 2), Comando: make([]byte, 100)})
					mustSalvar(b, a, EstadoDuravel{Termo: uint64(i + 2)}, log)
				}
			})
		}
	}
}
