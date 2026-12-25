package raft

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

var ErrCorrompido = errors.New("arquivo do log corrompido")

const (
	cabecalhoRegistro = 8
	maxRegistro       = 1 << 30
)

var tabelaCRC = crc32.MakeTable(crc32.Castagnoli)

type registro struct {
	Estado   *EstadoDuravel `json:"estado,omitempty"`
	Termo    uint64         `json:"termo"`
	VotouEm  int            `json:"votouEm"`
	De       int            `json:"de"`
	Entradas []Entrada      `json:"entradas,omitempty"`
}

type ArmazemWAL struct {
	Caminho string

	mu     sync.Mutex
	arq    *os.File
	ant    EstadoDuravel
	termos []uint64
	erro   error
}

func (a *ArmazemWAL) Salvar(ed EstadoDuravel, log []Entrada) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.erro != nil {
		return a.erro
	}
	if a.arq == nil || ed.Base != a.ant.Base || len(ed.Foto) != len(a.ant.Foto) || len(ed.Membros) != len(a.ant.Membros) || len(ed.Enderecos) != len(a.ant.Enderecos) {
		a.erro = a.reescrever(ed, log)
	} else {
		a.erro = a.anexar(ed, log)
	}
	return a.erro
}

func (a *ArmazemWAL) anexar(ed EstadoDuravel, log []Entrada) error {
	de := 0
	for de < len(log) && de < len(a.termos) && log[de].Termo == a.termos[de] {
		de++
	}
	if de == len(log) && de == len(a.termos) && ed.Termo == a.ant.Termo && ed.VotouEm == a.ant.VotouEm {
		return nil
	}
	if err := escreverRegistro(a.arq, registro{Termo: ed.Termo, VotouEm: ed.VotouEm, De: de, Entradas: log[de:]}); err != nil {
		return err
	}
	if err := a.arq.Sync(); err != nil {
		return err
	}
	a.lembrar(ed, a.termos[:de], log[de:])
	return nil
}

func (a *ArmazemWAL) lembrar(ed EstadoDuravel, termos []uint64, novas []Entrada) {
	a.ant, a.termos = ed, termos
	for _, e := range novas {
		a.termos = append(a.termos, e.Termo)
	}
}

func (a *ArmazemWAL) reescrever(ed EstadoDuravel, log []Entrada) error {
	pasta := filepath.Dir(a.Caminho)
	if err := os.MkdirAll(pasta, 0o755); err != nil {
		return err
	}
	tmp, err := os.Create(a.Caminho + ".tmp")
	if err != nil {
		return err
	}
	if err = escreverRegistro(tmp, registro{Estado: &ed, Termo: ed.Termo, VotouEm: ed.VotouEm, Entradas: log}); err == nil {
		err = tmp.Sync()
	}
	if fechar := tmp.Close(); err == nil {
		err = fechar
	}
	if err != nil {
		return err
	}
	if a.arq != nil {
		a.arq.Close()
		a.arq = nil
	}
	if err := os.Rename(tmp.Name(), a.Caminho); err != nil {
		return err
	}
	if d, err := os.Open(pasta); err == nil {
		d.Sync()
		d.Close()
	}
	if a.arq, err = os.OpenFile(a.Caminho, os.O_WRONLY|os.O_APPEND, 0o644); err != nil {
		return err
	}
	a.lembrar(ed, nil, log)
	return nil
}

func escreverRegistro(w io.Writer, r registro) error {
	corpo, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if len(corpo) > maxRegistro {
		return fmt.Errorf("registro de %d bytes passa do limite", len(corpo))
	}
	b := make([]byte, cabecalhoRegistro, cabecalhoRegistro+len(corpo))
	binary.LittleEndian.PutUint32(b, uint32(len(corpo)))
	binary.LittleEndian.PutUint32(b[4:], crc32.Checksum(corpo, tabelaCRC))
	_, err = w.Write(append(b, corpo...))
	return err
}

func (a *ArmazemWAL) Carregar() (EstadoDuravel, []Entrada, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	arq, err := os.OpenFile(a.Caminho, os.O_RDWR|os.O_APPEND, 0o644)
	if errors.Is(err, os.ErrNotExist) {
		return EstadoDuravel{VotouEm: -1}, nil, nil
	}
	if err != nil {
		return EstadoDuravel{}, nil, err
	}
	info, err := arq.Stat()
	if err != nil {
		arq.Close()
		return EstadoDuravel{}, nil, err
	}
	ed, log, valido, err := lerRegistros(bufio.NewReader(arq), info.Size())
	if err == nil && valido < info.Size() {
		if err = arq.Truncate(valido); err == nil {
			err = arq.Sync()
		}
	}
	if err != nil {
		arq.Close()
		return EstadoDuravel{}, nil, err
	}
	a.arq = arq
	a.lembrar(ed, nil, log)
	return ed, log, nil
}

func lerRegistros(r io.Reader, tamanho int64) (ed EstadoDuravel, log []Entrada, pos int64, err error) {
	cab := make([]byte, cabecalhoRegistro)
	for pos < tamanho {
		resto := tamanho - pos - cabecalhoRegistro
		if resto < 0 {
			break
		}
		if _, err = io.ReadFull(r, cab); err != nil {
			return
		}
		n := int64(binary.LittleEndian.Uint32(cab))
		if n > resto {
			break
		}
		corpo := make([]byte, n)
		if _, err = io.ReadFull(r, corpo); err != nil {
			return
		}
		if crc32.Checksum(corpo, tabelaCRC) != binary.LittleEndian.Uint32(cab[4:]) {
			if n == resto {
				break
			}
			return ed, log, pos, fmt.Errorf("%w: soma de verificação errada na posição %d", ErrCorrompido, pos)
		}
		var reg registro
		if json.Unmarshal(corpo, &reg) != nil || (reg.Estado == nil && pos == 0) || reg.De < 0 || (reg.Estado == nil && reg.De > len(log)) {
			return ed, log, pos, fmt.Errorf("%w: registro sem sentido na posição %d", ErrCorrompido, pos)
		}
		if reg.Estado != nil {
			ed, log = *reg.Estado, nil
		} else {
			ed.Termo, ed.VotouEm = reg.Termo, reg.VotouEm
		}
		log = append(log[:reg.De:reg.De], reg.Entradas...)
		pos += cabecalhoRegistro + n
	}
	if pos == 0 && tamanho > 0 {
		return ed, log, 0, fmt.Errorf("%w: nem o primeiro registro está inteiro", ErrCorrompido)
	}
	return ed, log, pos, nil
}

func (a *ArmazemWAL) Fechar() error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.arq == nil {
		return nil
	}
	err := a.arq.Close()
	a.arq, a.erro = nil, os.ErrClosed
	return err
}

func (a *ArmazemWAL) MigrarDe(antigo Armazem) error {
	if _, err := os.Stat(a.Caminho); err == nil || !errors.Is(err, os.ErrNotExist) {
		return err
	}
	ed, log, err := antigo.Carregar()
	if err != nil || len(log) == 0 {
		return err
	}
	return a.Salvar(ed, log)
}
