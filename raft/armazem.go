package raft

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sync"
)

type EstadoDuravel struct {
	Termo   uint64 `json:"termo"`
	VotouEm int    `json:"votouEm"`
	Base    uint64 `json:"base,omitempty"`
	Foto    []byte `json:"foto,omitempty"`
	Membros []int  `json:"membros,omitempty"`

	Enderecos map[int]string `json:"enderecos,omitempty"`
}

type Armazem interface {
	Salvar(EstadoDuravel, []Entrada) error
	Carregar() (EstadoDuravel, []Entrada, error)
}

type ArmazemMemoria struct {
	mu  sync.Mutex
	ed  EstadoDuravel
	log []Entrada
	ok  bool
}

func (a *ArmazemMemoria) Salvar(ed EstadoDuravel, log []Entrada) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.ed, a.log, a.ok = ed, append([]Entrada(nil), log...), true
	return nil
}

func (a *ArmazemMemoria) Carregar() (EstadoDuravel, []Entrada, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if !a.ok {
		return EstadoDuravel{VotouEm: -1}, nil, nil
	}
	return a.ed, append([]Entrada(nil), a.log...), nil
}

type ArmazemArquivo struct {
	Caminho string
	mu      sync.Mutex
}

type arquivoRaft struct {
	Estado EstadoDuravel `json:"estado"`
	Log    []Entrada     `json:"log"`
}

func (a *ArmazemArquivo) Salvar(ed EstadoDuravel, log []Entrada) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := os.MkdirAll(filepath.Dir(a.Caminho), 0o755); err != nil {
		return err
	}
	tmp := a.Caminho + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	if err := json.NewEncoder(f).Encode(arquivoRaft{ed, log}); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, a.Caminho); err != nil {
		return err
	}

	if d, err := os.Open(filepath.Dir(a.Caminho)); err == nil {
		d.Sync()
		d.Close()
	}
	return nil
}

func (a *ArmazemArquivo) Carregar() (EstadoDuravel, []Entrada, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	b, err := os.ReadFile(a.Caminho)
	if errors.Is(err, os.ErrNotExist) {
		return EstadoDuravel{VotouEm: -1}, nil, nil
	}
	if err != nil {
		return EstadoDuravel{}, nil, err
	}
	var d arquivoRaft
	if err := json.Unmarshal(b, &d); err != nil {
		return EstadoDuravel{}, nil, err
	}
	return d.Estado, d.Log, nil
}
