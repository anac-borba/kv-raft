// O espelho acompanha as mudanças de um ou mais clusters e grava cada uma num arquivo, uma por linha.
// Uma linha com op "retrato" avisa que o que veio antes daquele grupo deixou de valer.
package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/anac-borba/kv-raft/kv"
)

type linha struct {
	ExtraidoEm string `json:"_extraido_em"`
	Grupo      string `json:"grupo"`
	kv.Mudanca
}

func (l linha) MarshalJSON() ([]byte, error) {
	b, err := json.Marshal(l.Mudanca)
	if err != nil {
		return nil, err
	}
	cabeca, err := json.Marshal(map[string]string{"_extraido_em": l.ExtraidoEm, "grupo": l.Grupo})
	return append(append(cabeca[:len(cabeca)-1], ','), b[1:]...), err
}

type espelho struct {
	nome  string
	urls  []string
	pasta string
	http  *http.Client
	desde uint64
}

func (e *espelho) marca() string { return filepath.Join(e.pasta, e.nome+".marca") }

// gravar escreve as linhas e só depois avança a marca. Se cair no meio, as mesmas mudanças voltam, e quem lê tira as repetidas pelo índice.
func (e *espelho) gravar(ms []kv.Mudanca, ate uint64) error {
	f, err := os.OpenFile(filepath.Join(e.pasta, e.nome+".jsonl"), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	enc, agora := json.NewEncoder(f), time.Now().UTC().Format(time.RFC3339Nano)
	for _, m := range ms {
		if err := enc.Encode(linha{agora, e.nome, m}); err != nil {
			return err
		}
	}
	if err := f.Sync(); err != nil {
		return err
	}
	tmp := e.marca() + ".tmp"
	if err := os.WriteFile(tmp, []byte(strconv.FormatUint(ate, 10)), 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, e.marca()); err != nil {
		return err
	}
	e.desde = ate
	return nil
}

func (e *espelho) pedir(rota string, v any) (int, error) {
	ultimo := errors.New("nenhum nó respondeu")
	for _, u := range e.urls {
		r, err := e.http.Get(u + rota)
		if err != nil {
			ultimo = err
			continue
		}
		b, err := io.ReadAll(r.Body)
		r.Body.Close()
		if err != nil {
			ultimo = err
			continue
		}
		if r.StatusCode != http.StatusOK {
			return r.StatusCode, fmt.Errorf("%d: %s", r.StatusCode, strings.TrimSpace(string(b)))
		}
		return r.StatusCode, json.Unmarshal(b, v)
	}
	return 0, ultimo
}

func (e *espelho) passo(esperar int) error {
	var ms []kv.Mudanca
	codigo, err := e.pedir(fmt.Sprintf("/mudancas?desde=%d&esperar=%d", e.desde, esperar), &ms)
	if codigo == http.StatusGone {
		var r kv.Retrato
		if _, err := e.pedir("/retrato", &r); err != nil {
			return err
		}
		log.Printf("%s: atrasado, recomeçando de um retrato com %d chaves", e.nome, len(r.Dados))
		inicio := kv.Mudanca{Indice: r.Indice, Op: "retrato"}
		return e.gravar(append([]kv.Mudanca{inicio}, r.Dados...), max(r.Indice, e.desde))
	}
	if err != nil || len(ms) == 0 {
		return err
	}
	return e.gravar(ms, ms[len(ms)-1].Indice)
}

func abrir(nome string, urls []string, pasta string) (*espelho, error) {
	e := &espelho{nome: nome, urls: urls, pasta: pasta, http: &http.Client{Timeout: 45 * time.Second}}
	b, err := os.ReadFile(e.marca())
	if errors.Is(err, os.ErrNotExist) {
		return e, nil
	}
	if err == nil {
		e.desde, err = strconv.ParseUint(strings.TrimSpace(string(b)), 10, 64)
	}
	return e, err
}

func main() {
	gruposTxt := flag.String("grupos", "1=http://localhost:8001", "clusters para acompanhar: 1=url,url;2=url,url")
	pasta := flag.String("pasta", "mudancas", "onde gravar os arquivos")
	flag.Parse()
	if err := os.MkdirAll(*pasta, 0o700); err != nil {
		log.Fatal(err)
	}
	var wg sync.WaitGroup
	for _, g := range strings.Split(*gruposTxt, ";") {
		nome, urls, ok := strings.Cut(strings.TrimSpace(g), "=")
		if _, err := strconv.Atoi(nome); !ok || err != nil {
			log.Fatalf("grupo inválido: %q", g)
		}
		e, err := abrir(nome, strings.Split(urls, ","), *pasta)
		if err != nil {
			log.Fatal(err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if err := e.passo(25); err != nil {
					log.Printf("%s: %v", e.nome, err)
					time.Sleep(time.Second)
				}
			}
		}()
	}
	wg.Wait()
}
