package main

import (
	"bufio"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	arquivoCA        = "ca.crt"
	arquivoChaveCA   = "ca.key"
	arquivoRevogados = "revogados.txt"
	validadeCA       = 10 * 365 * 24 * time.Hour
	validadeNo       = 365 * 24 * time.Hour
)

// A identidade vai num endereço dentro do certificado: kvraft://no/3, kvraft://admin ou kvraft://cliente.
func identidadeNo(id int) *url.URL {
	return &url.URL{Scheme: "kvraft", Host: "no", Path: "/" + strconv.Itoa(id)}
}

func identidade(c *x509.Certificate) (papel string, id int) {
	for _, u := range c.URIs {
		if u.Scheme != "kvraft" {
			continue
		}
		if u.Host != "no" {
			return u.Host, 0
		}
		if n, err := strconv.Atoi(strings.TrimPrefix(u.Path, "/")); err == nil && n > 0 {
			return "no", n
		}
	}
	return "", 0
}

func gravarPEM(caminho, tipo string, der []byte, modo os.FileMode) error {
	f, err := os.OpenFile(caminho, os.O_CREATE|os.O_EXCL|os.O_WRONLY, modo)
	if err != nil {
		return err
	}
	return errors.Join(pem.Encode(f, &pem.Block{Type: tipo, Bytes: der}), f.Close())
}

func gravarPar(pasta, nome string, cert []byte, chave *ecdsa.PrivateKey) error {
	k, err := x509.MarshalPKCS8PrivateKey(chave)
	if err != nil {
		return err
	}
	if err := gravarPEM(filepath.Join(pasta, nome+".key"), "PRIVATE KEY", k, 0o600); err != nil {
		return err
	}
	return gravarPEM(filepath.Join(pasta, nome+".crt"), "CERTIFICATE", cert, 0o644)
}

func molde(nome string, validade time.Duration) (*x509.Certificate, error) {
	serie, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 127))
	if err != nil {
		return nil, err
	}
	agora := time.Now()
	return &x509.Certificate{SerialNumber: serie, Subject: pkix.Name{CommonName: nome}, NotBefore: agora.Add(-5 * time.Minute), NotAfter: agora.Add(validade)}, nil
}

func abrirOuCriarCA(pasta string) (*x509.Certificate, *ecdsa.PrivateKey, error) {
	par, err := tls.LoadX509KeyPair(filepath.Join(pasta, arquivoCA), filepath.Join(pasta, arquivoChaveCA))
	if err == nil {
		chave, ok := par.PrivateKey.(*ecdsa.PrivateKey)
		if !ok {
			return nil, nil, errors.New("a chave da autoridade não é ECDSA")
		}
		c, err := x509.ParseCertificate(par.Certificate[0])
		return c, chave, err
	}
	if !errors.Is(err, os.ErrNotExist) {
		return nil, nil, err
	}
	chave, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	m, err := molde("Autoridade do cluster KV Raft", validadeCA)
	if err != nil {
		return nil, nil, err
	}
	m.IsCA, m.BasicConstraintsValid, m.MaxPathLenZero = true, true, true
	m.KeyUsage = x509.KeyUsageCertSign
	der, err := x509.CreateCertificate(rand.Reader, m, m, &chave.PublicKey, chave)
	if err != nil {
		return nil, nil, err
	}
	if err := gravarPar(pasta, "ca", der, chave); err != nil {
		return nil, nil, err
	}
	c, err := x509.ParseCertificate(der)
	return c, chave, err
}

func emitir(pasta, nome string, quem *url.URL, enderecos []string) error {
	ca, chaveCA, err := abrirOuCriarCA(pasta)
	if err != nil {
		return err
	}
	chave, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return err
	}
	m, err := molde(nome, validadeNo)
	if err != nil {
		return err
	}
	m.KeyUsage, m.ExtKeyUsage = x509.KeyUsageDigitalSignature, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	m.URIs = []*url.URL{quem}
	if len(enderecos) > 0 {
		m.ExtKeyUsage = append(m.ExtKeyUsage, x509.ExtKeyUsageServerAuth)
	}
	for _, e := range enderecos {
		if ip := net.ParseIP(e); ip != nil {
			m.IPAddresses = append(m.IPAddresses, ip)
		} else {
			m.DNSNames = append(m.DNSNames, e)
		}
	}
	der, err := x509.CreateCertificate(rand.Reader, m, ca, &chave.PublicKey, chaveCA)
	if err != nil {
		return err
	}
	return gravarPar(pasta, nome, der, chave)
}

func lerCertificado(caminho string) (*x509.Certificate, error) {
	b, err := os.ReadFile(caminho)
	if err != nil {
		return nil, err
	}
	p, _ := pem.Decode(b)
	if p == nil {
		return nil, fmt.Errorf("%s não é um certificado", caminho)
	}
	return x509.ParseCertificate(p.Bytes)
}

func revogar(pasta, nome string) error {
	c, err := lerCertificado(filepath.Join(pasta, nome+".crt"))
	if err != nil {
		return err
	}
	f, err := os.OpenFile(filepath.Join(pasta, arquivoRevogados), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(f, "%x %s\n", c.SerialNumber, nome)
	return errors.Join(err, f.Close())
}

func comandoCerts(args []string, saida io.Writer) error {
	f := flag.NewFlagSet("certs", flag.ContinueOnError)
	pasta := f.String("pasta", "certs", "pasta dos certificados; quem tem o ca.key daqui cria nós novos, então guarde bem")
	nos := f.String("nos", "", "nós que ganham certificado, separados por vírgula: 1,2,3")
	enderecos := f.String("enderecos", "localhost,127.0.0.1", "nomes e IPs em que os nós atendem")
	admin := f.Bool("admin", false, "cria o certificado de quem pode mudar os membros")
	cliente := f.String("cliente", "", "cria um certificado de cliente com este nome")
	fora := f.String("revogar", "", "certificado que deixa de valer, pelo nome do arquivo: no3")
	if err := f.Parse(args); err != nil {
		return err
	}
	if err := os.MkdirAll(*pasta, 0o700); err != nil {
		return err
	}
	if *fora != "" {
		if err := revogar(*pasta, *fora); err != nil {
			return err
		}
		fmt.Fprintf(saida, "%s revogado; copie %s para todos os nós\n", *fora, filepath.Join(*pasta, arquivoRevogados))
		return nil
	}
	var ends []string
	for _, e := range strings.Split(*enderecos, ",") {
		if e = strings.TrimSpace(e); e != "" {
			ends = append(ends, e)
		}
	}
	criar := func(nome string, quem *url.URL, ends []string) error {
		if err := emitir(*pasta, nome, quem, ends); err != nil {
			return err
		}
		fmt.Fprintf(saida, "criei %s.crt e %s.key\n", filepath.Join(*pasta, nome), nome)
		return nil
	}
	for _, t := range strings.Split(*nos, ",") {
		if t = strings.TrimSpace(t); t == "" {
			continue
		}
		id, err := strconv.Atoi(t)
		if err != nil || id < 1 {
			return fmt.Errorf("nó inválido: %q", t)
		}
		if err := criar(fmt.Sprintf("no%d", id), identidadeNo(id), ends); err != nil {
			return err
		}
	}
	if *admin {
		if err := criar("admin", &url.URL{Scheme: "kvraft", Host: "admin"}, nil); err != nil {
			return err
		}
	}
	if *cliente != "" {
		if *cliente != filepath.Base(*cliente) || strings.HasPrefix(*cliente, ".") {
			return fmt.Errorf("nome de cliente inválido: %q", *cliente)
		}
		return criar("cliente-"+*cliente, &url.URL{Scheme: "kvraft", Host: "cliente"}, nil)
	}
	return nil
}

type seguranca struct {
	pasta  string
	par    tls.Certificate
	raizes *x509.CertPool

	mu        sync.Mutex
	lidoEm    time.Time
	revogados map[string]bool
}

func abrirSeguranca(pasta string, id int) (*seguranca, error) {
	nome := filepath.Join(pasta, fmt.Sprintf("no%d", id))
	par, err := tls.LoadX509KeyPair(nome+".crt", nome+".key")
	if err != nil {
		return nil, err
	}
	folha, err := x509.ParseCertificate(par.Certificate[0])
	if err != nil {
		return nil, err
	}
	if papel, n := identidade(folha); papel != "no" || n != id {
		return nil, fmt.Errorf("%s.crt não é do nó %d", nome, id)
	}
	b, err := os.ReadFile(filepath.Join(pasta, arquivoCA))
	if err != nil {
		return nil, err
	}
	s := &seguranca{pasta: pasta, par: par, raizes: x509.NewCertPool()}
	if !s.raizes.AppendCertsFromPEM(b) {
		return nil, errors.New(arquivoCA + " não é um certificado")
	}
	return s, s.conferirRevogacao(folha)
}

// conferirRevogacao relê a lista quando o arquivo muda, para uma revogação valer sem reiniciar o nó.
func (s *seguranca) conferirRevogacao(c *x509.Certificate) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	caminho := filepath.Join(s.pasta, arquivoRevogados)
	info, err := os.Stat(caminho)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err == nil && !info.ModTime().Equal(s.lidoEm) {
		f, err := os.Open(caminho)
		if err != nil {
			return err
		}
		defer f.Close()
		lista := map[string]bool{}
		linhas := bufio.NewScanner(f)
		for linhas.Scan() {
			if serie, _, _ := strings.Cut(strings.TrimSpace(linhas.Text()), " "); serie != "" {
				lista[strings.ToLower(serie)] = true
			}
		}
		if err := linhas.Err(); err != nil {
			return err
		}
		s.revogados, s.lidoEm = lista, info.ModTime()
	}
	if s.revogados[fmt.Sprintf("%x", c.SerialNumber)] {
		return errors.New("certificado revogado")
	}
	return nil
}

func (s *seguranca) servidor() *tls.Config {
	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{s.par},
		ClientCAs:    s.raizes,
		ClientAuth:   tls.VerifyClientCertIfGiven,
		VerifyConnection: func(c tls.ConnectionState) error {
			if len(c.PeerCertificates) == 0 {
				return nil
			}
			return s.conferirRevogacao(c.PeerCertificates[0])
		},
	}
}

// cliente fala só com o nó esperado: um certificado válido de outro nó, ou de um cliente, é recusado.
func (s *seguranca) cliente(id int) *http.Client {
	return &http.Client{Transport: &http.Transport{
		MaxIdleConnsPerHost: 8, IdleConnTimeout: 90 * time.Second, TLSHandshakeTimeout: 2 * time.Second,
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{s.par}, RootCAs: s.raizes,
			VerifyConnection: func(c tls.ConnectionState) error {
				if papel, n := identidade(c.PeerCertificates[0]); papel != "no" || n != id {
					return fmt.Errorf("esperava o nó %d e quem respondeu foi outro", id)
				}
				return s.conferirRevogacao(c.PeerCertificates[0])
			},
		},
	}}
}

// quem devolve a identidade provada nesta conexão. A revogação é conferida de novo, porque a conexão pode estar aberta há horas.
func (s *seguranca) quem(r *http.Request) (papel string, id int) {
	if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || s.conferirRevogacao(r.TLS.PeerCertificates[0]) != nil {
		return "", 0
	}
	return identidade(r.TLS.PeerCertificates[0])
}
