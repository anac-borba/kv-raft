// Package raft implementa o algoritmo de consenso Raft (Ongaro e Ousterhout, 2014):
// eleição de líder, replicação de log e persistência do estado durável.
package raft

import (
	"math"
	"math/rand"
	"sort"
	"sync"
	"time"
)

type Papel int

const (
	Seguidor Papel = iota
	Candidato
	Lider
)

func (p Papel) String() string {
	return [...]string{"seguidor", "candidato", "líder"}[p]
}

// Entrada do log. Comando vazio é a entrada "no-op" que todo líder grava ao assumir.
type Entrada struct {
	Termo   uint64 `json:"termo"`
	Comando []byte `json:"comando,omitempty"`
	// Membros, quando presente, faz da entrada uma mudança de configuração: a lista
	// completa de nós do cluster a partir dela (seção 4.1 da tese do Raft).
	Membros []int `json:"membros,omitempty"`
}

type PedidoVoto struct {
	Termo, UltimoIndice, UltimoTermo uint64
	Candidato                        int
}

type RespostaVoto struct {
	Termo uint64
	Votou bool
}

type PedidoAnexar struct {
	Termo, IndiceAnterior, TermoAnterior, CommitLider uint64
	Lider                                             int
	Entradas                                          []Entrada
}

// PedidoFoto leva uma fotografia (snapshot) do estado a um seguidor que ficou para trás
// de onde o log do líder já foi compactado (seção 7 do artigo).
type PedidoFoto struct {
	Termo, IndiceFoto, TermoFoto uint64
	Lider                        int
	Dados                        []byte
	Membros                      []int `json:"membros,omitempty"` // configuração em vigor na fotografia
}

type RespostaFoto struct {
	Termo uint64
}

type RespostaAnexar struct {
	Termo   uint64
	Sucesso bool
	// Quando falha, o seguidor indica de onde o líder deve recomeçar (otimização da seção 5.3).
	IndiceConflito uint64
}

// Transporte entrega as chamadas a outros nós. Erro = nó inacessível.
type Transporte interface {
	PedirVoto(para int, p PedidoVoto) (RespostaVoto, error)
	Anexar(para int, p PedidoAnexar) (RespostaAnexar, error)
	InstalarFoto(para int, p PedidoFoto) (RespostaFoto, error)
}

type Config struct {
	EleicaoMin, EleicaoMax time.Duration // intervalo do tempo de eleição aleatório
	Batimento              time.Duration // intervalo entre batimentos do líder
	MaxEntradasPorEnvio    int
	// Entrar indica um nó novo que vai entrar num cluster que já existe: ele começa sem
	// configuração e não pede votos até o líder mandar uma configuração que o inclua.
	Entrar bool
}

func ConfigPadrao() Config {
	return Config{EleicaoMin: 150 * time.Millisecond, EleicaoMax: 300 * time.Millisecond, Batimento: 50 * time.Millisecond, MaxEntradasPorEnvio: 64}
}

// Aplicar é chamado, em ordem, para cada entrada confirmada.
type Aplicar func(indice uint64, termo uint64, comando []byte)

type No struct {
	mu          sync.Mutex
	id          int
	pares       []int // os outros membros da configuração atual
	membros     []int // configuração atual: a última entrada de configuração do log, confirmada ou não
	membrosFoto []int // configuração em vigor na fotografia (índice base)
	transporte  Transporte
	armazem     Armazem
	aplicar     Aplicar
	cfg         Config
	aleat       *rand.Rand

	// Estado durável.
	termo   uint64
	votouEm int       // -1 = ninguém
	log     []Entrada // log[0] é uma sentinela com o termo de base; log[i] tem o índice base+i
	base    uint64    // índice da última entrada já incluída na fotografia
	foto    []byte    // fotografia do estado até base

	// Estado volátil.
	papel           Papel
	lider           int
	commit          uint64
	aplicado        uint64
	ultimoContato   time.Time
	prazoEleicao    time.Duration
	ultimoBatimento time.Time
	proximo, casado map[int]uint64
	inicioTermo     uint64 // índice da entrada no-op com que o líder abriu o termo

	sinalAplicar chan struct{}
	parar        chan struct{}
	parado       bool
	aoMudar      func(Evento)
	restaurar    func([]byte)
	fotoPendente []byte // fotografia recebida que o laço de aplicação ainda vai restaurar
	indicePend   uint64
}

// Evento descreve uma mudança de papel ou de termo, para registro e visualização.
type Evento struct {
	No    int
	Termo uint64
	Papel Papel
}

func Novo(id int, pares []int, t Transporte, a Armazem, aplicar Aplicar, cfg Config) (*No, error) {
	ed, log, err := a.Carregar()
	if err != nil {
		return nil, err
	}
	if len(log) == 0 {
		log = []Entrada{{Termo: 0}}
	}
	n := &No{
		id: id, pares: pares, transporte: t, armazem: a, aplicar: aplicar, cfg: cfg,
		aleat: rand.New(rand.NewSource(time.Now().UnixNano() + int64(id)*7919)),
		termo: ed.Termo, votouEm: ed.VotouEm, log: log, base: ed.Base, foto: ed.Foto,
		lider: -1, sinalAplicar: make(chan struct{}, 1), parar: make(chan struct{}),
	}
	n.membrosFoto = ed.Membros
	if n.membrosFoto == nil && !cfg.Entrar {
		// Primeira vez: a configuração inicial vem de quem criou o nó (sem pares, um
		// cluster de um nó só). Com cfg.Entrar, fica esperando a configuração do líder.
		n.membrosFoto = ordenar(append([]int{id}, pares...))
	}
	n.recalcularMembros()
	n.commit, n.aplicado = ed.Base, ed.Base
	if ed.Base > 0 && len(ed.Foto) > 0 {
		n.fotoPendente, n.indicePend, n.aplicado = ed.Foto, ed.Base, 0
	}
	return n, nil
}

// AoMudar registra uma função chamada quando o nó muda de papel ou de termo.
func (n *No) AoMudar(f func(Evento)) { n.mu.Lock(); n.aoMudar = f; n.mu.Unlock() }

// AoRestaurar registra a função que troca o estado da aplicação pelo de uma fotografia.
func (n *No) AoRestaurar(f func([]byte)) { n.mu.Lock(); n.restaurar = f; n.mu.Unlock() }

func (n *No) Iniciar() {
	n.mu.Lock()
	n.ultimoContato = time.Now()
	n.sortearPrazo()
	n.mu.Unlock()
	go n.relogio()
	go n.laçoAplicar()
	n.avisarAplicar() // restaura a fotografia guardada, se houver
}

func (n *No) Parar() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.parado {
		n.parado = true
		close(n.parar)
	}
}

// Propor anexa um comando ao log se este nó for o líder.
func (n *No) Propor(cmd []byte) (indice, termo uint64, ehLider bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.papel != Lider || n.parado {
		return 0, n.termo, false
	}
	n.log = append(n.log, Entrada{Termo: n.termo, Comando: cmd})
	n.persistir()
	n.casado[n.id] = n.ultimoIndice()
	n.avancarCommit()
	go n.replicarTodos()
	return n.ultimoIndice(), n.termo, true
}

// ---------- Relógio: eleição e batimentos ----------

func (n *No) sortearPrazo() {
	d := n.cfg.EleicaoMax - n.cfg.EleicaoMin
	n.prazoEleicao = n.cfg.EleicaoMin + time.Duration(n.aleat.Int63n(int64(d)+1))
}

func (n *No) relogio() {
	t := time.NewTicker(n.cfg.Batimento / 5)
	defer t.Stop()
	for {
		select {
		case <-n.parar:
			return
		case <-t.C:
		}
		n.mu.Lock()
		agora := time.Now()
		switch {
		case n.papel == Lider && agora.Sub(n.ultimoBatimento) >= n.cfg.Batimento:
			n.ultimoBatimento = agora
			go n.replicarTodos()
		case n.papel != Lider && agora.Sub(n.ultimoContato) >= n.prazoEleicao && n.ehMembro():
			// Quem não está na configuração (nó novo esperando ou nó removido) não pede votos.
			n.iniciarEleicao()
		}
		n.mu.Unlock()
	}
}

func (n *No) ultimoIndice() uint64    { return n.base + uint64(len(n.log)-1) }
func (n *No) termoEm(i uint64) uint64 { return n.log[i-n.base].Termo }
func (n *No) maioria() int {
	if len(n.membros) == 0 {
		return math.MaxInt // sem configuração: não decide nada
	}
	return len(n.membros)/2 + 1
}

func (n *No) ehMembro() bool { return contem(n.membros, n.id) }

func contem(l []int, x int) bool {
	for _, v := range l {
		if v == x {
			return true
		}
	}
	return false
}

func ordenar(l []int) []int {
	l = append([]int(nil), l...)
	sort.Ints(l)
	return l
}

// indiceConfig devolve o índice da última entrada de configuração do log (0 se não há).
func (n *No) indiceConfig() uint64 {
	for i := len(n.log) - 1; i >= 1; i-- {
		if n.log[i].Membros != nil {
			return n.base + uint64(i)
		}
	}
	return 0
}

// recalcularMembros aplica a configuração mais recente do log. Um nó passa a usar uma
// configuração assim que ela entra no seu log, sem esperar a confirmação (seção 4.1).
func (n *No) recalcularMembros() {
	n.membros = n.membrosFoto
	if i := n.indiceConfig(); i > 0 {
		n.membros = n.log[i-n.base].Membros
	}
	n.pares = n.pares[:0:0]
	for _, m := range n.membros {
		if m != n.id {
			n.pares = append(n.pares, m)
		}
	}
	if n.papel == Lider {
		for _, p := range n.pares {
			if _, ok := n.proximo[p]; !ok {
				n.proximo[p], n.casado[p] = n.ultimoIndice()+1, 0
			}
		}
	}
}

// ErrMudanca explica por que uma mudança de membros foi recusada.
type ErrMudanca string

func (e ErrMudanca) Error() string { return string(e) }

// MudarMembros adiciona ou remove um nó (só um por vez, como manda a seção 4.1) e
// devolve o índice da entrada de configuração. A mudança vale quando esse índice for
// confirmado.
func (n *No) MudarMembros(adicionar, remover int) (uint64, error) {
	n.mu.Lock()
	defer n.mu.Unlock()
	switch {
	case n.papel != Lider || n.parado:
		return 0, ErrMudanca("este nó não é o líder")
	case n.commit < n.inicioTermo:
		return 0, ErrMudanca("o líder ainda não confirmou uma entrada do próprio termo")
	case n.indiceConfig() > n.commit:
		return 0, ErrMudanca("já existe uma mudança de membros em andamento")
	case (adicionar == 0) == (remover == 0):
		return 0, ErrMudanca("uma mudança por vez: adicione ou remova um nó")
	case adicionar != 0 && contem(n.membros, adicionar):
		return 0, ErrMudanca("esse nó já faz parte do cluster")
	case remover != 0 && !contem(n.membros, remover):
		return 0, ErrMudanca("esse nó não faz parte do cluster")
	case remover != 0 && len(n.membros) == 1:
		return 0, ErrMudanca("o cluster não pode ficar sem nós")
	}
	var novos []int
	for _, m := range n.membros {
		if m != remover {
			novos = append(novos, m)
		}
	}
	if adicionar != 0 {
		novos = append(novos, adicionar)
	}
	n.log = append(n.log, Entrada{Termo: n.termo, Membros: ordenar(novos)})
	n.persistir()
	n.recalcularMembros()
	n.casado[n.id] = n.ultimoIndice()
	n.avancarCommit()
	go n.replicarTodos()
	return n.ultimoIndice(), nil
}

func (n *No) virarSeguidor(termo uint64) {
	mudou := n.papel != Seguidor || termo != n.termo
	if termo > n.termo {
		n.termo = termo
		n.votouEm = -1
		n.persistir()
	}
	n.papel = Seguidor
	if mudou {
		n.notificar()
	}
}

func (n *No) notificar() {
	if n.aoMudar != nil {
		ev := Evento{No: n.id, Termo: n.termo, Papel: n.papel}
		go n.aoMudar(ev)
	}
}

func (n *No) iniciarEleicao() {
	n.papel = Candidato
	n.termo++
	n.votouEm = n.id
	n.lider = -1
	n.persistir()
	n.ultimoContato = time.Now()
	n.sortearPrazo()
	n.notificar()

	pedido := PedidoVoto{Termo: n.termo, Candidato: n.id, UltimoIndice: n.ultimoIndice(), UltimoTermo: n.termoEm(n.ultimoIndice())}
	votos := 1
	if votos >= n.maioria() { // cluster de um nó só
		n.virarLider()
		return
	}
	for _, p := range append([]int(nil), n.pares...) {
		go func(p int) {
			r, err := n.transporte.PedirVoto(p, pedido)
			if err != nil {
				return
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			if r.Termo > n.termo {
				n.virarSeguidor(r.Termo)
				return
			}
			if n.papel != Candidato || n.termo != pedido.Termo || !r.Votou {
				return
			}
			votos++
			if votos >= n.maioria() {
				n.virarLider()
			}
		}(p)
	}
}

func (n *No) virarLider() {
	n.papel = Lider
	n.lider = n.id
	n.proximo = map[int]uint64{}
	n.casado = map[int]uint64{}
	for _, p := range n.pares {
		n.proximo[p] = n.ultimoIndice() + 1
		n.casado[p] = 0
	}
	// Entrada no-op do termo atual: permite confirmar as entradas de termos anteriores (seção 8).
	n.log = append(n.log, Entrada{Termo: n.termo})
	n.persistir()
	n.inicioTermo = n.ultimoIndice()
	n.casado[n.id] = n.ultimoIndice()
	n.ultimoBatimento = time.Now()
	n.notificar()
	n.avancarCommit()
	go n.replicarTodos()
}

// ---------- Replicação (lado do líder) ----------

func (n *No) replicarTodos() {
	n.mu.Lock()
	pares := append([]int(nil), n.pares...)
	n.mu.Unlock()
	for _, p := range pares {
		go n.replicar(p)
	}
}

func (n *No) replicar(p int) {
	n.mu.Lock()
	if n.papel != Lider || n.parado {
		n.mu.Unlock()
		return
	}
	prox := n.proximo[p]
	if prox < 1 {
		prox = 1
	}
	if prox <= n.base {
		// O que o seguidor precisa já foi compactado: manda a fotografia inteira.
		pf := PedidoFoto{Termo: n.termo, Lider: n.id, IndiceFoto: n.base, TermoFoto: n.log[0].Termo, Dados: n.foto, Membros: n.membrosFoto}
		n.mu.Unlock()
		n.enviarFoto(p, pf)
		return
	}
	ant := prox - 1
	fim := n.ultimoIndice() + 1
	if lim := prox + uint64(n.cfg.MaxEntradasPorEnvio); lim < fim {
		fim = lim
	}
	entradas := append([]Entrada(nil), n.log[prox-n.base:fim-n.base]...)
	pedido := PedidoAnexar{Termo: n.termo, Lider: n.id, IndiceAnterior: ant, TermoAnterior: n.termoEm(ant), Entradas: entradas, CommitLider: n.commit}
	n.mu.Unlock()

	r, err := n.transporte.Anexar(p, pedido)
	if err != nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if r.Termo > n.termo {
		n.virarSeguidor(r.Termo)
		return
	}
	if n.papel != Lider || n.termo != pedido.Termo {
		return
	}
	if r.Sucesso {
		casado := pedido.IndiceAnterior + uint64(len(pedido.Entradas))
		if casado > n.casado[p] {
			n.casado[p] = casado
		}
		n.proximo[p] = n.casado[p] + 1
		n.avancarCommit()
		if n.proximo[p] <= n.ultimoIndice() {
			go n.replicar(p) // ainda há entradas para este seguidor
		}
		return
	}
	if r.IndiceConflito >= 1 && r.IndiceConflito < n.proximo[p] {
		n.proximo[p] = r.IndiceConflito
	} else if n.proximo[p] > 1 {
		n.proximo[p]--
	}
	go n.replicar(p)
}

func (n *No) enviarFoto(p int, pf PedidoFoto) {
	r, err := n.transporte.InstalarFoto(p, pf)
	if err != nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if r.Termo > n.termo {
		n.virarSeguidor(r.Termo)
		return
	}
	if n.papel != Lider || n.termo != pf.Termo {
		return
	}
	if pf.IndiceFoto > n.casado[p] {
		n.casado[p] = pf.IndiceFoto
	}
	n.proximo[p] = n.casado[p] + 1
	n.avancarCommit()
	if n.proximo[p] <= n.ultimoIndice() {
		go n.replicar(p)
	}
}

// Uma entrada do termo atual está confirmada quando a maioria a tem (seção 5.4.2).
func (n *No) avancarCommit() {
	for i := n.ultimoIndice(); i > n.commit; i-- {
		if n.termoEm(i) != n.termo {
			break
		}
		cont := 0
		for _, id := range n.membros { // só os membros da configuração atual contam
			if n.casado[id] >= i {
				cont++
			}
		}
		if cont >= n.maioria() {
			n.commit = i
			n.avisarAplicar()
			if !n.ehMembro() && n.indiceConfig() <= n.commit {
				// A configuração que tirou este líder foi confirmada: ele sai de cena.
				n.virarSeguidor(n.termo)
			}
			return
		}
	}
}

// ---------- Chamadas recebidas ----------

func (n *No) TratarPedidoVoto(p PedidoVoto) RespostaVoto {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.parado {
		return RespostaVoto{Termo: n.termo}
	}
	if p.Termo > n.termo {
		n.virarSeguidor(p.Termo)
	}
	if p.Termo < n.termo {
		return RespostaVoto{Termo: n.termo}
	}
	// Só vota em quem tem um log pelo menos tão atualizado quanto o seu (seção 5.4.1).
	ultTermo := n.termoEm(n.ultimoIndice())
	atualizado := p.UltimoTermo > ultTermo || (p.UltimoTermo == ultTermo && p.UltimoIndice >= n.ultimoIndice())
	if (n.votouEm == -1 || n.votouEm == p.Candidato) && atualizado {
		n.votouEm = p.Candidato
		n.persistir()
		n.ultimoContato = time.Now()
		return RespostaVoto{Termo: n.termo, Votou: true}
	}
	return RespostaVoto{Termo: n.termo}
}

func (n *No) TratarAnexar(p PedidoAnexar) RespostaAnexar {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.parado || p.Termo < n.termo {
		return RespostaAnexar{Termo: n.termo}
	}
	if p.Termo > n.termo || n.papel != Seguidor {
		n.virarSeguidor(p.Termo)
	}
	n.lider = p.Lider
	n.ultimoContato = time.Now()

	if p.IndiceAnterior > n.ultimoIndice() {
		return RespostaAnexar{Termo: n.termo, IndiceConflito: n.ultimoIndice() + 1}
	}
	fimEnviado := p.IndiceAnterior + uint64(len(p.Entradas))
	if p.IndiceAnterior < n.base {
		// O começo do pedido já está na fotografia, que só guarda entradas confirmadas.
		pular := n.base - p.IndiceAnterior
		if pular > uint64(len(p.Entradas)) {
			pular = uint64(len(p.Entradas))
		}
		p.Entradas, p.IndiceAnterior = p.Entradas[pular:], p.IndiceAnterior+pular
		if p.IndiceAnterior < n.base {
			p.IndiceAnterior = n.base
		}
		p.TermoAnterior = n.termoEm(p.IndiceAnterior)
	}
	if t := n.termoEm(p.IndiceAnterior); t != p.TermoAnterior {
		i := p.IndiceAnterior
		for i > n.base+1 && n.termoEm(i-1) == t {
			i--
		}
		return RespostaAnexar{Termo: n.termo, IndiceConflito: i}
	}
	mudou := false
	for i, e := range p.Entradas {
		idx := p.IndiceAnterior + 1 + uint64(i)
		if idx <= n.ultimoIndice() {
			if n.termoEm(idx) == e.Termo {
				continue
			}
			n.log = n.log[:idx-n.base] // conflito: descarta daqui em diante
		}
		n.log = append(n.log, p.Entradas[i:]...)
		mudou = true
		break
	}
	if mudou {
		n.persistir()
		n.recalcularMembros()
	}
	if novo := min(p.CommitLider, fimEnviado); novo > n.commit {
		n.commit = novo
		n.avisarAplicar()
	}
	return RespostaAnexar{Termo: n.termo, Sucesso: true}
}

func (n *No) TratarInstalarFoto(p PedidoFoto) RespostaFoto {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.parado || p.Termo < n.termo {
		return RespostaFoto{Termo: n.termo}
	}
	if p.Termo > n.termo || n.papel != Seguidor {
		n.virarSeguidor(p.Termo)
	}
	n.lider = p.Lider
	n.ultimoContato = time.Now()
	if p.IndiceFoto <= n.base {
		return RespostaFoto{Termo: n.termo}
	}
	// Se o log já tem a última entrada da fotografia, guarda o que vem depois dela.
	if p.IndiceFoto <= n.ultimoIndice() && n.termoEm(p.IndiceFoto) == p.TermoFoto {
		n.log = append([]Entrada{{Termo: p.TermoFoto}}, n.log[p.IndiceFoto-n.base+1:]...)
	} else {
		n.log = []Entrada{{Termo: p.TermoFoto}}
	}
	n.base, n.foto, n.membrosFoto = p.IndiceFoto, p.Dados, p.Membros
	n.recalcularMembros()
	if p.IndiceFoto > n.commit {
		n.commit = p.IndiceFoto
	}
	n.persistir()
	if p.IndiceFoto > n.aplicado {
		n.fotoPendente, n.indicePend = p.Dados, p.IndiceFoto
		n.avisarAplicar()
	}
	return RespostaFoto{Termo: n.termo}
}

// Compactar troca as entradas até indice (já aplicadas) por uma fotografia do estado.
// Chamado pela aplicação, com a fotografia do estado logo depois de aplicar indice.
func (n *No) Compactar(indice uint64, dados []byte) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if indice <= n.base || indice > n.aplicado || indice > n.ultimoIndice() {
		return
	}
	// A fotografia leva a configuração em vigor no índice dela.
	for i := indice; i > n.base; i-- {
		if m := n.log[i-n.base].Membros; m != nil {
			n.membrosFoto = m
			break
		}
	}
	n.log = append([]Entrada{{Termo: n.termoEm(indice)}}, n.log[indice-n.base+1:]...)
	n.base, n.foto = indice, dados
	n.persistir()
}

// LerIndice implementa as leituras por ReadIndex (seção 8): o líder anota o índice
// confirmado, confirma com uma rodada de batimentos que ainda é líder e devolve esse índice.
// Quem lê espera a aplicação chegar nele e responde com o estado local, sem gravar no log.
func (n *No) LerIndice(limite time.Duration) (uint64, bool) {
	n.mu.Lock()
	if n.papel != Lider || n.parado || n.termoEm(n.commit) != n.termo {
		// Sem uma entrada do termo atual confirmada, o líder ainda não sabe até onde vai o commit.
		n.mu.Unlock()
		return 0, false
	}
	ri, termo := n.commit, n.termo
	pedido := PedidoAnexar{Termo: termo, Lider: n.id, IndiceAnterior: ri, TermoAnterior: n.termoEm(ri), CommitLider: n.commit}
	precisa := n.maioria()
	if n.ehMembro() {
		precisa-- // o próprio líder conta
	}
	pares := append([]int(nil), n.pares...)
	n.mu.Unlock()

	acks := make(chan bool, len(pares))
	for _, p := range pares {
		go func(p int) {
			r, err := n.transporte.Anexar(p, pedido)
			if err == nil && r.Termo > termo {
				n.mu.Lock()
				if r.Termo > n.termo {
					n.virarSeguidor(r.Termo)
				}
				n.mu.Unlock()
			}
			acks <- err == nil && r.Termo == termo
		}(p)
	}
	prazo := time.After(limite)
	for confirmados, respostas := 0, 0; confirmados < precisa; {
		select {
		case ok := <-acks:
			respostas++
			if ok {
				confirmados++
			}
			if respostas == len(pares) && confirmados < precisa {
				return 0, false
			}
		case <-prazo:
			return 0, false
		}
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return ri, n.papel == Lider && n.termo == termo
}

// ---------- Aplicação ----------

func (n *No) avisarAplicar() {
	select {
	case n.sinalAplicar <- struct{}{}:
	default:
	}
}

func (n *No) laçoAplicar() {
	for {
		select {
		case <-n.parar:
			return
		case <-n.sinalAplicar:
		}
		for {
			n.mu.Lock()
			if n.fotoPendente != nil {
				dados, ate, restaurar := n.fotoPendente, n.indicePend, n.restaurar
				n.fotoPendente = nil
				if ate > n.aplicado {
					n.aplicado = ate
				}
				n.mu.Unlock()
				if restaurar != nil {
					restaurar(dados)
				}
				continue
			}
			if n.aplicado >= n.commit || n.parado {
				n.mu.Unlock()
				break
			}
			n.aplicado++
			i, e := n.aplicado, n.log[n.aplicado-n.base]
			n.mu.Unlock()
			if n.aplicar != nil {
				n.aplicar(i, e.Termo, e.Comando)
			}
		}
	}
}

func (n *No) persistir() {
	// Erro de disco é fatal para a segurança do Raft: o nó para de participar.
	if err := n.armazem.Salvar(EstadoDuravel{Termo: n.termo, VotouEm: n.votouEm, Base: n.base, Foto: n.foto, Membros: n.membrosFoto}, n.log); err != nil {
		if !n.parado {
			n.parado = true
			close(n.parar)
		}
	}
}

// ---------- Inspeção ----------

type Situacao struct {
	ID       int       `json:"id"`
	Papel    string    `json:"papel"`
	Termo    uint64    `json:"termo"`
	Lider    int       `json:"lider"`
	Commit   uint64    `json:"commit"`
	Aplicado uint64    `json:"aplicado"`
	Log      []Entrada `json:"log"`
	Base     uint64    `json:"base"` // entradas até aqui foram trocadas pela fotografia
	Parado   bool      `json:"parado"`
	Membros  []int     `json:"membros"`
}

func (n *No) Situacao() Situacao {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Situacao{ID: n.id, Papel: n.papel.String(), Termo: n.termo, Lider: n.lider, Commit: n.commit, Aplicado: n.aplicado,
		Log: append([]Entrada(nil), n.log[1:]...), Base: n.base, Parado: n.parado, Membros: append([]int(nil), n.membros...)}
}

func (n *No) ID() int { return n.id }
