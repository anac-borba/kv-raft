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

type Entrada struct {
	Termo   uint64 `json:"termo"`
	Comando []byte `json:"comando,omitempty"`

	Membros   []int          `json:"membros,omitempty"`
	Enderecos map[int]string `json:"enderecos,omitempty"`
}

type PedidoVoto struct {
	Termo, UltimoIndice, UltimoTermo uint64
	Candidato                        int
	Previa                           bool `json:",omitempty"`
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

type PedidoFoto struct {
	Termo, IndiceFoto, TermoFoto uint64
	Lider                        int
	Dados                        []byte
	Membros                      []int          `json:"membros,omitempty"`
	Enderecos                    map[int]string `json:"enderecos,omitempty"`
}

type RespostaFoto struct {
	Recusou bool `json:"recusou,omitempty"`
	Termo   uint64
}

type RespostaAnexar struct {
	Termo   uint64
	Sucesso bool

	IndiceConflito uint64
}

type Transporte interface {
	PedirVoto(para int, p PedidoVoto) (RespostaVoto, error)
	Anexar(para int, p PedidoAnexar) (RespostaAnexar, error)
	InstalarFoto(para int, p PedidoFoto) (RespostaFoto, error)
}

type Config struct {
	EleicaoMin, EleicaoMax time.Duration
	Batimento              time.Duration
	MaxEntradasPorEnvio    int
	MaxBytesPorEnvio       int

	Entrar    bool
	Enderecos map[int]string
}

func ConfigPadrao() Config {
	return Config{EleicaoMin: 150 * time.Millisecond, EleicaoMax: 300 * time.Millisecond, Batimento: 50 * time.Millisecond, MaxEntradasPorEnvio: 64, MaxBytesPorEnvio: 1 << 20}
}

type Aplicar func(indice uint64, termo uint64, comando []byte)

type No struct {
	mu                       sync.Mutex
	id                       int
	pares                    []int
	membros                  []int
	membrosFoto              []int
	enderecos, enderecosFoto map[int]string
	transporte               Transporte
	armazem                  Armazem
	aplicar                  Aplicar
	cfg                      Config
	aleat                    *rand.Rand

	termo   uint64
	votouEm int
	log     []Entrada
	base    uint64
	foto    []byte

	papel           Papel
	lider           int
	commit          uint64
	aplicado        uint64
	ultimoContato   time.Time
	contatoLider    time.Time
	respondeu       map[int]time.Time
	rodadaPrevia    uint64
	emTransito      map[int]*transito
	prazoEleicao    time.Duration
	ultimoBatimento time.Time
	proximo, casado map[int]uint64
	inicioTermo     uint64
	eleicoes        uint64

	sinalAplicar chan struct{}
	parar        chan struct{}
	parado       bool
	aoMudar      func(Evento)
	restaurar    func([]byte)
	aoFalhar     func(error)
	fotoPendente []byte
	indicePend   uint64
}

type transito struct{ envios, bytes int }

const (
	maxEnviosEmTransito = 32
	maxBytesEmTransito  = 64 << 10
)

func (t *transito) cabe(bytes int) bool {
	return t.envios == 0 || (t.envios < maxEnviosEmTransito && t.bytes+bytes <= maxBytesEmTransito)
}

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

		n.membrosFoto = ordenar(append([]int{id}, pares...))
	}
	n.enderecosFoto = juntar(ed.Enderecos, cfg.Enderecos)
	n.recalcularMembros()
	n.commit, n.aplicado = ed.Base, ed.Base
	if ed.Base > 0 && len(ed.Foto) > 0 {
		n.fotoPendente, n.indicePend, n.aplicado = ed.Foto, ed.Base, 0
	}
	return n, nil
}

func (n *No) AoMudar(f func(Evento)) { n.mu.Lock(); n.aoMudar = f; n.mu.Unlock() }

func (n *No) AoRestaurar(f func([]byte)) { n.mu.Lock(); n.restaurar = f; n.mu.Unlock() }

func (n *No) AoFalhar(f func(error)) { n.mu.Lock(); n.aoFalhar = f; n.mu.Unlock() }

func (n *No) Iniciar() {
	n.mu.Lock()
	n.ultimoContato = time.Now()
	n.sortearPrazo()
	n.mu.Unlock()
	go n.relogio()
	go n.laçoAplicar()
	n.avisarAplicar()
}

func (n *No) Parar() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.parado {
		n.parado = true
		close(n.parar)
	}
}

func (n *No) Propor(cmd []byte) (indice, termo uint64, ehLider bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.papel != Lider || n.parado {
		return 0, n.termo, false
	}
	n.log = append(n.log, Entrada{Termo: n.termo, Comando: cmd})
	if !n.persistir() {
		return 0, n.termo, false
	}
	n.casado[n.id] = n.ultimoIndice()
	n.avancarCommit()
	go n.replicarTodos()
	return n.ultimoIndice(), n.termo, true
}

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
		case n.papel == Lider && !n.temMaioria(agora):
			n.lider = -1
			n.ultimoContato = agora
			n.sortearPrazo()
			n.virarSeguidor(n.termo)
		case n.papel == Lider && agora.Sub(n.ultimoBatimento) >= n.cfg.Batimento:
			n.ultimoBatimento = agora
			for _, p := range n.pares {
				if t := n.emTransito[p]; t != nil && t.envios > 0 {
					go n.baterPonto(p)
				} else {
					go n.replicar(p)
				}
			}
		case n.papel != Lider && agora.Sub(n.ultimoContato) >= n.prazoEleicao && n.ehMembro():
			n.iniciarPrevia(agora)
		}
		n.mu.Unlock()
	}
}

func (n *No) temMaioria(agora time.Time) bool {
	vivos := 0
	for _, m := range n.membros {
		if m == n.id || agora.Sub(n.respondeu[m]) < 2*n.cfg.EleicaoMax {
			vivos++
		}
	}
	return vivos >= n.maioria()
}

func (n *No) iniciarPrevia(agora time.Time) {
	n.papel = Seguidor
	n.lider = -1
	n.ultimoContato = agora
	n.sortearPrazo()
	n.rodadaPrevia++
	rodada, termo := n.rodadaPrevia, n.termo
	n.pedirVotos(n.pedidoVoto(termo+1, true), func() bool {
		return n.rodadaPrevia == rodada && n.termo == termo && n.papel == Seguidor && n.lider == -1
	}, n.iniciarEleicao)
}

func (n *No) pedidoVoto(termo uint64, previa bool) PedidoVoto {
	return PedidoVoto{Termo: termo, Candidato: n.id, UltimoIndice: n.ultimoIndice(), UltimoTermo: n.termoEm(n.ultimoIndice()), Previa: previa}
}

func (n *No) pedirVotos(pedido PedidoVoto, vale func() bool, vencer func()) {
	votos := 1
	if votos >= n.maioria() {
		vencer()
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
			if n.parado || !r.Votou || !vale() {
				return
			}
			votos++
			if votos == n.maioria() {
				vencer()
			}
		}(p)
	}
}

func (n *No) ultimoIndice() uint64    { return n.base + uint64(len(n.log)-1) }
func (n *No) termoEm(i uint64) uint64 { return n.log[i-n.base].Termo }
func (n *No) maioria() int {
	if len(n.membros) == 0 {
		return math.MaxInt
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

func (n *No) indiceConfig() uint64 {
	for i := len(n.log) - 1; i >= 1; i-- {
		if n.log[i].Membros != nil {
			return n.base + uint64(i)
		}
	}
	return 0
}

func (n *No) recalcularMembros() {
	n.membros, n.enderecos = n.membrosFoto, n.enderecosFoto
	if i := n.indiceConfig(); i > 0 {
		e := n.log[i-n.base]
		n.membros, n.enderecos = e.Membros, juntar(n.enderecosFoto, e.Enderecos)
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
				n.respondeu[p] = time.Now()
			}
		}
	}
}

type ErrMudanca string

func (e ErrMudanca) Error() string { return string(e) }

func juntar(a, b map[int]string) map[int]string {
	m := make(map[int]string, len(a)+len(b))
	for _, o := range []map[int]string{a, b} {
		for id, e := range o {
			m[id] = e
		}
	}
	return m
}

func (n *No) Endereco(id int) string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.enderecos[id]
}

func (n *No) MudarMembros(adicionar, remover int) (uint64, error) {
	return n.mudarMembros(adicionar, remover, "")
}

func (n *No) AdicionarMembro(id int, endereco string) (uint64, error) {
	return n.mudarMembros(id, 0, endereco)
}

func (n *No) mudarMembros(adicionar, remover int, endereco string) (uint64, error) {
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
	enderecos := map[int]string{}
	for _, m := range novos {
		if e := n.enderecos[m]; e != "" {
			enderecos[m] = e
		}
	}
	if endereco != "" {
		enderecos[adicionar] = endereco
	}
	n.log = append(n.log, Entrada{Termo: n.termo, Membros: ordenar(novos), Enderecos: enderecos})
	if !n.persistir() {
		return 0, ErrMudanca("este nó não conseguiu gravar em disco")
	}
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
	n.eleicoes++
	n.termo++
	n.votouEm = n.id
	n.lider = -1
	if !n.persistir() {
		return
	}
	n.ultimoContato = time.Now()
	n.sortearPrazo()
	n.notificar()

	termo := n.termo
	n.pedirVotos(n.pedidoVoto(termo, false), func() bool { return n.papel == Candidato && n.termo == termo }, n.virarLider)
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

	n.respondeu, n.emTransito = map[int]time.Time{}, map[int]*transito{}
	for _, p := range n.pares {
		n.respondeu[p] = time.Now()
	}
	n.log = append(n.log, Entrada{Termo: n.termo})
	if !n.persistir() {
		return
	}
	n.inicioTermo = n.ultimoIndice()
	n.casado[n.id] = n.ultimoIndice()
	n.ultimoBatimento = time.Now()
	n.notificar()
	n.avancarCommit()
	go n.replicarTodos()
}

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
	if n.papel != Lider || n.parado || !contem(n.pares, p) {
		n.mu.Unlock()
		return
	}
	t := n.emTransito[p]
	if t == nil {
		t = &transito{}
		n.emTransito[p] = t
	}
	prox := n.proximo[p]
	if prox < 1 {
		prox = 1
	}
	if prox <= n.base {
		if t.envios > 0 {
			n.mu.Unlock()
			return
		}
		t.envios++

		pf := PedidoFoto{Termo: n.termo, Lider: n.id, IndiceFoto: n.base, TermoFoto: n.log[0].Termo, Dados: n.foto, Membros: n.membrosFoto, Enderecos: n.enderecosFoto}
		n.mu.Unlock()
		n.enviarFoto(p, pf, t)
		return
	}
	ant := prox - 1
	fim := n.ultimoIndice() + 1
	if lim := prox + uint64(n.cfg.MaxEntradasPorEnvio); lim < fim {
		fim = lim
	}
	entradas := append([]Entrada(nil), n.cabemNoEnvio(n.log[prox-n.base:fim-n.base])...)
	bytes := 0
	for _, e := range entradas {
		bytes += len(e.Comando)
	}
	if !t.cabe(bytes) {
		n.mu.Unlock()
		return
	}
	t.envios++
	t.bytes += bytes
	pedido := PedidoAnexar{Termo: n.termo, Lider: n.id, IndiceAnterior: ant, TermoAnterior: n.termoEm(ant), Entradas: entradas, CommitLider: n.commit}
	n.mu.Unlock()

	r, err := n.transporte.Anexar(p, pedido)
	n.mu.Lock()
	defer n.mu.Unlock()
	t.envios--
	t.bytes -= bytes
	if err != nil {
		return
	}
	if r.Termo > n.termo {
		n.virarSeguidor(r.Termo)
		return
	}
	if n.papel != Lider || n.termo != pedido.Termo {
		return
	}
	n.respondeu[p] = time.Now()
	if r.Sucesso {
		casado := pedido.IndiceAnterior + uint64(len(pedido.Entradas))
		if casado > n.casado[p] {
			n.casado[p] = casado
		}
		n.proximo[p] = n.casado[p] + 1
		n.avancarCommit()
		if n.proximo[p] <= n.ultimoIndice() {
			go n.replicar(p)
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

func (n *No) baterPonto(p int) {
	n.mu.Lock()
	if n.papel != Lider || n.parado {
		n.mu.Unlock()
		return
	}
	ant := max(n.casado[p], n.base)
	pedido := PedidoAnexar{Termo: n.termo, Lider: n.id, IndiceAnterior: ant, TermoAnterior: n.termoEm(ant), CommitLider: n.commit}
	n.mu.Unlock()
	r, err := n.transporte.Anexar(p, pedido)
	if err != nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if r.Termo > n.termo {
		n.virarSeguidor(r.Termo)
	} else if n.papel == Lider && n.termo == pedido.Termo {
		n.respondeu[p] = time.Now()
	}
}

func (n *No) cabemNoEnvio(l []Entrada) []Entrada {
	if n.cfg.MaxBytesPorEnvio <= 0 {
		return l
	}
	soma := 0
	for i, e := range l {
		if soma += len(e.Comando); soma > n.cfg.MaxBytesPorEnvio && i > 0 {
			return l[:i]
		}
	}
	return l
}

func (n *No) enviarFoto(p int, pf PedidoFoto, t *transito) {
	r, err := n.transporte.InstalarFoto(p, pf)
	n.mu.Lock()
	defer n.mu.Unlock()
	t.envios--
	if err != nil {
		return
	}
	if r.Termo > n.termo {
		n.virarSeguidor(r.Termo)
		return
	}
	if n.papel != Lider || n.termo != pf.Termo || r.Recusou {
		return
	}
	n.respondeu[p] = time.Now()
	if pf.IndiceFoto > n.casado[p] {
		n.casado[p] = pf.IndiceFoto
	}
	n.proximo[p] = n.casado[p] + 1
	n.avancarCommit()
	if n.proximo[p] <= n.ultimoIndice() {
		go n.replicar(p)
	}
}

func (n *No) avancarCommit() {
	for i := n.ultimoIndice(); i > n.commit; i-- {
		if n.termoEm(i) != n.termo {
			break
		}
		cont := 0
		for _, id := range n.membros {
			if n.casado[id] >= i {
				cont++
			}
		}
		if cont >= n.maioria() {
			n.commit = i
			n.avisarAplicar()
			if !n.ehMembro() && n.indiceConfig() <= n.commit {

				n.virarSeguidor(n.termo)
			}
			return
		}
	}
}

func (n *No) TratarPedidoVoto(p PedidoVoto) RespostaVoto {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.parado {
		return RespostaVoto{Termo: n.termo}
	}
	if p.Previa {
		ouveLider := n.papel == Lider || time.Since(n.contatoLider) < n.cfg.EleicaoMin
		return RespostaVoto{Termo: n.termo, Votou: p.Termo > n.termo && !ouveLider && n.atualizado(p)}
	}
	if p.Termo > n.termo {
		n.virarSeguidor(p.Termo)
	}
	if p.Termo < n.termo || n.parado {
		return RespostaVoto{Termo: n.termo}
	}

	if (n.votouEm == -1 || n.votouEm == p.Candidato) && n.atualizado(p) {
		n.votouEm = p.Candidato
		if !n.persistir() {
			return RespostaVoto{Termo: n.termo}
		}
		n.ultimoContato = time.Now()
		return RespostaVoto{Termo: n.termo, Votou: true}
	}
	return RespostaVoto{Termo: n.termo}
}

func (n *No) atualizado(p PedidoVoto) bool {
	ultimo := n.termoEm(n.ultimoIndice())
	return p.UltimoTermo > ultimo || (p.UltimoTermo == ultimo && p.UltimoIndice >= n.ultimoIndice())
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
	if n.parado {
		return RespostaAnexar{Termo: n.termo}
	}
	n.lider = p.Lider
	n.ultimoContato = time.Now()
	n.contatoLider = n.ultimoContato

	if p.IndiceAnterior > n.ultimoIndice() {
		return RespostaAnexar{Termo: n.termo, IndiceConflito: n.ultimoIndice() + 1}
	}
	fimEnviado := p.IndiceAnterior + uint64(len(p.Entradas))
	if p.IndiceAnterior < n.base {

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
			n.log = n.log[:idx-n.base]
		}
		n.log = append(n.log, p.Entradas[i:]...)
		mudou = true
		break
	}
	if mudou {
		if !n.persistir() {
			return RespostaAnexar{Termo: n.termo}
		}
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
		return RespostaFoto{Termo: n.termo, Recusou: true}
	}
	if p.Termo > n.termo || n.papel != Seguidor {
		n.virarSeguidor(p.Termo)
	}
	n.lider = p.Lider
	n.ultimoContato = time.Now()
	n.contatoLider = n.ultimoContato
	if p.IndiceFoto <= n.base {
		return RespostaFoto{Termo: n.termo}
	}

	if p.IndiceFoto <= n.ultimoIndice() && n.termoEm(p.IndiceFoto) == p.TermoFoto {
		n.log = append([]Entrada{{Termo: p.TermoFoto}}, n.log[p.IndiceFoto-n.base+1:]...)
	} else {
		n.log = []Entrada{{Termo: p.TermoFoto}}
	}
	n.base, n.foto, n.membrosFoto, n.enderecosFoto = p.IndiceFoto, p.Dados, p.Membros, p.Enderecos
	n.recalcularMembros()
	if p.IndiceFoto > n.commit {
		n.commit = p.IndiceFoto
	}
	if !n.persistir() {
		return RespostaFoto{Termo: n.termo, Recusou: true}
	}
	if p.IndiceFoto > n.aplicado {
		n.fotoPendente, n.indicePend = p.Dados, p.IndiceFoto
		n.avisarAplicar()
	}
	return RespostaFoto{Termo: n.termo}
}

func (n *No) Compactar(indice uint64, dados []byte) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if indice <= n.base || indice > n.aplicado || indice > n.ultimoIndice() {
		return
	}

	for i := indice; i > n.base; i-- {
		if e := n.log[i-n.base]; e.Membros != nil {
			n.membrosFoto, n.enderecosFoto = e.Membros, juntar(n.enderecosFoto, e.Enderecos)
			break
		}
	}
	n.log = append([]Entrada{{Termo: n.termoEm(indice)}}, n.log[indice-n.base+1:]...)
	n.base, n.foto = indice, dados
	n.persistir()
}

func (n *No) LerIndice(limite time.Duration) (uint64, bool) {
	n.mu.Lock()
	if n.papel != Lider || n.parado || n.termoEm(n.commit) != n.termo {

		n.mu.Unlock()
		return 0, false
	}
	ri, termo := n.commit, n.termo
	pedido := PedidoAnexar{Termo: termo, Lider: n.id, IndiceAnterior: ri, TermoAnterior: n.termoEm(ri), CommitLider: n.commit}
	precisa := n.maioria()
	if n.ehMembro() {
		precisa--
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

func (n *No) persistir() bool {
	err := n.armazem.Salvar(EstadoDuravel{Termo: n.termo, VotouEm: n.votouEm, Base: n.base, Foto: n.foto, Membros: n.membrosFoto, Enderecos: n.enderecosFoto}, n.log)
	if err == nil {
		return true
	}
	n.papel = Seguidor
	if !n.parado {
		n.parado = true
		close(n.parar)
		if n.aoFalhar != nil {
			go n.aoFalhar(err)
		}
	}
	return false
}

type Situacao struct {
	ID       int       `json:"id"`
	Papel    string    `json:"papel"`
	Termo    uint64    `json:"termo"`
	Lider    int       `json:"lider"`
	Commit   uint64    `json:"commit"`
	Aplicado uint64    `json:"aplicado"`
	Log      []Entrada `json:"log"`
	Base     uint64    `json:"base"`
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

// Medidas é o retrato barato do nó, sem copiar o log.
type Medidas struct {
	ID       int    `json:"id"`
	Papel    string `json:"papel"`
	Termo    uint64 `json:"termo"`
	Lider    int    `json:"lider"`
	Commit   uint64 `json:"commit"`
	Aplicado uint64 `json:"aplicado"`
	Ultimo   uint64 `json:"ultimo"`
	NoLog    int    `json:"no_log"`
	Parado   bool   `json:"parado"`
	Membros  []int  `json:"membros"`
	Eleicoes uint64 `json:"eleicoes"`

	// Só no líder: quantas entradas faltam em cada seguidor e há quantos segundos ele respondeu.
	Faltam     map[int]uint64  `json:"faltam,omitempty"`
	SemContato map[int]float64 `json:"sem_contato,omitempty"`
}

func (n *No) Medidas() Medidas {
	n.mu.Lock()
	defer n.mu.Unlock()
	m := Medidas{ID: n.id, Papel: n.papel.String(), Termo: n.termo, Lider: n.lider, Commit: n.commit, Aplicado: n.aplicado,
		Ultimo: n.ultimoIndice(), NoLog: len(n.log) - 1, Parado: n.parado, Membros: append([]int(nil), n.membros...), Eleicoes: n.eleicoes}
	if n.papel == Lider {
		m.Faltam, m.SemContato = map[int]uint64{}, map[int]float64{}
		for _, p := range n.pares {
			m.Faltam[p] = n.ultimoIndice() - min(n.casado[p], n.ultimoIndice())
			m.SemContato[p] = time.Since(n.respondeu[p]).Seconds()
		}
	}
	return m
}
