package kv

import "time"

// O relógio de cada máquina anda de um jeito, então nenhum nó decide sozinho que uma chave venceu. O líder propõe
// "vencer" com a hora dele, e a chave some para todos no mesmo ponto do log. Até lá, ela continua valendo.
// A hora guardada só anda para a frente, mesmo que o líder novo esteja atrasado.

// MaxPrazo é o maior prazo que uma chave pode ter.
const MaxPrazo = 10 * 365 * 24 * time.Hour

func (l *Loja) marcarPrazo(c Comando) {
	l.relogio = max(l.relogio, c.Agora)
	if c.Prazo > 0 {
		l.prazos[c.Chave] = l.relogio + c.Prazo
	}
}

func (l *Loja) vencer(indice uint64, agora int64) {
	l.relogio = max(l.relogio, agora)
	for _, k := range ordenadas(l.prazos) {
		if l.prazos[k] <= l.relogio && l.transacoes.trava(k) == nil {
			l.apagar(indice, k)
		}
	}
}

func (l *Loja) temVencida(agora int64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for k, t := range l.prazos {
		if t <= max(agora, l.relogio) && l.transacoes.trava(k) == nil {
			return true
		}
	}
	return false
}

// Vencer apaga as chaves com prazo vencido, se este nó é o líder. Sem nenhuma vencida, nada vai para o log.
func (l *Loja) Vencer(limite time.Duration) error {
	agora := time.Now().UnixMilli()
	if !l.temVencida(agora) {
		return nil
	}
	_, err := l.Executar(Comando{Op: "vencer", Agora: agora}, limite)
	return err
}
