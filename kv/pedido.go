package kv

import (
	"errors"
	"net/url"
	"strconv"
	"time"
	"unicode/utf8"
)

// PrazoDoPedido lê ?vence=, como em 30s, 15m ou 2h.
func PrazoDoPedido(q url.Values) (int64, error) {
	if !q.Has("vence") {
		return 0, nil
	}
	d, err := time.ParseDuration(q.Get("vence"))
	if err != nil || d < time.Millisecond || d > MaxPrazo {
		return 0, errors.New("vence é um tempo como 30s, 15m ou 2h")
	}
	return d.Milliseconds(), nil
}

// TrechoDoPedido lê ?prefixo= ou ?de= e ?ate=, com ?limite=.
func TrechoDoPedido(q url.Values) (de, ate string, limite int, err error) {
	de, ate, limite = q.Get("de"), q.Get("ate"), 100
	if p := q.Get("prefixo"); p != "" {
		if ate != "" {
			return "", "", 0, errors.New("use prefixo ou ate, não os dois")
		}
		de, ate = max(de, p), FimDoPrefixo(p)
	}
	if q.Has("limite") {
		if limite, err = strconv.Atoi(q.Get("limite")); err != nil || limite < 1 || limite > MaxLista {
			return "", "", 0, errors.New("limite vai de 1 a 1000")
		}
	}
	if !utf8.ValidString(q.Get("de") + q.Get("ate") + q.Get("prefixo")) {
		return "", "", 0, errors.New("as chaves são texto UTF-8")
	}
	return de, ate, limite, nil
}
