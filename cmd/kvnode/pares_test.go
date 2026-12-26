package main

import "testing"

func TestParesRepetidosOuInvalidosSaoRecusados(t *testing.T) {
	for _, txt := range []string{"2=http://a:1,2=http://b:1", "0=http://a:1", "-3=http://a:1", "2=", "=http://a:1", "x=http://a:1"} {
		if p, err := lerPares(txt); err == nil {
			t.Errorf("%q devia ser recusado, veio %v", txt, p)
		}
	}
	p, err := lerPares(" 2=http://a:1, ,3=http://b:1,")
	if err != nil || len(p) != 2 {
		t.Errorf("lista certa recusada: %v %v", p, err)
	}
}
