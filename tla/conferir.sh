#!/usr/bin/env bash
# Confere os modelos e, depois, tira uma regra de cada vez: sem ela, o TLC precisa achar um erro.
set -euo pipefail
cd "$(dirname "$0")"
VERSAO=1.7.4 SOMA=936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88
JAR="${TLA_JAR:-${TMPDIR:-/tmp}/tla2tools-$VERSAO.jar}"
[ -f "$JAR" ] || curl -sSfL -o "$JAR" "https://github.com/tlaplus/tlaplus/releases/download/v$VERSAO/tla2tools.jar"
echo "$SOMA  $JAR" | sha256sum -c --quiet
PASTA=$(mktemp -d); trap 'rm -rf "$PASTA"' EXIT

rodar() { java -XX:+UseParallelGC -cp "$JAR" tlc2.TLC -workers auto -metadir "$(mktemp -d -p "$PASTA")" -config "$1" "$2" > "$PASTA/saida" 2>&1; }
certo() {
  rodar "$1.cfg" "$2" || { tail -60 "$PASTA/saida"; echo "ERRO  $1"; exit 1; }
  echo "ok    $1: $(grep -oE '[0-9]+ distinct states found, 0' "$PASTA/saida" | tail -1 | cut -d' ' -f1) estados, nenhum erro"
}
pega() {
  sed "s/$3 = TRUE/$3 = FALSE/" "$1.cfg" > "$PASTA/$1.cfg"; cp "$2.tla" "$PASTA/"
  if rodar "$PASTA/$1.cfg" "$2"; then echo "ERRO  sem $3 o modelo não reclamou"; exit 1; fi
  echo "ok    sem $3: $(grep -oE 'Invariant [A-Za-z]+ is violated' "$PASTA/saida" || { tail -20 "$PASTA/saida"; exit 1; })"
}

certo Transacoes Transacoes
certo Solta Transacoes
certo Raft Raft
certo Partido Raft
pega Transacoes Transacoes ComFecho
pega Transacoes Transacoes DecisaoUnica
sed 's/MaxTermo = 3/MaxTermo = 4/' Partido.cfg > "$PASTA/Fig8.cfg"
pega Raft Raft LogAtualizado
cp "$PASTA/Fig8.cfg" Fig8.cfg; pega Fig8 Raft SoTermoAtual; rm Fig8.cfg
