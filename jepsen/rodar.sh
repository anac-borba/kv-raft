#!/usr/bin/env bash
# Liga cinco máquinas no Docker e roda o Jepsen contra elas.
# Uso: jepsen/rodar.sh [segundos] [programa]
set -euo pipefail
cd "$(dirname "$0")"
TEMPO="${1:-120}" PROGRAMA="${2:-}" NOS=(n1 n2 n3 n4 n5)
if [ -z "$PROGRAMA" ]; then
  (cd .. && CGO_ENABLED=0 go build -o jepsen/kvnode ./cmd/kvnode)
  PROGRAMA=kvnode
fi
limpar() { docker rm -f "${NOS[@]}" > /dev/null 2>&1 || true; docker network rm jepsen > /dev/null 2>&1 || true; }
trap limpar EXIT
limpar
rm -f no/chave no/chave.pub
ssh-keygen -q -t rsa -b 3072 -m PEM -N "" -f no/chave
docker build -q -t kvraft-no no > /dev/null
docker build -q -t kvraft-controle controle > /dev/null
docker network create jepsen > /dev/null
for n in "${NOS[@]}"; do docker run -d --privileged --name "$n" --hostname "$n" --network jepsen kvraft-no > /dev/null; done
sleep 2
docker run --rm --network jepsen -v "$PWD:/teste" -v "${CACHE:-$HOME/.m2}:/root/.m2" -w /teste kvraft-controle \
  lein run test --nodes n1,n2,n3,n4,n5 --username root --ssh-private-key no/chave --time-limit "$TEMPO" --concurrency 10 --programa "$PROGRAMA"
