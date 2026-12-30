#!/usr/bin/env bash
# Ataca uma cópia ligada só para isto, com dados inventados. Nunca aponte para o que está no ar.
set -uo pipefail
cd "$(dirname "$0")/.."
PORTA=8300 SAIDA=$(mktemp -d) FALHAS=0
ALVO="http://127.0.0.1:$PORTA"
DADOS=$(mktemp -d)
go build -o "$DADOS/kvnode" ./cmd/kvnode
KVRAFT_SEGREDO=teste "$DADOS/kvnode" -id 1 -addr 127.0.0.1:$PORTA -url "$ALVO" -dados "$DADOS" > "$SAIDA/alvo.txt" 2>&1 & PID=$!
trap 'kill $PID 2>/dev/null; [ -z "${DADOS:-}" ] || rm -rf "$DADOS"' EXIT
for _ in $(seq 1 60); do curl -fs "$ALVO/" -o /dev/null || curl -fs "$ALVO/saude" -o /dev/null && break; sleep 0.5; done

echo "### Pedidos aleatórios"
schemathesis --config-file seguranca/schemathesis.toml run seguranca/api.yaml --url "$ALVO" -H "X-Cluster-Segredo: teste" --checks not_a_server_error \
  --phases coverage,fuzzing --max-examples "${EXEMPLOS:-400}" --no-color > "$SAIDA/aleatorio.txt" 2>&1 || { FALHAS=1; cut -c1-300 "$SAIDA/aleatorio.txt" | grep -v '^$' | head -80; }
grep -E "[0-9]+ generated" "$SAIDA/aleatorio.txt" | head -1 | cut -c1-200

if command -v docker > /dev/null; then
  chmod 777 "$SAIDA"
  zap() { docker run --rm --network host -v "$SAIDA:/zap/wrk" -e ZAP_AUTH_HEADER="X-Cluster-Segredo" -e ZAP_AUTH_HEADER_VALUE=teste ghcr.io/zaproxy/zaproxy:stable "$@" > "$SAIDA/zap.txt" 2>&1; }
  cp seguranca/api.yaml "$SAIDA/"
  echo "### ZAP na API"
  zap zap-api-scan.py -t api.yaml -f openapi -O "$ALVO" -J api.json -I || { tail -15 "$SAIDA/zap.txt"; }
  echo "### ZAP no painel"
  zap zap-full-scan.py -t "$ALVO/painel" -m 1 -J painel.json -I || { tail -15 "$SAIDA/zap.txt"; }
  python3 seguranca/resumo.py "$SAIDA/api.json" "$SAIDA/painel.json" || FALHAS=1
fi

kill -0 $PID || { echo "O processo caiu durante o ataque"; FALHAS=1; }
if grep -E "panic|não consegui gravar" -A8 "$SAIDA/alvo.txt" | cut -c1-300 | head -40 | grep .; then echo "O alvo registrou erro interno"; FALHAS=1; fi
[ $FALHAS = 0 ] && echo "Nada passou."
exit $FALHAS
