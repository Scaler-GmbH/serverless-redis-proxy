#!/bin/sh
set -eu

BASE_URL="${PROXY_URL:-http://localhost:1339}"
AUTH="${PROXY_AUTH:-test:}"

curl -fsS --retry 30 --retry-delay 1 "$BASE_URL/readyz" >/dev/null
curl -fsS -u "$AUTH" "$BASE_URL/0/SET/key/zero" >/dev/null
curl -fsS -u "$AUTH" "$BASE_URL/1/SET/key/one" >/dev/null
curl -fsS -u "$AUTH" "$BASE_URL/0/GET/key" | grep -Fqx '{"GET":"zero"}'
curl -fsS -u "$AUTH" "$BASE_URL/1/GET/key" | grep -Fqx '{"GET":"one"}'

# Dragonfly emulated mode retains global pub/sub compatibility.
curl -fsS -u "$AUTH" "$BASE_URL/PUBLISH/channel/message" | grep -Fqx '{"PUBLISH":0}'

echo "Dragonfly emulated-mode smoke tests passed"
