#!/bin/sh
set -eu

BASE_URL="${PROXY_URL:-http://localhost:1338}"
AUTH="${PROXY_AUTH:-test:}"

curl -fsS --retry 30 --retry-delay 1 "$BASE_URL/readyz" >/dev/null

curl -fsS -u "$AUTH" "$BASE_URL/SET/%7Bslot-a%7D:key/value" >/dev/null
test "$(curl -fsS -u "$AUTH" "$BASE_URL/GET/%7Bslot-a%7D:key")" = '{"GET":"value"}'

# Transparent fan-out must preserve MGET argument order across slots.
curl -fsS -u "$AUTH" "$BASE_URL/MSET/%7Ba%7D:k/a/%7Bb%7D:k/b/%7Bc%7D:k/c" >/dev/null
curl -fsS -u "$AUTH" "$BASE_URL/MGET/%7Bc%7D:k/%7Ba%7D:k/%7Bb%7D:k" |
  grep -Fqx '{"MGET":["c","a","b"]}'

# Transactions are accepted only when the aggregate key set is one slot.
curl -fsS -u "$AUTH" -H 'Content-Type: application/json' \
  -d '{"watch":["{txn}:version"],"commands":[{"command":"SET","args":["{txn}:value","ok"]},{"command":"INCR","args":["{txn}:version"]}]}' \
  "$BASE_URL/0/TRANSACTION" >/dev/null

code="$(curl -sS -o /dev/null -w '%{http_code}' -u "$AUTH" \
  -H 'Content-Type: application/json' \
  -d '{"commands":[{"command":"SET","args":["{a}:x","1"]},{"command":"SET","args":["{b}:x","2"]}]}' \
  "$BASE_URL/0/TRANSACTION")"
test "$code" = 400

scan="$(curl -fsS -u "$AUTH" "$BASE_URL/SCAN/0/COUNT/100")"
printf '%s' "$scan" | grep -Fq '{a}:k'
printf '%s' "$scan" | grep -Fq '{b}:k'
printf '%s' "$scan" | grep -Fq '{c}:k'

curl -fsS -u "$AUTH" "$BASE_URL/SPUBLISH/%7Bchannel%7D:test/message" |
  grep -Fqx '{"SPUBLISH":0}'

curl -fsS -u "$AUTH" \
  "$BASE_URL/EVALSHA/f0e4c575f212a47f6a05898b785b6a9d46baaa55/1/%7Bslot-a%7D:key" |
  grep -Fqx '{"EVALSHA":"value"}'

code="$(curl -sS -o /dev/null -w '%{http_code}' -u "$AUTH" "$BASE_URL/EVAL/return%201/0")"
test "$code" = 403

code="$(curl -sS -o /dev/null -w '%{http_code}' -u "$AUTH" "$BASE_URL/1/GET/key")"
test "$code" = 400

echo "Dragonfly cluster smoke tests passed"
