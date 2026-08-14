#!/bin/sh
set -eu

: "${CONTROL_PLANE_DIR:?set CONTROL_PLANE_DIR to the dragonfly-cluster checkout}"
: "${SCENARIO:?set SCENARIO to F4, I2, or a reshard scenario}"

PROXY_URL="${PROXY_URL:-http://localhost:1338}"
PROXY_AUTH="${PROXY_AUTH:-test:}"
DURATION="${DURATION:-120s}"
OPS="${OPS:-100}"
BUDGET="${BUDGET:-0s}"
ARTIFACT="${ARTIFACT:-proxy-client-rto-${SCENARIO}.json}"

go run ./cmd/proxy-rto \
  -url "$PROXY_URL" -auth "$PROXY_AUTH" -duration "$DURATION" \
  -ops "$OPS" -budget "$BUDGET" >"$ARTIFACT" &
monitor_pid=$!
trap 'kill "$monitor_pid" 2>/dev/null || true' EXIT INT TERM

# Give the workload a baseline before injecting the fault.
sleep 5
(cd "$CONTROL_PLANE_DIR" && pnpm chaos run --scenario "$SCENARIO" --json)

wait "$monitor_pid"
trap - EXIT INT TERM
printf 'Proxy client-RTO artifact: %s\n' "$ARTIFACT"
