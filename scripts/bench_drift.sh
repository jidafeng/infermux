#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

REQUESTS="${REQUESTS:-400}"
CONCURRENCY="${CONCURRENCY:-12}"
TENANTS="${TENANTS:-12}"
SEED="${SEED:-42}"
MAX_TOKENS="${MAX_TOKENS:-12}"
WORKER_CACHE_CAPACITY="${WORKER_CACHE_CAPACITY:-550}"
ROUTER_PORT="${ROUTER_PORT:-18080}"
W1_PORT="${W1_PORT:-19001}"
W2_PORT="${W2_PORT:-19002}"
W3_PORT="${W3_PORT:-19003}"
OUT_DIR="docs/benchmarks"

mkdir -p bin "$OUT_DIR"
go build -o bin/router ./cmd/router
go build -o bin/mockworker ./cmd/mockworker
go build -o bin/bench ./cmd/bench

PIDS=()
TMP_CFG=""

cleanup() {
  for pid in "${PIDS[@]:-}"; do
    if kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
    fi
  done
  wait 2>/dev/null || true
  PIDS=()
  if [[ -n "$TMP_CFG" && -f "$TMP_CFG" ]]; then
    rm -f "$TMP_CFG"
    TMP_CFG=""
  fi
}
trap cleanup EXIT INT TERM

wait_for_http() {
  local url="$1"
  for ((i=0; i<40; i++)); do
    if curl -sf "$url" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  echo "ERROR: timed out waiting for $url" >&2
  return 1
}

rm -f "$OUT_DIR/drift.md"
cat > "$OUT_DIR/drift.md" <<EOF
# infermux Closed-Loop Cache-Drift Sync Benchmark

- **Workload:** ${REQUESTS} streaming requests, concurrency ${CONCURRENCY}, ${TENANTS} Zipfian shared prefixes (3–6 KB), \`max_tokens=${MAX_TOKENS}\`, \`seed=${SEED}\`, plus a silent mid-run KV-cache wipe on \`worker-2\` (\`POST /admin/clear-cache\`)
- **Workers:** 3 × \`mockworker\` (\`cache_capacity=${WORKER_CACHE_CAPACITY}\` blocks/worker, \`prefill=120ms/KB\`, \`cached_overhead=15ms\`, \`tpot=12ms\`, \`max_concurrency=4\`)

| Mode | TTFT p50 (ms) | TTFT p95 (ms) | TTFT p99 (ms) | Throughput (req/s) | Mean Prefix Match | Worker Cache Hit % | Drift Events | Pruned Ghost Entries |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
EOF

run_drift_mode() {
  local mode="$1"
  local label="$2"

  echo ""
  echo "==> Running drift benchmark: mode=${mode} (${label})"

  ./bin/mockworker -id worker-1 -addr ":${W1_PORT}" -cache-capacity "${WORKER_CACHE_CAPACITY}" >/dev/null 2>&1 &
  PIDS+=($!)
  ./bin/mockworker -id worker-2 -addr ":${W2_PORT}" -cache-capacity "${WORKER_CACHE_CAPACITY}" >/dev/null 2>&1 &
  PIDS+=($!)
  ./bin/mockworker -id worker-3 -addr ":${W3_PORT}" -cache-capacity "${WORKER_CACHE_CAPACITY}" >/dev/null 2>&1 &
  PIDS+=($!)

  wait_for_http "http://127.0.0.1:${W1_PORT}/healthz"
  wait_for_http "http://127.0.0.1:${W2_PORT}/healthz"
  wait_for_http "http://127.0.0.1:${W3_PORT}/healthz"

  TMP_CFG="$(mktemp /tmp/infermux-drift-XXXXXX.yaml)"
  sed \
    -e "s/listen_addr: \".*\"/listen_addr: \":${ROUTER_PORT}\"/" \
    -e "s/strategy: \".*\"/strategy: \"prefix-aware\"/" \
    -e "s/cache_drift_sync: \".*\"/cache_drift_sync: \"${mode}\"/" \
    -e "s|http://127.0.0.1:9001|http://127.0.0.1:${W1_PORT}|" \
    -e "s|http://127.0.0.1:9002|http://127.0.0.1:${W2_PORT}|" \
    -e "s|http://127.0.0.1:9003|http://127.0.0.1:${W3_PORT}|" \
    configs/local.yaml > "$TMP_CFG"

  ./bin/router -config "$TMP_CFG" >/dev/null 2>&1 &
  PIDS+=($!)
  wait_for_http "http://127.0.0.1:${ROUTER_PORT}/readyz"

  local table_out
  table_out="$(./bin/bench \
    -url "http://127.0.0.1:${ROUTER_PORT}" \
    -worker-stats "http://127.0.0.1:${W1_PORT}/stats,http://127.0.0.1:${W2_PORT}/stats,http://127.0.0.1:${W3_PORT}/stats" \
    -strategy "$label" \
    -requests "$REQUESTS" \
    -concurrency "$CONCURRENCY" \
    -tenants "$TENANTS" \
    -max-tokens "$MAX_TOKENS" \
    -seed "$SEED" \
    -chaos-kill-url "http://127.0.0.1:${W2_PORT}/admin/clear-cache" \
    -out-json "$OUT_DIR/drift-${mode}.json")"

  echo "$table_out"

  local metrics_raw drift_events drift_pruned
  metrics_raw="$(curl -s "http://127.0.0.1:${ROUTER_PORT}/metrics")"
  drift_events="$(echo "$metrics_raw" | awk '/^infermux_cache_drift_events_total\{/{sum += $2} END{printf "%d", sum+0}')"
  drift_pruned="$(echo "$metrics_raw" | awk '/^infermux_cache_drift_pruned_entries_total\{/{sum += $2} END{printf "%d", sum+0}')"

  local p50 p95 p99 rps match hit
  p50="$(echo "$table_out" | tail -n 1 | awk -F'|' '{gsub(/ /,"",$3); print $3}')"
  p95="$(echo "$table_out" | tail -n 1 | awk -F'|' '{gsub(/ /,"",$4); print $4}')"
  p99="$(echo "$table_out" | tail -n 1 | awk -F'|' '{gsub(/ /,"",$5); print $5}')"
  rps="$(echo "$table_out" | tail -n 1 | awk -F'|' '{gsub(/ /,"",$8); print $8}')"
  match="$(echo "$table_out" | tail -n 1 | awk -F'|' '{gsub(/ /,"",$9); print $9}')"
  hit="$(echo "$table_out" | tail -n 1 | awk -F'|' '{gsub(/ /,"",$10); print $10}')"

  echo "| ${label} | ${p50} | ${p95} | ${p99} | ${rps} | ${match} | ${hit} | ${drift_events} | ${drift_pruned} |" >> "$OUT_DIR/drift.md"

  cleanup
  sleep 0.2
}

run_drift_mode "off" "open-loop (off)"
run_drift_mode "blackbox" "closed-loop (blackbox TTFT)"
run_drift_mode "auto" "closed-loop (explicit / auto)"

echo ""
echo "==> Saved cache-drift benchmark to $OUT_DIR/drift.md:"
echo ""
cat "$OUT_DIR/drift.md"
