#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

REQUESTS="${REQUESTS:-600}"
CONCURRENCY="${CONCURRENCY:-24}"
TENANTS="${TENANTS:-12}"
SEED="${SEED:-42}"
MAX_TOKENS="${MAX_TOKENS:-16}"
WORKER_CACHE_CAPACITY="${WORKER_CACHE_CAPACITY:-800}"
ROUTER_PORT="${ROUTER_PORT:-18080}"
W1_PORT="${W1_PORT:-19001}"
W2_PORT="${W2_PORT:-19002}"
W3_PORT="${W3_PORT:-19003}"
OUT_DIR="docs/benchmarks"

mkdir -p bin "$OUT_DIR"

echo "==> Building binaries..."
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
  local attempts=40
  for ((i=0; i<attempts; i++)); do
    if curl -sf "$url" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  echo "ERROR: timed out waiting for $url" >&2
  return 1
}

rm -f "$OUT_DIR/results.csv" "$OUT_DIR/results.md"

cat > "$OUT_DIR/results.md" <<EOF
# infermux Strategy Benchmarks

- **Workload:** ${REQUESTS} streaming requests, concurrency ${CONCURRENCY}, ${TENANTS} Zipfian tenants (3–6 KB shared system prompts + multi-turn history), \`max_tokens=${MAX_TOKENS}\`, \`seed=${SEED}\`
- **Workers:** 3 × \`mockworker\` (\`cache_capacity=${WORKER_CACHE_CAPACITY}\`, \`prefill=120ms/KB\`, \`cached_overhead=15ms\`, \`tpot=12ms\`, \`max_concurrency=4\`)

| Strategy | TTFT p50 (ms) | TTFT p95 (ms) | TTFT p99 (ms) | TPOT p50 (ms) | TPOT p95 (ms) | Throughput (req/s) | Mean Prefix Match | Worker Cache Hit % | Success % | 503 Shed |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
EOF

run_scenario() {
  local label="$1"
  local strategy="$2"
  local slug="$3"
  local chaos_url="${4:-}"

  echo ""
  echo "==> Running scenario: ${label} (strategy=${strategy}, seed=${SEED}, requests=${REQUESTS}, concurrency=${CONCURRENCY})"

  ./bin/mockworker -id worker-1 -addr ":${W1_PORT}" -cache-capacity "${WORKER_CACHE_CAPACITY}" >/dev/null 2>&1 &
  PIDS+=($!)
  ./bin/mockworker -id worker-2 -addr ":${W2_PORT}" -cache-capacity "${WORKER_CACHE_CAPACITY}" >/dev/null 2>&1 &
  PIDS+=($!)
  ./bin/mockworker -id worker-3 -addr ":${W3_PORT}" -cache-capacity "${WORKER_CACHE_CAPACITY}" >/dev/null 2>&1 &
  PIDS+=($!)

  wait_for_http "http://127.0.0.1:${W1_PORT}/healthz"
  wait_for_http "http://127.0.0.1:${W2_PORT}/healthz"
  wait_for_http "http://127.0.0.1:${W3_PORT}/healthz"

  TMP_CFG="$(mktemp /tmp/infermux-bench-XXXXXX.yaml)"
  sed \
    -e "s/listen_addr: \".*\"/listen_addr: \":${ROUTER_PORT}\"/" \
    -e "s/strategy: \".*\"/strategy: \"${strategy}\"/" \
    -e "s|http://127.0.0.1:9001|http://127.0.0.1:${W1_PORT}|" \
    -e "s|http://127.0.0.1:9002|http://127.0.0.1:${W2_PORT}|" \
    -e "s|http://127.0.0.1:9003|http://127.0.0.1:${W3_PORT}|" \
    configs/local.yaml > "$TMP_CFG"

  ./bin/router -config "$TMP_CFG" >/dev/null 2>&1 &
  PIDS+=($!)
  wait_for_http "http://127.0.0.1:${ROUTER_PORT}/readyz"

  local bench_args=(
    -url "http://127.0.0.1:${ROUTER_PORT}"
    -worker-stats "http://127.0.0.1:${W1_PORT}/stats,http://127.0.0.1:${W2_PORT}/stats,http://127.0.0.1:${W3_PORT}/stats"
    -strategy "$label"
    -requests "$REQUESTS"
    -concurrency "$CONCURRENCY"
    -tenants "$TENANTS"
    -max-tokens "$MAX_TOKENS"
    -seed "$SEED"
    -out-json "$OUT_DIR/${slug}.json"
    -out-csv "$OUT_DIR/results.csv"
  )
  if [[ -n "$chaos_url" ]]; then
    bench_args+=(-chaos-kill-url "$chaos_url")
  fi

  local table_out
  table_out="$(./bin/bench "${bench_args[@]}")"
  echo "$table_out"
  echo "$table_out" | tail -n 1 >> "$OUT_DIR/results.md"

  cleanup
  sleep 0.2
}

run_scenario "round-robin" "round-robin" "round-robin"
run_scenario "least-loaded" "least-loaded" "least-loaded"
run_scenario "prefix-aware" "prefix-aware" "prefix-aware"
run_scenario "prefix-aware (chaos)" "prefix-aware" "prefix-aware-chaos" "http://127.0.0.1:${W2_PORT}/admin/fail"

echo ""
echo "==> Combined benchmark results saved to $OUT_DIR/results.md and $OUT_DIR/results.csv:"
echo ""
cat "$OUT_DIR/results.md"
