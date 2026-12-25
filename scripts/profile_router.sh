#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

PROFILE_SECONDS="${PROFILE_SECONDS:-15}"
ROUTER_PORT="${ROUTER_PORT:-18080}"
W1_PORT="${W1_PORT:-19001}"
W2_PORT="${W2_PORT:-19002}"
W3_PORT="${W3_PORT:-19003}"
OUT_DIR="docs/benchmarks"
CPU_PROF="/tmp/infermux-cpu.pprof"
HEAP_PROF="/tmp/infermux-heap.pprof"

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
  for ((i=0; i<40; i++)); do
    if curl -sf "$url" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.1
  done
  echo "ERROR: timed out waiting for $url" >&2
  return 1
}

echo "==> Starting 3 isolated mock workers (fast latency to stress router CPU/allocs)..."
./bin/mockworker -id worker-1 -addr ":${W1_PORT}" -cache-capacity 800 -prefill-ms-per-kb 4 -cached-overhead-ms 1 -tpot-ms 1 -max-concurrency 32 >/dev/null 2>&1 &
PIDS+=($!)
./bin/mockworker -id worker-2 -addr ":${W2_PORT}" -cache-capacity 800 -prefill-ms-per-kb 4 -cached-overhead-ms 1 -tpot-ms 1 -max-concurrency 32 >/dev/null 2>&1 &
PIDS+=($!)
./bin/mockworker -id worker-3 -addr ":${W3_PORT}" -cache-capacity 800 -prefill-ms-per-kb 4 -cached-overhead-ms 1 -tpot-ms 1 -max-concurrency 32 >/dev/null 2>&1 &
PIDS+=($!)

wait_for_http "http://127.0.0.1:${W1_PORT}/healthz"
wait_for_http "http://127.0.0.1:${W2_PORT}/healthz"
wait_for_http "http://127.0.0.1:${W3_PORT}/healthz"

TMP_CFG="$(mktemp /tmp/infermux-pprof-XXXXXX.yaml)"
sed \
  -e "s/listen_addr: \".*\"/listen_addr: \":${ROUTER_PORT}\"/" \
  -e "s/strategy: \".*\"/strategy: \"prefix-aware\"/" \
  -e "s|http://127.0.0.1:9001|http://127.0.0.1:${W1_PORT}|" \
  -e "s|http://127.0.0.1:9002|http://127.0.0.1:${W2_PORT}|" \
  -e "s|http://127.0.0.1:9003|http://127.0.0.1:${W3_PORT}|" \
  configs/local.yaml > "$TMP_CFG"

./bin/router -config "$TMP_CFG" >/dev/null 2>&1 &
ROUTER_PID=$!
PIDS+=("$ROUTER_PID")
wait_for_http "http://127.0.0.1:${ROUTER_PORT}/readyz"

echo "==> Driving load while capturing ${PROFILE_SECONDS}s CPU profile and heap profile..."
./bin/bench \
  -url "http://127.0.0.1:${ROUTER_PORT}" \
  -strategy "prefix-aware" \
  -requests 4000 \
  -concurrency 32 \
  -tenants 12 \
  -max-tokens 8 \
  -seed 42 >/tmp/infermux-pprof-bench.out 2>&1 &
BENCH_PID=$!
PIDS+=("$BENCH_PID")

sleep 1
curl -sf "http://127.0.0.1:${ROUTER_PORT}/debug/pprof/profile?seconds=${PROFILE_SECONDS}" -o "$CPU_PROF"
curl -sf "http://127.0.0.1:${ROUTER_PORT}/debug/pprof/heap" -o "$HEAP_PROF"

# Wait briefly if bench is still finishing, or stop it cleanly.
if kill -0 "$BENCH_PID" 2>/dev/null; then
  kill "$BENCH_PID" 2>/dev/null || true
fi
wait "$BENCH_PID" 2>/dev/null || true

CPU_TOP="$(go tool pprof -top -nodecount=15 "$CPU_PROF" 2>/dev/null)"
HEAP_ALLOC_TOP="$(go tool pprof -top -alloc_space -nodecount=15 "$HEAP_PROF" 2>/dev/null)"
HEAP_INUSE_TOP="$(go tool pprof -top -inuse_space -nodecount=15 "$HEAP_PROF" 2>/dev/null)"
RADIX_BENCH="$(go test -bench=BenchmarkLongestPrefixMatch -benchmem ./internal/prefix | grep BenchmarkLongestPrefixMatch)"

cat > "$OUT_DIR/pprof.md" <<EOF
# infermux Router Profiling Notes (\`pprof\`)

Captured on Apple Silicon M4 while driving high-rate streaming traffic (\`concurrency=32\`, \`12\` Zipfian tenants, 3–6 KB prompts, \`prefix-aware\` strategy) through \`bin/router\` against 3 separate fast \`mockworker\` processes.

## Radix Tree Routing Microbenchmark

\`\`\`text
${RADIX_BENCH}
\`\`\`

## CPU Profile (${PROFILE_SECONDS}s under load)

\`\`\`text
${CPU_TOP}
\`\`\`

## Heap Profile — Top Cumulative Allocations (\`-alloc_space\`)

\`\`\`text
${HEAP_ALLOC_TOP}
\`\`\`

## Heap Profile — Live In-Use Memory (\`-inuse_space\`)

\`\`\`text
${HEAP_INUSE_TOP}
\`\`\`
EOF

echo "==> Profiling report written to $OUT_DIR/pprof.md"
cat "$OUT_DIR/pprof.md"
