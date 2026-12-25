#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

MODEL_PATH="${MODEL_PATH:-models/qwen2.5-0.5b-instruct-q4_k_m.gguf}"
REQUESTS="${REQUESTS:-40}"
CONCURRENCY="${CONCURRENCY:-2}"
TENANTS="${TENANTS:-2}"
MAX_TOKENS="${MAX_TOKENS:-16}"
SEED="${SEED:-42}"
ROUTER_PORT="${ROUTER_PORT:-18080}"
W1_PORT="${W1_PORT:-19101}"
W2_PORT="${W2_PORT:-19102}"
OUT_DIR="docs/benchmarks"

if [[ ! -f "$MODEL_PATH" ]]; then
  echo "ERROR: GGUF model not found at $MODEL_PATH" >&2
  exit 1
fi

mkdir -p bin "$OUT_DIR"
go build -o bin/router ./cmd/router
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
  for ((i=0; i<120; i++)); do
    if curl -sf "$url" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.25
  done
  echo "ERROR: timed out waiting for $url" >&2
  return 1
}

rm -f "$OUT_DIR/llama_local.md"
cat > "$OUT_DIR/llama_local.md" <<EOF
# infermux Real Model Validation (\`llama-server\` — Qwen2.5-0.5B-Instruct Q4_K_M)

- **Hardware:** Apple Silicon M4 (Metal GPU, 16 GB unified memory)
- **Workers:** 2 × \`llama-server\` (\`--ctx-size 2048 --parallel 1 --cache-reuse 256\`)
- **Workload:** ${REQUESTS} streaming requests, concurrency ${CONCURRENCY}, ${TENANTS} tenants (3–6 KB shared system prompts + multi-turn history), \`max_tokens=${MAX_TOKENS}\`, \`seed=${SEED}\`

| Strategy | TTFT p50 (ms) | TTFT p95 (ms) | TTFT p99 (ms) | TPOT p50 (ms) | TPOT p95 (ms) | Throughput (req/s) | Mean Prefix Match | Success % | 503 Shed |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
EOF

run_llama_strategy() {
  local strategy="$1"
  echo ""
  echo "==> Starting 2 fresh llama-server workers for strategy=${strategy}..."

  llama-server -m "$MODEL_PATH" --host 127.0.0.1 --port "$W1_PORT" --ctx-size 2048 --parallel 1 --cache-reuse 256 >/tmp/infermux-llama-1.log 2>&1 &
  PIDS+=($!)
  llama-server -m "$MODEL_PATH" --host 127.0.0.1 --port "$W2_PORT" --ctx-size 2048 --parallel 1 --cache-reuse 256 >/tmp/infermux-llama-2.log 2>&1 &
  PIDS+=($!)

  wait_for_http "http://127.0.0.1:${W1_PORT}/health"
  wait_for_http "http://127.0.0.1:${W2_PORT}/health"

  TMP_CFG="$(mktemp /tmp/infermux-llama-XXXXXX.yaml)"
  sed \
    -e "s/listen_addr: \".*\"/listen_addr: \":${ROUTER_PORT}\"/" \
    -e "s/strategy: \".*\"/strategy: \"${strategy}\"/" \
    -e "s|http://127.0.0.1:9001|http://127.0.0.1:${W1_PORT}|" \
    -e "s|http://127.0.0.1:9002|http://127.0.0.1:${W2_PORT}|" \
    configs/llama_local.yaml > "$TMP_CFG"

  ./bin/router -config "$TMP_CFG" >/dev/null 2>&1 &
  PIDS+=($!)
  wait_for_http "http://127.0.0.1:${ROUTER_PORT}/readyz"

  echo "==> Running ${REQUESTS} streaming requests (strategy=${strategy})..."
  local table_out
  table_out="$(./bin/bench \
    -url "http://127.0.0.1:${ROUTER_PORT}" \
    -strategy "$strategy" \
    -requests "$REQUESTS" \
    -concurrency "$CONCURRENCY" \
    -tenants "$TENANTS" \
    -max-tokens "$MAX_TOKENS" \
    -seed "$SEED" \
    -out-json "$OUT_DIR/llama-${strategy}.json")"

  echo "$table_out"
  # Drop the N/A Worker Cache Hit % column (llama-server doesn't expose mockworker /stats) when appending to llama_local.md.
  local row
  row="$(echo "$table_out" | tail -n 1 | awk -F'|' 'BEGIN{OFS="|"} {print $1,$2,$3,$4,$5,$6,$7,$8,$9,$11,$12,$13}')"
  echo "$row" >> "$OUT_DIR/llama_local.md"

  cleanup
  sleep 0.5
}

run_llama_strategy "round-robin"
run_llama_strategy "prefix-aware"

echo ""
echo "==> Saved real llama-server benchmark to $OUT_DIR/llama_local.md:"
echo ""
cat "$OUT_DIR/llama_local.md"
