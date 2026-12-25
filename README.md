# infermux

`infermux` is a prefix-aware, OpenAI-compatible HTTP/SSE LLM serving router written in Go. It sits in front of a pool of LLM workers (`mockworker`, `llama-server`, or any OpenAI-compatible inference server) and routes each prompt to a worker that already holds the longest cached KV prefix—while balancing active worker load and isolating unhealthy backends.

> **Project scope:** Prefix-aware KV-cache routing is an established pattern in production LLM serving stacks (such as SGLang Router, vLLM Production Stack, and NVIDIA Dynamo). `infermux` is an independent from-scratch Go implementation built to explore the systems trade-offs firsthand—compressed radix indexing, load-skew protection, pre-first-byte SSE failover, profiling, and reproducible benchmarking.

---

## Problem Statement

LLM inference splits into two asymmetric phases:
1. **Prefill (compute-heavy, scales with prompt length):** Processing the entire system prompt and conversation history to build Key-Value (KV) attention tensors.
2. **Decode (memory-bandwidth bound):** Generating output tokens one by one.

Real LLM workloads (chatbots, coding assistants, RAG pipelines) repeatedly send long shared prompt prefixes (3–6 KB+ system instructions and prior turns) with only a short new user message at the end. Stateless load balancers like **Round-Robin** or **Least-Loaded** spray identical prefixes across different workers, thrashing each worker's bounded KV cache and forcing redundant full prefills that spike **Time-To-First-Token (TTFT)**.

`infermux` tracks cached prompt prefixes in a bounded, concurrent **compressed radix tree** and scores healthy workers by combining prefix overlap with normalized active load—preventing both KV-cache thrashing and hot-spot worker overload.

---

## Architecture

```mermaid
flowchart LR
    C["OpenAI HTTP/SSE Client"] -->|"POST /v1/completions\nPOST /v1/chat/completions"| A["Admission Limiter\n(Bounded Concurrency + Queue\n503 + Retry-After)"]
    A --> P["Streaming SSE Proxy\n(Pooled Transport,\nDisableCompression,\nPre-First-Byte Failover)"]
    P -->|"Match(chunks)"| R["Concurrent Compressed\nRadix Tree\n(RWMutex + LRU + TTL)"]
    P -->|"Select(req, healthy)"| S["Routing Engine\n(round-robin | least-loaded |\nprefix-aware + max_load_skew)"]
    S --> Pool["Worker Pool\n(Active /healthz Prober +\nPer-Worker Circuit Breaker)"]
    Pool --> W1["Worker 1\n(KV Cache)"]
    Pool --> W2["Worker 2\n(KV Cache)"]
    Pool --> W3["Worker 3\n(KV Cache)"]
    P -.->|"/metrics, /debug/pprof/, /ui"| Obs["Prometheus, pprof & Live Demo UI"]
```

---

## Key Design Decisions & Trade-Offs

- **Compressed Radix Tree vs. Flat Map / Plain Trie ([internal/prefix/radix.go](internal/prefix/radix.go)):**
  - Prompts are split into deterministic 32-byte chunks hashed into 64-bit `ChunkKey` values ([chunker.go](internal/prefix/chunker.go)). A flat hash map of full prompts cannot match partial shared prefixes when user endings differ, while an uncompressed byte trie allocates thousands of nodes per prompt. Edge compression collapses non-branching chains into single edges and re-compresses on eviction, achieving **`224 ns/op` (`304 B/op`, `3 allocs/op`)** on 2 KB prompts across 10,000 indexed prefixes.
  - **Locking trade-off (`sync.RWMutex`):** `Match` runs under a shared `RLock` without mutating the LRU list so concurrent lookups scale without lock contention; active prefixes still stay hot because `Insert` refreshes LRU recency whenever a request is dispatched.
  - **Bounded memory:** Reference-counted worker metadata on each node ensures LRU eviction (`prefix_max_entries`) and `EvictWorker` cleanly prune empty leaves and merge single-child internal nodes.

- **Prefix Affinity vs. Hot-Spot Guard ([internal/router/prefix.go](internal/router/prefix.go)):**
  - Eligible healthy workers are scored via:
    $$\text{score}_w = \alpha \cdot r_w - \beta \cdot \frac{\text{inflight}_w}{\max(1, \text{maxInflight})}$$
    where $r_w \in [0, 1]$ is the worker's matched prefix chunk ratio (default $\alpha = 0.70, \beta = 0.30$).
  - Any worker whose active load exceeds `minInflight + max_load_skew` (default `4`) is excluded outright, spilling hot-tenant bursts to secondary warm or idle workers instead of creating a queue hot spot. Cold cache falls back cleanly to least-loaded with random tie-breaking.

- **Pre-First-Byte Retry Invariant ([internal/proxy/failover.go](internal/proxy/failover.go), [stream.go](internal/proxy/stream.go)):**
  - `DispatchWithRetry` retries connection failures and upstream `5xx` responses on alternative workers *only* before any response headers or SSE bytes are written to the client (`firstByteSent == false`).
  - Once `CopyStream` flushes the first SSE chunk (using `http.Flusher` and `DisableCompression: true` on the shared `http.Transport`), mid-stream TCP drops **never** retry—avoiding corrupted/duplicated token streams without buffering full responses in memory.

- **Closed-Loop Cache-Drift Sync ([internal/prefix/drift.go](internal/prefix/drift.go), [internal/proxy/failover.go](internal/proxy/failover.go)):**
  - Open-loop prefix routers suffer **router–worker cache drift**: once a worker's bounded LRU cache silently evicts a prefix, the router keeps misrouting traffic there expecting a warm hit.
  - `infermux` closes the loop in two modes (`cache_drift_sync: off | explicit | blackbox | auto`):
    - **Explicit:** Reads `X-Worker-Cached-Bytes` when reported by a worker and flags drift whenever `predictedRatio - actualRatio >= 0.35`.
    - **Black-box TTFT anomaly detection (zero worker changes):** Maintains per-worker online EWMA baselines (`warmTTFTMs`, `coldMsPerKB`) and flags silent eviction when a lightly loaded worker (`inflight <= 2`) predicted `>= 70%` warm suffers a cold-prefill TTFT spike.
  - Exploiting **LRU monotonicity**, detecting that a prefix with timestamp `cutoff` was evicted on worker $w$ triggers `prefix.Tree.EvictWorkerOlderThan(w, cutoff)`—pruning all older stale ghost entries on $w$ in one sweep before re-indexing the newly prefilled prompt.

- **Bounded Admission Control & Circuit Breakers ([internal/resilience/admission.go](internal/resilience/admission.go), [internal/pool/breaker.go](internal/pool/breaker.go)):**
  - Active concurrency (`max_concurrent_requests`) and wait queue depth (`max_queue_size`, `queue_timeout`) are enforced with two buffered Go channels and context-aware timers (zero extra goroutines), shedding excess load with `HTTP 503` + `Retry-After: 1`.
  - Per-worker circuit breakers (`Closed → Open → Half-Open → Closed`) isolate workers that pass `/healthz` but fail inference requests, automatically evicting the broken worker from the radix tree on `Open`.

---

## Benchmarks (Apple M4, Go 1.26)

All metrics below come directly from saved command outputs under [docs/benchmarks/](docs/benchmarks/).

### Strategy & Chaos Comparison ([docs/benchmarks/results.md](docs/benchmarks/results.md))
- **Workload:** `600` streaming requests, `concurrency=24`, `12` Zipfian tenants (3–6 KB shared system prompts + multi-turn history), `max_tokens=16`, `seed=42`.
- **Cluster:** 3 × `mockworker` (`cache_capacity=800` 32-byte blocks/worker, `prefill=120ms/KB`, `cached_overhead=15ms`, `tpot=12ms`, `max_concurrency=4`).

| Strategy | TTFT p50 (ms) | TTFT p95 (ms) | TTFT p99 (ms) | TPOT p50 (ms) | TPOT p95 (ms) | Throughput (req/s) | Mean Prefix Match | Worker Cache Hit % | Success % | 503 Shed |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `round-robin` | 746.1 | 1548.9 | 1848.2 | 12.7 | 13.1 | 24.0 | 0.00 | 54.2% | 100.0% | 0 |
| `least-loaded` | 743.4 | 1426.7 | 1571.6 | 12.8 | 13.0 | 24.2 | 0.00 | 53.1% | 100.0% | 0 |
| **`prefix-aware`** | **483.3** | **1259.3** | **1465.1** | **12.7** | **13.0** | **28.8** | **0.93** | **66.9%** | **100.0%** | **0** |
| **`prefix-aware (chaos)`** | 761.1 | 1520.4 | 1794.2 | 12.7 | 13.0 | 24.0 | 0.93 | 68.4% | **100.0%** | 0 |

- **`prefix-aware` vs. `round-robin`:** **35.2% lower p50 TTFT**, **18.7% lower p95 TTFT**, **20.7% lower p99 TTFT**, **+20.0% throughput**, and **+12.7 pp higher worker KV cache hit rate**.
- **Chaos resilience (`prefix-aware (chaos)`):** Failing `worker-2` halfway through the 600-request run via `POST /admin/fail` kept **100.0% success rate** (0 failed or shed requests) while matching 3-worker `round-robin` throughput on 2 surviving workers.

### Real Local LLM Validation (`llama-server` — Qwen2.5-0.5B-Instruct) ([docs/benchmarks/llama_local.md](docs/benchmarks/llama_local.md))
- **Hardware & Workers:** Apple Silicon M4 (Metal GPU, 16 GB), 2 × `llama-server` (`qwen2.5-0.5b-instruct-q4_k_m.gguf`, `--ctx-size 2048 --parallel 1 --cache-reuse 256`).
- **Workload:** `40` streaming requests, `concurrency=2`, `2` tenants (3–6 KB shared system prompts + multi-turn history), `max_tokens=16`, `seed=42`.

| Strategy | TTFT p50 (ms) | TTFT p95 (ms) | TTFT p99 (ms) | TPOT p50 (ms) | TPOT p95 (ms) | Throughput (req/s) | Mean Prefix Match | Success % | 503 Shed |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `round-robin` | 39.0 | 393.8 | 829.5 | 9.2 | 10.9 | 7.5 | 0.00 | 100.0% | 0 |
| **`prefix-aware`** | 43.2 | **384.4** | **484.5** | 10.0 | 10.7 | **8.1** | **0.91** | **100.0%** | **0** |

- **Real neural-network validation:** 100% streaming SSE success against unmodified `llama-server`, cutting **p99 TTFT by 41.6%** (`829.5 ms → 484.5 ms`) and lifting throughput by **+8.0%** (`7.5 → 8.1 req/s`) via real Metal KV-cache reuse.

### Closed-Loop Cache-Drift Sync ([docs/benchmarks/drift.md](docs/benchmarks/drift.md))
- **Scenario:** `400` streaming requests, `concurrency=12`, `12` Zipfian prefixes (3–6 KB), `seed=42`, tight per-worker cache capacity (`550` blocks/worker) + a silent mid-run KV-cache wipe on `worker-2` (`POST /admin/clear-cache`).

| Mode | TTFT p50 (ms) | TTFT p95 (ms) | TTFT p99 (ms) | Throughput (req/s) | Mean Prefix Match | Worker Cache Hit % | Drift Events | Pruned Ghost Entries |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `open-loop (off)` | 121.1 | 745.3 | 862.0 | 25.3 | 0.93 | 54.0% | 0 | 0 |
| **`closed-loop (blackbox TTFT)`** | **82.7** | 745.6 | 1178.7 | **27.6** | 0.92 | **63.2%** | 3 | 38 |
| **`closed-loop (explicit / auto)`** | 110.7 | **745.0** | **841.4** | 27.5 | 0.88 | 62.2% | 103 | 363 |

- **Closed-loop vs. open-loop:** Both closed-loop modes raised **Worker Cache Hit % by +8.2 to +9.2 pp** (`54.0% → 62.2% / 63.2%`) and lifted throughput by **+8.7% to +9.1%**, with zero-cooperation black-box TTFT detection cutting **p50 TTFT by 31.7%** (`121.1 ms → 82.7 ms`) via only 3 surgical LRU-monotonic prunes.

### Router `pprof` Profiling ([docs/benchmarks/pprof.md](docs/benchmarks/pprof.md))
Captured via `./scripts/profile_router.sh` (`15s` CPU + heap profile under `concurrency=32` streaming load):
- **Radix microbenchmark:** `224.1 ns/op`, `304 B/op`, `3 allocs/op` (`BenchmarkLongestPrefixMatch-10`).
- **Router CPU overhead:** `420 ms / 15.03s` (**2.79% of 1 core**), dominated by socket syscalls (`runtime.kevent`, `syscall.rawsyscalln`).
- **Heap optimization found via `pprof`:** Bounding prompt snippet normalization eliminated `strings.Fields` over full 6 KB prompts, cutting cumulative allocations by **46.8%** (`277.7 MB → 147.7 MB`); live in-use heap under load stays at **9.4 MB**.

---

## Quickstart

### 1. Interactive Visual Demo (One Command)
Spins up the router + 3 local mock workers and serves an embedded `/ui` dashboard with live strategy switching, dynamic worker add/remove, chaos injection (`Fail Health` / `Inject 500s`), and a real-time compressed Radix Tree visualizer:
```bash
make demo
# Open http://127.0.0.1:8080/ui
```

### 2. Multi-Process Local Cluster
```bash
# Terminal 1: start 3 standalone mock workers (:9001, :9002, :9003)
make run-workers

# Terminal 2: start the router (:8080)
./bin/router -config configs/local.yaml

# Terminal 3: inspect health, readiness, and Prometheus metrics
curl -i http://127.0.0.1:8080/healthz
curl -i http://127.0.0.1:8080/readyz
curl -s http://127.0.0.1:8080/metrics | grep infermux_
```

### 3. Reproducible Benchmarks & Profiling
```bash
# Run all 4 benchmark scenarios (round-robin, least-loaded, prefix-aware, chaos)
make bench

# Run open-loop vs. closed-loop cache-drift sync benchmark
./scripts/bench_drift.sh

# Capture 15s CPU & heap pprof profiles into docs/benchmarks/pprof.md
./scripts/profile_router.sh

# Run full unit & integration test suite with Go race detector
make race
```

### 4. Real Local LLM Validation (`llama-server` on Apple Silicon)
Because `infermux` speaks standard OpenAI HTTP/SSE, you can point it directly at real `llama.cpp` servers using [configs/llama_local.yaml](configs/llama_local.yaml):
```bash
# 1. Install llama.cpp and download Qwen2.5-0.5B-Instruct Q4_K_M (~490 MB)
brew install llama.cpp
mkdir -p models
curl -fL -o models/qwen2.5-0.5b-instruct-q4_k_m.gguf \
  https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct-GGUF/resolve/main/qwen2.5-0.5b-instruct-q4_k_m.gguf

# 2. Run the automated 2-worker round-robin vs. prefix-aware validation benchmark
./scripts/bench_llama.sh
```

---

## Repository Layout

```text
infermux/
├── cmd/
│   ├── router/        # HTTP/SSE router entrypoint, /ui demo flag, graceful shutdown
│   ├── mockworker/    # Standalone CLI wrapper around internal/mockworker
│   └── bench/         # Deterministic Zipfian multi-tenant SSE load & chaos generator
├── internal/
│   ├── api/           # OpenAI request/response structs & deterministic ExtractPrompt
│   ├── config/        # YAML config loader, defaults, and strict validation
│   ├── metrics/       # Isolated Prometheus registry & infermux_* collectors
│   ├── prefix/        # Concurrent compressed radix tree (RWMutex + LRU + TTL)
│   ├── pool/          # Worker pool, active /healthz prober, per-worker circuit breaker
│   ├── router/        # round-robin, least-loaded, and prefix-aware strategies
│   ├── resilience/    # Bounded admission control limiter & 503 load shedding
│   ├── proxy/         # Pooled SSE proxy, CopyStream, and pre-first-byte failover
│   ├── mockworker/    # Block-level LRU KV-cache simulator & chaos HTTP/SSE server
│   └── demo/          # Embedded /ui dashboard & live /api/demo/* control plane
├── configs/           # local.yaml (mock cluster) & llama_local.yaml (llama-server)
├── scripts/           # run_benchmarks.sh, profile_router.sh, bench_llama.sh
└── docs/benchmarks/   # Captured benchmark tables (results.md/csv/json) & pprof.md
```
