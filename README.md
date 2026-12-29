# infermux

`infermux` is a prefix-aware LLM router written in Go. It accepts OpenAI-compatible HTTP/SSE requests and sends each prompt to a backend worker that holds the longest matching KV-cache prefix.

It balances active worker load and isolates unhealthy workers. It supports `mockworker`, `llama-server`, and any other OpenAI-compatible inference server.

> **Project scope:** Production LLM serving stacks (such as SGLang Router, vLLM Production Stack, and NVIDIA Dynamo) already use prefix-aware KV-cache routing. `infermux` is an independent Go project built to study the systems trade-offs directly: compressed radix indexing, load-skew limits, pre-first-byte SSE failover, profiling, and reproducible benchmarks.

---

## Problem

LLM inference has two phases:

- **Prefill (compute-heavy):** Reads the full prompt and builds Key-Value (KV) attention tensors. Cost increases with prompt length.
- **Decode (memory-bandwidth bound):** Generates output tokens one at a time.

Chatbots, coding assistants, and RAG pipelines send long shared prefixes (3–6 KB system prompts and chat history). Each request adds a short new message at the end.

Stateless routers (round-robin or least-loaded) spread matching prefixes across random workers. Each worker misses the KV cache and runs a full prefill again. This increases Time-To-First-Token (TTFT).

`infermux` tracks cached prefixes in a concurrent compressed radix tree. It selects a worker by combining prefix overlap with active load.

---

## Architecture

```mermaid
flowchart LR
    C["OpenAI HTTP/SSE Client"] -->|"POST /v1/completions\nPOST /v1/chat/completions"| A["Admission Limiter\n(503 + Retry-After)"]
    A --> P["SSE Proxy\n(Pre-First-Byte Failover)"]
    P -->|"Match(chunks)"| R["Radix Tree\n(RWMutex + LRU + TTL)"]
    P -->|"Select(req, healthy)"| S["Routing Strategy\n(round-robin | least-loaded |\nprefix-aware)"]
    S --> Pool["Worker Pool\n(Health Check + Circuit Breaker)"]
    Pool --> W1["Worker 1\n(KV Cache)"]
    Pool --> W2["Worker 2\n(KV Cache)"]
    Pool --> W3["Worker 3\n(KV Cache)"]
    P -.->|"/metrics, /debug/pprof/, /ui"| Obs["Prometheus, pprof, Demo UI"]
```

---

## Quickstart

### Interactive demo

Start the router with three mock workers and open the live dashboard:

```bash
make demo
# Open http://127.0.0.1:8080/ui
```

The dashboard shows the radix tree, strategy switching, worker scaling, fault injection, and cache-drift events.

### Multi-process local cluster

1. Start three standalone mock workers (`:9001`, `:9002`, `:9003`):
   ```bash
   make run-workers
   ```
2. Start the router (`:8080`):
   ```bash
   ./bin/router -config configs/local.yaml
   ```
3. Check health, readiness, and metrics:
   ```bash
   curl -i http://127.0.0.1:8080/healthz
   curl -i http://127.0.0.1:8080/readyz
   curl -s http://127.0.0.1:8080/metrics | grep infermux_
   ```

### Benchmarks, profiling, and tests

```bash
# Run strategy and chaos benchmarks (round-robin, least-loaded, prefix-aware, chaos)
make bench

# Run open-loop vs. closed-loop cache-drift benchmarks
./scripts/bench_drift.sh

# Record 15s CPU and heap pprof profiles to docs/benchmarks/pprof.md
./scripts/profile_router.sh

# Run all unit and integration tests with the race detector
make race
```

### Real LLM validation (`llama-server`)

`infermux` speaks standard OpenAI HTTP/SSE, so it connects directly to `llama.cpp` servers via [configs/llama_local.yaml](configs/llama_local.yaml).

1. Install `llama.cpp` and download Qwen2.5-0.5B-Instruct Q4_K_M (~490 MB):
   ```bash
   brew install llama.cpp
   mkdir -p models
   curl -fL -o models/qwen2.5-0.5b-instruct-q4_k_m.gguf \
     https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct-GGUF/resolve/main/qwen2.5-0.5b-instruct-q4_k_m.gguf
   ```
2. Run the 2-worker validation benchmark:
   ```bash
   ./scripts/bench_llama.sh
   ```

---

## Design Decisions

### Compressed radix tree

Code: [internal/prefix/radix.go](internal/prefix/radix.go), [internal/prefix/chunker.go](internal/prefix/chunker.go)

- The chunker splits each prompt into 32-byte blocks and hashes each block to a 64-bit `ChunkKey`. Any trailing bytes become the final chunk.
- A full-prompt hash map cannot match partial prefixes. A byte-by-byte trie creates too many nodes and stores raw prompt text in memory.
- Edge compression stores shared chunk sequences on one edge. When paths diverge, the tree splits the edge. When eviction leaves one child and no endpoint, the tree merges the edge again.
- Reference-counted worker metadata on each node lets `Match` walk one path from the root without scanning subtrees.
- **Locking trade-off:** `Match` holds a shared `RLock` and does not update the LRU list. Concurrent reads run in parallel. `Insert` refreshes LRU recency when the router dispatches a request.
- **Microbenchmark:** `224.1 ns/op`, `304 B/op`, `3 allocs/op` on 2 KB prompts across 10,000 indexed prefixes.

### Bounded-load prefix routing

Code: [internal/router/prefix.go](internal/router/prefix.go)

For each eligible healthy worker $w$, the router calculates:

$$\text{score}_w = \alpha \cdot r_w - \beta \cdot \frac{\text{inflight}_w}{\max(1, \text{maxInflight})}$$

- $r_w \in [0, 1]$ is the worker's matched prefix ratio. Defaults are $\alpha = 0.70$ and $\beta = 0.30$.
- **Load-skew limit (`max_load_skew`):** If a worker has more than `minInflight + maxLoadSkew` active requests (default `4`), the router skips that worker. This prevents one popular prefix from overloading a single worker.
- When no worker holds a matching prefix, the router selects the least-loaded worker and breaks ties randomly.

### Pre-first-byte SSE failover

Code: [internal/proxy/failover.go](internal/proxy/failover.go), [internal/proxy/stream.go](internal/proxy/stream.go)

- `DispatchWithRetry` retries connection errors and upstream `5xx` responses on another worker only before the first response byte goes to the client (`firstByteSent == false`).
- After `CopyStream` flushes the first SSE chunk, the router never retries. This prevents spliced or duplicated token streams without buffering full responses.
- The shared `http.Transport` disables response compression (`DisableCompression: true`), and `CopyStream` flushes each SSE chunk immediately via `http.Flusher`.

### Closed-loop cache-drift sync

Code: [internal/prefix/drift.go](internal/prefix/drift.go), [internal/proxy/failover.go](internal/proxy/failover.go)

When a worker evicts a prefix from its KV cache, an open-loop router keeps sending matching requests to that cold worker. `infermux` supports `cache_drift_sync: off | explicit | blackbox | auto`:

- **Explicit mode:** Reads `X-Worker-Cached-Bytes` from the worker response. Flags drift when `predictedRatio - actualRatio >= 0.35`.
- **Black-box mode:** Needs no worker changes. Tracks per-worker EWMA baselines (`warmTTFTMs`, `coldMsPerKB`). Flags drift when a lightly loaded worker (`inflight <= 2`) with a `>= 70%` predicted match shows a cold-prefill TTFT spike.
- **Pruning:** Because the cache uses LRU order, eviction of a prefix at timestamp `cutoff` implies older entries on that worker may also be gone. The router calls `EvictWorkerOlderThan(workerID, cutoff)` and then indexes the newly prefilled prompt.

### Admission control and circuit breakers

Code: [internal/resilience/admission.go](internal/resilience/admission.go), [internal/pool/breaker.go](internal/pool/breaker.go)

- **Admission control:** Two buffered channels and context-aware timers enforce `max_concurrent_requests`, `max_queue_size`, and `queue_timeout` with zero extra goroutines. Excess requests receive `HTTP 503` with `Retry-After: 1`.
- **Circuit breakers:** Each worker moves through `Closed -> Open -> Half-Open -> Closed`. When repeated inference failures open the breaker, the router stops sending traffic to that worker and removes its entries from the radix tree.

---

## Benchmarks

Hardware: Apple Silicon M4 (16 GB unified memory), Go 1.26. Full tables and raw JSON/CSV files are in [docs/benchmarks/](docs/benchmarks/).

In the benchmark CLI, `-tenants` sets the number of shared-prefix workload classes.

### Strategy and chaos comparison

Full results: [docs/benchmarks/results.md](docs/benchmarks/results.md)

- **Workload:** 600 streaming requests, concurrency 24, 12 Zipfian shared prefixes (3–6 KB + history), `max_tokens=16`, `seed=42`.
- **Workers:** 3 × `mockworker` (`cache_capacity=800` blocks, `prefill=120ms/KB`, `cached_overhead=15ms`, `tpot=12ms`, `max_concurrency=4`).

| Strategy | TTFT p50 (ms) | TTFT p99 (ms) | Throughput (req/s) | Worker Cache Hit % | Success % |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `round-robin` | 746.1 | 1848.2 | 24.0 | 54.2% | 100.0% |
| `least-loaded` | 743.4 | 1571.6 | 24.2 | 53.1% | 100.0% |
| **`prefix-aware`** | **483.3** | **1465.1** | **28.8** | **66.9%** | **100.0%** |
| **`prefix-aware (chaos)`** | 761.1 | 1794.2 | 24.0 | 68.4% | **100.0%** |

- `prefix-aware` cut p50 TTFT by **35.2%**, p99 TTFT by **20.7%**, and increased throughput by **20.0%** vs. `round-robin`.
- In `prefix-aware (chaos)`, failing `worker-2` mid-run via `POST /admin/fail` kept a **100.0% success rate** with zero shed requests.

### Real local LLM (`llama-server`, Qwen2.5-0.5B-Instruct)

Full results: [docs/benchmarks/llama_local.md](docs/benchmarks/llama_local.md)

- **Workload:** 40 streaming requests, concurrency 2, 2 shared prefixes (3–6 KB + history), `max_tokens=16`, `seed=42`.
- **Workers:** 2 × `llama-server` (`qwen2.5-0.5b-instruct-q4_k_m.gguf`, `--ctx-size 2048 --parallel 1 --cache-reuse 256`, Metal GPU).

| Strategy | TTFT p50 (ms) | TTFT p99 (ms) | Throughput (req/s) | Mean Prefix Match | Success % |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `round-robin` | 39.0 | 829.5 | 7.5 | 0.00 | 100.0% |
| **`prefix-aware`** | 43.2 | **484.5** | **8.1** | **0.91** | **100.0%** |

- Against unmodified `llama-server`, `prefix-aware` cut p99 TTFT by **41.6%** (`829.5 ms` to `484.5 ms`) and raised throughput by **8.0%**.

### Closed-loop cache-drift sync

Full results: [docs/benchmarks/drift.md](docs/benchmarks/drift.md)

- **Workload:** 400 streaming requests, concurrency 12, 12 Zipfian shared prefixes (3–6 KB), `seed=42`, `550` blocks per worker.
- **Event:** One silent mid-run KV-cache wipe on `worker-2` via `POST /admin/clear-cache`.

| Mode | TTFT p50 (ms) | Throughput (req/s) | Worker Cache Hit % | Drift Events | Pruned Entries |
| :--- | ---: | ---: | ---: | ---: | ---: |
| `open-loop (off)` | 121.1 | 25.3 | 54.0% | 0 | 0 |
| **`closed-loop (blackbox TTFT)`** | **82.7** | **27.6** | **63.2%** | 3 | 38 |
| **`closed-loop (explicit / auto)`** | 110.7 | 27.5 | 62.2% | 103 | 363 |

- Both closed-loop modes raised worker cache hits by **8.2–9.2 percentage points** and throughput by **8.7–9.1%**.
- Black-box TTFT detection cut p50 TTFT by **31.7%** (`121.1 ms` to `82.7 ms`) with 3 prunes.

### Router `pprof` profiling

Full report: [docs/benchmarks/pprof.md](docs/benchmarks/pprof.md) (`./scripts/profile_router.sh`, 15s CPU and heap profile at concurrency 32).

- **Router CPU usage:** `420 ms / 15.03s` (**2.79% of 1 core**), mostly socket syscalls (`runtime.kevent`, `syscall.rawsyscalln`).
- **Heap usage:** Bounding prompt snippet normalization removed `strings.Fields` over full 6 KB prompts. Cumulative allocations dropped by **46.8%** (`277.7 MB` to `147.7 MB`). Live heap stayed at **9.4 MB**.

---

## Repository Layout

```text
infermux/
├── cmd/
│   ├── router/        # HTTP/SSE router entrypoint, /ui demo flag, graceful shutdown
│   ├── mockworker/    # Standalone CLI wrapper around internal/mockworker
│   └── bench/         # Deterministic Zipfian SSE load and chaos generator
├── internal/
│   ├── api/           # OpenAI request/response structs and ExtractPrompt
│   ├── config/        # YAML config loader, defaults, and validation
│   ├── metrics/       # Prometheus registry and infermux_* collectors
│   ├── prefix/        # Concurrent compressed radix tree and cache-drift detector
│   ├── pool/          # Worker pool, health checker, and circuit breaker
│   ├── router/        # round-robin, least-loaded, and prefix-aware strategies
│   ├── resilience/    # Bounded admission limiter and 503 load shedding
│   ├── proxy/         # Pooled SSE proxy, CopyStream, and pre-first-byte failover
│   ├── mockworker/    # Block-level LRU KV-cache simulator and chaos server
│   └── demo/          # Embedded /ui dashboard and /api/demo/* endpoints
├── configs/           # local.yaml (mock cluster) and llama_local.yaml (llama-server)
├── scripts/           # run_benchmarks.sh, bench_drift.sh, bench_llama.sh, profile_router.sh
└── docs/benchmarks/   # Saved benchmark tables (Markdown, CSV, JSON) and pprof.md
```
