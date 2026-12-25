# infermux Real Model Validation (`llama-server` — Qwen2.5-0.5B-Instruct Q4_K_M)

- **Hardware:** Apple Silicon M4 (Metal GPU, 16 GB unified memory)
- **Workers:** 2 × `llama-server` (`--ctx-size 2048 --parallel 1 --cache-reuse 256`)
- **Workload:** 40 streaming requests, concurrency 2, 2 tenants (3–6 KB shared system prompts + multi-turn history), `max_tokens=16`, `seed=42`

| Strategy | TTFT p50 (ms) | TTFT p95 (ms) | TTFT p99 (ms) | TPOT p50 (ms) | TPOT p95 (ms) | Throughput (req/s) | Mean Prefix Match | Success % | 503 Shed |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| round-robin | 39.0 | 393.8 | 829.5 | 9.2 | 10.9 | 7.5 | 0.00 | 100.0% | 0 |
| prefix-aware | 43.2 | 384.4 | 484.5 | 10.0 | 10.7 | 8.1 | 0.91 | 100.0% | 0 |
