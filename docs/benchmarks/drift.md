# infermux Closed-Loop Cache-Drift Sync Benchmark

- **Workload:** 400 streaming requests, concurrency 12, 12 Zipfian shared prefixes (3–6 KB), `max_tokens=12`, `seed=42`, plus a silent mid-run KV-cache wipe on `worker-2` (`POST /admin/clear-cache`)
- **Workers:** 3 × `mockworker` (`cache_capacity=550` blocks/worker, `prefill=120ms/KB`, `cached_overhead=15ms`, `tpot=12ms`, `max_concurrency=4`)

| Mode | TTFT p50 (ms) | TTFT p95 (ms) | TTFT p99 (ms) | Throughput (req/s) | Mean Prefix Match | Worker Cache Hit % | Drift Events | Pruned Ghost Entries |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| open-loop (off) | 121.1 | 745.3 | 862.0 | 25.3 | 0.93 | 54.0% | 0 | 0 |
| closed-loop (blackbox TTFT) | 82.7 | 745.6 | 1178.7 | 27.6 | 0.92 | 63.2% | 3 | 38 |
| closed-loop (explicit / auto) | 110.7 | 745.0 | 841.4 | 27.5 | 0.88 | 62.2% | 103 | 363 |
