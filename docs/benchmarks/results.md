# infermux Strategy Benchmarks

- **Workload:** 600 streaming requests, concurrency 24, 12 Zipfian tenants (3–6 KB shared system prompts + multi-turn history), `max_tokens=16`, `seed=42`
- **Workers:** 3 × `mockworker` (`cache_capacity=800`, `prefill=120ms/KB`, `cached_overhead=15ms`, `tpot=12ms`, `max_concurrency=4`)

| Strategy | TTFT p50 (ms) | TTFT p95 (ms) | TTFT p99 (ms) | TPOT p50 (ms) | TPOT p95 (ms) | Throughput (req/s) | Mean Prefix Match | Worker Cache Hit % | Success % | 503 Shed |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| round-robin | 746.1 | 1548.9 | 1848.2 | 12.7 | 13.1 | 24.0 | 0.00 | 54.2% | 100.0% | 0 |
| least-loaded | 743.4 | 1426.7 | 1571.6 | 12.8 | 13.0 | 24.2 | 0.00 | 53.1% | 100.0% | 0 |
| prefix-aware | 483.3 | 1259.3 | 1465.1 | 12.7 | 13.0 | 28.8 | 0.93 | 66.9% | 100.0% | 0 |
| prefix-aware (chaos) | 761.1 | 1520.4 | 1794.2 | 12.7 | 13.0 | 24.0 | 0.93 | 68.4% | 100.0% | 0 |
