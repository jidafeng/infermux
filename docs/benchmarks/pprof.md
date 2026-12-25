# infermux Router Profiling Notes (`pprof`)

Captured on Apple Silicon M4 while driving high-rate streaming traffic (`concurrency=32`, `12` Zipfian tenants, 3–6 KB prompts, `prefix-aware` strategy) through `bin/router` against 3 separate fast `mockworker` processes.

## Summary & Profiling Optimization
- **Router CPU overhead:** `420 ms` across `15.03s` (**2.79% of 1 core**), dominated by OS socket I/O (`runtime.kevent` 33.3%, `syscall.rawsyscalln` 31.0%)—prefix matching and scoring did not appear in the top 15 CPU functions.
- **Radix lookup latency:** `224.1 ns/op` (`0.22 µs`), `304 B/op`, `3 allocs/op` on 2 KB prompts across 10,000 indexed prefixes (`< 20 µs` target).
- **Live heap footprint:** `9.4 MB` total in-use memory under load (`~3.1 MB` for the bounded radix tree).
- **Real optimization caught by `pprof`:** The initial heap profile revealed `strings.Fields` + `internal/bytealg.MakeNoZero` accounting for **103.7 MB (37.3%)** of `277.7 MB` total allocations because UI prompt snippet helpers scanned full 4–6 KB prompts. Bounding snippet extraction to fixed prefix/tail windows cut total cumulative allocations by **46.8%** (`277.7 MB → 147.7 MB`) and CPU from `3.59% → 2.79%`.
- **Remaining top allocation site:** `io.ReadAll` (`43.6 MB`, 29.6%) and `encoding/json` (`19.6 MB`, 13.3%) for reading/decoding incoming 3–6 KB OpenAI request payloads.

## Radix Tree Routing Microbenchmark

```text
BenchmarkLongestPrefixMatch-10    	 5336194	       224.1 ns/op	     304 B/op	       3 allocs/op
```

## CPU Profile (15s under load)

```text
File: router
Type: cpu
Time: 2026-12-22 13:40:43 EST
Duration: 15.03s, Total samples = 420ms ( 2.79%)
Showing nodes accounting for 420ms, 100% of 420ms total
Showing top 15 nodes out of 102
      flat  flat%   sum%        cum   cum%
     140ms 33.33% 33.33%      140ms 33.33%  runtime.kevent
     130ms 30.95% 64.29%      130ms 30.95%  syscall.rawsyscalln
      60ms 14.29% 78.57%       60ms 14.29%  runtime.pthread_cond_wait
      30ms  7.14% 85.71%       30ms  7.14%  runtime.pthread_cond_signal
      10ms  2.38% 88.10%       10ms  2.38%  runtime.(*mcache).nextFree
      10ms  2.38% 90.48%       10ms  2.38%  runtime.(*spanScanOwnership).or
      10ms  2.38% 92.86%       10ms  2.38%  runtime.findfunc
      10ms  2.38% 95.24%       10ms  2.38%  runtime.pthread_kill
      10ms  2.38% 97.62%       10ms  2.38%  runtime.typePointers.next
      10ms  2.38%   100%       10ms  2.38%  runtime.usleep
         0     0%   100%       10ms  2.38%  bufio.(*Reader).Peek
         0     0%   100%       10ms  2.38%  bufio.(*Reader).Read
         0     0%   100%       10ms  2.38%  bufio.(*Reader).ReadSlice
         0     0%   100%       20ms  4.76%  bufio.(*Reader).fill
         0     0%   100%      100ms 23.81%  bufio.(*Writer).Flush
```

## Heap Profile — Top Cumulative Allocations (`-alloc_space`)

```text
File: router
Type: alloc_space
Time: 2026-12-22 13:40:58 EST
Showing nodes accounting for 122.53MB, 82.96% of 147.70MB total
Dropped 28 nodes (cum <= 0.74MB)
Showing top 15 nodes out of 91
      flat  flat%   sum%        cum   cum%
   43.64MB 29.55% 29.55%    44.14MB 29.88%  io.ReadAll
   19.60MB 13.27% 42.82%    19.60MB 13.27%  encoding/json/v2.makeString
   15.56MB 10.54% 53.35%    15.56MB 10.54%  infermux/internal/proxy.CopyStream
   12.02MB  8.14% 61.49%    12.02MB  8.14%  infermux/internal/prefix.ChunkPrompt
    5.67MB  3.84% 65.33%     5.67MB  3.84%  net/http.init.func2
    5.51MB  3.73% 69.06%     5.51MB  3.73%  io.copyBuffer
       5MB  3.39% 72.45%        6MB  4.06%  net/textproto.readMIMEHeader
    2.50MB  1.70% 74.14%     2.50MB  1.70%  runtime.mallocgc
    2.50MB  1.69% 75.84%     2.50MB  1.69%  net/http.Header.Clone
    2.01MB  1.36% 77.20%    21.61MB 14.63%  encoding/json/v2.makeStringArshaler.func2
       2MB  1.35% 78.55%        2MB  1.35%  net/textproto.MIMEHeader.Add
       2MB  1.35% 79.91%        5MB  3.39%  net/http.ReadResponse
    1.51MB  1.02% 80.93%     1.51MB  1.02%  infermux/internal/demo.(*Controller).RecordEvent
    1.50MB  1.02% 81.95%        4MB  2.71%  infermux/internal/prefix.(*Tree).InsertWithPreview
    1.50MB  1.02% 82.96%     1.50MB  1.02%  net/textproto.MIMEHeader.Set
```

## Heap Profile — Live In-Use Memory (`-inuse_space`)

```text
File: router
Type: inuse_space
Time: 2026-12-22 13:40:58 EST
Showing nodes accounting for 9401.95kB, 100% of 9401.95kB total
Showing top 15 nodes out of 53
      flat  flat%   sum%        cum   cum%
 2564.05kB 27.27% 27.27%  2564.05kB 27.27%  runtime.mallocgc
 1184.27kB 12.60% 39.87%  1184.27kB 12.60%  runtime/pprof.StartCPUProfile
 1027.06kB 10.92% 50.79%  1027.06kB 10.92%  encoding/json/v2.makeString
 1024.20kB 10.89% 61.68%  3072.34kB 32.68%  infermux/internal/prefix.(*Tree).InsertWithPreview
 1024.12kB 10.89% 72.58%  1024.12kB 10.89%  infermux/internal/prefix.(*Tree).refreshAncestors
  528.17kB  5.62% 78.20%   528.17kB  5.62%  net/http.init.func2
     514kB  5.47% 83.66%      514kB  5.47%  bufio.NewReaderSize
  512.05kB  5.45% 89.11%   512.05kB  5.45%  net/http.(*persistConn).roundTrip
  512.02kB  5.45% 94.55%   512.02kB  5.45%  infermux/internal/prefix.edgePreviewAt
  512.01kB  5.45%   100%  1024.02kB 10.89%  infermux/internal/prefix.(*Tree).insertPath
         0     0%   100%  1027.06kB 10.92%  encoding/json.Unmarshal
         0     0%   100%  1027.06kB 10.92%  encoding/json/v2.Unmarshal
         0     0%   100%  1027.06kB 10.92%  encoding/json/v2.makeStringArshaler.func2
         0     0%   100%  1027.06kB 10.92%  encoding/json/v2.makeStructArshaler.func3
         0     0%   100%  1027.06kB 10.92%  encoding/json/v2.unmarshalDecode
```
