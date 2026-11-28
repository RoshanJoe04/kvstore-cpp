# Benchmarks

Head-to-head comparison of kvserver against redis-server 8.0.5 using a
single load generator (`bench/load_gen`) that speaks both wire protocols, so
client-side costs are identical.

## Environment

| | |
|--|--|
| OS | WSL2 Ubuntu 26.04, kernel 6.6.114.1-microsoft-standard-WSL2 |
| CPU | 16 logical cores |
| Compiler | g++ 15.2.0, Release (`-O3 -DNDEBUG`) |
| Redis | 8.0.5, RDB and AOF disabled (pure in-memory) |
| kvserver config | 8 worker threads, 16 shards |
| Workload | 50k key keyspace, uniform random keys, 64-byte values |

## Methodology

- Every measured operation is a **synchronous request/response round trip** —
  no client-side pipelining — so latencies reflect single-op cost on
  loopback TCP. (Real deployments pipeline; both systems are equally
  penalized here.)
- Warmup prepopulates the full keyspace with pipelined SETs; warmup is not
  measured.
- GET vs SET chosen per-op by the workload ratio; keys drawn uniformly.
- Latency samples for GET and SET are pooled across all client threads;
  percentiles are nearest-rank.
- Throughput = completed ops ÷ wall-clock span between first-thread start
  and last-thread end.
- `fsync=always` is sampled with a reduced op count (24k ops / 10k keys)
  because per-write durability dominates its cost.

Reproduce with: `./scripts/run_bench.sh <build_dir> <out.csv>`

## Results

### 1. Workload matrix — 8 threads, fsync=interval

| workload | server | GET p50 | GET p99 | SET p50 | SET p99 | tps |
|----------|--------|--------:|--------:|--------:|--------:|----:|
| 95% read | kv | 115 µs | 187 µs | 139 µs | 265 µs | 66,732 |
| 95% read | redis | 248 µs | 373 µs | 249 µs | 366 µs | 31,164 |
| 50/50    | kv | 115 µs | 179 µs | 146 µs | 500 µs | 53,236 |
| 50/50    | redis | 248 µs | 376 µs | 248 µs | 379 µs | 31,184 |
| 5% read  | kv | 110 µs | 164 µs | 143 µs | 744 µs | 37,221 |
| 5% read  | redis | 249 µs | 352 µs | 247 µs | 355 µs | 31,413 |

kvserver's p50 latency is roughly half of Redis's on this box, and its
throughput scales from 37k (write-heavy) to 67k (read-heavy) tps while Redis
stays flat near 31k regardless of mix.

### 2. Durability sweep — 8 threads, 50/50

| policy | SET p50 | SET p90 | SET p99 | SET p999 | tps |
|--------|--------:|--------:|--------:|---------:|----:|
| always   | 627 µs | 1,724 µs | 3,395 µs | 5,124 µs | 18,290 |
| interval | 145 µs | 300 µs | 495 µs | 709 µs | 53,650 |
| never    | 146 µs | 306 µs | 504 µs | 702 µs | 53,212 |
| off (no WAL) | 115 µs | 128 µs | 168 µs | 332 µs | 67,825 |

> **Note on the `always` row:** it was measured before the group-commit fix
> in `KvHandler` (the handler used to hold its apply mutex across the
> fdatasync wait, so writes could not share syncs). In a later A/B run of
> the same 50/50 workload on the same machine, the fix raised `always`
> throughput 3.6–3.9× at 8 and 32 clients and cut SET p99 about 4×. That
> session's disk was much slower than this table's (fsync ≈ 1 ms, so ≈900 →
> ≈3,300 ops/s), so re-run `scripts/run_bench.sh` for fresh absolute numbers.

Reading the durability price ladder: turning the WAL off entirely buys ~27%
more write throughput than `interval`; true per-write durability (`always`)
costs ~66%. `interval` ≈ `never` here because group commit + a 10 ms window
hide the fsync under this load's concurrency. The apples-to-apples point
against Redis (no persistence) is the `off` row.

### 3. Concurrency sweep — 50/50, kv fsync=interval

| threads | kv tps | kv GET p50/p99 | redis tps | redis GET p50/p99 |
|--------:|-------:|----------------|----------:|-------------------|
| 1 | 8,807 | 95 / 168 µs | 9,816 | 93 / 162 µs |
| 8 | 53,488 | 115 / 173 µs | 30,996 | 249 / 395 µs |
| 32 | 65,807 | 245 / 1,480 µs | 32,072 | 980 / 1,263 µs |
| 64 | 64,736 | 790 / 2,476 µs | 31,733 | 1,979 / 2,471 µs |
| 128 | 65,205 | 1,775 / 4,047 µs | 31,374 | 4,015 / 4,741 µs |

- At one connection kvserver and Redis are within noise of each other
  (~9k tps) — single-client throughput is dominated by round-trip latency,
  where Redis is extremely well tuned.
- Beyond that they diverge sharply: Redis executes commands effectively
  single-threaded, so its ceiling is ~31k tps no matter how many clients
  push; queueing shows up as latency growth (GET p50 at 128 threads is
  4 ms).
- kvserver converts additional connections into throughput up to its
  saturation point around 32–64 client threads (~65k tps, ~2× Redis), after
  which extra load mostly raises latency rather than throughput — expected
  behavior once the 8 workers plus WAL serialization saturate.

## Threats to validity

- WSL2 storage/networking adds variance between runs (several-fold swings
  in sync latency were observed across sessions); relative comparisons
  within one run are trustworthy, absolute numbers should be re-measured on
  target hardware.
- Loopback TCP flatters both systems identically; real-network results will
  shift absolute latencies up.
- No pipelining in the measured path understates both systems' peak
  throughput; it was chosen to keep percentile semantics honest.
- Redis was not tuned (defaults, persistence disabled); its strength —
  pipelined workloads — is outside this harness's scope by design.
