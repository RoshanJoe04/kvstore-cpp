# kvstore — a multithreaded in-memory key-value store in C++17

A production-style, Redis-comparable in-memory KV store for Linux built from
scratch: raw `epoll` networking (no boost::asio/libuv), a custom binary wire
protocol, a sharded concurrent hash table, and a write-ahead log with three
durability policies — benchmarked head-to-head against redis-server.

![C++17](https://img.shields.io/badge/C%2B%2B-17-blue) ![Linux](https://img.shields.io/badge/platform-Linux-lightgrey) ![CMake](https://img.shields.io/badge/build-CMake-green)

## Results at a glance

Measured against redis-server 8.0.5 (RDB/AOF off) with the same load generator,
8 worker threads, 64-byte values, synchronous round trips on loopback
([full methodology](docs/BENCHMARKS.md)):

| workload | kvstore | Redis | GET p50 (kvstore vs Redis) |
|----------|--------:|------:|---------------------------:|
| 95% reads | 66,732 ops/s | 31,164 ops/s | 115 µs vs 248 µs |
| 50/50 | 53,236 ops/s | 31,184 ops/s | 115 µs vs 248 µs |
| 5% reads | 37,221 ops/s | 31,413 ops/s | 110 µs vs 249 µs |

Crash safety: 26 randomized SIGKILL/restart cycles confirm that every
acknowledged write survives under `fsync=always`.

## Features

- **Storage** — `ShardedMap`: N independent shards, each guarded by a
  `std::shared_mutex`; GETs take shared locks (fully parallel), SET/DEL take
  exclusive locks. Keys are routed with FNV-1a 64-bit.
- **Networking** — one dedicated acceptor thread hands connections
  round-robin to worker threads; each worker owns an epoll set in
  edge-triggered mode, drains sockets to EAGAIN, executes requests inline,
  and flushes responses immediately (EPOLLOUT only on partial writes).
- **Protocol** — 15-byte request header (`magic|version|opcode|flags|
  key_len|value_len`, big-endian), length-prefixed payloads, incremental
  stream parser that validates all fields *before* allocating payload
  buffers. See [docs/PROTOCOL.md](docs/PROTOCOL.md).
- **Durability** — write-ahead log with CRC32 per record and length-prefixed
  framing; log-before-apply ordering; single flusher thread providing group
  commit; policies `always` / `interval` / `never`; torn-tail truncation and
  replay on startup. Verified by a randomized SIGKILL/restart harness.
- **Opcodes** — GET, SET, DEL, PING, STATS, QUIT.

## Repository layout

```
src/
  common/fsync_policy.h   durability policy enum shared by config and WAL
  protocol/               wire format encode/decode + stream parser
  storage/                FNV-1a + sharded hash map
  wal/                    CRC32, WAL writer (group commit), replay
  net/                    event loop, worker, server, socket utils
  server/                 CLI config, request handler, stats, main
bench/load_gen.cpp        unified load generator (kv + RESP protocols)
tests/
  unit/                   Catch2 units: storage, protocol, WAL
  integration/            raw-socket server tests, crash-recovery harness
  fuzz_test.cpp           adversarial parser fuzzer (byte-exact checking)
  stress_test.cpp         multi-threaded storage stress
scripts/configure_all.sh  configure debug/release/asan/tsan build dirs
scripts/run_bench.sh      full benchmark matrix -> bench/results/bench.csv
docs/                     PROTOCOL.md, DESIGN.md, BENCHMARKS.md
```

## Building

Requires Linux, CMake ≥ 3.20, GCC or Clang with C++17, Ninja (optional).

```bash
cmake -S . -B build/release -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build/release
```

Sanitizer builds use a cache variable (ASan+UBSan and TSan cannot be mixed):

```bash
cmake -S . -B build/asan -G Ninja -DCMAKE_BUILD_TYPE=Debug -DKV_SANITIZE=address
cmake -S . -B build/tsan -G Ninja -DCMAKE_BUILD_TYPE=Debug -DKV_SANITIZE=thread
```

Warnings are errors: `-Wall -Wextra -Wpedantic -Werror` everywhere.

## Running the server

```bash
./build/release/kvserver --port 7379 --bind 127.0.0.1 --threads 8 \
    --wal-path wal.log --fsync interval --fsync-interval-ms 10
```

| flag | default | meaning |
|------|---------|---------|
| `--port` | 7379 | TCP listen port |
| `--bind` | 127.0.0.1 | IPv4 address to bind |
| `--threads` | hardware concurrency | worker threads |
| `--shards` | 2 × threads | hash-map shards |
| `--wal-path` | wal.log | WAL file location |
| `--no-wal` | off | disable persistence entirely |
| `--fsync` | interval | `always` / `interval` / `never` |
| `--fsync-interval-ms` | 10 | interval-policy sync period |
| `--max-key-len` | 1 MiB | reject larger keys at parse time |
| `--max-value-len` | 16 MiB | reject larger values at parse time |

SIGINT/SIGTERM shut down cleanly (final WAL flush, all connections closed).

## Tests

```bash
cd build/release && ctest          # unit, stress, fuzz, server, recovery
```

- `unit` — storage semantics/distribution, protocol round-trips and malformed
  frames, WAL records/torn tails/corruption/concurrency.
- `stress` — shared-key multithreaded churn (runs under TSan in CI configs).
- `fuzz` — millions of adversarial inputs through the frame parser with
  byte-exact re-encode verification.
- `server` — raw-socket integration tests against the full network stack.
- `recovery` — 26 randomized SIGKILL/restart cycles verifying the durability
  contract (acked writes survive under `fsync=always`; logs are always an
  exact, hole-free prefix).

## Benchmarks

```bash
redis-server --port 6379 &                # if not installed as a service
./scripts/run_bench.sh ./build/release    # writes bench/results/bench.csv
```

The load generator measures synchronous request/response round trips for
GET and SET separately, reports nearest-rank p50/p90/p99/p999, and runs the
same workload against redis-server (RDB/AOF disabled) for comparison.
Results and analysis: [docs/BENCHMARKS.md](docs/BENCHMARKS.md).

## Documentation

- [docs/PROTOCOL.md](docs/PROTOCOL.md) — wire format specification
- [docs/DESIGN.md](docs/DESIGN.md) — architecture decisions and the
  alternatives that were rejected
- [docs/BENCHMARKS.md](docs/BENCHMARKS.md) — methodology and measured results
