# Comprehensive Interview Preparation Guide: `kvstore` (C++17)

This document is a complete, production-grade technical interview dossier for the **`kvstore`** project. It covers high-level architecture, low-level systems engineering details, concurrency models, the custom binary wire protocol, write-ahead logging (WAL), benchmarking analysis against Redis, testing methodology, and tailored interview questions specifically relevant for systems and automotive/embedded roles (such as **Sedemac Mechatronics**).

---

## Table of Contents
1. [The 60-Second Elevator Pitch](#1-the-60-second-elevator-pitch)
2. [High-Level Architecture & Data Flow](#2-high-level-architecture--data-flow)
3. [Deep Dive: Subsystem 1 — Storage (`ShardedMap`)](#3-deep-dive-subsystem-1--storage-shardedmap)
4. [Deep Dive: Subsystem 2 — Networking & Event Loop (`epoll`)](#4-deep-dive-subsystem-2--networking--event-loop-epoll)
5. [Deep Dive: Subsystem 3 — Custom Binary Wire Protocol](#5-deep-dive-subsystem-3--custom-binary-wire-protocol)
6. [Deep Dive: Subsystem 4 — Durability, WAL & Group Commit](#6-deep-dive-subsystem-4--durability-wal--group-commit)
7. [Comprehensive Concurrency & Synchronization Matrix](#7-comprehensive-concurrency--synchronization-matrix)
8. [Head-to-Head Benchmarks vs. Redis 8.0.5](#8-head-to-head-benchmarks-vs-redis-805)
9. [Testing, Fuzzing & Real Debugging Stories](#9-testing-fuzzing--real-debugging-stories)
10. [The Sedemac Engineering Perspective (Embedded & Automotive Systems)](#10-the-sedemac-engineering-perspective-embedded--automotive-systems)
11. [Top 15 Technical Interview Questions & Battle-Tested Answers](#11-top-15-technical-interview-questions--battle-tested-answers)
12. [Last-Minute 5-Minute Review Checklist](#12-last-minute-5-minute-review-checklist)

---

## 1. The 60-Second Elevator Pitch

> *"I designed and built **kvstore**, a high-performance, multithreaded in-memory key-value store in C++17 for Linux. Rather than using high-level frameworks like Boost.Asio or libuv, I implemented the entire networking stack from scratch using **raw Linux `epoll` in edge-triggered mode (`EPOLLET`)** with an acceptor-worker thread architecture.
> 
> For storage, it uses a **sharded concurrent hash map** guarded by reader-writer locks (`std::shared_mutex`), providing lockless concurrent reads and disjoint shard writes. For durability, it features an append-only **Write-Ahead Log (WAL)** with CRC32 integrity verification, torn-write truncation, and a background flusher implementing **group commit** across three durability modes (`always`, `interval`, `never`).
> 
> When benchmarked head-to-head against `redis-server` using an identical synchronous load generator, kvstore scaled to **~67,000 ops/sec** (approx. 2× Redis's single-threaded ceiling of ~31,000 ops/sec) under multi-client concurrency, while delivering roughly **half the p50 latency (~115 µs vs ~248 µs)**."*

---

## 2. High-Level Architecture & Data Flow

```
                           [ Client Connections ]
                                     │
                                     ▼
                        ┌────────────────────────┐
                        │ Acceptor Thread (poll)  │
                        └───────────┬────────────┘
                                    │ round-robin via eventfd
                     ┌──────────────┴──────────────┐
                     ▼                             ▼
            ┌────────────────┐            ┌────────────────┐
            │ Worker Thread  │            │ Worker Thread  │
            │  (epoll ET)    │            │  (epoll ET)    │
            │  FrameParser   │            │  FrameParser   │
            └───────┬────────┘            └───────┬────────┘
                    │                             │
                    │        handle()             │
                    └──────────────┬──────────────┘
                                   │
                   ┌───────────────┴───────────────┐
                   ▼                               ▼
           ┌───────────────┐               ┌───────────────┐
           │   KvHandler   │               │   KvHandler   │
           │ (enq + ticket)│               │ (enq + ticket)│
           └───────┬───────┘               └───────┬───────┘
                   │                               │
           ┌───────┴───────┐               ┌───────┴───────┐
           ▼               ▼               ▼               ▼
     ┌───────────┐   ┌───────────┐   ┌───────────┐   ┌───────────┐
     │  Shard 0  │   │  Shard 1  │   │  Shard …  │   │ Shard N-1 │
     │shared_mtx │   │shared_mtx │   │shared_mtx │   │shared_mtx │
     └───────────┘   └───────────┘   └───────────┘   └───────────┘
                           ▲
                           │ writes (log-before-apply)
                     ┌─────┴─────┐
                     │    WAL    │──► Background Flusher Thread
                     │  Writer   │    (Batch write_all + fdatasync)
                     └───────────┘
```

### End-to-End Request Flow:
1. **Connection:** Client connects to the TCP listen port. The dedicated **Acceptor Thread** accepts via `accept4(SOCK_NONBLOCK | SOCK_CLOEXEC)`, configures `TCP_NODELAY`, and pushes the file descriptor to a Worker thread's pending queue, waking it via an `eventfd`.
2. **Event Loop:** The assigned **Worker Thread** owns that connection for life. When data arrives, the worker's edge-triggered `epoll_wait` fires.
3. **Ingestion & Parsing:** The worker executes `do_read()`, reading in a 64 KiB stack buffer loop until `EAGAIN`. Bytes are fed into `FrameParser`.
4. **Frame Extraction:** `FrameParser::next()` performs validation and returns a zero-copy `Request` whose key and value are `std::string_view` references into the read buffer.
5. **Execution (`KvHandler`):**
   * **`GET`**: Hashes key with FNV-1a 64-bit $\to$ routes to shard $\to$ acquires `std::shared_lock` $\to$ reads value $\to$ encodes response into output buffer.
   * **`SET` / `DEL`**: Briefly takes `apply_mtx_` to enqueue the WAL record and grab a ticket $\to$ releases it $\to$ waits for durability with **no handler lock held** (`wait_durable`: instant for `interval`/`never`, after the batch's `fdatasync` for `always`) $\to$ waits for its ticket's turn $\to$ acquires shard `std::unique_lock` $\to$ mutates shard $\to$ encodes response.
6. **Delivery:** The worker immediately flushes the output buffer to the client socket via `send(MSG_NOSIGNAL)`. If kernel buffers fill (`EAGAIN`), it arms `EPOLLOUT` until writable.

---

## 3. Deep Dive: Subsystem 1 — Storage (`ShardedMap`)

* **Source Files:** `src/storage/sharded_map.h`, `src/storage/sharded_map.cpp`

### Design & Data Structure:
```cpp
struct Shard {
  mutable std::shared_mutex mtx;
  std::unordered_map<std::string, std::string> map;
};
std::vector<Shard> shards_;
```

### Key Engineering Decisions:
1. **Reader-Writer Locking (`std::shared_mutex`):**
   * **`GET`** uses `std::shared_lock<std::shared_mutex>`. Readers in the same shard never block each other. Shared locks are fully recursive and concurrent.
   * **`SET` / `DEL`** uses `std::unique_lock<std::shared_mutex>`. Writes exclusively lock only that specific shard. Writes to different shards execute simultaneously with zero contention.
   * **No global lock exists on any fast path.**
2. **Key Routing with FNV-1a 64-Bit:**
   ```cpp
   uint64_t fnv1a64(std::string_view key) noexcept {
     constexpr uint64_t kOffset = 14695981039346656037ULL;
     constexpr uint64_t kPrime = 1099511628211ULL;
     uint64_t h = kOffset;
     for (unsigned char c : key) {
       h ^= c;
       h *= kPrime;
     }
     return h;
   }
   ```
   * **Why not `std::hash<std::string>`?** Standard library implementations of `std::hash` differ across compilers, platforms, and libstdc++ versions. FNV-1a is predictable, portable, exhibits solid avalanche properties, and is verified by unit tests (no shard exceeds $3\times$ the mean over 100,000 random keys).
3. **Why not lock-free hash tables?**
   * Lock-free structures (hazard pointers, epoch reclamation) dramatically increase code complexity and maintenance overhead for zero observable gain at this scale. Per-shard reader-writer locks deliver near-linear scaling without lock-free complexity.

---

## 4. Deep Dive: Subsystem 2 — Networking & Event Loop (`epoll`)

* **Source Files:** `src/net/server.h`, `src/net/server.cpp`, `src/net/worker.h`, `src/net/worker.cpp`, `src/net/event_loop.h`

### Core Principles:
1. **The Acceptor Thread Architecture:**
   * One thread runs `poll()` on the listening socket with a 200 ms timeout.
   * On incoming connection: `accept4(listen_fd, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC)`.
   * Sets `TCP_NODELAY` (disables Nagle's algorithm for sub-millisecond round-trips).
   * Dispatches the socket to workers round-robin: pushes `fd` into `pending_fds_` and writes an 8-byte counter to `wake_fd_` (`eventfd`).
   * **Why not `SO_REUSEPORT`?** `SO_REUSEPORT` binds multiple sockets to the same port and lets the kernel hash incoming connections. Rejected because: (a) kernel 4-tuple hashing creates load skew on identical client subnets; (b) coordinated graceful shutdown is harder; (c) an explicit queue provides an inspection point for future load-balancing strategies (e.g., least-loaded routing).
2. **Thread Ownership Model:**
   * Each connection belongs to exactly **one worker** from accept to close.
   * **No cross-thread hand-off of requests or responses.** Requests are executed inline on the worker thread. This completely eliminates inter-thread queue latency and cache-line bouncing.
3. **Edge-Triggered (`EPOLLET`) Discipline:**
   * Level-triggered epoll notifies repeatedly as long as data remains in the socket buffer.
   * Edge-triggered epoll notifies **only on state transitions** (when new data arrives).
   * **The Strict ET Rule:** You must read the socket in a loop until `::read()` returns `-1` with `errno == EAGAIN` or `EWOULDBLOCK`. Failing to drain to `EAGAIN` means the event loop will stall permanently.
4. **Immediate Flush & Smart `EPOLLOUT`:**
   * After parsing requests, the worker calls `::send(..., MSG_NOSIGNAL)` immediately.
   * The server **does NOT register `EPOLLOUT` by default** (which would spin the loop endlessly).
   * If `send()` returns `EAGAIN` (kernel socket buffer full), it sets `await_writable = true` and modifies epoll with `EPOLLIN | EPOLLET | EPOLLOUT`.
   * Once the buffer drains completely, it removes `EPOLLOUT` to save syscalls.
5. **Backpressure Cap:**
   * If a malicious or stalled client pipelines queries but refuses to read responses, the output buffer `c->out` grows.
   * The worker enforces `kMaxOutBytes = 64 MiB`. Exceeding this limit immediately drops the connection to prevent Out-Of-Memory exhaustion.
6. **Half-Close Support (`shutdown(SHUT_WR)`):**
   * When `read()` returns `0` (EOF), the peer may have closed its write side after pipelining. The worker processes all buffered requests and best-effort flushes output before calling `close()`, preserving client data integrity.

---

## 5. Deep Dive: Subsystem 3 — Custom Binary Wire Protocol

* **Source Files:** `docs/PROTOCOL.md`, `src/protocol/protocol.h`, `src/protocol/protocol.cpp`

### Framing Specification

#### Request Frame (Client $\to$ Server)
* **Header Size:** Exactly 15 bytes.
* **Byte Order:** Big-Endian (Network Byte Order).

```
Offset   Size   Field        Type            Meaning
 0        1     magic        uint8_t         Constant 0xA5
 1        1     version      uint8_t         Constant 0x01
 2        1     opcode       uint8_t         1=GET, 2=SET, 3=DEL, 4=PING, 5=STATS, 6=QUIT
 3        4     flags        uint32_t (BE)   Reserved flags
 7        4     key_len      uint32_t (BE)   Key length in bytes
 11       4     value_len    uint32_t (BE)   Value length in bytes
 15     key_len key          raw bytes       Key payload
15+key_len val_len value     raw bytes       Value payload
```
* **Total Size:** `15 + key_len + value_len`.

#### Response Frame (Server $\to$ Client)
* **Header Size:** Exactly 6 bytes.
* **Byte Order:** Big-Endian (Network Byte Order).

```
Offset   Size   Field        Type            Meaning
 0        1     magic        uint8_t         Constant 0xA5
 1        1     status       uint8_t         0=OK, 1=NOT_FOUND, 2=ERROR
 2        4     value_len    uint32_t (BE)   Payload length
 6      val_len value        raw bytes       Data payload (or ASCII error message)
```
* **Total Size:** `6 + value_len`.

### Detailed Opcodes & Status Codes
* **Opcodes:**
  * `1 = GET` $\to$ Returns stored value (`OK`) or empty (`NOT_FOUND`).
  * `2 = SET` $\to$ Stores key/value, returns empty (`OK`).
  * `3 = DEL` $\to$ Removes key, returns empty (`OK` or `NOT_FOUND`).
  * `4 = PING` $\to$ Health check, returns empty (`OK`).
  * `5 = STATS` $\to$ Returns server metrics text (`OK`).
  * `6 = QUIT` $\to$ Closes connection gracefully after response.
* **Status Codes:**
  * `0 = OK`: Operation succeeded.
  * `1 = NOT_FOUND`: Key missing on GET/DEL.
  * `2 = ERROR`: Operation failed; value field contains error text.

### Stream Parser Mechanics (`FrameParser`)
1. **Incremental Buffering:** Socket data from `read()` is appended via `append(data, len)`.
2. **Header Parsing:** Checks if `buf_.size() - pos_ >= 15`. If so, verifies `magic == 0xA5`, `version == 0x01`, valid opcode, and extracts length fields.
3. **Pre-Allocation Validation (DoS Prevention):**
   * `key_len` and `value_len` are validated against configured maxima (`--max-key-len`, `--max-value-len`) **before** allocating or parsing the payload.
   * If a malicious client claims a 4 GiB length, the parser latches `error_ = true` immediately and drops the socket. Zero payload memory is allocated.
4. **Zero-Copy Slicing:**
   * When `buf_.size() - pos_ >= 15 + key_len + value_len`, the parser constructs:
     ```cpp
     req.key   = std::string_view(p + 15, key_len);
     req.value = std::string_view(p + 15 + key_len, value_len);
     ```
   * Memory is never allocated or copied for request processing.
5. **Memory Compaction (`discard_consumed()`):**
   * Once all requests from a read batch are processed, `discard_consumed()` shifts any unparsed partial frame bytes to the beginning of the buffer (`buf_.erase(...)`), keeping memory overhead bounded.

### Binary Protocol vs. Text/RESP
1. **Binary-Safe by Default:** Keys and values can contain arbitrary bytes (`\0`, `\r\n`, images, Protobufs) without escaping.
2. **$O(1)$ Framing:** Reading the 4-byte length prefix allows instant pointer jumping to frame boundaries, eliminating byte-by-byte string delimiter scanning.
3. **CPU & Network Efficiency:** Fixed 15-byte overhead, no string-to-integer conversion (`atoi`/`strtol`) overhead on length fields.

---

## 6. Deep Dive: Subsystem 4 — Durability, WAL & Group Commit

* **Source Files:** `src/wal/wal.h`, `src/wal/wal.cpp`, `src/wal/crc32.h`

### On-Disk Record Format
Unlike the network protocol (Big-Endian), the WAL uses **Little-Endian** format because it is local to the machine, enabling native `memcpy`-speed encoding without byte swaps.

```
Header (12B):  [Magic "WAL1" (0x314C4157, 4B)] [PayloadLen (4B)] [CRC32(Payload) (4B)]
Payload:       [Opcode (1B)] [KeyLen (4B)] [ValLen (4B)] [Key] [Val]
```
* `Opcode`: `0 = SET`, `1 = DEL`.

### Durability Policies (`FsyncPolicy`)
| Policy | Guarantee | Flush Mechanism |
|---|---|---|
| **`always`** | Complete ACID durability. No acknowledged write is ever lost. | Callers block on a condition variable until the batch containing their write is synced via `fdatasync()`. |
| **`interval`** | Maximum loss bounded by interval (default 10 ms). | Writes hit OS page cache promptly; flusher calls `fdatasync()` every 10 ms. |
| **`never`** | Survives process crashes, but not OS crashes or power loss. | OS page cache only; zero `fdatasync()` calls. |

### Group Commit Architecture
If every worker thread called `fdatasync()` individually for each write under `fsync=always`, write throughput would be bounded by disk I/O latency ($\approx 1 / 5\text{ ms} = 200\text{ writes/sec}$).

**How Group Commit Solves This:**
1. Worker threads enqueue records into `queue_`, assign an incremental sequence number (`next_seq_`), and—if policy is `Always`—sleep on `cv_ack_`.
2. A single dedicated **Flusher Thread**:
   * Grabs the entire queue under a single mutex lock.
   * Concatenates all queued records into one contiguous batch string.
   * **Releases the mutex!**
   * Issues **one** `write_all()` syscall for the entire batch.
   * Issues **one** `fdatasync()` syscall for all batched records.
   * Updates atomic `flushed_seq_.store(max_seq, std::memory_order_release)`.
   * Calls `cv_ack_.notify_all()` to release all waiting workers simultaneously.
3. **The catch (a real bug I fixed):** batching only happens if *other* writers can enqueue while a sync is in flight. My first `KvHandler` held `apply_mtx_` across the blocking `log_set()`, so under `always` nobody else could enqueue during an fsync: every SET paid for its own `fdatasync` and group commit never happened through the server. Fix: split the WAL API into `enqueue_set/enqueue_del` (returns a sequence number) and `wait_durable(seq)`, and wait **outside** the lock.
4. **Result:** On the same WSL2 machine, the fix raised `fsync=always` throughput **3.6–3.9×** (≈900 → ≈3,300 ops/s with a slow ≈1 ms fsync, at 8 and 32 clients) and cut SET p99 about 4×. A regression test counts fdatasyncs: 320 syncs for 320 writes before the fix, fewer after.

### Ordering: Log-Before-Apply & `apply_mtx_`
* **The Rule:** Mutating operations must be logged to the WAL **before** being applied to the in-memory map.
* **The Ordering Problem:** If thread A and thread B concurrently write to the same key:
  * Thread A logs `x = 1`
  * Thread B logs `x = 2`
  * If apply order is reversed: B applies `x = 2`, then A applies `x = 1`. Memory now holds `x = 1`.
  * On a crash and replay, the WAL replays `x = 1` then `x = 2`, leaving recovered memory at `x = 2`! Silent state divergence!
* **The Solution (two short critical sections):**
  1. `apply_mtx_` covers only *enqueue the WAL record + take a ticket*, so **ticket order == WAL order**.
  2. The durability wait happens with **no handler lock held**, so concurrent writers share fsyncs.
  3. A **ticket turnstile** (`turn_mtx_` + condition variable + `now_serving_`) applies writes to the map strictly in ticket order. Every ticket holder advances it, even if its write failed, so nobody waits forever.
* **Why it cannot deadlock:** the flusher publishes durability as a *prefix* of sequence numbers (`flushed_seq_`), so a later ticket is never durable before an earlier one.
* **Guarantees kept:** a write is applied only after it may be acknowledged (never visible to readers before then), and a write that could not be logged is never applied. GETs never touch either lock and remain fully parallel.
* **Proof:** the regression test replays the WAL into a fresh map after 320 concurrent SETs on 5 shared keys and checks it equals the live map.

### Torn-Write Detection & Crash Recovery
If power cuts during a `write()` call, disk sectors may be partially written.
1. During startup, `replay()` reads the WAL sequentially using a 64 KiB buffer.
2. It verifies the `"WAL1"` magic, reads `payload_len`, and computes **CRC32** over the payload.
3. If a record has an invalid magic, truncated header, payload length overflow, or mismatched CRC32, replay halts immediately.
4. It records `valid_end` (byte offset of the last known valid record) and returns.
5. In `Writer::open()`, if the file size exceeds `valid_end`, it executes:
   ```cpp
   ::ftruncate(fd_, static_cast<off_t>(r.valid_end));
   ```
   This cleanly clips off the torn tail, guaranteeing an uncorrupted, hole-free prefix.

---

## 7. Comprehensive Concurrency & Synchronization Matrix

| Subsystem | Synchronization Primitive | Scope / Purpose | Critical Details |
|---|---|---|---|
| **Storage Shards** | `std::shared_mutex` (per shard) | Shared lock for GET; exclusive lock for SET/DEL. | Completely parallel reads; isolated shard writes. |
| **Connection State** | Thread-confined (No lock) | Per-connection parser, buffers, and flags. | Owned exclusively by 1 worker thread; zero lock overhead. |
| **Acceptor $\to$ Worker** | `std::mutex` + `eventfd` | Handing newly accepted fds to workers. | Non-blocking write to `eventfd` wakes epoll. |
| **WAL Staging Queue** | `std::mutex` + 2 `std::condition_variable` | Producers enqueue; Flusher drains; Waiters await sync. | Lock is explicitly **released during `write()` and `fdatasync()`** so slow disks never block workers. |
| **WAL Sequence Num** | `std::atomic<uint64_t>` | Published after `fdatasync`. | Stored with `memory_order_release`; loaded with `memory_order_acquire`. |
| **WAL Enqueue Order** | `std::mutex` (`apply_mtx_`) | Serializes `{wal enqueue, take ticket}` only. | Never held across `fdatasync`, so writers share syncs. |
| **Apply Order** | `std::mutex` + `std::condition_variable` turnstile | Applies SET/DEL in ticket (= WAL) order after durability. | Every ticket advances the turnstile, even on WAL failure. |
| **Server Telemetry** | `std::atomic<uint64_t>` | Monotonic counters (`gets`, `sets`, `quits`). | `memory_order_relaxed` for zero synchronization latency. |

---

## 8. Head-to-Head Benchmarks vs. Redis 8.0.5

* **Environment:** 16 logical cores, WSL2 Ubuntu 26.04, GCC 15.2.0 (`-O3 -DNDEBUG`), Redis 8.0.5 (in-memory, RDB/AOF off).
* **Workload:** 50,000 keys, uniform random distribution, 64-byte values, synchronous round-trips (no client-side pipelining).

### 1. Workload Matrix (8 Client Threads)
| Workload | Server | GET p50 | GET p99 | SET p50 | SET p99 | Throughput (TPS) |
|---|---|---:|---:|---:|---:|---:|
| **95% Read / 5% Write** | **kvstore** | **115 µs** | 187 µs | **139 µs** | 265 µs | **66,732** |
| 95% Read / 5% Write | Redis 8.0.5 | 248 µs | 373 µs | 249 µs | 366 µs | 31,164 |
| **50% Read / 50% Write** | **kvstore** | **115 µs** | 179 µs | **146 µs** | 500 µs | **53,236** |
| 50% Read / 50% Write | Redis 8.0.5 | 248 µs | 376 µs | 248 µs | 379 µs | 31,184 |
| **5% Read / 95% Write** | **kvstore** | **110 µs** | 164 µs | **143 µs** | 744 µs | **37,221** |
| 5% Read / 95% Write | Redis 8.0.5 | 249 µs | 352 µs | 247 µs | 355 µs | 31,413 |

### 2. Durability Sweep (50/50 Mix, 8 Threads)
| Policy | SET p50 | SET p90 | SET p99 | SET p999 | Throughput (TPS) |
|---|---:|---:|---:|---:|---:|
| **`always` (per-write fsync)**\* | 627 µs | 1,724 µs | 3,395 µs | 5,124 µs | 18,290 |
| **`interval` (10 ms batch)** | 145 µs | 300 µs | 495 µs | 709 µs | 53,650 |
| **`never` (page cache only)**| 146 µs | 306 µs | 504 µs | 702 µs | 53,212 |
| **`off` (no WAL entirely)**  | 115 µs | 128 µs | 168 µs | 332 µs | 67,825 |

\* Measured before the group-commit fix in `KvHandler`. A later before/after run on the same machine showed `always` throughput rising 3.6–3.9× from the fix. Absolute numbers vary a lot across WSL2 sessions, so quote the relative gain.

### 3. Concurrency Scaling (50/50 Mix, `fsync=interval`)
| Client Threads | kvstore TPS | kvstore GET p50/p99 | Redis TPS | Redis GET p50/p99 |
|---|---:|---|---:|---|
| **1** | 8,807 | 95 / 168 µs | 9,816 | 93 / 162 µs |
| **8** | 53,488 | 115 / 173 µs | 30,996 | 249 / 395 µs |
| **32** | 65,807 | 245 / 1,480 µs | 32,072 | 980 / 1,263 µs |
| **64** | 64,736 | 790 / 2,476 µs | 31,733 | 1,979 / 2,471 µs |
| **128** | 65,205 | 1,775 / 4,047 µs | 31,374 | 4,015 / 4,741 µs |

### Core Benchmark Insights:
1. **Single Client:** kvstore and Redis perform identically (~9k TPS) because latency is dominated by loopback TCP round-trips.
2. **Multithreaded Ceiling:** Redis commands run single-threaded, flatlining at ~31k TPS regardless of thread count. kvstore utilizes multiple cores to double Redis's throughput (~67k TPS) with ~50% lower p50 latency.
3. **Durability Cost:** Disabling the WAL entirely yields ~27% higher throughput than `interval`; true per-write durability (`always`) incurred a ~66% throughput penalty in that run. Group commit is what keeps `always` from collapsing to 1/(fsync latency), and it only took effect once the handler stopped holding its lock across the sync (3.6–3.9× gain).

---

## 9. Testing, Fuzzing & Real Debugging Stories

### Verification Pipeline:
1. **Catch2 Unit Tests (`tests/unit/`):** Validates FNV-1a distribution, protocol round-trips, and WAL replay edge cases.
2. **Storage Stress Test (`tests/stress_test.cpp`):** Multi-threaded key churn running under **ThreadSanitizer (TSan)** to catch data races.
3. **Adversarial Protocol Fuzzing (`tests/fuzz_test.cpp`):**
   * Feeds millions of fragmented, corrupted byte sequences into `FrameParser` under **AddressSanitizer (ASan)** and **UndefinedBehaviorSanitizer (UBSan)**.
   * Validates byte-exact round-tripping: $\text{re-encode}(\text{parsed}) == \text{raw input slice}$.
4. **Crash-Recovery Harness (`tests/integration/recovery_test.cpp`):**
   * 26 randomized cycles forking child processes that hammer the WAL.
   * Child is abruptly killed via `SIGKILL` at random microsecond intervals.
   * Random post-mortem torn tails (1–24 bytes of garbage) are injected.
   * Verifies that recovered keys form an exact hole-free prefix $k_0 \dots k_{M-1}$ and that every acknowledged write survives under `always`.

### Real Bugs Caught & Solved:
* **Bug 1: Double-Unlock in WAL Flusher.** Under certain shutdown edge cases, a `std::unique_lock` was unlocked twice, causing terminations with `std::system_error(EPERM)`. Discovered via GDB core dump backtraces and fixed with clean scoped lock ownership.
* **Bug 2: Stale Pointer Across Buffer Compaction.** In `replay()`, when moving unparsed bytes with `std::memmove()`, a pointer into the old buffer was reused, causing false CRC32 failures at 64 KiB record boundaries. Caught by differential testing against an independent Python verification script.
* **Bug 3: Group Commit That Never Grouped.** `KvHandler` held `apply_mtx_` across `log_set()`, which under `fsync=always` blocks until `fdatasync` returns. Writers serialized on the handler mutex, so the flusher only ever saw one record per sync. Found by reading the lock scopes against the design doc's claim. Proved with a regression test that counts fdatasyncs (320 for 320 writes before the fix). Fixed by splitting the WAL API into `enqueue` + `wait_durable` and applying writes in WAL order through a ticket turnstile. Measured 3.6–3.9× higher `always` throughput; clean under ThreadSanitizer.

---

## 10. The Sedemac Engineering Perspective (Embedded & Automotive Systems)

When interviewing with Sedemac Mechatronics, emphasize how this systems architecture maps directly to automotive and real-time domain challenges:

1. **Power-Cut Fail-Safe Design:**
   * In automotive Engine Control Units (ECUs) and EV motor controllers, battery disconnects and engine stalls happen at any time. Non-volatile storage (EEPROM/NOR Flash) must never be corrupted.
   * *Your Bridge:* Your WAL with CRC32 framing and `ftruncate` torn-tail recovery is the exact same design pattern used for automotive Diagnostic Trouble Code (DTC) loggers and black-box event recorders.
2. **Binary Protocols over CAN / UART / SPI:**
   * Automotive networks communicate using strict binary frames (CAN, UDS, Modbus) with fixed headers, length prefixes, and endian conversion.
   * *Your Bridge:* Your custom wire protocol demonstrates mastery over bit/byte packing, `htonl`/`ntohl` conversions, strict aliasing rules (`std::memcpy`), and zero-copy packet slicing.
3. **Interrupt Service Routines (ISRs) & Edge-Triggered epoll:**
   * In microcontroller firmware, UART/SPI peripherals generate edge-triggered hardware interrupts where the ISR must drain the hardware FIFO to empty before exiting.
   * *Your Bridge:* Draining sockets to `EAGAIN` in edge-triggered epoll mirrors the exact discipline required for firmware interrupt handlers.
4. **MISRA C++ & Real-Time Adaptations:**
   * *If asked how to port this to an automotive ECU:* Explain that you would eliminate dynamic heap allocations (`std::string`, `malloc`) to avoid heap fragmentation, replace mutexes with lock-free circular ring buffers, and bound all loops with watchdog counters to ensure deterministic worst-case execution time (WCET).

---

## 11. Top 15 Technical Interview Questions & Battle-Tested Answers

### Q1: Why not adopt Redis's single-threaded event loop?
> *"Redis chose a single-threaded execution model to eliminate locking overhead and simplify complex data types like Sorted Sets. However, this caps single-instance CPU utilization to one core. In our key-value store, by partitioning memory into independent shards with reader-writer locks and dedicating workers with private epoll sets, we scale linearly across multiple CPU cores, achieving double Redis's throughput under concurrent load with ~50% lower p50 latency."*

### Q2: Why raw `epoll` instead of Boost.Asio or libuv?
> *"Using raw epoll provided total control over memory allocations and syscall boundaries. Frameworks like Boost.Asio or libuv introduce abstraction layers, internal heap allocations for completion handlers, and opaque event dispatching. With raw epoll in edge-triggered mode, I implemented zero-copy parsing where socket buffers are parsed inline and responses flushed immediately without cross-thread context switches or dynamic task queue allocations."*

### Q3: What is the difference between Level-Triggered and Edge-Triggered epoll?
> *"In Level-Triggered (LT) mode, `epoll_wait` returns as long as data remains in the socket buffer. In Edge-Triggered (ET) mode, `epoll_wait` notifies only on state transitions (when new data arrives). ET minimizes redundant wakeups and epoll syscall overhead under heavy traffic. However, ET requires strict discipline: you must loop `read()` until `EAGAIN` or `EWOULDBLOCK`, otherwise unread data will sit in the kernel buffer indefinitely without another notification."*

### Q4: Explain the Group Commit mechanism and why it is critical.
> *"Under strict per-write durability (`fsync=always`), if each worker thread called `fdatasync()` independently, write throughput would collapse to disk rotational/NAND latency (~200 ops/sec). In kvstore, workers enqueue records into a shared queue and wait on a condition variable. A single flusher thread drains the entire queue, releases the mutex, and executes a single `write()` and `fdatasync()` for all batched records. Once synced, it updates the flushed sequence number and notifies all waiters. Multiple concurrent writes share a single disk sync. One subtlety I learned the hard way: callers must not hold a lock other writers need while they wait for the sync. My handler originally did, which silently turned group commit off. Moving the wait outside the lock gave a 3.6–3.9× throughput gain under `always`."*

### Q5: Why did you need `apply_mtx_` in `KvHandler`?
> *"To ensure that **WAL log order strictly equals in-memory apply order**. If two threads concurrently update key 'K' with values 'A' and 'B', they might log to the WAL in order (A, B) but apply to memory in order (B, A). In memory, 'A' would be the final value, but upon crash and replay, the log would replay A then B, making 'B' the final value! `apply_mtx_` serializes only *enqueue + take a ticket*, so ticket order equals WAL order. The thread then waits for its fsync with no lock held, so writers share syncs, and a ticket turnstile applies writes to the map in ticket order. An earlier version held `apply_mtx_` across the blocking fsync wait, which killed group commit. I found it, wrote a regression test that counts fdatasyncs, and fixed it. GETs never touch either lock."*

### Q6: How does connection hand-off work between Acceptor and Workers?
> *"The acceptor thread does a non-blocking `accept4()` and picks worker $i = (i + 1) \pmod N$. It pushes the file descriptor into the worker's thread-safe `pending_fds_` queue and writes an 8-byte integer to an `eventfd`. The worker's epoll loop monitors the `eventfd`. When awakened, it drains the eventfd, drains its pending queue, adds the new client fd to its epoll instance in `EPOLLIN | EPOLLET` mode, and takes sole ownership of that connection."*

### Q7: Why does the Wire Protocol use Big-Endian while the WAL uses Little-Endian?
> *"Network conventions (RFC 1700) mandate Big-Endian (Network Byte Order) to guarantee that heterogeneous architectures (x86, ARM, RISC-V) communicate unambiguously without byte-order confusion. We use `htonl()` and `ntohl()` for network serialization. The WAL, however, is a local-disk format that never leaves the host. Modern server and controller architectures (x86_64, ARM) are little-endian. Using little-endian on disk avoids byte-swapping overhead, allowing native `memcpy`-speed encoding."*

### Q8: What is the difference between `volatile` and `std::atomic` in C++?
> *"In C++, **`volatile` does NOT provide thread synchronization or memory barriers**. It simply tells the compiler not to optimize away reads or writes to a memory location (forcing reads/writes directly to memory instead of CPU registers). In embedded systems, `volatile` is used for hardware memory-mapped I/O (MMIO) or variables modified in an ISR on a single core. **`std::atomic`**, introduced in C++11, provides **both atomicity and memory ordering** (preventing both compiler reordering and CPU hardware memory bus reordering via memory fences). In kvstore, we use `std::atomic` with `acquire`/`release` semantics for thread synchronization."*

### Q9: Explain `memory_order_release` vs `memory_order_acquire`.
> *"In out-of-order CPUs, memory operations can be reordered at the hardware cache level. A `release` store guarantees that all prior memory writes (e.g., our `write_all()` and `fdatasync()` disk operations) are committed and visible to other threads before the atomic flag is published. An `acquire` load guarantees that subsequent reads by waiting threads cannot be reordered before this load. When a waiting thread sees `flushed_seq_ >= my_seq`, it is 100% guaranteed that the disk flush completed. For non-critical counters (like total requests), we use `memory_order_relaxed` because ordering does not matter, only atomicity."*

### Q10: How do you prevent Out-Of-Memory (OOM) attacks from malicious clients?
> *"In `FrameParser`, we validate `key_len` and `value_len` against configured limits (`--max-key-len` and `--max-value-len`) **before** allocating payload memory. If a client sends a header with an invalid or gigantic length, the parser immediately latches an error state and the worker closes the connection. We also enforce a 64 MiB backpressure cap on outbound buffers."*

### Q11: How do you detect and recover from torn writes?
> *"Each WAL frame has a 12-byte header with a magic number (`'WAL1'`), payload length, and a CRC32 checksum computed over the payload. During startup, `replay()` inspects record by record. If a record has an invalid magic byte, truncated header, or mismatched CRC32, replay halts immediately and reports `valid_end`. The server then executes `ftruncate(fd, valid_end)`, cleanly clipping off the corrupted tail and guaranteeing a hole-free log."*

### Q12: Why use `std::memcpy` instead of `reinterpret_cast` when reading binary integers?
> *"Casting a `const char*` directly to `const uint32_t*` and dereferencing violates the **C++ Strict Aliasing Rule** and can trigger undefined behavior or hardware alignment faults (especially on ARM architectures). Using `std::memcpy` avoids undefined behavior, handles unaligned memory offsets safely, and modern compilers optimize it into a single register move instruction."*

### Q13: What is the Thundering Herd problem and how do you avoid it?
> *"The Thundering Herd problem occurs when multiple threads wait on a single shared event (e.g., multiple workers calling `epoll_wait` on the same listening socket). When a client connects, all threads wake up, but only one accepts while the rest waste CPU cycles. We eliminate this by using a **single dedicated Acceptor thread**. Only the acceptor listens, and it distributes connections explicitly round-robin to workers."*

### Q14: How does `std::shared_mutex` work in your storage layer?
> *"It provides reader-writer locking. Multiple reader threads acquire `std::shared_lock<std::shared_mutex>`, which increments an internal reader count without mutual exclusion. Writer threads acquire `std::unique_lock<std::shared_mutex>`, which waits until all active readers release their locks and grants exclusive access. By splitting storage into $K$ shards, writes to different shards never contend."*

### Q15: If you had two more weeks, what would you improve?
> *"Three major optimizations:
> 1. **`io_uring` for WAL I/O:** Replace synchronous `write()` and `fdatasync()` syscalls with asynchronous kernel ring submissions via `io_uring` (`IORING_OP_WRITEV` and `IORING_OP_FSYNC`), eliminating thread context switches entirely.
> 2. **Per-Shard WAL Files:** Replace the single WAL with per-shard WAL writers. This would remove the global enqueue/apply ordering (`apply_mtx_` + ticket turnstile), letting writes to different shards proceed fully in parallel.
> 3. **Custom Slab Allocator:** Under heavy write churn, `std::string` allocations cause heap fragmentation. Introducing a slab allocator for small keys and values would eliminate `malloc` contention and improve cache locality."*

---

## 12. Last-Minute 5-Minute Review Checklist

Review this right before entering the interview room:

- [ ] **Standard:** C++17, Linux-specific (`epoll`, `eventfd`, `accept4`).
- [ ] **Threading Model:** 1 Acceptor thread (`poll`) $\to$ round-robin $\to$ $N$ Worker threads (`epoll` ET) + 1 WAL Flusher thread.
- [ ] **Storage:** `std::vector<Shard>`, `std::shared_mutex` per shard, FNV-1a 64-bit hashing.
- [ ] **Wire Protocol:** Big-Endian, 15-byte request header (`0xA5 0x01 ...`), zero-copy parsing (`std::string_view`), length validation before allocation.
- [ ] **WAL Disk Format:** Little-Endian, 12-byte header with CRC32, Group Commit flusher loop, torn-tail truncation via `ftruncate`.
- [ ] **Durability Guarantee:** Log-before-apply + WAL order == Apply order (`apply_mtx_` for enqueue + ticket, ticket turnstile for apply, durability wait outside any handler lock).
- [ ] **Bug story to tell:** group commit that never grouped (lock held across fsync) → regression test counting fdatasyncs → 3.6–3.9× under `always`.
- [ ] **Durability Modes:** `always` (fdatasync per batch), `interval` (every 10 ms), `never` (page cache only).
- [ ] **Benchmark Headline:** **66,732 TPS** on read-heavy, **53,236 TPS** on 50/50 mix (~2× Redis throughput under multi-client concurrency), **115 µs p50 latency** (~half of Redis).
- [ ] **Testing:** Catch2 unit tests, multi-threaded stress test under TSan, 2M iteration fuzzer under ASan/UBSan, 26-cycle randomized SIGKILL crash recovery test.
- [ ] **Key Embedded Concepts (Sedemac):** `volatile` vs `std::atomic`, `acquire`/`release` memory barriers, strict aliasing with `std::memcpy`, power-cut resilience.
