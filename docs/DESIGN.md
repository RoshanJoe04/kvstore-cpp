# Design decisions

This document records the significant design decisions, the alternatives
considered, and why the chosen path was taken. It is organized by subsystem.

## 1. Storage: sharded hash map

**Decision:** `std::vector<Shard>` where each shard is a
`std::unordered_map<std::string, std::string>` guarded by its own
`std::shared_mutex`. GET takes a shared lock; SET/DEL take an exclusive lock.
Shard selection is `fnv1a64(key) % shard_count`.

**Why not a single global mutex:** GET throughput would be capped at one
core and writers would starve readers.

**Why not `concurrent_hash_map`-style lock-free structures:** dramatically
more complex for no measurable benefit at this scale; per-shard
`shared_mutex` gives fully parallel reads (shared locks are recursive within
a shard) and conflict-free writes across shards.

**Why FNV-1a instead of `std::hash<std::string>`:** libstdc++'s
`std::hash` quality varies by platform/version; FNV-1a 64-bit is trivial,
portable, has solid avalanche behavior, and its distribution is verified by
a unit test (no shard exceeds 3× the mean over 100k keys).

## 2. Networking: epoll event loop

**Decision:** one dedicated **acceptor thread** owns the listening socket
(`poll` + `accept4(SOCK_NONBLOCK|SOCK_CLOEXEC)`), handing each new fd to
workers round-robin through an eventfd-woken pending queue. Each worker runs
its own epoll set in **edge-triggered** mode with a small set of owned
connections.

**Alternative rejected — SO_REUSEPORT per worker:** each worker would bind
its own listener on the same port and the kernel would distribute accepts.
It removes the acceptor thread but spreads accept logic across all workers,
makes graceful shutdown harder (multiple listeners to coordinate), and the
kernel's hashing gives less control over load skew. The explicit hand-off
queue is also an obvious place to add policies later (least-loaded routing).

**Edge-triggered discipline:** every readable socket is drained to EAGAIN in
one pass; requests parsed from the batch are executed inline; responses are
written immediately. EPOLLOUT is armed only when a write returns EAGAIN and
disarmed once the buffer drains (`await_writable` flag avoids redundant
epoll_ctl MODs). This yields at most one syscall round of latency per reply
in the common case.

**Half-close handling:** on orderly EOF the worker finishes every fully
buffered request and best-effort flushes pending output before closing — a
client that pipelines work and then `shutdown(SHUT_WR)`s still receives its
answers (covered by an integration regression test).

**Thread-ownership model:** a connection belongs to exactly one worker from
accept to close. There is *no cross-thread hand-off* of requests or
responses — no per-request queueing, no response lifetime races. Cross-thread
coordination happens only in the storage layer's shard locks and the WAL's
queue.

**Backpressure:** if a client stops reading while the server keeps producing
responses (e.g., huge pipelined SETs), the outbound buffer grows; past 64 MiB
the connection is dropped rather than allowing unbounded memory growth.

**Read path sizing:** 64 KiB stack buffer per drain, read-to-EAGAIN. Short
reads continue looping (ET semantics require it); EOF closes; EAGAIN breaks
to processing.

## 3. Wire protocol

**Decision:** fixed 15-byte request header — `magic(0xA5) | version | opcode
| flags u32 | key_len u32 | value_len u32`, big-endian — followed by raw
key and value bytes. Responses are `magic | status | value_len | value`.

**Why length-prefixed binary over text (RESP-like):** binary-safe keys/values
without escaping or size heuristics, O(1) framing, cheap parsing. The cost —
no human readability — is covered by tooling and tests.

**Validation before allocation:** `key_len`/`value_len` are checked against
per-connection configured maxima *before* any payload-sized allocation, so a
hostile peer cannot claim a 4 GiB length and force an OOM. Violations of
magic/version/opcode/limits latch a sticky error state; the connection must
be closed because there is no resynchronization mechanism.

**Parser shape:** incremental stream parser owning an append-only byte
buffer plus a cursor; `next()` returns views into the buffer (zero-copy),
`discard_consumed()` compacts after the caller finishes with the views. This
is exercised by a fuzzer that feeds random fragmentation and verifies every
parsed frame byte-for-byte against a re-encoded expectation.

## 4. Write-ahead log

### Record format

```
u32 magic "WAL1" | u32 payload_len | u32 crc32(payload) | payload
payload = u8 op | u32 key_len | u32 value_len | key | value
```

**Little-endian disk format:** unlike the network protocol (big-endian, per
network convention), the WAL never leaves the machine, so native-order
memcpy encoding wins. Documented here so nobody "fixes" the inconsistency.

**Torn-write detection:** the CRC + length prefix let replay distinguish
three cases cleanly — valid record (apply and continue), torn/corrupt tail
(stop, truncate), garbage mid-file (stop; everything after is discarded).
Replay never throws on malformed input; it reports the valid prefix end.

### Ordering: log-before-apply

**Decision:** a mutating request is logged first, then applied to the map
once the fsync policy allows it to be acknowledged (immediately for
`interval`/`never`, after its batch's `fdatasync` for `always`); the client
is acknowledged after the apply. A write is never visible to readers before
it may be acknowledged, and a write that could not be logged is never
applied.

The subtle requirement: **WAL order must equal apply order.** Two
concurrent SETs of the same key that logged in order (A, B) but applied in
order (B, A) would leave the map holding A while any replay produces B —
silent divergence between pre-crash and post-crash state. `KvHandler`
enforces it with two short critical sections:

1. `apply_mtx_` covers only *enqueue the record + take a ticket*, so ticket
   order is exactly WAL order.
2. The durability wait happens with **no handler lock held**.
3. A ticket turnstile (`turn_mtx_` + condvar) then applies writes strictly in
   ticket order. Every ticket holder advances the turnstile, even if its
   write failed, so nobody waits forever. The flusher publishes durability as
   a prefix of sequence numbers, so a later ticket is never ready before an
   earlier one and the turnstile cannot deadlock.

GETs remain fully parallel.

An earlier version held `apply_mtx_` across the whole `{log, apply}` pair.
Under `always`, `log_set()` blocks until `fdatasync` returns, so no other
writer could even enqueue during a sync: every SET paid for its own fsync and
group commit never happened through the server. A regression test
(`concurrent SETs under fsync=always share fdatasyncs`) pins this down: it
counts fdatasyncs and checks the live map equals a replay of the log.

**Alternatives rejected:**
- *Apply-then-log*: a crash between apply and log loses acknowledged data —
  violates the durability contract outright.
- *Apply inside the flusher before ack*: turns the log into the source of
  truth but makes read-your-write semantics depend on async progress and
  complicates latency accounting.
- *Per-shard logging*: preserves parallelism without a global serializer but
  requires cross-shard ordering for multi-key operations and N recovery
  passes; rejected as complexity out of proportion for this project.

### Group commit

All callers enqueue into one mutex-guarded queue; a single flusher thread
drains the entire queue into one contiguous `write()` followed by one
`fdatasync()` when policy demands durability, then publishes the flushed
sequence number. Under `fsync=always`, callers block until their sequence is
published — concurrent writers therefore share syncs automatically
(classic group commit). This only works if callers do not hold a lock that
other writers need while they wait, which is why `Writer` exposes the
two-step `enqueue_set/enqueue_del` + `wait_durable(seq)` API alongside the
blocking `log_set/log_del`. On one WSL2 box, fixing the handler to wait
outside its lock raised `fsync=always` throughput 3.6–3.9× (≈900 → ≈3,300
ops/s, 50/50, 8 and 32 clients).

Policy semantics:
- `always` — ack ⇒ record is on stable storage (fdatasync completed).
- `interval` — writes hit the page cache promptly; fdatasync at most once
  per interval (10 ms default). Ack ⇒ enqueued; window of loss bounded by
  the interval.
- `never` — page cache only; survives process crash, not host crash.

Failure handling: `write()`/`fdatasync()` failure marks the writer broken
(all further logs become no-ops, waiters released); the server keeps serving
rather than crashing on ENOSPC. Surfaced via STATS and `broken()`.

### Recovery contract (tested, not just claimed)

The randomized harness forks a child that hammers the WAL, SIGKILLs it at a
uniformly random moment across 26 cycles mixing all three policies, then
verifies:
1. **Structural:** replayed keys form exactly the prefix `k0..k(M-1)` —
   no holes, no duplicates, no accepted garbage.
2. **Always:** every write whose `log_set()` returned survives (`M ≥ acked`).
3. **Clean run:** everything written is recovered (`M == N`).
Because SIGKILL cannot tear a single `write()` syscall, partial-tail states
are additionally injected post-mortem in a third of cycles.

## 5. Concurrency inventory

| Site | Mechanism | Notes |
|------|-----------|-------|
| Shard maps | `std::shared_mutex` per shard | shared for GET, exclusive for SET/DEL |
| WAL queue | `std::mutex` + 2 condvars | producers vs flusher vs ack waiters |
| WAL seq | `atomic<uint64_t>` release/acquire | published post-fsync |
| Conn adoption | mutex + vector + eventfd | acceptor → worker hand-off |
| Stats | relaxed atomics | monotonic counters |
| Handler enqueue | `std::mutex` (`apply_mtx_`) | WAL enqueue + ticket only, never held across a sync |
| Handler apply order | mutex + condvar turnstile | applies writes in WAL order after durability |

No lock is held across I/O except the WAL flusher's deliberate unlock around
`write()/fdatasync()`, which exists precisely so slow disks don't stall
producers.

## 6. Build/test strategy

Four configurations — Debug, Release (`-O3 -DNDEBUG`), ASan+UBSan, TSan —
selected via a `KV_SANITIZE` CMake cache variable (sanitizers cannot be
combined). `-Wall -Wextra -Wpedantic -Werror` everywhere. Every phase landed
only after the full matrix passed: unit + stress + fuzz + raw-socket server
tests + the fork-based recovery harness.

Two real bugs the process caught that code review missed:
1. A double-unlock of a `unique_lock` in the WAL flusher (found via gdb
   backtrace after `system_error(EPERM)` terminations).
2. A stale pointer into a compacted replay buffer producing false CRC
   failures at 64 KiB boundaries (found by differential testing against an
   independent Python verifier).

## 7. Benchmarking methodology

See docs/BENCHMARKS.md for numbers. Key fairness points: identical key
distribution/value sizes/op counts across systems under test, synchronous
(no-pipelining) measured operations on both, Redis run with persistence
disabled making kvserver `--no-wal` the apples-to-apples point, warmup
excluded from measurement, percentiles pooled across client threads.
