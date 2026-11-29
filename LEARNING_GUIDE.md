# Learning kvstore — a guide for beginners

This guide assumes you can read basic C++ (variables, functions, classes,
`std::vector`, `std::string`) but have little experience with systems
programming. It explains the ideas first, then walks you through the code in a
sensible order, and ends with hands-on exercises.

Work through it in order. Each section builds on the one before.

---

## Part 1 — What is this project?

**kvstore** is a small database server. It stores pairs of *keys* and
*values*, like a dictionary:

```
"user:42"  ->  "Roshan"
"color"    ->  "blue"
```

Programs (called **clients**) connect to it over the network and send
commands:

| Command | Meaning |
|---------|---------|
| `SET key value` | store a value |
| `GET key` | read it back |
| `DEL key` | delete it |
| `PING` | "are you alive?" |
| `STATS` | report counters |
| `QUIT` | close my connection |

It is the same idea as **Redis**, a very popular real-world database. The
project is built to be fast (many threads working at once) and **durable**
(data survives a crash, thanks to a log file on disk).

### The four big pieces

```
   client ──TCP──▶ [ 1. Networking ] ──bytes──▶ [ 2. Protocol ]
                                                     │ a parsed Request
                                                     ▼
                       [ 4. WAL (disk log) ] ◀── KvHandler ──▶ [ 3. Storage ]
```

1. **Networking** (`src/net/`) — accepts connections and moves bytes in and
   out of sockets.
2. **Protocol** (`src/protocol/`) — turns raw bytes into commands, and turns
   answers back into bytes.
3. **Storage** (`src/storage/`) — the actual in-memory dictionary.
4. **WAL, the write-ahead log** (`src/wal/`) — writes every change to a file
   on disk so the data can be rebuilt after a crash.

`src/server/` glues them together: `main.cpp` starts everything, and
`kv_handler.cpp` decides what each command does.

---

## Part 2 — Concepts you need first

Learn these before reading the code. Each one has a short explanation here.
Search for more when you need it.

### 2.1 Processes and threads
A **process** is a running program. A **thread** is one line of execution
inside it. A process can have many threads running *at the same time* on
different CPU cores, and they all share the same memory.

This server uses several kinds of thread:
- 1 **acceptor** thread: waits for new clients to connect.
- N **worker** threads: each one serves many clients.
- 1 **WAL flusher** thread: writes the log to disk.
- the **main** thread: starts everything, then waits for Ctrl-C.

### 2.2 Data races and mutexes
If two threads change the same data at the same time, the result can be
garbage. That is a **data race**. The fix is a **mutex** (a lock): only one
thread may hold it at a time.

```cpp
std::mutex m;
{
  std::lock_guard<std::mutex> lock(m);  // take the lock
  counter++;                            // only one thread at a time here
}                                       // lock released automatically
```

A **`std::shared_mutex`** (reader-writer lock) is smarter: many *readers* can
hold it at once, but a *writer* needs it alone. GETs are reads, and SETs/DELs
are writes.

**`std::atomic<T>`** is a variable that is safe to read and write from many
threads without a mutex. It is used here for simple counters.

**`std::condition_variable`** lets a thread sleep until another thread says
"wake up, something changed". The WAL uses this.

### 2.3 Sockets and TCP
A **socket** is the program's end of a network connection. On Linux it is
just a number called a **file descriptor (fd)**. You `read()` from it and
`write()` to it like a file.

TCP is a **byte stream**: if a client sends two 10-byte messages, the server
might receive 20 bytes at once, or 3 bytes and then 17. TCP does not keep
message boundaries. That is why the protocol parser exists (Part 4).

### 2.4 Blocking vs. non-blocking, and epoll
Normally `read()` *blocks*: it waits until data arrives. With 1,000 clients
you cannot have 1,000 threads all waiting. Instead, sockets are made
**non-blocking**: `read()` returns at once with the error `EAGAIN` ("nothing
yet") when there is no data.

**epoll** is a Linux feature that lets one thread watch thousands of sockets
and get woken up only when some of them have data. Each worker runs a loop:

```
forever:
    events = epoll_wait()        # sleep until some sockets are ready
    for each ready socket:
        read everything, handle requests, write responses
```

That pattern is called an **event loop**.

**Edge-triggered** mode (`EPOLLET`) means epoll only tells you when *new*
data arrives. So you must keep reading until `EAGAIN`, or you will never be
told about the leftover bytes again.

### 2.5 Files, the page cache, and fsync
When you `write()` to a file, Linux first copies the data into memory (the
**page cache**) and writes it to the physical disk later. If the power fails
before that, the data is lost. **`fsync`/`fdatasync`** forces the data onto
the disk. It is slow (often milliseconds), so the project offers three
policies: `always`, `interval`, and `never` (see Part 6).

### 2.6 Endianness
A 4-byte number can be stored with its most significant byte first
(**big-endian**, also called "network byte order") or last (**little-endian**,
which is what your PC uses in memory). The network protocol uses big-endian
(`htonl`/`ntohl` convert to and from it). The on-disk WAL uses little-endian.

---

## Part 3 — Setting up (on Windows)

The server uses Linux-only features (epoll), so build it inside **WSL**. You
already have Ubuntu under WSL with `cmake`, `g++` and `ninja` installed.

Open an Ubuntu terminal (run `wsl` in PowerShell), then run:

```bash
cd "/mnt/c/Users/Roshan S Joe/OneDrive/Desktop/CS_Project2"
cmake -S . -B build/debug -G Ninja -DCMAKE_BUILD_TYPE=Debug
cmake --build build/debug
cd build/debug && ctest --output-on-failure     # run every test
```

> Tip: building on the `/mnt/c/...` (Windows) drive works but is slow. For
> faster builds, copy the project into your Linux home (`cp -r ... ~/kv`) and
> build there.

Start the server:

```bash
./kvserver --port 7379 --threads 4
```

In a second terminal, run the load generator against it to see real traffic
(see `bench/load_gen.cpp` and `scripts/run_bench.sh` for its options).
Press **Ctrl-C** in the server terminal to stop it cleanly.

---

## Part 4 — The protocol (start reading code here)

**Read:** [docs/PROTOCOL.md](docs/PROTOCOL.md), then
[src/protocol/protocol.h](src/protocol/protocol.h) and
[src/protocol/protocol.cpp](src/protocol/protocol.cpp).

This is the best place to start: it is pure logic, with no threads and no
networking.

Every request is a **15-byte header** followed by the key and value bytes:

```
| magic 0xA5 | version 1 | opcode | flags (4) | key_len (4) | value_len (4) | key... | value... |
     1B           1B         1B        4B           4B              4B
```

Every response is a 6-byte header plus an optional value:

```
| magic 0xA5 | status | value_len (4) | value... |
```

Key ideas in the code:
- `encode_request` / `encode_response` append bytes to a `std::vector<char>`.
- `FrameParser` solves the "TCP has no message boundaries" problem. You
  `append()` whatever bytes arrived, then call `next()` repeatedly. It
  returns a `Request` only once a whole frame is buffered.
- It **checks the lengths before trusting them**. If a malicious client
  claims a 4 GB key, the parser rejects it instead of trying to allocate 4 GB.
  This is an important security habit.
- `Request::key` and `Request::value` are `std::string_view`s, which point
  *into* the parser's buffer without copying. That is fast, but they become
  invalid once the buffer changes. Copy them first if you need to keep them.

**Test to read:** [tests/unit/protocol_test.cpp](tests/unit/protocol_test.cpp)
shows every edge case: split frames, many frames at once, and bad input.

---

## Part 5 — Storage: the sharded map

**Read:** [src/storage/sharded_map.h](src/storage/sharded_map.h) and
[src/storage/sharded_map.cpp](src/storage/sharded_map.cpp) (about 70 lines).

The simplest thread-safe map is one `std::unordered_map` with one mutex. But
then every thread waits for every other thread. **Sharding** splits the data
into K smaller maps (shards), each with its own lock:

```
shard = hash(key) % K
```

Two threads working on keys in different shards never wait for each other.
The hash is **FNV-1a**, a simple, well-known hash function (see `fnv1a64`).

Each shard uses a `std::shared_mutex`, so many GETs on the same shard can still
run together.

**Test to read:** [tests/unit/storage_test.cpp](tests/unit/storage_test.cpp)
and [tests/stress_test.cpp](tests/stress_test.cpp), where 8 threads hammer the
map at the same time.

---

## Part 6 — The write-ahead log (WAL)

**Read:** [src/wal/wal.h](src/wal/wal.h) (the comments explain the file
format), then [src/wal/wal.cpp](src/wal/wal.cpp). Also see
[src/wal/crc32.cpp](src/wal/crc32.cpp).

**The problem:** the map lives in RAM, so a crash loses everything.

**The solution:** before applying a SET or DEL to the map, append a
**record** describing it to a file. On startup, **replay** the file from the
beginning to rebuild the map. "Write the log *before* applying the change" is
where the name *write-ahead* comes from.

Each record looks like this:

```
header:  magic | payload_len | crc32(payload)      (12 bytes)
payload: op | key_len | value_len | key | value
```

The **CRC32** is a checksum. If the server crashed halfway through writing a
record (a "torn write"), the checksum won't match. Replay then stops there and
the damaged tail is cut off (`ftruncate`).

### Group commit (the clever part)
`fsync` is slow. If 50 threads each did their own fsync, they would wait in
line. Instead:
1. Each thread puts its record in a shared `queue_` (`append_set` / `append_del`).
2. One **flusher thread** (`flusher_loop`) takes *everything* in the queue,
   writes it with one `write()`, and does **one** `fdatasync`.
3. Every thread in that batch is then woken up together.

This turns 50 slow disk operations into 1. Sequence numbers (`next_seq_`,
`flushed_seq_`) tell each waiting thread whether its record is included yet.

**The catch:** batching only happens if other threads can *enqueue* while a
sync is running. `KvHandler` therefore holds its `apply_mtx_` only to append
the record and apply it to the map, then waits for the fsync with no lock held
(`wait_durable`). An earlier version held the mutex during the wait, which
quietly made every SET pay for its own fsync. A test in
[tests/unit/regression_test.cpp](tests/unit/regression_test.cpp) counts
fdatasyncs so this cannot come back unnoticed.

### The three policies
| Policy | When SET returns | Survives a process crash? | Survives a power loss? |
|--------|------------------|---------------------------|------------------------|
| `always` | after fsync | yes | yes |
| `interval` | immediately; fsync every N ms | yes | loses up to N ms |
| `never` | immediately; no fsync | yes (page cache) | no |

**Tests to read:** [tests/unit/wal_test.cpp](tests/unit/wal_test.cpp), and
the impressive
[tests/integration/recovery_test.cpp](tests/integration/recovery_test.cpp),
which really kills a writer process with `SIGKILL` at random moments and checks
that no acknowledged data is lost.

---

## Part 7 — Networking

**Read, in this order:**
1. [src/net/socket_utils.cpp](src/net/socket_utils.cpp): creating a listening socket.
2. [src/net/event_loop.cpp](src/net/event_loop.cpp): a tiny wrapper around epoll.
3. [src/net/connection.h](src/net/connection.h): the state kept for each client.
4. [src/net/server.cpp](src/net/server.cpp): the acceptor thread.
5. [src/net/worker.cpp](src/net/worker.cpp): the heart of it all.

### How a connection arrives
1. The acceptor thread calls `accept4()` and gets a new fd.
2. It picks a worker **round-robin** (0, 1, 2, 3, 0, 1, …) and calls
   `worker.adopt_fd(fd)`.
3. `adopt_fd` puts the fd in a mutex-protected `pending_fds_` list, then
   writes to an **eventfd**. An eventfd is a tiny counter that epoll can
   watch, and it is used here as a doorbell to wake the worker.
4. The worker wakes up, sees the doorbell, and registers the fd with its own
   epoll (`register_pending`).

From then on, **only that worker ever touches that connection**, so
`Connection` needs no locks.

### Life of a single request (follow it in the code)
1. `Worker::run` gets an event from `epoll_wait`.
2. `service_event` calls `do_read`, which reads until `EAGAIN` and feeds the
   bytes to `c->parser`.
3. `process_requests` calls `parser.next()` repeatedly and passes each request
   to `handler_->handle(...)`, which is `KvHandler::handle` in
   [src/server/kv_handler.cpp](src/server/kv_handler.cpp).
4. The handler does the GET/SET/DEL (logging to the WAL first for writes) and
   appends the encoded response to `c->out`.
5. `do_flush` `send()`s `c->out`. If the socket is full (`EAGAIN`), the worker
   asks epoll to also report when the socket is writable again (`EPOLLOUT`)
   and finishes the send later.

### Safety features worth noticing
- **Backpressure:** if a client sends requests but never reads the answers,
  `c->out` grows. Past 64 MiB, the worker disconnects that client
  (`kMaxOutBytes`).
- **Deferred deletion:** a closed connection is not freed immediately. It
  goes into `closed_list_` and is freed at the end of the batch
  (`reap_closed`), because other events in the same batch may still point at
  it.

**Test to read:**
[tests/integration/server_test.cpp](tests/integration/server_test.cpp) starts
a real server and talks to it over real sockets.

---

## Part 8 — Startup and shutdown (`main.cpp`)

**Read:** [src/server/main.cpp](src/server/main.cpp) and
[src/server/config.cpp](src/server/config.cpp).

The order of operations matters:
1. Parse the command-line flags.
2. Block SIGINT/SIGTERM (Ctrl-C) so that it can be handled calmly later.
3. Create the map, then **replay the WAL into it**, before accepting any
   client.
4. Start the server threads.
5. `sigwait()`: sleep until Ctrl-C arrives.
6. `server.stop()`, then the WAL flushes and closes when its destructor runs.

---

## Part 9 — The bugs that were fixed (great learning material)

Each of these was found by reading the code, then pinned down with a test
that fails on the old code and passes on the new code. The tests live next to
the code they cover: `tests/unit/wal_test.cpp`, `protocol_test.cpp`,
`storage_test.cpp`, `regression_test.cpp` and
`tests/integration/server_test.cpp`. Studying them teaches you the
classic mistakes in systems programming.

| # | Where | Bug | Lesson |
|---|-------|-----|--------|
| 1 | `wal.cpp` replay | Replay used a fixed 64 KiB buffer. Any record larger than that (values up to 16 MiB are allowed) looked like a torn tail, and the server then **truncated the log**, deleting saved data on restart. | Never assume data fits a fixed buffer. Recovery code needs the most careful testing of all. |
| 2 | `wal.cpp` replay | `9 + klen + vlen` was computed in 32 bits, so huge lengths could *wrap around* and pass the check, which led to reading far past the buffer. | Watch for **integer overflow** when doing arithmetic on untrusted lengths. |
| 3 | `wal.cpp` flusher | The flusher updated `flushed_seq_` and notified waiters **without holding the mutex**. A waiter could check, see "not yet", and then fall asleep just *after* the notification, a **lost wakeup**. Its SET could hang until some unrelated later write arrived. | With condition variables, change the shared state *while holding the mutex*. |
| 4 | `kv_handler.cpp` | If the WAL broke (disk full), writes silently stopped being logged, but clients were still told "OK". | Never acknowledge something you did not actually do. Errors must reach the client. |
| 5 | `event_loop.cpp` | `wait()` shrank the events buffer to the number of events returned, and that size is the next call's limit. After one quiet moment, each worker could only handle **1 event per wakeup**, a hidden performance cliff. | Be careful when a function's output buffer also acts as its input. |
| 6 | `worker.cpp` | A client closed earlier in a batch frees its fd number, and a new client can get that same number. It was registered before the old entry was removed, so `emplace` failed and the new `Connection` was freed while epoll still pointed at it: a **use-after-free**. | File descriptor numbers get reused. Order of cleanup matters. |
| 7 | `worker.cpp` | Connections handed to a worker but not yet registered were never closed on shutdown (an fd leak). | Every resource needs an owner on *every* path, including shutdown. |
| 8 | `main.cpp` | Shutdown used a signal handler plus `while (!flag) pause();`. A Ctrl-C arriving between the check and `pause()` was lost and the server hung. Replaced with `pthread_sigmask` and `sigwait`. | Signals plus threads are tricky; `sigwait` is the standard safe pattern. |
| 9 | `config.cpp` | `--port 70000` was silently cut down to 16 bits (port 4464). Bad numbers called `exit()` from inside the parser. | Validate ranges, and let errors flow back to the caller. |
| 10 | `main.cpp`/`kv_handler.cpp` | `STATS` printed `threads 0` when the default thread count was used. STATS could also read past its buffer if the output was ever too long. | Report the real values, and remember that `snprintf` returns the length it *wanted* to write. |
| 12 | `kv_handler.cpp` | `apply_mtx_` was held while `log_set()` waited for `fdatasync` under `fsync=always`. No other writer could enqueue during a sync, so every SET paid for its own fsync and group commit never happened. Fixed by splitting the WAL call into `append_*` + `wait_durable` and waiting outside the lock. | A lock held across slow I/O silently serializes everything behind it. Check what each lock covers, not just that it exists. |
| 11 | `load_gen.cpp` | The percentiles claimed to be "nearest-rank" but used a different formula. | Make the code match the documentation (and your benchmark claims). |

---

## Part 10 — Suggested reading order (a checklist)

- [ ] Part 2 concepts (look up anything unfamiliar)
- [ ] `docs/PROTOCOL.md` → `src/protocol/*` → `tests/unit/protocol_test.cpp`
- [ ] `src/storage/*` → `tests/unit/storage_test.cpp`
- [ ] `src/wal/wal.h` → `src/wal/wal.cpp` → `tests/unit/wal_test.cpp`
- [ ] `src/net/*` in the order given in Part 7
- [ ] `src/server/kv_handler.cpp` → `src/server/main.cpp`
- [ ] `docs/DESIGN.md`, which explains *why* each design was chosen
- [ ] `docs/BENCHMARKS.md`, which compares the server with Redis
- [ ] Part 9: open each bug's test and fix side by side

---

## Part 11 — Exercises (do them, it's the fastest way to learn)

Start easy and go in order. Rebuild and run `ctest` after each one.

1. **Add a counter.** Count how many GETs miss (key not found) and show it in
   `STATS`. *(Touches: `stats.h`, `kv_handler.cpp`.)*
2. **Add an `EXISTS` command.** Use a new opcode 7 that returns `Ok` or
   `NotFound` without returning the value. *(Touches: `protocol.h`,
   `is_valid_opcode`, `kv_handler.cpp`; add a test to `protocol_test.cpp`.)*
3. **Break something on purpose.** Remove the `std::unique_lock` in
   `ShardedMap::set`, build with `-DKV_SANITIZE=thread`, and run
   `stress_test`. Watch ThreadSanitizer report the data race. Then restore it.
4. **Watch a torn write being repaired.** Run the server, SET a few keys, stop
   it, chop a few bytes off the end of `wal.log` with
   `truncate -s -3 wal.log`, and restart. Which keys survive, and why?
5. **Measure the policies.** Run the benchmark with `--fsync always`, then
   with `interval`, then with `never`. Explain the differences using Part 6.
6. **Harder: add `APPEND key value`.** It needs a new opcode, a new WAL record
   type (and replay support), and tests. This touches every layer, so if you
   can do it you understand the whole project.

---

## Glossary

| Term | Meaning |
|------|---------|
| **fd** (file descriptor) | the number Linux uses to identify an open file or socket |
| **epoll** | Linux API for watching many fds at once |
| **edge-triggered** | epoll reports only *changes*, so you must read until `EAGAIN` |
| **EAGAIN** | "nothing available right now, try later" (non-blocking I/O) |
| **eventfd** | a counter fd, used here as a doorbell between threads |
| **mutex** | lock that lets only one thread in at a time |
| **shared_mutex** | lock allowing many readers or one writer |
| **atomic** | variable that is safe to use from many threads without a lock |
| **condition variable** | lets a thread sleep until another thread signals it |
| **data race** | two threads touching the same data at the same time, with at least one writing |
| **shard** | one slice of the data, with its own lock |
| **WAL** | write-ahead log: record changes on disk *before* applying them |
| **fsync / fdatasync** | force written file data onto the physical disk |
| **group commit** | many writers share one fsync |
| **CRC32** | checksum used to detect corrupted data |
| **torn write** | a write cut off halfway, for example by a crash |
| **backpressure** | slowing down or dropping a client that sends faster than it reads |
| **use-after-free** | using memory after it has been released; a serious bug |
| **ASan / TSan** | compiler tools that detect memory bugs and data races at runtime |
| **big-endian** | most significant byte first ("network byte order") |
