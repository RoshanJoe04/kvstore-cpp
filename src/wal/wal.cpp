#include "wal/wal.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <libgen.h>

#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <utility>

#include "wal/crc32.h"

namespace kv::wal {

namespace {

void put_u32le(std::string& out, uint32_t v) {
  out.push_back(static_cast<char>(v & 0xFFu));
  out.push_back(static_cast<char>((v >> 8) & 0xFFu));
  out.push_back(static_cast<char>((v >> 16) & 0xFFu));
  out.push_back(static_cast<char>((v >> 24) & 0xFFu));
}

uint32_t get_u32le(const char* p) {
  return static_cast<uint32_t>(static_cast<uint8_t>(p[0])) |
         (static_cast<uint32_t>(static_cast<uint8_t>(p[1])) << 8) |
         (static_cast<uint32_t>(static_cast<uint8_t>(p[2])) << 16) |
         (static_cast<uint32_t>(static_cast<uint8_t>(p[3])) << 24);
}

// write() loop over the whole buffer. Returns false on unrecoverable error.
bool write_all(int fd, const char* data, size_t len) {
  size_t off = 0;
  while (off < len) {
    const ssize_t n = ::write(fd, data + off, len - off);
    if (n > 0) {
      off += static_cast<size_t>(n);
    } else if (n < 0 && errno == EINTR) {
      continue;
    } else {
      return false;
    }
  }
  return true;
}

// fsync the directory holding `path` so a newly created (or truncated) file's
// directory entry survives a power loss; fdatasync on the file alone does not
// guarantee that.
bool fsync_parent_dir(const std::string& path) {
  std::string copy = path;
  const char* dir = ::dirname(copy.data());
  const int dfd = ::open(dir, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
  if (dfd < 0) {
    return false;
  }
  // EINVAL: the filesystem does not support syncing directories; nothing
  // more can be done there, so do not refuse to start.
  const bool ok = ::fsync(dfd) == 0 || errno == EINVAL;
  ::close(dfd);
  return ok;
}

}  // namespace

void encode_record(std::string& out, uint8_t op, std::string_view key,
                   std::string_view value) {
  std::string payload;
  payload.reserve(9 + key.size() + value.size());
  payload.push_back(static_cast<char>(op));
  put_u32le(payload, static_cast<uint32_t>(key.size()));
  put_u32le(payload, static_cast<uint32_t>(value.size()));
  payload.append(key);
  payload.append(value);

  out.reserve(out.size() + kHeaderSize + payload.size());
  put_u32le(out, kRecordMagic);
  put_u32le(out, static_cast<uint32_t>(payload.size()));
  put_u32le(out, crc32(payload.data(), payload.size()));
  out.append(payload);
}

ReplayResult replay(const std::string& path, const ReplayFn& cb) {
  ReplayResult res;
  const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC);
  if (fd < 0) {
    // Only a missing file means "nothing to replay". Any other failure
    // (EACCES, EMFILE, ...) must be reported: treating it as an empty log
    // would make Writer::open truncate every acknowledged record away.
    res.io_error = (errno != ENOENT);
    return res;
  }

  constexpr size_t kBufCap = 64 * 1024;
  std::vector<char> buf(kBufCap);
  size_t pos = 0;   // parse cursor
  size_t end = 0;   // valid bytes in buf
  uint64_t consumed = 0;

  // Refills the buffer, preserving unconsumed bytes. Returns false at EOF
  // with no new data.
  auto refill = [&]() -> bool {
    if (pos > 0) {
      const size_t keep = end - pos;
      if (keep > 0) {
        std::memmove(buf.data(), buf.data() + pos, keep);
      }
      pos = 0;
      end = keep;
    }
    if (end == buf.size()) {
      // Buffer full of unparsed bytes: the pending record is larger than the
      // current capacity (e.g. a multi-MiB value). Grow instead of giving up,
      // otherwise recovery would treat a perfectly valid large record as a
      // torn tail and truncate it -- and everything after it -- away.
      // Growth is bounded because callers never ask for more than
      // kHeaderSize + kMaxPayloadLen bytes.
      buf.resize(buf.size() * 2);
    }
    ssize_t n;
    do {
      n = ::read(fd, buf.data() + end, buf.size() - end);
    } while (n < 0 && errno == EINTR);
    if (n < 0) {
      res.io_error = true;  // EIO etc.: not a torn tail, do not truncate
      return false;
    }
    if (n == 0) {
      return false;
    }
    end += static_cast<size_t>(n);
    return true;
  };

  auto ensure = [&](size_t want) -> bool {
    while (end - pos < want) {
      if (!refill()) {
        return false;
      }
    }
    return true;
  };

  while (true) {
    if (end - pos < kHeaderSize) {
      if (!ensure(kHeaderSize)) {
        break;  // clean EOF or truncated header: stop
      }
    }
    const char* h = buf.data() + pos;
    if (get_u32le(h) != kRecordMagic) {
      break;
    }
    const uint32_t plen = get_u32le(h + 4);
    if (plen > kMaxPayloadLen || plen < 9) {
      break;  // implausible length: treat as corruption
    }
    // Capture header fields BEFORE ensure(): a refill may compact the buffer
    // via memmove, invalidating `h`.
    const uint32_t crc_stored = get_u32le(h + 8);
    if (end - pos < kHeaderSize + plen) {
      if (!ensure(kHeaderSize + plen)) {
        break;  // torn tail mid-payload
      }
    }
    const char* p = buf.data() + pos;
    if (crc32(p + kHeaderSize, plen) != crc_stored) {
      break;  // corrupted record: stop here
    }

    const uint8_t op = static_cast<uint8_t>(p[kHeaderSize]);
    const uint32_t klen = get_u32le(p + kHeaderSize + 1);
    const uint32_t vlen = get_u32le(p + kHeaderSize + 5);
    // 64-bit sum: in 32 bits, huge klen/vlen can wrap around to equal plen
    // and the views below would point far outside the record.
    if ((op != kOpSet && op != kOpDel) ||
        uint64_t{9} + klen + vlen != plen) {
      break;  // inconsistent payload
    }

    if (cb) {
      cb(op,
         std::string_view(p + kHeaderSize + 9, klen),
         std::string_view(p + kHeaderSize + 9 + klen, vlen));
    }
    pos += kHeaderSize + plen;
    consumed += kHeaderSize + plen;
    ++res.records;
    if (pos == end) {
      pos = end = 0;  // reset for a clean refill
    }
  }

  ::close(fd);
  res.valid_end = consumed;
  return res;
}

// ---------------------------------------------------------------------------
// Writer
// ---------------------------------------------------------------------------

Writer::Writer(std::string path, FsyncPolicy policy, unsigned interval_ms)
    : path_(std::move(path)), policy_(policy), interval_ms_(interval_ms) {}

Writer::~Writer() { close(); }

bool Writer::open(const ReplayFn& on_replay, std::string* err) {
  auto set_err = [&](const char* what) {
    if (err != nullptr) {
      *err = std::string(what) + ": " + std::strerror(errno);
    }
  };
  fd_ = ::open(path_.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
  if (fd_ < 0) {
    set_err("open(w)");
    return false;
  }
  // The file may have just been created: make its directory entry durable
  // before any record written to it is acknowledged.
  if (!fsync_parent_dir(path_)) {
    set_err("fsync(wal dir)");
    ::close(fd_);
    fd_ = -1;
    return false;
  }

  // Single-pass recovery: find where valid records end, drop any garbage.
  const ReplayResult r = replay(path_, on_replay);
  if (r.io_error) {
    // Refuse to start rather than truncate a log we could not fully read.
    set_err("read(wal)");
    ::close(fd_);
    fd_ = -1;
    return false;
  }
  struct stat st{};
  if (::fstat(fd_, &st) != 0) {
    // Without the size we cannot tell whether a damaged tail must be cut;
    // appending after garbage would make every new record unreachable.
    set_err("fstat");
    ::close(fd_);
    fd_ = -1;
    return false;
  }
  if (static_cast<uint64_t>(st.st_size) > r.valid_end) {
    if (::ftruncate(fd_, static_cast<off_t>(r.valid_end)) != 0 ||
        ::fsync(fd_) != 0) {
      set_err("ftruncate");
      ::close(fd_);
      fd_ = -1;
      return false;
    }
  }

  thread_ = std::thread([this] { flusher_loop(); });
  return true;
}

void Writer::close() {
  {
    std::lock_guard<std::mutex> lock(mtx_);
    if (stop_) {
      return;
    }
    stop_ = true;
  }
  cv_data_.notify_all();
  cv_ack_.notify_all();
  if (thread_.joinable()) {
    thread_.join();
  }
  if (fd_ >= 0) {
    ::close(fd_);
    fd_ = -1;
  }
}

void Writer::fail(const char* msg) {
  // Takes mtx_: error_ is read by error() on other threads, and Always-policy
  // waiters test broken_ under mtx_ (see the lost-wakeup note in
  // flusher_loop). Callers must not hold mtx_.
  std::lock_guard<std::mutex> lock(mtx_);
  if (broken_.load(std::memory_order_relaxed)) {
    return;
  }
  error_ = msg;
  broken_.store(true, std::memory_order_release);
}

std::string Writer::error() const {
  std::lock_guard<std::mutex> lock(mtx_);
  return error_;
}

uint64_t Writer::append(uint8_t op, std::string_view key,
                        std::string_view value) {
  if (broken_.load(std::memory_order_acquire)) {
    return 0;
  }

  // Replay rejects payloads above kMaxPayloadLen as corruption (and the u32
  // length field would wrap above 4 GiB), so a record that large would be
  // acknowledged now and then truncated away -- with everything after it --
  // on the next restart. Refuse it up front instead.
  if (uint64_t{9} + key.size() + value.size() > kMaxPayloadLen) {
    return 0;
  }

  Staged s;
  encode_record(s.bytes, op, key, value);

  uint64_t my_seq = 0;
  {
    std::lock_guard<std::mutex> lock(mtx_);
    if (stop_) {
      return 0;  // closing: record dropped
    }
    my_seq = ++next_seq_;
    s.seq = my_seq;
    queue_.push_back(std::move(s));
  }
  cv_data_.notify_one();
  return my_seq;
}

bool Writer::wait_durable(uint64_t seq) {
  if (seq == 0) {
    return false;  // append() refused the record
  }
  if (policy_ != FsyncPolicy::Always) {
    return !broken_.load(std::memory_order_acquire);
  }
  // Group-commit wait: released when this record's batch has been fsynced.
  std::unique_lock<std::mutex> lock(mtx_);
  cv_ack_.wait(lock, [&] {
    return flushed_seq_.load(std::memory_order_acquire) >= seq ||
           broken_.load(std::memory_order_acquire);
  });
  // A failed fdatasync still publishes flushed_seq_, so check broken_ too.
  return !broken_.load(std::memory_order_acquire);
}

uint64_t Writer::append_set(std::string_view key, std::string_view value) {
  return append(kOpSet, key, value);
}

uint64_t Writer::append_del(std::string_view key) {
  return append(kOpDel, key, {});
}

bool Writer::log_set(std::string_view key, std::string_view value) {
  return wait_durable(append_set(key, value));
}

bool Writer::log_del(std::string_view key) {
  return wait_durable(append_del(key));
}

void Writer::flusher_loop() {
  std::unique_lock<std::mutex> lock(mtx_);
  using Clock = std::chrono::steady_clock;
  Clock::time_point last_sync = Clock::now();
  bool unsynced_writes = false;

  // Sync helper: caller must NOT hold the mutex (it is released around I/O
  // so a slow disk never blocks producers).
  auto sync_unlocked = [&]() -> bool {
    const bool ok = ::fdatasync(fd_) == 0;
    if (ok) {
      syncs_.fetch_add(1, std::memory_order_relaxed);
    } else {
      fail("fdatasync failed");
    }
    unsynced_writes = false;
    last_sync = Clock::now();
    return ok;
  };

  while (true) {
    if (policy_ == FsyncPolicy::Interval && unsynced_writes) {
      // Deadline is relative to the LAST sync, so unsynced data never waits
      // longer than interval_ms_. When nothing is pending, sleep until data
      // arrives instead of waking on a timer (interval 0 used to spin).
      cv_data_.wait_until(
          lock, last_sync + std::chrono::milliseconds(interval_ms_),
          [this] { return stop_ || !queue_.empty(); });
    } else {
      cv_data_.wait(lock, [this] { return stop_ || !queue_.empty(); });
    }

    if (queue_.empty()) {
      if (stop_) {
        lock.unlock();
        if (unsynced_writes && policy_ != FsyncPolicy::Never) {
          sync_unlocked();
        }
        break;
      }
      // Interval timer with an empty queue: flush outstanding writes to
      // stable storage even when no new records arrived.
      if (unsynced_writes && policy_ == FsyncPolicy::Interval) {
        lock.unlock();
        sync_unlocked();
        lock.lock();
      }
      continue;
    }

    // Gather the whole queue into one contiguous batch: group commit.
    std::string batch;
    size_t total = 0;
    for (const Staged& s : queue_) {
      total += s.bytes.size();
    }
    batch.reserve(total);
    uint64_t max_seq = 0;
    for (Staged& s : queue_) {
      batch.append(s.bytes);
      max_seq = s.seq;
    }
    queue_.clear();

    if (broken_.load(std::memory_order_acquire)) {
      // A previous write/sync failed and may have left a torn record in the
      // file. Anything written after it would be unreachable by replay, so
      // stop doing I/O: drop the batch and release its waiters (append()
      // already refuses new records, this covers ones queued before).
      flushed_seq_.store(max_seq, std::memory_order_release);
      cv_ack_.notify_all();
      continue;
    }

    lock.unlock();
    if (!write_all(fd_, batch.data(), batch.size())) {
      fail("WAL write failed");  // sets broken_ under mtx_
      lock.lock();
      cv_ack_.notify_all();  // release Always-policy waiters
      continue;
    }
    unsynced_writes = true;

    // Sync decision: Always always syncs before acknowledging; Interval
    // amortizes fsyncs at interval_ms_ boundaries; Never never touches disk
    // barriers.
    const bool sync_now =
        policy_ == FsyncPolicy::Always ||
        (policy_ == FsyncPolicy::Interval &&
         Clock::now() - last_sync >= std::chrono::milliseconds(interval_ms_));
    if (sync_now) {
      sync_unlocked();
    }

    // Publish AFTER the durability barrier so an Always waiter's return
    // genuinely means "on disk". The store must happen under mtx_: a waiter
    // evaluates its predicate while holding mtx_, so publishing (and
    // notifying) without it can land between that check and the waiter
    // blocking -- a lost wakeup that leaves the writer stuck until some
    // unrelated later batch, or forever if none comes.
    lock.lock();
    flushed_seq_.store(max_seq, std::memory_order_release);
    cv_ack_.notify_all();
  }
}

}  // namespace kv::wal
