#include "wal/wal.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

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
    return res;  // no file yet: nothing to replay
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
      return false;  // buffer full of unparsed bytes: record exceeds capacity
    }
    ssize_t n;
    do {
      n = ::read(fd, buf.data() + end, buf.size() - end);
    } while (n < 0 && errno == EINTR);
    if (n <= 0) {
      return false;
    }
    end += static_cast<size_t>(n);
    return true;
  };

  auto ensure = [&](size_t want) -> bool {
    // Records may be far larger than the initial buffer (values up to the
    // server's max-value-len). Grow so a whole record always fits; a fixed
    // buffer made big records look like a torn tail, and Writer::open then
    // truncated the file there -- silently deleting acknowledged data.
    if (want > buf.size()) {
      if (pos > 0) {
        const size_t keep = end - pos;
        std::memmove(buf.data(), buf.data() + pos, keep);
        pos = 0;
        end = keep;
      }
      buf.resize(want);
    }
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
    // 64-bit sum: in 32 bits huge klen/vlen could wrap around to equal plen
    // and hand the callback views far past the end of the buffer.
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
  fd_ = ::open(path_.c_str(), O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0644);
  if (fd_ < 0) {
    if (err != nullptr) {
      *err = std::string("open(w): ") + std::strerror(errno);
    }
    return false;
  }

  // Single-pass recovery: find where valid records end, drop any garbage.
  const ReplayResult r = replay(path_, on_replay);
  struct stat st{};
  if (::fstat(fd_, &st) == 0 &&
      static_cast<uint64_t>(st.st_size) > r.valid_end) {
    if (::ftruncate(fd_, static_cast<off_t>(r.valid_end)) != 0) {
      if (err != nullptr) {
        *err = std::string("ftruncate: ") + std::strerror(errno);
      }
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

// Caller must NOT hold mtx_. Setting the flag and notifying under the mutex
// guarantees a wait_durable() waiter cannot miss the wakeup.
void Writer::fail(const char* msg) {
  {
    std::lock_guard<std::mutex> lock(mtx_);
    if (!broken_.load(std::memory_order_relaxed)) {
      error_ = msg;
      broken_.store(true, std::memory_order_release);
    }
  }
  cv_ack_.notify_all();
}

std::string Writer::error() const {
  std::lock_guard<std::mutex> lock(mtx_);
  return error_;
}

uint64_t Writer::enqueue(uint8_t op, std::string_view key,
                         std::string_view value) {
  if (broken_.load(std::memory_order_acquire)) {
    return 0;
  }

  Staged s;
  encode_record(s.bytes, op, key, value);

  uint64_t my_seq = 0;
  {
    std::lock_guard<std::mutex> lock(mtx_);
    if (stop_) {
      return 0;  // closing: not logged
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
    return false;  // never logged
  }
  if (policy_ != FsyncPolicy::Always) {
    return true;  // queued; a later I/O failure shows up via broken()
  }
  // Group-commit wait: released when this record's batch has been fsynced.
  // Every caller blocked here while one fdatasync runs is covered by the
  // next one, which is what lets concurrent writers share a sync.
  std::unique_lock<std::mutex> lock(mtx_);
  cv_ack_.wait(lock, [&] {
    return flushed_seq_.load(std::memory_order_acquire) >= seq ||
           broken_.load(std::memory_order_acquire);
  });
  return flushed_seq_.load(std::memory_order_acquire) >= seq;
}

uint64_t Writer::enqueue_set(std::string_view key, std::string_view value) {
  return enqueue(kOpSet, key, value);
}

uint64_t Writer::enqueue_del(std::string_view key) {
  return enqueue(kOpDel, key, {});
}

bool Writer::log_set(std::string_view key, std::string_view value) {
  return wait_durable(enqueue_set(key, value));
}

bool Writer::log_del(std::string_view key) {
  return wait_durable(enqueue_del(key));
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
    if (policy_ == FsyncPolicy::Interval) {
      cv_data_.wait_for(lock, std::chrono::milliseconds(interval_ms_), [this] {
        return stop_ || !queue_.empty();
      });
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

    lock.unlock();
    if (!write_all(fd_, batch.data(), batch.size())) {
      fail("WAL write failed");  // also releases Always-policy waiters
      lock.lock();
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
    bool synced_ok = true;
    if (sync_now) {
      synced_ok = sync_unlocked();
    }

    // Publish AFTER the durability barrier so an Always waiter's return
    // genuinely means "on disk". The store must happen while holding mtx_:
    // otherwise a waiter can evaluate its predicate, see the old value, and
    // go to sleep just after this notify -- a lost wakeup that left a SET
    // hanging until some unrelated later write arrived.
    lock.lock();
    if (synced_ok) {
      flushed_seq_.store(max_seq, std::memory_order_release);
    }
    cv_ack_.notify_all();
  }
}

}  // namespace kv::wal
