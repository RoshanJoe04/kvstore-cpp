#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "common/fsync_policy.h"

namespace kv::wal {

// ---------------------------------------------------------------------------
// On-disk record layout (all integers LITTLE-endian; this is a local-disk
// format, so we trade network byte order for memcpy-speed encoding):
//
//   header (12 bytes):  u32 magic | u32 payload_len | u32 crc32(payload)
//   payload:            u8 op | u32 key_len | u32 value_len | key | value
//
// op: 0 = SET, 1 = DEL. The CRC lets recovery distinguish a torn or corrupted
// tail from valid data: replay stops at the first bad record and everything
// from that offset on is truncated.
// ---------------------------------------------------------------------------
using ReplayFn =
    std::function<void(uint8_t op, std::string_view key, std::string_view value)>;

constexpr uint32_t kRecordMagic = 0x314C4157u;  // "WAL1" as little-endian
constexpr size_t kHeaderSize = 12;
constexpr uint32_t kMaxPayloadLen = 128u << 20;  // sanity cap for replay
constexpr uint8_t kOpSet = 0;
constexpr uint8_t kOpDel = 1;

// Appends one encoded record to `out` (used by Writer and by tests/tools).
void encode_record(std::string& out, uint8_t op, std::string_view key,
                   std::string_view value);

struct ReplayResult {
  // Bytes consumed as valid records. Anything after this in the file is torn,
  // corrupted, or trailing garbage.
  uint64_t valid_end = 0;
  uint64_t records = 0;
  // True when the file exists but could not be opened or read (EACCES, EMFILE,
  // EIO, ...). valid_end is then meaningless: callers must NOT truncate.
  bool io_error = false;
};

// Reads records sequentially, invoking cb per record, until EOF or the first
// invalid/torn record. Never throws on malformed input.
ReplayResult replay(const std::string& path, const ReplayFn& cb);

// Group-commit WAL writer. Callers append records via log_set/log_del; a
// single flusher thread batches whatever is queued into one write() (and one
// fdatasync() under Always), giving concurrent callers group-commit
// semantics. With policy == Always, log_* blocks until the record is durable.
//
// Ordering: records appear in the file in enqueue order (sequence numbers are
// assigned under the queue lock). Callers that must keep apply-order identical
// to log-order should serialize their {log + apply} sections externally (the
// server's KvHandler does this).
class Writer {
 public:
  Writer(std::string path, FsyncPolicy policy, unsigned interval_ms);
  ~Writer();
  Writer(const Writer&) = delete;
  Writer& operator=(const Writer&) = delete;

  // Scans any existing file (invoking `on_replay` for each valid trailing
  // record), truncates a damaged tail, then starts the flusher thread.
  // Returns false with `err` set if the file cannot be opened/truncated.
  bool open(const ReplayFn& on_replay, std::string* err);

  // Stop the flusher after flushing what is queued. Called by the dtor too.
  void close();

  // Return false when the record was NOT accepted: the writer is broken
  // (e.g. ENOSPC), closing, or -- under FsyncPolicy::Always -- the batch
  // holding this record failed to reach disk. Callers must not acknowledge
  // the write to a client in that case.
  bool log_set(std::string_view key, std::string_view value);
  bool log_del(std::string_view key);

  // Two-phase form of log_set/log_del for callers that must order records
  // under their own lock but should not hold that lock across an fsync:
  // append_* enqueues the record and returns its sequence number (0 when it
  // was refused), wait_durable(seq) then blocks per the fsync policy and
  // returns false if the record is not known to be safely written.
  uint64_t append_set(std::string_view key, std::string_view value);
  uint64_t append_del(std::string_view key);
  bool wait_durable(uint64_t seq);

  // Sequence number known to be written to the file. Under Always it is also
  // fsynced; under Interval the fsync may still be pending (<= interval_ms).
  uint64_t flushed_seq() const noexcept {
    return flushed_seq_.load(std::memory_order_acquire);
  }

  // True if the writer hit an unrecoverable file error (e.g. ENOSPC); all
  // further log_* calls are silent no-ops.
  bool broken() const noexcept { return broken_.load(std::memory_order_acquire); }

  // Number of successful fdatasync() calls so far. Lets tests check that
  // concurrent writers really share syncs (group commit).
  uint64_t sync_count() const noexcept {
    return syncs_.load(std::memory_order_relaxed);
  }
  std::string error() const;  // copy: written by the flusher thread

 private:
  struct Staged {
    std::string bytes;
    uint64_t seq;
  };

  uint64_t append(uint8_t op, std::string_view key, std::string_view value);
  void flusher_loop();
  void fail(const char* msg);  // takes mtx_

  const std::string path_;
  const FsyncPolicy policy_;
  const unsigned interval_ms_;

  int fd_ = -1;
  std::thread thread_;

  mutable std::mutex mtx_;
  std::condition_variable cv_data_;   // wakes flusher
  std::condition_variable cv_ack_;    // wakes Always-policy waiters
  std::vector<Staged> queue_;
  uint64_t next_seq_ = 0;  // guarded by mtx_; assigned at enqueue
  bool stop_ = false;

  std::atomic<uint64_t> flushed_seq_{0};
  std::atomic<bool> broken_{false};
  std::atomic<uint64_t> syncs_{0};
  std::string error_;  // guarded by mtx_
};

}  // namespace kv::wal
