#pragma once

#include <condition_variable>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>

#include "net/request_handler.h"
#include "protocol/protocol.h"
#include "server/config.h"
#include "server/stats.h"
#include "storage/sharded_map.h"
#include "wal/wal.h"

namespace kv {

// Executes protocol requests against the ShardedMap. One instance is shared
// by all workers; thread-safety comes from the map's per-shard locks and the
// atomics in ServerStats.
//
// Durability: when a WAL writer is attached, SET/DEL are logged *before*
// being applied to the map, and a write is applied (and acknowledged) only
// once the WAL says it may be: immediately for interval/never, after its
// batch is fdatasynced for always. Map apply order always equals WAL order,
// so the post-recovery state matches what clients observed.
//
// Two locks keep that order without serializing the durability wait:
//   apply_mtx_  held only to enqueue the record and take a ticket, so ticket
//               order == WAL order. Never held while waiting for a sync --
//               otherwise no other writer could enqueue during an fsync and
//               group commit could never batch anything.
//   turn_mtx_   a ticket turnstile: writers apply strictly in ticket order
//               after their durability wait returns.
class KvHandler : public net::RequestHandler {
 public:
  KvHandler(storage::ShardedMap* store, const Config* cfg, ServerStats* stats,
            wal::Writer* wal = nullptr)
      : store_(store), cfg_(cfg), stats_(stats), wal_(wal) {}

  void handle(const protocol::Request& req, std::vector<char>* out,
              bool* quit) override;

 private:
  void do_stats(std::vector<char>* out);
  // Logs one mutation, waits for durability outside apply_mtx_, then runs
  // `apply` in WAL order. Returns false (nothing applied) if the write could
  // not be logged durably.
  bool log_then_apply(uint8_t op, const std::string& key,
                      const std::string& value,
                      const std::function<void()>& apply);

  storage::ShardedMap* store_;
  const Config* cfg_;
  ServerStats* stats_;
  wal::Writer* wal_;
  // Orders {WAL enqueue, ticket}; see the class comment.
  std::mutex apply_mtx_;
  uint64_t next_ticket_ = 0;  // guarded by apply_mtx_
  std::mutex turn_mtx_;
  std::condition_variable turn_cv_;
  uint64_t now_serving_ = 0;  // guarded by turn_mtx_
};

}  // namespace kv
