#pragma once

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
// Durability: when a WAL writer is attached, SET/DEL are enqueued in the log
// *before* being applied to the map, and the {enqueue, apply} pair is
// serialized through apply_mtx_ so the map's post-recovery state always
// matches WAL order. The wait for durability (fsync=always) happens after
// apply_mtx_ is released so concurrent writers share one group commit; a
// client is only acknowledged once its record is durable. (Other clients may
// read the value during that short window, before the fsync completes.)
class KvHandler : public net::RequestHandler {
 public:
  KvHandler(storage::ShardedMap* store, const Config* cfg, ServerStats* stats,
            wal::Writer* wal = nullptr)
      : store_(store), cfg_(cfg), stats_(stats), wal_(wal) {}

  void handle(const protocol::Request& req, std::vector<char>* out,
              bool* quit) override;

 private:
  void do_stats(std::vector<char>* out);

  storage::ShardedMap* store_;
  const Config* cfg_;
  ServerStats* stats_;
  wal::Writer* wal_;
  // Serializes {WAL log, map apply} so WAL order == apply order.
  std::mutex apply_mtx_;
};

}  // namespace kv
