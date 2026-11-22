#include "server/kv_handler.h"

#include <algorithm>
#include <cstdio>

#include "version.h"

namespace kv {

namespace {
constexpr const char* kWalFailedMsg = "write-ahead log unavailable";
}  // namespace

void KvHandler::handle(const protocol::Request& req, std::vector<char>* out,
                       bool* quit) {
  using protocol::Opcode;
  using protocol::Status;

  switch (req.opcode) {
    case Opcode::Get: {
      stats_->gets.fetch_add(1, std::memory_order_relaxed);
      std::string value;
      if (store_->get(std::string(req.key), value)) {
        protocol::encode_response(*out, Status::Ok, value);
      } else {
        protocol::encode_response(*out, Status::NotFound, "");
      }
      break;
    }
    case Opcode::Set: {
      stats_->sets.fetch_add(1, std::memory_order_relaxed);
      std::string key(req.key);
      std::string value(req.value);
      if (wal_ != nullptr) {
        std::lock_guard<std::mutex> lock(apply_mtx_);
        if (!wal_->log_set(key, value)) {
          // Never acknowledge (or apply) a write that is not in the log.
          protocol::encode_response(*out, Status::Error, kWalFailedMsg);
          break;
        }
        store_->set(key, std::move(value));
      } else {
        store_->set(key, std::move(value));
      }
      protocol::encode_response(*out, Status::Ok, "");
      break;
    }
    case Opcode::Del: {
      stats_->dels.fetch_add(1, std::memory_order_relaxed);
      std::string key(req.key);
      bool removed = false;
      if (wal_ != nullptr) {
        std::lock_guard<std::mutex> lock(apply_mtx_);
        if (!wal_->log_del(key)) {
          protocol::encode_response(*out, Status::Error, kWalFailedMsg);
          break;
        }
        removed = store_->del(key);
      } else {
        removed = store_->del(key);
      }
      if (removed) {
        protocol::encode_response(*out, Status::Ok, "");
      } else {
        protocol::encode_response(*out, Status::NotFound, "");
      }
      break;
    }
    case Opcode::Ping: {
      stats_->pings.fetch_add(1, std::memory_order_relaxed);
      protocol::encode_response(*out, Status::Ok, "");
      break;
    }
    case Opcode::Stats: {
      do_stats(out);
      break;
    }
    case Opcode::Quit: {
      stats_->quits.fetch_add(1, std::memory_order_relaxed);
      protocol::encode_response(*out, Status::Ok, "");
      *quit = true;
      break;
    }
  }
}

void KvHandler::do_stats(std::vector<char>* out) {
  char buf[640];
  const int n = std::snprintf(
      buf, sizeof(buf),
      "version %s\n"
      "uptime_s %llu\n"
      "threads %u\n"
      "shards %zu\n"
      "keys %zu\n"
      "gets %llu\n"
      "sets %llu\n"
      "dels %llu\n"
      "pings %llu\n"
      "quits %llu\n"
      "wal_enabled %s\n"
      "wal_policy %s\n"
      "wal_flushed_seq %llu\n",
      kv::kv_version_string(),
      static_cast<unsigned long long>(stats_->uptime_seconds()),
      cfg_->threads,
      store_->shard_count(),
      store_->size(),
      static_cast<unsigned long long>(stats_->gets.load()),
      static_cast<unsigned long long>(stats_->sets.load()),
      static_cast<unsigned long long>(stats_->dels.load()),
      static_cast<unsigned long long>(stats_->pings.load()),
      static_cast<unsigned long long>(stats_->quits.load()),
      wal_ != nullptr ? "yes" : "no",
      fsync_policy_name(cfg_->fsync),
      wal_ != nullptr
          ? static_cast<unsigned long long>(wal_->flushed_seq())
          : 0ULL);
  if (n < 0) {
    protocol::encode_response(*out, protocol::Status::Error, "stats failed");
    return;
  }
  // snprintf returns the length it *wanted*; never read past the buffer.
  const size_t len = std::min(static_cast<size_t>(n), sizeof(buf) - 1);
  protocol::encode_response(*out, protocol::Status::Ok,
                            std::string_view(buf, len));
}

}  // namespace kv
