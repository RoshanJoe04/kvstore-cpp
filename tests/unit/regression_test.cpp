// Regression tests: each TEST_CASE reproduces one specific bug and fails on
// the code before its fix. Every assertion checks the exact behaviour the bug
// broke.

#include <getopt.h>
#include <unistd.h>

#include <atomic>
#include <cstdint>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "catch.hpp"
#include "common/fsync_policy.h"
#include "protocol/protocol.h"
#include "server/config.h"
#include "server/kv_handler.h"
#include "server/stats.h"
#include "storage/sharded_map.h"
#include "wal/wal.h"

namespace {

std::string tmp_path(const char* tag) {
  return "/tmp/kv_regress_" + std::string(tag) + "_" +
         std::to_string(::getpid()) + ".log";
}

struct FileCleanup {
  std::string path;
  explicit FileCleanup(std::string p) : path(std::move(p)) { ::unlink(path.c_str()); }
  ~FileCleanup() { ::unlink(path.c_str()); }
};

bool parse(std::vector<std::string> args, kv::Config& cfg) {
  std::vector<char*> argv;
  for (std::string& a : args) argv.push_back(a.data());
  argv.push_back(nullptr);
  optind = 0;  // glibc: fully reinitialize getopt between calls
  return kv::parse_args(static_cast<int>(args.size()), argv.data(), cfg);
}

kv::protocol::Status run_set(kv::KvHandler& h, const std::string& key,
                             const std::string& val) {
  std::vector<char> wire;
  kv::protocol::encode_request(wire, kv::protocol::Opcode::Set, 0, key, val);
  kv::protocol::FrameParser p(1024, 1024);
  p.append(wire.data(), wire.size());
  auto req = p.next();
  std::vector<char> out;
  bool quit = false;
  h.handle(*req, &out, &quit);
  size_t used = 0;
  auto resp = kv::protocol::decode_response(out.data(), out.size(), used);
  return resp.valid ? resp.status : kv::protocol::Status::Error;
}

}  // namespace

// Bug: KvHandler held apply_mtx_ across log_set(), and under fsync=always
// log_set() blocks until fdatasync completes. Other writers could not enqueue
// while a sync was in flight, so every SET paid for its own fdatasync and
// group commit never happened through the server (exactly one sync per
// write). Also checks that apply order still equals WAL order by replaying
// the log and comparing it with the live map.
TEST_CASE("concurrent SETs under fsync=always share fdatasyncs",
          "[regression][wal][handler]") {
  const std::string path = tmp_path("groupcommit");
  FileCleanup cleanup(path);
  constexpr int kThreads = 8;
  constexpr int kPerThread = 40;
  constexpr int kKeys = 5;  // few keys: concurrent SETs collide on purpose

  kv::storage::ShardedMap store(4);
  kv::Config cfg;
  kv::ServerStats stats;
  uint64_t syncs = 0;
  {
    kv::wal::Writer w(path, kv::FsyncPolicy::Always, 10);
    REQUIRE(w.open(nullptr, nullptr));
    kv::KvHandler h(&store, &cfg, &stats, &w);

    std::atomic<int> not_ok{0};
    std::vector<std::thread> pool;
    for (int t = 0; t < kThreads; ++t) {
      pool.emplace_back([&, t] {
        for (int i = 0; i < kPerThread; ++i) {
          const std::string key = "k" + std::to_string(i % kKeys);
          const std::string val = std::to_string(t) + ":" + std::to_string(i);
          if (run_set(h, key, val) != kv::protocol::Status::Ok) ++not_ok;
        }
      });
    }
    for (std::thread& th : pool) th.join();
    REQUIRE(not_ok.load() == 0);
    syncs = w.sync_count();
  }

  INFO("fdatasyncs: " << syncs << " for " << kThreads * kPerThread << " writes");
  REQUIRE(syncs > 0);
  REQUIRE(syncs < static_cast<uint64_t>(kThreads * kPerThread));

  kv::storage::ShardedMap replayed(4);
  const auto r = kv::wal::replay(
      path, [&](uint8_t op, std::string_view k, std::string_view v) {
        if (op == kv::wal::kOpSet) {
          replayed.set(std::string(k), std::string(v));
        } else {
          replayed.del(std::string(k));
        }
      });
  REQUIRE(r.records == static_cast<uint64_t>(kThreads * kPerThread));
  for (int i = 0; i < kKeys; ++i) {
    const std::string key = "k" + std::to_string(i);
    std::string live, from_log;
    REQUIRE(store.get(key, live));
    REQUIRE(replayed.get(key, from_log));
    REQUIRE(live == from_log);
  }
}

// Bug: a malformed numeric flag made parse_args() call std::exit(2) from
// inside the parser, so callers (and tests) could not handle the error.
TEST_CASE("parse_args returns false on malformed numeric flags",
          "[regression][config]") {
  kv::Config cfg;
  REQUIRE_FALSE(parse({"kvserver", "--port", "abc"}, cfg));
  REQUIRE_FALSE(parse({"kvserver", "--threads", "-3"}, cfg));
  REQUIRE_FALSE(parse({"kvserver", "--fsync-interval-ms", "99999999999"}, cfg));
  REQUIRE_FALSE(parse({"kvserver", "--max-key-len", "12x"}, cfg));
  REQUIRE_FALSE(parse({"kvserver", "--port", "70000"}, cfg));
  kv::Config ok;
  REQUIRE(parse({"kvserver", "--port", "65535", "--threads", "3"}, ok));
  REQUIRE(ok.port == 65535);
  REQUIRE(ok.threads == 3);
}
