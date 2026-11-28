// Regression tests: each TEST_CASE reproduces one specific bug that was found
// in review and fails on the code before its fix. They are deliberately
// targeted (not smoke tests): every assertion checks the exact behaviour the
// bug broke.

#include <getopt.h>
#include <sys/eventfd.h>
#include <unistd.h>

#include <atomic>
#include <cstdint>
#include <string>
#include <thread>
#include <vector>

#include "catch.hpp"
#include "common/fsync_policy.h"
#include "net/event_loop.h"
#include "protocol/protocol.h"
#include "server/config.h"
#include "server/kv_handler.h"
#include "server/stats.h"
#include "storage/sharded_map.h"
#include "wal/crc32.h"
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

void put_u32le(std::string& out, uint32_t v) {
  for (int i = 0; i < 4; ++i) {
    out.push_back(static_cast<char>((v >> (8 * i)) & 0xFFu));
  }
}

// Calls parse_args on a fresh getopt state.
bool parse(std::vector<std::string> args, kv::Config& cfg) {
  std::vector<char*> argv;
  for (auto& a : args) {
    argv.push_back(a.data());
  }
  argv.push_back(nullptr);
  optind = 0;  // glibc: full re-initialisation of getopt
  opterr = 0;
  return kv::parse_args(static_cast<int>(args.size()), argv.data(), cfg);
}

}  // namespace

// Bug: replay() used a fixed 64 KiB buffer, so any record larger than that
// (values up to 16 MiB are allowed) stopped replay -- and Writer::open then
// truncated the file at that point, permanently deleting acknowledged data.
TEST_CASE("WAL records larger than 64 KiB survive replay and reopen",
          "[regression][wal]") {
  FileCleanup f(tmp_path("big"));
  const std::string big(200 * 1024, 'x');
  {
    kv::wal::Writer w(f.path, kv::FsyncPolicy::Always, 10);
    REQUIRE(w.open(nullptr, nullptr));
    w.log_set("small1", "a");
    w.log_set("big", big);
    w.log_set("small2", "b");
  }

  // Reopening must replay all three records and must NOT truncate the file.
  std::vector<std::string> keys;
  std::string big_seen;
  {
    kv::wal::Writer w(f.path, kv::FsyncPolicy::Always, 10);
    REQUIRE(w.open(
        [&](uint8_t, std::string_view k, std::string_view v) {
          keys.emplace_back(k);
          if (k == "big") big_seen = std::string(v);
        },
        nullptr));
  }
  REQUIRE(keys == std::vector<std::string>{"small1", "big", "small2"});
  REQUIRE(big_seen == big);

  const auto r = kv::wal::replay(f.path, nullptr);
  REQUIRE(r.records == 3);
}

// Bug: `9 + klen + vlen` was computed in uint32_t, so a record whose lengths
// wrap around to plen passed the consistency check and replay handed the
// callback a multi-GiB string_view (out-of-bounds read).
TEST_CASE("WAL replay rejects records whose lengths overflow",
          "[regression][wal]") {
  FileCleanup f(tmp_path("ovf"));
  std::string payload;
  payload.push_back(static_cast<char>(kv::wal::kOpSet));
  put_u32le(payload, 0xFFFFFFFFu);  // klen
  put_u32le(payload, 10);           // vlen; 9+klen+vlen wraps to 18
  payload.append(9, 'z');           // total payload = 18 bytes
  REQUIRE(payload.size() == 18);

  std::string rec;
  put_u32le(rec, kv::wal::kRecordMagic);
  put_u32le(rec, static_cast<uint32_t>(payload.size()));
  put_u32le(rec, kv::wal::crc32(payload.data(), payload.size()));
  rec += payload;
  FILE* fp = std::fopen(f.path.c_str(), "wb");
  REQUIRE(fp != nullptr);
  std::fwrite(rec.data(), 1, rec.size(), fp);
  std::fclose(fp);

  uint64_t calls = 0;
  const auto r = kv::wal::replay(
      f.path, [&](uint8_t, std::string_view, std::string_view) { ++calls; });
  REQUIRE(calls == 0);
  REQUIRE(r.records == 0);
  REQUIRE(r.valid_end == 0);
}

// Bug: EventLoop::wait() resized the caller's buffer down to the number of
// events returned, and that size is used as maxevents next time -- so after a
// single 1-event wakeup the worker could only ever see 1 event per epoll_wait.
TEST_CASE("EventLoop::wait does not shrink its event capacity",
          "[regression][net]") {
  kv::net::EventLoop loop;
  int fds[3];
  for (int& fd : fds) {
    fd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    REQUIRE(fd >= 0);
    REQUIRE(loop.add(fd, EPOLLIN, &fd));  // level-triggered
  }
  const uint64_t one = 1;
  REQUIRE(::write(fds[0], &one, sizeof(one)) == sizeof(one));

  std::vector<epoll_event> events(16);
  REQUIRE(loop.wait(&events, 100) == 1);

  REQUIRE(::write(fds[1], &one, sizeof(one)) == sizeof(one));
  REQUIRE(::write(fds[2], &one, sizeof(one)) == sizeof(one));
  REQUIRE(loop.wait(&events, 100) == 3);
  REQUIRE(events.size() == 16);

  for (int fd : fds) ::close(fd);
}

// Bug: when the WAL failed (e.g. disk full), log_set() silently became a
// no-op and KvHandler still applied the write and answered OK -- the client
// was told its data was persisted when it was not.
TEST_CASE("SET is refused with an error once the WAL is broken",
          "[regression][wal][handler]") {
  if (::access("/dev/full", W_OK) != 0) {
    WARN("/dev/full not available; skipping");
    return;
  }
  kv::wal::Writer w("/dev/full", kv::FsyncPolicy::Always, 10);
  REQUIRE(w.open(nullptr, nullptr));

  kv::storage::ShardedMap store(4);
  kv::Config cfg;
  kv::ServerStats stats;
  kv::KvHandler h(&store, &cfg, &stats, &w);

  auto run = [&](kv::protocol::Opcode op, std::string_view k,
                 std::string_view v) {
    std::vector<char> wire;
    kv::protocol::encode_request(wire, op, 0, k, v);
    kv::protocol::FrameParser p(1024, 1024);
    p.append(wire.data(), wire.size());
    auto req = p.next();
    REQUIRE(req.has_value());
    std::vector<char> out;
    bool quit = false;
    h.handle(*req, &out, &quit);
    size_t used = 0;
    auto resp = kv::protocol::decode_response(out.data(), out.size(), used);
    REQUIRE(resp.valid);
    return resp.status;
  };

  REQUIRE(run(kv::protocol::Opcode::Set, "k", "v") ==
          kv::protocol::Status::Error);
  REQUIRE(w.broken());
  std::string out;
  REQUIRE_FALSE(store.get("k", out));  // not applied either
  REQUIRE(run(kv::protocol::Opcode::Del, "k", "") ==
          kv::protocol::Status::Error);
}

// Bug: KvHandler held apply_mtx_ across log_set(), and under fsync=always
// log_set() blocks until fdatasync completes. Other writers could not even
// enqueue while a sync was in flight, so every SET paid for its own
// fdatasync and group commit never happened through the server.
// The fix must also keep apply order == WAL order (checked by replaying the
// log and comparing it with the live map).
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
          std::vector<char> wire;
          kv::protocol::encode_request(wire, kv::protocol::Opcode::Set, 0, key,
                                       val);
          kv::protocol::FrameParser p(1024, 1024);
          p.append(wire.data(), wire.size());
          auto req = p.next();
          std::vector<char> out;
          bool quit = false;
          h.handle(*req, &out, &quit);
          size_t used = 0;
          auto resp = kv::protocol::decode_response(out.data(), out.size(), used);
          if (!resp.valid || resp.status != kv::protocol::Status::Ok) {
            ++not_ok;
          }
        }
      });
    }
    for (std::thread& th : pool) th.join();
    REQUIRE(not_ok.load() == 0);
    syncs = w.sync_count();
  }

  // Before the fix this was exactly one sync per write.
  INFO("fdatasyncs: " << syncs << " for " << kThreads * kPerThread << " writes");
  REQUIRE(syncs > 0);
  REQUIRE(syncs < static_cast<uint64_t>(kThreads * kPerThread));

  // Apply order must equal log order: the live map equals a replay of the log.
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

// Bug: --port accepted any unsigned value and was then truncated to uint16_t,
// so `--port 70000` silently listened on port 4464.
TEST_CASE("parse_args rejects out-of-range numeric flags", "[regression][config]") {
  kv::Config cfg;
  REQUIRE_FALSE(parse({"kvserver", "--port", "70000"}, cfg));
  REQUIRE_FALSE(parse({"kvserver", "--threads", "99999999999"}, cfg));
  REQUIRE_FALSE(parse({"kvserver", "--port", "abc"}, cfg));
  kv::Config ok;
  REQUIRE(parse({"kvserver", "--port", "65535", "--threads", "3"}, ok));
  REQUIRE(ok.port == 65535);
  REQUIRE(ok.threads == 3);
}
