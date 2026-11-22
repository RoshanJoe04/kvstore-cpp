#include <signal.h>

#include <cstdio>
#include <memory>
#include <thread>

#include "net/server.h"
#include "server/config.h"
#include "server/kv_handler.h"
#include "server/stats.h"
#include "storage/sharded_map.h"
#include "version.h"
#include "wal/wal.h"

namespace {

unsigned resolve_threads(unsigned cfg_threads) {
  if (cfg_threads != 0) {
    return cfg_threads;
  }
  const unsigned hc = std::thread::hardware_concurrency();
  return hc == 0 ? 4u : hc;
}

}  // namespace

int main(int argc, char** argv) {
  kv::Config cfg;
  if (!kv::parse_args(argc, argv, cfg)) {
    kv::print_usage(argv[0]);
    return 2;
  }

  ::signal(SIGPIPE, SIG_IGN);

  // Block SIGINT/SIGTERM in this thread BEFORE any other thread exists, so
  // every thread inherits the mask and the signal stays pending until the
  // sigwait() below consumes it. Previously a flag-setting handler plus
  // `while (!flag) pause();` was used, which has two holes: a signal arriving
  // between the flag check and pause() is lost (pause then sleeps forever),
  // and POSIX lets the kernel run the handler on any thread, in which case
  // main's pause() is never interrupted. sigwait() has neither problem.
  sigset_t stop_set;
  ::sigemptyset(&stop_set);
  ::sigaddset(&stop_set, SIGINT);
  ::sigaddset(&stop_set, SIGTERM);
  ::pthread_sigmask(SIG_BLOCK, &stop_set, nullptr);

  const unsigned threads = resolve_threads(cfg.threads);
  const unsigned shards = cfg.shards != 0 ? cfg.shards : threads * 2;
  // Record the resolved values so STATS reports what is actually running
  // (it printed "threads 0" whenever the default thread count was used).
  cfg.threads = threads;
  cfg.shards = shards;

  kv::ServerStats stats;
  kv::storage::ShardedMap store(shards);

  // Recovery: replay the WAL into the store before accepting connections.
  std::unique_ptr<kv::wal::Writer> wal;
  if (cfg.wal_enabled) {
    wal = std::make_unique<kv::wal::Writer>(cfg.wal_path, cfg.fsync,
                                            cfg.fsync_interval_ms);
    std::string err;
    uint64_t replayed = 0;
    kv::wal::ReplayFn apply = [&store, &replayed](uint8_t op, std::string_view k,
                                                  std::string_view v) {
      if (op == kv::wal::kOpSet) {
        store.set(std::string(k), std::string(v));
      } else {
        store.del(std::string(k));
      }
      ++replayed;
    };
    if (!wal->open(apply, &err)) {
      std::fprintf(stderr, "kvserver: cannot open WAL %s: %s\n",
                   cfg.wal_path.c_str(), err.c_str());
      return 1;
    }
    if (replayed > 0) {
      std::printf("kvserver: recovered %llu WAL records (%zu keys)\n",
                  static_cast<unsigned long long>(replayed), store.size());
    }
  }

  kv::KvHandler handler(&store, &cfg, &stats, wal.get());

  kv::net::Server server(cfg.bind, static_cast<uint16_t>(cfg.port),
                         static_cast<int>(threads), &handler, cfg.max_key_len,
                         cfg.max_value_len);
  if (!server.start()) {
    return 1;
  }

  std::printf("kvserver %s listening on %s:%u (threads=%u shards=%u)\n",
              kv::kv_version_string(), cfg.bind.c_str(),
              static_cast<unsigned>(server.port()), threads, shards);
  std::fflush(stdout);

  int sig = 0;
  while (::sigwait(&stop_set, &sig) != 0) {
  }

  std::printf("kvserver: shutting down\n");
  server.stop();
  return 0;
}
