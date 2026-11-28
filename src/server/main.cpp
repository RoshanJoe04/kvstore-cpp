#include <pthread.h>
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
    return 2;
  }

  ::signal(SIGPIPE, SIG_IGN);

  // Block SIGINT/SIGTERM *before* any thread is created so every thread
  // (WAL flusher, workers, acceptor) inherits the mask; main then collects
  // them synchronously with sigwait(). With a plain handler + pause(), the
  // kernel may deliver the signal to some other thread, leaving main asleep in
  // pause() forever (and a signal arriving just before pause() is lost).
  sigset_t stop_signals;
  ::sigemptyset(&stop_signals);
  ::sigaddset(&stop_signals, SIGINT);
  ::sigaddset(&stop_signals, SIGTERM);
  ::pthread_sigmask(SIG_BLOCK, &stop_signals, nullptr);

  const unsigned threads = resolve_threads(cfg.threads);
  const unsigned shards = cfg.shards != 0 ? cfg.shards : threads * 2;
  // Record the resolved values so STATS reports what is actually running
  // (it previously printed "threads 0" whenever the default was used).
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
  while (::sigwait(&stop_signals, &sig) != 0) {
  }

  std::printf("kvserver: shutting down\n");
  server.stop();
  return 0;
}
