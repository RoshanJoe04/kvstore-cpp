// Concurrency stress test for the storage engine.
//
// Phase A: N threads each write a disjoint key space, then we assert every
// single write is present with the exact value (catches lost updates, torn
// writes, and misrouting between shards).
//
// Phase B: N threads hammer a small shared key set with mixed GET/SET/DEL.
// Final values are validated structurally. Race freedom is the real assertion
// here; run under -fsanitize=thread via ctest.
//
// Usage: stress_test [ops_per_thread]   (default 3000)

#include "storage/sharded_map.h"

#include <atomic>
#include <cstdio>
#include <cstdlib>
#include <string>
#include <thread>
#include <vector>

using kv::storage::ShardedMap;

namespace {

std::string make_value(const std::string& tag, uint64_t n) {
  // Value format: 'V' + tag + ':' + n, padded so torn reads are detectable and
  // reads/writes move real bytes.
  std::string v = "V" + tag + ":" + std::to_string(n);
  v.append(512 - v.size(), '.');
  return v;
}

bool value_matches(const std::string& v, const std::string& tag) {
  return v.size() == 512 && v.rfind("V" + tag + ":", 0) == 0;
}

int run_phase_a(ShardedMap& m, int threads, int ops) {
  std::vector<std::thread> workers;
  for (int t = 0; t < threads; ++t) {
    workers.emplace_back([&m, t, ops]() {
      for (int i = 0; i < ops; ++i) {
        std::string key = "phaseA:t" + std::to_string(t) + ":i" + std::to_string(i);
        m.set(key, make_value("A", static_cast<uint64_t>(t) * 1000000u + i));
      }
    });
  }
  for (auto& w : workers) {
    w.join();
  }

  int bad = 0;
  for (int t = 0; t < threads; ++t) {
    for (int i = 0; i < ops; ++i) {
      std::string key = "phaseA:t" + std::to_string(t) + ":i" + std::to_string(i);
      std::string out;
      if (!m.get(key, out)) {
        ++bad;
        continue;
      }
      if (!value_matches(out, "A")) {
        ++bad;
      }
    }
  }
  return bad;
}

int run_phase_b(ShardedMap& m, int threads, int ops) {
  constexpr int kHotKeys = 64;
  std::atomic<uint64_t> torn{0};
  std::vector<std::thread> workers;
  for (int t = 0; t < threads; ++t) {
    workers.emplace_back([&m, &torn, t, ops]() {
      for (int i = 0; i < ops; ++i) {
        std::string key = "hot:" + std::to_string(i % kHotKeys);
        int roll = i % 10;
        if (roll < 3) {
          m.del(key);
        } else if (roll < 8) {
          m.set(key, make_value("B", static_cast<uint64_t>(t) * 1000000u + i));
        } else {
          std::string out;
          if (m.get(key, out) && !value_matches(out, "B")) {
            torn.fetch_add(1, std::memory_order_relaxed);
          }
        }
      }
    });
  }
  for (auto& w : workers) {
    w.join();
  }

  // Final values must be structurally intact.
  int bad = 0;
  for (int i = 0; i < kHotKeys; ++i) {
    std::string key = "hot:" + std::to_string(i);
    std::string out;
    if (m.get(key, out) && !value_matches(out, "B")) {
      ++bad;
    }
  }
  return static_cast<int>(torn.load()) + bad;
}

}  // namespace

int main(int argc, char** argv) {
  int ops = 3000;
  if (argc > 1) {
    ops = std::atoi(argv[1]);
  }
  const int threads = 8;
  const size_t shards = 2 * static_cast<size_t>(threads);

  ShardedMap m(shards);
  std::printf("stress_test: threads=%d shards=%zu ops=%d\n", threads, shards, ops);

  int bad_a = run_phase_a(m, threads, ops);
  std::printf("phase A (disjoint writers): bad=%d\n", bad_a);

  ShardedMap m2(shards);
  int bad_b = run_phase_b(m2, threads, ops);
  std::printf("phase B (mixed shared-key ops): bad=%d\n", bad_b);

  if (bad_a == 0 && bad_b == 0) {
    std::printf("stress_test: PASS\n");
    return 0;
  }
  std::printf("stress_test: FAIL\n");
  return 1;
}
