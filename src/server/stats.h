#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <string>

namespace kv {

// Process-wide counters, shared between the network layer and STATS.
struct ServerStats {
  std::chrono::steady_clock::time_point started =
      std::chrono::steady_clock::now();

  std::atomic<uint64_t> gets{0};
  std::atomic<uint64_t> sets{0};
  std::atomic<uint64_t> dels{0};
  std::atomic<uint64_t> pings{0};
  std::atomic<uint64_t> quits{0};

  uint64_t uptime_seconds() const {
    const auto d = std::chrono::steady_clock::now() - started;
    return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::seconds>(d).count());
  }
};

}  // namespace kv
