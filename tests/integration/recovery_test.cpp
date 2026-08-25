// Crash-recovery test: repeatedly forks a child that hammers a WAL, kills it
// with SIGKILL at a random moment (or lets it finish), optionally injects a
// torn tail, then verifies the replayed state satisfies the durability
// contract:
//
//   structural  — replayed keys form an exact prefix k0..k(M-1); no holes,
//                 no garbage records accepted.
//   Always      — every write the child *acked* (log_set returned) survives.
//   clean run   — everything written is recovered (M == N).
//
// Torn tails are additionally injected post-mortem in ~1/3 of cycles because
// SIGKILL alone cannot tear a single write() syscall.

#include <fcntl.h>
#include <signal.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "catch.hpp"
#include "common/fsync_policy.h"
#include "wal/wal.h"

namespace {

using kv::FsyncPolicy;

constexpr int kCycles = 26;  // >= 20 required by spec

struct SharedAck {
  std::uint64_t acked;
};

// What one cycle must verify about the replayed state.
struct CycleCheck {
  FsyncPolicy policy;
  bool killed;
  uint64_t acked;   // child's own count of returned log_set calls
  int total_written_bound;  // N the child was attempting
};

std::string key_of(int i) { return "k" + std::to_string(i); }

size_t file_bytes(const std::string& p) {
  struct stat st{};
  if (::stat(p.c_str(), &st) != 0) {
    return 0;
  }
  return static_cast<size_t>(st.st_size);
}

}  // namespace

TEST_CASE("WAL survives repeated SIGKILL and restarts", "[recovery]") {
  const std::string path =
      "/tmp/kv_recovery_" + std::to_string(::getpid()) + ".wal";
  ::unlink(path.c_str());

  std::mt19937 rng(0x5EED1234u);

  for (int cycle = 0; cycle < kCycles; ++cycle) {
    // Pick policy and workload size per cycle.
    const int pol_i = static_cast<int>(rng() % 3);
    const FsyncPolicy policy = pol_i == 0 ? FsyncPolicy::Always
                               : pol_i == 1 ? FsyncPolicy::Interval
                                            : FsyncPolicy::Never;
    // Always is slow (fsync per group commit), so use fewer records there.
    const int n_records = policy == FsyncPolicy::Always
                              ? 300 + static_cast<int>(rng() % 200)
                              : 15000 + static_cast<int>(rng() % 8000);
    const unsigned interval_ms = 1 + static_cast<unsigned>(rng() % 4);

    ::unlink(path.c_str());

    // Shared acked counter, visible to the child even after SIGKILL.
    SharedAck* shared = static_cast<SharedAck*>(
        ::mmap(nullptr, sizeof(SharedAck), PROT_READ | PROT_WRITE,
               MAP_SHARED | MAP_ANONYMOUS, -1, 0));
    REQUIRE(shared != MAP_FAILED);
    shared->acked = 0;

    const pid_t pid = ::fork();
    REQUIRE(pid >= 0);

    if (pid == 0) {
      // ----- child: write as fast as possible until killed -----
      kv::wal::Writer w(path, policy, interval_ms);
      std::string err;
      if (!w.open(nullptr, &err)) {
        std::_Exit(71);
      }
      const std::string value(64, 'v');
      for (int i = 0; i < n_records; ++i) {
        w.log_set(key_of(i), value);
        __atomic_store_n(&shared->acked, static_cast<std::uint64_t>(i + 1),
                         __ATOMIC_RELEASE);
      }
      w.close();  // flush everything before exiting
      std::_Exit(0);
    }

    // ----- parent: kill at a random moment -----
    const auto delay_us =
        std::chrono::microseconds(100 + static_cast<int>(rng() % 60000));
    std::this_thread::sleep_for(delay_us);

    bool killed = false;
    int status = 0;
    const pid_t r = ::waitpid(pid, &status, WNOHANG);
    if (r == 0) {
      ::kill(pid, SIGKILL);
      ::waitpid(pid, &status, 0);
      killed = true;
    } else {
      killed = false;  // child already exited normally
    }

    const uint64_t acked = __atomic_load_n(&shared->acked, __ATOMIC_ACQUIRE);
    ::munmap(shared, sizeof(SharedAck));

    // Inject a torn tail sometimes: SIGKILL cannot tear a write() mid-flight,
    // but power loss can leave partial bytes. Simulate at the file interface.
    const bool inject_torn = (rng() % 3) == 0 && killed;
    size_t injected = 0;
    if (inject_torn) {
      const int fd = ::open(path.c_str(), O_WRONLY | O_APPEND, 0644);
      if (fd >= 0) {
        const size_t junk_len = 1 + rng() % 24;
        char junk[24];
        for (size_t j = 0; j < junk_len; ++j) {
          junk[j] = static_cast<char>(rng() & 0xFF);
        }
        injected = static_cast<size_t>(
            ::write(fd, junk, junk_len));
        ::close(fd);
      }
    }

    // ----- restart: replay and check the contract -----
    std::vector<std::pair<std::string, std::string>> got;
    uint64_t last_index_plus_one = 0;
    const auto res = kv::wal::replay(
        path,
        [&](uint8_t op, std::string_view k, std::string_view v) {
          REQUIRE(op == kv::wal::kOpSet);
          got.emplace_back(std::string(k), std::string(v));
        });

    INFO("cycle=" << cycle << " policy=" << pol_i << " killed=" << killed
                  << " injected=" << injected << " acked=" << acked);

    // Structural: exact prefix k0..k(M-1), no holes, no duplicates.
    for (size_t i = 0; i < got.size(); ++i) {
      REQUIRE(got[i].first == key_of(static_cast<int>(i)));
      last_index_plus_one = i + 1;
    }
    REQUIRE(got.size() == last_index_plus_one);
    // Nothing valid may hide beyond the reported end.
    REQUIRE(res.valid_end <= file_bytes(path));
    REQUIRE(res.records == got.size());

    // Upper sanity bound: can't recover more than attempted.
    REQUIRE(got.size() <= static_cast<size_t>(n_records));

    if (!killed) {
      // Clean run: everything must be there.
      REQUIRE(got.size() == static_cast<size_t>(n_records));
    } else if (policy == FsyncPolicy::Always) {
      // Durability contract: every acked write survives.
      REQUIRE(got.size() >= acked);
    }
    // Interval/Never after SIGKILL: no lower bound beyond "valid prefix"
    // (records enqueued but not yet synced may be lost legitimately).

    if (::getenv("KV_RECOVERY_VERBOSE") != nullptr) {
      std::printf("cycle %2d: pol=%d killed=%d torn=%zu acked=%llu kept=%zu\n",
                  cycle, pol_i, static_cast<int>(killed), injected,
                  static_cast<unsigned long long>(acked), got.size());
      std::fflush(stdout);
    }
  }

  ::unlink(path.c_str());
}
