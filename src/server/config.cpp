#include "server/config.h"

#include <getopt.h>

#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <iostream>

namespace kv {

const char* fsync_policy_name(FsyncPolicy p) {
  switch (p) {
    case FsyncPolicy::Always: return "always";
    case FsyncPolicy::Interval: return "interval";
    case FsyncPolicy::Never: return "never";
  }
  return "?";
}

void print_usage(const char* prog) {
  std::cerr <<
      "usage: " << prog << " [options]\n"
      "\n"
      "options:\n"
      "  --port PORT                listen port (default 7379)\n"
      "  --bind ADDR                bind address (default 127.0.0.1)\n"
      "  --threads N                worker threads (default: hardware_concurrency)\n"
      "  --shards K                 storage shards (default: 2 * threads)\n"
      "  --wal-path PATH            write-ahead log path (default wal.log)\n"
      "  --no-wal                   disable the write-ahead log (volatile mode)\n"
      "  --fsync always|interval|never\n"
      "                             fsync policy (default interval)\n"
      "  --fsync-interval-ms N      batch fsync period (default 10)\n"
      "  --max-key-len N            max key length in bytes (default 1048576)\n"
      "  --max-value-len N          max value length in bytes (default 16777216)\n"
      "  -h, --help                 show this help\n";
}

// Parses a decimal integer in [0, max]. Rejects junk, negatives, and values
// that would silently wrap when narrowed (e.g. --port 70000 -> 4464).
static bool parse_uint(const char* s, const char* flag, unsigned long long max,
                       unsigned long long& out) {
  errno = 0;
  char* end = nullptr;
  const long long v = std::strtoll(s, &end, 10);
  if (end == s || *end != '\0' || v < 0 || errno == ERANGE ||
      static_cast<unsigned long long>(v) > max) {
    std::cerr << "kvserver: invalid value for " << flag << ": '" << s
              << "' (expected 0.." << max << ")\n";
    return false;
  }
  out = static_cast<unsigned long long>(v);
  return true;
}

bool parse_args(int argc, char** argv, Config& out) {
  static const struct option long_opts[] = {
      {"port", required_argument, nullptr, 'p'},
      {"bind", required_argument, nullptr, 'b'},
      {"threads", required_argument, nullptr, 't'},
      {"shards", required_argument, nullptr, 's'},
      {"wal-path", required_argument, nullptr, 'w'},
      {"no-wal", no_argument, nullptr, 'W'},
      {"fsync", required_argument, nullptr, 'f'},
      {"fsync-interval-ms", required_argument, nullptr, 'i'},
      {"max-key-len", required_argument, nullptr, 'k'},
      {"max-value-len", required_argument, nullptr, 'v'},
      {"help", no_argument, nullptr, 'h'},
      {nullptr, 0, nullptr, 0},
  };

  constexpr unsigned long long kMaxThreads = 1024;
  constexpr unsigned long long kMaxShards = 1u << 16;
  constexpr unsigned long long kMaxU32 = 0xFFFFFFFFull;

  int c;
  unsigned long long n = 0;
  while ((c = getopt_long(argc, argv, "h", long_opts, nullptr)) != -1) {
    switch (c) {
      case 'p':
        if (!parse_uint(optarg, "--port", 65535, n)) return false;
        out.port = static_cast<int>(n);
        break;
      case 'b': out.bind = optarg; break;
      case 't':
        if (!parse_uint(optarg, "--threads", kMaxThreads, n)) return false;
        out.threads = static_cast<unsigned>(n);
        break;
      case 's':
        if (!parse_uint(optarg, "--shards", kMaxShards, n)) return false;
        out.shards = static_cast<unsigned>(n);
        break;
      case 'w': out.wal_path = optarg; break;
      case 'W': out.wal_enabled = false; break;
      case 'f': {
        if (std::strcmp(optarg, "always") == 0) out.fsync = FsyncPolicy::Always;
        else if (std::strcmp(optarg, "interval") == 0) out.fsync = FsyncPolicy::Interval;
        else if (std::strcmp(optarg, "never") == 0) out.fsync = FsyncPolicy::Never;
        else {
          std::cerr << "kvserver: unknown --fsync policy '" << optarg
                    << "' (expected always|interval|never)\n";
          return false;
        }
        break;
      }
      case 'i':
        // 0 would make the interval flusher spin without ever sleeping.
        if (!parse_uint(optarg, "--fsync-interval-ms", 60000, n)) return false;
        out.fsync_interval_ms = n == 0 ? 1u : static_cast<unsigned>(n);
        break;
      case 'k':
        if (!parse_uint(optarg, "--max-key-len", kMaxU32, n)) return false;
        out.max_key_len = static_cast<unsigned>(n);
        break;
      case 'v':
        if (!parse_uint(optarg, "--max-value-len", kMaxU32, n)) return false;
        out.max_value_len = static_cast<unsigned>(n);
        break;
      case 'h': print_usage(argv[0]); std::exit(0);
      default: return false;
    }
  }
  return true;
}

}  // namespace kv
