#include "server/config.h"

#include <getopt.h>
#include <cerrno>
#include <climits>
#include <cstdlib>
#include <cstring>
#include <iostream>

#include "wal/wal.h"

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

// Returns false (after printing why) instead of exiting, so parse_args()
// stays testable and main() owns the process exit code.
static bool parse_uint(const char* s, const char* flag, unsigned& out) {
  char* end = nullptr;
  errno = 0;
  long long v = std::strtoll(s, &end, 10);
  // Reject values that would silently truncate when cast to unsigned.
  if (end == s || *end != '\0' || v < 0 || errno == ERANGE ||
      static_cast<unsigned long long>(v) > UINT_MAX) {
    std::cerr << "kvserver: invalid value for " << flag << ": '" << s << "'\n";
    return false;
  }
  out = static_cast<unsigned>(v);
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

  int c;
  while ((c = getopt_long(argc, argv, "h", long_opts, nullptr)) != -1) {
    switch (c) {
      case 'p': {
        unsigned port = 0;
        if (!parse_uint(optarg, "--port", port)) return false;
        if (port > 65535) {  // would silently wrap when cast to uint16_t
          std::cerr << "kvserver: --port must be 0..65535, got " << port
                    << "\n";
          return false;
        }
        out.port = static_cast<int>(port);
        break;
      }
      case 'b': out.bind = optarg; break;
      case 't': {
        // Unbounded values overflowed later math (threads * 2 -> 0 shards,
        // static_cast<int>(threads) < 0) and crashed the server.
        if (!parse_uint(optarg, "--threads", out.threads)) return false;
        if (out.threads > kMaxThreads) {
          std::cerr << "kvserver: --threads must be 0.." << kMaxThreads
                    << ", got " << out.threads << "\n";
          return false;
        }
        break;
      }
      case 's': {
        if (!parse_uint(optarg, "--shards", out.shards)) return false;
        if (out.shards > kMaxShards) {
          std::cerr << "kvserver: --shards must be 0.." << kMaxShards
                    << ", got " << out.shards << "\n";
          return false;
        }
        break;
      }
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
        if (!parse_uint(optarg, "--fsync-interval-ms", out.fsync_interval_ms)) return false;
        break;
      case 'k':
        if (!parse_uint(optarg, "--max-key-len", out.max_key_len)) return false;
        break;
      case 'v':
        if (!parse_uint(optarg, "--max-value-len", out.max_value_len)) return false;
        break;
      case 'h': print_usage(argv[0]); std::exit(0);
      default: return false;
    }
  }
  // Every accepted SET must fit in one WAL record: recovery treats a larger
  // payload as corruption and truncates it (and everything after it) away.
  if (out.wal_enabled &&
      uint64_t{9} + out.max_key_len + out.max_value_len > wal::kMaxPayloadLen) {
    std::cerr << "kvserver: --max-key-len + --max-value-len must be at most "
              << (wal::kMaxPayloadLen - 9) << " bytes with the WAL enabled\n";
    return false;
  }
  return true;
}

}  // namespace kv
