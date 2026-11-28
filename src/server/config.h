#pragma once

#include <cstdint>
#include <string>

#include "common/fsync_policy.h"

namespace kv {

// Upper bounds accepted on the command line.
constexpr unsigned kMaxThreads = 1024;
constexpr unsigned kMaxShards = 1u << 16;

struct Config {
  std::string bind = "127.0.0.1";
  int port = 7379;

  // 0 => std::thread::hardware_concurrency()
  unsigned threads = 0;
  // 0 => 2 * threads
  unsigned shards = 0;

  std::string wal_path = "wal.log";
  bool wal_enabled = true;
  FsyncPolicy fsync = FsyncPolicy::Interval;
  unsigned fsync_interval_ms = 10;

  unsigned max_key_len = 1u << 20;   // 1 MiB
  unsigned max_value_len = 16u << 20; // 16 MiB
};

// Parses argv; returns false (after printing usage + a diagnostic to stderr)
// on unknown flags or invalid values.
bool parse_args(int argc, char** argv, Config& out);

void print_usage(const char* prog);

const char* fsync_policy_name(FsyncPolicy p);

}  // namespace kv
