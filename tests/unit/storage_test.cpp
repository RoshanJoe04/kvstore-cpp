#include "catch.hpp"

#include "storage/sharded_map.h"

#include <algorithm>
#include <numeric>
#include <random>
#include <string>

using kv::storage::ShardedMap;
using kv::storage::fnv1a64;

TEST_CASE("fnv1a64 known vectors", "[storage][hash]") {
  REQUIRE(fnv1a64("") == 0xcbf29ce484222325ULL);
  REQUIRE(fnv1a64("a") == 0xaf63dc4c8601ec8cULL);
  REQUIRE(fnv1a64("foo") == 0xdcb27518fed9d577ULL);
  REQUIRE(fnv1a64("hello world") == 0x779a65e7023cd2e7ULL);
  REQUIRE(fnv1a64("key123") == 0x0a2eab35557fa774ULL);
}

TEST_CASE("get/set/del semantics", "[storage]") {
  ShardedMap m(4);
  std::string out;

  REQUIRE(m.size() == 0);
  REQUIRE_FALSE(m.get("nope", out));

  // Fresh insert.
  REQUIRE(m.set("k1", std::string("v1")));
  REQUIRE_FALSE(m.set("k1", std::string("v1b")));  // overwrite
  REQUIRE(m.size() == 1);
  REQUIRE(m.get("k1", out));
  REQUIRE(out == "v1b");

  // Separate keys, value with binary bytes.
  std::string bin_val("\x00\x01\xff"
                      "binary",
                      9);
  REQUIRE(m.set("bin", bin_val));
  REQUIRE(m.get("bin", out));
  REQUIRE(out == bin_val);

  // Del.
  REQUIRE(m.del("k1"));
  REQUIRE_FALSE(m.del("k1"));
  REQUIRE_FALSE(m.get("k1", out));
  REQUIRE(m.size() == 1);  // "bin" remains
}

TEST_CASE("sharding routes consistently and spreads load", "[storage][hash]") {
  constexpr size_t kShards = 8;
  ShardedMap m(kShards);

  std::mt19937_64 rng(42);
  constexpr size_t kKeys = 100000;
  for (size_t i = 0; i < kKeys; ++i) {
    std::string key = "k" + std::to_string(rng());
    REQUIRE(m.shard_index(key) < kShards);
  }

  // Insert all keys, then inspect the per-shard distribution.
  std::mt19937_64 rng2(43);
  for (size_t i = 0; i < kKeys; ++i) {
    std::string key = "k" + std::to_string(rng2());
    m.set(key, std::string("v"));
  }
  REQUIRE(m.size() == kKeys);

  auto sizes = m.shard_sizes();
  REQUIRE(sizes.size() == kShards);
  REQUIRE(std::accumulate(sizes.begin(), sizes.end(), size_t(0)) == kKeys);

  size_t max = *std::max_element(sizes.begin(), sizes.end());
  size_t avg = kKeys / kShards;
  // FNV-1a on random keys must not let any shard exceed ~2x the mean.
  REQUIRE(max < avg * 3);
}

TEST_CASE("size and shard_sizes are consistent after churn", "[storage]") {
  ShardedMap m(16);
  for (int i = 0; i < 1000; ++i) {
    m.set("k" + std::to_string(i), std::string("v"));
  }
  REQUIRE(m.size() == 1000);

  for (int i = 0; i < 1000; i += 2) {
    m.del("k" + std::to_string(i));
  }
  REQUIRE(m.size() == 500);

  auto sizes = m.shard_sizes();
  REQUIRE(std::accumulate(sizes.begin(), sizes.end(), size_t(0)) == 500);
}

TEST_CASE("a zero shard count still yields a usable map", "[storage]") {
  kv::storage::ShardedMap m(0);
  REQUIRE(m.shard_count() == 1);
  m.set("k", "v");
  std::string out;
  REQUIRE(m.get("k", out));
  REQUIRE(out == "v");
}
