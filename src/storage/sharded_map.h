#pragma once

#include <shared_mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace kv::storage {

// FNV-1a 64-bit. Solid avalanche behaviour, trivial to implement, independent
// of the quality of std::hash on a given standard library.
uint64_t fnv1a64(std::string_view key) noexcept;

// A lock-free-read hash map split into K independent shards, each guarded by
// its own std::shared_mutex. GETs take a shared lock (fully parallel across
// shards and within a shard); SET/DEL take an exclusive lock, so writes to
// different shards never contend with each other. There is no global lock on
// any path.
class ShardedMap {
 public:
  explicit ShardedMap(size_t num_shards);
  ShardedMap(const ShardedMap&) = delete;
  ShardedMap& operator=(const ShardedMap&) = delete;

  // Copies the value into out. Returns false if the key is absent.
  bool get(const std::string& key, std::string& out) const;

  // Inserts or overwrites, moving `value` into the map. Returns true if this
  // was a new insertion, false if it overwrote an existing value.
  bool set(const std::string& key, std::string value);

  // Returns true if a value was actually removed.
  bool del(const std::string& key);

  size_t shard_count() const noexcept { return shards_.size(); }

  // Total number of live keys.
  size_t size() const;

  // Number of keys in each shard, indexed by shard id. Used to observe the
  // hash distribution during testing and via the STATS command.
  std::vector<size_t> shard_sizes() const;

  // Which shard a key routes to (exposed for tests).
  size_t shard_index(const std::string& key) const;

 private:
  struct Shard {
    mutable std::shared_mutex mtx;
    std::unordered_map<std::string, std::string> map;
  };

  std::vector<Shard> shards_;
};

}  // namespace kv::storage
