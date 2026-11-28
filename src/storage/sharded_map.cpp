#include "storage/sharded_map.h"

#include <mutex>
#include <string>

namespace kv::storage {

uint64_t fnv1a64(std::string_view key) noexcept {
  constexpr uint64_t kOffset = 14695981039346656037ULL;
  constexpr uint64_t kPrime = 1099511628211ULL;
  uint64_t h = kOffset;
  for (unsigned char c : key) {
    h ^= c;
    h *= kPrime;
  }
  return h;
}

// At least one shard: shard_index() takes the hash modulo shards_.size(), and
// a zero-shard map would crash (SIGFPE) on the first access.
ShardedMap::ShardedMap(size_t num_shards)
    : shards_(num_shards == 0 ? 1 : num_shards) {}

size_t ShardedMap::shard_index(const std::string& key) const {
  return static_cast<size_t>(fnv1a64(key) % shards_.size());
}

bool ShardedMap::get(const std::string& key, std::string& out) const {
  const Shard& s = shards_[shard_index(key)];
  std::shared_lock<std::shared_mutex> lock(s.mtx);
  auto it = s.map.find(key);
  if (it == s.map.end()) {
    return false;
  }
  out = it->second;
  return true;
}

bool ShardedMap::set(const std::string& key, std::string value) {
  Shard& s = shards_[shard_index(key)];
  std::unique_lock<std::shared_mutex> lock(s.mtx);
  auto [it, inserted] = s.map.insert_or_assign(key, std::move(value));
  (void)it;
  return inserted;
}

bool ShardedMap::del(const std::string& key) {
  Shard& s = shards_[shard_index(key)];
  std::unique_lock<std::shared_mutex> lock(s.mtx);
  return s.map.erase(key) > 0;
}

size_t ShardedMap::size() const {
  size_t total = 0;
  for (const Shard& s : shards_) {
    std::shared_lock<std::shared_mutex> lock(s.mtx);
    total += s.map.size();
  }
  return total;
}

std::vector<size_t> ShardedMap::shard_sizes() const {
  std::vector<size_t> out;
  out.reserve(shards_.size());
  for (const Shard& s : shards_) {
    std::shared_lock<std::shared_mutex> lock(s.mtx);
    out.push_back(s.map.size());
  }
  return out;
}

}  // namespace kv::storage
