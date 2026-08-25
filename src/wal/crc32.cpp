#include "wal/crc32.h"

#include <array>

namespace kv::wal {

namespace {

struct Table {
  std::array<uint32_t, 256> v{};

  constexpr Table() {
    for (uint32_t i = 0; i < 256; ++i) {
      uint32_t c = i;
      for (int j = 0; j < 8; ++j) {
        c = (c & 1u) != 0u ? (0xEDB88320u ^ (c >> 1)) : (c >> 1);
      }
      v[i] = c;
    }
  }
};

constexpr Table kTable{};

}  // namespace

uint32_t crc32(const void* data, size_t len) noexcept {
  const auto* p = static_cast<const uint8_t*>(data);
  uint32_t c = 0xFFFFFFFFu;
  for (size_t i = 0; i < len; ++i) {
    c = kTable.v[(c ^ p[i]) & 0xFFu] ^ (c >> 8);
  }
  return c ^ 0xFFFFFFFFu;
}

}  // namespace kv::wal
