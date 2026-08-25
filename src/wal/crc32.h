#pragma once

#include <cstddef>
#include <cstdint>

namespace kv::wal {

// Standard CRC-32 (IEEE 802.3, reflected polynomial 0xEDB88320), matching
// zlib's crc32(). Used for WAL record integrity.
uint32_t crc32(const void* data, size_t len) noexcept;

}  // namespace kv::wal
