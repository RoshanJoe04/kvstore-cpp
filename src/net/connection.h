#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

#include "protocol/protocol.h"

namespace kv::net {

// Per-connection state. Each Connection is owned by exactly one Worker for
// its entire lifetime; no field below requires synchronization.
struct Connection {
  explicit Connection(int fd_, uint32_t max_key_len, uint32_t max_value_len)
      : fd(fd_), parser(max_key_len, max_value_len) {
    out.reserve(4096);
  }

  int fd;
  uint64_t id = 0;

  protocol::FrameParser parser;

  // Encoded responses awaiting delivery; out_sent bytes are already on the
  // wire. Keeping a single buffer plus a cursor avoids repeated memmove.
  std::vector<char> out;
  size_t out_sent = 0;
  bool await_writable = false;  // EPOLLOUT currently armed

  bool read_paused = false;     // output over high water: requests on hold
  bool want_close = false;      // QUIT/EOF: close after out drains
  bool closed = false;          // reaped at end of the event batch
};

}  // namespace kv::net
