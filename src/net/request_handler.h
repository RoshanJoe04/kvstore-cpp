#pragma once

#include <vector>

#include "protocol/protocol.h"

namespace kv::net {

// Application logic behind the network layer. The net layer owns sockets and
// framing; the handler owns semantics. Called from the worker thread that owns
// the connection, exactly once per parsed request.
class RequestHandler {
 public:
  virtual ~RequestHandler() = default;

  // Appends the encoded response for `req` to `out`. Set *quit to request a
  // close of the connection once `out` has been flushed.
  virtual void handle(const protocol::Request& req, std::vector<char>* out,
                      bool* quit) = 0;
};

}  // namespace kv::net
