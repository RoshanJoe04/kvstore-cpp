#pragma once

#include <cstddef>
#include <cstdint>

namespace kv::net {

// Create a non-blocking TCP listening socket bound to addr:port. addr may be
// "" or "0.0.0.0" for all interfaces, or an IPv4 dotted quad. Sets
// SO_REUSEADDR so restarts are not blocked by TIME_WAIT sockets. Returns the
// fd on success or -1 (errno set).
int create_listen_socket(const char* addr, uint16_t port, int backlog);

// The actually-bound port (useful when binding port 0). Returns 0 on error.
uint16_t local_port(int fd);

int set_nonblocking(int fd);

int set_nodelay(int fd);

}  // namespace kv::net
