#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "net/request_handler.h"
#include "net/worker.h"

namespace kv::net {

// Owns the listening socket, the acceptor thread, and the worker pool.
//
// Accept model: a single dedicated acceptor thread blocks on the listen fd
// and hands each accepted connection to workers round-robin via their
// eventfd-driven pending queues. Chosen over SO_REUSEPORT-per-worker for a
// single explicit queueing point and simpler shutdown semantics.
class Server {
 public:
  Server(const std::string& bind_addr, uint16_t port, int num_workers,
         RequestHandler* handler, uint32_t max_key_len, uint32_t max_value_len,
         int backlog = 1024);
  ~Server();
  Server(const Server&) = delete;
  Server& operator=(const Server&) = delete;

  // Creates the listening socket and starts all threads. Returns false (and
  // logs) if the socket cannot be created.
  bool start();

  // Stops the acceptor, drains workers, closes all connections. Idempotent.
  void stop();

  // The actually-bound port (differs from the requested one when port 0 was
  // requested). Valid after start().
  uint16_t port() const { return port_; }

  const NetStats& stats() const { return net_stats_; }

 private:
  void accept_loop();

  std::string bind_addr_;
  uint16_t requested_port_;
  int backlog_;
  RequestHandler* handler_;
  uint32_t max_key_len_;
  uint32_t max_value_len_;

  int listen_fd_ = -1;
  uint16_t port_ = 0;

  NetStats net_stats_;
  std::vector<std::unique_ptr<Worker>> workers_;
  size_t next_worker_ = 0;

  std::thread acceptor_;
  std::atomic<bool> stop_{false};
};

}  // namespace kv::net
