#pragma once

#ifndef __linux__
#error "kv::net requires Linux (epoll / accept4)"
#endif

#include <sys/epoll.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <vector>

#include "net/connection.h"
#include "net/event_loop.h"
#include "net/request_handler.h"

namespace kv::net {

// Statistics shared by all workers. Counters are monotonic except
// active_connections.
struct NetStats {
  std::atomic<uint64_t> total_connections{0};
  std::atomic<int64_t> active_connections{0};
};

// One worker thread: owns an epoll set and every Connection assigned to it.
// Requests are executed inline on this thread — there is no cross-thread
// hand-off of requests or responses. New fds arrive via adopt_fd(), which
// enqueues them and wakes the loop through an eventfd.
class Worker {
 public:
  Worker(int id, RequestHandler* handler, NetStats* stats,
         uint32_t max_key_len, uint32_t max_value_len);
  ~Worker();
  Worker(const Worker&) = delete;
  Worker& operator=(const Worker&) = delete;

  void start();

  // Signals shutdown and joins the thread. Idempotent.
  void stop_and_join();

  // Takes ownership of fd. Thread-safe; wakes the event loop.
  void adopt_fd(int fd);

 private:
  void run();
  void register_pending();
  void service_event(Connection* c, uint32_t events);
  void do_read(Connection* c);
  void process_requests(Connection* c);
  void do_flush(Connection* c);
  void close_connection(Connection* c);
  void reap_closed();

  static constexpr int kMaxEventsPerWait = 1024;
  static constexpr size_t kReadChunk = 64 * 1024;         // per-read() buffer
  // Backpressure: once this much response data is waiting to be sent, stop
  // executing (and reading) the connection's requests until the client has
  // drained its output. Pipelined requests are paused, never dropped.
  static constexpr size_t kOutHighWater = 4 * 1024 * 1024;
  // Run buffered requests once this much unparsed input has accumulated
  // during one read burst (bounds per-connection input memory).
  static constexpr size_t kInHighWater = 1024 * 1024;
  static constexpr int kPollTimeoutMs = 200;

  const int id_;
  RequestHandler* handler_;
  NetStats* stats_;
  const uint32_t max_key_len_;
  const uint32_t max_value_len_;

  EventLoop loop_;
  int wake_fd_ = -1;        // eventfd; epoll ctx = this
  std::thread thread_;

  std::mutex pending_mtx_;
  std::vector<int> pending_fds_;

  // Guarded by loop ownership (only mutated on the worker thread).
  std::unordered_map<int, std::unique_ptr<Connection>> connections_;
  std::vector<Connection*> closed_list_;

  std::atomic<bool> stop_{false};
};

}  // namespace kv::net
