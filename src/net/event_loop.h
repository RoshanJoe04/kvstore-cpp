#pragma once

#include <sys/epoll.h>

#include <vector>

namespace kv::net {

// Thin RAII wrapper around a Linux epoll instance. One EventLoop per worker
// thread; epoll objects are not shared across threads.
class EventLoop {
 public:
  EventLoop();
  ~EventLoop();
  EventLoop(const EventLoop&) = delete;
  EventLoop& operator=(const EventLoop&) = delete;

  bool add(int fd, uint32_t events, void* ctx);
  bool mod(int fd, uint32_t events, void* ctx);
  bool del(int fd);

  // Waits up to timeout_ms (-1 = forever) and writes ready events into the
  // first N slots of `out`, which must be pre-sized (its size is maxevents and
  // is left unchanged). Returns N, or -1 on error with errno set (EINTR is
  // returned as -1 as well; callers retry).
  int wait(std::vector<epoll_event>* out, int timeout_ms);

 private:
  int ep_fd_;
};

}  // namespace kv::net
