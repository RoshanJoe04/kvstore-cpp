#ifndef __linux__
#error "kv::net requires Linux (epoll / accept4)"
#endif

#include "net/event_loop.h"

#include <unistd.h>

#include <cerrno>

namespace kv::net {

EventLoop::EventLoop() : ep_fd_(::epoll_create1(EPOLL_CLOEXEC)) {}

EventLoop::~EventLoop() {
  if (ep_fd_ >= 0) {
    ::close(ep_fd_);
  }
}

bool EventLoop::add(int fd, uint32_t events, void* ctx) {
  epoll_event ev{};
  ev.events = events;
  ev.data.ptr = ctx;
  return ::epoll_ctl(ep_fd_, EPOLL_CTL_ADD, fd, &ev) == 0;
}

bool EventLoop::mod(int fd, uint32_t events, void* ctx) {
  epoll_event ev{};
  ev.events = events;
  ev.data.ptr = ctx;
  return ::epoll_ctl(ep_fd_, EPOLL_CTL_MOD, fd, &ev) == 0;
}

bool EventLoop::del(int fd) {
  epoll_event ev{};  // kernel < 2.6.9 required a non-null pointer
  return ::epoll_ctl(ep_fd_, EPOLL_CTL_DEL, fd, &ev) == 0;
}

int EventLoop::wait(std::vector<epoll_event>* out, int timeout_ms) {
  // NOTE: the buffer must stay pre-sized (capacity == size == maxevents);
  // clearing it would make maxevents 0 and epoll_wait would fail with EINVAL.
  // Entries beyond the returned count are simply never read by the caller.
  // Do NOT resize the vector to `n`: that would permanently shrink maxevents
  // for every later call (a 1-event batch would cap all future waits at 1).
  return ::epoll_wait(ep_fd_, out->data(), static_cast<int>(out->size()),
                      timeout_ms);
}

}  // namespace kv::net
