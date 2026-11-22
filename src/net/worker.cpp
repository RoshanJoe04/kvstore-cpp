#include "net/worker.h"

#include <sys/eventfd.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <utility>

namespace kv::net {

Worker::Worker(int id, RequestHandler* handler, NetStats* stats,
               uint32_t max_key_len, uint32_t max_value_len)
    : id_(id),
      handler_(handler),
      stats_(stats),
      max_key_len_(max_key_len),
      max_value_len_(max_value_len) {}

Worker::~Worker() { stop_and_join(); }

void Worker::start() {
  wake_fd_ = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
  if (wake_fd_ < 0) {
    std::perror("kvserver: eventfd");
    std::_Exit(70);
  }
  if (!loop_.add(wake_fd_, EPOLLIN | EPOLLET, this)) {
    std::perror("kvserver: epoll_add(eventfd)");
    std::_Exit(70);
  }
  thread_ = std::thread([this] { run(); });
}

void Worker::stop_and_join() {
  bool expected = false;
  if (stop_.compare_exchange_strong(expected, true)) {
    if (thread_.joinable()) {
      thread_.join();
    }
    if (wake_fd_ >= 0) {
      ::close(wake_fd_);
      wake_fd_ = -1;
    }
  }
}

void Worker::adopt_fd(int fd) {
  {
    std::lock_guard<std::mutex> lock(pending_mtx_);
    pending_fds_.push_back(fd);
  }
  const uint64_t one = 1;
  ssize_t r = ::write(wake_fd_, &one, sizeof(one));
  (void)r;  // EAGAIN is fine: the counter is already non-zero
}

void Worker::register_pending() {
  std::vector<int> fds;
  {
    std::lock_guard<std::mutex> lock(pending_mtx_);
    fds.swap(pending_fds_);
  }
  for (int fd : fds) {
    auto c = std::make_unique<Connection>(fd, max_key_len_, max_value_len_);
    c->id = static_cast<uint64_t>(fd) * 1000003u + static_cast<uint64_t>(id_);
    if (!loop_.add(fd, EPOLLIN | EPOLLET, c.get())) {
      ::close(fd);  // worker is shutting down or fd is broken
      continue;
    }
    if (!connections_.emplace(fd, std::move(c)).second) {
      // Must never happen (closed fds are reaped first); if it does, do not
      // leave epoll holding a pointer to a destroyed Connection.
      loop_.del(fd);
      ::close(fd);
      continue;
    }
    stats_->total_connections.fetch_add(1, std::memory_order_relaxed);
    stats_->active_connections.fetch_add(1, std::memory_order_relaxed);
  }
}

void Worker::run() {
  std::vector<epoll_event> events(kMaxEventsPerWait);
  while (!stop_.load(std::memory_order_acquire)) {
    const int n = loop_.wait(&events, kPollTimeoutMs);
    if (n < 0) {
      if (errno == EINTR) {
        continue;
      }
      std::perror("kvserver: epoll_wait");
      break;
    }
    bool woken = false;
    for (int i = 0; i < n; ++i) {
      void* ctx = events[i].data.ptr;
      if (ctx == this) {
        // Wake event: drain the counter now, but register the new fds only
        // after reap_closed() below. A connection closed earlier in this
        // batch frees its fd number, and the acceptor may already have been
        // handed that same number for a new client. Registering it before
        // the old entry is erased made connections_.emplace() fail, destroying
        // the new Connection while epoll still pointed at it (use-after-free).
        uint64_t cnt = 0;
        while (::read(wake_fd_, &cnt, sizeof(cnt)) ==
               static_cast<ssize_t>(sizeof(cnt))) {
        }
        woken = true;
        continue;
      }
      auto* c = static_cast<Connection*>(ctx);
      if (!c->closed) {
        service_event(c, events[i].events);
      }
    }
    reap_closed();
    if (woken) {
      register_pending();
    }
  }

  for (auto& kv : connections_) {
    stats_->active_connections.fetch_sub(1, std::memory_order_relaxed);
    ::close(kv.first);
  }
  connections_.clear();

  // Connections handed over but never registered would otherwise leak.
  std::lock_guard<std::mutex> lock(pending_mtx_);
  for (int fd : pending_fds_) {
    ::close(fd);
  }
  pending_fds_.clear();
}

void Worker::service_event(Connection* c, uint32_t ev) {
  if ((ev & (EPOLLERR | EPOLLHUP)) && !(ev & (EPOLLIN | EPOLLOUT))) {
    close_connection(c);
    return;
  }
  if (ev & EPOLLIN) {
    do_read(c);
    if (c->closed) {
      return;
    }
  }
  // Attempt to flush anything queued by do_read/process_requests even when
  // only EPOLLIN fired — the immediate write avoids a needless latency hop.
  if (!c->out.empty() || c->want_close) {
    do_flush(c);
    if (c->closed) {
      return;
    }
  }
  if (c->want_close && !c->await_writable) {
    close_connection(c);
  }
}

void Worker::do_read(Connection* c) {
  char buf[kReadChunk];
  while (true) {
    const ssize_t n = ::read(c->fd, buf, sizeof(buf));
    if (n > 0) {
      c->parser.append(buf, static_cast<size_t>(n));
      if (static_cast<size_t>(n) < sizeof(buf)) {
        // Short read: with level-triggered semantics we could stop, but under
        // edge-triggered delivery we must read to EAGAIN. A short read from a
        // socket usually means the buffer drained, so keep trying once more.
        continue;
      }
      continue;
    }
    if (n == 0) {
      // Orderly EOF. The peer may have half-closed its write side after
      // pipelining requests, so finish every fully-buffered request and
      // best-effort flush the pending output before closing — dropping
      // acknowledged-protocol work here would lose client data.
      process_requests(c);
      if (!c->closed && !c->out.empty()) {
        do_flush(c);
      }
      close_connection(c);
      return;
    }
    if (errno == EINTR) {
      continue;
    }
    if (errno == EAGAIN || errno == EWOULDBLOCK) {
      break;
    }
    close_connection(c);  // ECONNRESET etc.
    return;
  }
  process_requests(c);
}

void Worker::process_requests(Connection* c) {
  while (auto req = c->parser.next()) {
    bool quit = false;
    handler_->handle(*req, &c->out, &quit);
    if (quit) {
      c->want_close = true;
    }
    if (c->out.size() - c->out_sent > kMaxOutBytes) {
      close_connection(c);  // client is not reading; drop it
      return;
    }
  }
  if (c->parser.error()) {
    close_connection(c);  // fatal protocol violation
    return;
  }
  c->parser.discard_consumed();
}

void Worker::do_flush(Connection* c) {
  while (c->out_sent < c->out.size()) {
    const ssize_t n =
        ::send(c->fd, c->out.data() + c->out_sent, c->out.size() - c->out_sent,
               MSG_NOSIGNAL);
    if (n > 0) {
      c->out_sent += static_cast<size_t>(n);
      continue;
    }
    if (n < 0 && errno == EINTR) {
      continue;
    }
    if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
      if (!c->await_writable) {
        loop_.mod(c->fd, EPOLLIN | EPOLLET | EPOLLOUT, c);
        c->await_writable = true;
      }
      return;
    }
    close_connection(c);
    return;
  }

  // Fully flushed.
  c->out.clear();
  c->out_sent = 0;
  if (c->await_writable) {
    loop_.mod(c->fd, EPOLLIN | EPOLLET, c);
    c->await_writable = false;
  }
}

void Worker::close_connection(Connection* c) {
  if (c->closed) {
    return;
  }
  c->closed = true;
  closed_list_.push_back(c);
  loop_.del(c->fd);
  ::close(c->fd);
  stats_->active_connections.fetch_sub(1, std::memory_order_relaxed);
}

void Worker::reap_closed() {
  if (closed_list_.empty()) {
    return;
  }
  for (Connection* c : closed_list_) {
    connections_.erase(c->fd);
  }
  closed_list_.clear();
}

}  // namespace kv::net
