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
    connections_.emplace(fd, std::move(c));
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
    for (int i = 0; i < n; ++i) {
      void* ctx = events[i].data.ptr;
      if (ctx == this) {
        // Wake event: drain the counter and pick up newly adopted fds.
        uint64_t cnt = 0;
        while (::read(wake_fd_, &cnt, sizeof(cnt)) ==
               static_cast<ssize_t>(sizeof(cnt))) {
        }
        register_pending();
        continue;
      }
      auto* c = static_cast<Connection*>(ctx);
      if (!c->closed) {
        service_event(c, events[i].events);
      }
    }
    reap_closed();
  }

  reap_closed();
  for (auto& kv : connections_) {
    stats_->active_connections.fetch_sub(1, std::memory_order_relaxed);
    ::close(kv.first);
  }
  connections_.clear();

  // fds handed over by the acceptor but never registered would otherwise leak.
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
  if (c->read_paused) {
    // Over the output high-water mark: leave new input in the socket buffer
    // (TCP flow control pushes back on the client). do_flush resumes reading
    // once the backlog has drained.
    return;
  }
  char buf[kReadChunk];
  while (true) {
    const ssize_t n = ::read(c->fd, buf, sizeof(buf));
    if (n > 0) {
      if (c->want_close) {
        continue;  // after QUIT: drain and discard anything else the peer sends
      }
      c->parser.append(buf, static_cast<size_t>(n));
      // Edge-triggered delivery means we must keep reading to EAGAIN, so a
      // fast sender could otherwise grow the parser buffer without bound.
      // Execute complete frames as soon as enough input has piled up; what
      // remains buffered is then at most one partial frame plus one chunk.
      if (c->parser.buffered() >= kInHighWater) {
        process_requests(c);
        if (c->closed || c->read_paused) {
          return;
        }
      }
      continue;
    }
    if (n == 0) {
      // Orderly EOF. The peer may have half-closed its write side after
      // pipelining requests, so finish every fully-buffered request and close
      // only once all of their output has been sent: service_event (or the
      // EPOLLOUT path, if the socket buffer fills) closes after the flush.
      // Closing right after one best-effort send truncated large replies.
      process_requests(c);
      if (!c->closed && !c->read_paused) {
        c->want_close = true;
      }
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
  if (c->want_close) {
    return;  // QUIT already handled: nothing after it may execute
  }
  // Drop the already-sent prefix before appending more, so a client that
  // always keeps some output outstanding cannot grow `out` without bound.
  if (c->out_sent > 0 && c->out_sent >= c->out.size() / 2) {
    c->out.erase(c->out.begin(),
                 c->out.begin() + static_cast<std::ptrdiff_t>(c->out_sent));
    c->out_sent = 0;
  }
  c->read_paused = false;
  while (true) {
    if (c->out.size() - c->out_sent >= kOutHighWater) {
      // Enough output is queued: hold the remaining pipelined requests in
      // the parser until the client reads. Previously this closed the
      // connection, so a pipelining client asking for a few large values
      // was disconnected and received nothing.
      c->read_paused = true;
      break;
    }
    auto req = c->parser.next();
    if (!req) {
      break;
    }
    bool quit = false;
    handler_->handle(*req, &c->out, &quit);
    if (quit) {
      // QUIT ends the session: requests pipelined behind it must not run.
      c->want_close = true;
      c->parser.reset();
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
  while (true) {
    while (c->out_sent < c->out.size()) {
      const ssize_t n = ::send(c->fd, c->out.data() + c->out_sent,
                               c->out.size() - c->out_sent, MSG_NOSIGNAL);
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
    if (!c->read_paused) {
      break;
    }
    // Requests were held back for backpressure. Edge-triggered epoll will
    // not report input that already arrived, so resume explicitly: run what
    // is buffered, then read whatever is waiting in the socket.
    process_requests(c);
    if (c->closed) {
      return;
    }
    if (!c->read_paused) {
      do_read(c);
      if (c->closed) {
        return;
      }
    }
  }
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
  // Shut the socket down now (peer sees the close immediately) but keep the
  // descriptor open until reap_closed() has removed it from connections_.
  // Closing it here would let accept4() hand the same fd number to a new
  // client while the stale entry is still in the map; register_pending()'s
  // emplace() would then fail, destroying the new Connection while epoll
  // still holds a pointer to it (use-after-free).
  ::shutdown(c->fd, SHUT_RDWR);
  stats_->active_connections.fetch_sub(1, std::memory_order_relaxed);
}

void Worker::reap_closed() {
  if (closed_list_.empty()) {
    return;
  }
  for (Connection* c : closed_list_) {
    const int fd = c->fd;
    connections_.erase(fd);  // destroys *c
    ::close(fd);
  }
  closed_list_.clear();
}

}  // namespace kv::net
