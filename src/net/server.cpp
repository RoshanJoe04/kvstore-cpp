#include "net/server.h"

#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstdio>
#include <thread>
#include <utility>

#include "net/socket_utils.h"

namespace kv::net {

Server::Server(const std::string& bind_addr, uint16_t port, int num_workers,
               RequestHandler* handler, uint32_t max_key_len,
               uint32_t max_value_len, int backlog)
    : bind_addr_(bind_addr),
      requested_port_(port),
      backlog_(backlog),
      handler_(handler),
      max_key_len_(max_key_len),
      max_value_len_(max_value_len) {
  if (num_workers < 1) {
    num_workers = 1;
  }
  workers_.reserve(static_cast<size_t>(num_workers));
  for (int i = 0; i < num_workers; ++i) {
    workers_.push_back(std::make_unique<Worker>(
        i, handler_, &net_stats_, max_key_len_, max_value_len_));
  }
}

Server::~Server() { stop(); }

bool Server::start() {
  listen_fd_ = create_listen_socket(bind_addr_.c_str(), requested_port_,
                                    backlog_);
  if (listen_fd_ < 0) {
    std::perror("kvserver: listen");
    return false;
  }
  port_ = local_port(listen_fd_);

  for (auto& w : workers_) {
    w->start();
  }
  acceptor_ = std::thread([this] { accept_loop(); });
  return true;
}

void Server::accept_loop() {
  while (!stop_.load(std::memory_order_acquire)) {
    pollfd p{};
    p.fd = listen_fd_;
    p.events = POLLIN;
    const int r = ::poll(&p, 1, 200);
    if (r <= 0) {
      continue;  // timeout or EINTR: re-check stop flag
    }
    while (true) {
      int cfd =
          ::accept4(listen_fd_, nullptr, nullptr, SOCK_NONBLOCK | SOCK_CLOEXEC);
      if (cfd < 0) {
        if (errno == EINTR) {
          continue;
        }
        if (errno == EMFILE || errno == ENFILE || errno == ENOBUFS ||
            errno == ENOMEM) {
          // Resource exhaustion: the pending connection stays in the backlog,
          // so poll() would report it readable again immediately and this
          // thread would spin at 100% CPU. Back off briefly instead.
          std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        break;  // EAGAIN or transient failure; poll() retries
      }
      set_nodelay(cfd);
      Worker& w = *workers_[next_worker_];
      next_worker_ = (next_worker_ + 1) % workers_.size();
      w.adopt_fd(cfd);
    }
  }
}

void Server::stop() {
  bool expected = false;
  if (!stop_.compare_exchange_strong(expected, true)) {
    return;  // already stopped
  }
  if (acceptor_.joinable()) {
    acceptor_.join();
  }
  if (listen_fd_ >= 0) {
    ::close(listen_fd_);
    listen_fd_ = -1;
  }
  for (auto& w : workers_) {
    w->stop_and_join();
  }
}

}  // namespace kv::net
