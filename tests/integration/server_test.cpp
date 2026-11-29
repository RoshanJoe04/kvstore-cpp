// Integration tests: run the full network stack (acceptor + workers + epoll)
// against raw-socket clients. No client library is used beyond the protocol
// encoder/decoder under test.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <string>
#include <thread>
#include <vector>

#include "catch.hpp"
#include "net/server.h"
#include "protocol/protocol.h"
#include "server/config.h"
#include "server/kv_handler.h"
#include "server/stats.h"
#include "storage/sharded_map.h"

namespace {

using kv::protocol::decode_response;
using kv::protocol::encode_request;
using kv::protocol::encode_response;
using kv::protocol::Opcode;
using kv::protocol::Response;
using kv::protocol::Status;

constexpr int kConnectTimeoutMs = 3000;

int connect_tcp(uint16_t port) {
  int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    return -1;
  }
  sockaddr_in sa;
  std::memset(&sa, 0, sizeof(sa));
  sa.sin_family = AF_INET;
  sa.sin_port = ::htons(port);
  ::inet_pton(AF_INET, "127.0.0.1", &sa.sin_addr);

  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(kConnectTimeoutMs);
  while (std::chrono::steady_clock::now() < deadline) {
    if (::connect(fd, reinterpret_cast<sockaddr*>(&sa), sizeof(sa)) == 0) {
      int one = 1;
      ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
      return fd;
    }
    if (errno != ECONNREFUSED && errno != EAGAIN) {
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  ::close(fd);
  return -1;
}

bool send_all(int fd, const char* data, size_t len) {
  size_t off = 0;
  while (off < len) {
    const ssize_t n = ::send(fd, data + off, len - off, MSG_NOSIGNAL);
    if (n > 0) {
      off += static_cast<size_t>(n);
    } else if (n < 0 && errno == EINTR) {
      continue;
    } else {
      return false;
    }
  }
  return true;
}

// Minimal blocking raw-socket client. Buffers received bytes so that several
// responses arriving in one TCP segment are all decodable.
struct RawClient {
  int fd = -1;
  std::string buf;
  size_t pos = 0;  // parse cursor into buf

  explicit RawClient(uint16_t port) { fd = connect_tcp(port); }

  ~RawClient() {
    if (fd >= 0) {
      ::close(fd);
    }
  }

  // Returns an invalid Response on timeout or EOF.
  Response recv_response() {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (true) {
      size_t consumed = 0;
      Response r = decode_response(buf.data() + pos, buf.size() - pos, consumed);
      if (r.valid) {
        pos += consumed;
        if (pos == buf.size()) {
          buf.clear();
          pos = 0;
        }
        return r;
      }
      if (!r.incomplete) {
        return Response{};  // definitive decode failure
      }
      if (std::chrono::steady_clock::now() > deadline) {
        return Response{};
      }
      char chunk[4096];
      const ssize_t n = ::recv(fd, chunk, sizeof(chunk), 0);
      if (n > 0) {
        buf.append(chunk, static_cast<size_t>(n));
      } else if (n == 0 || errno != EINTR) {
        return Response{};  // EOF or error
      }
    }
  }

  bool send(const std::vector<char>& data) {
    return send_all(fd, data.data(), data.size());
  }

  // Waits for the server to close; true on clean EOF.
  bool wait_for_close() {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < deadline) {
      char b[64];
      const ssize_t n = ::recv(fd, b, sizeof(b), MSG_DONTWAIT);
      if (n == 0) {
        return true;
      }
      if (n < 0 && errno != EINTR && errno != EAGAIN &&
          errno != EWOULDBLOCK) {
        return false;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    return false;
  }
};

struct TestServer {
  kv::storage::ShardedMap store{8};
  kv::ServerStats stats;
  kv::Config cfg;
  std::unique_ptr<kv::KvHandler> handler;
  std::unique_ptr<kv::net::Server> server;
  bool ok = false;

  explicit TestServer(int workers) {
    cfg.bind = "127.0.0.1";
    cfg.port = 0;  // ephemeral
    cfg.max_key_len = 1024 * 1024;
    cfg.max_value_len = 16 * 1024 * 1024;
    handler = std::make_unique<kv::KvHandler>(&store, &cfg, &stats);
    server = std::make_unique<kv::net::Server>(
        cfg.bind, cfg.port, workers, handler.get(), cfg.max_key_len,
        cfg.max_value_len);
    ok = server->start() && server->port() != 0;
  }

  ~TestServer() { server->stop(); }

  uint16_t port() const { return server->port(); }
};

}  // namespace

TEST_CASE("set/get/del/ping roundtrip over TCP", "[net]") {
  TestServer ts(2);
  REQUIRE(ts.ok);
  RawClient c(ts.port());
  REQUIRE(c.fd >= 0);

  std::vector<char> req;

  encode_request(req, Opcode::Set, 0, "alpha", "one");
  REQUIRE(c.send(req));
  auto r = c.recv_response();
  REQUIRE(r.valid);
  REQUIRE(r.status == Status::Ok);
  req.clear();

  encode_request(req, Opcode::Get, 0, "alpha", "");
  REQUIRE(c.send(req));
  r = c.recv_response();
  REQUIRE(r.valid);
  REQUIRE(r.status == Status::Ok);
  REQUIRE(r.value == "one");
  req.clear();

  encode_request(req, Opcode::Del, 0, "alpha", "");
  REQUIRE(c.send(req));
  r = c.recv_response();
  REQUIRE(r.valid);
  REQUIRE(r.status == Status::Ok);
  req.clear();

  encode_request(req, Opcode::Get, 0, "alpha", "");
  REQUIRE(c.send(req));
  r = c.recv_response();
  REQUIRE(r.valid);
  REQUIRE(r.status == Status::NotFound);
  req.clear();

  encode_request(req, Opcode::Ping, 0, "", "");
  REQUIRE(c.send(req));
  r = c.recv_response();
  REQUIRE(r.valid);
  REQUIRE(r.status == Status::Ok);
}

TEST_CASE("pipelined requests get pipelined responses", "[net]") {
  TestServer ts(2);
  REQUIRE(ts.ok);
  RawClient c(ts.port());
  REQUIRE(c.fd >= 0);

  std::vector<char> batch;
  for (int i = 0; i < 10; ++i) {
    encode_request(batch, Opcode::Set, 0, "k" + std::to_string(i),
                   "v" + std::to_string(i));
  }
  for (int i = 0; i < 10; ++i) {
    encode_request(batch, Opcode::Get, 0, "k" + std::to_string(i), "");
  }
  REQUIRE(c.send(batch));

  for (int i = 0; i < 20; ++i) {
    auto r = c.recv_response();
    REQUIRE(r.valid);
    REQUIRE(r.status == Status::Ok);
    if (i >= 10) {
      REQUIRE(r.value == "v" + std::to_string(i - 10));
    }
  }
}

TEST_CASE("frames split across writes are parsed once complete", "[net]") {
  TestServer ts(1);
  REQUIRE(ts.ok);
  RawClient c(ts.port());
  REQUIRE(c.fd >= 0);

  std::vector<char> frame;
  encode_request(frame, Opcode::Set, 0, "splitkey", "splitvalue");

  // Trickle the frame out in small chunks with pauses between them.
  size_t offsets[] = {0, 4, 9, frame.size() - 3};
  for (size_t i = 0; i < 4; ++i) {
    const size_t begin = offsets[i];
    const size_t end = (i + 1 < 4) ? offsets[i + 1] : frame.size();
    REQUIRE(send_all(c.fd, frame.data() + begin, end - begin));
    std::this_thread::sleep_for(std::chrono::milliseconds(30));
  }

  auto r = c.recv_response();
  REQUIRE(r.valid);
  REQUIRE(r.status == Status::Ok);
}

TEST_CASE("concurrent clients each see their own data", "[net]") {
  TestServer ts(4);
  REQUIRE(ts.ok);
  constexpr int kThreads = 8;
  constexpr int kOps = 400;
  std::vector<std::thread> clients;
  std::vector<bool> ok(kThreads, true);

  for (int t = 0; t < kThreads; ++t) {
    clients.emplace_back([t, &ts, &ok] {
      RawClient c(ts.port());
      if (c.fd < 0) {
        ok[static_cast<size_t>(t)] = false;
        return;
      }
      for (int i = 0; i < kOps; ++i) {
        const std::string key = "t" + std::to_string(t) + ":" + std::to_string(i);
        const std::string val = "value-" + key;

        std::vector<char> req;
        encode_request(req, Opcode::Set, 0, key, val);
        if (!c.send(req)) {
          ok[static_cast<size_t>(t)] = false;
          break;
        }
        auto r = c.recv_response();
        if (!r.valid || r.status != Status::Ok) {
          ok[static_cast<size_t>(t)] = false;
          break;
        }
        req.clear();
        encode_request(req, Opcode::Get, 0, key, "");
        if (!c.send(req)) {
          ok[static_cast<size_t>(t)] = false;
          break;
        }
        r = c.recv_response();
        if (!r.valid || r.status != Status::Ok || r.value != val) {
          ok[static_cast<size_t>(t)] = false;
          break;
        }
      }
    });
  }
  for (auto& th : clients) {
    th.join();
  }
  for (int t = 0; t < kThreads; ++t) {
    INFO("client thread " << t);
    REQUIRE(ok[static_cast<size_t>(t)]);
  }
}

TEST_CASE("QUIT closes the connection after the response", "[net]") {
  TestServer ts(1);
  REQUIRE(ts.ok);
  RawClient c(ts.port());
  REQUIRE(c.fd >= 0);

  std::vector<char> req;
  encode_request(req, Opcode::Quit, 0, "", "");
  REQUIRE(c.send(req));

  auto r = c.recv_response();
  REQUIRE(r.valid);
  REQUIRE(r.status == Status::Ok);
  REQUIRE(c.wait_for_close());
}

TEST_CASE("requests pipelined after QUIT are not executed", "[net]") {
  TestServer ts(1);
  REQUIRE(ts.ok);
  RawClient c(ts.port());
  REQUIRE(c.fd >= 0);

  // One write: QUIT immediately followed by a SET.
  std::vector<char> req;
  encode_request(req, Opcode::Quit, 0, "", "");
  encode_request(req, Opcode::Set, 0, "after-quit", "should-not-exist");
  REQUIRE(c.send(req));

  auto r = c.recv_response();
  REQUIRE(r.valid);
  REQUIRE(r.status == Status::Ok);
  REQUIRE(c.wait_for_close());

  std::string v;
  REQUIRE_FALSE(ts.store.get("after-quit", v));
}

TEST_CASE("garbage magic byte gets the connection closed", "[net]") {
  TestServer ts(1);
  REQUIRE(ts.ok);
  RawClient c(ts.port());
  REQUIRE(c.fd >= 0);

  const char garbage[] = "\x00\x01\x02\x03not-a-frame";
  REQUIRE(send_all(c.fd, garbage, sizeof(garbage) - 1));
  REQUIRE(c.wait_for_close());
}

TEST_CASE("pipelined requests are answered before a half-close", "[net]") {
  TestServer ts(1);
  REQUIRE(ts.ok);
  RawClient c(ts.port());
  REQUIRE(c.fd >= 0);

  // Send two requests then close only our write side; the server must still
  // process the buffered frames and deliver both responses.
  std::vector<char> batch;
  encode_request(batch, Opcode::Set, 0, "halfclose", "value-before-eof");
  encode_request(batch, Opcode::Get, 0, "halfclose", "");
  REQUIRE(send_all(c.fd, batch.data(), batch.size()));
  REQUIRE(::shutdown(c.fd, SHUT_WR) == 0);

  auto r1 = c.recv_response();
  REQUIRE(r1.valid);
  REQUIRE(r1.status == Status::Ok);
  auto r2 = c.recv_response();
  REQUIRE(r2.valid);
  REQUIRE(r2.status == Status::Ok);
  REQUIRE(r2.value == "value-before-eof");
}

TEST_CASE("oversized length fields are rejected without allocation", "[net]") {
  TestServer ts(1);
  REQUIRE(ts.ok);
  RawClient c(ts.port());
  REQUIRE(c.fd >= 0);

  // Hand-built header claiming a ~2 GiB key: must be rejected at parse time
  // (before any payload allocation) and the connection closed.
  const unsigned char frame[15] = {
      0xA5, 0x01, static_cast<unsigned char>(Opcode::Set),  // magic|ver|op
      0x00, 0x00, 0x00, 0x00,                              // flags
      0xFF, 0xFF, 0xFF, 0xFF,                              // key_len
      0x00, 0x00, 0x00, 0x00};                             // value_len
  REQUIRE(send_all(c.fd, reinterpret_cast<const char*>(frame), sizeof(frame)));
  REQUIRE(c.wait_for_close());
}

TEST_CASE("keys up to the configured limit are accepted", "[net]") {
  TestServer ts(1);
  REQUIRE(ts.ok);
  RawClient c(ts.port());
  REQUIRE(c.fd >= 0);

  // Exactly max_key_len bytes: inclusive boundary must work end to end.
  const std::string big_key(static_cast<size_t>(ts.cfg.max_key_len), 'k');
  std::vector<char> req;
  encode_request(req, Opcode::Set, 0, big_key, "big-value");
  REQUIRE(c.send(req));
  auto r = c.recv_response();
  REQUIRE(r.valid);
  REQUIRE(r.status == Status::Ok);

  req.clear();
  encode_request(req, Opcode::Get, 0, big_key, "");
  REQUIRE(c.send(req));
  r = c.recv_response();
  REQUIRE(r.valid);
  REQUIRE(r.status == Status::Ok);
  REQUIRE(r.value == "big-value");
}

namespace {

// SETs `key` to a 4 MiB value and returns that value.
std::string set_big_value(RawClient& c, const std::string& key) {
  const std::string big(4 * 1024 * 1024, 'z');
  std::vector<char> req;
  encode_request(req, Opcode::Set, 0, key, big);
  REQUIRE(c.send(req));
  auto r = c.recv_response();
  REQUIRE(r.valid);
  REQUIRE(r.status == Status::Ok);
  return big;
}

}  // namespace

TEST_CASE("pipelined GETs of large values are throttled, not dropped",
          "[net]") {
  // 20 x 4 MiB = 80 MiB of replies to ~300 bytes of requests: the server used
  // to close the connection (output cap) before sending a single byte.
  TestServer ts(1);
  REQUIRE(ts.ok);
  RawClient c(ts.port());
  REQUIRE(c.fd >= 0);
  const std::string big = set_big_value(c, "big");

  constexpr int kGets = 20;
  std::vector<char> req;
  for (int i = 0; i < kGets; ++i) {
    encode_request(req, Opcode::Get, 0, "big", "");
  }
  encode_request(req, Opcode::Ping, 0, "", "");
  REQUIRE(c.send(req));
  for (int i = 0; i < kGets; ++i) {
    auto r = c.recv_response();
    REQUIRE(r.valid);
    REQUIRE(r.status == Status::Ok);
    REQUIRE(r.value.size() == big.size());
  }
  auto r = c.recv_response();
  REQUIRE(r.valid);
  REQUIRE(r.status == Status::Ok);
}

TEST_CASE("large replies are fully delivered after a half-close", "[net]") {
  // The server used to close right after one best-effort send on EOF, so any
  // reply that did not fit in the socket buffer was cut off mid-frame.
  TestServer ts(1);
  REQUIRE(ts.ok);
  RawClient c(ts.port());
  REQUIRE(c.fd >= 0);
  const std::string big = set_big_value(c, "big");

  constexpr int kGets = 8;
  std::vector<char> req;
  for (int i = 0; i < kGets; ++i) {
    encode_request(req, Opcode::Get, 0, "big", "");
  }
  REQUIRE(c.send(req));
  REQUIRE(::shutdown(c.fd, SHUT_WR) == 0);
  for (int i = 0; i < kGets; ++i) {
    auto r = c.recv_response();
    REQUIRE(r.valid);
    REQUIRE(r.status == Status::Ok);
    REQUIRE(r.value.size() == big.size());
  }
  REQUIRE(c.wait_for_close());
}
