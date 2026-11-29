// load_gen: unified latency/throughput load generator for the kvstore server
// and for redis-server. Speaks both wire protocols so benchmark parameters
// are matched exactly across systems under test.
//
// Methodology:
//   * Every measured operation is a synchronous request/response round trip
//     (no client-side pipelining) so latency numbers reflect single-op cost.
//   * Warmup prepopulates the keyspace with pipelined SETs (unmeasured).
//   * Threads start together on a barrier and stop together; throughput is
//     total completed ops divided by the wall span of the measured window.
//   * Per-type (GET/SET) latency samples are pooled across threads before
//     computing nearest-rank percentiles.
//
// Output: exactly one CSV row per invocation (or the header with
// --print-header).

#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <cmath>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cinttypes>
#include <condition_variable>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "protocol/protocol.h"

namespace {

struct Args {
  std::string server = "kv";       // "kv" | "redis"
  std::string host = "127.0.0.1";
  int port = 7379;
  int threads = 8;
  long total_ops = 120000;
  int get_pct = 50;
  long keyspace = 50000;
  int value_size = 64;
  std::string label = "default";
  std::string fsync_tag = "-";
  bool print_header = false;
};

Args parse_args(int argc, char** argv) {
  Args a;
  auto next = [&](int& i) -> std::string {
    if (i + 1 >= argc) {
      std::fprintf(stderr, "missing value for %s\n", argv[i]);
      std::exit(2);
    }
    return argv[++i];
  };
  for (int i = 1; i < argc; ++i) {
    const std::string s = argv[i];
    if (s == "--server") a.server = next(i);
    else if (s == "--host") a.host = next(i);
    else if (s == "--port") a.port = std::atoi(next(i).c_str());
    else if (s == "--threads") a.threads = std::atoi(next(i).c_str());
    else if (s == "--total-ops") a.total_ops = std::atol(next(i).c_str());
    else if (s == "--get-pct") a.get_pct = std::atoi(next(i).c_str());
    else if (s == "--keyspace") a.keyspace = std::atol(next(i).c_str());
    else if (s == "--value-size") a.value_size = std::atoi(next(i).c_str());
    else if (s == "--label") a.label = next(i);
    else if (s == "--fsync-tag") a.fsync_tag = next(i);
    else if (s == "--print-header") a.print_header = true;
    else { std::fprintf(stderr, "unknown arg %s\n", s.c_str()); std::exit(2); }
  }
  if (a.server != "kv" && a.server != "redis") {
    std::fprintf(stderr, "--server must be kv|redis\n");
    std::exit(2);
  }
  if (a.get_pct < 0 || a.get_pct > 100) {
    std::fprintf(stderr, "--get-pct must be 0..100\n");
    std::exit(2);
  }
  return a;
}

void print_header() {
  std::printf(
      "server,label,get_pct,fsync_tag,threads,total_ops,ok,gets,sets,"
      "get_p50_us,get_p90_us,get_p99_us,get_p999_us,"
      "set_p50_us,set_p90_us,set_p99_us,set_p999_us,tps\n");
}

struct Pct {
  double p50, p90, p99, p999;
};

Pct percentiles(std::vector<uint64_t>& v) {
  if (v.empty()) {
    return {-1, -1, -1, -1};
  }
  std::sort(v.begin(), v.end());
  // Nearest-rank: the smallest sample with at least p*N samples <= it, i.e.
  // index ceil(p*N) - 1 (clamped to the valid range).
  auto at = [&](double p) -> double {
    const double rank = std::ceil(p * static_cast<double>(v.size()));
    size_t i = rank < 1.0 ? 0 : static_cast<size_t>(rank) - 1;
    if (i >= v.size()) i = v.size() - 1;
    return static_cast<double>(v[i]) / 1000.0;  // ns -> us
  };
  return {at(0.50), at(0.90), at(0.99), at(0.999)};
}

// ---------------------------------------------------------------------------
// Buffered TCP connection with parsers for both protocols.
// ---------------------------------------------------------------------------
class BenchConn {
 public:
  ~BenchConn() { disconnect(); }

  bool connect(const std::string& host, int port) {
    fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd_ < 0) {
      return false;
    }
    sockaddr_in sa{};
    sa.sin_family = AF_INET;
    sa.sin_port = ::htons(static_cast<uint16_t>(port));
    if (::inet_pton(AF_INET, host.c_str(), &sa.sin_addr) != 1 ||
        ::connect(fd_, reinterpret_cast<sockaddr*>(&sa), sizeof(sa)) != 0) {
      ::close(fd_);
      fd_ = -1;
      return false;
    }
    int one = 1;
    ::setsockopt(fd_, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    // Never block forever on a dead peer, but tolerate very slow durable
    // paths (fsync=always makes a deep pipelined warmup batch take many
    // sequential disk syncs server-side).
    timeval tv{};
    tv.tv_sec = 600;
    ::setsockopt(fd_, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    req_.reserve(256);
    return true;
  }

  void disconnect() {
    if (fd_ >= 0) {
      ::close(fd_);
      fd_ = -1;
    }
  }

  // ---- kv binary protocol -------------------------------------------------

  // Pipelined warmup SETs for key indices [begin, end).
  bool warmup_kv(long begin, long end) {
    constexpr long kBatch = 512;
    std::vector<char> pipe;
    pipe.reserve(128 * 1024);
    for (long base = begin; base < end;) {
      const long stop = std::min(end, base + kBatch);
      pipe.clear();
      for (long i = base; i < stop; ++i) {
        kv::protocol::encode_request(pipe, kv::protocol::Opcode::Set, 0,
                                     key_name(i), value_);
      }
      if (!send_all(pipe.data(), pipe.size())) {
        return false;
      }
      if (!drain_kv_replies(stop - base)) {
        return false;
      }
      base = stop;
    }
    return true;
  }

  bool kv_op(bool is_get, long key_idx, uint64_t& latency_ns) {
    const std::string k = key_name(key_idx);
    req_.clear();
    kv::protocol::encode_request(req_,
                                 is_get ? kv::protocol::Opcode::Get
                                        : kv::protocol::Opcode::Set,
                                 // GET carries no value: sending one inflated
                                 // every kv GET by value_size bytes and
                                 // skewed the comparison against Redis.
                                 0, k,
                                 is_get ? std::string_view{}
                                        : std::string_view(value_));
    const auto t0 = std::chrono::steady_clock::now();
    if (!send_all(req_.data(), req_.size())) {
      return false;
    }
    kv::protocol::Status st;
    if (!kv_wait_reply(st)) {
      return false;
    }
    const auto t1 = std::chrono::steady_clock::now();
    latency_ns = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
    return st == kv::protocol::Status::Ok;
  }

  // ---- RESP (redis) --------------------------------------------------------

  bool warmup_resp(long begin, long end) {
    constexpr long kBatch = 512;
    std::vector<char> pipe;
    pipe.reserve(128 * 1024);
    for (long base = begin; base < end;) {
      const long stop = std::min(end, base + kBatch);
      pipe.clear();
      for (long i = base; i < stop; ++i) {
        resp_cmd3(pipe, "SET", key_name(i), value_);
      }
      if (!send_all(pipe.data(), pipe.size())) {
        return false;
      }
      for (long c = base; c < stop; ++c) {
        std::string line;
        if (!read_line(line) || line != "+OK") {
          return false;
        }
      }
      base = stop;
    }
    return true;
  }

  bool resp_op(bool is_get, long key_idx, uint64_t& latency_ns) {
    const std::string k = key_name(key_idx);
    req_.clear();
    if (is_get) {
      resp_cmd2(req_, "GET", k);
    } else {
      resp_cmd3(req_, "SET", k, value_);
    }
    const auto t0 = std::chrono::steady_clock::now();
    if (!send_all(req_.data(), req_.size())) {
      return false;
    }
    bool ok = false;
    if (!resp_wait_reply(is_get, ok)) {
      return false;
    }
    const auto t1 = std::chrono::steady_clock::now();
    latency_ns = static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(t1 - t0).count());
    return ok;
  }

  void set_value(std::string v) { value_ = std::move(v); }

 private:
  static std::string key_name(long idx) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "key%08ld", idx);
    return buf;
  }

  void resp_append(std::vector<char>& o, std::initializer_list<const std::string*> parts) = delete;

  bool send_all(const char* d, size_t n) {
    size_t off = 0;
    while (off < n) {
      const ssize_t w = ::send(fd_, d + off, n - off, MSG_NOSIGNAL);
      if (w > 0) {
        off += static_cast<size_t>(w);
      } else if (w < 0 && errno == EINTR) {
        continue;
      } else {
        return false;
      }
    }
    return true;
  }

  bool fill() {
    char tmp[65536];
    ssize_t n;
    do {
      n = ::recv(fd_, tmp, sizeof(tmp), 0);
    } while (n < 0 && errno == EINTR);
    if (n <= 0) {
      return false;
    }
    rbuf_.insert(rbuf_.end(), tmp, tmp + n);
    return true;
  }

  void consume(size_t n) {
    rpos_ += n;
    if (rpos_ == rbuf_.size()) {
      rbuf_.clear();
      rpos_ = 0;
    } else if (rpos_ > 1024 * 1024) {
      rbuf_.erase(rbuf_.begin(), rbuf_.begin() + static_cast<long>(rpos_));
      rpos_ = 0;
    }
  }

  bool kv_wait_reply(kv::protocol::Status& st) {
    while (true) {
      size_t consumed = 0;
      auto r = kv::protocol::decode_response(rbuf_.data() + rpos_,
                                             rbuf_.size() - rpos_, consumed);
      if (r.valid) {
        consume(consumed);
        st = r.status;
        return true;
      }
      if (!r.incomplete) {
        return false;
      }
      if (!fill()) {
        return false;
      }
    }
  }

  bool drain_kv_replies(long count) {
    for (long c = 0; c < count; ++c) {
      kv::protocol::Status st;
      if (!kv_wait_reply(st) || st != kv::protocol::Status::Ok) {
        return false;
      }
    }
    return true;
  }

  // RESP encoding: "*N\r\n" followed by N bulk strings.
  void resp_bulk(std::vector<char>& o, const std::string& s) {
    char hdr[32];
    std::snprintf(hdr, sizeof(hdr), "$%zu\r\n", s.size());
    o.insert(o.end(), hdr, hdr + std::strlen(hdr));
    o.insert(o.end(), s.begin(), s.end());
    o.push_back('\r');
    o.push_back('\n');
  }

  void resp_cmd2(std::vector<char>& o, const std::string& a1,
                 const std::string& a2) {
    resp_head(o, 2);
    resp_bulk(o, a1);
    resp_bulk(o, a2);
  }

  void resp_cmd3(std::vector<char>& o, const std::string& a1,
                 const std::string& a2, const std::string& a3) {
    resp_head(o, 3);
    resp_bulk(o, a1);
    resp_bulk(o, a2);
    resp_bulk(o, a3);
  }

  void resp_head(std::vector<char>& o, size_t n) {
    char hdr[16];
    std::snprintf(hdr, sizeof(hdr), "*%zu\r\n", n);
    o.insert(o.end(), hdr, hdr + std::strlen(hdr));
  }

  bool read_line(std::string& out) {
    out.clear();
    while (true) {
      for (size_t i = rpos_; i + 1 < rbuf_.size(); ++i) {
        if (rbuf_[i] == '\r' && rbuf_[i + 1] == '\n') {
          out.assign(rbuf_.data() + rpos_, i - rpos_);
          consume(i + 2 - rpos_);
          return true;
        }
      }
      if (!fill()) {
        return false;
      }
    }
  }

  bool read_bytes(size_t n, std::string& out) {
    out.clear();
    while (rbuf_.size() - rpos_ < n) {
      if (!fill()) {
        return false;
      }
    }
    out.assign(rbuf_.data() + rpos_, n);
    consume(n);
    return true;
  }

  bool resp_wait_reply(bool is_get, bool& ok) {
    std::string line;
    if (!read_line(line) || line.empty()) {
      return false;
    }
    switch (line[0]) {
      case '+':
        ok = (line == "+OK");
        return true;
      case '-':
        ok = false;
        return true;
      case '$': {
        const long len = std::atol(line.c_str() + 1);
        if (len < 0) {
          ok = false;  // nil
          return is_get ? true : false;
        }
        std::string payload;
        if (!read_bytes(static_cast<size_t>(len) + 2, payload)) {
          return false;
        }
        ok = is_get || true;
        return true;
      }
      default:
        return false;
    }
  }

  int fd_ = -1;
  std::vector<char> rbuf_;
  size_t rpos_ = 0;
  std::vector<char> req_;
  std::string value_;
};

// ---------------------------------------------------------------------------
// Load workers
// ---------------------------------------------------------------------------

class Barrier {
 public:
  explicit Barrier(int n) : n_(n), left_(n) {}
  void wait() {
    std::unique_lock<std::mutex> lock(mtx_);
    const unsigned g = gen_;
    if (--left_ == 0) {
      left_ = n_;
      ++gen_;
      cv_.notify_all();
    } else {
      cv_.wait(lock, [&] { return gen_ != g; });
    }
  }

 private:
  int n_;
  int left_;
  unsigned gen_ = 0;
  std::mutex mtx_;
  std::condition_variable cv_;
};

struct ThreadResult {
  std::vector<uint64_t> get_ns;
  std::vector<uint64_t> set_ns;
  uint64_t t_start_ns = 0;
  uint64_t t_end_ns = 0;
  long ops = 0;
  bool ok = true;
};

uint64_t now_ns() {
  return static_cast<uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
      std::chrono::steady_clock::now().time_since_epoch()).count());
}

void worker(int tid, const Args& a, Barrier& bar, ThreadResult& res) {
  BenchConn conn;
  conn.set_value(std::string(static_cast<size_t>(a.value_size), 'v'));
  if (!conn.connect(a.host, a.port)) {
    res.ok = false;
    bar.wait();  // don't stall siblings
    bar.wait();
    return;
  }

  const long per = a.keyspace / a.threads;
  const long rem = a.keyspace % a.threads;
  const long begin = tid * per + (tid < rem ? tid : rem);
  const long count = per + (tid < rem ? 1 : 0);
  const long end = begin + count;

  bool warmed = a.server == "kv" ? conn.warmup_kv(begin, end)
                                 : conn.warmup_resp(begin, end);
  if (!warmed) {
    res.ok = false;
    bar.wait();
    bar.wait();
    return;
  }

  const long n_ops = a.total_ops / a.threads + (tid < a.total_ops % a.threads ? 1 : 0);

  bar.wait();  // aligned start

  res.t_start_ns = now_ns();
  std::mt19937_64 rng(0x5EED1234u + static_cast<uint64_t>(tid));
  res.get_ns.reserve(static_cast<size_t>(n_ops));
  res.set_ns.reserve(static_cast<size_t>(n_ops));

  for (long i = 0; i < n_ops; ++i) {
    const bool is_get = static_cast<int>(rng() % 100) < a.get_pct;
    const long idx = static_cast<long>(rng() % static_cast<uint64_t>(a.keyspace));
    uint64_t ns = 0;
    const bool ok = a.server == "kv" ? conn.kv_op(is_get, idx, ns)
                                     : conn.resp_op(is_get, idx, ns);
    if (!ok) {
      res.ok = false;
      break;
    }
    if (is_get) {
      res.get_ns.push_back(ns);
    } else {
      res.set_ns.push_back(ns);
    }
    ++res.ops;
  }
  res.t_end_ns = now_ns();

  bar.wait();  // aligned stop
  conn.disconnect();
}

}  // namespace

int main(int argc, char** argv) {
  Args a = parse_args(argc, argv);
  if (a.print_header) {
    print_header();
    return 0;
  }

  if (a.threads < 1) a.threads = 1;
  if (a.total_ops < 1) a.total_ops = 1;
  if (a.keyspace < 1) a.keyspace = 1;  // used as a modulus below
  if (a.value_size < 0) a.value_size = 0;

  std::vector<ThreadResult> results(static_cast<size_t>(a.threads));
  Barrier bar(a.threads);
  std::vector<std::thread> ts;
  ts.reserve(static_cast<size_t>(a.threads));
  for (int t = 0; t < a.threads; ++t) {
    ts.emplace_back([t, &a, &bar, &res = results[static_cast<size_t>(t)]] {
      worker(t, a, bar, res);
    });
  }
  for (auto& th : ts) {
    th.join();
  }

  bool all_ok = true;
  long gets = 0, sets = 0;
  std::vector<uint64_t> all_get, all_set;
  uint64_t earliest = UINT64_MAX, latest = 0;
  for (const auto& r : results) {
    all_ok = all_ok && r.ok;
    gets += static_cast<long>(r.get_ns.size());
    sets += static_cast<long>(r.set_ns.size());
    all_get.insert(all_get.end(), r.get_ns.begin(), r.get_ns.end());
    all_set.insert(all_set.end(), r.set_ns.begin(), r.set_ns.end());
    if (r.ops > 0) {
      earliest = std::min(earliest, r.t_start_ns);
      latest = std::max(latest, r.t_end_ns);
    }
  }

  const Pct g = percentiles(all_get);
  const Pct s = percentiles(all_set);
  double tps = 0;
  if (latest > earliest) {
    tps = static_cast<double>(gets + sets) /
          (static_cast<double>(latest - earliest) / 1e9);
  }

  std::printf(
      "%s,%s,%d,%s,%d,%ld,%d,%ld,%ld,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.2f,%.0f\n",
      a.server.c_str(), a.label.c_str(), a.get_pct, a.fsync_tag.c_str(),
      a.threads, a.total_ops, all_ok ? 1 : 0, gets, sets, g.p50, g.p90, g.p99,
      g.p999, s.p50, s.p90, s.p99, s.p999, tps);
  return all_ok ? 0 : 1;
}
