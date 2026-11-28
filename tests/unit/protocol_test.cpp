#include "catch.hpp"

#include "protocol/protocol.h"

#include <random>
#include <string>
#include <vector>

using namespace kv::protocol;

TEST_CASE("encode/decode request round-trip", "[protocol]") {
  std::vector<char> buf;
  encode_request(buf, Opcode::Set, 0, "mykey", "myvalue");

  REQUIRE(buf.size() == kRequestHeaderSize + 5 + 7);

  FrameParser parser(1024, 1024);
  parser.append(buf.data(), buf.size());
  auto req = parser.next();
  REQUIRE(req.has_value());
  REQUIRE(req->valid);
  REQUIRE(req->opcode == Opcode::Set);
  REQUIRE(req->flags == 0);
  REQUIRE(req->key == "mykey");
  REQUIRE(req->value == "myvalue");
  REQUIRE(parser.buffered() == 0);
  REQUIRE_FALSE(parser.error());

  // No more frames.
  REQUIRE_FALSE(parser.next().has_value());
}

TEST_CASE("fragmented input: a frame split across many appends", "[protocol]") {
  std::vector<char> buf;
  encode_request(buf, Opcode::Get, 123, "split-key", "");

  FrameParser parser(1024, 1024);
  // Feed one byte at a time -- must still assemble the frame.
  for (size_t i = 0; i < buf.size(); ++i) {
    parser.append(&buf[i], 1);
    if (i + 1 < buf.size()) {
      REQUIRE_FALSE(parser.next().has_value());
    }
  }
  auto req = parser.next();
  REQUIRE(req.has_value());
  REQUIRE(req->key == "split-key");
  REQUIRE(req->flags == 123);
  REQUIRE(req->opcode == Opcode::Get);
}

TEST_CASE("multiple frames in a single buffer", "[protocol]") {
  std::vector<char> buf;
  encode_request(buf, Opcode::Ping, 0, "", "");
  encode_request(buf, Opcode::Set, 0, "k", "v");
  encode_request(buf, Opcode::Del, 0, "gone", "");

  FrameParser parser(1024, 1024);
  parser.append(buf.data(), buf.size());

  auto a = parser.next();
  REQUIRE(a.has_value());
  REQUIRE(a->opcode == Opcode::Ping);

  auto b = parser.next();
  REQUIRE(b.has_value());
  REQUIRE(b->opcode == Opcode::Set);
  REQUIRE(b->key == "k");
  REQUIRE(b->value == "v");

  auto c = parser.next();
  REQUIRE(c.has_value());
  REQUIRE(c->opcode == Opcode::Del);
  REQUIRE(c->key == "gone");

  REQUIRE_FALSE(parser.next().has_value());
}

TEST_CASE("malformed frames are rejected before any payload allocation",
          "[protocol]") {
  FrameParser parser(1024, 1024);

  SECTION("bad magic") {
    std::vector<char> buf = {0x00, 0x01, 0x01, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0};
    parser.append(buf.data(), buf.size());
    REQUIRE_FALSE(parser.next().has_value());
    REQUIRE(parser.error());
  }
  SECTION("bad version") {
    std::vector<char> buf;
    encode_request(buf, Opcode::Get, 0, "", "");
    buf[1] = 0x02;
    parser.append(buf.data(), buf.size());
    REQUIRE_FALSE(parser.next().has_value());
    REQUIRE(parser.error());
  }
  SECTION("unknown opcode") {
    std::vector<char> buf;
    encode_request(buf, Opcode::Get, 0, "", "");
    buf[2] = static_cast<char>(0xFF);
    parser.append(buf.data(), buf.size());
    REQUIRE_FALSE(parser.next().has_value());
    REQUIRE(parser.error());
  }
  SECTION("oversized key length") {
    std::vector<char> buf;
    encode_request(buf, Opcode::Set, 0, "k", "v");
    // key_len = 0x7FFFFFFF
    buf[7] = 0x7F;
    buf[8] = static_cast<char>(0xFF);
    buf[9] = static_cast<char>(0xFF);
    buf[10] = static_cast<char>(0xFF);
    parser.append(buf.data(), buf.size());
    REQUIRE_FALSE(parser.next().has_value());
    REQUIRE(parser.error());
  }
  SECTION("oversized value length") {
    std::vector<char> buf;
    encode_request(buf, Opcode::Set, 0, "k", "v");
    buf[11] = 0x40;  // 1 GiB claim
    buf[12] = 0x00;
    buf[13] = 0x00;
    buf[14] = 0x00;
    parser.append(buf.data(), buf.size());
    REQUIRE_FALSE(parser.next().has_value());
    REQUIRE(parser.error());
  }
}

TEST_CASE("binary-safe keys and values", "[protocol]") {
  std::string key("\x00\x01\x02key", 6);
  std::string val("\xff\xfe\xfdval\x00", 7);

  std::vector<char> buf;
  encode_request(buf, Opcode::Set, 0, key, val);

  FrameParser parser(1024, 1024);
  parser.append(buf.data(), buf.size());
  auto req = parser.next();
  REQUIRE(req.has_value());
  REQUIRE(req->key.size() == key.size());
  REQUIRE(std::string(req->key) == key);
  REQUIRE(std::string(req->value) == val);
}

TEST_CASE("zero-length key and value are legal at transport level",
          "[protocol]") {
  std::vector<char> buf;
  encode_request(buf, Opcode::Set, 0, "", "");
  FrameParser parser(1024, 1024);
  parser.append(buf.data(), buf.size());
  auto req = parser.next();
  REQUIRE(req.has_value());
  REQUIRE(req->key.empty());
  REQUIRE(req->value.empty());
}

TEST_CASE("response encode/decode", "[protocol]") {
  std::vector<char> buf;
  encode_response(buf, Status::Ok, "hello");
  encode_response(buf, Status::NotFound, "");
  encode_response(buf, Status::Error, "boom");

  size_t off = 0;
  size_t consumed = 0;
  auto r1 = decode_response(buf.data() + off, buf.size() - off, consumed);
  REQUIRE(r1.valid);
  REQUIRE(r1.status == Status::Ok);
  REQUIRE(r1.value == "hello");
  REQUIRE(consumed == kResponseHeaderSize + 5);
  off += consumed;

  auto r2 = decode_response(buf.data() + off, buf.size() - off, consumed);
  REQUIRE(r2.valid);
  REQUIRE(r2.status == Status::NotFound);
  REQUIRE(r2.value.empty());
  off += consumed;

  auto r3 = decode_response(buf.data() + off, buf.size() - off, consumed);
  REQUIRE(r3.valid);
  REQUIRE(r3.status == Status::Error);
  REQUIRE(r3.value == "boom");
}

TEST_CASE("response decoder handles truncated input", "[protocol]") {
  std::vector<char> buf;
  encode_response(buf, Status::Ok, "hello");

  size_t consumed = 0;
  auto r = decode_response(buf.data(), 3, consumed);  // header only, partial
  REQUIRE(r.incomplete);
  REQUIRE_FALSE(r.valid);

  r = decode_response(buf.data(), kResponseHeaderSize, consumed);  // no payload
  REQUIRE(r.incomplete);

  // Bad magic.
  buf[0] = 0x00;
  r = decode_response(buf.data(), buf.size(), consumed);
  REQUIRE_FALSE(r.valid);
  REQUIRE_FALSE(r.incomplete);
}

TEST_CASE("randomized fragmentation never yields invalid frames", "[protocol]") {
  std::mt19937 rng(7);
  for (int iter = 0; iter < 200; ++iter) {
    std::vector<char> frames;
    int n = 1 + rng() % 5;
    std::vector<std::string> keys, vals;
    for (int i = 0; i < n; ++i) {
      size_t klen = rng() % 32;
      size_t vlen = rng() % 64;
      std::string k(klen, 'k');
      std::string v(vlen, 'v');
      for (char& c : k) c = static_cast<char>(rng() % 256);
      for (char& c : v) c = static_cast<char>(rng() % 256);
      keys.push_back(k);
      vals.push_back(v);
      encode_request(frames, Opcode::Set, 0, k, v);
    }

    FrameParser parser(4096, 4096);
    // Feed in random-size chunks, parsing after every chunk.
    size_t off = 0;
    int parsed = 0;
    while (off < frames.size()) {
      size_t chunk = 1 + rng() % 16;
      chunk = std::min(chunk, frames.size() - off);
      parser.append(frames.data() + off, chunk);
      off += chunk;
      while (true) {
        auto req = parser.next();
        if (!req) {
          break;
        }
        REQUIRE(req->opcode == Opcode::Set);
        REQUIRE(std::string(req->key) == keys[parsed]);
        REQUIRE(std::string(req->value) == vals[parsed]);
        ++parsed;
      }
      REQUIRE_FALSE(parser.error());
    }
    while (true) {
      auto req = parser.next();
      if (!req) {
        break;
      }
      REQUIRE(std::string(req->key) == keys[parsed]);
      REQUIRE(std::string(req->value) == vals[parsed]);
      ++parsed;
    }
    REQUIRE(parsed == n);
    REQUIRE_FALSE(parser.error());
  }
}

TEST_CASE("request offsets stay absolute across discard_consumed", "[protocol]") {
  std::vector<char> a, b;
  encode_request(a, Opcode::Set, 0, "k1", "v1");
  encode_request(b, Opcode::Get, 0, "k2", "");

  FrameParser parser(1024, 1024);
  parser.append(a.data(), a.size());
  auto r1 = parser.next();
  REQUIRE(r1.has_value());
  REQUIRE(r1->offset == 0);
  parser.discard_consumed();

  parser.append(b.data(), b.size());
  auto r2 = parser.next();
  REQUIRE(r2.has_value());
  REQUIRE(r2->offset == a.size());
}

TEST_CASE("response decoder rejects unknown status bytes", "[protocol]") {
  std::vector<char> buf;
  encode_response(buf, Status::Ok, "x");
  buf[1] = static_cast<char>(7);
  size_t consumed = 0;
  const Response r = decode_response(buf.data(), buf.size(), consumed);
  REQUIRE_FALSE(r.valid);
  REQUIRE_FALSE(r.incomplete);
}
