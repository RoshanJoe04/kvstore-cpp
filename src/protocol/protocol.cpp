#include "protocol/protocol.h"

#include <arpa/inet.h>

#include <array>
#include <cstring>

namespace kv::protocol {

bool is_valid_opcode(Opcode op) {
  return op >= Opcode::Get && op <= Opcode::Quit;
}

const char* opcode_name(Opcode op) {
  switch (op) {
    case Opcode::Get: return "GET";
    case Opcode::Set: return "SET";
    case Opcode::Del: return "DEL";
    case Opcode::Ping: return "PING";
    case Opcode::Stats: return "STATS";
    case Opcode::Quit: return "QUIT";
  }
  return "?";
}

static void put_u32(std::vector<char>& out, uint32_t v) {
  uint32_t be = htonl(v);
  const char* p = reinterpret_cast<const char*>(&be);
  out.insert(out.end(), p, p + sizeof(be));
}

static void put_u8(std::vector<char>& out, uint8_t v) { out.push_back(static_cast<char>(v)); }

static uint32_t get_u32(const char* p) {
  uint32_t be;
  std::memcpy(&be, p, sizeof(be));
  return ntohl(be);
}

void encode_request(std::vector<char>& out, Opcode op, uint32_t flags,
                    std::string_view key, std::string_view value) {
  put_u8(out, kMagic);
  put_u8(out, kVersion);
  put_u8(out, static_cast<uint8_t>(op));
  put_u32(out, flags);
  put_u32(out, static_cast<uint32_t>(key.size()));
  put_u32(out, static_cast<uint32_t>(value.size()));
  out.insert(out.end(), key.begin(), key.end());
  out.insert(out.end(), value.begin(), value.end());
}

void encode_response(std::vector<char>& out, Status st, std::string_view value) {
  put_u8(out, kMagic);
  put_u8(out, static_cast<uint8_t>(st));
  put_u32(out, static_cast<uint32_t>(value.size()));
  out.insert(out.end(), value.begin(), value.end());
}

FrameParser::FrameParser(uint32_t max_key_len, uint32_t max_value_len)
    : max_key_len_(max_key_len), max_value_len_(max_value_len) {
  buf_.reserve(64 * 1024);
}

void FrameParser::fail(const char* msg) {
  if (error_) {
    return;
  }
  error_ = true;
  error_msg_ = msg;
}

void FrameParser::append(const char* data, size_t len) {
  if (error_ || len == 0) {
    return;
  }
  buf_.insert(buf_.end(), data, data + len);
}

// Returns the start offset of the current frame minus pos_. Caller must ensure
// pos_ is advanced past each consumed frame.
bool FrameParser::parse_header() {
  const size_t avail = buf_.size() - pos_;
  if (avail < kRequestHeaderSize) {
    return false;  // need more bytes
  }
  const char* p = buf_.data() + pos_;
  if (static_cast<uint8_t>(p[0]) != kMagic) {
    fail("bad magic byte");
    return false;
  }
  if (static_cast<uint8_t>(p[1]) != kVersion) {
    fail("unsupported protocol version");
    return false;
  }
  if (!is_valid_opcode(static_cast<Opcode>(static_cast<uint8_t>(p[2])))) {
    fail("unknown opcode");
    return false;
  }
  const uint32_t key_len = get_u32(p + 7);
  const uint32_t value_len = get_u32(p + 11);
  if (key_len > max_key_len_) {
    fail("key length exceeds configured maximum");
    return false;
  }
  if (value_len > max_value_len_) {
    fail("value length exceeds configured maximum");
    return false;
  }
  return true;
}

std::optional<Request> FrameParser::next() {
  if (error_) {
    return std::nullopt;
  }
  if (!parse_header()) {
    return std::nullopt;
  }

  const char* p = buf_.data() + pos_;
  const uint32_t key_len = get_u32(p + 7);
  const uint32_t value_len = get_u32(p + 11);
  const size_t frame_len = kRequestHeaderSize + key_len + value_len;

  if (buf_.size() - pos_ < frame_len) {
    return std::nullopt;  // payload not fully buffered yet
  }

  Request req;
  req.opcode = static_cast<Opcode>(static_cast<uint8_t>(p[2]));
  req.flags = get_u32(p + 3);
  req.offset = base_ + pos_;  // absolute, survives discard_consumed()
  req.key = std::string_view(p + kRequestHeaderSize, key_len);
  req.value = std::string_view(p + kRequestHeaderSize + key_len, value_len);
  req.valid = true;

  pos_ += frame_len;
  return req;
}

void FrameParser::discard_consumed() {
  if (pos_ == 0) {
    return;
  }
  base_ += pos_;
  if (pos_ == buf_.size()) {
    buf_.clear();
  } else {
    buf_.erase(buf_.begin(), buf_.begin() + static_cast<std::ptrdiff_t>(pos_));
  }
  pos_ = 0;
}

Response decode_response(const char* data, size_t len, size_t& consumed) {
  Response r;
  consumed = 0;
  if (len < kResponseHeaderSize) {
    r.incomplete = true;
    return r;
  }
  if (static_cast<uint8_t>(data[0]) != kMagic) {
    return r;  // valid=false
  }
  const uint32_t value_len = get_u32(data + 2);
  if (kResponseHeaderSize + value_len > len) {
    r.incomplete = true;
    return r;
  }
  const uint8_t status = static_cast<uint8_t>(data[1]);
  if (status > static_cast<uint8_t>(Status::Error)) {
    return r;  // unknown status byte: corrupt frame, valid=false
  }
  r.valid = true;
  r.status = static_cast<Status>(status);
  r.value = std::string_view(data + kResponseHeaderSize, value_len);
  consumed = kResponseHeaderSize + value_len;
  return r;
}

}  // namespace kv::protocol