#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace kv::protocol {

// Binary wire protocol. All multi-byte integers are big-endian (network byte
// order). See docs/PROTOCOL.md for the full specification.
//
// Request:  u8 magic | u8 version | u8 opcode | u32 flags | u32 key_len |
//           u32 value_len | u8[key_len] key | u8[value_len] value
// Response: u8 magic | u8 status | u32 value_len | u8[value_len] value

constexpr uint8_t kMagic = 0xA5;
constexpr uint8_t kVersion = 0x01;

enum class Opcode : uint8_t {
  Get = 1,
  Set = 2,
  Del = 3,
  Ping = 4,
  Stats = 5,
  Quit = 6,
};

enum class Status : uint8_t {
  Ok = 0,
  NotFound = 1,
  Error = 2,  // value carries a human-readable error message
};

constexpr size_t kRequestHeaderSize = 15;   // 1+1+1+4+4+4
constexpr size_t kResponseHeaderSize = 6;   // 1+1+4

// A fully-formed request whose key/value are views into the parser's internal
// buffer (no copies). Valid only until the parser is fed more data or reset.
struct Request {
  Opcode opcode;
  uint32_t flags;
  std::string_view key;
  std::string_view value;
  // Byte offset of this frame's start in the parser's append-only input
  // stream (i.e. the concatenation of everything fed via append()).
  uint64_t offset = 0;
  bool valid = false;
};

// Stream parser for the request wire format. Handles frames split across
// multiple reads and multiple frames in a single read. Validates magic,
// version, opcode, and length fields *before* any buffer for the payload is
// allocated. Unrecoverable errors are signalled via `error()`; the connection
// must then be closed (there is no frame resynchronization).
class FrameParser {
 public:
  explicit FrameParser(uint32_t max_key_len, uint32_t max_value_len);

  // Feed bytes read from a socket.
  void append(const char* data, size_t len);

  // Returns the next complete request, or nullopt if the buffer contains only
  // a partial frame. The returned request's key/value point into the internal
  // buffer; it is valid until the next call to this object.
  std::optional<Request> next();

  // True once a definitive protocol violation has been seen (bad magic,
  // version, opcode, or an over-limit length). When set, the parser will make
  // no further progress and the caller must close the connection.
  bool error() const { return error_; }
  const char* error_message() const { return error_msg_.c_str(); }

  // Bytes still buffered and awaiting complete frames.
  size_t buffered() const { return buf_.size() - pos_; }

  // Drop already-consumed bytes (called after the caller is done using any
  // request views it holds). Safe to call after any number of next() calls.
  void discard_consumed();

  void reset() {
    buf_.clear();
    pos_ = 0;
    base_ = 0;
    error_ = false;
    error_msg_.clear();
  }

 private:
  bool parse_header();
  void fail(const char* msg);

  uint32_t max_key_len_;
  uint32_t max_value_len_;
  std::vector<char> buf_;
  size_t pos_ = 0;
  uint64_t base_ = 0;  // stream offset of buf_[0] (bytes already discarded)
  bool error_ = false;
  std::string error_msg_;
};

// Encode a request into `out` (appended).
void encode_request(std::vector<char>& out, Opcode op, uint32_t flags,
                    std::string_view key, std::string_view value);

// Encode a response into `out` (appended).
void encode_response(std::vector<char>& out, Status st, std::string_view value);

// Result of decoding a response from a buffer.
struct Response {
  bool valid = false;
  Status status;
  std::string_view value;
  bool incomplete = false;
};

// Decode one response from `data`. `consumed` is set to the number of bytes
// consumed. If the buffer holds only part of a response, `incomplete` is set
// and nothing is consumed.
Response decode_response(const char* data, size_t len, size_t& consumed);

// Human-readable names (for stats/debugging).
const char* opcode_name(Opcode op);

bool is_valid_opcode(Opcode op);

}  // namespace kv::protocol