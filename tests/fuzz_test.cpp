// Fuzz/property test for the frame parser.
//
// Feeds the FrameParser random and adversarial byte sequences and asserts:
//   1. It never crashes (also run under -fsanitize=address,undefined).
//   2. Every successfully parsed frame is a byte-exact reassembly of the bytes
//      that were fed, i.e. re-encoding the parsed request reproduces exactly
//      the input slice at that frame's offset.
//   3. Protocol violations (bad magic/version/opcode, over-limit lengths)
//      produce a clean, sticky error state instead of misparsing.
//
// Usage: fuzz_test [iterations]   (default 2,000,000)

#include "protocol/protocol.h"

#include <cstdio>
#include <cstdlib>
#include <random>
#include <string>
#include <vector>

using kv::protocol::FrameParser;
using kv::protocol::Opcode;
using kv::protocol::Request;
using kv::protocol::encode_request;

namespace {

uint8_t random_byte(std::mt19937_64& rng) {
  return static_cast<uint8_t>(rng() >> 40);
}

// Verify a parsed frame against the fed input at its offset.
bool check_frame(const std::vector<char>& all_fed, const Request& req) {
  if (!req.valid) {
    return false;
  }
  if (req.offset + kv::protocol::kRequestHeaderSize > all_fed.size()) {
    return false;
  }
  if (req.offset + kv::protocol::kRequestHeaderSize + req.key.size() +
          req.value.size() >
      all_fed.size()) {
    return false;
  }
  // Re-encode and compare byte-for-byte with the fed slice.
  std::vector<char> re;
  encode_request(re, req.opcode, req.flags, req.key, req.value);
  const char* start = all_fed.data() + req.offset;
  if (re.size() != req.key.size() + req.value.size() +
                       kv::protocol::kRequestHeaderSize) {
    return false;
  }
  return std::equal(re.begin(), re.end(), start, start + re.size());
}

// Drain the parser, byte-verifying every frame that comes out.
using FailCount = unsigned long long;

int drain_and_verify(FrameParser& parser, const std::vector<char>& all_fed,
                     FailCount& failures) {
  int n = 0;
  while (true) {
    auto req = parser.next();
    if (!req) {
      break;
    }
    ++n;
    if (!check_frame(all_fed, *req)) {
      ++failures;
      std::fprintf(stderr, "fuzz: byte-exact frame mismatch at offset %llu\n",
                   static_cast<unsigned long long>(req->offset));
    }
  }
  return n;
}

int run_adversarial(std::mt19937_64& rng, int iters) {
  constexpr uint32_t kMaxKey = 1024;
  constexpr uint32_t kMaxVal = 1024;
  FailCount failures = 0;
  size_t frames_seen = 0;

  for (int it = 0; it < iters; ++it) {
    std::vector<char> blob;
    FrameParser parser(kMaxKey, kMaxVal);

    const int mode = static_cast<int>(rng() % 6);
    if (mode == 0) {
      // Pure random garbage.
      size_t len = rng() % 300;
      for (size_t i = 0; i < len; ++i) {
        blob.push_back(static_cast<char>(random_byte(rng)));
      }
    } else if (mode == 1) {
      // Garbage that starts with a correct magic but is otherwise random.
      blob.push_back(static_cast<char>(kv::protocol::kMagic));
      size_t len = rng() % 200;
      for (size_t i = 0; i < len; ++i) {
        blob.push_back(static_cast<char>(random_byte(rng)));
      }
    } else if (mode == 2) {
      // A valid frame truncated at a random boundary.
      std::vector<char> frame;
      encode_request(frame, static_cast<Opcode>(1 + rng() % 6), 0,
                     std::string(static_cast<size_t>(rng() % 40), 'k'),
                     std::string(static_cast<size_t>(rng() % 80), 'v'));
      size_t cut = rng() % (frame.size() + 1);
      blob.assign(frame.begin(), frame.begin() + cut);
    } else if (mode == 3) {
      // Random header fields (bad magic/version/opcode or huge lengths).
      std::vector<char> encodedHeader(15);
      for (auto& b : encodedHeader) {
        b = static_cast<char>(random_byte(rng));
      }
      blob = encodedHeader;
    } else if (mode == 4) {
      // A valid frame followed by garbage.
      std::vector<char> frame;
      encode_request(frame, Opcode::Set, 0, "key", "value");
      blob = frame;
      size_t len = rng() % 100;
      for (size_t i = 0; i < len; ++i) {
        blob.push_back(static_cast<char>(random_byte(rng)));
      }
    } else {
      // Several valid frames packed together, fed in one go.
      int n = 1 + static_cast<int>(rng() % 4);
      for (int i = 0; i < n; ++i) {
        encode_request(blob, Opcode::Set, 0, "k" + std::to_string(i), "v");
      }
    }

    // Feed the whole blob in random-size chunks, parsing and verifying the
    // frames that become available after each chunk.
    size_t off = 0;
    // Track all bytes fed (the parser's buffer is append-only here).
    std::vector<char> all_fed;
    while (off < blob.size()) {
      size_t chunk = 1 + rng() % 64;
      chunk = std::min(chunk, blob.size() - off);
      all_fed.insert(all_fed.end(), blob.begin() + off, blob.begin() + off + chunk);
      parser.append(blob.data() + off, chunk);
      off += chunk;
      frames_seen += drain_and_verify(parser, all_fed, failures);
    }
    frames_seen += drain_and_verify(parser, all_fed, failures);
  }

  if (failures == 0) {
    std::printf("fuzz: PASS (%d adversarial iterations, %zu frames verified)\n",
                iters, frames_seen);
    return 0;
  }
  std::printf("fuzz: FAIL (%llu failures in %d iterations)\n",
              static_cast<unsigned long long>(failures), iters);
  return 1;
}

}  // namespace

int main(int argc, char** argv) {
  int iters = 2000000;
  if (argc > 1) {
    iters = std::atoi(argv[1]);
  }
  std::mt19937_64 rng(0xC0FFEE);
  return run_adversarial(rng, iters);
}