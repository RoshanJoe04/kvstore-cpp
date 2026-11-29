// Unit tests for the WAL: CRC32, record encode/replay, torn-tail recovery,
// corruption handling, and concurrent group-commit writes.

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <cstdio>
#include <map>
#include <string>
#include <thread>
#include <vector>

#include "catch.hpp"
#include "common/fsync_policy.h"
#include "wal/crc32.h"
#include "wal/wal.h"

namespace {

using kv::wal::encode_record;
using kv::wal::replay;
using kv::wal::Writer;

std::string tmp_path(const char* tag) {
  return "/tmp/kv_wal_test_" + std::string(tag) + "_" +
         std::to_string(::getpid()) + ".log";
}

struct FileCleanup {
  std::string path;
  explicit FileCleanup(std::string p) : path(std::move(p)) {}
  ~FileCleanup() { ::unlink(path.c_str()); }
};

// Applies replay results into key -> (op, value) form for assertions.
struct ReplayState {
  std::map<std::string, std::string> kv;
  uint64_t sets = 0;
  uint64_t dels = 0;
  uint64_t records = 0;

  void apply(uint8_t op, std::string_view k, std::string_view v) {
    if (op == kv::wal::kOpSet) {
      kv[std::string(k)] = std::string(v);
      ++sets;
    } else {
      kv.erase(std::string(k));
      ++dels;
    }
    ++records;
  }
};

ReplayState full_replay(const std::string& path) {
  ReplayState st;
  replay(path, [&](uint8_t op, std::string_view k, std::string_view v) {
    st.apply(op, k, v);
  });
  return st;
}

}  // namespace

TEST_CASE("crc32 matches reference vectors", "[wal]") {
  // Verified against Python zlib.crc32.
  REQUIRE(kv::wal::crc32("", 0) == 0x00000000u);
  REQUIRE(kv::wal::crc32("a", 1) == 0xe8b7be43u);
  REQUIRE(kv::wal::crc32("abc", 3) == 0x352441c2u);
  REQUIRE(kv::wal::crc32("123456789", 9) == 0xcbf43926u);
  REQUIRE(kv::wal::crc32("hello world", 11) == 0x0d4a1185u);

  std::string big(100000, '\x00');
  for (size_t i = 0; i < big.size(); ++i) {
    big[i] = static_cast<char>(i & 0xFF);
  }
  const uint32_t c1 = kv::wal::crc32(big.data(), big.size());
  const uint32_t c2 = kv::wal::crc32(big.data(), big.size());
  REQUIRE(c1 == c2);
}

TEST_CASE("record roundtrip through file", "[wal]") {
  const auto path = tmp_path("roundtrip");
  FileCleanup fc(path);

  // Split hex escapes from following text so they can't swallow hex-digit
  // characters ('\x01b' would parse as a single 0x1b escape).
  const std::string bin_key = std::string("\x00\x01", 2) + "bin\x7f";
  const std::string bin_val = std::string("\x00\x00", 2) + "val\xfe";

  {
    Writer w(path, kv::FsyncPolicy::Always, 10);
    std::string err;
    REQUIRE(w.open(nullptr, &err));
    w.log_set("alpha", "one");
    w.log_set("beta", "two");
    w.log_del("alpha");
    w.log_set(bin_key, bin_val);  // binary-safe
    w.close();
  }

  const ReplayState st = full_replay(path);
  REQUIRE(st.records == 4);
  REQUIRE(st.sets == 3);
  REQUIRE(st.dels == 1);
  REQUIRE(st.kv.size() == 2);
  REQUIRE(st.kv.count("beta") == 1);
  REQUIRE(st.kv.at("beta") == "two");
  REQUIRE(st.kv.count(bin_key) == 1);
  REQUIRE(st.kv.at(bin_key) == bin_val);
}

TEST_CASE("records larger than the replay buffer survive recovery", "[wal]") {
  // Regression: replay() used a fixed 64 KiB buffer and stopped at the first
  // record that did not fit, so Writer::open() truncated a valid multi-MiB
  // value (and every record after it) on restart.
  const auto path = tmp_path("large");
  FileCleanup fc(path);

  std::string big(3u << 20, '\0');  // 3 MiB, well past the initial buffer
  for (size_t i = 0; i < big.size(); ++i) {
    big[i] = static_cast<char>((i * 31u) & 0xFF);
  }

  {
    Writer w(path, kv::FsyncPolicy::Always, 10);
    std::string err;
    REQUIRE(w.open(nullptr, &err));
    REQUIRE(w.log_set("small-before", "a"));
    REQUIRE(w.log_set("big", big));
    REQUIRE(w.log_set("small-after", "b"));
    w.close();
  }

  // Re-open exactly like the server does: replay, then truncate any tail.
  ReplayState st;
  {
    Writer w(path, kv::FsyncPolicy::Always, 10);
    std::string err;
    REQUIRE(w.open([&](uint8_t op, std::string_view k,
                       std::string_view v) { st.apply(op, k, v); },
                   &err));
    w.close();
  }
  REQUIRE(st.records == 3);
  REQUIRE(st.kv.at("big") == big);
  REQUIRE(st.kv.at("small-after") == "b");

  // And the file must not have been truncated by the re-open.
  const ReplayState again = full_replay(path);
  REQUIRE(again.records == 3);
}

TEST_CASE("record whose key/value lengths overflow 32 bits is rejected",
          "[wal]") {
  // Regression: `9 + klen + vlen != plen` was evaluated in uint32_t, so
  // klen=0xFFFFFFF0, vlen=0x20 wrapped to 25 and matched plen=25; replay then
  // handed the callback a ~4 GiB key view (out-of-bounds read).
  const auto path = tmp_path("overflow");
  FileCleanup fc(path);

  auto put_u32le = [](std::string& out, uint32_t v) {
    for (int i = 0; i < 4; ++i) {
      out.push_back(static_cast<char>((v >> (8 * i)) & 0xFFu));
    }
  };
  std::string payload;
  payload.push_back(static_cast<char>(kv::wal::kOpSet));
  put_u32le(payload, 0xFFFFFFF0u);  // klen
  put_u32le(payload, 0x20u);        // vlen
  payload.append(16, 'x');          // 9 + 16 = 25 bytes total
  REQUIRE(payload.size() == 25);

  std::string file;
  put_u32le(file, kv::wal::kRecordMagic);
  put_u32le(file, static_cast<uint32_t>(payload.size()));
  put_u32le(file, kv::wal::crc32(payload.data(), payload.size()));
  file += payload;
  {
    const int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
    REQUIRE(fd >= 0);
    REQUIRE(::write(fd, file.data(), file.size()) ==
            static_cast<ssize_t>(file.size()));
    ::close(fd);
  }

  bool called = false;
  const auto res = replay(path, [&](uint8_t, std::string_view,
                                    std::string_view) { called = true; });
  REQUIRE_FALSE(called);
  REQUIRE(res.records == 0);
  REQUIRE(res.valid_end == 0);
}

TEST_CASE("truncated tails are ignored at every byte boundary", "[wal]") {
  // Build a small log manually, then verify that truncation at EVERY byte
  // position recovers exactly the fully-contained prefix of records.
  std::vector<std::pair<uint8_t, std::pair<std::string, std::string>>> ops = {
      {kv::wal::kOpSet, {"k0", "v0"}},
      {kv::wal::kOpSet, {"k1", "v1-longer-value"}},
      {kv::wal::kOpDel, {"k0", ""}},
      {kv::wal::kOpSet, {"k2", ""}},
  };

  std::string full;
  std::vector<size_t> record_ends;  // cumulative end offset per record
  for (const auto& [op, kv_pair] : ops) {
    encode_record(full, op, kv_pair.first, kv_pair.second);
    record_ends.push_back(full.size());
  }

  const auto path = tmp_path("torn");
  FileCleanup fc(path);
  const int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  REQUIRE(fd >= 0);

  for (size_t cut = 0; cut <= full.size(); ++cut) {
    REQUIRE(::ftruncate(fd, 0) == 0);
    if (cut > 0) {
      REQUIRE(::lseek(fd, 0, SEEK_SET) == 0);
      REQUIRE(::write(fd, full.data(), cut) == static_cast<ssize_t>(cut));
    }
    if (::fsync(fd) != 0) {
      ::close(fd);
      FAIL("fsync failed");
    }

    // How many complete records should survive?
    size_t expected = 0;
    for (size_t end_off : record_ends) {
      if (end_off <= cut) {
        ++expected;
      }
    }

    ReplayState st;
    const auto res =
        replay(path, [&](uint8_t op, std::string_view k, std::string_view v) {
          st.apply(op, k, v);
        });
    INFO("cut=" << cut << " expected=" << expected
                << " got=" << st.records);
    REQUIRE(res.valid_end <= cut);
    REQUIRE(res.records == expected);
    REQUIRE(st.records == expected);
  }
  ::close(fd);
}

TEST_CASE("corrupted middle record stops replay there", "[wal]") {
  std::string blob;
  encode_record(blob, kv::wal::kOpSet, "good1", "value1");
  const size_t rec2_begin = blob.size();
  encode_record(blob, kv::wal::kOpSet, "bad", "value2");
  encode_record(blob, kv::wal::kOpSet, "never-seen", "value3");

  const auto path = tmp_path("corrupt");
  FileCleanup fc(path);
  int fd = ::open(path.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
  REQUIRE(fd >= 0);
  REQUIRE(::write(fd, blob.data(), blob.size()) ==
          static_cast<ssize_t>(blob.size()));
  ::close(fd);

  // Flip one bit inside record 2's payload region (after its header).
  const size_t victim = rec2_begin + kv::wal::kHeaderSize + 2;
  blob[victim] = static_cast<char>(blob[victim] ^ 0x20);
  fd = ::open(path.c_str(), O_WRONLY, 0644);
  REQUIRE(fd >= 0);
  REQUIRE(::pwrite(fd, blob.data() + victim, 1,
                   static_cast<off_t>(victim)) == 1);
  ::close(fd);

  const ReplayState st = full_replay(path);
  REQUIRE(st.records == 1);
  REQUIRE(st.kv.at("good1") == "value1");
  REQUIRE(st.kv.count("never-seen") == 0);
}

TEST_CASE("concurrent writers all land in the log", "[wal]") {
  const auto path = tmp_path("concurrent");
  FileCleanup fc(path);
  constexpr int kThreads = 8;
  constexpr int kPerThread = 400;

  {
    Writer w(path, kv::FsyncPolicy::Always, 10);
    std::string err;
    REQUIRE(w.open(nullptr, &err));

    std::vector<std::thread> ts;
    for (int t = 0; t < kThreads; ++t) {
      ts.emplace_back([&w, t] {
        for (int i = 0; i < kPerThread; ++i) {
          w.log_set("t" + std::to_string(t) + ":" + std::to_string(i),
                    "payload-" + std::to_string(i));
        }
      });
    }
    for (auto& th : ts) {
      th.join();
    }
    REQUIRE(w.flushed_seq() ==
            static_cast<uint64_t>(kThreads * kPerThread));
    w.close();
  }

  const ReplayState st = full_replay(path);
  REQUIRE(st.records == kThreads * kPerThread);
  REQUIRE(st.kv.size() == kThreads * kPerThread);
  for (int t = 0; t < kThreads; ++t) {
    for (int i = 0; i < kPerThread; i += kPerThread / 50) {  // spot check
      REQUIRE(st.kv.at("t" + std::to_string(t) + ":" + std::to_string(i)) ==
              "payload-" + std::to_string(i));
    }
  }
}

TEST_CASE("reopen appends after existing valid data", "[wal]") {
  const auto path = tmp_path("reopen");
  FileCleanup fc(path);

  {
    Writer w(path, kv::FsyncPolicy::Never, 5);
    std::string err;
    REQUIRE(w.open(nullptr, &err));
    w.log_set("first", "batch-one");
    w.log_set("first-again", "still-batch-one");
    w.close();
  }

  {
    // Reopen: open() must replay the two existing records and keep appending.
    std::vector<std::string> seen;
    Writer w(path, kv::FsyncPolicy::Never, 5);
    std::string err;
    REQUIRE(w.open(
        [&](uint8_t, std::string_view k, std::string_view) {
          seen.emplace_back(k);
        },
        &err));
    REQUIRE(seen.size() == 2);
    w.log_set("second", "batch-two");
    w.close();
  }

  const ReplayState st = full_replay(path);
  REQUIRE(st.records == 3);
  REQUIRE(st.kv.at("second") == "batch-two");
  REQUIRE(st.kv.at("first") == "batch-one");
}

TEST_CASE("garbage tail after valid records is dropped on open", "[wal]") {
  const auto path = tmp_path("garbage_tail");
  FileCleanup fc(path);

  {
    Writer w(path, kv::FsyncPolicy::Never, 5);
    std::string err;
    REQUIRE(w.open(nullptr, &err));
    w.log_set("keep", "me");
    w.close();
  }

  // Append random garbage (as a crash might leave behind).
  const int fd = ::open(path.c_str(), O_WRONLY | O_APPEND, 0644);
  REQUIRE(fd >= 0);
  const char junk[] = "\xA5\xBC\xDE\x01rubbish";
  REQUIRE(::write(fd, junk, sizeof(junk) - 1) == sizeof(junk) - 1);
  ::close(fd);

  {
    Writer w(path, kv::FsyncPolicy::Never, 5);
    std::string err;
    REQUIRE(w.open(nullptr, &err));  // must truncate the junk away
    w.log_set("after", "reopen");
    w.close();
  }

  const ReplayState st = full_replay(path);
  REQUIRE(st.records == 2);
  REQUIRE(st.kv.at("keep") == "me");
}

TEST_CASE("replay reports I/O errors instead of an empty log", "[wal]") {
  // A missing file is a fresh log, not an error.
  const auto missing = tmp_path("missing");
  ::unlink(missing.c_str());
  REQUIRE_FALSE(replay(missing, nullptr).io_error);

  // A path that opens but cannot be read (a directory -> EISDIR) must be
  // reported, otherwise Writer::open would truncate the "empty" log.
  const auto dir = tmp_path("is_a_dir");
  REQUIRE(::mkdir(dir.c_str(), 0755) == 0);
  const auto r = replay(dir, nullptr);
  ::rmdir(dir.c_str());
  REQUIRE(r.io_error);
  REQUIRE(r.valid_end == 0);
}

TEST_CASE("records too large to replay are refused at append", "[wal]") {
  const auto path = tmp_path("oversize");
  FileCleanup fc(path);

  Writer w(path, kv::FsyncPolicy::Never, 5);
  std::string err;
  REQUIRE(w.open(nullptr, &err));
  // 9 + 0 + kMaxPayloadLen > kMaxPayloadLen: replay would treat it as
  // corruption and truncate it away, so it must never be acknowledged.
  const std::string huge(kv::wal::kMaxPayloadLen, 'x');
  REQUIRE(w.append_set("", huge) == 0);
  REQUIRE_FALSE(w.log_set("", huge));
  // The writer stays healthy for normal records.
  REQUIRE(w.log_set("small", "ok"));
  w.close();

  const ReplayState st = full_replay(path);
  REQUIRE(st.records == 1);
  REQUIRE(st.kv.at("small") == "ok");
}

TEST_CASE("interval policy with a zero interval still persists data", "[wal]") {
  const auto path = tmp_path("interval0");
  FileCleanup fc(path);
  {
    Writer w(path, kv::FsyncPolicy::Interval, 0);
    std::string err;
    REQUIRE(w.open(nullptr, &err));
    for (int i = 0; i < 50; ++i) {
      REQUIRE(w.log_set("k" + std::to_string(i), "v"));
    }
    w.close();
  }
  REQUIRE(full_replay(path).records == 50);
}
