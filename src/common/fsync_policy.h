#pragma once

namespace kv {

enum class FsyncPolicy : int {
  Always,   // caller blocks until its record is on disk (fdatasync'd)
  Interval, // writes hit the page cache promptly; fdatasync every N ms
  Never,    // page cache only; survives process crash, not machine crash
};

}  // namespace kv
