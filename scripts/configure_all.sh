#!/usr/bin/env bash
# Helper: configure all four build configs.
# Usage: bash scripts/configure_all.sh [build_root]   (default: ~/kvbuild)
set -euo pipefail
# Source tree = the directory above this script, wherever it is checked out.
SRC="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BUILD_ROOT="${1:-$HOME/kvbuild}"
for cfg in debug release asan tsan; do
  if [ "$cfg" = "release" ]; then
    BT=Release
  else
    BT=Debug
  fi
  # CMakeLists.txt understands KV_SANITIZE = address | thread (not asan/tsan).
  case "$cfg" in
    asan) SAN=address ;;
    tsan) SAN=thread ;;
    *)    SAN="" ;;
  esac
  echo "=== configuring $cfg (build type $BT, sanitize ${SAN:-none}) ==="
  cmake -S "$SRC" -B "$BUILD_ROOT/$cfg" -G Ninja -DCMAKE_BUILD_TYPE=$BT -DKV_SANITIZE=$SAN
done
