#!/usr/bin/env bash
# Helper: configure all four build configs. Usage: bash configure_all.sh
set -euo pipefail
for cfg in debug release asan tsan; do
  if [ "$cfg" = "release" ]; then
    BT=Release
  else
    BT=Debug
  fi
  if [ "$cfg" = "asan" ] || [ "$cfg" = "tsan" ]; then
    SAN="$cfg"
  else
    SAN=""
  fi
  echo "=== configuring $cfg (build type $BT, sanitize $SAN) ==="
  cmake -S ~/csproj -B ~/kvbuild/$cfg -G Ninja -DCMAKE_BUILD_TYPE=$BT -DKV_SANITIZE=$SAN
done
