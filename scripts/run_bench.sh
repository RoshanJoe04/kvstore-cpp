#!/usr/bin/env bash
# Runs the full benchmark matrix against kvserver and redis-server, writing
# one CSV row per scenario to the output file.
#
# Usage: run_bench.sh [build_dir] [output_csv]
#
# Scenario groups:
#   workload     GET/SET ratio sweep 95/5, 50/50, 5/95 at 8 threads
#   fsync-sweep  kvserver WAL policies always|interval|never|off at 8 threads
#   concurrency  threads 1/8/32/64/128 at 50/50 (both servers)
#
# Persistence note: redis is started with RDB and AOF disabled (pure memory),
# so the apples-to-apples kvserver comparison point is --no-wal.

set -u

BIN="${1:-$HOME/kvbuild/release}"
OUT="${2:-$HOME/csproj/bench/results/bench.csv}"
LG="$BIN/load_gen"
KVBIN="$BIN/kvserver"
HOST=127.0.0.1
KVP=7801
RDP=7802
TOTAL_OPS="${TOTAL_OPS:-120000}"
KEYSPACE="${KEYSPACE:-50000}"
VALUE_SIZE="${VALUE_SIZE:-64}"

mkdir -p "$(dirname "$OUT")"

# Kill leftovers from any previously interrupted run.
pkill -f "kvserver --port $KVP" 2>/dev/null
pkill -f "redis-server .*$RDP" 2>/dev/null
pkill -x load_gen 2>/dev/null
sleep 0.3

KVPID=""
RPID=""

cleanup() {
  [ -n "$RPID" ] && kill "$RPID" 2>/dev/null
  [ -n "$KVPID" ] && kill "$KVPID" 2>/dev/null
}
trap cleanup EXIT

wait_port() {
  local port="$1" i
  for i in $(seq 1 200); do
    if (exec 3<>"/dev/tcp/$HOST/$port") 2>/dev/null; then
      exec 3>&- 3<&- || true
      return 0
    fi
    sleep 0.05
  done
  echo "port $port did not open" >&2
  return 1
}

start_kv() {
  rm -f /tmp/kv_bench.wal
  "$KVBIN" --port "$KVP" --bind "$HOST" --threads 8 \
           --wal-path /tmp/kv_bench.wal "$@" \
           >/tmp/kv_bench_server.log 2>&1 &
  KVPID=$!
  wait_port "$KVP" || return 1
}

stop_kv() {
  if [ -n "$KVPID" ]; then
    kill "$KVPID" 2>/dev/null
    wait "$KVPID" 2>/dev/null
    KVPID=""
  fi
}

start_redis() {
  redis-server --port "$RDP" --bind "$HOST" --save '' --appendonly no \
    >/tmp/redis_bench.log 2>&1 &
  RPID=$!
  wait_port "$RDP" || return 1
}

stop_redis() {
  if [ -n "$RPID" ]; then
    redis-cli -p "$RDP" shutdown nosave >/dev/null 2>&1
    kill "$RPID" 2>/dev/null
    wait "$RPID" 2>/dev/null
    RPID=""
  fi
}

run_case() { # server port label get_pct threads [fsync_tag] [ops_override] [keyspace_override]
  local tag="${6:--}"
  local ops="${7:-$TOTAL_OPS}"
  local ks="${8:-$KEYSPACE}"
  timeout 300 "$LG" --server "$1" --host "$HOST" --port "$2" --label "$3" \
        --get-pct "$4" --threads "$5" --total-ops "$ops" \
        --keyspace "$ks" --value-size "$VALUE_SIZE" \
        --fsync-tag "$tag" >>"$OUT"
  local rc=$?
  if [ $rc -ne 0 ]; then
    echo "load_gen failed (rc=$rc) for $1 $3 threads=$5 tag=$tag" >&2
    exit 1
  fi
}

"$LG" --print-header >"$OUT"

echo "=== 1) workload matrix (8 threads) ==="
for pct in 95 50 5; do
  start_kv --fsync interval --fsync-interval-ms 10 || exit 1
  run_case kv "$KVP" "workload" "$pct" 8 interval
  stop_kv
done

start_redis || exit 1
for pct in 95 50 5; do
  redis-cli -p "$RDP" FLUSHALL >/dev/null
  run_case redis "$RDP" "workload" "$pct" 8
done
stop_redis

echo "=== 2) fsync sweep (8 threads, 50/50) ==="
for pol in interval never always; do
  start_kv --fsync "$pol" --fsync-interval-ms 10 || exit 1
  if [ "$pol" = "always" ]; then
    # fsync-per-write is expensive; sample it with a smaller workload.
    run_case kv "$KVP" "fsync-sweep" 50 8 "$pol" 24000 10000
  else
    run_case kv "$KVP" "fsync-sweep" 50 8 "$pol"
  fi
  stop_kv
done
start_kv --no-wal || exit 1
run_case kv "$KVP" "fsync-sweep" 50 8 off
stop_kv

echo "=== 3) concurrency sweep (50/50) ==="
for th in 1 8 32 64 128; do
  start_kv --fsync interval --fsync-interval-ms 10 || exit 1
  run_case kv "$KVP" "concurrency" 50 "$th" interval
  stop_kv
done

start_redis || exit 1
for th in 1 8 32 64 128; do
  redis-cli -p "$RDP" FLUSHALL >/dev/null
  run_case redis "$RDP" "concurrency" 50 "$th"
done
stop_redis

echo ""
echo "results written to $OUT"
column -t -s',' "$OUT" 2>/dev/null || cat "$OUT"
