#!/usr/bin/env bash
# Benchmark rkv against Redis with redis-benchmark, on the same machine,
# using the same client settings. Runs are interleaved (redis, rkv, redis,
# rkv, ...) so that if the machine gets busier, both servers feel it equally.
#
# Usage: scripts/bench_vs_redis.sh <label> [runs]
#   e.g. scripts/bench_vs_redis.sh mac 3
# Settings (environment variables): N (requests), CLIENTS, KEYSPACE (number of
#   different keys), PIPELINES (commands sent at once before waiting for replies)
#
# Writes bench/results/<label>.csv (every run) and <label>.env (machine info),
# then prints medians across runs.
set -euo pipefail
cd "$(dirname "$0")/.."

LABEL=${1:?usage: $0 <label> [runs]}
RUNS=${2:-3}
N=${N:-1000000}
CLIENTS=${CLIENTS:-50}
KEYSPACE=${KEYSPACE:-100000}
PIPELINES=${PIPELINES:-"1 16"}
RKV_PORT=6380
REDIS_PORT=6379
OUT=bench/results/$LABEL.csv
ENV=bench/results/$LABEL.env

cargo build --release -q -p rkv-server
BIN=${CARGO_TARGET_DIR:-target}/release/rkv-server

for port in $RKV_PORT $REDIS_PORT; do
  if redis-cli -p "$port" PING >/dev/null 2>&1; then
    echo "something is already listening on $port; stop it first" >&2
    exit 1
  fi
done

# rkv with --fsync never: it writes its log, but doesn't wait for the disk, as
# Redis doesn't here either. Override with RKV_FSYNC.
RKV_DATA=$(mktemp -d "${TMPDIR:-/tmp}/rkv-cmp-XXXXXX")
"$BIN" --addr 127.0.0.1:$RKV_PORT --fsync "${RKV_FSYNC:-never}" --data-dir "$RKV_DATA" >/dev/null 2>&1 &
RKV_PID=$!
# Redis saves nothing to disk here, so rkv does a little more: it writes a log.
redis-server --port $REDIS_PORT --save "" --appendonly no --logfile "" >/dev/null 2>&1 &
REDIS_PID=$!
trap 'kill $RKV_PID $REDIS_PID 2>/dev/null || true; rm -rf "$RKV_DATA"' EXIT
for port in $RKV_PORT $REDIS_PORT; do
  until redis-cli -p "$port" PING >/dev/null 2>&1; do sleep 0.1; done
done

{
  echo "date=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "uname=$(uname -srm)"
  if [[ "$(uname)" == Darwin ]]; then
    echo "cpu=$(sysctl -n machdep.cpu.brand_string)"
    echo "cores=$(sysctl -n hw.ncpu)"
    echo "mem_bytes=$(sysctl -n hw.memsize)"
  else
    cpu=$(lscpu 2>/dev/null | awk -F: '/Model name/ {sub(/^ +/, "", $2); print $2; exit}')
    echo "cpu=${cpu:-unknown}"
    echo "cores=$(nproc)"
    echo "mem_bytes=$(awk '/MemTotal/ {printf "%.0f", $2 * 1024}' /proc/meminfo)"
  fi
  echo "rustc=$(rustc --version)"
  echo "redis=$(redis-server --version)"
  echo "redis_benchmark=$(redis-benchmark --version)"
  echo "command=redis-benchmark -h 127.0.0.1 -p PORT -t set,get -n $N -c $CLIENTS -r $KEYSPACE -P PIPELINE --csv"
  echo "pipelines=$PIPELINES runs=$RUNS rkv_fsync=${RKV_FSYNC:-never}"
} > "$ENV"

echo "server,pipeline,run,test,rps,avg_ms,min_ms,p50_ms,p95_ms,p99_ms,max_ms" > "$OUT"
for P in $PIPELINES; do
  for run in $(seq "$RUNS"); do
    for target in redis:$REDIS_PORT rkv:$RKV_PORT; do
      name=${target%%:*}
      port=${target##*:}
      echo "  $name pipeline=$P run=$run" >&2
      redis-benchmark -h 127.0.0.1 -p "$port" -t set,get -n "$N" -c "$CLIENTS" \
          -r "$KEYSPACE" -P "$P" --csv 2>/dev/null \
        | tail -n +2 | tr -d '"' | sed "s/^/$name,$P,$run,/" >> "$OUT"
    done
  done
done

echo
echo "Medians over $RUNS runs ($OUT):"
echo "server,pipeline,test,runs,rps,p50_ms,p99_ms"
awk -F, '
  function med(arr, k, c,    i, j, t, a) {
    for (i = 1; i <= c; i++) a[i] = arr[k, i] + 0
    for (i = 2; i <= c; i++) { t = a[i]; j = i - 1; while (j > 0 && a[j] > t) { a[j+1] = a[j]; j-- } a[j+1] = t }
    return (c % 2) ? a[(c + 1) / 2] : (a[c / 2] + a[c / 2 + 1]) / 2
  }
  NR > 1 { k = $1 "," $2 "," $4; c = ++n[k]; rps[k, c] = $5; p50[k, c] = $8; p99[k, c] = $10 }
  END { for (k in n) printf "%s,%d,%.0f,%.3f,%.3f\n", k, n[k], med(rps, k, n[k]), med(p50, k, n[k]), med(p99, k, n[k]) }
' "$OUT" | sort -t, -k2,2n -k3,3 -k1,1
