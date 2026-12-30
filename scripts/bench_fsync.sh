#!/usr/bin/env bash
# Benchmark SET under each fsync policy: how long one takes, and how many per
# second.
#
# Usage: scripts/bench_fsync.sh <label> [runs]
#   e.g. scripts/bench_fsync.sh mac 3
# Settings (environment variables): N1 (requests with 1 client), N50 (requests
#   with 50 clients), INTERVAL_MS (how long `batch` waits), KEYSPACE (number of
#   different keys)
#
# For each policy, starts rkv on a fresh data dir, then runs
#   redis-benchmark -t set -c {1,50} -P 1 ...
# Writes bench/results/fsync-<label>.csv and .env, and prints medians.
set -euo pipefail
cd "$(dirname "$0")/.."

LABEL=${1:?usage: $0 <label> [runs]}
RUNS=${2:-3}
N1=${N1:-3000}
N50=${N50:-50000}
INTERVAL_MS=${INTERVAL_MS:-5}
KEYSPACE=${KEYSPACE:-100000}
PORT=6380
OUT=bench/results/fsync-$LABEL.csv
ENV=bench/results/fsync-$LABEL.env

cargo build --release -q -p rkv-server
BIN=${CARGO_TARGET_DIR:-target}/release/rkv-server
DATA=$(mktemp -d "${TMPDIR:-/tmp}/rkv-bench-XXXXXX")
PID=
cleanup() { [[ -n "$PID" ]] && kill "$PID" 2>/dev/null || true; rm -rf "$DATA"; }
trap cleanup EXIT

if redis-cli -p $PORT PING >/dev/null 2>&1; then
  echo "something is already listening on $PORT; stop it first" >&2
  exit 1
fi

{
  echo "date=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "uname=$(uname -srm)"
  if [[ "$(uname)" == Darwin ]]; then
    echo "cpu=$(sysctl -n machdep.cpu.brand_string)"
    echo "cores=$(sysctl -n hw.ncpu)"
  else
    echo "cores=$(nproc)"
  fi
  echo "data_dir_fs=$(df -P "$DATA" | tail -1)"
  echo "rustc=$(rustc --version)"
  echo "redis_benchmark=$(redis-benchmark --version)"
  echo "command=redis-benchmark -h 127.0.0.1 -p $PORT -t set -n {N1=$N1|N50=$N50} -c {1|50} -r $KEYSPACE -P 1 --csv"
  echo "server=rkv-server --fsync POLICY --fsync-interval-ms $INTERVAL_MS --data-dir <fresh tmp dir>"
  echo "runs=$RUNS"
} > "$ENV"

echo "policy,clients,run,test,rps,avg_ms,min_ms,p50_ms,p95_ms,p99_ms,max_ms" > "$OUT"
for policy in always batch never; do
  rm -rf "$DATA" && mkdir -p "$DATA"
  "$BIN" --addr 127.0.0.1:$PORT --fsync $policy --fsync-interval-ms "$INTERVAL_MS" \
      --data-dir "$DATA" >/dev/null 2>&1 &
  PID=$!
  until redis-cli -p $PORT PING >/dev/null 2>&1; do sleep 0.1; done
  for clients in 1 50; do
    n=$N1; [[ $clients == 50 ]] && n=$N50
    for run in $(seq "$RUNS"); do
      echo "  $policy clients=$clients run=$run" >&2
      redis-benchmark -h 127.0.0.1 -p $PORT -t set -n "$n" -c "$clients" -r "$KEYSPACE" \
          -P 1 --csv 2>/dev/null \
        | tail -n +2 | tr -d '"' | sed "s/^/$policy,$clients,$run,/" >> "$OUT"
    done
  done
  kill "$PID"; wait "$PID" 2>/dev/null || true; PID=
done

echo
echo "Medians over $RUNS runs ($OUT):"
echo "policy,clients,runs,rps,p50_ms,p99_ms"
awk -F, '
  function med(arr, k, c,    i, j, t, a) {
    for (i = 1; i <= c; i++) a[i] = arr[k, i] + 0
    for (i = 2; i <= c; i++) { t = a[i]; j = i - 1; while (j > 0 && a[j] > t) { a[j+1] = a[j]; j-- } a[j+1] = t }
    return (c % 2) ? a[(c + 1) / 2] : (a[c / 2] + a[c / 2 + 1]) / 2
  }
  NR > 1 { k = $1 "," $2; c = ++n[k]; rps[k, c] = $5; p50[k, c] = $8; p99[k, c] = $10 }
  END { for (k in n) printf "%s,%d,%.0f,%.3f,%.3f\n", k, n[k], med(rps, k, n[k]), med(p50, k, n[k]), med(p99, k, n[k]) }
' "$OUT" | sort -t, -k1,1 -k2,2n
