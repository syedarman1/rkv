#!/usr/bin/env bash
# Compare one lock, many locks and a single writer thread under load.
#
# Usage: scripts/bench_concurrency.sh <label> [runs]
# Settings (environment variables): CASES (fsync:pipeline:read%, where pipeline
#   is the number of commands sent at once), DESIGNS, CLIENTS, SECONDS_PER_RUN,
#   SERVER (another rkv-server binary, to compare versions)
# Writes bench/results/concurrency-<label>.csv and .env, and prints medians.
set -euo pipefail
cd "$(dirname "$0")/.."

LABEL=${1:?usage: $0 <label> [runs]}
RUNS=${2:-3}
CASES=${CASES:-never:1:80 never:16:80 never:16:0 always:16:80}
DESIGNS=${DESIGNS:-lock shards writer}
CLIENTS=${CLIENTS:-1,8,32,128}
SECS=${SECONDS_PER_RUN:-1}
PORT=6380
OUT=bench/results/concurrency-$LABEL.csv
ENV=bench/results/concurrency-$LABEL.env

cargo build --release -q -p rkv-server -p rkv-bench
BIN=${CARGO_TARGET_DIR:-target}/release
SERVER=${SERVER:-$BIN/rkv-server}
DATA=$(mktemp -d "${TMPDIR:-/tmp}/rkv-bench-XXXXXX")
PID=
cleanup() { [[ -n "$PID" ]] && kill "$PID" 2>/dev/null || true; rm -rf "$DATA"; }
trap cleanup EXIT
if (exec 3<>/dev/tcp/127.0.0.1/$PORT) 2>/dev/null; then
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
  echo "load_before=$(uptime | sed 's/.*load average[s]*: //')"
  echo "rustc=$(rustc --version)"
  echo "server=rkv-server --fsync F {lock: --shards 1 | shards: --shards 64 | writer: --shards 1 --single-writer}"
  echo "command=loadgen --pipeline P --reads R --clients $CLIENTS --seconds $SECS (100000 keys, 100-byte values)"
  echo "runs=$RUNS"
} > "$ENV"

echo "fsync,pipeline,read_pct,design,run,clients,ops_per_sec,p50_us,p99_us" > "$OUT"
for run in $(seq "$RUNS"); do
  for case in $CASES; do
    IFS=: read -r fsync pipeline reads <<< "$case"
    for design in $DESIGNS; do
      case $design in
        lock) flags="--shards 1" ;;
        shards) flags="--shards 64" ;;
        writer) flags="--shards 1 --single-writer" ;;
      esac
      rm -rf "$DATA" && mkdir -p "$DATA"
      "$SERVER" --addr 127.0.0.1:$PORT --fsync "$fsync" --data-dir "$DATA" $flags >/dev/null 2>&1 &
      PID=$!
      until (exec 3<>/dev/tcp/127.0.0.1/$PORT) 2>/dev/null; do sleep 0.05; done
      "$BIN/loadgen" --addr 127.0.0.1:$PORT --pipeline "$pipeline" --reads "$reads" \
          --clients "$CLIENTS" --seconds "$SECS" \
        | sed "s/^/$fsync,$pipeline,$reads,$design,$run,/" >> "$OUT"
      kill "$PID"; wait "$PID" 2>/dev/null || true; PID=
    done
  done
done

echo "Medians over $RUNS runs ($OUT):"
echo "fsync,pipeline,read_pct,clients,design,ops_per_sec,p50_us,p99_us"
awk -F, '
  function med(arr, k, c,    i, j, t, a) {
    for (i = 1; i <= c; i++) a[i] = arr[k, i] + 0
    for (i = 2; i <= c; i++) { t = a[i]; j = i - 1; while (j > 0 && a[j] > t) { a[j+1] = a[j]; j-- } a[j+1] = t }
    return (c % 2) ? a[(c + 1) / 2] : (a[c / 2] + a[c / 2 + 1]) / 2
  }
  NR > 1 { k = $1 "," $2 "," $3 "," $6 "," $4; c = ++n[k]; ops[k, c] = $7; p50[k, c] = $8; p99[k, c] = $9 }
  END { for (k in n) printf "%s,%.0f,%.0f,%.0f\n", k, med(ops, k, n[k]), med(p50, k, n[k]), med(p99, k, n[k]) }
' "$OUT" | sort -t, -k1,1r -k2,2n -k3,3nr -k4,4n -k5,5
