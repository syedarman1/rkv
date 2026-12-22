#!/usr/bin/env bash
# Benchmark restart time and write pauses with snapshots, at 1M keys.
#
# Usage: scripts/bench_snapshots.sh <label> [runs]
# Writes bench/results/snapshots-<label>-{restart,pause}.csv and .env.
set -euo pipefail
cd "$(dirname "$0")/.."

LABEL=${1:?usage: $0 <label> [runs]}
RUNS=${2:-5}
OUT=bench/results/snapshots-$LABEL

cargo build --release -q -p rkv-bench
BIN=${CARGO_TARGET_DIR:-target}/release/snapshots
{
  echo "date=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  echo "uname=$(uname -srm)"
  if [[ "$(uname)" == Darwin ]]; then
    echo "cpu=$(sysctl -n machdep.cpu.brand_string)"
    echo "cores=$(sysctl -n hw.ncpu)"
  else
    echo "cores=$(nproc)"
  fi
  echo "data_dir_fs=$(df -P "${TMPDIR:-/tmp}" | tail -1)"
  echo "rustc=$(rustc --version)"
  echo "command=snapshots {pause|restart} --keys 1000000 --value-bytes 100 --runs $RUNS"
} > "$OUT.env"
for what in pause restart; do
  "$BIN" $what --keys 1000000 --value-bytes 100 --runs "$RUNS" | tee "$OUT-$what.csv"
done
