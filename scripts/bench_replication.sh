#!/usr/bin/env bash
# How far followers are behind, how long catching up takes, and how much they
# slow the leader down.
#
# Usage: scripts/bench_replication.sh <label> [runs]
# Writes bench/results/replication-<label>-{lag,catch-up,cost}.csv and .env.
set -euo pipefail
cd "$(dirname "$0")/.."

LABEL=${1:?usage: $0 <label> [runs]}
RUNS=${2:-3}
OUT=bench/results/replication-$LABEL
cargo build --release -q -p rkv-server -p rkv-bench
BIN=${CARGO_TARGET_DIR:-target}/release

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
  echo "command=replication {lag,catch-up,cost} --runs $RUNS (all servers and clients on this machine)"
} > "$OUT.env"

for what in lag catch-up cost; do
  echo "== $what"
  "$BIN/replication" "$what" --runs "$RUNS" | tee "$OUT-$what.csv"
done
