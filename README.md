# rkv

A replicated key-value database in Rust. It speaks a subset of the Redis
protocol (RESP2), writes every change to a write-ahead log before
acknowledging it, takes snapshots, expires keys, and streams its log to
followers.

**Status:** M3 done. Speaks RESP2 (`PING`, `GET`, `SET [EX]`, `DEL`, `EXISTS`, `EXPIRE`,
`TTL`, `DBSIZE`) and works with `redis-cli` and `redis-benchmark`. Every write goes to
a CRC-checked write-ahead log and is fsynced (with group commit) before it is
acknowledged. Background snapshots keep the log short: 1M keys written 5 times each
reopen in 121 ms instead of 1,129 ms (Mac, files in page cache). 1,000 `kill -9` runs,
191 of them in the middle of a snapshot, lost 0 acknowledged writes. Replication is next.

## Build and test

```sh
cargo test --workspace
cargo run --release -p rkv-server -- --addr 127.0.0.1:6380 --data-dir data --fsync always
redis-cli -p 6380 SET hello world
redis-cli -p 6380 GET hello
```

`--fsync` is `always` (default: every ack is on disk), `batch` or `never`.
`--snapshot-log-bytes` sets how much log triggers a snapshot (default 64 MB, 0 = off).

Benchmarks and tests:

```sh
scripts/bench_vs_redis.sh <label>      # rkv vs Redis, same machine
scripts/bench_fsync.sh <label>         # latency/throughput per fsync policy
scripts/bench_snapshots.sh <label>     # restart time and write pauses, 1M keys
CRASH_RUNS=200 cargo test --release -p rkv-server --test crash -- --nocapture
```

Design notes are in [docs/DESIGN.md](docs/DESIGN.md), and measured numbers are in [RESULTS.md](RESULTS.md).
