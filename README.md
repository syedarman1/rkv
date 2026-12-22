# rkv

A replicated key-value database in Rust. It speaks a subset of the Redis
protocol (RESP2), writes every change to a write-ahead log before
acknowledging it, takes snapshots, expires keys, and streams its log to
followers.

**Status:** M4 done. Speaks RESP2 (`PING`, `GET`, `SET [EX]`, `DEL`, `EXISTS`, `EXPIRE`,
`TTL`, `DBSIZE`) and works with `redis-cli` and `redis-benchmark`. Replication is next.

- **Durable:** every write goes to a CRC-checked write-ahead log and is fsynced (with
  group commit) before it is acknowledged. 1,000 `kill -9` runs of the current version,
  153 of them in the middle of a snapshot, lost 0 acknowledged writes.
- **Fast restarts:** background snapshots keep the log short. 1M keys written 5 times
  each reopen in 93 ms instead of 1,145 ms (Mac, files in page cache).
- **Concurrent:** keys are split over 64 locks. On Linux, with 128 pipelining clients and
  80% reads, that runs 2.9M commands/s against 0.58M with one lock (`--fsync never`).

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
scripts/bench_concurrency.sh <label>   # one lock vs shards vs single writer
scripts/bench_snapshots.sh <label>     # restart time and write pauses, 1M keys
CRASH_RUNS=200 cargo test --release -p rkv-server --test crash -- --nocapture
```

Design notes are in [docs/DESIGN.md](docs/DESIGN.md), and measured numbers are in [RESULTS.md](RESULTS.md).
