# rkv

A replicated key-value database in Rust. It speaks a subset of the Redis
protocol (RESP2), writes every change to a write-ahead log before
acknowledging it, takes snapshots, expires keys, and streams its log to
followers.

**Status:** M5 done. Speaks RESP2 (`PING`, `GET`, `SET [EX]`, `DEL`, `EXISTS`, `EXPIRE`,
`TTL`, `DBSIZE`, `INFO`) and works with `redis-cli` and `redis-benchmark`. Packaging
(Docker, compose) is next.

- **Replicated:** followers stream the leader's log, serve reads, and catch up by
  themselves after an outage (1M missed keys in about half a second, same machine).
  Failover is manual: [docs/FAILOVER.md](docs/FAILOVER.md). Replication is
  asynchronous, so a failover can lose the last few acknowledged writes.
- **Durable:** every write goes to a CRC-checked write-ahead log and is fsynced (with
  group commit) before it is acknowledged. 1,000 `kill -9` runs of the current version,
  141 of them in the middle of a snapshot, lost 0 acknowledged writes.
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

A follower, in a second terminal:

```sh
cargo run --release -p rkv-server -- --addr 127.0.0.1:6381 --data-dir data2 --follower-of 127.0.0.1:6380
redis-cli -p 6381 GET hello
redis-cli -p 6381 INFO
```

`--fsync` is `always` (default: every ack is on disk), `batch` or `never`.
`--snapshot-log-bytes` sets how much log triggers a snapshot (default 64 MB, 0 = off).

Benchmarks and tests:

```sh
scripts/bench_vs_redis.sh <label>      # rkv vs Redis, same machine
scripts/bench_fsync.sh <label>         # latency/throughput per fsync policy
scripts/bench_concurrency.sh <label>   # one lock vs shards vs single writer
scripts/bench_snapshots.sh <label>     # restart time and write pauses, 1M keys
scripts/bench_replication.sh <label>   # follower lag, catch-up, cost to the leader
CRASH_RUNS=200 cargo test --release -p rkv-server --test crash -- --nocapture
REPL_RUNS=200 cargo test --release -p rkv-server --test replication random -- --nocapture
```

Design notes are in [docs/DESIGN.md](docs/DESIGN.md), and measured numbers are in [RESULTS.md](RESULTS.md).
