# rkv

A replicated key-value database in Rust. It speaks a subset of the Redis
protocol (RESP2), writes every change to a write-ahead log before
acknowledging it, takes snapshots, expires keys, and streams its log to
followers.

**Status:** M1 done. In-memory server speaking RESP2 (`PING`, `GET`, `SET`, `DEL`,
`EXISTS`, `DBSIZE`); works with `redis-cli` and `redis-benchmark`. No persistence yet (M2).

## Build and test

```sh
cargo test --workspace
cargo run --release -p rkv-server -- --addr 127.0.0.1:6380
redis-cli -p 6380 SET hello world
redis-cli -p 6380 GET hello
```

Benchmark against Redis on the same machine: `scripts/bench_vs_redis.sh <label>`.

Design notes are in [docs/DESIGN.md](docs/DESIGN.md), and measured numbers are in [RESULTS.md](RESULTS.md).
