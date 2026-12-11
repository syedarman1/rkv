# rkv

A replicated key-value database in Rust. It speaks a subset of the Redis
protocol (RESP2), writes every change to a write-ahead log before
acknowledging it, takes snapshots, expires keys, and streams its log to
followers.

**Status:** M0, repo setup. The server is currently a TCP echo server.

## Build and test

```sh
cargo test --workspace
cargo run -p rkv-server -- --addr 127.0.0.1:6380
```

Design notes are in [docs/DESIGN.md](docs/DESIGN.md), and measured numbers are in [RESULTS.md](RESULTS.md).
