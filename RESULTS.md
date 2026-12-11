# Results

Every number here is measured, reproducible, and listed with the exact command
and machine that produced it. Nothing is estimated or rounded up. Raw output
for every run is in [`bench/results/`](bench/results/).

## Machines

| Label          | Hardware                                     | OS                          | Redis used for comparison          |
|----------------|----------------------------------------------|-----------------------------|------------------------------------|
| `mac`          | Apple M3 Pro, 11 cores, 18 GiB RAM           | macOS, Darwin 27.2.0 arm64  | 8.12.2 (Homebrew, libc malloc)     |
| `linux-docker` | Same Mac; Docker Desktop VM, 11 vCPU, 3.8 GiB | Linux 6.10.14-linuxkit aarch64, `rust:1-bookworm` image | 7.0.15 (Debian, jemalloc) |

Toolchain: rustc 1.100.1, `--release`. Each machine is compared only with
itself; the Redis versions differ between the two, so don't compare across rows
of different machines.

## M1: in-memory server vs. Redis (2026-12-11)

**Command** (from the repo root; the script starts both servers, interleaves the runs and prints medians):

```sh
scripts/bench_vs_redis.sh mac 3                      # macOS
docker run --rm -v "$PWD":/src -w /src -e CARGO_TARGET_DIR=/tmp/target rust:1-bookworm \
  bash -c 'apt-get update && apt-get install -y redis-server redis-tools && scripts/bench_vs_redis.sh linux-docker 3'
```

Each run is `redis-benchmark -h 127.0.0.1 -p PORT -t set,get -n 1000000 -c 50 -r 100000 -P {1,16} --csv`:
1M requests, 50 connections, random keys from a 100k keyspace, 3-byte values.
Redis runs with persistence off (`--save "" --appendonly no`), since rkv has
no persistence yet. Medians of 3 runs:

### mac

| Pipeline | Test | Redis ops/s | rkv ops/s | rkv vs Redis | Redis p50 / p99 (ms) | rkv p50 / p99 (ms) |
|---|---|---:|---:|---:|---|---|
| 1  | GET | 225,428   | 205,550   | −9%  | 0.119 / 0.143 | 0.135 / 0.151 |
| 1  | SET | 226,449   | 204,583   | −10% | 0.119 / 0.151 | 0.135 / 0.159 |
| 16 | GET | 1,976,285 | 2,631,579 | +33% | 0.343 / 0.479 | 0.167 / 0.247 |
| 16 | SET | 1,461,988 | 1,449,275 | −1%  | 0.479 / 0.599 | 0.439 / 1.055 |

### linux-docker

| Pipeline | Test | Redis ops/s | rkv ops/s | rkv vs Redis | Redis p50 / p99 (ms) | rkv p50 / p99 (ms) |
|---|---|---:|---:|---:|---|---|
| 1  | GET | 294,377   | 262,329   | −11% | 0.087 / 0.119 | 0.103 / 0.135 |
| 1  | SET | 293,513   | 260,824   | −11% | 0.095 / 0.119 | 0.103 / 0.135 |
| 16 | GET | 2,762,431 | 3,424,658 | +24% | 0.247 / 0.351 | 0.127 / 0.167 |
| 16 | SET | 2,398,082 | 1,477,105 | −38% | 0.287 / 0.415 | 0.495 / 1.119 |

### What this shows

- **Pipelined reads: rkv is faster than Redis** (+24% to +33%). tokio spreads
  the 50 connections over 11 cores, and GETs share the `RwLock` in read mode.
  Redis runs commands on one thread.
- **Pipelined writes: the single lock is the bottleneck.** Every SET takes the
  one exclusive write lock, so 50 connections on 11 threads queue for it. On
  Linux, throughput is 38% below Redis. p99 is 1.8× Redis's on the Mac
  and 2.7× on Linux. This is the problem M4 exists to fix (sharded locks vs. a single
  writer task).
- **No pipelining: rkv is 9–11% behind Redis.** Each request here is one
  round trip, so per-request overhead dominates. This hasn't been profiled yet,
  so the cause is unknown. Candidates: tokio waking tasks across threads, and
  lock traffic. Profiling is part of M4.

### Caveats

- `redis-benchmark` is a single-threaded client on the same machine as the
  server, so the client and server compete for CPU. At pipeline 1 the client
  may be part of the limit; it is the same client for both servers.
  `rkv-bench` (M4) will measure 1/8/32/128 clients with HDR histograms.
- The Docker VM has 3.8 GiB of RAM; the dataset here is a few MB.
