# Results

Every number here is measured, reproducible, and listed with the exact command
and machine that produced it. Nothing is estimated or rounded up. Raw output
for every run is in [`bench/results/`](bench/results/).

## Machines

| Label          | Hardware                                     | OS                          | Redis used for comparison          |
|----------------|----------------------------------------------|-----------------------------|------------------------------------|
| `mac`          | Apple M3 Pro, 11 cores, 18 GiB RAM           | macOS, Darwin 27.2.0 arm64  | 8.12.2 (Homebrew, libc malloc)     |
| `linux-docker` | Same Mac; Docker Desktop VM, 11 vCPU, 3.8 GiB | Linux 6.10.14-linuxkit aarch64, `rust:1-bookworm` image | 7.0.15 (Debian, jemalloc) |

Storage: `mac` writes to the internal SSD (APFS, volume 90% full at the
time); Rust's `sync_data` uses `F_FULLFSYNC` there, which flushes the drive's
own cache. `linux-docker` writes to the container's overlay filesystem on the
Docker VM's virtual disk. Its fsyncs average about 24 µs, which suggests
flushes are not passed through to the physical SSD, so durability numbers
from `linux-docker` mean durable to the VM, not the hardware.

The `rust:1-bookworm` tag moves over time. The exact image used for every
`linux-docker` run so far is:

```
rust@sha256:e8e9a26557403bec5a37ba8b0c3f57ec0992f984ade7dee820071ab418a86b85
```

Use that name in place of `rust:1-bookworm` to get the same image. It does not
pin Redis: `apt-get` installs it at run time, so check the version recorded in
the `.env` file next to each result.

Toolchain: rustc 1.100.1, `--release`. Each machine is compared only with
itself; the Redis versions differ between the two, so don't compare across rows
of different machines.

## M1: in-memory server vs. Redis (2026-12-11)

(Measured before the WAL existed. `scripts/bench_vs_redis.sh` now runs rkv
with `--fsync never` to keep this comparison like for like.)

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

## M2: durability (2026-12-11)

### Crash test: `kill -9` loses no acknowledged writes

```sh
CRASH_RUNS=200 CRASH_FSYNC=always cargo test --release -p rkv-server --test crash -- --nocapture
```

Each run: 4 clients write SETs and DELs over overlapping keys; the server is
SIGKILLed after a random 50–400 ms, restarted, and every key is checked
against the exact state after each client's last acknowledged op (or one more,
if a reply was in flight). Raw output: [`bench/results/crash-tests.txt`](bench/results/crash-tests.txt).

| Machine | fsync | Runs | Acknowledged writes | Lost |
|---|---|---:|---:|---:|
| mac | always | 200 | 46,302 | **0** |
| mac | batch | 200 | 21,090 | **0** |
| mac | never | 200 | 5,964,351 | **0** |
| linux-docker | always | 200 | 458,193 | **0** |

**What this does and doesn't prove.** `never` passes too, as it should:
`kill -9` kills the process, not the kernel, so anything already handed to
`write()` is in the page cache and still reaches disk. This harness proves the
WAL format, the write ordering and recovery are correct. It does **not** test
power loss, which is the case fsync exists for; that needs a VM that can be
hard-reset or a fault-injecting filesystem (stretch goal). The harness was
also checked against a deliberately broken WAL that drops SET records, and it
failed on the first run.

### fsync policies: SET latency and throughput

```sh
scripts/bench_fsync.sh mac 3
```

Each policy gets a fresh data dir; `redis-benchmark -t set -c {1,50} -P 1
-r 100000`, 3,000 requests with 1 client, 50,000 with 50; batch interval
5 ms. Medians of 3 runs. Raw: `bench/results/fsync-*.csv`.

**mac**

| fsync | Clients | ops/s | p50 ms | p99 ms |
|---|---:|---:|---:|---:|
| always | 1  | 362     | 2.959 | 4.031 |
| always | 50 | 10,905  | 4.191 | 6.911 |
| batch  | 1  | 98      | 10.703 | 11.919 |
| batch  | 50 | 4,710   | 9.919 | 12.159 |
| never  | 1  | 46,875  | 0.023 | 0.031 |
| never  | 50 | 126,263 | 0.383 | 0.791 |

**linux-docker** (see the storage caveat above: fsync here is ~24 µs)

| fsync | Clients | ops/s | p50 ms | p99 ms |
|---|---:|---:|---:|---:|
| always | 1  | 3,222   | 0.327 | 0.479 |
| always | 50 | 76,570  | 0.591 | 0.903 |
| batch  | 1  | 117     | 8.495 | 10.615 |
| batch  | 50 | 5,696   | 8.431 | 10.735 |
| never  | 1  | 28,302  | 0.039 | 0.055 |
| never  | 50 | 245,098 | 0.111 | 0.343 |

**Reading it:**
- On real hardware, a durable write costs one SSD flush: 3.0 ms p50 for a
  bare `write` + `F_FULLFSYNC` on this Mac (the probe below). With one client,
  `always` measures 2.96 ms p50: at that floor, within run-to-run noise.
- **Group commit** makes concurrency nearly free: 50 clients get 30× the
  throughput of 1 at only 1.4× the median latency, because one fsync covers
  every write that arrived while the previous one ran.
- **`batch` lost to `always` on every measurement here.** With clients that
  wait for each reply, adding 5 ms before each fsync only adds latency;
  group commit already batches. `batch` would only help if fsyncs were much
  more expensive or IOPS-limited. It's kept for the comparison; the default
  is `always`.
- `never` has 129× (1 client) and 11.6× (50 clients) the throughput of
  `always` on the Mac. That is the price of surviving power loss.

### The design change this benchmark caused

The first version wrote each WAL record to the file while holding the engine
lock, with only the fsync on a background thread. At 50 clients it measured
2,370 ops/s, p99 43.9 ms (`bench/results/fsync-mac-before-logthread.csv`).
A probe showed why:

```sh
cargo run --release -p rkv-bench --bin write-during-fsync
```

| Machine | `write()` alone, p50 / p99 | `write()` while another thread fsyncs, p50 / p99 | `write` + fsync, p50 / p99 |
|---|---|---|---|
| mac (3 runs; last column 1 run) | 9–40 µs / 86–135 µs | 232–964 µs / 2.8 ms | 3.0 ms / 3.9 ms |
| linux-docker | 11.2 µs / 44.0 µs | 2.5 µs / 13.0 µs | (not measured) |

On macOS, an append stalls behind a concurrent fsync of the same file. The
writer was holding the engine lock at the time, so every other connection
queued behind the disk. Moving all WAL file I/O for `always`/`batch` to a
dedicated log thread (writers only memcpy into a buffer under the lock) fixed
it. Back to back in one session (`bench/results/fsync-mac-ab-logthread.txt`,
`-c 50 -n 30000`, two rounds):

| Design | ops/s | p50 ms | p99 ms |
|---|---:|---:|---:|
| write under the lock (round 1 / 2) | 3,819 / 2,501 | 11.6 / 19.0 | 35.8 / 41.9 |
| log thread (round 1 / 2)           | 10,087 / 10,060 | 4.4 / 4.6 | 7.0 / 7.0 |

Single-client numbers didn't change: with one client there is nothing to
group, and the old design was checked to do exactly one fsync per write
(by counting them). An earlier single-client run of the
old design read 1.7 ms p50, and re-measuring in another session gave 2.96 ms.
That was drift in the SSD's flush time between sessions, which is why the A/B
above was run back to back.

## M3: snapshots (2026-12-21)

```sh
scripts/bench_snapshots.sh mac 5
scripts/bench_snapshots.sh linux-docker 9   # inside the container, as above
```

1,000,000 keys, 11-byte keys and 100-byte values, engine only (no network).
Raw output: `bench/results/snapshots-*`.

### Restart time at 1M keys

Median of 5 (mac) or 9 (linux-docker) opens, each in a new process.

| What is on disk | Size | mac | linux-docker |
|---|---:|---:|---:|
| Log only, each key written once | 136 MB | 208 ms | 347 ms |
| Log only, each key written 5 times | 680 MB | 1,129 ms | 1,457 ms |
| Snapshot, empty log | 120 MB | **121 ms** | **242 ms** |
| Snapshot + 1M more writes in the log | 256 MB | 460 ms | 678 ms |

**What this shows.** A log grows with every write; a snapshot only with the
number of keys. After 5 writes per key, a snapshot makes restarts 9.3x faster
on the Mac and 6.0x on Linux, and the gap keeps growing with more writes. With
one write per key it is only 1.7x and 1.4x. The last row is close to the worst
case with default settings at this size, where a restart comes just before the
next snapshot: 2.5x and 2.1x faster than the 5-write log.

**What limits it.** The files were already in the OS page cache, so this is CPU
time: checking CRCs, allocating, filling the map. After a reboot the disk read
comes on top, and the smaller file should help there too (not measured).

### What a snapshot costs writers

One thread sends about 20,000 SETs a second while snapshots run.

| | mac | linux-docker |
|---|---:|---:|
| Writers blocked, first snapshot after a restart | 29.0–30.2 ms | 43.6–44.6 ms |
| Writers blocked, later snapshots | 8.2–10.3 ms | 11.3–26.4 ms |
| Whole snapshot, `never` | 73–103 ms | 104–323 ms |
| Whole snapshot, `always` | 224–351 ms | 96–145 ms |

- **The pause** is the time to copy 1M key and value handles under the lock. It
  grows with the number of keys. The first one after a restart is slower,
  probably because `Bytes` allocates its shared counter on the first copy.
- **`never` also feels the disk.** It writes to the log file directly, so it can
  stall while the snapshot is being written: p99.9 on the Mac went from 31 µs to
  2.0–3.1 ms. `always` stayed under 6 µs, because a SET there only copies into
  memory.
- **Not included:** the `always` figures time the SET itself, not the wait for
  its fsync. That fsync shares the disk with the snapshot, so acknowledgements
  can be slower during one (not measured).

Two runs were thrown away and repeated. On the Mac, a macOS file-sync process
was using 173% CPU and even the phase without a snapshot had 27 ms stalls. On
Linux, one row ranged from 880 to 2,372 ms; the repeat gave 666–725 ms. Load
averages were still high during the runs kept.

### Crash test with snapshots

Same harness as M2, now with a snapshot after every 2 KB of log and with
expiries checked. Tests ran side by side, so write counts can't be compared
with M2.

| Machine | fsync | Runs | Killed mid-snapshot | Acknowledged writes | Lost |
|---|---|---:|---:|---:|---:|
| mac | always | 200 | 13 | 24,729 | **0** |
| mac | batch | 200 | 13 | 18,151 | **0** |
| mac | never | 200 | 64 | 128,440 | **0** |
| linux-docker | always | 200 | 9 | 138,182 | **0** |
| linux-docker | never | 200 | 92 | 3,429,037 | **0** |

A copy broken on purpose, deleting the log before the new snapshot was safe,
failed. As in M2, this tests process crashes, not power loss.
