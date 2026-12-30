# Results

Every number here is measured, reproducible, and listed with the exact command
and machine that produced it. Nothing is estimated or rounded up. Raw output
for every run is in [`bench/results/`](bench/results/).

## Words used here

- **p50, p99:** half of the requests took longer than p50 (the median), and 1 in 100
  took longer than p99. p99.9 is 1 in 1,000.
- **ops/s:** commands per second.
- **Pipeline 16:** a client sends 16 commands at once, then waits for all the
  replies. Pipeline 1 is one command at a time.
- **fsync:** waiting until data is on the disk, not just handed to the OS.
- **Page cache:** the OS's in-memory copy of files.
- **WAL:** the write-ahead log, the file every change goes to first.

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
1M requests, 50 connections, random keys out of 100k different ones, 3-byte values.
Redis saves nothing to disk (`--save "" --appendonly no`), since rkv didn't either
at this point. Medians of 3 runs:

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
- **Pipelined writes: the single lock is the bottleneck.** Every SET takes the one
  write lock, which only one connection can hold, so 50 connections on 11 threads
  queue for it. On Linux, throughput is 38% below Redis. p99 is 1.8× Redis's on the
  Mac and 2.7× on Linux. This is the problem M4 exists to fix (sharded locks vs. a
  single writer task).
- **No pipelining: rkv is 9–11% behind Redis.** Each request here is one
  round trip, so the fixed cost of each request matters most. When this was
  measured the cause was unknown: perhaps tokio waking tasks on other threads, or
  the lock. M4 looked into it ("Why unpipelined traffic trails Redis", below).

### Caveats

- `redis-benchmark` is a single-threaded client on the same machine as the
  server, so the client and server compete for CPU. At pipeline 1 the client
  may be part of the limit; it is the same client for both servers.
  M4 measures 1/8/32/128 clients with rkv's own load generator.
- The Docker VM has 3.8 GiB of RAM; the dataset here is a few MB.

## M2: durability (2026-12-11)

### Crash test: `kill -9` loses no acknowledged writes

```sh
CRASH_RUNS=200 CRASH_FSYNC=always cargo test --release -p rkv-server --test crash -- --nocapture
```

Each run: 4 clients write SETs and DELs over overlapping keys; the server is killed
with `kill -9` after a random 50–400 ms, restarted, and every key is checked against
the exact state after each client's last acknowledged op (or one more, if its reply
hadn't arrived yet). Raw output:
[`bench/results/crash-tests.txt`](bench/results/crash-tests.txt).

| Machine | fsync | Runs | Acknowledged writes | Lost |
|---|---|---:|---:|---:|
| mac | always | 200 | 46,302 | **0** |
| mac | batch | 200 | 21,090 | **0** |
| mac | never | 200 | 5,964,351 | **0** |
| linux-docker | always | 200 | 458,193 | **0** |

**What this does and doesn't prove.** `never` passes too, as it should:
`kill -9` kills the process, not the OS, so anything already handed to
`write()` is in the page cache and still reaches disk. This test checks that the
WAL format, the order of writes and recovery are correct. It does **not** test
power loss, which is the case fsync exists for; that needs a virtual machine that
can be cut off, or a filesystem that fails on purpose (not done). The test was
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
  `always` measures 2.96 ms p50: as low as it can go, give or take the usual
  difference between runs.
- **Sharing fsyncs** ("group commit") makes more clients nearly free: 50 get 30×
  the writes per second of 1, at only 1.4× the median time, because one fsync covers
  every write that arrived while the previous one ran.
- **`batch` lost to `always` on every measurement here.** With clients that wait for
  each reply, 5 ms before each fsync only makes them wait longer; group commit
  already batches. `batch` would only help if fsyncs were much more expensive, or
  the disk could do too few operations per second. It's kept for the comparison; the default
  is `always`.
- `never` has 129× (1 client) and 11.6× (50 clients) the throughput of
  `always` on the Mac. That is the price of surviving power loss.

### The design change this benchmark caused

The first version wrote each WAL record to the file while holding the engine
lock, with only the fsync on a background thread. At 50 clients it measured
2,370 ops/s, p99 43.9 ms (`bench/results/fsync-mac-before-logthread.csv`).
A small test program showed why:

```sh
cargo run --release -p rkv-bench --bin write-during-fsync
```

| Machine | `write()` alone, p50 / p99 | `write()` while another thread fsyncs, p50 / p99 | `write` + fsync, p50 / p99 |
|---|---|---|---|
| mac (3 runs; last column 1 run) | 9–40 µs / 86–135 µs | 232–964 µs / 2.8 ms | 3.0 ms / 3.9 ms |
| linux-docker | 11.2 µs / 44.0 µs | 2.5 µs / 13.0 µs | (not measured) |

On macOS, a write to a file stalls while another thread fsyncs that file. The
writer was holding the engine lock at the time, so every other connection
queued behind the disk. Moving all WAL file I/O for `always`/`batch` to a
dedicated log thread (writers only copy into a buffer under the lock) fixed
it. Back to back in one session (`bench/results/fsync-mac-ab-logthread.txt`,
`-c 50 -n 30000`, two rounds):

| Design | ops/s | p50 ms | p99 ms |
|---|---:|---:|---:|
| write under the lock (round 1 / 2) | 3,819 / 2,501 | 11.6 / 19.0 | 35.8 / 41.9 |
| log thread (round 1 / 2)           | 10,087 / 10,060 | 4.4 / 4.6 | 7.0 / 7.0 |

Single-client numbers didn't change: with one client there is nothing to group, and
the old design was checked to do exactly one fsync per write (by counting them). An
earlier single-client run of the old design read 1.7 ms p50, and re-measuring in
another session gave 2.96 ms. The SSD's flush time had changed between sessions,
which is why the two designs above were run back to back.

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
time: checking checksums (CRCs), allocating memory, filling the map. After a reboot
the disk read comes on top, and the smaller file should help there too (not
measured).

### What a snapshot costs writers

One thread sends about 20,000 SETs a second while snapshots run.

| | mac | linux-docker |
|---|---:|---:|
| Writers blocked, first snapshot after a restart | 29.0–30.2 ms | 43.6–44.6 ms |
| Writers blocked, later snapshots | 8.2–10.3 ms | 11.3–26.4 ms |
| Whole snapshot, `never` | 73–103 ms | 104–323 ms |
| Whole snapshot, `always` | 224–351 ms | 96–145 ms |

- **The pause** is the time to copy 1M key and value handles (pointers to the data,
  not the data itself) under the lock. It grows with the number of keys. The first
  one after a restart is slower, probably because `Bytes` allocates its shared
  counter on the first copy.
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

Same test as M2, now with a snapshot after every 2 KB of log and with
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

## M4: concurrency (2026-12-21)

```sh
scripts/bench_concurrency.sh mac 3
scripts/bench_concurrency.sh linux-docker 3   # inside the container, as above
```

`loadgen` (in `rkv-bench`) sends random GETs and SETs over 100,000 keys with
100-byte values. "Pipeline 16" means 16 commands per round trip. Numbers are
medians of 3 one-second runs, in thousands of commands per second. p50 and p99
for every row are in `bench/results/concurrency-*.csv`.

### One lock vs 64 shards vs a single writer thread

A shard is one of 64 separate maps the keys are split over, each with its own lock.
With the single writer, one thread runs every command, as in Redis.

`--fsync never`:

| Traffic | Clients | mac: lock / shards / writer | linux: lock / shards / writer |
|---|---:|---|---|
| 80% GET, no pipelining | 1 | 52 / 51 / 30 | 31 / 28 / 15 |
| 80% GET, no pipelining | 8 | 170 / 182 / 124 | 234 / 230 / 129 |
| 80% GET, no pipelining | 32 | 196 / 208 / 186 | 505 / 539 / 367 |
| 80% GET, no pipelining | 128 | 191 / 189 / 173 | 605 / 681 / 583 |
| 80% GET, pipeline 16 | 1 | 395 / 441 / 361 | 359 / 328 / 192 |
| 80% GET, pipeline 16 | 8 | 1,389 / 1,554 / 1,440 | 927 / 1,632 / 1,337 |
| 80% GET, pipeline 16 | 32 | 1,459 / 1,953 / 1,825 | 616 / 2,831 / 2,466 |
| 80% GET, pipeline 16 | 128 | 1,401 / 1,998 / 1,958 | 580 / 2,917 / 2,412 |
| 100% SET, pipeline 16 | 1 | 398 / 395 / 292 | 303 / 298 / 183 |
| 100% SET, pipeline 16 | 8 | 1,040 / 1,170 / 1,089 | 641 / 1,526 / 1,135 |
| 100% SET, pipeline 16 | 32 | 731 / 1,330 / 1,429 | 587 / 1,540 / 1,583 |
| 100% SET, pipeline 16 | 128 | 768 / 1,290 / 1,731 | 628 / 1,554 / 1,549 |

`--fsync always`, 80% GET, pipeline 16:

| Clients | mac: lock / shards / writer | linux: lock / shards / writer |
|---:|---|---|
| 1 | 4 / 4 / 5 | 37 / 36 / 37 |
| 8 | 31 / 26 / 29 | 200 / 195 / 202 |
| 32 | 134 / 105 / 115 | 564 / 602 / 601 |
| 128 | 488 / 425 / 414 | 852 / 1,617 / 1,666 |

Time per round trip at 128 clients, pipeline 16, 80% GET, `never` (p50 / p99, ms):

| | lock | shards | writer |
|---|---|---|---|
| mac | 1.4 / 3.5 | 1.0 / 2.2 | 1.0 / 2.2 |
| linux-docker | 2.7 / 13.8 | 0.6 / 1.5 | 0.8 / 1.5 |

**What this shows**

- **Without pipelining the design matters little**, except that the single
  writer is much slower with few clients: every request has to wake another
  thread.
- **With pipelining, one lock stops scaling** at 8 to 32 clients. On Linux it
  even gets slower as clients are added, while shards keep going.
- **Shards and the single writer are close** when many clients pipeline. On the
  Mac the writer wins write-only traffic at 128 clients by 34%.
- **rkv uses 64 shards**: best or close to best in most rows, and little or no
  penalty for a single client.

**What limits these numbers.** The load generator shares the machine's 11 cores
with the server, so the top figures are for both together. Runs are short and
vary: the worst row's fastest run was 1.7x its slowest on the Mac and 2.1x on
Linux, so ignore differences under about 20%. An earlier Mac set was thrown
away because unpipelined rows varied by up to 5.7x from run to run.

### The change that mattered most

At first, `--fsync never` made one `write()` system call per SET while holding
the log lock. Now each batch is written once, outside that lock. Mac, pipeline
16, thousands of commands per second. The two versions ran about 15 minutes
apart, not interleaved.

| Traffic | Clients | lock: before / after | shards: before / after | writer: before / after |
|---|---:|---|---|---|
| 80% GET | 1 | 393 / 395 | 393 / 441 | 330 / 361 |
| 80% GET | 8 | 539 / 1,389 | 714 / 1,554 | 1,225 / 1,440 |
| 80% GET | 32 | 478 / 1,459 | 692 / 1,953 | 1,358 / 1,825 |
| 80% GET | 128 | 466 / 1,401 | 667 / 1,998 | 1,284 / 1,958 |
| 100% SET | 1 | 237 / 398 | 224 / 395 | 207 / 292 |
| 100% SET | 8 | 237 / 1,040 | 178 / 1,170 | 361 / 1,089 |
| 100% SET | 32 | 244 / 731 | 189 / 1,330 | 375 / 1,429 |
| 100% SET | 128 | 238 / 768 | 191 / 1,290 | 372 / 1,731 |

### Against Redis, again

Same script as M1, but now rkv also writes its log (`--fsync never`), which the
M1 version didn't have. Redis saves nothing to disk.

| Machine | Pipeline | Test | Redis ops/s | rkv ops/s | rkv vs Redis | in M1 |
|---|---|---|---:|---:|---:|---:|
| mac | 1 | GET | 222,767 | 202,922 | −9% | −9% |
| mac | 1 | SET | 221,729 | 192,493 | −13% | −10% |
| mac | 16 | GET | 1,964,636 | 2,695,418 | +37% | +33% |
| mac | 16 | SET | 1,459,854 | 1,642,036 | +12% | −1% |
| linux-docker | 1 | GET | 262,467 | 236,016 | −10% | −11% |
| linux-docker | 1 | SET | 266,951 | 236,798 | −11% | −11% |
| linux-docker | 16 | GET | 2,141,328 | 3,484,320 | +63% | +24% |
| linux-docker | 16 | SET | 1,953,125 | 1,602,564 | −18% | −38% |

Pipelined writes were the weak spot in M1. On the Mac rkv is now ahead; on Linux
it still trails, and its p99 there is worse too (2.1 ms against 0.6 ms).

**Why unpipelined traffic trails Redis.** M1 left this open. A profile
(`bench/results/profile-unpipelined-mac.txt`) shows the server's active time is
mostly spent in the OS, sending and receiving over the network connections. rkv's
own code and its locks are a small part, so changing the lock design can't close
this gap.

### Snapshot pauses, with shards

`scripts/bench_snapshots.sh`, 1M keys. The pause is the longest any one shard
was locked.

| | M3, one lock | M4, 64 shards |
|---|---:|---:|
| mac, first snapshot after a restart | 29.0–30.2 ms | 0.6–0.7 ms |
| mac, later snapshots | 8.2–10.3 ms | 0.3 ms |
| linux-docker, first | 43.6–44.6 ms | 1.1–1.3 ms |
| linux-docker, later | 11.3–26.4 ms | 0.3–0.8 ms |

The slowest single SET during a snapshot (`never`) fell from 30.2 to 2.9 ms on
the Mac and from 44.7 to 1.0 ms on Linux. On the Mac, p99.9 during a snapshot is
still 1.0–2.8 ms, because the disk is busy.

### Restart time, again

Same measurement as in M3, medians:

| What is on disk | mac | linux-docker |
|---|---:|---:|
| Log only, each key written once | 177 ms | 383 ms |
| Log only, each key written 5 times | 1,145 ms | 1,620 ms |
| Snapshot, empty log | **93 ms** | **140 ms** |
| Snapshot + 1M more writes in the log | 519 ms | 915 ms |

### Crash test

Same test as M3, 200 runs each: mac `always`, `batch` and `never`,
linux-docker `always` and `never`. **0 acknowledged writes lost in 1,000 runs**,
153 of them killed in the middle of a snapshot.

## M5: replication (2026-12-21)

```sh
scripts/bench_replication.sh mac 3
scripts/bench_replication.sh linux-docker 3   # inside the container, as above
```

Leader, followers and clients all run on one machine, so there is no real
network here. Numbers are medians of 3 runs; every run is in
`bench/results/replication-*.csv`.

### How far behind is a follower?

Time from the leader's OK until the follower answers a GET with the new value,
measured over and over for 2 seconds (p50 / p99, ms):

| fsync | Other writers | mac | linux-docker |
|---|---:|---:|---:|
| `always` | none | 0.07 / 0.18 | 0.10 / 0.27 |
| `always` | 32 | 0.19 / 1.08 | 0.11 / 0.29 |
| `never` | none | 0.07 / 0.23 | 0.22 / 0.65 |
| `never` | 32 | 0.10 / 1.20 | 0.28 / 2.79 |

This includes one GET round trip, so it can't show less than that. Between two
machines, add the network's one-way delay. The worst single write took 27 ms on the
Mac and 32 ms on Linux.

### How long does catching up take?

A follower is stopped, the keys are written (100-byte values), and it is started
again. Time from starting the process until it has everything:

| Keys missed | From | mac | linux-docker |
|---:|---|---:|---:|
| 10,000 | log | 6 ms | 7 ms |
| 10,000 | full copy | 36 ms | 9 ms |
| 1,000,000 | log | 473 ms | 638 ms |
| 1,000,000 | full copy | 522 ms | 535 ms |

A full copy of 1M keys is about as fast as replaying 1M records. It should win
when keys are overwritten often (not measured here), because the log then holds far more records than
there are keys.

### What do followers cost the leader?

SETs from 32 clients, thousands per second, with 0 / 1 / 2 followers:

| | mac | linux-docker |
|---|---:|---:|
| `always`, pipeline 1 | 5.5 / 2.6 / 2.0 | 38 / 26 / 25 |
| `never`, pipeline 1 | 153 / 101 / 115 | 338 / 253 / 195 |
| `never`, pipeline 16 | 1,389 / 1,090 / 840 | 1,473 / 1,470 / 1,178 |

**What limits these numbers.**

- **Everything shares one machine.** With `always`, the followers fsync to the
  same SSD as the leader, which is likely most of the drop there. With `never`
  they compete for the same 11 cores. On separate machines the leader would only
  pay for reading its log and sending it. I haven't measured that.
- **Noise:** the fastest run of a row was up to 3.3x the slowest on the Mac and
  1.9x on Linux. Trust the direction, not the exact ratios.
- **Followers kept up:** when the load stopped, they had everything within 8 ms.

Without followers, M5's leader showed no slowdown against M4: medians of five
interleaved runs were 928k (M5) and 806k (M4) SETs/s at pipeline 16 with 32 clients on a
busy Mac, a difference within the noise.

### Failovers

A leader is killed with `kill -9` under load, its follower is promoted, and the old
leader rejoins. 200 failovers per row; the follower was also killed and restarted
in about half of them.

| Machine | fsync | Acknowledged writes | Missing after failover | Failovers with any missing |
|---|---|---:|---:|---:|
| mac | `always` | 11,716 | 119 | 27 |
| mac | `batch` | 11,114 | 468 | 99 |
| mac | `never` | 98,737 | 116 | 74 |
| linux-docker | `always` | 30,659 | 50 | 22 |
| linux-docker | `never` | 1,223,423 | 10,734 | 181 |

- **All 1,000 were consistent:** the new leader had exactly the first N writes of
  every client, and the old leader ended up identical to it.
- **Writes do go missing,** because the leader doesn't wait for followers. These
  were acknowledged but not yet copied when the leader died.
- **The Linux `never` row** has one failover with 8,085 missing. The test
  snapshots after every 20 KB of log, so a fast leader keeps deleting log its
  follower still needs and forces full copies (264 there). With the default of 64 MB
  that should be rare, but I haven't measured it. The machine was also overloaded.

The crash test (one server, no failover) also ran again, 200 times per policy on the
changed engine: **0 acknowledged writes lost in 1,000 runs**, 141 of them killed in
the middle of a snapshot.
