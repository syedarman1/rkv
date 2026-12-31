# rkv

[![CI](https://github.com/syedarman1/rkv/actions/workflows/ci.yml/badge.svg)](https://github.com/syedarman1/rkv/actions/workflows/ci.yml)

A replicated key-value database written from scratch in Rust. It speaks the
Redis protocol, so `redis-cli` and Redis client libraries can talk to it. The
storage engine, log format, snapshots (copies of the whole database on disk) and
replication are all in this repo, with no database library underneath, and none for
keeping servers in agreement.

It is a learning project, not a replacement for Redis.

## Try it

You need Docker. This starts a leader (`db1`) and two followers:

```sh
git clone https://github.com/syedarman1/rkv && cd rkv
docker compose up --build -d --wait
```

Write to the leader, read from a follower:

```sh
docker compose exec db1 redis-cli -p 6380 SET hello world
docker compose exec db2 redis-cli -p 6380 GET hello
docker compose exec db2 redis-cli -p 6380 INFO
```

Now lose the leader. `db2` still has the data, and can take over:

```sh
docker compose kill db1
docker compose exec db2 redis-cli -p 6380 GET hello
docker compose -f docker-compose.yml -f docker-compose.failover.yml up -d --wait
docker compose exec db2 redis-cli -p 6380 SET still working
docker compose exec db1 redis-cli -p 6380 GET still
```

`db1` came back as a follower of `db2`. To remove everything, including the data:

```sh
docker compose down --volumes
```

## What it does

- **Commands:** `PING`, `GET`, `SET [EX seconds]`, `DEL`, `EXISTS`, `EXPIRE`, `TTL`,
  `DBSIZE`, `INFO`.
- **Keeps what it acknowledges.** Every write goes to a log, with a checksum to
  notice damage, and is fsynced (forced onto the disk) before the client gets its
  OK. Writes that arrive together share one fsync.
- **Restarts quickly.** Background snapshots keep the log short.
- **Uses all cores.** Keys are split over 64 maps (shards), each with its own lock.
- **Replicates.** One server, the leader, takes writes. Followers copy its log as it
  grows, answer reads, and catch up by themselves after an outage.

RESP is the name of the Redis protocol, and the write-ahead log is the file every
change goes to first:

```text
 client ──▶ RESP parser ──▶ 64 locked maps ──▶ reply, once the write is durable
                                 │                          ▲
                                 ▼                          │
                           write-ahead log ──▶ fsync ───────┘
                             │         │
               snapshots ◀───┘         └───▶ followers (each with its own log)
```

## Measured

Everything ran on one Apple M3 Pro laptop, on macOS and in a Linux container. The
load generator shared the machine with the server, so these compare designs; they
don't predict production speed. [RESULTS.md](RESULTS.md) has the commands, the full
tables, and what limits each number.

| | |
|---|---|
| `kill -9` while writing, 1,000 times | 0 acknowledged writes lost |
| Leader killed and a follower promoted, 1,000 times | every new leader had each client's writes up to some point, without gaps |
| Reopening after 5M writes to 1M keys (Mac) | 93 ms with a snapshot, 1,145 ms without |
| One lock vs 64 (Linux, 128 clients, pipelined, 80% reads) | 0.58M vs 2.9M commands/s |
| Delay before a follower shows a write (same machine) | 0.07–0.28 ms (median) |

"Pipelined" means a client sends many commands (here 16) without waiting for each
reply.

Against Redis with 50 clients, on Linux (Redis not saving to disk; rkv writing its
log without fsync):

| | Redis | rkv | |
|---|---:|---:|---:|
| GET, one at a time | 262,467/s | 236,016/s | −10% |
| SET, one at a time | 266,951/s | 236,798/s | −11% |
| GET, 16 per round trip | 2,141,328/s | 3,484,320/s | +63% |
| SET, 16 per round trip | 1,953,125/s | 1,602,564/s | −18% |

Redis runs commands on one thread; rkv uses all 11 cores, which is where the +63%
comes from.

## What it doesn't do

- **No automatic failover.** A person promotes a follower, with
  [this guide](docs/FAILOVER.md). Nothing stops two leaders from running if the
  guide's first step is skipped.
- **A failover can lose the newest acknowledged writes,** those the client got an OK
  for, because the leader doesn't wait for followers. 403 of the 1,000 test
  failovers lost at least one; the worst lost 8,085.
- **No passwords or encryption.** Keep it on a private network. Anyone who can
  connect can read, change and copy all the data. The server logs a warning if other
  machines may be able to connect.
- **All data must fit in memory,** as in Redis.

## Run it without Docker

With [Rust](https://rustup.rs) and `redis-cli` installed:

```sh
cargo run --release -p rkv-server -- --data-dir data
```

And a follower, in a second terminal:

```sh
cargo run --release -p rkv-server -- --addr 127.0.0.1:6381 --data-dir data2 --follower-of 127.0.0.1:6380
```

The leader listens on `127.0.0.1:6380`. The options that matter most (`--help` lists
all of them):

| Option | |
|---|---|
| `--fsync always` | the default: an acknowledged write is on disk |
| `--fsync batch` | the same promise, but waits a few ms to group more writes |
| `--fsync never` | the OS decides when: survives a crash of rkv, not a power loss |
| `--snapshot-log-bytes N` | how much log triggers a snapshot (64 MB) |

## Tests and benchmarks

```sh
scripts/install-hooks.sh               # reject commits that are not the owner's
cargo test --workspace
scripts/check_cluster.sh               # the Docker cluster, including a failover
CRASH_RUNS=200 cargo test --release -p rkv-server --test crash -- --nocapture
REPL_RUNS=200 cargo test --release -p rkv-server --test replication random -- --nocapture
```

`scripts/bench_*.sh <label>` rerun the benchmarks behind RESULTS.md.

## Read more

- [docs/DESIGN.md](docs/DESIGN.md): how it works, the decisions, and the bugs found
  on the way.
- [docs/FAILOVER.md](docs/FAILOVER.md): what to do when the leader dies.
- [RESULTS.md](RESULTS.md): every measurement.
