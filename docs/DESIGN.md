# rkv design notes

One section per milestone, in the order it was built: what was built, the
decisions, and the tradeoffs. Later milestones replaced some early designs. The
overview describes the code as it is now.

## Overview

### Where things are

| Code | What it does |
|---|---|
| `rkv-core/src/store.rs` | one in-memory map, with expiries |
| `rkv-core/src/wal.rs` | the log's record format and recovery |
| `rkv-core/src/snapshot.rs` | snapshot files and the data directory |
| `rkv-core/src/replication.rs` | reading the log back; history IDs |
| `rkv-core/src/engine.rs` | ties those together: locks, log thread, snapshots, expiry |
| `rkv-server/src/resp.rs`, `command.rs` | the Redis protocol, and the commands |
| `rkv-server/src/lib.rs` | one task per connection |
| `rkv-server/src/replication.rs` | the leader's stream and the follower's loop |

### The life of a SET

1. The connection's task parses every complete command it has received (M1).
2. For each SET it locks the key's shard, one of 64. It adds a record to the log
   buffer, updates the map, and unlocks (M4).
3. The log thread writes everything buffered and fsyncs once (M2). Records that
   arrive meanwhile share the next fsync.
4. The task was waiting for that. Now it sends all its replies in one go.
5. Tasks serving followers wake up too, and send the new records from the log
   file (M5).
6. When enough log has piled up, a background thread writes a snapshot and deletes
   the log it replaces (M3, M4).

### The rules everything depends on

- **No reply before the write is durable,** as far as `--fsync` promises.
- **Every change has a number,** without gaps. Recovery, snapshots and followers
  all say "everything up to number N".
- **Log records are absolute:** "set to this", "expires at this time". Replaying one
  twice changes nothing.
- **When in doubt, refuse.** Damaged files stop the server from starting, rather than
  losing data silently.

## M0: repo setup and Rust ramp-up

### Layout

A Cargo workspace with three crates:

| Crate        | Kind    | Holds                                              |
|--------------|---------|----------------------------------------------------|
| `rkv-core`   | library | the engine: store, WAL, snapshots, TTL             |
| `rkv-server` | lib+bin | TCP, RESP protocol, commands, replication          |
| `rkv-bench`  | binary  | load generator and latency histograms              |

The engine has no networking code, and the server has no storage code. That
split lets us test the engine without sockets.
`rkv-server` is a library plus a thin `main.rs`, so integration tests can start
a real server on port 0 (any free port) inside the test process.

Dependency versions are declared once in the root `[workspace.dependencies]`.
Lints are shared too: `unsafe_code = "forbid"`, and CI fails on any clippy
warning.

### Warm-up: what each piece teaches

**Ownership: moving vs. borrowing** (`rkv-core/src/store.rs`)

Every value has exactly one owner, and it is freed when the owner goes out of
scope. There is no GC and no manual `free`.

- *Moving* hands over ownership. `Store::set(key: Vec<u8>, value: Vec<u8>)`
  takes its arguments by value. After the call the caller's variable is
  unusable (it fails to compile), and the store owns the heap buffer. No bytes
  are copied; only the 24-byte `Vec` header (pointer, length, capacity) moves.
  The test `values_are_moved_not_copied` checks that the pointer is unchanged.
- *Borrowing* lends access without giving up ownership. `get(&self, key: &[u8])
  -> Option<&[u8]>` borrows the key and returns a reference into the map. The
  rule: any number of shared borrows (`&T`) **or** exactly one mutable borrow
  (`&mut T`) at a time, never both. That is why the compiler won't let you call
  `set` while you still hold a value returned by `get`. This rule is how Rust
  rules out data races and use-after-free at compile time.
- When to pick which: borrow when you only need to look (`get`, `del`, lookups).
  Take ownership when you are going to store the data (`set`).

**Error handling with `Result`** (`rkv-core/src/error.rs`)

Fallible functions return `Result<T, E>`. `?` propagates an `Err` to the caller,
like a `throw`, but it is visible in the signature. Libraries define a typed
error enum (here with `thiserror`) so callers can match on the cases. The
binary uses `anyhow`, which wraps any error and adds context strings, because
at the top level we only report errors; we don't branch on them.

**Traits** (`Store`)

A trait is an interface. The server will depend on `Store`, not on
`MemStore`. (M4 turned out not to need more stores: sharding is many
`MemStore`s, each behind its own lock.)

**Async and `Arc<Mutex<T>>`** (`rkv-server/src/lib.rs`)

- tokio runs many lightweight tasks on a few OS threads. `listener.accept()
  .await` hands the thread back to the runtime while it waits, so one thread
  can serve thousands of idle connections. We spawn one task per connection.
- `tokio::spawn` requires the task to own its data (`'static`), because the
  task may outlive the function that spawned it. So each task gets its own
  `Arc` clone, moved in with `async move`.
- `Arc` = shared ownership across threads (an atomic reference count). It only
  gives shared, read-only access. `Mutex` adds safe mutation: `lock()` returns
  a guard, and the lock is released when the guard is dropped.
- We use `std::sync::Mutex` because the lock is never held across an `.await`.
  Holding a std lock across an `.await` can stall the runtime thread (and the
  compiler will reject it if the guard is `!Send` in a spawned task). For hot
  counters, `AtomicU64` would beat a mutex. That's a measurement for M4, not a
  guess for now.

### Testing

- 6 unit tests on `MemStore` (moves, overwrites, deletes, error cases).
- 3 integration tests that start the echo server on a random port: a basic
  echo, a 100 KB payload bigger than the 4 KB read buffer, and 16 concurrent
  clients checking the shared counters. The large-payload client writes and
  reads concurrently (`into_split` + `join!`). Writing everything before
  reading can deadlock once both sides' socket buffers fill up.
- CI runs `fmt --check`, `clippy -D warnings`, and the tests on Ubuntu and
  macOS.

## M1: in-memory server speaking RESP2

### Request path

```
socket ──read_buf──► inbuf (BytesMut) ──Parser──► Frame ──Command::from_frame──► Command
                                                                                   │ execute
outbuf ◄──Frame::encode── reply Frame ◄────────── Arc<RwLock<MemStore>> ◄──────────┘
   └──one write_all per batch──► socket
```

### Decision: an incremental state-machine parser

TCP delivers a byte stream, so one `read` can return half a command or many
commands. Two ways to handle that:

1. **Re-parse from the start** on every read until a whole frame is there.
   It's simple and stateless, but a big array arriving in small pieces gets
   rescanned on every read, which is O(n²).
2. **Keep parser state across reads** (chosen). The parser consumes complete
   tokens (a header line or a bulk payload) as soon as they arrive. It
   remembers which arrays are still open (a stack of `(remaining, items)`),
   whether it is waiting for a bulk payload (`bulk_len`), and how far it has
   already searched for `\n` (`scanned`). Every byte is looked at once, so
   it's O(n) however the input is chunked.

The parser is not recursive. Nested arrays live on an explicit stack, so
depth is a number we check (`MAX_DEPTH = 32`), and malicious input can't
overflow the call stack.

**Limits**, so a client can't make us allocate unbounded memory: lines ≤ 64
KiB (checked before the newline arrives), bulk strings ≤ 512 MiB (both Redis's
defaults), depth ≤ 32, and an announced array length never pre-allocates more
than 1024 slots. `*2147483647\r\n` costs nothing until elements actually
arrive. On a protocol error the server sends `-ERR Protocol error: ...` and
closes the connection, like Redis does; after malformed bytes we can't tell
where the next command starts.

**Inline commands** (`PING\r\n`) are supported at the top level, because
`redis-benchmark`'s PING_INLINE test and `nc` use them. Quoting inside inline
commands isn't supported; real clients always send RESP arrays.

### Decision: zero-copy parsing, but copy on SET

Bulk payloads come out of the parser as `Bytes` slices of the read buffer (no
copy; a test checks the pointer). That's right for short-lived arguments.
Storing those slices in the map would be wrong: a `Bytes` keeps its whole
underlying allocation alive, so a 3-byte value would pin the whole multi-KB
read buffer it arrived in, for as long as the key exists. SET therefore copies
the key and value into their own allocations. That's one small `memcpy` per
write in exchange for no hidden memory overhead. GET stays zero-copy: the
reply is a clone of the stored `Bytes`, which is a reference-count increment.

This is also why `Store::get` now returns an owned `Bytes` instead of
`&[u8]`: the store sits behind a lock, and a borrowed `&[u8]` can't outlive
the lock guard.

### Decision: one `RwLock<HashMap>` to start

As the brief says: start simple, measure, then change. `std::sync::RwLock`
(not tokio's) because `Command::execute` is synchronous. The guard can't be
held across an `.await`, so the cheaper OS-level lock is safe. Reads share the
lock; SET and DEL take it exclusively. The first benchmarks already show where
this breaks: pipelined SETs from 50 connections queue on the one write lock
(see RESULTS.md). That's the input to M4.

### Smaller decisions

- **Reply batching.** The connection loop runs every complete request in the
  buffer, encodes all the replies into `outbuf`, then makes one `write_all`.
  A 16-deep pipeline costs one write syscall, not 16.
- **`TCP_NODELAY`.** Otherwise Nagle's algorithm can hold a small reply back
  waiting to batch it, adding latency to request/response traffic.
- **Redis-compatible errors.** `ERR wrong number of arguments for 'get'
  command`, `ERR unknown command ...`, so existing clients and tools behave.
- **Known divergence: empty keys.** Redis accepts `SET "" v`; rkv rejects it
  (`ERR key must not be empty`). This was kept from the M0 warm-up and can be
  revisited if a client ever needs it.
- **Command parsing with slice patterns.** `match args.as_slice() { [key, value]
  => ... }` checks the arity and binds the arguments in one step.

### Testing

35 tests in total:
- **Parser, 13 unit tests:** every type, nesting, binary-safe bulks, integer
  edges (`i64::MIN`/`MAX`, overflow), pipelining, byte-at-a-time input, inline
  commands, each error case, the pre-allocation cap, zero-copy.
- **Parser, 4 property tests** (proptest, 2,000 cases each): encode→parse
  round-trips any frame; chunking the input at random points gives the same
  frames; random bytes never panic; valid RESP with one corrupted byte never
  panics.
- **Commands, 4 unit tests,** including that SET copies out of the read
  buffer.
- **Server, 8 integration tests over real TCP:** every command with exact
  reply bytes, errors keep the connection open, binary values, 1,000
  pipelined commands, a command written one byte at a time, inline commands,
  protocol errors closing the connection, and 16 concurrent clients.
- **Store, 6 unit tests** (from M0).
- Checked by hand with `redis-cli` for every M1 command.

## M2: durability with a WAL and crash recovery

### Write path

```
SET k v ─► engine write lock ─► seq = next_seq ─► log record ─► apply to map ─► unlock
                                                      │
              always/batch: memcpy into pending buffer │  never: write() to file now
                                                      ▼
                       log thread: write() whole buffer ─► fsync ─► publish "durable ≤ seq"
                                                                          │
connection: await wait_durable(highest seq in this batch) ◄───────────────┘ then send replies
```

**Log before apply.** The map never contains a change the log doesn't, so
replaying the log rebuilds the map exactly. A write that fails to log is
never applied and never acknowledged.

**No ack before durability.** The connection runs every request in its read
buffer, waits once for the highest sequence number in the batch, then sends
all replies. If durability fails, it hangs up without replying: the client
sees an error and must treat those writes as unknown, which is the truth.

**Known gap: reads can see writes that aren't durable yet.** A GET from
another client can return a value whose fsync hasn't finished; if the power
fails then, that value is gone even though someone read it. Redis has the same
behaviour. Fixing it means making reads wait for the durable watermark too, at
a latency cost. It's recorded here, not fixed.

### Record format

```
file   = "RKVWAL" 0x00 0x01  record*          (8-byte magic; last byte = version)
record = len:u32  crc:u32  body               (little-endian)
body   = seq:u64  op:u8  key_len:u32 key  [val_len:u32 val]     op 1 = SET, 2 = DEL
```

- `key_len` and `val_len` are `u32`: keys are capped at 64 KiB and values at
  512 MiB (Redis's protocol limit), and both fit.
- The CRC covers the body. `len` isn't covered, but a corrupted `len` makes
  the CRC check run over the wrong bytes and fail anyway.
- Sequence numbers rise by exactly one per record. Recovery checks this, and
  Replication (M5) streams the log by sequence number.
- `expire_at` from the brief arrives in M3 as a new op, which the version byte
  and op byte leave room for.

### Recovery: torn tail vs. corruption

A process crash can only damage the **last** record (a torn write), so recovery
cuts that off and continues. Damage anywhere else isn't a crash; it's a bad disk, a
bug, or a hand-edited file. Truncating there would silently drop acknowledged
writes that come after it, so rkv refuses to start and reports the byte
offset. A bad record counts as a torn tail only if the file ends inside it,
it fails its CRC and ends exactly at EOF, or everything after it is zero bytes
(some filesystems extend a file with zeros before the data lands). The
truncation is itself fsynced before new appends start.

**A bug in the first version:** each record starts with its length, and the
checksum doesn't cover it. One flipped bit there could make a record in the
middle of the log seem to run past the end of the file. That looked like a torn
write, so everything after it was silently deleted. Now recovery first searches
what it is about to cut off, and refuses to start if it finds an intact record.
It works out each record's length from the key and value, so the file format
didn't change. One case is left: damage to the contents of the very last record
looks exactly like a torn write, and that one record is dropped.

The WAL file's directory is fsynced after the file is created. Otherwise a
crash right after creation can lose the directory entry, and the whole log
with it.

### Decision: three fsync policies, one mechanism

| Policy | Ack means | Mechanism |
|---|---|---|
| `always` (default) | record is on disk | log thread writes + fsyncs as soon as anything is pending |
| `batch` | record is on disk | same, but sleeps `--fsync-interval-ms` first to gather more |
| `never` | record reached the OS | `write()` inline, no fsync |

**Group commit.** `always` doesn't mean one fsync per write; it means no
write is acknowledged before an fsync that covers it. One fsync covers every
record that arrived while the previous fsync ran, so under load many writes
share each fsync. That's how PostgreSQL and MySQL do it. Measured on the Mac:
50 clients get 30× the throughput of one client at 1.4× the median latency.

**`batch` turned out to be pointless here.** With clients that wait for their
reply, group commit already batches. Sleeping before each fsync only adds
latency, and `batch` lost to `always` on every measurement on both machines
(RESULTS.md). It's kept to show the comparison. It would only earn its place
if fsyncs were far more expensive, or if limiting IOPS mattered more than
latency.

### Decision: a dedicated log thread (found by measuring)

The first version did the `write()` under the engine lock and only the fsync
on a background thread. Group commit barely worked: 2,370 ops/s at 50
clients, p99 44 ms. A probe (`rkv-bench --bin write-during-fsync`) showed why.
On macOS, `write()` to a file stalls while another thread fsyncs it (p99 about
3 ms instead of about 100 µs). The stalled writer held the engine lock, so
every connection, readers included, waited on the disk. Those were tokio
runtime threads, so the whole server stalled.

The fix: for `always`/`batch`, writers only `memcpy` the encoded record into
a shared buffer under the lock. A dedicated OS thread swaps the buffer out
(double-buffered, no reallocation), writes it with one `write()`, fsyncs, and
publishes the new watermark on a `tokio::sync::watch` channel. Connections
`await` that, so no runtime thread ever blocks on disk. The result, measured
back to back: 10,000+ ops/s with p99 7 ms, versus 2,500–3,800 ops/s with
p99 36–42 ms. On Linux in Docker, writes didn't stall behind fsync at all,
which is why the problem only showed up on the Mac. Benchmarking on two
operating systems caught it.

It's an OS thread, not a tokio task, because `write` and fsync are blocking
syscalls that take milliseconds. `never` keeps writing inline: with no fsync
running there is nothing to stall behind, and a thread hop would only add
latency.

### Decision: stop accepting writes after any WAL failure

After a failed fsync, Linux may already have dropped the dirty pages and
marked them clean, so a retry can "succeed" with the data gone (PostgreSQL's
fsyncgate, 2018). After a failed `write()`, a partial record may be in the
file. In both cases the engine sets a `failed` flag, every waiting connection
is disconnected without an ack, and every later write gets an error. A
restart replays the log from disk, which is the source of truth.

### Testing

- **WAL, 10 unit tests:** round-trips, cutting the log at **every byte
  offset** (always recovers exactly the complete records), zero-filled tails,
  torn final record vs. mid-log corruption vs. sequence gaps, on-disk
  truncation and continued appends, a torn magic header, a foreign file.
- **Engine, 4 tests + 2 property tests:** reopen under every policy,
  concurrent writers under every policy, invalid keys never logged. Property
  tests (200 cases each): replaying the WAL rebuilds exactly the in-memory
  state, and **cutting the log at a random byte recovers a state that existed
  at some point in the history**.
- **Crash harness** (`crates/rkv-server/tests/crash.rs`): the real binary,
  4 writer clients, SIGKILL at a random moment, restart, check every key
  against the exact state after each client's last acknowledged op. 200
  runs × 3 policies on the Mac, plus 200 on Linux: 0 acknowledged writes
  lost. CI runs 10 cycles on every push. The harness was checked against a
  deliberately broken WAL, and it failed on the first run.
- **Limits of the harness:** `kill -9` tests process crashes. The kernel
  survives, so page-cache data survives, and that's why `never` passes too.
  Power-loss testing (a VM reset or a fault-injecting filesystem) is a
  stretch goal.

## M3: snapshots and key expiry

### Files

| File | Holds |
|---|---|
| `wal-<N>.log` | log records from write number N on |
| `snapshot-<S>.snap` | the whole database as of write S |
| `LOCK` | locked while a server has the directory open |

Restarting means: load the newest snapshot, then replay the segments after it.
The first segment must start at S+1 and each one must continue the last;
anything else refuses to start, because a gap means lost writes. `LOCK` exists
because snapshots delete log files: two servers on one directory would now
destroy each other's data. The OS releases it even after `kill -9`.

### Taking a snapshot

(M4 changed step 1: it now copies one shard at a time.)

1. **Under the engine lock:** note the last write S, mark that S+1 starts a new
   log segment, and copy a handle to every key and value. No file I/O for
   `always` and `batch`: the log thread makes the switch when it reaches the
   mark. (`never` has no log thread, so it creates the new file here.)
2. **Without the lock:** write a `.tmp` file, fsync, rename, fsync the directory.
3. Delete older snapshots and the segments up to S.

The rename is the commit point. Before it, the old snapshot and full log are
intact; after it, the new snapshot covers everything step 3 deletes. If a
snapshot fails (say, a full disk), the log is kept and the next try comes later.

### Decision: copy handles under the lock

- **Redis forks**, and the OS copies memory pages lazily. That isn't an option
  here: forking a multi-threaded Rust process is unsafe, and this workspace
  forbids `unsafe`.
- **Writing the file under the lock** would block every write for the whole
  snapshot, not just the copy.
- **Copying handles** works because values are immutable `Bytes`: a handle is a
  pointer plus a reference count. Overwriting a key replaces the map's handle,
  and the snapshot's handle keeps the old value alive.

The cost is a pause that grows with the number of keys (RESULTS.md has it at
1M). (M4 split the map into shards, which split the pause too.) Memory
grows during a snapshot by the handle list plus any values overwritten
meanwhile.

### Decision: when to snapshot

When the log since the last snapshot reaches 64 MB **and** is at least as big
as that snapshot. A fixed size alone would rewrite a 10 GB database for every
64 MB of log. With both rules, snapshots write at most about as many bytes as
the log did, and the log left to replay stays bounded by the same limit.

### Decision: refuse a damaged snapshot

A CRC covers the whole file. If it doesn't match, the server refuses to start.
The log it replaced is gone, so the alternative is starting with missing data
and not saying so.

### Expiry

- **Absolute times.** `SET k v EX 10` is logged as "expires at <Unix ms>". A
  relative time would restart the countdown on every replay.
- **Two steps.** Reads compare the expiry with the clock, so an expired key
  disappears on time. A background thread frees the memory: 20 random keys, ten
  times a second, repeating at once while more than a quarter were expired
  (Redis's algorithm). `DBSIZE` counts expired keys until they are freed, as
  Redis does.
- **Picking random keys.** A `HashMap` can't do that cheaply, so the store
  keeps a `Vec` of the keys that have an expiry, and each entry knows its slot.
  Removing one is O(1): swap in the last element and update its slot.
- **Removals weren't logged** in M3: replaying gives the same expiry times, so
  the same keys are expired. Since M5 they are, for followers' sake.
- **Expired keys aren't dropped while loading.** The snapshot may say "expires
  at 5" and a later log record "now expires at 500". Dropping the key at load
  time would lose it.

**Limit:** expiry trusts the system clock. If it jumps back, a key that expired
but wasn't freed yet, or is replayed after a restart, can reappear.

### Testing

- **Property tests** now mix SET with expiry, EXPIRE, DEL and snapshots, and
  still check that a restart, or a log cut at a random byte, gives a state that
  really existed.
- **Snapshot files:** flipping a bit in any byte, or cutting the file anywhere,
  is refused.
- **Crash harness:** the server snapshots after every 2 KB of log, so kills
  land around snapshots, and expiries are checked too. It counts how many kills
  landed while a snapshot was being written. A copy of the code broken on
  purpose (deleting the log before the new snapshot is safe) failed.
- **Against Redis:** the same `SET EX` / `EXPIRE` / `TTL` commands, including
  bad input, sent to both servers. This found one difference (`EXPIRE` with the
  smallest 64-bit number), now fixed.
- **Not tested:** power loss, as in M2. With `never`, a power cut can also
  leave a damaged older segment, and the server then refuses to start.

## M4: concurrency

### The three designs

| Design | How it works |
|---|---|
| One lock | the whole map behind one `RwLock` (M1 to M3) |
| Shards | 64 maps, each behind its own `RwLock`; a key's hash picks its map |
| Single writer | connections send commands to one thread that runs them all, like Redis |

One lock is the sharded code with `--shards 1`. The single writer is a small
adapter (`executor.rs`) behind a hidden flag, kept so the comparison can be
rerun.

### Decision: 64 shards

The numbers are in RESULTS.md. In short, with `--fsync never`:

- **Shards beat one lock** wherever requests are pipelined and there are 8 or
  more clients, by up to 5x on Linux.
- **The single writer keeps up** on pipelined traffic, and wins write-only
  traffic at 128 clients on the Mac. But handing every request to
  another thread costs a lone client 42% of its speed on the Mac and 46% on
  Linux, without pipelining.
- **With `--fsync always`** the disk decides, and on the Mac the designs can't
  be told apart.

### The bottleneck was a system call, not the lock

Sharding alone didn't help pipelined writes at all, and the single writer beat
it about 2 to 1. With `never`, each SET called `write()` while holding the log
lock, and all shards share that lock. Sharding split the wrong thing.

The rule is only that a write reaches the OS before its reply is sent. So a SET
now copies its record into a buffer, and the connection writes the buffer out
once, just before replying. That is one `write()` per batch, outside the log
lock, and it covers everyone else's records too. With 8 or
more pipelining clients on the Mac, that made even the one-lock design 2.6 to
4.4 times faster. Sharding alone had gained at most 1.4 times.

**What limits it now:** the log lock is still global, because the log is one
ordered sequence. It is held for a checksum and a copy.

### Locking rules

- **Order:** shards by index, then the log. A multi-key `DEL` locks all its
  shards first, so other clients see the keys vanish together, and two such
  DELs can't deadlock.
- **The shard stays locked while the record is logged**, so changes to one key
  are in the log in the order they were applied.
- **`EXISTS` with several keys and `DBSIZE`** look at one shard after another,
  so they aren't one exact moment while writes are going on.

### Snapshots, one shard at a time

M3 paused all writers while copying the whole map. Now each shard is copied
under its own lock, after the new log segment has been started at S+1. Writers
keep going, so the copy can hold writes newer than S.

- **Why that's safe:** recovery replays everything after S. Each record sets an
  absolute result (this value, this expiry time, deleted), so replaying one
  that the snapshot already contains ends in the same state.
- **What it requires:** the log must hold those newer writes before the
  snapshot appears on disk. Otherwise a crash could keep one key's newer value
  and lose an older write to another key. So the snapshot waits for the log.

### Testing

- **Writes during a snapshot:** four threads write new keys while one snapshot
  is taken; then stop, reopen, and check every key. Ten rounds.
- **Clashing operations:** multi-key DELs in different orders, EXPIREs and SETs
  during repeated snapshots, then reopen with a different number of shards.
- **Checked against broken code.** Two copies were broken on purpose: one
  copied the shards before starting the new log segment, one didn't wait for
  the log. The first slipped past the original test, because a later snapshot
  hid the loss. That is why the first test above stops after one snapshot.
- **Crash harness:** 1,000 more kills, none lost. It can't catch the second bug,
  because its clients never have two writes in flight; a unit test does.

## M5: replication

One leader takes writes. Followers (`--follower-of host:port`) keep a live
copy, answer reads and refuse writes. There is no automatic failover: a person
promotes a follower, following [FAILOVER.md](FAILOVER.md).

### How a follower keeps up

1. It connects to the leader's normal port and sends `REPLSYNC <last_seq>
   <history>`.
2. If its data is a prefix of the leader's and the leader still has the log
   after `last_seq`, the leader sends records from there. Otherwise it sends a
   snapshot first, then the records after it.
3. From then on the leader sends each new record once it is durable, and the
   follower reports how far its own disk has got.

The follower writes the records to its own log, with the leader's numbers. So
it recovers from a crash exactly as a leader does, and then asks for what it
missed. If the connection drops or goes silent for 5 seconds, it reconnects.

`INFO` shows roles, positions and lag on both sides.

### Decision: read the log files, don't queue in memory

The leader could keep a queue of recent records for each follower. Reading the
log files back costs some I/O (normally from the OS's page cache), but a slow or
stuck follower uses no memory on the leader, and "just connected" and "been here
all along" are the same code.

If a snapshot deletes log that a slow follower still needs, it reconnects and
gets a full copy.

### Decision: only durable records are sent

Otherwise a leader could crash, forget a write that a follower already has, and
give its number to a different write.

With `--fsync never` nothing is ever known to be durable, so a power loss can do
just that. Such a leader starts a new history every time it starts, and its
followers take a full copy. That is wasteful after a clean restart, but safe.

### Decision: histories, because numbers can lie

After a failover, the old leader may hold a write 101 that nobody else ever got,
while the new leader has its own write 101. Comparing numbers would say they
match. So each history has a random ID, stored in the `HISTORY` file. Followers
take over their leader's ID, a promoted follower starts a new one, and a
follower only continues if the IDs match.

The price: after a failover, every other follower takes a full copy, even if it
could have continued. Redis avoids that by remembering the previous ID and where
it ended. rkv doesn't, to keep the rule simple.

### Decision: only the leader removes expired keys

Suppose a key expires at 12:00:00 and the leader extends it at 11:59:59. If the
follower's copy of that extension arrives late, and the follower has already
dropped the key by its own clock, the key is gone for good. So the leader logs a
DEL when it removes an expired key, and followers wait for it. Until then they
hide expired keys from reads, judged by their own clocks, so the machines'
clocks should roughly agree.

### Replacing a follower's data

Swapping in a snapshot takes several file operations, and a crash could come
between any two. A `COPYING` marker file covers them: if it exists at startup,
the follower throws everything away and starts again. A server that finds it
refuses to start as a leader, since it would be serving half a database.

**A bug in the first version:** the marker was removed as soon as the snapshot was
in place. But a snapshot is taken while clients keep writing, so it can hold write
105 and not 103; the log after it fills that in. If the leader died before sending
that log, the promoted follower had a gap. The 1,000 random failovers never hit
that moment, but a test aimed at it did every time. Now the leader also sends the
number of its last durable write, which is at or after everything in the snapshot,
and the marker stays until the follower has the log up to there on its disk.

The price: a follower that restarts before then copies again from the start, and if
the leader is lost at that point and there is no other follower, there is nothing to
promote. `INFO` shows `copying:yes` meanwhile.

### What replication does not promise

- **Acknowledged writes can be lost in a failover.** The leader answers clients
  without waiting for followers. If its machine is gone for good, so are the
  last writes that hadn't been sent. RESULTS.md has counts.
- **Followers can be slightly behind,** and keep answering reads with old data
  while the leader is unreachable. `INFO` shows it (`leader_link`,
  `lag_writes`).
- **Two leaders are possible** if someone promotes a follower while the old
  leader is still running. Nothing in rkv prevents it; that needs consensus
  (Raft), which is out of scope.

### Two bugs found on the way

- **Followers fell behind.** At first a follower fsynced after each message, and
  the leader sends about one message per fsync of its own. So a follower could
  only just keep pace and never cleared a backlog. The failover test showed it:
  144 of 3,266 acknowledged writes were missing after 30 failovers. Now one task
  applies records as they arrive and another reports durability, so one fsync
  covers everything that came in during the last one. The same test then
  missed 5 of 3,375.
- **An idle leader couldn't make a full copy** if it had been killed mid-snapshot.
  It judged "nothing new since the last snapshot" by its log segment being
  empty, but the crash had left an empty segment without a snapshot. Now it
  checks that the snapshot exists.

### Testing

- **Engine tests** for each way to sync: continuing across segments and
  restarts, a full copy, diverged histories, an empty leader, a half-made copy,
  and expiry.
- **Real processes:** a follower that was down while keys were written catches
  up to 10,000 identical keys, once from the log and once by full copy.
- **Random failovers:** a leader and follower under load, with kills by
  `kill -9`. The promoted follower must hold, for every client, exactly the state
  after some number of its writes: missing ones at the end are allowed and
  counted, gaps and mixtures are not. Then the old leader rejoins and must end
  up identical.
- **Checked against broken code:** ignoring history IDs, and the idle-leader bug
  above, each make tests fail.

## M6: packaging

### The image

- **Two stages:** the Rust image builds the binary, and a plain Debian image runs it.
- **Not root.** The server runs as its own user, and `/data` belongs to that user.
- **`redis-cli` is included,** for the health check, and so that trying rkv needs only
  Docker.

### Stopping cleanly

`docker stop` sends SIGTERM. A container's first process ignores signals it doesn't
handle, so Docker would have waited ten seconds and then killed rkv. That loses nothing
with `always`, but `never` relies on the final fsync at shutdown. rkv now treats
SIGTERM like Ctrl-C.

### The cluster

`docker-compose.yml` starts one leader and two followers, reachable only from this
computer, because rkv has no passwords. Failover is a second, small compose file that
swaps the roles, so there is no script to trust: the difference between the files is
the failover.

All three run on one machine. That shows how replication works, but doesn't protect
against losing the machine.

### Testing

`scripts/check_cluster.sh` builds the image and starts a separate cluster. It checks
replication and catching up on 10,000 keys, kills the leader, fails over, checks that
the old leader rejoins, and that everything stops cleanly. CI runs it on every push.

## What I'd do next

- **Wait for a follower** before acknowledging, as an option. That closes the biggest gap:
  acknowledged writes lost in a failover.
- **Measure across real machines.** Every number so far comes from one laptop.
- **Automatic failover** needs consensus (Raft): servers voting on who leads, so that two
  leaders can't both accept writes.
