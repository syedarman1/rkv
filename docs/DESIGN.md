# rkv design notes

One section per milestone: what was built, the decisions, and the tradeoffs.

## M0: repo setup and Rust ramp-up

### Layout

A Cargo workspace with three crates:

| Crate        | Kind    | Holds                                              |
|--------------|---------|----------------------------------------------------|
| `rkv-core`   | library | the engine: store, WAL, snapshots, TTL             |
| `rkv-server` | lib+bin | TCP, RESP protocol, commands, replication          |
| `rkv-bench`  | binary  | load generator and latency histograms              |

The engine has no networking code, and the server has no storage code. That
split lets us test the engine without sockets and swap engines in M4.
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
`MemStore`. In M4 we add a sharded store and a single-writer store behind the
same trait and benchmark them against each other.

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
