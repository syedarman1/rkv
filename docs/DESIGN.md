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
