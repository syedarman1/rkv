//! The engine: the in-memory store plus the WAL, with durable writes.
//!
//! # Write path
//!
//! 1. Take the engine's write lock. Give the change the next sequence number.
//! 2. Log the record (how depends on the policy, below).
//! 3. Only if that succeeded, apply the change to the in-memory map.
//! 4. Release the lock and return the sequence number.
//! 5. The caller awaits [`Engine::wait_durable`] for that number before it
//!    acknowledges the client.
//!
//! Records are logged in sequence order under the lock, so the log's order
//! matches the order changes were applied, and replaying the log rebuilds the
//! map exactly.
//!
//! # fsync policies and group commit
//!
//! - `always`: no write is acknowledged until an fsync that covers it has
//!   finished. Concurrent writes share one fsync ("group commit", as in
//!   PostgreSQL and MySQL) while each still waits for durability.
//! - `batch`: like `always`, but the log thread sleeps for the interval
//!   before each write+fsync, to collect more records per fsync. Same
//!   durability, fewer fsyncs, up to one interval of extra latency.
//! - `never`: acknowledge once the record is written to the OS. It survives a
//!   process crash (`kill -9`) but not a power loss or kernel panic.
//!
//! ## Why a log thread does the file I/O for `always` and `batch`
//!
//! The first version wrote each record to the file under the engine lock and
//! left only the fsync to a background thread. Benchmarks showed group commit
//! barely working, and a probe found why: on macOS a `write()` to a file
//! stalls while another thread fsyncs it (p50 from tens of µs to hundreds,
//! p99 about 3 ms; `cargo run -p rkv-bench --bin write-during-fsync`). A
//! writer stuck there held the engine lock, so every other connection, readers
//! included, queued behind the disk.
//!
//! So for `always` and `batch`, a writer under the lock only appends the
//! encoded record to an in-memory buffer (a memcpy). A dedicated log thread
//! takes the whole buffer, writes it with one `write()`, fsyncs, and
//! publishes "durable up to seq N". The lock is never held across disk I/O,
//! and each fsync covers everything that piled up while the last one ran.
//! `never` still writes inline: with no fsync running, there is nothing for
//! the write to block behind, and an extra thread hop would only add latency.
//!
//! ## Failure
//!
//! If a WAL write or fsync ever fails, the engine refuses all further writes.
//! After a failed fsync the kernel may have dropped the dirty pages, so
//! retrying could report success for data that is gone (PostgreSQL's
//! "fsyncgate", 2018). The only safe recovery is a restart, which replays the
//! log from disk.

use std::collections::HashSet;
use std::fs::File;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::sync::watch;
use tracing::error;

use crate::store::{MemStore, Store, validate_key};
use crate::wal::{Op, Record, Wal, WalError};

pub const WAL_FILE: &str = "rkv.wal";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FsyncPolicy {
    Always,
    Batch(Duration),
    Never,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum EngineError {
    #[error(transparent)]
    InvalidKey(#[from] crate::Error),
    #[error("writes are disabled after a WAL failure; restart the server")]
    Failed,
}

/// What `Engine::open` found and replayed.
#[derive(Debug, Clone)]
pub struct RecoveryStats {
    pub records: usize,
    pub discarded_bytes: usize,
    pub keys: usize,
    pub last_seq: u64,
    pub elapsed: Duration,
}

/// The durability watermark the log thread publishes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Durable {
    seq: u64,
    failed: bool,
}

/// Where a write's record goes while the engine lock is held.
enum Sink {
    /// `never`: `write()` straight to the file.
    Inline(Wal),
    /// `always` / `batch`: append to `Shared::pending` for the log thread.
    Buffered,
}

struct Inner {
    store: MemStore,
    sink: Sink,
    next_seq: u64,
}

/// Encoded records waiting for the log thread.
struct Pending {
    bytes: Vec<u8>,
    last_seq: u64,
}

/// State shared between writers and the log thread.
struct Shared {
    pending: Mutex<Pending>,
    /// Signalled when records are added to `pending`, or on shutdown.
    wake: Condvar,
    shutdown: AtomicBool,
    failed: AtomicBool,
}

pub struct Engine {
    inner: RwLock<Inner>,
    shared: Arc<Shared>,
    durable: watch::Receiver<Durable>,
    log_thread: Mutex<Option<JoinHandle<()>>>,
    file: Arc<File>,
    policy: FsyncPolicy,
}

impl Engine {
    /// Open the database in `dir`, replaying its WAL.
    pub fn open(dir: &Path, policy: FsyncPolicy) -> Result<(Engine, RecoveryStats), WalError> {
        let started = Instant::now();
        std::fs::create_dir_all(dir)?;
        let (wal, recovered) = Wal::open(&dir.join(WAL_FILE))?;

        let mut store = MemStore::new();
        let mut last_seq = 0;
        let records = recovered.records.len();
        for record in recovered.records {
            last_seq = record.seq;
            match record.op {
                Op::Set { key, value } => {
                    // Only valid keys are ever logged, so this cannot fail
                    // unless the file was produced by something else.
                    store.set(key, value).map_err(|_| WalError::Corrupt {
                        offset: 0,
                        reason: "record holds an invalid key",
                    })?;
                }
                Op::Del { key } => {
                    store.del(&key);
                }
            }
        }

        let file = wal.file();
        let shared = Arc::new(Shared {
            pending: Mutex::new(Pending {
                bytes: Vec::new(),
                last_seq,
            }),
            wake: Condvar::new(),
            shutdown: AtomicBool::new(false),
            failed: AtomicBool::new(false),
        });
        let (tx, rx) = watch::channel(Durable {
            seq: last_seq,
            failed: false,
        });
        let (sink, log_thread) = match policy {
            FsyncPolicy::Never => (Sink::Inline(wal), None),
            FsyncPolicy::Always => (
                Sink::Buffered,
                Some(spawn_log_thread(wal, &shared, tx, Duration::ZERO)),
            ),
            FsyncPolicy::Batch(delay) => (
                Sink::Buffered,
                Some(spawn_log_thread(wal, &shared, tx, delay)),
            ),
        };

        let stats = RecoveryStats {
            records,
            discarded_bytes: recovered.discarded,
            keys: store.len(),
            last_seq,
            elapsed: started.elapsed(),
        };
        let engine = Engine {
            inner: RwLock::new(Inner {
                store,
                sink,
                next_seq: last_seq + 1,
            }),
            shared,
            durable: rx,
            log_thread: Mutex::new(log_thread),
            file,
            policy,
        };
        Ok((engine, stats))
    }

    pub fn policy(&self) -> FsyncPolicy {
        self.policy
    }

    pub fn get(&self, key: &[u8]) -> Option<Bytes> {
        self.read().store.get(key)
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        self.read().store.contains(key)
    }

    pub fn len(&self) -> usize {
        self.read().store.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Log and apply a SET. Returns its sequence number; pass it to
    /// [`Engine::wait_durable`] before acknowledging.
    pub fn set(&self, key: Bytes, value: Bytes) -> Result<u64, EngineError> {
        validate_key(&key)?; // before logging: never log a write we'd reject
        self.check_failed()?;
        let mut guard = self.write();
        // Reborrow the guard as a plain `&mut Inner`, so the compiler can
        // see that `sink`, `store` and `next_seq` are separate fields we may
        // borrow mutably at the same time.
        let inner = &mut *guard;
        let seq = inner.next_seq;
        let record = Record {
            seq,
            op: Op::Set {
                key: key.clone(), // `Bytes` clone: a refcount bump, not a copy
                value: value.clone(),
            },
        };
        self.log(&mut inner.sink, &[record])?;
        inner.next_seq += 1;
        inner
            .store
            .set(key, value)
            .expect("key was validated above");
        Ok(seq)
    }

    /// Log and apply a DEL of several keys. Returns how many existed and, if
    /// anything was deleted, the last sequence number used. Only keys that
    /// exist are logged, so a DEL of missing keys writes nothing.
    pub fn del(&self, keys: &[Bytes]) -> Result<(usize, Option<u64>), EngineError> {
        self.check_failed()?;
        let mut guard = self.write();
        let inner = &mut *guard;

        // A key named twice is deleted once, as in Redis.
        // (A plain loop, not `.filter()`: `filter` passes each item as
        // `&&Bytes`, and a borrow taken through that outer reference only
        // lives for one closure call, too short to keep in `seen`.)
        let mut seen: HashSet<&[u8]> = HashSet::new();
        let mut records = Vec::new();
        for key in keys {
            if inner.store.contains(key) && seen.insert(key) {
                records.push(Record {
                    seq: inner.next_seq + records.len() as u64,
                    op: Op::Del { key: key.clone() },
                });
            }
        }
        let Some(last) = records.last().map(|r| r.seq) else {
            return Ok((0, None));
        };
        self.log(&mut inner.sink, &records)?;
        for record in &records {
            if let Op::Del { key } = &record.op {
                inner.store.del(key);
            }
        }
        inner.next_seq = last + 1;
        Ok((records.len(), Some(last)))
    }

    /// Wait until every write up to and including `seq` is as durable as the
    /// policy promises. Async, so a connection waiting here doesn't block a
    /// runtime thread.
    pub async fn wait_durable(&self, seq: u64) -> Result<(), EngineError> {
        if self.policy == FsyncPolicy::Never {
            // Inline writes already reached the OS before `set` returned.
            return self.check_failed();
        }
        // Each waiter needs its own receiver; cloning one is cheap.
        let mut rx = self.durable.clone();
        let state = rx
            .wait_for(|d| d.failed || d.seq >= seq)
            .await
            .map(|d| *d)
            .map_err(|_| EngineError::Failed)?; // log thread is gone
        if state.failed {
            Err(EngineError::Failed)
        } else {
            Ok(())
        }
    }

    /// Stop the log thread after it writes and syncs everything pending.
    /// Called on clean shutdown; also runs on drop.
    pub fn shutdown(&self) {
        self.shared.shutdown.store(true, Ordering::Release);
        self.shared.wake.notify_all();
        if let Some(handle) = lock(&self.log_thread).take() {
            let _ = handle.join();
        }
        if self.policy == FsyncPolicy::Never {
            // Best effort: nobody was promised durability, but a clean
            // shutdown shouldn't leave data only in the page cache.
            let _ = self.file.sync_data();
        }
    }

    /// Log records (already in sequence order) through the sink. Called with
    /// the engine write lock held, which is what keeps the log in order.
    fn log(&self, sink: &mut Sink, records: &[Record]) -> Result<(), EngineError> {
        match sink {
            Sink::Inline(wal) => {
                for r in records {
                    wal.push(r);
                }
                wal.flush().map_err(|e| {
                    error!(error = %e, "WAL write failed; disabling writes");
                    self.shared.failed.store(true, Ordering::Release);
                    EngineError::Failed
                })
            }
            Sink::Buffered => {
                let mut pending = lock(&self.shared.pending);
                for r in records {
                    r.encode(&mut pending.bytes);
                }
                pending.last_seq = records.last().map_or(pending.last_seq, |r| r.seq);
                drop(pending);
                self.shared.wake.notify_one();
                Ok(())
            }
        }
    }

    fn check_failed(&self) -> Result<(), EngineError> {
        if self.shared.failed.load(Ordering::Acquire) {
            Err(EngineError::Failed)
        } else {
            Ok(())
        }
    }

    fn read(&self) -> RwLockReadGuard<'_, Inner> {
        self.inner.read().unwrap_or_else(|e| e.into_inner())
    }

    fn write(&self) -> RwLockWriteGuard<'_, Inner> {
        self.inner.write().unwrap_or_else(|e| e.into_inner())
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn spawn_log_thread(
    wal: Wal,
    shared: &Arc<Shared>,
    tx: watch::Sender<Durable>,
    delay: Duration,
) -> JoinHandle<()> {
    let shared = Arc::clone(shared);
    thread::Builder::new()
        .name("rkv-wal".into())
        .spawn(move || run_log_thread(wal, &shared, &tx, delay))
        .expect("spawn WAL thread")
}

/// The log thread: take everything pending, write it, fsync, publish. A plain
/// OS thread rather than an async task, because `write` and fsync block for
/// milliseconds, and blocking an async runtime thread would stall every
/// connection scheduled on it.
fn run_log_thread(mut wal: Wal, shared: &Shared, tx: &watch::Sender<Durable>, delay: Duration) {
    let file = wal.file();
    // Two buffers, swapped each round: writers fill one while we write the
    // other, and neither is reallocated in steady state.
    let mut batch = Vec::new();
    loop {
        let upto;
        {
            let mut pending = lock(&shared.pending);
            while pending.bytes.is_empty() && !shared.shutdown.load(Ordering::Acquire) {
                pending = shared.wake.wait(pending).unwrap_or_else(|e| e.into_inner());
            }
            if pending.bytes.is_empty() {
                return; // shutting down with nothing left to write
            }
            if !delay.is_zero() {
                // batch: let more records pile up (without holding the lock)
                drop(pending);
                thread::sleep(delay);
                pending = lock(&shared.pending);
            }
            std::mem::swap(&mut pending.bytes, &mut batch);
            upto = pending.last_seq;
        }

        let result = wal.append_encoded(&batch).and_then(|()| file.sync_data());
        batch.clear();
        if let Err(e) = result {
            error!(error = %e, "WAL write or fsync failed; disabling writes");
            shared.failed.store(true, Ordering::Release);
            tx.send_modify(|d| d.failed = true);
            return;
        }
        tx.send_replace(Durable {
            seq: upto,
            failed: false,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::TempDir;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    fn policies() -> [FsyncPolicy; 3] {
        [
            FsyncPolicy::Always,
            FsyncPolicy::Batch(Duration::from_millis(2)),
            FsyncPolicy::Never,
        ]
    }

    #[tokio::test]
    async fn writes_survive_reopen_under_every_policy() {
        for policy in policies() {
            let dir = TempDir::new("engine-reopen");
            {
                let (db, stats) = Engine::open(dir.path(), policy).unwrap();
                assert_eq!(stats.records, 0);
                let s1 = db.set(b("a"), b("1")).unwrap();
                let s2 = db.set(b("b"), b("2")).unwrap();
                let (n, s3) = db.del(&[b("a"), b("a"), b("zzz")]).unwrap();
                assert_eq!((s1, s2, n, s3), (1, 2, 1, Some(3)));
                db.set(b("b"), b("3")).unwrap();
                db.wait_durable(4).await.unwrap();
            }
            let (db, stats) = Engine::open(dir.path(), policy).unwrap();
            assert_eq!(stats.records, 4, "{policy:?}");
            assert_eq!(stats.last_seq, 4);
            assert_eq!(db.get(b"a"), None);
            assert_eq!(db.get(b"b"), Some(b("3")));
            assert_eq!(db.len(), 1);
            // Sequence numbers continue where the log left off.
            assert_eq!(db.set(b("c"), b("4")).unwrap(), 5);
        }
    }

    #[tokio::test]
    async fn del_of_missing_keys_logs_nothing() {
        let dir = TempDir::new("engine-del");
        let (db, _) = Engine::open(dir.path(), FsyncPolicy::Always).unwrap();
        assert_eq!(db.del(&[b("nope")]).unwrap(), (0, None));
        drop(db);
        let (_, stats) = Engine::open(dir.path(), FsyncPolicy::Always).unwrap();
        assert_eq!(stats.records, 0);
    }

    #[tokio::test]
    async fn invalid_key_is_rejected_before_logging() {
        let dir = TempDir::new("engine-badkey");
        let (db, _) = Engine::open(dir.path(), FsyncPolicy::Always).unwrap();
        assert!(matches!(
            db.set(Bytes::new(), b("v")),
            Err(EngineError::InvalidKey(_))
        ));
        assert_eq!(
            db.set(b("k"), b("v")).unwrap(),
            1,
            "no sequence number used"
        );
    }

    mod props {
        use super::*;
        use proptest::prelude::*;
        use std::collections::HashMap;

        const KEYS: [&str; 6] = ["k0", "k1", "k2", "k3", "k4", "k5"];

        #[derive(Debug, Clone)]
        enum TestOp {
            Set(usize, Vec<u8>),
            Del(usize),
        }

        fn arb_op() -> impl Strategy<Value = TestOp> {
            prop_oneof![
                3 => (0..KEYS.len(), proptest::collection::vec(any::<u8>(), 0..32))
                    .prop_map(|(k, v)| TestOp::Set(k, v)),
                1 => (0..KEYS.len()).prop_map(TestOp::Del),
            ]
        }

        type Model = HashMap<&'static str, Vec<u8>>;

        fn contents(db: &Engine) -> Model {
            KEYS.iter()
                .filter_map(|k| db.get(k.as_bytes()).map(|v| (*k, v.to_vec())))
                .collect()
        }

        /// Apply ops to the engine and to a plain HashMap model. Returns the
        /// model's state after every op (index 0 = empty).
        fn run(db: &Engine, ops: &[TestOp]) -> Vec<Model> {
            let mut model = Model::new();
            let mut history = vec![model.clone()];
            for op in ops {
                match op {
                    TestOp::Set(k, v) => {
                        db.set(b(KEYS[*k]), Bytes::copy_from_slice(v)).unwrap();
                        model.insert(KEYS[*k], v.clone());
                    }
                    TestOp::Del(k) => {
                        db.del(&[b(KEYS[*k])]).unwrap();
                        model.remove(KEYS[*k]);
                    }
                }
                history.push(model.clone());
            }
            history
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(200))]

            /// Replaying the WAL rebuilds exactly the state the engine had.
            #[test]
            fn replay_matches_memory(ops in proptest::collection::vec(arb_op(), 0..60)) {
                let dir = TempDir::new("prop-replay");
                let (db, _) = Engine::open(dir.path(), FsyncPolicy::Never).unwrap();
                let history = run(&db, &ops);
                prop_assert_eq!(contents(&db), history.last().unwrap().clone());
                drop(db);
                let (db, _) = Engine::open(dir.path(), FsyncPolicy::Never).unwrap();
                prop_assert_eq!(contents(&db), history.last().unwrap().clone());
            }

            /// Cutting the log at ANY byte (a crash mid-write) recovers the
            /// state after some prefix of the operations: never a state
            /// that didn't exist.
            #[test]
            fn any_cut_recovers_a_past_state(
                ops in proptest::collection::vec(arb_op(), 1..40),
                cut in any::<prop::sample::Index>(),
            ) {
                let dir = TempDir::new("prop-cut");
                let (db, _) = Engine::open(dir.path(), FsyncPolicy::Never).unwrap();
                let history = run(&db, &ops);
                drop(db);

                let path = dir.path().join(WAL_FILE);
                let len = std::fs::metadata(&path).unwrap().len() as usize;
                let at = crate::wal::MAGIC.len() + cut.index(len - crate::wal::MAGIC.len() + 1);
                std::fs::OpenOptions::new().write(true).open(&path).unwrap()
                    .set_len(at as u64).unwrap();

                let (db, _) = Engine::open(dir.path(), FsyncPolicy::Never).unwrap();
                let got = contents(&db);
                prop_assert!(history.contains(&got), "recovered {:?}, not a past state", got);
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_writers_all_become_durable() {
        for policy in policies() {
            let dir = TempDir::new("engine-concurrent");
            let (db, _) = Engine::open(dir.path(), policy).unwrap();
            let db = Arc::new(db);
            let tasks: Vec<_> = (0..8)
                .map(|t| {
                    let db = Arc::clone(&db);
                    tokio::spawn(async move {
                        for i in 0..50 {
                            let seq = db.set(b(&format!("{t}:{i}")), b("v")).unwrap();
                            db.wait_durable(seq).await.unwrap();
                        }
                    })
                })
                .collect();
            for t in tasks {
                t.await.unwrap();
            }
            assert_eq!(db.len(), 400);
            drop(db);
            let (db, stats) = Engine::open(dir.path(), policy).unwrap();
            assert_eq!((stats.records, db.len()), (400, 400), "{policy:?}");
        }
    }
}
