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
//! # Snapshots
//!
//! Once the log has grown enough, a background thread writes a snapshot and
//! deletes the log it replaces (`snapshot.rs` has the steps and the crash
//! argument). The engine lock is held only while copying a handle to each
//! entry, never during file I/O. Values are immutable `Bytes`, so a handle
//! keeps the old value alive even if the key is overwritten meanwhile.
//!
//! # Expiry
//!
//! An expired key is hidden from reads immediately, by comparing its expiry
//! with the clock. A background thread frees the memory: ten times a second
//! it checks 20 random keys that have an expiry, and goes again at once if
//! more than a quarter had expired (Redis's algorithm). Removals are not
//! logged. The log stores the absolute expiry time, so after a replay the
//! same keys are expired.
//!
//! # Failure
//!
//! If a WAL write or fsync ever fails, the engine refuses all further writes.
//! After a failed fsync the kernel may have dropped the dirty pages, so
//! retrying could report success for data that is gone (PostgreSQL's
//! "fsyncgate", 2018). The only safe recovery is a restart, which replays the
//! log from disk.

use std::collections::HashSet;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use tokio::sync::watch;
use tracing::{error, info, warn};

use crate::snapshot::{self, segment_path};
use crate::store::{MemStore, Store, validate_key};
use crate::wal::{self, Op, Record, Wal, WalError};

/// The single log file used before snapshots existed (M2).
const OLD_WAL_FILE: &str = "rkv.wal";

/// Expiry sampler settings; see the module docs.
const EXPIRY_INTERVAL: Duration = Duration::from_millis(100);
const EXPIRY_SAMPLE: usize = 20;
/// Longest one round of the sampler may keep going.
const EXPIRY_BUDGET: Duration = Duration::from_millis(25);

/// The current time as Unix milliseconds.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FsyncPolicy {
    Always,
    Batch(Duration),
    Never,
}

#[derive(Debug, Clone, Copy)]
pub struct Options {
    pub fsync: FsyncPolicy,
    /// Snapshot when the log since the last one is at least this many bytes
    /// and at least as big as that snapshot. The second condition keeps the
    /// extra writing in proportion: a 10 GB database isn't rewritten for
    /// every 64 MB of log. `None`: never snapshot automatically.
    pub snapshot_log_bytes: Option<u64>,
}

impl From<FsyncPolicy> for Options {
    fn from(fsync: FsyncPolicy) -> Options {
        Options {
            fsync,
            snapshot_log_bytes: Some(64 << 20),
        }
    }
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
    /// Keys loaded from the snapshot (0 if there was none).
    pub snapshot_keys: usize,
    /// Log records replayed on top of it.
    pub records: usize,
    pub discarded_bytes: usize,
    pub keys: usize,
    pub last_seq: u64,
    pub elapsed: Duration,
}

#[derive(Debug, Clone)]
pub struct SnapshotStats {
    pub seq: u64,
    pub keys: usize,
    pub bytes: u64,
    /// How long writers were blocked.
    pub lock_held: Duration,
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
    /// First sequence number of the current log segment.
    segment_start: u64,
    /// Bytes logged since the last snapshot.
    log_bytes: u64,
    /// Take a snapshot when `log_bytes` reaches this.
    snapshot_at: u64,
}

/// Encoded records waiting for the log thread.
struct Pending {
    bytes: Vec<u8>,
    last_seq: u64,
    /// Where to switch to a new segment: (offset in `bytes`, first sequence
    /// number of the new segment).
    rotations: Vec<(usize, u64)>,
}

/// State shared between writers and the background threads.
struct Shared {
    pending: Mutex<Pending>,
    /// Signalled when records are added to `pending`, or on shutdown.
    wake: Condvar,
    shutdown: AtomicBool,
    failed: AtomicBool,
    snapshot_wanted: AtomicBool,
}

pub struct Engine {
    core: Arc<Core>,
    durable: watch::Receiver<Durable>,
    log_thread: JoinSlot,
    snapshot_thread: JoinSlot,
    expiry_thread: JoinSlot,
}

type JoinSlot = Mutex<Option<JoinHandle<()>>>;

/// The part of the engine its background threads also need.
struct Core {
    dir: PathBuf,
    options: Options,
    inner: RwLock<Inner>,
    shared: Arc<Shared>,
    /// Held while taking a snapshot, so there is only ever one at a time.
    snapshotting: Mutex<()>,
    /// Locked for as long as the engine is open.
    _dir_lock: File,
}

impl Engine {
    /// Open the database in `dir`: load the newest snapshot, then replay the
    /// log written after it. Takes [`Options`], or just an [`FsyncPolicy`].
    pub fn open(
        dir: &Path,
        options: impl Into<Options>,
    ) -> Result<(Engine, RecoveryStats), WalError> {
        let options = options.into();
        let started = Instant::now();
        std::fs::create_dir_all(dir)?;
        let dir_lock = lock_dir(dir)?;
        let Recovery {
            store,
            wal,
            segment_start,
            log_bytes,
            snapshot_bytes,
            mut stats,
        } = recover(dir)?;
        let last_seq = stats.last_seq;

        let shared = Arc::new(Shared {
            pending: Mutex::new(Pending {
                bytes: Vec::new(),
                last_seq,
                rotations: Vec::new(),
            }),
            wake: Condvar::new(),
            shutdown: AtomicBool::new(false),
            failed: AtomicBool::new(false),
            snapshot_wanted: AtomicBool::new(false),
        });
        let (tx, rx) = watch::channel(Durable {
            seq: last_seq,
            failed: false,
        });
        let (sink, log_thread) = match options.fsync {
            FsyncPolicy::Never => (Sink::Inline(wal), None),
            FsyncPolicy::Always | FsyncPolicy::Batch(_) => {
                let delay = match options.fsync {
                    FsyncPolicy::Batch(delay) => delay,
                    _ => Duration::ZERO,
                };
                let (dir, shared) = (dir.to_path_buf(), Arc::clone(&shared));
                let thread = spawn("rkv-wal", move || {
                    run_log_thread(wal, &dir, &shared, &tx, delay);
                });
                (Sink::Buffered, Some(thread))
            }
        };

        let core = Arc::new(Core {
            dir: dir.to_path_buf(),
            options,
            inner: RwLock::new(Inner {
                store,
                sink,
                next_seq: last_seq + 1,
                segment_start,
                log_bytes,
                snapshot_at: options.snapshot_at(snapshot_bytes),
            }),
            shared,
            snapshotting: Mutex::new(()),
            _dir_lock: dir_lock,
        });
        let snapshot_thread = options.snapshot_log_bytes.map(|_| {
            let core = Arc::clone(&core);
            spawn("rkv-snapshot", move || core.run_snapshot_thread())
        });
        let expiry_thread = {
            let core = Arc::clone(&core);
            spawn("rkv-expiry", move || core.run_expiry_thread())
        };
        stats.elapsed = started.elapsed();
        let engine = Engine {
            core,
            durable: rx,
            log_thread: Mutex::new(log_thread),
            snapshot_thread: Mutex::new(snapshot_thread),
            expiry_thread: Mutex::new(Some(expiry_thread)),
        };
        Ok((engine, stats))
    }

    pub fn get(&self, key: &[u8]) -> Option<Bytes> {
        self.core.read().store.get(key, now_ms())
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        self.core.read().store.contains(key, now_ms())
    }

    /// When a key expires. `None`: no such key. `Some(None)`: never.
    pub fn expiry(&self, key: &[u8]) -> Option<Option<u64>> {
        self.core.read().store.expiry(key, now_ms())
    }

    /// Keys stored. Like Redis's DBSIZE, this includes expired keys that
    /// haven't been cleaned up yet.
    pub fn len(&self) -> usize {
        self.core.read().store.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Log and apply a SET, with an optional expiry (Unix milliseconds).
    /// Returns its sequence number; pass it to [`Engine::wait_durable`]
    /// before acknowledging.
    pub fn set(
        &self,
        key: Bytes,
        value: Bytes,
        expire_at: Option<u64>,
    ) -> Result<u64, EngineError> {
        validate_key(&key)?; // before logging: never log a write we'd reject
        self.check_failed()?;
        let mut inner = self.core.write();
        let seq = inner.next_seq;
        let op = Op::Set {
            key: key.clone(), // `Bytes` clone: a refcount bump, not a copy
            value: value.clone(),
            expire_at,
        };
        self.log(&mut inner, &[Record { seq, op }])?;
        inner
            .store
            .set(key, value, expire_at)
            .expect("key was validated above");
        Ok(seq)
    }

    /// Give a key a new expiry (Unix milliseconds). Returns the sequence
    /// number, or `None` if there is no such key. A time that has already
    /// passed deletes the key, as in Redis.
    pub fn expire(&self, key: &Bytes, at: u64) -> Result<Option<u64>, EngineError> {
        self.check_failed()?;
        let mut inner = self.core.write();
        let now = now_ms();
        if !inner.store.contains(key, now) {
            return Ok(None);
        }
        let seq = inner.next_seq;
        let key = key.clone();
        let op = if at <= now {
            Op::Del { key }
        } else {
            Op::Expire { key, at }
        };
        let record = [Record { seq, op }];
        self.log(&mut inner, &record)?;
        let [Record { op, .. }] = record;
        apply(&mut inner.store, op).expect("key exists, so it is valid");
        Ok(Some(seq))
    }

    /// Log and apply a DEL of several keys. Returns how many existed and, if
    /// anything was deleted, the last sequence number used. Only keys that
    /// exist are logged, so a DEL of missing keys writes nothing.
    pub fn del(&self, keys: &[Bytes]) -> Result<(usize, Option<u64>), EngineError> {
        self.check_failed()?;
        let mut inner = self.core.write();
        let now = now_ms();

        // A key named twice is deleted once, as in Redis.
        // (A plain loop, not `.filter()`: `filter` passes each item as
        // `&&Bytes`, and a borrow taken through that outer reference only
        // lives for one closure call, too short to keep in `seen`.)
        let mut seen: HashSet<&[u8]> = HashSet::new();
        let mut records = Vec::new();
        for key in keys {
            if inner.store.contains(key, now) && seen.insert(key) {
                records.push(Record {
                    seq: inner.next_seq + records.len() as u64,
                    op: Op::Del { key: key.clone() },
                });
            }
        }
        let Some(last) = records.last().map(|r| r.seq) else {
            return Ok((0, None));
        };
        self.log(&mut inner, &records)?;
        let n = records.len();
        for record in records {
            apply(&mut inner.store, record.op).expect("DEL cannot fail");
        }
        Ok((n, Some(last)))
    }

    /// Take a snapshot now and delete the log it replaces. Blocks until the
    /// snapshot is on disk. Returns `None` if nothing was written since the
    /// last one.
    pub fn snapshot(&self) -> std::io::Result<Option<SnapshotStats>> {
        self.core.snapshot()
    }

    /// Wait until every write up to and including `seq` is as durable as the
    /// policy promises. Async, so a connection waiting here doesn't block a
    /// runtime thread.
    pub async fn wait_durable(&self, seq: u64) -> Result<(), EngineError> {
        if self.core.options.fsync == FsyncPolicy::Never {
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

    /// Stop the background threads. The log thread first writes and syncs
    /// everything pending; a snapshot in progress is abandoned. Called on
    /// clean shutdown; also runs on drop.
    pub fn shutdown(&self) {
        let shared = &self.core.shared;
        {
            // Set the flag under the mutex the log thread waits with.
            // Otherwise it could check the flag, miss this change, and then
            // sleep through the notification.
            let _pending = lock(&shared.pending);
            shared.shutdown.store(true, Ordering::Release);
        }
        shared.wake.notify_all();
        for slot in [&self.snapshot_thread, &self.expiry_thread, &self.log_thread] {
            if let Some(handle) = lock(slot).take() {
                handle.thread().unpark();
                let _ = handle.join();
            }
        }
        if let Sink::Inline(wal) = &self.core.read().sink {
            // Best effort: nobody was promised durability, but a clean
            // shutdown shouldn't leave data only in the page cache.
            let _ = wal.file().sync_data();
        }
    }

    /// Log records (already in sequence order) and use up their sequence
    /// numbers. Called with the engine write lock held, which is what keeps
    /// the log in order.
    fn log(&self, inner: &mut Inner, records: &[Record]) -> Result<(), EngineError> {
        let shared = &self.core.shared;
        inner.log_bytes += match &mut inner.sink {
            Sink::Inline(wal) => {
                for r in records {
                    wal.push(r);
                }
                wal.flush().map_err(|e| {
                    error!(error = %e, "WAL write failed; disabling writes");
                    shared.failed.store(true, Ordering::Release);
                    EngineError::Failed
                })?
            }
            Sink::Buffered => {
                let mut pending = lock(&shared.pending);
                let before = pending.bytes.len();
                for r in records {
                    r.encode(&mut pending.bytes);
                }
                pending.last_seq = records.last().map_or(pending.last_seq, |r| r.seq);
                let added = pending.bytes.len() - before;
                drop(pending);
                shared.wake.notify_one();
                added as u64
            }
        };
        inner.next_seq += records.len() as u64;

        if inner.log_bytes >= inner.snapshot_at
            && !shared.snapshot_wanted.swap(true, Ordering::AcqRel)
            && let Some(thread) = &*lock(&self.snapshot_thread)
        {
            thread.thread().unpark();
        }
        Ok(())
    }

    fn check_failed(&self) -> Result<(), EngineError> {
        if self.core.shared.failed.load(Ordering::Acquire) {
            Err(EngineError::Failed)
        } else {
            Ok(())
        }
    }
}

impl Options {
    fn snapshot_at(&self, last_snapshot_bytes: u64) -> u64 {
        self.snapshot_log_bytes
            .map_or(u64::MAX, |min| min.max(last_snapshot_bytes))
    }
}

impl Core {
    fn read(&self) -> RwLockReadGuard<'_, Inner> {
        self.inner.read().unwrap_or_else(|e| e.into_inner())
    }

    fn write(&self) -> RwLockWriteGuard<'_, Inner> {
        self.inner.write().unwrap_or_else(|e| e.into_inner())
    }

    fn stopping(&self) -> bool {
        self.shared.shutdown.load(Ordering::Acquire)
    }

    fn snapshot(&self) -> std::io::Result<Option<SnapshotStats>> {
        let _one_at_a_time = lock(&self.snapshotting);
        let started = Instant::now();
        let mut inner = self.write();
        let locked = Instant::now();
        let first = inner.next_seq;
        if inner.segment_start == first {
            return Ok(None);
        }
        self.start_segment(&mut inner, first)?;
        inner.segment_start = first;
        inner.log_bytes = 0;

        // From here on only reading: let other readers back in.
        let inner = RwLockWriteGuard::downgrade(inner);
        let now = now_ms();
        let mut entries = Vec::with_capacity(inner.store.len());
        entries.extend(
            inner
                .store
                .iter()
                .filter(|(_, _, at)| at.is_none_or(|at| now < at))
                .map(|(k, v, at)| (k.clone(), v.clone(), at)),
        );
        drop(inner);
        let lock_held = locked.elapsed();

        let seq = first - 1;
        let bytes = snapshot::write(&self.dir, seq, &entries, || self.stopping())?;
        snapshot::remove_obsolete(&self.dir, seq)?;
        self.write().snapshot_at = self.options.snapshot_at(bytes);
        Ok(Some(SnapshotStats {
            seq,
            keys: entries.len(),
            bytes,
            lock_held,
            elapsed: started.elapsed(),
        }))
    }

    /// Send every record from `first` onwards to a new log segment.
    fn start_segment(&self, inner: &mut Inner, first: u64) -> std::io::Result<()> {
        match &mut inner.sink {
            Sink::Inline(wal) => {
                // Not fsynced: `never` promises nothing about power loss.
                *wal = Wal::create(&segment_path(&self.dir, first), false).inspect_err(|_| {
                    // The file may exist now, so carrying on in the old
                    // segment would leave a log we'd refuse to replay.
                    self.shared.failed.store(true, Ordering::Release);
                })?;
            }
            Sink::Buffered => {
                // Only mark the spot; the log thread makes the switch.
                let mut pending = lock(&self.shared.pending);
                let at = pending.bytes.len();
                pending.rotations.push((at, first));
                drop(pending);
                self.shared.wake.notify_one();
            }
        }
        Ok(())
    }

    fn run_snapshot_thread(&self) {
        while !self.stopping() {
            if !self.shared.snapshot_wanted.swap(false, Ordering::AcqRel) {
                // An `unpark` that came just before this makes `park` return
                // at once, so a request can't be missed.
                thread::park();
                continue;
            }
            match self.snapshot() {
                Ok(Some(s)) => info!(
                    keys = s.keys,
                    bytes = s.bytes,
                    lock_held_ms = s.lock_held.as_secs_f64() * 1000.0,
                    elapsed_ms = s.elapsed.as_secs_f64() * 1000.0,
                    "snapshot written"
                ),
                Ok(None) => {}
                // Nothing is lost: the old snapshot and the whole log are
                // still there. The next try comes after more log.
                Err(e) => warn!(error = %e, "snapshot failed; keeping the log"),
            }
        }
    }

    fn run_expiry_thread(&self) {
        while !self.stopping() {
            let started = Instant::now();
            // Short lock holds: at most 20 keys at a time.
            while self.read().store.has_ttl_keys() && started.elapsed() < EXPIRY_BUDGET {
                let mut inner = self.write();
                let (looked, expired) = inner.store.sample_expired(now_ms(), EXPIRY_SAMPLE);
                for key in &expired {
                    inner.store.del(key);
                }
                if expired.len() * 4 <= looked {
                    break;
                }
            }
            thread::park_timeout(EXPIRY_INTERVAL);
        }
    }
}

struct Recovery {
    store: MemStore,
    wal: Wal,
    segment_start: u64,
    log_bytes: u64,
    snapshot_bytes: u64,
    stats: RecoveryStats,
}

/// Rebuild the state from the files in `dir`.
fn recover(dir: &Path) -> Result<Recovery, WalError> {
    let old_wal = dir.join(OLD_WAL_FILE);
    if old_wal.exists() {
        std::fs::rename(&old_wal, segment_path(dir, 1))?;
    }
    for tmp in snapshot::list(dir)?.temps {
        std::fs::remove_file(tmp)?; // a crash interrupted this snapshot
    }
    let (mut store, mut last_seq, snapshot_bytes) = match snapshot::list(dir)?.snapshots.last() {
        Some(&seq) => {
            let (store, bytes) = snapshot::load(dir, seq)?;
            // A crash may have come before these were deleted.
            snapshot::remove_obsolete(dir, seq)?;
            (store, seq, bytes)
        }
        None => (MemStore::new(), 0, 0),
    };
    let snapshot_keys = store.len();

    let mut segments = snapshot::list(dir)?.segments;
    if segments.is_empty() {
        // New database, or a crash between a snapshot and its new segment.
        segments.push(last_seq + 1);
    }
    let segment_start = *segments.last().expect("not empty");
    let (mut records, mut discarded_bytes, mut log_bytes) = (0, 0, 0);
    let mut live = None;
    for first in segments {
        let path = segment_path(dir, first);
        if first != last_seq + 1 {
            return Err(WalError::Corrupt {
                file: path,
                offset: 0,
                reason: "the log records before this file are missing",
            });
        }
        let recovered = if first == segment_start {
            let (wal, recovered) = Wal::open(&path, first)?;
            live = Some(wal);
            recovered
        } else {
            wal::read_closed(&path, first)?
        };
        records += recovered.records.len();
        discarded_bytes += recovered.discarded;
        log_bytes += recovered.valid_len as u64;
        for record in recovered.records {
            last_seq = record.seq;
            // Only valid keys are ever logged, so this cannot fail unless
            // the file was produced by something else.
            apply(&mut store, record.op).map_err(|_| WalError::Corrupt {
                file: path.clone(),
                offset: 0,
                reason: "record holds an invalid key",
            })?;
        }
    }
    // Expired keys are left for the sampler. They can't be dropped while
    // loading, because a later log record may extend their life.
    Ok(Recovery {
        stats: RecoveryStats {
            snapshot_keys,
            records,
            discarded_bytes,
            keys: store.len(),
            last_seq,
            elapsed: Duration::ZERO, // set by the caller
        },
        store,
        wal: live.expect("the last segment was opened"),
        segment_start,
        log_bytes,
        snapshot_bytes,
    })
}

/// Apply one logged change to the store.
fn apply(store: &mut MemStore, op: Op) -> crate::Result<()> {
    match op {
        Op::Set {
            key,
            value,
            expire_at,
        } => store.set(key, value, expire_at)?,
        Op::Del { key } => {
            store.del(&key);
        }
        Op::Expire { key, at } => {
            store.expire(&key, at);
        }
    }
    Ok(())
}

/// Make sure no other process uses this directory: two of them would delete
/// each other's log. The OS drops the lock when the process ends, however it
/// ends, so a crash never leaves it stuck.
fn lock_dir(dir: &Path) -> Result<File, WalError> {
    let file = File::create(dir.join("LOCK"))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => Err(WalError::Locked(dir.to_path_buf())),
        Err(std::fs::TryLockError::Error(e)) => Err(e.into()),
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

fn spawn(name: &str, f: impl FnOnce() + Send + 'static) -> JoinHandle<()> {
    thread::Builder::new()
        .name(name.into())
        .spawn(f)
        .expect("spawn background thread")
}

/// The log thread: take everything pending, write it, fsync, publish. A plain
/// OS thread rather than an async task, because `write` and fsync block for
/// milliseconds, and blocking an async runtime thread would stall every
/// connection scheduled on it.
fn run_log_thread(
    mut wal: Wal,
    dir: &Path,
    shared: &Shared,
    tx: &watch::Sender<Durable>,
    delay: Duration,
) {
    // Two buffers, swapped each round: writers fill one while we write the
    // other, and neither is reallocated in steady state.
    let mut batch = Vec::new();
    loop {
        let (upto, rotations);
        {
            let mut pending = lock(&shared.pending);
            while pending.is_empty() && !shared.shutdown.load(Ordering::Acquire) {
                pending = shared.wake.wait(pending).unwrap_or_else(|e| e.into_inner());
            }
            if pending.is_empty() {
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
            rotations = std::mem::take(&mut pending.rotations);
        }

        let result = write_batch(&mut wal, dir, &batch, &rotations);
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

impl Pending {
    fn is_empty(&self) -> bool {
        self.bytes.is_empty() && self.rotations.is_empty()
    }
}

/// Write and fsync a batch, switching segments where asked. Each segment is
/// synced before the next one is created, so a segment that has a successor
/// is always complete.
fn write_batch(
    wal: &mut Wal,
    dir: &Path,
    batch: &[u8],
    rotations: &[(usize, u64)],
) -> std::io::Result<()> {
    let mut start = 0;
    for &(end, first) in rotations {
        wal.append_encoded(&batch[start..end])?;
        wal.file().sync_data()?;
        *wal = Wal::create(&segment_path(dir, first), true)?;
        start = end;
    }
    if start < batch.len() {
        wal.append_encoded(&batch[start..])?;
        wal.file().sync_data()?;
    }
    Ok(())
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
                let s1 = db.set(b("a"), b("1"), None).unwrap();
                let s2 = db.set(b("b"), b("2"), None).unwrap();
                let (n, s3) = db.del(&[b("a"), b("a"), b("zzz")]).unwrap();
                assert_eq!((s1, s2, n, s3), (1, 2, 1, Some(3)));
                db.set(b("b"), b("3"), None).unwrap();
                db.wait_durable(4).await.unwrap();
            }
            let (db, stats) = Engine::open(dir.path(), policy).unwrap();
            assert_eq!(stats.records, 4, "{policy:?}");
            assert_eq!(stats.last_seq, 4);
            assert_eq!(db.get(b"a"), None);
            assert_eq!(db.get(b"b"), Some(b("3")));
            assert_eq!(db.len(), 1);
            // Sequence numbers continue where the log left off.
            assert_eq!(db.set(b("c"), b("4"), None).unwrap(), 5);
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
            db.set(Bytes::new(), b("v"), None),
            Err(EngineError::InvalidKey(_))
        ));
        assert_eq!(
            db.set(b("k"), b("v"), None).unwrap(),
            1,
            "no sequence number used"
        );
    }

    /// Automatic snapshots off, so tests take them exactly where they want.
    fn manual(fsync: FsyncPolicy) -> Options {
        Options {
            fsync,
            snapshot_log_bytes: None,
        }
    }

    fn names(dir: &TempDir) -> Vec<String> {
        let mut names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n != "LOCK")
            .collect();
        names.sort();
        names
    }

    #[tokio::test]
    async fn snapshot_replaces_the_log() {
        for policy in policies() {
            let dir = TempDir::new("engine-snap");
            let (db, _) = Engine::open(dir.path(), manual(policy)).unwrap();
            db.set(b("a"), b("1"), None).unwrap();
            db.set(b("a"), b("2"), None).unwrap();
            db.set(b("gone"), b("x"), None).unwrap();
            db.del(&[b("gone")]).unwrap();
            let snap = db.snapshot().unwrap().unwrap();
            assert_eq!((snap.seq, snap.keys), (4, 1));
            assert!(db.snapshot().unwrap().is_none(), "nothing new");
            let seq = db.set(b("b"), b("3"), None).unwrap();
            db.wait_durable(seq).await.unwrap();
            drop(db);
            assert_eq!(
                names(&dir),
                [
                    "snapshot-00000000000000000004.snap",
                    "wal-00000000000000000005.log"
                ],
                "{policy:?}"
            );

            let (db, stats) = Engine::open(dir.path(), manual(policy)).unwrap();
            assert_eq!((stats.snapshot_keys, stats.records), (1, 1));
            assert_eq!(db.get(b"a"), Some(b("2")));
            assert_eq!(db.get(b"b"), Some(b("3")));
            assert_eq!(db.set(b("c"), b("4"), None).unwrap(), 6);
        }
    }

    #[test]
    fn snapshots_start_by_themselves() {
        let dir = TempDir::new("engine-autosnap");
        let options = Options {
            fsync: FsyncPolicy::Never,
            snapshot_log_bytes: Some(1000),
        };
        let (db, _) = Engine::open(dir.path(), options).unwrap();
        let started = Instant::now();
        while snapshot::list(dir.path()).unwrap().snapshots.is_empty() {
            db.set(b("k"), b("v"), None).unwrap();
            assert!(started.elapsed() < Duration::from_secs(10));
        }
    }

    #[test]
    fn missing_log_is_refused() {
        let dir = TempDir::new("engine-gap");
        let (db, _) = Engine::open(dir.path(), manual(FsyncPolicy::Never)).unwrap();
        db.set(b("a"), b("1"), None).unwrap();
        db.snapshot().unwrap().unwrap();
        db.set(b("b"), b("2"), None).unwrap();
        drop(db);
        std::fs::remove_file(snapshot::snapshot_path(dir.path(), 1)).unwrap();
        assert!(matches!(
            Engine::open(dir.path(), FsyncPolicy::Never),
            Err(WalError::Corrupt { .. })
        ));
    }

    #[test]
    fn opens_a_data_dir_from_before_snapshots() {
        let dir = TempDir::new("engine-old");
        let (db, _) = Engine::open(dir.path(), FsyncPolicy::Never).unwrap();
        db.set(b("a"), b("1"), None).unwrap();
        drop(db);
        std::fs::rename(segment_path(dir.path(), 1), dir.path().join(OLD_WAL_FILE)).unwrap();
        let (db, _) = Engine::open(dir.path(), FsyncPolicy::Never).unwrap();
        assert_eq!(db.get(b"a"), Some(b("1")));
    }

    #[test]
    fn data_dir_has_one_owner() {
        let dir = TempDir::new("engine-lock");
        let (db, _) = Engine::open(dir.path(), FsyncPolicy::Never).unwrap();
        assert!(matches!(
            Engine::open(dir.path(), FsyncPolicy::Never),
            Err(WalError::Locked(_))
        ));
        drop(db);
        Engine::open(dir.path(), FsyncPolicy::Never).unwrap();
    }

    #[test]
    fn expiry_hides_then_frees_and_survives_restart() {
        let dir = TempDir::new("engine-ttl");
        let (db, _) = Engine::open(dir.path(), manual(FsyncPolicy::Never)).unwrap();
        let (soon, far) = (now_ms() + 2000, now_ms() + 1_000_000);
        for i in 0..500 {
            db.set(b(&format!("k{i}")), b("v"), Some(soon)).unwrap();
        }
        db.set(b("extended"), b("v"), Some(soon)).unwrap();
        db.set(b("far"), b("v"), Some(far)).unwrap();
        db.set(b("dead"), b("v"), None).unwrap();
        assert!(db.get(b"k0").is_some());
        db.snapshot().unwrap().unwrap();
        // Logged after a snapshot that still has the short expiry.
        assert!(db.expire(&b("extended"), far).unwrap().is_some());
        assert!(db.expire(&b("dead"), 1).unwrap().is_some());
        assert!(db.expire(&b("nope"), far).unwrap().is_none());

        while now_ms() < soon {
            thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(db.get(b"k0"), None, "hidden at once");
        let started = Instant::now();
        while db.len() > 2 {
            thread::sleep(Duration::from_millis(5));
            assert!(started.elapsed() < Duration::from_secs(10), "never freed");
        }
        drop(db);

        let (db, _) = Engine::open(dir.path(), manual(FsyncPolicy::Never)).unwrap();
        assert_eq!(db.get(b"k0"), None);
        assert_eq!(db.get(b"dead"), None);
        assert_eq!(db.expiry(b"extended"), Some(Some(far)));
        assert_eq!(db.expiry(b"far"), Some(Some(far)));
    }

    mod props {
        use super::*;
        use proptest::prelude::*;
        use std::collections::HashMap;

        const KEYS: [&str; 6] = ["k0", "k1", "k2", "k3", "k4", "k5"];

        #[derive(Debug, Clone)]
        enum TestOp {
            Set(usize, Vec<u8>, Option<u64>),
            Del(usize),
            Expire(usize, u64),
            Snapshot,
        }

        /// Far enough ahead that nothing expires during the test.
        const FAR: u64 = 1 << 50;

        fn arb_op() -> impl Strategy<Value = TestOp> {
            prop_oneof![
                6 => (
                    0..KEYS.len(),
                    proptest::collection::vec(any::<u8>(), 0..32),
                    proptest::option::of(FAR..FAR + 100),
                )
                    .prop_map(|(k, v, at)| TestOp::Set(k, v, at)),
                2 => (0..KEYS.len()).prop_map(TestOp::Del),
                2 => (0..KEYS.len(), FAR..FAR + 100).prop_map(|(k, at)| TestOp::Expire(k, at)),
                1 => Just(TestOp::Snapshot),
            ]
        }

        type Model = HashMap<&'static str, (Vec<u8>, Option<u64>)>;

        fn contents(db: &Engine) -> Model {
            KEYS.iter()
                .filter_map(|k| {
                    let value = db.get(k.as_bytes())?.to_vec();
                    Some((*k, (value, db.expiry(k.as_bytes())?)))
                })
                .collect()
        }

        /// Apply ops to the engine and to a plain HashMap model. Returns the
        /// model's state after every op (index 0 = empty).
        fn run(db: &Engine, ops: &[TestOp]) -> Vec<Model> {
            let mut model = Model::new();
            let mut history = vec![model.clone()];
            for op in ops {
                match op {
                    TestOp::Set(k, v, at) => {
                        db.set(b(KEYS[*k]), Bytes::copy_from_slice(v), *at).unwrap();
                        model.insert(KEYS[*k], (v.clone(), *at));
                    }
                    TestOp::Expire(k, at) => {
                        let found = db.expire(&b(KEYS[*k]), *at).unwrap().is_some();
                        let entry = model.get_mut(KEYS[*k]);
                        assert_eq!(found, entry.is_some());
                        if let Some((_, expiry)) = entry {
                            *expiry = Some(*at);
                        }
                    }
                    TestOp::Snapshot => {
                        db.snapshot().unwrap();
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

                let live = *snapshot::list(dir.path()).unwrap().segments.last().unwrap();
                let path = segment_path(dir.path(), live);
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
                            let seq = db.set(b(&format!("{t}:{i}")), b("v"), None).unwrap();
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
