//! The engine: the in-memory store plus the write-ahead log (WAL), so that
//! writes survive a crash. `wal.rs` explains the log and fsync.
//!
//! # Write path
//!
//! Keys are split over shards: separate maps, each behind its own lock. A hash
//! of the key decides which one it belongs to. The log has a separate lock.
//!
//! 1. Lock the key's shard for writing.
//! 2. Lock the log, take the next sequence number, add the record to the log's
//!    buffer in memory, unlock the log. (Who writes the buffer to the file
//!    depends on the policy, below.)
//! 3. Apply the change to the shard's map.
//! 4. Unlock the shard and return the sequence number.
//! 5. The caller awaits [`Engine::wait_durable`] for that number before it
//!    acknowledges the write (tells the client it succeeded).
//!
//! The shard stays locked from 1 to 4, so changes to one key are logged in the
//! order they are applied, and replaying the log rebuilds the maps exactly.
//!
//! Locks are always taken in the same order: shards by index, then the log.
//! That rules out deadlock: two threads each waiting for a lock the other has.
//!
//! # fsync policies and group commit
//!
//! - `always`: no write is acknowledged until an fsync that covers it has
//!   finished. Concurrent writes share one fsync ("group commit", as in
//!   PostgreSQL and MySQL) while each still waits for durability.
//! - `batch`: like `always`, but the log thread sleeps for the interval
//!   before each write+fsync, to collect more records per fsync. Same
//!   durability, fewer fsyncs, up to one interval of extra waiting.
//! - `never`: acknowledge once the record is written to the OS. It survives a
//!   process crash (`kill -9`) but not a power loss or the OS crashing.
//!
//! ## Why a log thread does the file I/O for `always` and `batch`
//!
//! The first version wrote each record to the file under the engine lock and
//! left only the fsync to a background thread. Benchmarks showed group commit
//! barely working, and a small test program found why: on macOS a `write()` to
//! a file stalls while another thread fsyncs it (p50, the median, went from
//! tens of µs to hundreds; p99, which 1 in 100 writes exceeds, was about 3 ms;
//! `cargo run -p rkv-bench --bin write-during-fsync`). A writer stuck there
//! held the engine lock, so every other connection, readers included, queued
//! behind the disk.
//!
//! So for `always` and `batch`, a writer under the lock only appends the
//! encoded record to an in-memory buffer. A dedicated log thread
//! takes the whole buffer, writes it with one `write()`, fsyncs, and
//! publishes "durable up to seq N". The lock is never held across disk I/O,
//! and each fsync covers everything that piled up while the last one ran.
//!
//! `never` has no log thread, since a thread switch would only add latency.
//! Instead, a connection that is about to reply writes out the buffer itself
//! (`write_to_os`). That is one `write` per batch of requests, shared by
//! everyone waiting. The M3 version made one `write` per SET while holding
//! the lock, and measuring showed that call, not the map, was what limited
//! pipelined writes, where a client sends many commands without waiting for
//! each reply (RESULTS.md, M4).
//!
//! # Snapshots
//!
//! Once the log has grown enough, a background thread writes a snapshot and
//! deletes the log it replaces (`snapshot.rs` has the steps, and why a crash at
//! any point is safe). Each shard is locked only while a handle to each of its
//! entries is copied, never during file I/O. Values are immutable `Bytes`, so a
//! handle keeps the old value alive even if the key is overwritten meanwhile.
//!
//! # Expiry
//!
//! An expired key is hidden from reads immediately, by comparing its expiry
//! with the clock. A background thread frees the memory: ten times a second
//! it checks 20 random keys that have an expiry, and goes again at once if
//! more than a quarter had expired (Redis's algorithm). It logs these removals
//! as DELs, so followers free the same keys. Followers don't remove keys by
//! themselves: a leader may extend a key's life just before it expires, and a
//! follower that had already dropped the key would lose it for good.
//!
//! # Followers
//!
//! With [`Options::follower`], clients can't write. Changes come from the
//! leader through [`Engine::replicate`], keep the leader's sequence numbers,
//! and go into this server's own log, so a follower recovers from a crash just
//! like a leader and then asks for what it missed. If it can't continue from
//! there, [`Engine::install_snapshot`] replaces everything it has.
//!
//! # Failure
//!
//! If a WAL write or fsync ever fails, the engine refuses all further writes.
//! After a failed fsync the OS may have thrown away the data it couldn't write,
//! so retrying could report success for data that is gone (PostgreSQL hit this
//! in 2018, known as "fsyncgate"). The only safe recovery is a restart, which
//! replays the log from disk.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{
    Arc, Condvar, Mutex, MutexGuard, OnceLock, RwLock, RwLockReadGuard, RwLockWriteGuard,
};
use std::thread::{self, JoinHandle, Thread};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use tokio::sync::watch;
use tracing::{error, info, warn};

use crate::replication::{self, LogReader, Source};
use crate::snapshot::{self, segment_path, snapshot_path};
use crate::store::{MemStore, Store, shard_of, validate_key};
use crate::wal::{self, Op, Record, Wal, WalError};

/// The single log file used before snapshots existed (M2).
const OLD_WAL_FILE: &str = "rkv.wal";

/// How often to look for expired keys, and how many random keys to check at a
/// time; see the module docs.
const EXPIRY_INTERVAL: Duration = Duration::from_millis(100);
const EXPIRY_SAMPLE: usize = 20;
/// Longest one round of that may keep going.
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
    /// Number of independently locked maps. 1 means a single lock.
    pub shards: usize,
    /// Refuse writes from clients; only accept them from a leader.
    pub follower: bool,
}

/// See the M4 measurements in RESULTS.md.
pub const DEFAULT_SHARDS: usize = 64;

impl From<FsyncPolicy> for Options {
    fn from(fsync: FsyncPolicy) -> Options {
        Options {
            fsync,
            snapshot_log_bytes: Some(64 << 20),
            shards: DEFAULT_SHARDS,
            follower: false,
        }
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum EngineError {
    #[error(transparent)]
    InvalidKey(#[from] crate::Error),
    #[error("writes are off because the log could not be written to disk; restart the server")]
    Failed,
    #[error("this server is a follower; write to its leader")]
    ReadOnly,
    #[error("expected write number {expected} from the leader, got {got}")]
    OutOfOrder { expected: u64, got: u64 },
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
    /// The longest that any one shard was locked.
    pub longest_pause: Duration,
    pub elapsed: Duration,
}

/// What has been written to the log files, as durably as the policy promises.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Durable {
    seq: u64,
    /// How many segment switches have been made.
    switches: u64,
    failed: bool,
}

/// One map and its lock. Aligned so that two shards never share a cache line,
/// the block of memory that cores pass between them (128 bytes on Apple chips):
/// otherwise cores using different shards would still slow each other down.
#[repr(align(128))]
struct Shard(RwLock<MemStore>);

/// Everything the log lock protects.
struct Log {
    next_seq: u64,
    /// Encoded records not yet written to the file.
    pending: Vec<u8>,
    /// Where to switch to a new segment: (offset in `pending`, first sequence
    /// number of the new segment).
    rotations: Vec<(usize, u64)>,
    /// How many segment switches have been asked for since opening.
    switches: u64,
    /// First sequence number of the current log segment.
    segment_start: u64,
    /// Bytes logged since the last snapshot.
    bytes: u64,
    /// Take a snapshot when `bytes` reaches this.
    snapshot_at: u64,
}

pub struct Engine {
    core: Arc<Core>,
    log_thread: JoinSlot,
    snapshot_thread: JoinSlot,
    expiry_thread: JoinSlot,
}

type JoinSlot = Mutex<Option<JoinHandle<()>>>;

/// `never` only: the log file, written by whichever connection needs it.
/// (With the other policies the log thread owns the file.)
struct OsWriter {
    wal: Wal,
    /// Swapped with `Log::pending`, so neither is reallocated.
    batch: Vec<u8>,
}

/// The part of the engine its background threads also need.
struct Core {
    dir: PathBuf,
    options: Options,
    shards: Box<[Shard]>,
    log: Mutex<Log>,
    /// Signalled when there is something new in `log`, or on shutdown.
    wake: Condvar,
    durable: watch::Sender<Durable>,
    /// Always locked before `log`, never while holding it.
    os_writer: Option<Mutex<OsWriter>>,
    /// `never` only: every write up to this one has reached the OS.
    written: AtomicU64,
    shutdown: AtomicBool,
    failed: AtomicBool,
    snapshot_wanted: AtomicBool,
    /// Set once the snapshot thread runs, so writers can wake it.
    snapshotter: OnceLock<Thread>,
    /// See `replication.rs`. `None`: a follower that has never synced.
    history: Mutex<Option<String>>,
    /// Follower: the full copy is finished once this write is on disk.
    copying_until: Mutex<Option<u64>>,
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
        if replication::is_half_copied(dir) {
            if !options.follower {
                return Err(WalError::HalfCopied(dir.to_path_buf()));
            }
            // Start empty, and get a full copy again.
            replication::wipe(dir)?;
            replication::end_copy(dir)?;
        }
        let Recovery {
            stores,
            wal,
            segment_start,
            log_bytes,
            snapshot_bytes,
            mut stats,
        } = recover(dir, options.shards.max(1))?;

        let persist = options.fsync != FsyncPolicy::Never;
        let history = replication::open_history(dir, options.follower, persist)?;

        let (os_writer, log_thread_wal) = match options.fsync {
            FsyncPolicy::Never => {
                let batch = Vec::new();
                (Some(Mutex::new(OsWriter { wal, batch })), None)
            }
            _ => (None, Some(wal)),
        };
        let core = Arc::new(Core {
            dir: dir.to_path_buf(),
            options,
            shards: stores.into_iter().map(|s| Shard(RwLock::new(s))).collect(),
            log: Mutex::new(Log {
                next_seq: stats.last_seq + 1,
                pending: Vec::new(),
                rotations: Vec::new(),
                switches: 0,
                segment_start,
                bytes: log_bytes,
                snapshot_at: options.snapshot_at(snapshot_bytes),
            }),
            wake: Condvar::new(),
            durable: watch::Sender::new(Durable {
                seq: stats.last_seq,
                switches: 0,
                failed: false,
            }),
            os_writer,
            written: AtomicU64::new(stats.last_seq),
            shutdown: AtomicBool::new(false),
            failed: AtomicBool::new(false),
            snapshot_wanted: AtomicBool::new(false),
            snapshotter: OnceLock::new(),
            history: Mutex::new(history),
            copying_until: Mutex::new(None),
            snapshotting: Mutex::new(()),
            _dir_lock: dir_lock,
        });
        let start = |name, run: fn(&Core)| {
            let core = Arc::clone(&core);
            spawn(name, move || run(&core))
        };
        let log_thread = log_thread_wal.map(|wal| {
            let core = Arc::clone(&core);
            spawn("rkv-wal", move || core.run_log_thread(wal))
        });
        let snapshot_thread = options
            .snapshot_log_bytes
            .map(|_| start("rkv-snapshot", Core::run_snapshot_thread));
        let expiry_thread =
            (!options.follower).then(|| start("rkv-expiry", Core::run_expiry_thread));
        stats.elapsed = started.elapsed();
        let engine = Engine {
            log_thread: Mutex::new(log_thread),
            snapshot_thread: Mutex::new(snapshot_thread),
            expiry_thread: Mutex::new(expiry_thread),
            core,
        };
        Ok((engine, stats))
    }

    pub fn get(&self, key: &[u8]) -> Option<Bytes> {
        self.core.read(self.core.index(key)).get(key, now_ms())
    }

    pub fn contains(&self, key: &[u8]) -> bool {
        self.core.read(self.core.index(key)).contains(key, now_ms())
    }

    /// When a key expires. `None`: no such key. `Some(None)`: never.
    pub fn expiry(&self, key: &[u8]) -> Option<Option<u64>> {
        self.core.read(self.core.index(key)).expiry(key, now_ms())
    }

    /// Keys stored. Like Redis's DBSIZE, this includes expired keys that
    /// haven't been cleaned up yet. Shards are counted one after another, so
    /// with writes going on this is not one exact moment.
    pub fn len(&self) -> usize {
        (0..self.core.shards.len())
            .map(|i| self.core.read(i).len())
            .sum()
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
        self.check_writable()?;
        let mut store = self.core.write(self.core.index(&key));
        let op = Op::Set {
            key,
            value,
            expire_at,
        };
        let seq = self.core.append(&[&op]);
        apply(&mut store, op).expect("key was validated above");
        Ok(seq)
    }

    /// Give a key a new expiry (Unix milliseconds). Returns the sequence
    /// number, or `None` if there is no such key. A time that has already
    /// passed deletes the key, as in Redis.
    pub fn expire(&self, key: &Bytes, at: u64) -> Result<Option<u64>, EngineError> {
        self.check_writable()?;
        let mut store = self.core.write(self.core.index(key));
        let now = now_ms();
        if !store.contains(key, now) {
            return Ok(None);
        }
        let key = key.clone();
        let op = if at <= now {
            Op::Del { key }
        } else {
            Op::Expire { key, at }
        };
        let seq = self.core.append(&[&op]);
        apply(&mut store, op).expect("key exists, so it is valid");
        Ok(Some(seq))
    }

    /// Log and apply a DEL of several keys. Returns how many existed and, if
    /// anything was deleted, the last sequence number used. Only keys that
    /// exist are logged, so a DEL of missing keys writes nothing.
    pub fn del(&self, keys: &[Bytes]) -> Result<(usize, Option<u64>), EngineError> {
        self.check_writable()?;
        // Lock every shard involved before changing anything, so other
        // clients see all the keys disappear at once. The `BTreeSet` gives
        // the shards in index order, which every thread must follow: two DELs
        // locking the same shards in opposite orders would deadlock.
        let core = &self.core;
        let shards: BTreeSet<usize> = keys.iter().map(|k| core.index(k)).collect();
        let mut stores: BTreeMap<_, _> = shards.into_iter().map(|i| (i, core.write(i))).collect();

        // A key named twice is deleted once, as in Redis.
        // (A plain loop, not `.filter()`: `filter` passes each item as
        // `&&Bytes`, and a borrow taken through that outer reference only
        // lives for one closure call, too short to keep in `seen`.)
        let now = now_ms();
        let mut seen: HashSet<&[u8]> = HashSet::new();
        let mut ops = Vec::new();
        for key in keys {
            if stores[&core.index(key)].contains(key, now) && seen.insert(key) {
                ops.push(Op::Del { key: key.clone() });
            }
        }
        if ops.is_empty() {
            return Ok((0, None));
        }
        let last = self.core.append(&ops.iter().collect::<Vec<_>>());
        for op in &ops {
            let store = stores.get_mut(&core.index(op.key()));
            store.expect("locked above").del(op.key());
        }
        Ok((ops.len(), Some(last)))
    }

    /// Take a snapshot now and delete the log it replaces. Blocks until the
    /// snapshot is on disk. Returns `None` if nothing was written since the
    /// last one.
    pub fn snapshot(&self) -> std::io::Result<Option<SnapshotStats>> {
        self.core.snapshot()
    }

    /// Wait until every write up to and including `seq` is as durable as the
    /// policy promises. Async, so a connection waiting here doesn't block a
    /// thread that other connections need.
    pub async fn wait_durable(&self, seq: u64) -> Result<(), EngineError> {
        if self.core.os_writer.is_some() {
            return self.write_to_os(seq);
        }
        let mut rx = self.core.durable.subscribe();
        let state = rx
            .wait_for(|d| d.failed || d.seq >= seq)
            .await
            .map(|d| *d)
            .map_err(|_| EngineError::Failed)?;
        if state.failed {
            Err(EngineError::Failed)
        } else {
            Ok(())
        }
    }

    /// With `never`, make sure every write up to `seq` has reached the OS.
    /// Does nothing under the other policies, where the log thread writes.
    pub fn write_to_os(&self, seq: u64) -> Result<(), EngineError> {
        if let Some(writer) = &self.core.os_writer {
            self.core.write_to_os(writer, seq);
        }
        self.check_failed()
    }

    pub fn is_follower(&self) -> bool {
        self.core.options.follower
    }

    /// Number of the last write, whether or not it is durable yet.
    pub fn last_seq(&self) -> u64 {
        lock(&self.core.log).next_seq - 1
    }

    /// Number of the last write that is as durable as the policy promises.
    /// Only these are sent to followers: a leader must not come back from a
    /// crash having forgotten something its follower knows.
    pub fn durable_seq(&self) -> u64 {
        self.core.durable.borrow().seq
    }

    /// Wait until there are durable writes after `seq`.
    pub async fn wait_beyond(&self, seq: u64) -> Result<(), EngineError> {
        let mut rx = self.core.durable.subscribe();
        match rx.wait_for(|d| d.failed || d.seq > seq).await {
            Ok(d) if !d.failed => Ok(()),
            _ => Err(EngineError::Failed),
        }
    }

    pub fn data_dir(&self) -> &Path {
        &self.core.dir
    }

    pub fn history(&self) -> Option<String> {
        lock(&self.core.history).clone()
    }

    /// Work out how to bring a follower up to date that has every write up to
    /// `last_seq` of the history `history`.
    pub fn source_for(&self, last_seq: u64, history: Option<&str>) -> std::io::Result<Source> {
        let core = &self.core;
        // With nothing in it, a follower fits any history.
        let same = last_seq == 0 || history == self.history().as_deref();
        if same
            && last_seq <= self.durable_seq()
            && let Some(log) = LogReader::open(&core.dir, last_seq + 1)?
        {
            return Ok(Source::Continue(log));
        }
        // A new snapshot may delete the files between finding and opening
        // them. Then try again with the new one.
        for _ in 0..10 {
            let Some(&seq) = snapshot::list(&core.dir)?.snapshots.last() else {
                if self.snapshot()?.is_none() && self.last_seq() == 0 {
                    // An empty database still has to replace the follower's.
                    snapshot::write(&core.dir, 0, &[], || false)?;
                }
                continue;
            };
            let Ok(snapshot) = File::open(snapshot_path(&core.dir, seq)) else {
                continue;
            };
            if let Some(log) = LogReader::open(&core.dir, seq + 1)? {
                let bytes = snapshot.metadata()?.len();
                // A snapshot file only gets its name once everything in it is
                // durable in the log, so this covers it. The exact number isn't
                // in the file, and a later one is just as safe.
                let until = self.durable_seq();
                return Ok(Source::Full {
                    seq,
                    until,
                    snapshot,
                    bytes,
                    log,
                });
            }
        }
        Err(std::io::Error::other("no snapshot to send"))
    }

    /// Follower: this data continues the leader's history `id`.
    pub fn adopt_history(&self, id: &str) -> std::io::Result<()> {
        replication::save_history(&self.core.dir, "follower", id)?;
        *lock(&self.core.history) = Some(id.to_string());
        Ok(())
    }

    /// Follower: log and apply changes from the leader, which must follow
    /// directly after the last one we have.
    pub fn replicate(&self, records: Vec<Record>) -> Result<(), EngineError> {
        self.check_failed()?;
        for Record { seq, op } in records {
            validate_key(op.key())?;
            let mut store = self.core.write(self.core.index(op.key()));
            let expected = self.last_seq() + 1; // nobody else is writing
            if seq != expected {
                return Err(EngineError::OutOfOrder { expected, got: seq });
            }
            self.core.append(&[&op]);
            apply(&mut store, op).expect("key was validated above");
        }
        Ok(())
    }

    /// Follower: replace everything with the leader's snapshot in the file
    /// `path`, taken at `seq` in the history `id`.
    ///
    /// The old and new files can't be swapped in one step, so a marker file
    /// covers the time in between. If we crash then, the next start sees the
    /// marker and begins again from nothing. The marker stays until the log up
    /// to `until` has arrived too (see [`Source::Full`]): before that, a newer
    /// write can be here without an older one.
    pub fn install_snapshot(
        &self,
        path: &Path,
        seq: u64,
        until: u64,
        id: &str,
    ) -> Result<(), WalError> {
        let core = &self.core;
        let _no_snapshots = lock(&core.snapshotting);
        // Check the file before touching anything we have.
        let (stores, bytes) = snapshot::load(path, seq, core.shards.len())?;
        let (newest, switches) = {
            let log = lock(&core.log);
            (log.next_seq - 1, log.switches)
        };
        core.wait_logged(newest, switches)?;

        let result = (|| {
            replication::begin_copy(&core.dir)?;
            replication::wipe(&core.dir)?;
            std::fs::rename(path, snapshot_path(&core.dir, seq))?;
            self.adopt_history(id)?;
            let (switches, _old) = {
                // All shards at once, so readers see the old data or the new.
                let mut shards: Vec<_> = (0..core.shards.len()).map(|i| core.write(i)).collect();
                let mut log = lock(&core.log);
                log.next_seq = seq + 1;
                log.segment_start = seq + 1;
                log.bytes = 0;
                log.snapshot_at = core.options.snapshot_at(bytes);
                log.rotations.push((0, seq + 1));
                log.switches += 1;
                // The old maps are freed after the locks are released.
                let old: Vec<_> = shards
                    .iter_mut()
                    .zip(stores)
                    .map(|(shard, new)| std::mem::replace(&mut **shard, new))
                    .collect();
                (log.switches, old)
            };
            core.wake.notify_one();
            core.wait_logged(seq, switches)?;
            *lock(&core.copying_until) = Some(until);
            std::io::Result::Ok(())
        })();
        if result.is_err() {
            core.fail(); // the files are in an unknown state
        }
        Ok(result?)
    }

    /// Follower: if a full copy is under way and everything it needs is on
    /// disk by now, mark it finished. Call this whenever more is durable.
    pub fn finish_copy(&self) -> std::io::Result<()> {
        let mut until = lock(&self.core.copying_until);
        if until.is_some_and(|until| self.durable_seq() >= until) {
            self.core.sync_os_writer()?; // `never` hasn't synced it yet
            replication::end_copy(&self.core.dir)?;
            *until = None;
        }
        Ok(())
    }

    /// Whether this server has only part of its leader's data, so it can't be
    /// promoted.
    pub fn is_copying(&self) -> bool {
        replication::is_half_copied(&self.core.dir)
    }

    /// Stop the background threads. The log thread first writes and syncs
    /// everything pending; a snapshot in progress is abandoned. Called on
    /// clean shutdown; also runs on drop.
    pub fn shutdown(&self) {
        let core = &self.core;
        {
            // Set the flag under the mutex the log thread waits with.
            // Otherwise it could check the flag, miss this change, and then
            // sleep through the notification.
            let _log = lock(&core.log);
            core.shutdown.store(true, Ordering::Release);
        }
        core.wake.notify_all();
        for slot in [&self.snapshot_thread, &self.expiry_thread, &self.log_thread] {
            if let Some(handle) = lock(slot).take() {
                handle.thread().unpark();
                let _ = handle.join();
            }
        }
        // Errors are ignored: `never` made no promise about the disk, but a
        // clean shutdown shouldn't leave data only in the OS's memory.
        let _ = core.sync_os_writer();
    }

    fn check_writable(&self) -> Result<(), EngineError> {
        if self.core.options.follower {
            return Err(EngineError::ReadOnly);
        }
        self.check_failed()
    }

    fn check_failed(&self) -> Result<(), EngineError> {
        if self.core.failed.load(Ordering::Acquire) {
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
    fn index(&self, key: &[u8]) -> usize {
        shard_of(key, self.shards.len())
    }

    fn read(&self, shard: usize) -> RwLockReadGuard<'_, MemStore> {
        let lock = &self.shards[shard].0;
        lock.read().unwrap_or_else(|e| e.into_inner())
    }

    fn write(&self, shard: usize) -> RwLockWriteGuard<'_, MemStore> {
        let lock = &self.shards[shard].0;
        lock.write().unwrap_or_else(|e| e.into_inner())
    }

    /// Add changes to the log buffer and return the last sequence number used.
    /// The caller holds the write locks of the shards involved. Only a copy in
    /// memory: this lock is shared by all shards, so no I/O happens under it.
    fn append(&self, ops: &[&Op]) -> u64 {
        let mut guard = lock(&self.log);
        // A plain `&mut Log`, so the compiler can see that its fields are
        // borrowed separately.
        let log = &mut *guard;
        let before = log.pending.len();
        for op in ops {
            op.encode(log.next_seq, &mut log.pending);
            log.next_seq += 1;
        }
        let last = log.next_seq - 1;
        log.bytes += (log.pending.len() - before) as u64;
        let want_snapshot = log.bytes >= log.snapshot_at;
        drop(guard);
        self.wake.notify_one();

        if want_snapshot
            && !self.snapshot_wanted.swap(true, Ordering::AcqRel)
            && let Some(thread) = self.snapshotter.get()
        {
            thread.unpark();
        }
        last
    }

    fn stopping(&self) -> bool {
        self.shutdown.load(Ordering::Acquire)
    }

    fn snapshot(&self) -> std::io::Result<Option<SnapshotStats>> {
        let _one_at_a_time = lock(&self.snapshotting);
        let started = Instant::now();
        let (first, switches) = self.start_segment();
        // Not enough to look at whether the segment is empty: a crash between
        // starting one and finishing its snapshot leaves an empty segment
        // whose snapshot is still missing.
        if first == 1 || snapshot_path(&self.dir, first - 1).exists() {
            return Ok(None);
        }

        let mut entries = Vec::new();
        let mut longest_pause = Duration::ZERO;
        for i in 0..self.shards.len() {
            let store = self.read(i);
            let locked = Instant::now();
            entries.reserve(store.len());
            // Expired keys too: they go when the log says so.
            entries.extend(store.iter().map(|(k, v, at)| (k.clone(), v.clone(), at)));
            drop(store);
            longest_pause = longest_pause.max(locked.elapsed());
        }
        let newest = lock(&self.log).next_seq - 1;
        self.wait_logged(newest, switches)?;

        let seq = first - 1;
        let bytes = snapshot::write(&self.dir, seq, &entries, || self.stopping())?;
        snapshot::remove_obsolete(&self.dir, seq)?;
        lock(&self.log).snapshot_at = self.options.snapshot_at(bytes);
        Ok(Some(SnapshotStats {
            seq,
            keys: entries.len(),
            bytes,
            longest_pause,
            elapsed: started.elapsed(),
        }))
    }

    /// Send every record from now on to a new log segment. Returns the first
    /// sequence number in it, and the number of the last switch. Does nothing
    /// if the current segment is still empty.
    fn start_segment(&self) -> (u64, u64) {
        let mut guard = lock(&self.log);
        let log = &mut *guard;
        let first = log.next_seq;
        if log.segment_start == first {
            return (first, log.switches);
        }
        // Only mark the spot; whoever writes the file makes the switch.
        log.rotations.push((log.pending.len(), first));
        self.wake.notify_one();
        log.segment_start = first;
        log.bytes = 0;
        log.switches += 1;
        (first, log.switches)
    }

    /// Block until every write up to `seq` is on disk, and segment switch
    /// number `switches` has been made. (Without the second part, a snapshot
    /// could delete the old segment before the new one exists, and a follower
    /// connecting just then would find no log at all.)
    fn wait_logged(&self, seq: u64, switches: u64) -> std::io::Result<()> {
        if self.options.fsync == FsyncPolicy::Never {
            return self.sync_os_writer();
        }
        loop {
            let durable = *self.durable.borrow();
            if durable.failed {
                return Err(std::io::Error::other("the log failed"));
            }
            if durable.seq >= seq && durable.switches >= switches {
                return Ok(());
            }
            // The log thread finishes its work even during a shutdown.
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// With `never`: make sure every write up to `seq` has reached the OS.
    /// If another thread is already writing, wait for it; its batch probably
    /// covers `seq` too, so many connections share one `write` call.
    fn write_to_os(&self, writer: &Mutex<OsWriter>, seq: u64) {
        if self.written.load(Ordering::Acquire) >= seq {
            return;
        }
        let mut writer = lock(writer);
        if self.written.load(Ordering::Acquire) >= seq || self.failed.load(Ordering::Acquire) {
            return;
        }
        self.flush(&mut writer);
    }

    fn flush(&self, writer: &mut OsWriter) {
        let OsWriter { wal, batch } = writer;
        let (upto, rotations) = lock(&self.log).take_pending(batch);
        let result = write_batch(wal, &self.dir, batch, &rotations, false);
        batch.clear();
        if let Err(e) = result {
            error!(error = %e, "could not write the log; refusing all writes from now on");
            return self.fail();
        }
        self.written.store(upto, Ordering::Release);
        self.publish(upto, &rotations);
    }

    fn publish(&self, upto: u64, rotations: &[(usize, u64)]) {
        self.durable.send_modify(|d| {
            d.seq = upto;
            d.switches += rotations.len() as u64;
        });
    }

    fn fail(&self) {
        self.failed.store(true, Ordering::Release);
        self.durable.send_modify(|d| d.failed = true);
    }

    /// With `never`: write out everything logged so far, and fsync it.
    fn sync_os_writer(&self) -> std::io::Result<()> {
        let Some(writer) = &self.os_writer else {
            return Ok(());
        };
        let file = {
            let mut writer = lock(writer);
            if !self.failed.load(Ordering::Acquire) {
                self.flush(&mut writer);
            }
            writer.wal.file()
        };
        if self.failed.load(Ordering::Acquire) {
            return Err(std::io::Error::other("the log failed"));
        }
        // The writer is unlocked again, so others can write meanwhile.
        file.sync_data()
    }

    fn run_snapshot_thread(&self) {
        // A request made before this is not lost: the loop checks the flag
        // before it first sleeps.
        let _ = self.snapshotter.set(thread::current());
        while !self.stopping() {
            if !self.snapshot_wanted.swap(false, Ordering::AcqRel) {
                // An `unpark` that came just before this makes `park` return
                // at once, so a request can't be missed.
                thread::park();
                continue;
            }
            match self.snapshot() {
                Ok(Some(s)) => info!(
                    keys = s.keys,
                    bytes = s.bytes,
                    longest_pause_ms = s.longest_pause.as_secs_f64() * 1000.0,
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
        let mut next = 0;
        while !self.stopping() {
            let started = Instant::now();
            // Start where the last round stopped, so if the time runs out
            // the later shards still get their turn.
            for _ in 0..self.shards.len() {
                if started.elapsed() >= EXPIRY_BUDGET {
                    break;
                }
                self.expire_some(next % self.shards.len(), started);
                next += 1;
            }
            thread::park_timeout(EXPIRY_INTERVAL);
        }
    }

    fn expire_some(&self, shard: usize, started: Instant) {
        // Short lock holds: at most 20 keys at a time.
        while self.read(shard).has_ttl_keys() && started.elapsed() < EXPIRY_BUDGET {
            let mut store = self.write(shard);
            let (looked, expired) = store.sample_expired(now_ms(), EXPIRY_SAMPLE);
            let done = expired.len() * 4 <= looked;
            if !expired.is_empty() && !self.failed.load(Ordering::Acquire) {
                let ops: Vec<_> = expired.into_iter().map(|key| Op::Del { key }).collect();
                let last = self.append(&ops.iter().collect::<Vec<_>>());
                for op in &ops {
                    store.del(op.key());
                }
                drop(store);
                if let Some(writer) = &self.os_writer {
                    self.write_to_os(writer, last);
                }
            }
            if done {
                break;
            }
        }
    }

    /// The log thread: take everything pending, write it, fsync, publish. A
    /// plain OS thread rather than an async task, because `write` and fsync
    /// block for milliseconds, and blocking an async runtime thread would
    /// stall every connection scheduled on it.
    fn run_log_thread(&self, mut wal: Wal) {
        let delay = match self.options.fsync {
            FsyncPolicy::Batch(delay) => delay,
            _ => Duration::ZERO,
        };
        // Two buffers, swapped each round: writers fill one while we write
        // the other, and neither is reallocated once it is big enough.
        let mut batch = Vec::new();
        loop {
            let (upto, rotations);
            {
                let mut log = lock(&self.log);
                while log.nothing_pending() && !self.stopping() {
                    log = self.wake.wait(log).unwrap_or_else(|e| e.into_inner());
                }
                if log.nothing_pending() {
                    return; // shutting down with nothing left to write
                }
                if !delay.is_zero() {
                    // batch: let more records pile up (without the lock)
                    drop(log);
                    thread::sleep(delay);
                    log = lock(&self.log);
                }
                (upto, rotations) = log.take_pending(&mut batch);
            }

            let result = write_batch(&mut wal, &self.dir, &batch, &rotations, true);
            batch.clear();
            if let Err(e) = result {
                error!(error = %e, "could not write or fsync the log; refusing all writes from now on");
                return self.fail();
            }
            self.publish(upto, &rotations);
        }
    }
}

impl Log {
    fn nothing_pending(&self) -> bool {
        self.pending.is_empty() && self.rotations.is_empty()
    }

    /// Swap the waiting records into `batch` (which must be empty). Returns
    /// the last sequence number in it and the segment switches to make.
    fn take_pending(&mut self, batch: &mut Vec<u8>) -> (u64, Vec<(usize, u64)>) {
        std::mem::swap(&mut self.pending, batch);
        (self.next_seq - 1, std::mem::take(&mut self.rotations))
    }
}

struct Recovery {
    stores: Vec<MemStore>,
    wal: Wal,
    segment_start: u64,
    log_bytes: u64,
    snapshot_bytes: u64,
    stats: RecoveryStats,
}

/// Rebuild the state from the files in `dir`.
fn recover(dir: &Path, shards: usize) -> Result<Recovery, WalError> {
    let old_wal = dir.join(OLD_WAL_FILE);
    if old_wal.exists() {
        std::fs::rename(&old_wal, segment_path(dir, 1))?;
    }
    for tmp in snapshot::list(dir)?.temps {
        std::fs::remove_file(tmp)?; // a crash interrupted this snapshot
    }
    let (mut stores, mut last_seq, snapshot_bytes) = match snapshot::list(dir)?.snapshots.last() {
        Some(&seq) => {
            let (stores, bytes) = snapshot::load(&snapshot_path(dir, seq), seq, shards)?;
            // A crash may have come before these were deleted.
            snapshot::remove_obsolete(dir, seq)?;
            (stores, seq, bytes)
        }
        None => ((0..shards).map(|_| MemStore::new()).collect(), 0, 0),
    };
    let snapshot_keys = stores.iter().map(Store::len).sum();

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
            let shard = shard_of(record.op.key(), shards);
            apply(&mut stores[shard], record.op).map_err(|_| WalError::Corrupt {
                file: path.clone(),
                offset: 0,
                reason: "record holds an invalid key",
            })?;
        }
    }
    // Expired keys are left for the expiry thread. They can't be dropped while
    // loading, because a later log record may extend their life.
    Ok(Recovery {
        stats: RecoveryStats {
            snapshot_keys,
            records,
            discarded_bytes,
            keys: stores.iter().map(Store::len).sum(),
            last_seq,
            elapsed: Duration::ZERO, // set by the caller
        },
        stores,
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

/// Write a batch, switching segments where asked. With `sync`, also fsync it,
/// and always finish one segment before creating the next, so that a segment
/// with a successor is complete even after a power loss.
fn write_batch(
    wal: &mut Wal,
    dir: &Path,
    batch: &[u8],
    rotations: &[(usize, u64)],
    sync: bool,
) -> std::io::Result<()> {
    let write = |wal: &mut Wal, bytes: &[u8]| {
        wal.append_encoded(bytes)?;
        if sync { wal.file().sync_data() } else { Ok(()) }
    };
    let mut start = 0;
    for &(end, first) in rotations {
        write(wal, &batch[start..end])?;
        *wal = Wal::create(&segment_path(dir, first), sync)?;
        start = end;
    }
    if start < batch.len() {
        write(wal, &batch[start..])?;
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

    /// A snapshot may hold writes that are newer than its starting point, so it
    /// must not appear on disk before the log has them.
    #[test]
    fn snapshot_waits_for_the_log() {
        let dir = TempDir::new("engine-wait");
        let slow = FsyncPolicy::Batch(Duration::from_millis(300));
        let (db, _) = Engine::open(dir.path(), manual(slow)).unwrap();
        let seq = db.set(b("a"), b("1"), None).unwrap();
        db.snapshot().unwrap().unwrap();
        assert!(db.core.durable.borrow().seq >= seq);
    }

    /// Stop right after one snapshot taken during writes. (A later snapshot
    /// would contain, and so hide, anything this one lost.) Every key is
    /// written once, so no later write can hide a loss either.
    #[test]
    fn writes_during_a_snapshot_are_not_lost() {
        for _ in 0..10 {
            let dir = TempDir::new("engine-during");
            let (db, _) = Engine::open(dir.path(), manual(FsyncPolicy::Never)).unwrap();
            for i in 0..20_000 {
                db.set(b(&format!("old{i}")), b("v"), None).unwrap();
            }
            let done = AtomicBool::new(false);
            let written: Vec<u64> = thread::scope(|s| {
                let writers: Vec<_> = (0..4)
                    .map(|t| {
                        let (db, done) = (&db, &done);
                        s.spawn(move || {
                            let mut n = 0;
                            while !done.load(Ordering::Acquire) {
                                db.set(b(&format!("{t}:{n}")), b("v"), None).unwrap();
                                n += 1;
                            }
                            n
                        })
                    })
                    .collect();
                thread::sleep(Duration::from_millis(2));
                db.snapshot().unwrap().unwrap();
                done.store(true, Ordering::Release);
                writers.into_iter().map(|w| w.join().unwrap()).collect()
            });
            drop(db);
            let (db, _) = Engine::open(dir.path(), manual(FsyncPolicy::Never)).unwrap();
            for (t, &count) in written.iter().enumerate() {
                let lost = (0..count).find(|n| !db.contains(format!("{t}:{n}").as_bytes()));
                assert_eq!(lost, None, "writer {t} lost a write");
            }
            assert_eq!(db.len() as u64, 20_000 + written.iter().sum::<u64>());
        }
    }

    /// Snapshots copy the shards one by one while writes go on, so they hold a
    /// mix of moments. Recovery must still end in the exact final state.
    #[test]
    fn snapshots_during_concurrent_writes_recover_exactly() {
        for policy in [FsyncPolicy::Always, FsyncPolicy::Never] {
            let dir = TempDir::new("engine-fuzzy");
            let (db, _) = Engine::open(dir.path(), manual(policy)).unwrap();
            let key = |i: u64| b(&format!("k{}", i % 300));
            let far = now_ms() + 1_000_000;
            let done = AtomicBool::new(false);
            thread::scope(|s| {
                let writers: Vec<_> = (0..4u64)
                    .map(|t| {
                        let db = &db;
                        s.spawn(move || {
                            for i in 0..5_000 {
                                let n = i * 7 + t;
                                match i % 5 {
                                    // Across shards, in clashing orders.
                                    0 => drop(db.del(&[key(n), key(n * 31), key(n + 1)]).unwrap()),
                                    1 => drop(db.expire(&key(n * 3), far + n).unwrap()),
                                    _ => {
                                        db.set(key(n), b(&format!("{t}:{i}")), None).unwrap();
                                    }
                                }
                            }
                        })
                    })
                    .collect();
                let snapshots = s.spawn(|| {
                    let mut taken = 0;
                    while !done.load(Ordering::Acquire) {
                        taken += usize::from(db.snapshot().unwrap().is_some());
                    }
                    taken
                });
                writers.into_iter().for_each(|w| w.join().unwrap());
                done.store(true, Ordering::Release);
                assert!(snapshots.join().unwrap() > 0);
            });
            let contents = |db: &Engine| -> Vec<_> {
                (0..300)
                    .map(|i| (db.get(&key(i)), db.expiry(&key(i))))
                    .collect()
            };
            let before = contents(&db);
            drop(db);
            // Reopening with another shard count must not matter either.
            let options = Options {
                shards: 3,
                ..manual(policy)
            };
            let (db, stats) = Engine::open(dir.path(), options).unwrap();
            assert!(stats.snapshot_keys > 0);
            assert_eq!(contents(&db), before, "{policy:?}");
        }
    }

    /// Automatic snapshots off, so tests take them exactly where they want.
    fn manual(fsync: FsyncPolicy) -> Options {
        Options {
            snapshot_log_bytes: None,
            ..fsync.into()
        }
    }

    fn names(dir: &TempDir) -> Vec<String> {
        let mut names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .filter(|n| n != "LOCK" && n != "HISTORY")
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
            snapshot_log_bytes: Some(1000),
            ..FsyncPolicy::Never.into()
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
            /// state after the first N operations, for some N: never a state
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

    // ----- replication ----------------------------------------------------

    /// Everything stored, expired or not.
    fn contents(db: &Engine) -> BTreeMap<Bytes, (Bytes, Option<u64>)> {
        (0..db.core.shards.len())
            .flat_map(|i| {
                let store = db.core.read(i);
                let all: Vec<_> = store
                    .iter()
                    .map(|(k, v, at)| (k.clone(), (v.clone(), at)))
                    .collect();
                all
            })
            .collect()
    }

    fn follower(fsync: FsyncPolicy) -> Options {
        Options {
            follower: true,
            ..manual(fsync)
        }
    }

    /// Bring `to` up to date with `from`, as the server does over the network.
    /// Returns whether it took a full copy.
    fn sync(from: &Engine, to: &Engine) -> bool {
        from.write_to_os(from.last_seq()).unwrap();
        while from.durable_seq() < from.last_seq() {
            std::thread::sleep(Duration::from_millis(1));
        }
        let source = from.source_for(to.last_seq(), to.history().as_deref());
        let id = from.history().unwrap();
        let (mut log, full) = match source.unwrap() {
            Source::Continue(log) => {
                to.adopt_history(&id).unwrap();
                (log, false)
            }
            Source::Full {
                seq,
                until,
                mut snapshot,
                log,
                ..
            } => {
                let path = to.data_dir().join("snapshot-from-leader.tmp");
                std::io::copy(&mut snapshot, &mut File::create(&path).unwrap()).unwrap();
                to.install_snapshot(&path, seq, until, &id).unwrap();
                (log, true)
            }
        };
        while log.position() < from.durable_seq() {
            let mut chunk = Vec::new();
            log.next_chunk(from.durable_seq(), &mut chunk).unwrap();
            let mut records = Vec::new();
            let mut rest = &chunk[..];
            while let Some((record, len)) = wal::decode_record(rest).unwrap() {
                records.push(record);
                rest = &rest[len..];
            }
            to.replicate(records).unwrap();
        }
        to.write_to_os(to.last_seq()).unwrap();
        while to.durable_seq() < to.last_seq() {
            std::thread::sleep(Duration::from_millis(1));
        }
        to.finish_copy().unwrap();
        full
    }

    #[test]
    fn follower_continues_across_segments_and_restarts() {
        for policy in policies() {
            let (a, z) = (TempDir::new("repl-a"), TempDir::new("repl-b"));
            let (leader, _) = Engine::open(a.path(), manual(policy)).unwrap();
            let (db, _) = Engine::open(z.path(), follower(policy)).unwrap();
            leader.set(b("a"), b("1"), None).unwrap();
            assert!(!sync(&leader, &db), "an empty follower can start at 1");
            leader.set(b("big"), vec![7; 700_000].into(), None).unwrap();
            leader.set(b("b"), b("2"), Some(now_ms() + 60_000)).unwrap();
            leader.del(&[b("a")]).unwrap();
            assert!(!sync(&leader, &db));
            assert_eq!(contents(&db), contents(&leader));
            assert_eq!(db.last_seq(), leader.last_seq());

            assert_eq!(db.set(b("x"), b("y"), None), Err(EngineError::ReadOnly));
            assert_eq!(db.del(&[b("b")]), Err(EngineError::ReadOnly));
            assert_eq!(db.expire(&b("b"), 0), Err(EngineError::ReadOnly));

            drop(db);
            leader.set(b("c"), b("3"), None).unwrap();
            let (db, _) = Engine::open(z.path(), follower(policy)).unwrap();
            assert!(!sync(&leader, &db), "a restart needs no full copy");
            assert_eq!(contents(&db), contents(&leader));
        }
    }

    #[test]
    fn follower_that_missed_deleted_log_gets_a_full_copy() {
        for policy in policies() {
            let (a, z) = (TempDir::new("repl-a"), TempDir::new("repl-b"));
            let (leader, _) = Engine::open(a.path(), manual(policy)).unwrap();
            let (db, _) = Engine::open(z.path(), follower(policy)).unwrap();
            leader.set(b("gone"), b("1"), None).unwrap();
            sync(&leader, &db);
            leader.del(&[b("gone")]).unwrap();
            leader.set(b("a"), b("1"), None).unwrap();
            leader.snapshot().unwrap().unwrap();
            leader.set(b("b"), b("2"), None).unwrap();
            assert!(sync(&leader, &db));
            assert_eq!(contents(&db), contents(&leader));
            // The copy is on disk too, and following goes on from there.
            drop(db);
            let (db, stats) = Engine::open(z.path(), follower(policy)).unwrap();
            assert_eq!((stats.snapshot_keys, stats.records), (1, 1));
            leader.set(b("c"), b("3"), None).unwrap();
            assert!(!sync(&leader, &db));
            assert_eq!(contents(&db), contents(&leader));
        }
    }

    #[test]
    fn old_leader_with_unreplicated_writes_gets_a_full_copy() {
        let (a, z) = (TempDir::new("repl-a"), TempDir::new("repl-b"));
        let always = FsyncPolicy::Always;
        let (old, _) = Engine::open(a.path(), manual(always)).unwrap();
        let (new, _) = Engine::open(z.path(), follower(always)).unwrap();
        old.set(b("a"), b("1"), None).unwrap();
        sync(&old, &new);
        old.set(b("a"), b("never replicated"), None).unwrap();
        drop((old, new));

        // Failover. The new leader reuses sequence number 2.
        let (new, _) = Engine::open(z.path(), manual(always)).unwrap();
        assert_eq!(new.set(b("b"), b("2"), None).unwrap(), 2);
        let (old, _) = Engine::open(a.path(), follower(always)).unwrap();
        assert_eq!(old.last_seq(), new.last_seq(), "numbers alone look fine");
        assert!(sync(&new, &old));
        assert_eq!(contents(&old), contents(&new));
        assert_eq!(old.get(b"a"), Some(b("1")));
    }

    #[test]
    fn an_empty_leader_empties_its_follower() {
        let (a, z) = (TempDir::new("repl-a"), TempDir::new("repl-b"));
        let always = FsyncPolicy::Always;
        let (old, _) = Engine::open(a.path(), manual(always)).unwrap();
        old.set(b("a"), b("1"), None).unwrap();
        drop(old);
        let (old, _) = Engine::open(a.path(), follower(always)).unwrap();
        let (new, _) = Engine::open(z.path(), manual(always)).unwrap();
        assert!(sync(&new, &old));
        assert!(old.is_empty());
        new.set(b("b"), b("2"), None).unwrap();
        assert!(!sync(&new, &old));
        assert_eq!(contents(&old), contents(&new));
    }

    /// Killed after starting a segment but before finishing the snapshot, and
    /// idle ever since: there must still be a way to make a full copy.
    #[test]
    fn full_copy_after_an_interrupted_snapshot() {
        let (a, z) = (TempDir::new("repl-a"), TempDir::new("repl-b"));
        let always = FsyncPolicy::Always;
        let (leader, _) = Engine::open(a.path(), manual(always)).unwrap();
        leader.set(b("a"), b("1"), None).unwrap();
        leader.core.start_segment();
        drop(leader);
        let (leader, _) = Engine::open(a.path(), manual(always)).unwrap();
        let (other, _) = Engine::open(z.path(), manual(always)).unwrap();
        other.set(b("x"), b("1"), None).unwrap();
        drop(other);
        let (db, _) = Engine::open(z.path(), follower(always)).unwrap();
        assert!(sync(&leader, &db));
        assert_eq!(contents(&db), contents(&leader));
    }

    #[test]
    fn a_half_made_copy_starts_over_and_cannot_lead() {
        let dir = TempDir::new("repl-half");
        let always = FsyncPolicy::Always;
        let (db, _) = Engine::open(dir.path(), manual(always)).unwrap();
        db.set(b("a"), b("1"), None).unwrap();
        drop(db);
        crate::replication::begin_copy(dir.path()).unwrap();
        assert!(matches!(
            Engine::open(dir.path(), manual(always)),
            Err(WalError::HalfCopied(_))
        ));
        let (db, _) = Engine::open(dir.path(), follower(always)).unwrap();
        assert_eq!((db.len(), db.last_seq(), db.history()), (0, 0, None));
    }

    /// A snapshot can hold write 3 without write 2. A follower that has only
    /// the snapshot must not lead; once it has the log up to 3, it may.
    #[test]
    fn a_copy_that_has_not_caught_up_cannot_lead() {
        for policy in policies() {
            let (a, z) = (TempDir::new("repl-a"), TempDir::new("repl-b"));
            // What a snapshot at 1 looks like if write 3 slipped in.
            let entries = [(b("a"), b("1"), None), (b("c"), b("3"), None)];
            snapshot::write(a.path(), 1, &entries, || false).unwrap();
            let set = |seq, key| Record {
                seq,
                op: Op::Set {
                    key: b(key),
                    value: b(&seq.to_string()),
                    expire_at: None,
                },
            };
            for (records, complete) in [
                (vec![], false),
                (vec![set(2, "b")], false),
                (vec![set(2, "b"), set(3, "c")], true),
            ] {
                let (db, _) = Engine::open(z.path(), follower(policy)).unwrap();
                let copy = z.path().join("snapshot-from-leader.tmp");
                std::fs::copy(snapshot_path(a.path(), 1), &copy).unwrap();
                db.install_snapshot(&copy, 1, 3, "h").unwrap();
                db.replicate(records).unwrap();
                let last = db.last_seq();
                db.write_to_os(last).unwrap();
                while db.durable_seq() < last {
                    std::thread::sleep(Duration::from_millis(1));
                }
                db.finish_copy().unwrap();
                assert_eq!(db.is_copying(), !complete);
                drop(db);
                match Engine::open(z.path(), manual(policy)) {
                    Err(WalError::HalfCopied(_)) => assert!(!complete),
                    Ok((db, _)) => assert!(complete && db.len() == 3),
                    Err(e) => panic!("{e}"),
                }
            }
        }
    }

    /// The other half: `until` really covers whatever got into a snapshot
    /// while clients kept writing.
    #[test]
    fn a_full_copy_names_a_point_after_all_its_writes() {
        const FILL: u64 = 50_000;
        for _ in 0..20 {
            let dir = TempDir::new("repl-until");
            let (leader, _) = Engine::open(dir.path(), manual(FsyncPolicy::Never)).unwrap();
            for i in 0..FILL {
                leader.set(b(&format!("fill{i}")), b("v"), None).unwrap();
            }
            let stop = AtomicBool::new(false);
            std::thread::scope(|t| {
                t.spawn(|| {
                    while !stop.load(Ordering::Relaxed) {
                        // The key is the write's own number.
                        let seq = leader.last_seq() + 1;
                        leader.set(b(&format!("n{seq}")), b("v"), None).unwrap();
                    }
                });
                while leader.last_seq() < FILL + 10 {
                    std::thread::yield_now();
                }
                leader.snapshot().unwrap().unwrap();
                stop.store(true, Ordering::Relaxed);
            });
            // No matching history, so this is a full copy.
            let Source::Full { seq, until, .. } = leader.source_for(1, None).unwrap() else {
                panic!("expected a full copy");
            };
            let (stores, _) = snapshot::load(&snapshot_path(dir.path(), seq), seq, 1).unwrap();
            let numbers = stores[0]
                .iter()
                .filter_map(|(k, ..)| std::str::from_utf8(k).ok()?.strip_prefix('n')?.parse().ok());
            let newest: u64 = numbers.max().unwrap();
            assert!(newest <= until, "holds write {newest}, promised {until}");
            if newest > seq {
                return; // this one did catch a newer write
            }
        }
        panic!("no snapshot caught a newer write, so nothing was tested");
    }

    /// Only the leader removes expired keys, and followers hear about it.
    #[test]
    fn expiry_is_replicated() {
        let (a, z) = (TempDir::new("repl-a"), TempDir::new("repl-b"));
        let never = FsyncPolicy::Never;
        let (leader, _) = Engine::open(a.path(), manual(never)).unwrap();
        let (db, _) = Engine::open(z.path(), follower(never)).unwrap();
        let expire_at = Some(now_ms() + 50);
        leader.set(b("k"), b("v"), expire_at).unwrap();
        // Hand the follower that same write directly. With `sync`, a slow
        // machine could take over 50 ms, and copy the removal along with it.
        db.adopt_history(&leader.history().unwrap()).unwrap();
        let (key, value) = (b("k"), b("v"));
        let op = Op::Set {
            key,
            value,
            expire_at,
        };
        db.replicate(vec![Record { seq: 1, op }]).unwrap();
        // Long enough for a follower that wrongly removes keys to do so.
        std::thread::sleep(Duration::from_millis(400));
        let started = Instant::now();
        while !leader.is_empty() {
            assert!(started.elapsed() < Duration::from_secs(10), "never freed");
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!((db.get(b"k"), db.len()), (None, 1), "hidden, not removed");
        assert!(!sync(&leader, &db), "a full copy would prove nothing");
        assert!(db.is_empty());
    }

    #[test]
    fn replicate_refuses_gaps() {
        let dir = TempDir::new("repl-gap");
        let (db, _) = Engine::open(dir.path(), follower(FsyncPolicy::Never)).unwrap();
        let op = Op::Del { key: b("a") };
        assert_eq!(
            db.replicate(vec![Record { seq: 2, op }]),
            Err(EngineError::OutOfOrder {
                expected: 1,
                got: 2
            })
        );
    }
}
