//! rkv-core: the storage engine.
//!
//! - `store`: the in-memory map behind the `Store` trait.
//! - `wal`: the write-ahead log, the file every change is written to first:
//!   its format, and recovery after a crash.
//! - `snapshot`: copies of the whole database on disk, and the data
//!   directory's files.
//! - `replication`: reading the log back for followers (servers that keep a
//!   copy), and the IDs that tell whose data is whose.
//! - `engine`: ties them together: waiting until a write is safe on disk,
//!   background snapshots, key expiry.

pub mod engine;
pub mod error;
pub mod replication;
pub mod snapshot;
pub mod store;
pub mod wal;

#[cfg(test)]
mod testutil;

pub use engine::{
    DEFAULT_SHARDS, Engine, EngineError, FsyncPolicy, Options, RecoveryStats, SnapshotStats, now_ms,
};
pub use error::{Error, Result};
pub use store::{MemStore, Store};
