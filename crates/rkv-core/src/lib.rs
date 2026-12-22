//! rkv-core: the storage engine.
//!
//! - `store`: the in-memory map behind the `Store` trait.
//! - `wal`: the write-ahead log format and crash recovery.
//! - `snapshot`: whole-database snapshots, and the data directory's files.
//! - `replication`: reading the log back for followers, and history IDs.
//! - `engine`: ties them together: durable acknowledgements, background
//!   snapshots, key expiry.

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
