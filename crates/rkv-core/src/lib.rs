//! rkv-core: the storage engine.
//!
//! - `store`: the in-memory map behind the `Store` trait.
//! - `wal`: the write-ahead log format and crash recovery.
//! - `engine`: store + WAL, with fsync policies and durable acknowledgements.

pub mod engine;
pub mod error;
pub mod store;
pub mod wal;

#[cfg(test)]
mod testutil;

pub use engine::{Engine, EngineError, FsyncPolicy, RecoveryStats};
pub use error::{Error, Result};
pub use store::{MemStore, Store};
