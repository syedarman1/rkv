//! rkv-core: the storage engine.
//!
//! In M0 this holds only the warm-up: a `Store` trait and an in-memory
//! implementation. M2 and M3 add the WAL, snapshots and TTL here.

pub mod error;
pub mod store;

pub use error::{Error, Result};
pub use store::{MemStore, Store};
