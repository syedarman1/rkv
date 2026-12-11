//! Error type for the engine.
//!
//! Rust has no exceptions. A function that can fail returns `Result<T, E>`,
//! and the caller must deal with the `Err` case: match on it, or pass it up
//! with `?`. `thiserror` only generates the `Display` and `std::error::Error`
//! boilerplate; the enum itself is ours.

/// Largest key we accept. Redis allows 512 MiB; we pick something smaller so
/// a single bad request cannot balloon memory. It also gives the warm-up a
/// real error case to handle.
pub const MAX_KEY_LEN: usize = 64 * 1024;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum Error {
    #[error("key must not be empty")]
    EmptyKey,

    #[error("key is {len} bytes, the limit is {max}")]
    KeyTooLarge { len: usize, max: usize },
}

/// Shorthand so signatures read `Result<T>` instead of `Result<T, Error>`.
pub type Result<T> = std::result::Result<T, Error>;
