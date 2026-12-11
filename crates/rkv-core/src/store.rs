//! The `Store` trait and an in-memory implementation.

use std::collections::HashMap;

use bytes::Bytes;

use crate::error::{Error, MAX_KEY_LEN, Result};

/// What every storage backend must be able to do.
///
/// The server talks to storage only through this trait, so M4 can swap in a
/// sharded map or a single-writer store and benchmark them side by side.
///
/// Keys and values are `Bytes`: an immutable, reference-counted byte buffer.
/// Cloning one bumps a counter instead of copying the data, so a GET can
/// hand the stored value to the network layer without copying it.
pub trait Store {
    /// Read a value. Returns an owned `Bytes` (a cheap clone), not a `&[u8]`
    /// borrowed from the map. The store lives behind a lock, and a borrow
    /// could not outlive the lock guard; an owned handle can.
    fn get(&self, key: &[u8]) -> Option<Bytes>;

    /// Insert or overwrite. Takes `key` and `value` by value: the caller moves
    /// ownership into the store. Returns the old value, if any.
    fn set(&mut self, key: Bytes, value: Bytes) -> Result<Option<Bytes>>;

    /// Delete. Returns true if the key existed.
    fn del(&mut self, key: &[u8]) -> bool;

    fn contains(&self, key: &[u8]) -> bool;

    fn len(&self) -> usize;

    fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// A plain `HashMap`, with no locking and no durability.
///
/// Not thread-safe on its own and doesn't need to be: `set` and `del` take
/// `&mut self`, and only one `&mut` can exist at a time. The server wraps it
/// in `Arc<RwLock<MemStore>>` to share it between connections.
#[derive(Debug, Default)]
pub struct MemStore {
    map: HashMap<Bytes, Bytes>,
}

impl MemStore {
    pub fn new() -> Self {
        Self::default()
    }
}

/// Reject keys the store won't accept. Public so the engine can check a key
/// before it logs the write.
pub fn validate_key(key: &[u8]) -> Result<()> {
    if key.is_empty() {
        return Err(Error::EmptyKey);
    }
    if key.len() > MAX_KEY_LEN {
        return Err(Error::KeyTooLarge {
            len: key.len(),
            max: MAX_KEY_LEN,
        });
    }
    Ok(())
}

impl Store for MemStore {
    fn get(&self, key: &[u8]) -> Option<Bytes> {
        // `Bytes: Borrow<[u8]>`, so we can look up with a plain `&[u8]`
        // without building a `Bytes` first.
        self.map.get(key).cloned()
    }

    fn set(&mut self, key: Bytes, value: Bytes) -> Result<Option<Bytes>> {
        validate_key(&key)?;
        Ok(self.map.insert(key, value))
    }

    fn del(&mut self, key: &[u8]) -> bool {
        self.map.remove(key).is_some()
    }

    fn contains(&self, key: &[u8]) -> bool {
        self.map.contains_key(key)
    }

    fn len(&self) -> usize {
        self.map.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &'static str) -> Bytes {
        Bytes::from_static(s.as_bytes())
    }

    #[test]
    fn set_then_get() {
        let mut s = MemStore::new();
        assert_eq!(s.set(b("k"), b("v1")), Ok(None));
        assert_eq!(s.get(b"k"), Some(b("v1")));
        assert!(s.contains(b"k"));
        assert!(!s.contains(b"nope"));
    }

    #[test]
    fn overwrite_returns_old_value() {
        let mut s = MemStore::new();
        s.set(b("k"), b("v1")).unwrap();
        let old = s.set(b("k"), b("v2")).unwrap();
        assert_eq!(old, Some(b("v1")));
        assert_eq!(s.get(b"k"), Some(b("v2")));
        assert_eq!(s.len(), 1);
    }

    #[test]
    fn del_reports_whether_key_existed() {
        let mut s = MemStore::new();
        s.set(b("k"), b("v")).unwrap();
        assert!(s.del(b"k"));
        assert!(!s.del(b"k"));
        assert!(s.is_empty());
    }

    #[test]
    fn rejects_empty_key() {
        let mut s = MemStore::new();
        assert_eq!(s.set(Bytes::new(), b("v")), Err(Error::EmptyKey));
    }

    #[test]
    fn rejects_oversized_key() {
        let mut s = MemStore::new();
        let key = Bytes::from(vec![b'x'; MAX_KEY_LEN + 1]);
        let err = s.set(key, b("v")).unwrap_err();
        assert_eq!(
            err,
            Error::KeyTooLarge {
                len: MAX_KEY_LEN + 1,
                max: MAX_KEY_LEN
            }
        );
    }

    #[test]
    fn values_are_shared_not_copied() {
        let mut s = MemStore::new();
        let value = Bytes::from(vec![1u8; 1024]);
        let ptr = value.as_ptr();
        s.set(b("k"), value).unwrap();
        // The value was moved in, and `get` returns a new handle to the same
        // heap buffer: no copy on the way in or out.
        assert_eq!(s.get(b"k").unwrap().as_ptr(), ptr);
    }
}
