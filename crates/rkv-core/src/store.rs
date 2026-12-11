//! The `Store` trait and an in-memory implementation.

use std::collections::HashMap;

use crate::error::{Error, MAX_KEY_LEN, Result};

/// What every storage backend must be able to do.
///
/// A trait is like a TypeScript `interface`: it names behaviour, and any type
/// can implement it. Later we will have more than one backend (a single lock,
/// a sharded map, maybe an LSM tree), and the server will talk to all of them
/// through this one trait. That is what lets M4 benchmark them side by side.
pub trait Store {
    /// Read a value. Takes `&self` (a shared borrow) because reading changes
    /// nothing. Returns a borrowed `&[u8]` that points into the map, so no
    /// copy is made; the borrow checker guarantees the map is not modified
    /// while the caller still holds that reference.
    fn get(&self, key: &[u8]) -> Option<&[u8]>;

    /// Insert or overwrite. Takes `key` and `value` *by value* (`Vec<u8>`),
    /// which means the caller moves ownership of the bytes into the store; we
    /// never copy them. Returns the old value, which the store gives back
    /// (moves out) to the caller.
    fn set(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<Option<Vec<u8>>>;

    /// Delete. Returns true if the key existed.
    fn del(&mut self, key: &[u8]) -> bool;

    fn len(&self) -> usize;

    fn is_empty(&self) -> bool {
        // A default method: implementors get it for free.
        self.len() == 0
    }
}

/// A plain `HashMap`, with no locking and no durability.
///
/// It is not thread-safe on its own and does not need to be: `set` and `del`
/// take `&mut self`, and Rust allows only one `&mut` to exist at a time, so
/// two threads cannot mutate it at once. To share it across threads you have
/// to wrap it, for example in `Arc<Mutex<MemStore>>` (see docs/DESIGN.md).
#[derive(Debug, Default)]
pub struct MemStore {
    map: HashMap<Vec<u8>, Vec<u8>>,
}

impl MemStore {
    pub fn new() -> Self {
        Self::default()
    }
}

fn validate_key(key: &[u8]) -> Result<()> {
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
    fn get(&self, key: &[u8]) -> Option<&[u8]> {
        // `HashMap<Vec<u8>, _>` can be looked up with a `&[u8]` because
        // `Vec<u8>` implements `Borrow<[u8]>`. The caller does not have to
        // allocate a Vec just to do a lookup.
        self.map.get(key).map(Vec::as_slice)
    }

    fn set(&mut self, key: Vec<u8>, value: Vec<u8>) -> Result<Option<Vec<u8>>> {
        // `?` returns early with the error if validation fails. It is Rust's
        // version of "throw", but it shows up in the type signature.
        validate_key(&key)?;
        Ok(self.map.insert(key, value))
    }

    fn del(&mut self, key: &[u8]) -> bool {
        self.map.remove(key).is_some()
    }

    fn len(&self) -> usize {
        self.map.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn set_then_get() {
        let mut s = MemStore::new();
        assert_eq!(s.set(b"k".to_vec(), b"v1".to_vec()), Ok(None));
        assert_eq!(s.get(b"k"), Some(&b"v1"[..]));
    }

    #[test]
    fn overwrite_returns_old_value() {
        let mut s = MemStore::new();
        s.set(b"k".to_vec(), b"v1".to_vec()).unwrap();
        let old = s.set(b"k".to_vec(), b"v2".to_vec()).unwrap();
        assert_eq!(old, Some(b"v1".to_vec()));
        assert_eq!(s.get(b"k"), Some(&b"v2"[..]));
        assert_eq!(s.len(), 1);
    }

    #[test]
    fn del_reports_whether_key_existed() {
        let mut s = MemStore::new();
        s.set(b"k".to_vec(), b"v".to_vec()).unwrap();
        assert!(s.del(b"k"));
        assert!(!s.del(b"k"));
        assert!(s.is_empty());
    }

    #[test]
    fn rejects_empty_key() {
        let mut s = MemStore::new();
        assert_eq!(s.set(Vec::new(), b"v".to_vec()), Err(Error::EmptyKey));
    }

    #[test]
    fn rejects_oversized_key() {
        let mut s = MemStore::new();
        let key = vec![b'x'; MAX_KEY_LEN + 1];
        let err = s.set(key, b"v".to_vec()).unwrap_err();
        assert_eq!(
            err,
            Error::KeyTooLarge {
                len: MAX_KEY_LEN + 1,
                max: MAX_KEY_LEN
            }
        );
    }

    #[test]
    fn values_are_moved_not_copied() {
        let mut s = MemStore::new();
        let value = vec![1u8; 1024];
        let ptr = value.as_ptr();
        s.set(b"k".to_vec(), value).unwrap();
        // `value` was moved into the store. Using it here would fail to
        // compile ("borrow of moved value"). The heap buffer is the same one,
        // so no copy happened:
        assert_eq!(s.get(b"k").unwrap().as_ptr(), ptr);
    }
}
