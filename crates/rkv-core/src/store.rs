//! The `Store` trait and an in-memory implementation.

use std::collections::HashMap;

use bytes::Bytes;

use crate::error::{Error, MAX_KEY_LEN, Result};

/// What every store must be able to do.
///
/// Keys and values are `Bytes`: a byte buffer that never changes and can have
/// several owners. It counts them, and is freed when the last one is gone.
/// Cloning one adds to that count instead of copying the data, so a GET can
/// hand the stored value to the network code without copying it.
///
/// Times are Unix milliseconds. Reads take `now` as an argument instead of
/// looking at the clock, so the same calls always give the same answers, which
/// makes the store easy to test. A key whose time has passed is invisible to
/// reads but still takes up space until something calls `del`.
pub trait Store {
    /// Read a value. Returns an owned `Bytes` (a cheap clone), not a `&[u8]`
    /// borrowed from the map. The store lives behind a lock, and a borrowed
    /// value can't be used after unlocking; an owned one can.
    fn get(&self, key: &[u8], now: u64) -> Option<Bytes>;

    /// Insert or overwrite, replacing any previous expiry.
    fn set(&mut self, key: Bytes, value: Bytes, expire_at: Option<u64>) -> Result<()>;

    /// Give an existing key an expiry. Returns false if there is no such key.
    fn expire(&mut self, key: &[u8], at: u64) -> bool;

    /// `None`: no such key. `Some(None)`: it never expires.
    fn expiry(&self, key: &[u8], now: u64) -> Option<Option<u64>>;

    /// Delete. Returns true if the key was stored, expired or not.
    fn del(&mut self, key: &[u8]) -> bool;

    /// Keys stored, including expired ones not yet removed (as in Redis).
    fn len(&self) -> usize;

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn contains(&self, key: &[u8], now: u64) -> bool {
        self.expiry(key, now).is_some()
    }
}

#[derive(Debug)]
struct Entry {
    value: Bytes,
    ttl: Option<Ttl>,
}

#[derive(Debug, Clone, Copy)]
struct Ttl {
    at: u64,
    /// This key's position in `MemStore::ttl_keys`.
    slot: usize,
}

impl Entry {
    fn live(&self, now: u64) -> bool {
        self.ttl.is_none_or(|t| now < t.at)
    }
}

/// A plain `HashMap`, with no locking, and nothing saved to disk.
#[derive(Debug, Default)]
pub struct MemStore {
    map: HashMap<Bytes, Entry>,
    /// Every key that has an expiry, in no particular order. A `HashMap`
    /// can't pick a random entry cheaply, but a `Vec` can, and that is how
    /// expired keys are found: by checking random ones. Each entry remembers
    /// its slot here, so removing one is quick however many there are: swap it
    /// with the last element and fix that one's slot.
    ttl_keys: Vec<Bytes>,
}

impl MemStore {
    pub fn new() -> Self {
        Self::default()
    }

    /// An empty store with room for `n` keys, so the map never has to grow and
    /// move its entries while they are loaded.
    pub fn with_capacity(n: usize) -> Self {
        Self {
            map: HashMap::with_capacity(n),
            ttl_keys: Vec::new(),
        }
    }

    pub fn has_ttl_keys(&self) -> bool {
        !self.ttl_keys.is_empty()
    }

    /// Look at up to `n` random keys that have an expiry. Returns how many
    /// were looked at, and which of them have expired.
    pub fn sample_expired(&self, now: u64, n: usize) -> (usize, Vec<Bytes>) {
        let total = self.ttl_keys.len();
        let looked = n.min(total);
        let mut expired: Vec<Bytes> = Vec::new();
        for i in 0..looked {
            // Few enough to check them all? Then do that instead.
            let i = if total <= n {
                i
            } else {
                rand::random_range(0..total)
            };
            let key = &self.ttl_keys[i];
            if !self.map[key].live(now) && !expired.contains(key) {
                expired.push(key.clone());
            }
        }
        (looked, expired)
    }

    /// Every stored key, value and expiry, expired or not.
    pub fn iter(&self) -> impl Iterator<Item = (&Bytes, &Bytes, Option<u64>)> {
        self.map
            .iter()
            .map(|(k, e)| (k, &e.value, e.ttl.map(|t| t.at)))
    }

    /// Take `slot` out of `ttl_keys`, keeping the moved key's slot correct.
    fn free_slot(&mut self, slot: usize) {
        self.ttl_keys.swap_remove(slot);
        if let Some(moved) = self.ttl_keys.get(slot)
            && let Some(Entry { ttl: Some(t), .. }) = self.map.get_mut(moved)
        {
            t.slot = slot;
        }
    }
}

/// Which of `n` shards (maps with their own lock) a key belongs to. Not the
/// map's own hash: that one gives different results in every map, on purpose.
/// CRC-32 is a checksum, but it is fast and also spreads similar keys well. A
/// client could pick keys that all land in one shard, but that only brings
/// back single-lock speed; the map inside still uses its own hash, which a
/// client can't predict.
pub fn shard_of(key: &[u8], n: usize) -> usize {
    crc32fast::hash(key) as usize % n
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
    fn get(&self, key: &[u8], now: u64) -> Option<Bytes> {
        // `Bytes: Borrow<[u8]>`, so we can look up with a plain `&[u8]`
        // without building a `Bytes` first.
        let entry = self.map.get(key)?;
        entry.live(now).then(|| entry.value.clone())
    }

    fn set(&mut self, key: Bytes, value: Bytes, expire_at: Option<u64>) -> Result<()> {
        validate_key(&key)?;
        let ttl_key = expire_at.map(|at| (key.clone(), at));
        let old = self.map.insert(key, Entry { value, ttl: None });
        if let Some(Entry { ttl: Some(t), .. }) = old {
            self.free_slot(t.slot);
        }
        if let Some((key, at)) = ttl_key {
            self.expire(&key, at);
        }
        Ok(())
    }

    fn expire(&mut self, key: &[u8], at: u64) -> bool {
        let Some((key, _)) = self.map.get_key_value(key) else {
            return false;
        };
        let key = key.clone();
        let entry = self.map.get_mut(&key).expect("looked up above");
        match &mut entry.ttl {
            Some(t) => t.at = at,
            None => {
                let slot = self.ttl_keys.len();
                entry.ttl = Some(Ttl { at, slot });
                self.ttl_keys.push(key);
            }
        }
        true
    }

    fn expiry(&self, key: &[u8], now: u64) -> Option<Option<u64>> {
        let entry = self.map.get(key)?;
        entry.live(now).then(|| entry.ttl.map(|t| t.at))
    }

    fn del(&mut self, key: &[u8]) -> bool {
        let Some(old) = self.map.remove(key) else {
            return false;
        };
        if let Some(t) = old.ttl {
            self.free_slot(t.slot);
        }
        true
    }

    fn len(&self) -> usize {
        self.map.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn b(s: &str) -> Bytes {
        Bytes::copy_from_slice(s.as_bytes())
    }

    #[test]
    fn set_get_overwrite_del() {
        let mut s = MemStore::new();
        s.set(b("k"), b("v1"), None).unwrap();
        s.set(b("k"), b("v2"), None).unwrap();
        assert_eq!(s.get(b"k", 0), Some(b("v2")));
        assert!(s.contains(b"k", 0));
        assert!(!s.contains(b"nope", 0));
        assert_eq!(s.len(), 1);
        assert!(s.del(b"k"));
        assert!(!s.del(b"k"));
        assert!(s.is_empty());
    }

    #[test]
    fn rejects_bad_keys() {
        let mut s = MemStore::new();
        assert_eq!(s.set(Bytes::new(), b("v"), None), Err(Error::EmptyKey));
        let key = Bytes::from(vec![b'x'; MAX_KEY_LEN + 1]);
        assert_eq!(
            s.set(key, b("v"), None),
            Err(Error::KeyTooLarge {
                len: MAX_KEY_LEN + 1,
                max: MAX_KEY_LEN
            })
        );
    }

    #[test]
    fn values_are_shared_not_copied() {
        let mut s = MemStore::new();
        let value = Bytes::from(vec![1u8; 1024]);
        let ptr = value.as_ptr();
        s.set(b("k"), value, None).unwrap();
        // Moved in, and `get` returns a new handle to the same heap buffer.
        assert_eq!(s.get(b"k", 0).unwrap().as_ptr(), ptr);
    }

    #[test]
    fn keys_expire_at_their_time() {
        let mut s = MemStore::new();
        s.set(b("k"), b("v"), Some(100)).unwrap();
        assert_eq!(s.get(b"k", 99), Some(b("v")));
        assert_eq!(s.expiry(b"k", 99), Some(Some(100)));
        assert_eq!(s.get(b"k", 100), None);
        assert_eq!(s.expiry(b"k", 100), None);
        assert_eq!(s.len(), 1, "hidden, not removed");

        assert!(s.expire(b"k", 200));
        assert_eq!(s.get(b"k", 100), Some(b("v")));
        assert!(!s.expire(b"nope", 200));

        s.set(b("k"), b("v"), None).unwrap();
        assert_eq!(s.expiry(b"k", 999), Some(None), "plain SET clears it");
    }

    #[test]
    fn ttl_slots_stay_consistent() {
        // Random operations, then check the Vec and the map agree exactly.
        let mut s = MemStore::new();
        for i in 0..20_000u64 {
            let key = b(&format!("k{}", rand::random_range(0..50)));
            match rand::random_range(0..4) {
                0 => s.set(key, b("v"), None).unwrap(),
                1 => s.set(key, b("v"), Some(i)).unwrap(),
                2 => drop(s.expire(&key, i)),
                _ => drop(s.del(&key)),
            }
        }
        for (slot, key) in s.ttl_keys.iter().enumerate() {
            assert_eq!(s.map[key].ttl.unwrap().slot, slot);
        }
        let with_ttl = s.map.values().filter(|e| e.ttl.is_some()).count();
        assert_eq!(s.ttl_keys.len(), with_ttl);
    }

    #[test]
    fn sampler_finds_only_expired_keys() {
        let mut s = MemStore::new();
        s.set(b("forever"), b("v"), None).unwrap();
        s.set(b("later"), b("v"), Some(1000)).unwrap();
        s.set(b("gone"), b("v"), Some(10)).unwrap();
        assert_eq!(s.sample_expired(50, 20), (2, vec![b("gone")]));
    }
}
