//! Snapshots (copies of the whole database on disk), and the files in a data
//! directory.
//!
//! ```text
//! snapshot-<S>.snap   the whole database, with every write up to number S
//! wal-<N>.log         a segment (one file of the log), starting at write number N
//! *.tmp               a snapshot still being written
//! LOCK                held by the running process
//! HISTORY, COPYING    see `replication.rs`
//! ```
//!
//! # Taking a snapshot
//!
//! 1. Note the last sequence number S and start a new log segment at S+1.
//! 2. One shard at a time, take its lock and copy handles to its entries. (A
//!    handle points to the data; the keys and values themselves aren't copied.)
//! 3. Wait until the log is as durable as the policy promises for everything
//!    copied. Then write a `.tmp` file, fsync it, rename it to its final
//!    name, and fsync the directory.
//! 4. Delete older snapshots and every segment that starts at or before S.
//!
//! Writes continue during step 2, so the copy can hold some writes newer than
//! S. That is safe because replaying the log from S+1 over it ends in the right
//! state: every record says what the result is ("the value is now x"), not how
//! to change it, so applying one that is already included changes nothing in
//! the end. It does need those newer writes to be in the log, hence the wait in
//! step 3. Otherwise a crash could recover one key's newer value without
//! another key's older one.
//!
//! A crash at any point leaves a usable directory. Before the rename the old
//! snapshot and all log segments are still there; after it the new snapshot
//! replaces them, whether or not step 4 finished. A rename happens completely
//! or not at all, so a file called `.snap` is always complete.
//!
//! # Format (numbers are little-endian: lowest byte first)
//!
//! ```text
//! magic(8) seq:u64 count:u64
//! count x [key_len:u32 key val_len:u32 val has_expiry:u8 [expire_at:u64]]
//! crc32:u32 of everything before it
//! ```
//!
//! `magic` marks the file as an rkv snapshot. The CRC-32 is a checksum: it shows
//! whether any byte was damaged.

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;

use crate::store::{MemStore, Store, shard_of};
use crate::wal::{WalError, put_bytes, sync_parent_dir, take, take_bytes, take_u64};

const MAGIC: &[u8; 8] = b"RKVSNP\x00\x01";

/// Bytes to encode before each `write` call.
const CHUNK: usize = 1 << 20;

pub type Entry = (Bytes, Bytes, Option<u64>);

pub fn snapshot_path(dir: &Path, seq: u64) -> PathBuf {
    dir.join(format!("snapshot-{seq:020}.snap"))
}

pub fn segment_path(dir: &Path, first_seq: u64) -> PathBuf {
    dir.join(format!("wal-{first_seq:020}.log"))
}

/// The data files in a directory, sorted by sequence number.
#[derive(Debug, Default)]
pub struct Files {
    pub snapshots: Vec<u64>,
    pub segments: Vec<u64>,
    pub temps: Vec<PathBuf>,
}

pub fn list(dir: &Path) -> io::Result<Files> {
    let mut files = Files::default();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let number = |prefix, suffix| -> Option<u64> {
            name.strip_prefix(prefix)?
                .strip_suffix(suffix)?
                .parse()
                .ok()
        };
        if let Some(seq) = number("snapshot-", ".snap") {
            files.snapshots.push(seq);
        } else if let Some(seq) = number("wal-", ".log") {
            files.segments.push(seq);
        } else if name.starts_with("snapshot-") && name.ends_with(".tmp") {
            files.temps.push(entry.path());
        }
    }
    files.snapshots.sort_unstable();
    files.segments.sort_unstable();
    Ok(files)
}

/// Delete everything the snapshot at `seq` replaces.
pub fn remove_obsolete(dir: &Path, seq: u64) -> io::Result<()> {
    let files = list(dir)?;
    for s in files.snapshots.into_iter().filter(|&s| s < seq) {
        fs::remove_file(snapshot_path(dir, s))?;
    }
    // Oldest first, so a crash part-way never leaves a gap in the middle.
    for s in files.segments.into_iter().filter(|&s| s <= seq) {
        fs::remove_file(segment_path(dir, s))?;
    }
    Ok(())
}

/// Write a snapshot and fsync it. Returns its size in bytes. `cancelled` is
/// checked between chunks, so a shutdown doesn't wait for a large snapshot.
pub fn write(
    dir: &Path,
    seq: u64,
    entries: &[Entry],
    cancelled: impl Fn() -> bool,
) -> io::Result<u64> {
    let path = snapshot_path(dir, seq);
    let tmp = path.with_extension("tmp");
    let result = write_tmp(&tmp, seq, entries, cancelled).and_then(|size| {
        fs::rename(&tmp, &path)?;
        sync_parent_dir(&path)?;
        Ok(size)
    });
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}

fn write_tmp(
    tmp: &Path,
    seq: u64,
    entries: &[Entry],
    cancelled: impl Fn() -> bool,
) -> io::Result<u64> {
    let mut file = File::create(tmp)?;
    let mut crc = crc32fast::Hasher::new();
    let mut size = 0;
    let mut buf = Vec::with_capacity(CHUNK + 4096);
    buf.extend_from_slice(MAGIC);
    buf.extend_from_slice(&seq.to_le_bytes());
    buf.extend_from_slice(&(entries.len() as u64).to_le_bytes());

    let mut flush = |buf: &mut Vec<u8>, crc: &mut crc32fast::Hasher| {
        crc.update(buf);
        size += buf.len() as u64;
        file.write_all(buf)?;
        buf.clear();
        io::Result::Ok(())
    };
    for (key, value, expire_at) in entries {
        put_bytes(&mut buf, key);
        put_bytes(&mut buf, value);
        buf.push(expire_at.is_some().into());
        if let Some(at) = expire_at {
            buf.extend_from_slice(&at.to_le_bytes());
        }
        if buf.len() >= CHUNK {
            if cancelled() {
                return Err(io::Error::other("snapshot cancelled by shutdown"));
            }
            flush(&mut buf, &mut crc)?;
        }
    }
    flush(&mut buf, &mut crc)?;
    file.write_all(&crc.finalize().to_le_bytes())?;
    file.sync_all()?;
    Ok(size + 4)
}

/// Load the snapshot file `path`, taken at `seq`, into `shards` stores. Returns them and the
/// file's size.
///
/// Any damage is an error. The log it replaced is gone, so there is nothing
/// to fall back to, and starting with part of the data would hide the loss.
pub fn load(path: &Path, seq: u64, shards: usize) -> Result<(Vec<MemStore>, u64), WalError> {
    let data = fs::read(path)?;
    let corrupt = |offset: usize, reason| WalError::Corrupt {
        file: path.to_path_buf(),
        offset: offset as u64,
        reason,
    };
    if !data.starts_with(MAGIC) {
        return Err(WalError::BadHeader(path.to_path_buf()));
    }
    let Some((body, crc)) = data.split_last_chunk::<4>() else {
        return Err(corrupt(0, "file is too short"));
    };
    if crc32fast::hash(body) != u32::from_le_bytes(*crc) {
        return Err(corrupt(0, "snapshot checksum mismatch"));
    }

    let mut r = body;
    let mut read_all = || -> Option<Vec<MemStore>> {
        take(&mut r, MAGIC.len())?;
        if take_u64(&mut r)? != seq {
            return None;
        }
        let count = take_u64(&mut r)?;
        // A little spare room, as shards are never exactly equal.
        let room = count as usize / shards * 9 / 8;
        let mut stores: Vec<_> = (0..shards).map(|_| MemStore::with_capacity(room)).collect();
        for _ in 0..count {
            let key = take_bytes(&mut r)?;
            let value = take_bytes(&mut r)?;
            let expire_at = match take(&mut r, 1)?[0] {
                0 => None,
                _ => Some(take_u64(&mut r)?),
            };
            stores[shard_of(&key, shards)]
                .set(key, value, expire_at)
                .ok()?;
        }
        Some(stores)
    };
    let stores = read_all();
    match stores {
        Some(stores) if r.is_empty() => Ok((stores, data.len() as u64)),
        _ => Err(corrupt(body.len() - r.len(), "unreadable snapshot entry")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::TempDir;

    fn entries() -> Vec<Entry> {
        (0..100u8)
            .map(|i| {
                let ttl = (i % 3 == 0).then_some(1000 + u64::from(i));
                (Bytes::from(vec![b'k', i]), Bytes::from(vec![i; 20]), ttl)
            })
            .collect()
    }

    #[test]
    fn round_trip() {
        let dir = TempDir::new("snap");
        let size = write(dir.path(), 7, &entries(), || false).unwrap();
        let (stores, loaded) = load(&snapshot_path(dir.path(), 7), 7, 4).unwrap();
        assert_eq!(size, loaded);
        assert_eq!(stores.iter().map(|s| s.len()).sum::<usize>(), 100);
        for (k, v, ttl) in entries() {
            let store = &stores[shard_of(&k, 4)];
            assert_eq!(store.get(&k, 0), Some(v));
            assert_eq!(store.expiry(&k, 0), Some(ttl));
        }
        assert!(list(dir.path()).unwrap().temps.is_empty());
    }

    #[test]
    fn any_flipped_byte_or_cut_is_refused() {
        let dir = TempDir::new("snap-bad");
        write(dir.path(), 7, &entries(), || false).unwrap();
        let path = snapshot_path(dir.path(), 7);
        let good = fs::read(&path).unwrap();
        for i in 0..good.len() {
            let mut bad = good.clone();
            bad[i] ^= 1;
            fs::write(&path, &bad).unwrap();
            assert!(
                load(&snapshot_path(dir.path(), 7), 7, 1).is_err(),
                "flip at {i}"
            );
            fs::write(&path, &good[..i]).unwrap();
            assert!(
                load(&snapshot_path(dir.path(), 7), 7, 1).is_err(),
                "cut at {i}"
            );
        }
    }

    #[test]
    fn cancelled_snapshot_leaves_nothing() {
        let dir = TempDir::new("snap-cancel");
        let big = vec![(Bytes::from("k"), Bytes::from(vec![0; CHUNK]), None)];
        assert!(write(dir.path(), 7, &big, || true).is_err());
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}
