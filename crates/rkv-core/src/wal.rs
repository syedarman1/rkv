//! Write-ahead log (WAL).
//!
//! Every change is appended here, and made durable according to the fsync
//! policy, *before* the client is told it succeeded. On startup the log is
//! replayed to rebuild the in-memory state.
//!
//! # File format
//!
//! ```text
//! file   = magic record*
//! magic  = "RKVWAL" 0x00 0x01                      (8 bytes; last byte is the version)
//! record = len:u32 crc:u32 body                   (little-endian)
//! body   = seq:u64 op:u8 key_len:u32 key [val_len:u32 val]
//!          op 1 = SET (has a value), op 2 = DEL (no value)
//! ```
//!
//! `len` is the length of `body`; `crc` is CRC-32 of `body`. Sequence numbers
//! go up by exactly one per record; replication (M5) streams the log by them.
//!
//! # Recovery rules
//!
//! A crash can leave the *last* record half-written (a "torn write"). Recovery
//! accepts that and cuts the file back to the last good record. Damage
//! anywhere else means something other than a crash went wrong (a bad disk,
//! a bug, a hand-edited file). Dropping everything after it would silently
//! lose acknowledged writes, so recovery refuses to start and reports the
//! byte offset instead. Concretely, a bad record is treated as a torn tail
//! only if:
//! - the file ends inside it (its header or body runs past EOF), or
//! - it fails its checksum and ends exactly at EOF, or
//! - everything from it to EOF is zero bytes (some filesystems extend a file
//!   with zeros before the data reaches disk).

use std::fs::{File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use tracing::warn;

use crate::error::MAX_KEY_LEN;

pub const MAGIC: &[u8; 8] = b"RKVWAL\x00\x01";
const HEADER_LEN: usize = 8; // len:u32 + crc:u32
const MIN_BODY_LEN: usize = 8 + 1 + 4; // seq + op + key_len
/// Largest value we accept, matching the protocol's 512 MiB bulk limit.
pub const MAX_VALUE_LEN: usize = 512 * 1024 * 1024;
const MAX_BODY_LEN: usize = MIN_BODY_LEN + MAX_KEY_LEN + 4 + MAX_VALUE_LEN;

const OP_SET: u8 = 1;
const OP_DEL: u8 = 2;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    Set { key: Bytes, value: Bytes },
    Del { key: Bytes },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub seq: u64,
    pub op: Op,
}

#[derive(Debug, thiserror::Error)]
pub enum WalError {
    #[error("WAL I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("{0} is not an rkv WAL (bad magic header)")]
    BadHeader(PathBuf),
    #[error(
        "WAL is corrupt at byte {offset}: {reason}. This is not a torn final write, \
         so rkv will not guess; inspect or restore the file"
    )]
    Corrupt { offset: u64, reason: &'static str },
}

impl Record {
    /// Append this record's encoding to `out`.
    pub fn encode(&self, out: &mut Vec<u8>) {
        let start = out.len();
        out.extend_from_slice(&[0; HEADER_LEN]); // len and crc, filled in below
        out.extend_from_slice(&self.seq.to_le_bytes());
        match &self.op {
            Op::Set { key, value } => {
                out.push(OP_SET);
                put_bytes(out, key);
                put_bytes(out, value);
            }
            Op::Del { key } => {
                out.push(OP_DEL);
                put_bytes(out, key);
            }
        }
        let body = &out[start + HEADER_LEN..];
        let len = u32::try_from(body.len()).expect("record body fits in u32");
        let crc = crc32fast::hash(body);
        out[start..start + 4].copy_from_slice(&len.to_le_bytes());
        out[start + 4..start + 8].copy_from_slice(&crc.to_le_bytes());
    }
}

fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    let len = u32::try_from(b.len()).expect("key/value length fits in u32");
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(b);
}

/// Decode a body whose checksum already matched. `None` means the bytes are
/// not a record we know how to read.
fn decode_body(body: &[u8]) -> Option<Record> {
    let mut r = body;
    let seq = u64::from_le_bytes(take(&mut r, 8)?.try_into().ok()?);
    let op = take(&mut r, 1)?[0];
    let op = match op {
        OP_SET => Op::Set {
            key: take_bytes(&mut r)?,
            value: take_bytes(&mut r)?,
        },
        OP_DEL => Op::Del {
            key: take_bytes(&mut r)?,
        },
        _ => return None,
    };
    r.is_empty().then_some(Record { seq, op })
}

fn take<'a>(r: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    if r.len() < n {
        return None;
    }
    let (head, tail) = r.split_at(n);
    *r = tail;
    Some(head)
}

/// A length-prefixed byte string. Copied into its own allocation: a slice of
/// the file buffer would keep the whole log's bytes alive in memory.
fn take_bytes(r: &mut &[u8]) -> Option<Bytes> {
    let len = u32::from_le_bytes(take(r, 4)?.try_into().ok()?) as usize;
    take(r, len).map(Bytes::copy_from_slice)
}

/// What recovery found in the log.
#[derive(Debug, Default)]
pub struct Recovered {
    pub records: Vec<Record>,
    /// Bytes of good records (not counting the magic header).
    pub valid_len: usize,
    /// Bytes of torn tail that were cut off.
    pub discarded: usize,
}

/// Parse the records section of a log (everything after the magic header),
/// applying the recovery rules in the module docs. `base` is the file offset
/// of `data[0]`, used only in error messages.
pub fn read_log(data: &[u8], base: u64) -> Result<Recovered, WalError> {
    let mut pos = 0;
    let mut records = Vec::new();
    let mut prev_seq: Option<u64> = None;
    let all_zero = |b: &[u8]| b.iter().all(|&x| x == 0);

    while pos < data.len() {
        let rest = &data[pos..];
        let corrupt = |reason| WalError::Corrupt {
            offset: base + pos as u64,
            reason,
        };
        if rest.len() < HEADER_LEN {
            break; // torn: the header itself is cut off
        }
        let len = u32::from_le_bytes(rest[0..4].try_into().expect("4 bytes")) as usize;
        let crc = u32::from_le_bytes(rest[4..8].try_into().expect("4 bytes"));
        if !(MIN_BODY_LEN..=MAX_BODY_LEN).contains(&len) {
            if all_zero(rest) {
                break; // zero-filled tail
            }
            return Err(corrupt("impossible record length"));
        }
        let end = HEADER_LEN + len;
        if rest.len() < end {
            break; // torn: the body runs past EOF
        }
        let body = &rest[HEADER_LEN..end];
        if crc32fast::hash(body) != crc {
            if rest.len() == end || all_zero(&rest[end..]) {
                break; // torn final record
            }
            return Err(corrupt("checksum mismatch"));
        }
        let record = decode_body(body).ok_or_else(|| corrupt("unreadable record"))?;
        if let Some(prev) = prev_seq
            && record.seq != prev + 1
        {
            return Err(corrupt("sequence numbers are not consecutive"));
        }
        prev_seq = Some(record.seq);
        records.push(record);
        pos += end;
    }
    Ok(Recovered {
        records,
        valid_len: pos,
        discarded: data.len() - pos,
    })
}

/// The open log file, positioned at its end, ready for appends.
pub struct Wal {
    /// Shared so the engine can fsync on shutdown. `&File` implements
    /// `Write`, so we can append through the `Arc` without a `Mutex`: only
    /// one thread ever appends (the engine under its write lock, or the log
    /// thread).
    file: Arc<File>,
    buf: Vec<u8>,
}

impl Wal {
    /// Open (or create) the log at `path`, recover its records, and cut off
    /// any torn tail on disk so new appends start right after the last good
    /// record.
    pub fn open(path: &Path) -> Result<(Wal, Recovered), WalError> {
        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        let mut data = Vec::new();
        file.read_to_end(&mut data)?;

        // A brand-new file, or one whose header write was itself torn.
        if data.len() < MAGIC.len() && MAGIC.starts_with(&data) {
            file.set_len(0)?;
            file.seek(SeekFrom::Start(0))?;
            file.write_all(MAGIC)?;
            file.sync_all()?;
            sync_parent_dir(path)?;
            return Ok((Wal::new(file), Recovered::default()));
        }
        if !data.starts_with(MAGIC) {
            return Err(WalError::BadHeader(path.to_path_buf()));
        }

        let recovered = read_log(&data[MAGIC.len()..], MAGIC.len() as u64)?;
        let end = (MAGIC.len() + recovered.valid_len) as u64;
        if recovered.discarded > 0 {
            warn!(
                bytes = recovered.discarded,
                offset = end,
                "WAL had a torn final write; truncating it"
            );
            file.set_len(end)?;
            file.sync_all()?;
        }
        file.seek(SeekFrom::Start(end))?;
        Ok((Wal::new(file), recovered))
    }

    fn new(file: File) -> Wal {
        Wal {
            file: Arc::new(file),
            buf: Vec::with_capacity(4096),
        }
    }

    /// Encode a record into the pending buffer. Nothing reaches the file
    /// until `flush`.
    pub fn push(&mut self, record: &Record) {
        record.encode(&mut self.buf);
    }

    /// Write all pending records with one `write` call. After this returns
    /// `Ok`, the bytes are in the OS page cache: they survive the *process*
    /// crashing (even `kill -9`), but not a power loss or kernel crash until
    /// they are fsynced.
    pub fn flush(&mut self) -> io::Result<()> {
        let result = (&*self.file).write_all(&self.buf);
        self.buf.clear();
        result
    }

    /// Write bytes that were already encoded with [`Record::encode`].
    pub fn append_encoded(&mut self, bytes: &[u8]) -> io::Result<()> {
        (&*self.file).write_all(bytes)
    }

    /// A handle to the file, for fsync.
    pub fn file(&self) -> Arc<File> {
        Arc::clone(&self.file)
    }
}

/// Creating a file adds an entry to its directory, and that entry is only
/// durable once the directory itself is fsynced. Without this, a crash right
/// after creating the WAL can lose the whole file.
fn sync_parent_dir(path: &Path) -> io::Result<()> {
    let dir = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => p,
        _ => Path::new("."),
    };
    File::open(dir)?.sync_all()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testutil::TempDir;

    fn set(seq: u64, k: &str, v: &str) -> Record {
        Record {
            seq,
            op: Op::Set {
                key: Bytes::copy_from_slice(k.as_bytes()),
                value: Bytes::copy_from_slice(v.as_bytes()),
            },
        }
    }

    fn del(seq: u64, k: &str) -> Record {
        Record {
            seq,
            op: Op::Del {
                key: Bytes::copy_from_slice(k.as_bytes()),
            },
        }
    }

    fn sample() -> Vec<Record> {
        vec![
            set(1, "a", "1"),
            set(2, "b", ""),
            del(3, "a"),
            set(4, "bin", "\0\r\n\u{ff}"),
        ]
    }

    fn encode_all(records: &[Record]) -> Vec<u8> {
        let mut out = Vec::new();
        for r in records {
            r.encode(&mut out);
        }
        out
    }

    #[test]
    fn round_trip() {
        let data = encode_all(&sample());
        let got = read_log(&data, 0).unwrap();
        assert_eq!(got.records, sample());
        assert_eq!(got.valid_len, data.len());
        assert_eq!(got.discarded, 0);
    }

    #[test]
    fn every_truncation_recovers_a_prefix() {
        // Cut the log at every byte offset: recovery must never fail, and
        // must return exactly the records that were completely written.
        let records = sample();
        let data = encode_all(&records);
        let mut boundaries = vec![0];
        let mut buf = Vec::new();
        for r in &records {
            r.encode(&mut buf);
            boundaries.push(buf.len());
        }
        for cut in 0..=data.len() {
            let got = read_log(&data[..cut], 0).unwrap();
            let complete = boundaries.iter().filter(|&&b| b <= cut && b > 0).count();
            assert_eq!(got.records, records[..complete], "cut at {cut}");
            assert_eq!(got.valid_len, boundaries[complete]);
        }
    }

    #[test]
    fn zero_filled_tail_is_a_torn_write() {
        let mut data = encode_all(&sample());
        data.extend_from_slice(&[0; 100]);
        let got = read_log(&data, 0).unwrap();
        assert_eq!(got.records.len(), 4);
        assert_eq!(got.discarded, 100);
    }

    #[test]
    fn bad_checksum_on_last_record_is_a_torn_write() {
        let mut data = encode_all(&sample());
        let last = data.len() - 1;
        data[last] ^= 0xff;
        let got = read_log(&data, 0).unwrap();
        assert_eq!(got.records, sample()[..3]);
    }

    #[test]
    fn bad_checksum_in_the_middle_is_corruption() {
        let mut data = encode_all(&sample());
        data[HEADER_LEN + 9] ^= 0xff; // inside the first record's body
        match read_log(&data, 8) {
            Err(WalError::Corrupt { offset: 8, reason }) => {
                assert_eq!(reason, "checksum mismatch");
            }
            other => panic!("expected corruption at offset 8, got {other:?}"),
        }
    }

    #[test]
    fn garbage_length_in_the_middle_is_corruption() {
        let mut data = encode_all(&sample());
        data[0..4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(matches!(read_log(&data, 0), Err(WalError::Corrupt { .. })));
    }

    #[test]
    fn sequence_gap_is_corruption() {
        let data = encode_all(&[set(1, "a", "1"), set(3, "b", "2")]);
        assert!(matches!(
            read_log(&data, 0),
            Err(WalError::Corrupt {
                reason: "sequence numbers are not consecutive",
                ..
            })
        ));
    }

    #[test]
    fn file_append_reopen_and_truncate() {
        let dir = TempDir::new("wal");
        let path = dir.path().join("rkv.wal");

        let (mut wal, rec) = Wal::open(&path).unwrap();
        assert!(rec.records.is_empty());
        for r in sample() {
            wal.push(&r);
        }
        wal.flush().unwrap();
        drop(wal);

        // Simulate a torn write: append half a record.
        let mut half = Vec::new();
        set(5, "torn", "xxxxxxxx").encode(&mut half);
        half.truncate(half.len() / 2);
        let good_len = std::fs::metadata(&path).unwrap().len();
        OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(&half)
            .unwrap();

        let (mut wal, rec) = Wal::open(&path).unwrap();
        assert_eq!(rec.records, sample());
        assert_eq!(rec.discarded, half.len());
        assert_eq!(std::fs::metadata(&path).unwrap().len(), good_len);

        // Appends continue right after the last good record.
        wal.push(&set(5, "c", "3"));
        wal.flush().unwrap();
        drop(wal);
        let (_, rec) = Wal::open(&path).unwrap();
        assert_eq!(rec.records.len(), 5);
        assert_eq!(rec.records[4], set(5, "c", "3"));
    }

    #[test]
    fn torn_magic_header_is_rewritten() {
        let dir = TempDir::new("wal-magic");
        let path = dir.path().join("rkv.wal");
        std::fs::write(&path, &MAGIC[..3]).unwrap();
        let (_, rec) = Wal::open(&path).unwrap();
        assert!(rec.records.is_empty());
        assert_eq!(std::fs::read(&path).unwrap(), MAGIC);
    }

    #[test]
    fn foreign_file_is_rejected() {
        let dir = TempDir::new("wal-foreign");
        let path = dir.path().join("rkv.wal");
        std::fs::write(&path, b"definitely not a wal").unwrap();
        assert!(matches!(Wal::open(&path), Err(WalError::BadHeader(_))));
    }
}
