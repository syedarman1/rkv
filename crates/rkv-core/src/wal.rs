//! Write-ahead log (WAL): the file every change is written to first.
//!
//! Every change is added to its end, and made durable according to the fsync
//! policy, *before* the client is told it succeeded. On startup the log is
//! replayed, making the same changes again to rebuild the in-memory state.
//!
//! "Durable" means it survives a crash or power loss. A normal write only
//! hands the data to the OS, which may keep it in memory for a while; `fsync`
//! waits until it is on the disk.
//!
//! # File format
//!
//! ```text
//! file   = magic record*
//! magic  = "RKVWAL" 0x00 0x01                      (8 bytes; last byte is the version)
//! record = len:u32 crc:u32 body                   (little-endian: lowest byte first)
//! body   = seq:u64 op:u8 key_len:u32 key ...
//!          op 1 = SET     ... val_len:u32 val
//!          op 2 = DEL
//!          op 3 = SET EX  ... val_len:u32 val expire_at:u64
//!          op 4 = EXPIRE  ... expire_at:u64
//! ```
//!
//! `expire_at` is an absolute time (Unix milliseconds), not "seconds from
//! now", so a replay hours later gives the same expiry.
//!
//! The log is split into several files, called segments; see `snapshot.rs` for
//! how they are named, closed and deleted.
//!
//! `magic` marks the file as an rkv log. `len` is the length of `body`; `crc`
//! is its CRC-32, a checksum that shows whether the bytes were damaged. `seq`
//! is the sequence number: it goes up by exactly one per record, and
//! replication (M5) uses it to know which records a follower still needs.
//!
//! # Recovery rules
//!
//! A crash can leave the *last* record half-written (a "torn write"). Recovery
//! accepts that and cuts the file back to the last good record. Damage
//! anywhere else means something other than a crash went wrong (a bad disk,
//! a bug, a hand-edited file). Dropping everything after it would silently
//! lose acknowledged writes, so recovery refuses to start and reports the
//! byte offset instead. Concretely, a bad record is treated as a "torn tail",
//! the remains of a torn write at the end of the file, only if:
//! - the file ends inside it (in its header or its body), or
//! - it fails its checksum and ends exactly where the file does, or
//! - everything from it to the end of the file is zero bytes (some filesystems
//!   extend a file with zeros before the data reaches disk).
//!
//! A damaged length can fake the first two: it can point past the end of the
//! file from the middle of the log. So before cutting anything off, recovery
//! searches the part it would drop for an intact record, and refuses if there
//! is one. What it still can't tell from a torn write is damage to the very
//! last record that breaks its checksum.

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
/// Largest value we accept: 512 MiB, the Redis protocol's limit for a string.
pub const MAX_VALUE_LEN: usize = 512 * 1024 * 1024;
const MAX_BODY_LEN: usize = MIN_BODY_LEN + MAX_KEY_LEN + 4 + MAX_VALUE_LEN + 8;

const OP_SET: u8 = 1;
const OP_DEL: u8 = 2;
const OP_SET_EX: u8 = 3;
const OP_EXPIRE: u8 = 4;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Op {
    Set {
        key: Bytes,
        value: Bytes,
        expire_at: Option<u64>,
    },
    Del {
        key: Bytes,
    },
    Expire {
        key: Bytes,
        at: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub seq: u64,
    pub op: Op,
}

#[derive(Debug, thiserror::Error)]
pub enum WalError {
    #[error("reading or writing the data files failed: {0}")]
    Io(#[from] io::Error),
    #[error("{0} is not an rkv data file (it does not start like one)")]
    BadHeader(PathBuf),
    #[error(
        "{} is damaged at byte {offset}: {reason}. This is more than a last write cut \
         off by a crash, so rkv will not guess; inspect or restore the file", file.display()
    )]
    Corrupt {
        file: PathBuf,
        offset: u64,
        reason: &'static str,
    },
    #[error("{0} is in use by another rkv process")]
    Locked(PathBuf),
    #[error(
        "{0} was in the middle of copying its leader's data, so it can't lead. \
         Start it with --follower-of to finish, or promote another follower"
    )]
    HalfCopied(PathBuf),
}

impl Record {
    pub fn encode(&self, out: &mut Vec<u8>) {
        self.op.encode(self.seq, out);
    }
}

impl Op {
    pub fn key(&self) -> &Bytes {
        match self {
            Op::Set { key, .. } | Op::Del { key } | Op::Expire { key, .. } => key,
        }
    }

    /// Append the encoding of this op as record number `seq` to `out`.
    pub fn encode(&self, seq: u64, out: &mut Vec<u8>) {
        let start = out.len();
        out.extend_from_slice(&[0; HEADER_LEN]); // len and crc, filled in below
        out.extend_from_slice(&seq.to_le_bytes());
        match self {
            Op::Set {
                key,
                value,
                expire_at,
            } => {
                out.push(if expire_at.is_some() {
                    OP_SET_EX
                } else {
                    OP_SET
                });
                put_bytes(out, key);
                put_bytes(out, value);
                if let Some(at) = expire_at {
                    out.extend_from_slice(&at.to_le_bytes());
                }
            }
            Op::Del { key } => {
                out.push(OP_DEL);
                put_bytes(out, key);
            }
            Op::Expire { key, at } => {
                out.push(OP_EXPIRE);
                put_bytes(out, key);
                out.extend_from_slice(&at.to_le_bytes());
            }
        }
        let body = &out[start + HEADER_LEN..];
        let len = u32::try_from(body.len()).expect("record body fits in u32");
        let crc = crc32fast::hash(body);
        out[start..start + 4].copy_from_slice(&len.to_le_bytes());
        out[start + 4..start + 8].copy_from_slice(&crc.to_le_bytes());
    }
}

pub(crate) fn put_bytes(out: &mut Vec<u8>, b: &[u8]) {
    let len = u32::try_from(b.len()).expect("key/value length fits in u32");
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(b);
}

/// Total length of the record at the start of `data`, header included. `None`
/// if the header isn't complete.
pub(crate) fn record_len(data: &[u8]) -> Option<usize> {
    let len = data.first_chunk::<4>()?;
    Some(HEADER_LEN + u32::from_le_bytes(*len) as usize)
}

/// Sequence number of the record at the start of `data`.
pub(crate) fn record_seq(data: &[u8]) -> Option<u64> {
    take_u64(&mut data.get(HEADER_LEN..)?)
}

/// Decode one record received over the network. `Ok(None)`: more bytes are
/// needed. Otherwise the record and its length. Unlike a file after a crash,
/// this can't end in a torn write, so any damage is an error.
pub fn decode_record(data: &[u8]) -> Result<Option<(Record, usize)>, &'static str> {
    let Some(end) = record_len(data) else {
        return Ok(None);
    };
    if !(MIN_BODY_LEN..=MAX_BODY_LEN).contains(&(end - HEADER_LEN)) {
        return Err("impossible record length");
    }
    if data.len() < end {
        return Ok(None);
    }
    let body = &data[HEADER_LEN..end];
    if crc32fast::hash(body).to_le_bytes() != data[4..HEADER_LEN] {
        return Err("checksum mismatch");
    }
    let record = decode_body(body).ok_or("unreadable record")?;
    Ok(Some((record, end)))
}

/// Decode a body whose checksum already matched. `None` means the bytes are
/// not a record we know how to read.
fn decode_body(body: &[u8]) -> Option<Record> {
    let mut r = body;
    let seq = take_u64(&mut r)?;
    let op = take(&mut r, 1)?[0];
    let op = match op {
        OP_SET => Op::Set {
            key: take_bytes(&mut r)?,
            value: take_bytes(&mut r)?,
            expire_at: None,
        },
        OP_SET_EX => Op::Set {
            key: take_bytes(&mut r)?,
            value: take_bytes(&mut r)?,
            expire_at: Some(take_u64(&mut r)?),
        },
        OP_EXPIRE => Op::Expire {
            key: take_bytes(&mut r)?,
            at: take_u64(&mut r)?,
        },
        OP_DEL => Op::Del {
            key: take_bytes(&mut r)?,
        },
        _ => return None,
    };
    r.is_empty().then_some(Record { seq, op })
}

pub(crate) fn take_u64(r: &mut &[u8]) -> Option<u64> {
    Some(u64::from_le_bytes(take(r, 8)?.try_into().ok()?))
}

pub(crate) fn take<'a>(r: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    if r.len() < n {
        return None;
    }
    let (head, tail) = r.split_at(n);
    *r = tail;
    Some(head)
}

/// A byte string, stored as its length and then its bytes. Copied into its own
/// memory: a slice of the file buffer would keep the whole log in memory.
pub(crate) fn take_bytes(r: &mut &[u8]) -> Option<Bytes> {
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
/// applying the recovery rules in the module docs. The first record must have
/// sequence number `first_seq`. `file` is only for error messages.
pub fn read_log(data: &[u8], first_seq: u64, file: &Path) -> Result<Recovered, WalError> {
    let mut pos = 0;
    let mut records = Vec::new();
    let mut next_seq = first_seq;
    let all_zero = |b: &[u8]| b.iter().all(|&x| x == 0);

    while pos < data.len() {
        let rest = &data[pos..];
        let corrupt = |reason| WalError::Corrupt {
            file: file.to_path_buf(),
            offset: (MAGIC.len() + pos) as u64,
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
            break; // torn: the body runs past the end of the file
        }
        let body = &rest[HEADER_LEN..end];
        if crc32fast::hash(body) != crc {
            if rest.len() == end || all_zero(&rest[end..]) {
                break; // torn final record
            }
            return Err(corrupt("checksum mismatch"));
        }
        let record = decode_body(body).ok_or_else(|| corrupt("unreadable record"))?;
        if record.seq != next_seq {
            return Err(corrupt("sequence numbers are not consecutive"));
        }
        next_seq += 1;
        records.push(record);
        pos += end;
    }
    if holds_intact_record(&data[pos..], next_seq) {
        return Err(WalError::Corrupt {
            file: file.to_path_buf(),
            offset: (MAGIC.len() + pos) as u64,
            reason: "a damaged record, but there are intact ones in the rest of the file",
        });
    }
    Ok(Recovered {
        records,
        valid_len: pos,
        discarded: data.len() - pos,
    })
}

/// Whether there is a complete record anywhere in `tail`, numbered `next_seq`
/// or a little higher. Checking the number first makes this fast, and keeps
/// bytes inside a value from passing for a record.
fn holds_intact_record(tail: &[u8], next_seq: u64) -> bool {
    let most = (tail.len() / (HEADER_LEN + MIN_BODY_LEN)) as u64;
    (0..tail.len()).any(|at| {
        let data = &tail[at..];
        record_seq(data).is_some_and(|seq| seq >= next_seq && seq - next_seq < most)
            && is_intact(data)
    })
}

/// Whether `data` starts with a record whose checksum matches. Works out the
/// length from the key and value, because the length field may be what's
/// damaged.
fn is_intact(data: &[u8]) -> bool {
    let body_len = |body: &[u8]| {
        let mut r = body;
        take_u64(&mut r)?;
        let op = take(&mut r, 1)?[0];
        let mut skip_bytes = || {
            let len = u32::from_le_bytes(take(&mut r, 4)?.try_into().ok()?);
            take(&mut r, len as usize)
        };
        skip_bytes()?; // key
        if matches!(op, OP_SET | OP_SET_EX) {
            skip_bytes()?; // value
        }
        if matches!(op, OP_SET_EX | OP_EXPIRE) {
            take_u64(&mut r)?;
        }
        Some(body.len() - r.len())
    };
    let Some((header, rest)) = data.split_at_checked(HEADER_LEN) else {
        return false;
    };
    body_len(rest).is_some_and(|len| crc32fast::hash(&rest[..len]).to_le_bytes() == header[4..])
}

/// Read a closed segment. Its last write finished long ago, so unlike in the
/// segment still being written, even a torn tail means real damage.
pub fn read_closed(path: &Path, first_seq: u64) -> Result<Recovered, WalError> {
    let data = std::fs::read(path)?;
    let Some(records) = data.strip_prefix(MAGIC) else {
        return Err(WalError::BadHeader(path.to_path_buf()));
    };
    let recovered = read_log(records, first_seq, path)?;
    if recovered.discarded > 0 {
        return Err(WalError::Corrupt {
            file: path.to_path_buf(),
            offset: (MAGIC.len() + recovered.valid_len) as u64,
            reason: "a finished log file ends in the middle of a record",
        });
    }
    Ok(recovered)
}

/// The open log file, positioned at its end, ready for appends.
pub struct Wal {
    /// Shared so the engine can fsync on shutdown. `&File` implements
    /// `Write`, so we can append through the `Arc` without a `Mutex`: only
    /// one thread at a time appends (one holding the log lock, or the log
    /// thread).
    file: Arc<File>,
}

impl Wal {
    /// Open (or create) the segment at `path`, whose first record is number
    /// `first_seq`. Recovers its records and cuts off any torn tail on disk,
    /// so new appends start right after the last good record.
    pub fn open(path: &Path, first_seq: u64) -> Result<(Wal, Recovered), WalError> {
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

        let recovered = read_log(&data[MAGIC.len()..], first_seq, path)?;
        let end = (MAGIC.len() + recovered.valid_len) as u64;
        if recovered.discarded > 0 {
            warn!(
                bytes = recovered.discarded,
                offset = end,
                "the last write in the log is incomplete, as after a crash; removing it"
            );
            file.set_len(end)?;
            file.sync_all()?;
        }
        file.seek(SeekFrom::Start(end))?;
        Ok((Wal::new(file), recovered))
    }

    /// Start a new, empty segment. With `durable`, returns only once the file
    /// itself (its header and its directory entry) would survive a power loss.
    pub fn create(path: &Path, durable: bool) -> io::Result<Wal> {
        let mut file = File::create_new(path)?;
        file.write_all(MAGIC)?;
        if durable {
            file.sync_all()?;
            sync_parent_dir(path)?;
        }
        Ok(Wal::new(file))
    }

    fn new(file: File) -> Wal {
        Wal {
            file: Arc::new(file),
        }
    }

    /// Write encoded records with one `write` call. After this returns `Ok`,
    /// the bytes are in the OS page cache (its in-memory copy of files): they
    /// survive the *process* crashing (even `kill -9`), but not a power loss
    /// or the OS crashing, until they are fsynced.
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
pub(crate) fn sync_parent_dir(path: &Path) -> io::Result<()> {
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
                expire_at: None,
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
            Record {
                seq: 5,
                op: Op::Set {
                    key: Bytes::from_static(b"ttl"),
                    value: Bytes::from_static(b"x"),
                    expire_at: Some(1_700_000_000_123),
                },
            },
            Record {
                seq: 6,
                op: Op::Expire {
                    key: Bytes::from_static(b"bin"),
                    at: u64::MAX,
                },
            },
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
        let got = read_log(&data, 1, Path::new("test")).unwrap();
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
            let got = read_log(&data[..cut], 1, Path::new("test")).unwrap();
            let complete = boundaries.iter().filter(|&&b| b <= cut && b > 0).count();
            assert_eq!(got.records, records[..complete], "cut at {cut}");
            assert_eq!(got.valid_len, boundaries[complete]);
        }
    }

    #[test]
    fn zero_filled_tail_is_a_torn_write() {
        let mut data = encode_all(&sample());
        data.extend_from_slice(&[0; 100]);
        let got = read_log(&data, 1, Path::new("test")).unwrap();
        assert_eq!(got.records.len(), 6);
        assert_eq!(got.discarded, 100);
    }

    #[test]
    fn bad_checksum_on_last_record_is_a_torn_write() {
        let mut data = encode_all(&sample());
        let last = data.len() - 1;
        data[last] ^= 0xff;
        let got = read_log(&data, 1, Path::new("test")).unwrap();
        assert_eq!(got.records, sample()[..5]);
    }

    #[test]
    fn bad_checksum_in_the_middle_is_corruption() {
        let mut data = encode_all(&sample());
        data[HEADER_LEN + 9] ^= 0xff; // inside the first record's body
        match read_log(&data, 1, Path::new("test")) {
            Err(WalError::Corrupt {
                offset: 8, reason, ..
            }) => {
                assert_eq!(reason, "checksum mismatch");
            }
            other => panic!("expected corruption at offset 8, got {other:?}"),
        }
    }

    #[test]
    fn garbage_length_in_the_middle_is_corruption() {
        let mut data = encode_all(&sample());
        data[0..4].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(matches!(
            read_log(&data, 1, Path::new("test")),
            Err(WalError::Corrupt { .. })
        ));
    }

    /// A length that now points past the end of the file looks like a write
    /// that was cut off, but the records after it are all still there.
    #[test]
    fn any_flipped_bit_in_a_length_is_corruption() {
        let records = sample();
        let mut start = 0;
        for r in &records {
            for bit in 0..32 {
                let mut data = encode_all(&records);
                data[start + bit / 8] ^= 1 << (bit % 8);
                match read_log(&data, 1, Path::new("test")) {
                    Err(WalError::Corrupt { offset, .. }) => {
                        assert_eq!(offset, (MAGIC.len() + start) as u64);
                    }
                    other => panic!("record {}, bit {bit}: {other:?}", r.seq),
                }
            }
            start += record_len(&encode_all(&records)[start..]).unwrap();
        }
    }

    /// The same when the damaged record can't be read at all.
    #[test]
    fn a_wrecked_record_before_good_ones_is_corruption() {
        let mut data = encode_all(&sample());
        data[..HEADER_LEN + 10].fill(0x01); // a length of 16 MB
        assert!(matches!(
            read_log(&data, 1, Path::new("test")),
            Err(WalError::Corrupt { offset: 8, .. })
        ));
    }

    #[test]
    fn a_damaged_log_is_left_as_it_was() {
        let dir = TempDir::new("wal-damaged");
        let path = dir.path().join("rkv.wal");
        let mut data = MAGIC.to_vec();
        data.extend(encode_all(&sample()));
        data[MAGIC.len() + 2] ^= 1;
        std::fs::write(&path, &data).unwrap();
        assert!(Wal::open(&path, 1).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), data);
    }

    #[test]
    fn sequence_gap_is_corruption() {
        let data = encode_all(&[set(1, "a", "1"), set(3, "b", "2")]);
        assert!(matches!(
            read_log(&data, 1, Path::new("test")),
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

        let (mut wal, rec) = Wal::open(&path, 1).unwrap();
        assert!(rec.records.is_empty());
        let mut buf = Vec::new();
        for r in sample() {
            r.encode(&mut buf);
        }
        wal.append_encoded(&buf).unwrap();
        drop(wal);

        // Simulate a torn write: append half a record.
        let mut half = Vec::new();
        set(7, "torn", "xxxxxxxx").encode(&mut half);
        half.truncate(half.len() / 2);
        let good_len = std::fs::metadata(&path).unwrap().len();
        OpenOptions::new()
            .append(true)
            .open(&path)
            .unwrap()
            .write_all(&half)
            .unwrap();

        let (mut wal, rec) = Wal::open(&path, 1).unwrap();
        assert_eq!(rec.records, sample());
        assert_eq!(rec.discarded, half.len());
        assert_eq!(std::fs::metadata(&path).unwrap().len(), good_len);

        // Appends continue right after the last good record.
        let mut buf = Vec::new();
        set(7, "c", "3").encode(&mut buf);
        wal.append_encoded(&buf).unwrap();
        drop(wal);
        let (_, rec) = Wal::open(&path, 1).unwrap();
        assert_eq!(rec.records.len(), 7);
        assert_eq!(rec.records[6], set(7, "c", "3"));
    }

    #[test]
    fn torn_magic_header_is_rewritten() {
        let dir = TempDir::new("wal-magic");
        let path = dir.path().join("rkv.wal");
        std::fs::write(&path, &MAGIC[..3]).unwrap();
        let (_, rec) = Wal::open(&path, 1).unwrap();
        assert!(rec.records.is_empty());
        assert_eq!(std::fs::read(&path).unwrap(), MAGIC);
    }

    #[test]
    fn foreign_file_is_rejected() {
        let dir = TempDir::new("wal-foreign");
        let path = dir.path().join("rkv.wal");
        std::fs::write(&path, b"definitely not a wal").unwrap();
        assert!(matches!(Wal::open(&path, 1), Err(WalError::BadHeader(_))));
    }
}
