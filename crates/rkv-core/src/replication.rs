//! The storage side of replication: which history a data directory belongs to,
//! and reading the log back to send it to a follower.
//!
//! # Histories
//!
//! Sequence numbers alone can't tell two servers' data apart. After a failover
//! (a follower takes over from a lost leader), the old leader may hold writes
//! 101 to 105 that no follower ever got, while the new leader has used the same
//! numbers for different writes. So every history has a random ID, kept in the
//! `HISTORY` file. A follower takes over its leader's ID, and a follower that
//! is promoted starts a new one. A follower may continue from its last write
//! only if the IDs match; otherwise it gets a full copy.

use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};

use crate::snapshot::{list, segment_path, snapshot_path};
use crate::wal::{MAGIC, record_len, record_seq, sync_parent_dir};

const HISTORY_FILE: &str = "HISTORY";
/// Exists from when a follower starts replacing its data with the leader's
/// snapshot until it has caught up far enough to have no gaps.
const COPYING_FILE: &str = "COPYING";

/// Size of the reads from the log, and roughly of the chunks sent.
const CHUNK: usize = 256 * 1024;

/// The history a server that is opening `dir` belongs to.
///
/// `persist` is false for a leader with `--fsync never`. After a power loss
/// such a leader may have forgotten writes that a follower has, and would then
/// reuse their numbers. Not saving the ID gives it a new one on every start.
pub(crate) fn open_history(
    dir: &Path,
    follower: bool,
    persist: bool,
) -> io::Result<Option<String>> {
    let path = dir.join(HISTORY_FILE);
    let saved = match fs::read_to_string(&path) {
        Ok(text) => Some(text),
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => return Err(e),
    };
    let saved = saved.as_deref().and_then(|t| t.trim().split_once(' '));
    if follower {
        return Ok(saved.map(|(_, id)| id.to_string()));
    }
    if let Some(("leader", id)) = saved
        && persist
    {
        return Ok(Some(id.to_string()));
    }
    let id = format!("{:032x}", rand::random::<u128>());
    if persist {
        save_history(dir, "leader", &id)?;
    } else if path.exists() {
        fs::remove_file(&path)?;
        sync_parent_dir(&path)?;
    }
    Ok(Some(id))
}

pub(crate) fn save_history(dir: &Path, role: &str, id: &str) -> io::Result<()> {
    let path = dir.join(HISTORY_FILE);
    let tmp = path.with_extension("new");
    fs::write(&tmp, format!("{role} {id}\n"))?;
    File::open(&tmp)?.sync_all()?;
    fs::rename(&tmp, &path)?;
    sync_parent_dir(&path)
}

/// Whether `dir` was left half-way through a full copy.
pub(crate) fn is_half_copied(dir: &Path) -> bool {
    dir.join(COPYING_FILE).exists()
}

pub(crate) fn begin_copy(dir: &Path) -> io::Result<()> {
    let path = dir.join(COPYING_FILE);
    File::create(&path)?;
    sync_parent_dir(&path)
}

pub(crate) fn end_copy(dir: &Path) -> io::Result<()> {
    let path = dir.join(COPYING_FILE);
    fs::remove_file(&path)?;
    sync_parent_dir(&path)
}

/// Delete all data in `dir`. Only for a follower making room for a full copy.
pub(crate) fn wipe(dir: &Path) -> io::Result<()> {
    let files = list(dir)?;
    for s in files.snapshots {
        fs::remove_file(snapshot_path(dir, s))?;
    }
    for s in files.segments {
        fs::remove_file(segment_path(dir, s))?;
    }
    match fs::remove_file(dir.join(HISTORY_FILE)) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Reads records back from the log files, following along as they grow.
///
/// Reading files, instead of queueing records in memory for each follower,
/// means a slow follower costs the leader nothing. If a snapshot deletes a
/// segment the reader still needs, `next_chunk` fails and the follower
/// reconnects for a full copy. A segment that is already open stays readable:
/// Unix keeps a deleted file until the last handle to it is closed.
pub struct LogReader {
    dir: PathBuf,
    file: File,
    /// Bytes read from the file but not handed out yet, from `start` on.
    buf: Vec<u8>,
    start: usize,
    /// Number of the next record in the file.
    next_seq: u64,
    /// Records before this one are skipped.
    from: u64,
}

impl LogReader {
    /// Start reading at record `from`. `None` if that part of the log has
    /// been deleted.
    pub fn open(dir: &Path, from: u64) -> io::Result<Option<LogReader>> {
        let segments = list(dir)?.segments;
        let Some(&first) = segments.iter().rfind(|&&first| first <= from) else {
            return Ok(None);
        };
        let file = match open_segment(dir, first) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            other => other?,
        };
        Ok(Some(LogReader {
            dir: dir.to_path_buf(),
            file,
            buf: Vec::new(),
            start: 0,
            next_seq: first,
            from,
        }))
    }

    /// Append encoded records up to number `upto` to `out`, stopping early
    /// once there is a good chunk. Every record up to `upto` must already be
    /// in the files.
    pub fn next_chunk(&mut self, upto: u64, out: &mut Vec<u8>) -> io::Result<()> {
        while self.next_seq <= upto && out.len() < CHUNK {
            let rest = &self.buf[self.start..];
            if let Some(len) = record_len(rest)
                && rest.len() >= len
            {
                if record_seq(rest) != Some(self.next_seq) {
                    return Err(io::Error::other("log records are out of order"));
                }
                if self.next_seq >= self.from {
                    out.extend_from_slice(&rest[..len]);
                }
                self.start += len;
                self.next_seq += 1;
                continue;
            }
            // Not a whole record in the buffer: read more.
            self.buf.drain(..self.start);
            self.start = 0;
            if (&self.file).take(CHUNK as u64).read_to_end(&mut self.buf)? == 0 {
                if !self.buf.is_empty() {
                    return Err(io::Error::other(
                        "a log file ends in the middle of a record",
                    ));
                }
                self.file = open_segment(&self.dir, self.next_seq)?;
            }
        }
        Ok(())
    }

    /// The last record handed out or skipped.
    pub fn position(&self) -> u64 {
        self.next_seq - 1
    }
}

fn open_segment(dir: &Path, first: u64) -> io::Result<File> {
    let mut file = File::open(segment_path(dir, first))?;
    let mut magic = [0; MAGIC.len()];
    file.read_exact(&mut magic)?;
    if &magic != MAGIC {
        return Err(io::Error::other("a log file does not start like one"));
    }
    Ok(file)
}

/// What a leader sends a follower that has just connected.
pub enum Source {
    /// The follower has our first writes, up to some point: just send the rest.
    Continue(LogReader),
    /// Send a snapshot of everything up to `seq` first. It may hold some newer
    /// writes too, but none after `until`. So the follower has no gaps once it
    /// has the log up to there.
    Full {
        seq: u64,
        until: u64,
        snapshot: File,
        bytes: u64,
        log: LogReader,
    },
}
