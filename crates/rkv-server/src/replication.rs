//! Replication: one server, the leader, takes the writes, and followers copy
//! them. It uses the same port as normal clients.
//!
//! # Protocol
//!
//! A follower connects and sends an ordinary RESP command:
//!
//! ```text
//! REPLSYNC <last_seq> <history>        ("-" if it has no history yet)
//! ```
//!
//! The leader answers with one line, and the connection stops being RESP:
//!
//! ```text
//! +CONTINUE <history>                  your data is right as far as it goes
//! +FULLSYNC <history> <seq> <until> <bytes>
//!                                      then a snapshot file of that many bytes
//! ```
//!
//! The snapshot has every write up to `seq` and perhaps some up to `until`. The
//! follower has no gaps, and may be promoted, once it has the log up to there.
//!
//! After that the leader sends messages, and the follower keeps reporting the
//! number of the last write it has made durable (safe on disk, or as safe as its
//! `--fsync` promises):
//!
//! ```text
//! message = leader_seq:u64 len:u32 records      (numbers: lowest byte first)
//! ack     = seq:u64
//! ```
//!
//! `records` are log records exactly as in the leader's log file, checksums
//! included. A message with no records is a heartbeat: it is how a follower
//! notices a dead leader, and learns the leader's position.
//!
//! Replication is asynchronous: a leader answers its clients without waiting
//! for its followers. If its machine is lost for good, so are the writes that had
//! not reached a follower yet.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs::File;
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use anyhow::{Context, bail, ensure};
use rkv_core::Engine;
use rkv_core::replication::Source;
use rkv_core::wal::decode_record;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tracing::{info, warn};

const HEARTBEAT: Duration = Duration::from_secs(1);
/// A follower that hears nothing for this long reconnects.
const LEADER_SILENT: Duration = Duration::from_secs(5);
/// The first answer takes longer: the leader may have to write a snapshot.
const FIRST_ANSWER: Duration = Duration::from_secs(120);
/// Bytes a follower takes in before it waits for its disk.
const MAX_UNSYNCED: usize = 8 << 20;
/// Most followers a leader serves at once. Each may keep a deleted snapshot
/// and log file open, and their disk space is only freed when it lets go.
pub(crate) const MAX_FOLLOWERS: usize = 16;
const RETRY: Duration = Duration::from_millis(250);

/// What `INFO` reports.
#[derive(Default)]
pub struct Status {
    /// This server's leader, if it is a follower.
    leader: Option<String>,
    link: Mutex<Link>,
    followers: Mutex<BTreeMap<u64, Follower>>,
    next_id: AtomicU64,
    /// Connections being served as followers, including those still copying.
    serving: AtomicUsize,
}

/// A follower's connection to its leader.
#[derive(Default)]
struct Link {
    up: bool,
    leader_seq: u64,
    full_copies: u64,
}

struct Follower {
    addr: SocketAddr,
    acked: u64,
    last_ack: Instant,
}

impl Status {
    pub fn leader() -> Status {
        Status::default()
    }

    pub fn follower_of(leader: &str) -> Status {
        Status {
            leader: Some(leader.to_string()),
            ..Status::default()
        }
    }

    pub fn info(&self, engine: &Engine) -> String {
        let last = engine.last_seq();
        let mut out = String::from("# Replication\r\n");
        let role = if self.leader.is_some() {
            "follower"
        } else {
            "leader"
        };
        let history = engine.history().unwrap_or_else(|| "none".into());
        let _ = write!(
            out,
            "role:{role}\r\nhistory:{history}\r\nlast_seq:{last}\r\ndurable_seq:{}\r\n",
            engine.durable_seq()
        );
        if let Some(leader) = &self.leader {
            let link = lock(&self.link);
            let _ = write!(
                out,
                "leader:{leader}\r\nleader_link:{}\r\nleader_seq:{}\r\nlag_writes:{}\r\nfull_copies:{}\r\ncopying:{}\r\n",
                if link.up { "up" } else { "down" },
                link.leader_seq,
                link.leader_seq.saturating_sub(last),
                link.full_copies,
                if engine.is_copying() { "yes" } else { "no" },
            );
        } else {
            let followers = lock(&self.followers);
            let _ = write!(out, "followers:{}\r\n", followers.len());
            for (i, f) in followers.values().enumerate() {
                let _ = write!(
                    out,
                    "follower{i}:addr={},acked_seq={},lag_writes={},last_ack_ms={}\r\n",
                    f.addr,
                    f.acked,
                    last.saturating_sub(f.acked),
                    f.last_ack.elapsed().as_millis(),
                );
            }
        }
        out
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Read and write files on a separate thread. A slow disk would otherwise hold
/// up all the connections that share a thread with this one.
async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> anyhow::Result<T> + Send + 'static,
) -> anyhow::Result<T> {
    tokio::task::spawn_blocking(f).await?
}

// ----- leader -------------------------------------------------------------

/// One of the leader's `MAX_FOLLOWERS` places, free again when dropped.
struct Place<'a>(&'a AtomicUsize);

impl Place<'_> {
    fn take(serving: &AtomicUsize) -> Option<Place<'_>> {
        let place = Place(serving);
        // If there was no room, dropping `place` undoes the addition.
        (serving.fetch_add(1, Ordering::Relaxed) < MAX_FOLLOWERS).then_some(place)
    }
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Leader: send one follower everything it is missing, then every new write,
/// until it disconnects.
pub async fn serve_follower(
    socket: TcpStream,
    engine: Arc<Engine>,
    status: &Status,
    last_seq: u64,
    history: Option<String>,
) -> anyhow::Result<()> {
    let addr = socket.peer_addr()?;
    let (mut rd, mut wr) = socket.into_split();
    let Some(_place) = Place::take(&status.serving) else {
        wr.write_all(b"-ERR too many followers\r\n").await?;
        bail!("refused a follower: there are {MAX_FOLLOWERS} already");
    };
    let db = Arc::clone(&engine);
    let source = blocking(move || Ok(db.source_for(last_seq, history.as_deref())?)).await?;
    let own_history = engine.history().context("a leader has a history")?;
    let mut log = match source {
        Source::Continue(log) => {
            info!(%addr, last_seq, "follower continues");
            wr.write_all(format!("+CONTINUE {own_history}\r\n").as_bytes())
                .await?;
            log
        }
        Source::Full {
            seq,
            until,
            mut snapshot,
            bytes,
            log,
        } => {
            info!(%addr, seq, bytes, "follower gets a full copy");
            let answer = format!("+FULLSYNC {own_history} {seq} {until} {bytes}\r\n");
            wr.write_all(answer.as_bytes()).await?;
            loop {
                let (file, chunk) = blocking(move || {
                    let mut chunk = Vec::with_capacity(256 * 1024);
                    (&mut snapshot).take(256 * 1024).read_to_end(&mut chunk)?;
                    Ok((snapshot, chunk))
                })
                .await?;
                if chunk.is_empty() {
                    break;
                }
                snapshot = file;
                wr.write_all(&chunk).await?;
            }
            log
        }
    };

    let id = status.next_id.fetch_add(1, Ordering::Relaxed);
    lock(&status.followers).insert(
        id,
        Follower {
            addr,
            acked: 0,
            last_ack: Instant::now(),
        },
    );
    let send = async {
        loop {
            let durable = engine.durable_seq();
            let mut message = vec![0; 12]; // room for the header
            if log.position() < durable {
                (log, message) = blocking(move || {
                    log.next_chunk(durable, &mut message)?;
                    Ok((log, message))
                })
                .await?;
            } else if let Ok(woken) = timeout(HEARTBEAT, engine.wait_beyond(durable)).await {
                woken?;
                continue;
            }
            let len = u32::try_from(message.len() - 12)?;
            message[..8].copy_from_slice(&durable.to_le_bytes());
            message[8..12].copy_from_slice(&len.to_le_bytes());
            wr.write_all(&message).await?;
        }
    };
    let receive_acks = async {
        loop {
            let seq = rd.read_u64_le().await?;
            if let Some(f) = lock(&status.followers).get_mut(&id) {
                f.acked = seq;
                f.last_ack = Instant::now();
            }
        }
    };
    // Whichever fails first ends both.
    let result: anyhow::Result<()> = tokio::select! {
        r = send => r,
        r = receive_acks => r,
    };
    lock(&status.followers).remove(&id);
    result
}

// ----- follower -----------------------------------------------------------

/// Follower: stay connected to the leader forever, copying its writes.
pub async fn follow(engine: Arc<Engine>, status: Arc<Status>) {
    let leader = status.leader.clone().expect("only followers call this");
    let mut last_error = String::new();
    loop {
        let Err(e) = sync(&leader, &engine, &status).await;
        lock(&status.link).up = false;
        // Log each problem once, not four times a second.
        let error = format!("{e:#}");
        if error != last_error {
            warn!(%leader, error, "not connected to the leader; retrying");
            last_error = error;
        }
        tokio::time::sleep(RETRY).await;
    }
}

async fn sync(
    leader: &str,
    engine: &Arc<Engine>,
    status: &Status,
) -> anyhow::Result<std::convert::Infallible> {
    let socket = timeout(LEADER_SILENT, TcpStream::connect(leader)).await??;
    socket.set_nodelay(true)?;
    let (rd, mut wr) = socket.into_split();
    let mut rd = BufReader::with_capacity(256 * 1024, rd);

    let seq = engine.last_seq().to_string();
    let history = engine.history().unwrap_or_else(|| "-".into());
    let request = format!(
        "*3\r\n$8\r\nREPLSYNC\r\n${}\r\n{seq}\r\n${}\r\n{history}\r\n",
        seq.len(),
        history.len()
    );
    wr.write_all(request.as_bytes()).await?;
    let mut answer = String::new();
    timeout(FIRST_ANSWER, (&mut rd).take(1024).read_line(&mut answer))
        .await
        .context("the leader did not answer")??;
    let words: Vec<_> = answer.split_whitespace().collect();
    match *words.as_slice() {
        ["+CONTINUE", id] => {
            if engine.history().as_deref() != Some(id) {
                engine.adopt_history(id)?;
            }
            info!(leader, after = seq, "following");
        }
        ["+FULLSYNC", id, seq, until, bytes] => {
            let (seq, until, bytes) = (seq.parse()?, until.parse()?, bytes.parse()?);
            info!(leader, seq, bytes, "receiving a full copy");
            receive_snapshot(&mut rd, engine, id, seq, until, bytes).await?;
            lock(&status.link).full_copies += 1;
            info!(leader, after = seq, until, "snapshot received; following");
        }
        [] => bail!("the leader hung up"),
        _ => bail!("unexpected answer: {}", answer.trim()),
    }

    // Whichever fails first ends both.
    tokio::select! {
        r = receive_records(&mut rd, engine, status) => r,
        r = send_acks(&mut wr, engine) => r,
    }
}

/// Tell the leader how far we are, whenever that changes and at least once per
/// heartbeat. Separate from receiving, so that one fsync can cover all the
/// messages that arrived during the previous one. (Waiting for an fsync after
/// each message made the follower fall further and further behind: the leader
/// sends about one message per fsync of its own.)
async fn send_acks(
    wr: &mut (impl AsyncWriteExt + Unpin),
    engine: &Engine,
) -> anyhow::Result<std::convert::Infallible> {
    loop {
        let seq = engine.durable_seq();
        engine.finish_copy()?;
        wr.write_all(&seq.to_le_bytes()).await?;
        if let Ok(woken) = timeout(HEARTBEAT, engine.wait_beyond(seq)).await {
            woken?;
        }
    }
}

/// Read one message, leaving its records in `records`, and return the leader's
/// position. The time limit is for each read, not for the whole message: a
/// large value on a slow link can take far longer than `LEADER_SILENT`, and
/// giving up on it would mean starting it again, forever.
async fn read_message(
    rd: &mut (impl AsyncReadExt + Unpin),
    records: &mut Vec<u8>,
) -> anyhow::Result<u64> {
    const SILENT: &str = "the leader went silent";
    let mut header = [0; 12];
    timeout(LEADER_SILENT, rd.read_exact(&mut header))
        .await
        .context(SILENT)??;
    let (leader_seq, len) = header.split_at(8);
    let leader_seq = u64::from_le_bytes(leader_seq.try_into()?);
    let len = u32::from_le_bytes(len.try_into()?) as usize;

    records.clear();
    while records.len() < len {
        let left = len - records.len();
        // Not all at once: a wrong length shouldn't make us reserve gigabytes.
        records.reserve(left.min(256 * 1024));
        let mut part = (&mut *rd).take(left as u64);
        let got = timeout(LEADER_SILENT, part.read_buf(records))
            .await
            .context(SILENT)??;
        ensure!(got > 0, "the leader hung up");
    }
    Ok(leader_seq)
}

async fn receive_records(
    rd: &mut (impl AsyncReadExt + Unpin),
    engine: &Engine,
    status: &Status,
) -> anyhow::Result<std::convert::Infallible> {
    let mut records = Vec::new();
    let mut unsynced = 0;
    loop {
        let leader_seq = read_message(rd, &mut records).await?;
        let mut rest = &records[..];
        let mut batch = Vec::new();
        while !rest.is_empty() {
            match decode_record(rest) {
                Ok(Some((record, len))) => {
                    batch.push(record);
                    rest = &rest[len..];
                }
                Ok(None) => bail!("bad data from the leader: a record is cut off"),
                Err(e) => bail!("bad data from the leader: {e}"),
            }
        }
        engine.replicate(batch)?;
        {
            let mut link = lock(&status.link);
            link.up = true;
            link.leader_seq = leader_seq;
        }
        let seq = engine.last_seq();
        engine.write_to_os(seq)?;
        // If our disk is slower than the leader's, stop reading now and then,
        // or the records waiting for it would fill the memory.
        unsynced += records.len();
        if unsynced > MAX_UNSYNCED {
            engine.wait_durable(seq).await?;
            unsynced = 0;
        }
    }
}

async fn receive_snapshot(
    rd: &mut (impl AsyncReadExt + Unpin),
    engine: &Arc<Engine>,
    history: &str,
    seq: u64,
    until: u64,
    bytes: u64,
) -> anyhow::Result<()> {
    // Recovery deletes `snapshot-*.tmp`, so a crash here leaves no litter.
    let path = engine.data_dir().join("snapshot-from-leader.tmp");
    let mut file = File::create(&path)?;
    let mut left = bytes;
    let mut chunk = Vec::with_capacity(256 * 1024);
    while left > 0 {
        chunk.clear();
        let want = left.min(256 * 1024);
        let mut part = (&mut *rd).take(want);
        let got = timeout(LEADER_SILENT, part.read_to_end(&mut chunk)).await?? as u64;
        ensure!(got == want, "the leader hung up during a full copy");
        (file, chunk) = blocking(move || {
            file.write_all(&chunk)?;
            Ok((file, chunk))
        })
        .await?;
        left -= got;
    }
    let (engine, history) = (Arc::clone(engine), history.to_string());
    blocking(move || {
        file.sync_all()?;
        engine.install_snapshot(&path, seq, until, &history)?;
        Ok(())
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    // With the clock paused, tokio skips ahead whenever everything is waiting,
    // so these take no real time.

    #[tokio::test(start_paused = true)]
    async fn a_large_message_may_take_longer_than_the_silence_limit() {
        let (mut leader, mut follower) = tokio::io::duplex(1024);
        tokio::spawn(async move {
            leader.write_all(&7u64.to_le_bytes()).await.unwrap();
            leader.write_all(&20_000u32.to_le_bytes()).await.unwrap();
            for _ in 0..20 {
                tokio::time::sleep(LEADER_SILENT / 2).await;
                leader.write_all(&[1; 1000]).await.unwrap();
            }
        });
        let mut records = vec![9; 5]; // left over from the previous message
        let seq = read_message(&mut follower, &mut records).await.unwrap();
        assert_eq!((seq, records), (7, vec![1; 20_000]));
    }

    #[tokio::test(start_paused = true)]
    async fn silence_in_the_middle_of_a_message_is_an_error() {
        let (mut leader, mut follower) = tokio::io::duplex(1024);
        leader.write_all(&7u64.to_le_bytes()).await.unwrap();
        leader.write_all(&100u32.to_le_bytes()).await.unwrap();
        leader.write_all(&[1; 50]).await.unwrap();
        let started = tokio::time::Instant::now();
        let result = read_message(&mut follower, &mut Vec::new()).await;
        assert!(result.unwrap_err().to_string().contains("silent"));
        assert_eq!(started.elapsed().as_secs(), LEADER_SILENT.as_secs());
    }
}
