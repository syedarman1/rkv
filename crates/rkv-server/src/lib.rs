//! rkv-server library: the network layer.
//!
//! Accepts TCP connections, parses RESP2 requests, runs them against the
//! engine and writes the replies back. The logic lives in a library (not only
//! `main.rs`) so integration tests can start a real server on a random port.

pub mod command;
pub mod executor;
pub mod replication;
pub mod resp;

use std::sync::Arc;
use std::time::Duration;

use bytes::BytesMut;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;
use tracing::{debug, info, warn};

use crate::command::Command;
use crate::executor::Executor;
use crate::replication::Status;
use crate::resp::{Frame, Parser};

/// Read buffer size per connection. Large enough to take in many small
/// commands with one `read` call.
const READ_BUF: usize = 16 * 1024;

/// A connection keeps a read buffer up to this size between requests.
const MAX_IDLE_BUF: usize = 256 * 1024;

/// Send replies once this many bytes are waiting, and send values of this size
/// straight from the store.
const SEND_AT: usize = 256 * 1024;

/// How long to wait after a failed `accept`.
const ACCEPT_RETRY: Duration = Duration::from_millis(100);

/// Files kept back for the database: log files, snapshots, and up to two for
/// each follower.
const RESERVED_FILES: usize = 32 + 2 * replication::MAX_FOLLOWERS;

/// Accept connections forever, spawning one task per connection.
///
/// Each task gets its own clone of the executor, which holds an `Arc<Engine>`:
/// shared ownership of one engine, which is freed when the last connection
/// and `main` let go of it.
///
/// Connections beyond `max_connections` get an error and are closed.
pub async fn serve(
    listener: TcpListener,
    executor: Executor,
    status: Arc<Status>,
    max_connections: usize,
) -> std::io::Result<()> {
    let places = Arc::new(Semaphore::new(max_connections));
    info!(addr = %listener.local_addr()?, "listening");
    loop {
        // One client's trouble must not stop the server. `accept` can fail
        // because that client is already gone, or because the OS won't let us
        // open more files and connections. The pause gives other connections
        // time to close, and keeps us from retrying nonstop until they do.
        let (socket, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(e) => {
                warn!(error = %e, "could not accept a connection");
                tokio::time::sleep(ACCEPT_RETRY).await;
                continue;
            }
        };
        // Send each reply right away. Otherwise the OS may hold a small one back
        // to send it together with later ones (Nagle's algorithm).
        // On macOS, asking for that fails if the client has already hung up.
        if let Err(e) = socket.set_nodelay(true) {
            debug!(%peer, error = %e, "client left before it was served");
            continue;
        }
        let Ok(place) = Arc::clone(&places).try_acquire_owned() else {
            debug!(%peer, "refused: too many connections");
            // The socket's own buffer is empty, so this can't be held up.
            let _ = socket.try_write(b"-ERR max number of clients reached\r\n");
            continue;
        };
        let executor = executor.clone();
        let status = Arc::clone(&status);
        tokio::spawn(async move {
            let _place = place; // free again when this task ends
            debug!(%peer, "connected");
            if let Err(e) = handle(socket, &executor, &status).await {
                warn!(%peer, error = format!("{e:#}"), "connection closed");
            }
            debug!(%peer, "disconnected");
        });
    }
}

/// How many connections we can take, at most `wanted`. The OS limits how many
/// files and connections a process may have open, and the database needs some
/// for itself: if it can't start a new log file, it has to stop taking writes.
///
/// Rust's standard library can't ask for that limit, so this finds out by
/// opening files. Call it before serving.
pub fn connection_limit(wanted: usize) -> std::io::Result<usize> {
    let file = std::fs::File::open("/dev/null")?;
    let open: Vec<_> = (0..wanted.saturating_add(RESERVED_FILES))
        .map_while(|_| file.try_clone().ok())
        .collect();
    // With a very low limit, share what there is.
    let free = open
        .len()
        .saturating_sub(RESERVED_FILES)
        .max(open.len() / 2);
    Ok(wanted.min(free).max(1))
}

/// Serve one client until it disconnects.
///
/// Loop: run every complete request already in the read buffer, wait once
/// for all of that batch's writes to be durable (safe on disk, or as safe as
/// `--fsync` promises), send all the replies (with one `write_all`, unless they
/// are large), then read more. A client that sends 16 SETs without waiting for
/// replies (pipelining) costs one such wait and one call to the OS to send, not
/// 16 of each.
async fn handle(mut socket: TcpStream, executor: &Executor, status: &Status) -> anyhow::Result<()> {
    let mut inbuf = BytesMut::with_capacity(READ_BUF);
    let mut outbuf = BytesMut::with_capacity(READ_BUF);
    let mut parser = Parser::new();
    let mut inbuf_grew = false;

    loop {
        // Checked before parsing, which takes requests off the front of the
        // buffer and makes it look smaller than it is.
        inbuf_grew |= inbuf.capacity() > MAX_IDLE_BUF;
        let mut batch = Vec::new();
        let mut protocol_error = None;
        loop {
            match parser.parse(&mut inbuf) {
                Ok(Some(frame)) => batch.push(match Command::from_frame(frame) {
                    // Answered here, because the engine doesn't know about
                    // connections.
                    Ok(Command::Info) => Err(Frame::Bulk(status.info(executor.engine()).into())),
                    other => other,
                }),
                Ok(None) => break,
                Err(e) => {
                    protocol_error = Some(e);
                    break;
                }
            }
        }
        if let [Ok(Command::ReplSync { last_seq, history })] = &batch[..]
            && !executor.engine().is_follower()
        {
            let engine = Arc::clone(executor.engine());
            let (seq, history) = (*last_seq, history.clone());
            return replication::serve_follower(socket, engine, status, seq, history).await;
        }
        let mut last_seq = None;
        let mut unsent = Vec::new();
        if !batch.is_empty() {
            let Some((replies, seq)) = executor.run(batch).await else {
                return Ok(()); // the single-writer thread died: hang up
            };
            (unsent, last_seq) = (replies, seq);
        }

        // Never acknowledge a write before it is durable. If durability
        // fails, hang up without sending the replies: the client sees an
        // error and must treat those writes as unknown, which is the truth.
        if let Some(seq) = last_seq
            && let Err(e) = executor.engine().wait_durable(seq).await
        {
            warn!(error = %e, "dropping connection: writes could not be made durable");
            return Ok(());
        }

        send(&mut socket, &mut outbuf, unsent).await?;
        if let Some(e) = protocol_error {
            // Like Redis: report the protocol error, then hang up. After bytes
            // we don't understand, we can't tell where the next command starts.
            Frame::error(format!("ERR Protocol error: {e}")).encode(&mut outbuf);
            socket.write_all(&outbuf).await?;
            return Ok(());
        }
        // Give the memory back after a large request, or every connection would
        // keep the largest buffer it ever needed.
        if inbuf_grew && inbuf.len() < READ_BUF {
            inbuf = BytesMut::from(&inbuf[..]);
            inbuf_grew = false;
        }
        // Make room, then read. `reserve` reuses the memory we have when it can,
        // and gets new memory when parsed commands still point into the old.
        inbuf.reserve(READ_BUF);
        if socket.read_buf(&mut inbuf).await? == 0 {
            return Ok(()); // the client closed the connection
        }
    }
}

/// Send `replies`, never holding more than about `SEND_AT` bytes of them in
/// `outbuf`. A short request can ask for a large value many times over. If we
/// put all the replies together first, one client that doesn't read them could
/// use up our memory. Until it is sent, a value is shared with the store.
async fn send(
    socket: &mut TcpStream,
    outbuf: &mut BytesMut,
    replies: Vec<Frame>,
) -> std::io::Result<()> {
    for reply in replies {
        match reply {
            Frame::Bulk(value) if value.len() >= SEND_AT => {
                resp::put_header(outbuf, b'$', value.len() as i64);
                socket.write_all(outbuf).await?;
                outbuf.clear();
                socket.write_all(&value).await?;
                outbuf.extend_from_slice(b"\r\n");
            }
            reply => reply.encode(outbuf),
        }
        if outbuf.len() >= SEND_AT {
            socket.write_all(outbuf).await?;
            outbuf.clear();
        }
    }
    if !outbuf.is_empty() {
        socket.write_all(outbuf).await?;
        outbuf.clear();
    }
    Ok(())
}
