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
use tracing::{debug, info, warn};

use crate::command::Command;
use crate::executor::Executor;
use crate::replication::Status;
use crate::resp::{Frame, Parser};

/// Read buffer size per connection. Large enough for a deep pipeline of small
/// commands in one `read` call.
const READ_BUF: usize = 16 * 1024;

/// How long to wait after a failed `accept`.
const ACCEPT_RETRY: Duration = Duration::from_millis(100);

/// Accept connections forever, spawning one task per connection.
///
/// Each task gets its own clone of the executor, which holds an `Arc<Engine>`:
/// shared ownership of one engine, which is freed when the last connection
/// and `main` let go of it.
pub async fn serve(
    listener: TcpListener,
    executor: Executor,
    status: Arc<Status>,
) -> std::io::Result<()> {
    info!(addr = %listener.local_addr()?, "listening");
    loop {
        // One client's trouble must not stop the server. `accept` can fail
        // because that client is already gone, or because we are out of file
        // descriptors. The pause gives other connections time to close, and
        // keeps us from spinning until they do.
        let (socket, peer) = match listener.accept().await {
            Ok(accepted) => accepted,
            Err(e) => {
                warn!(error = %e, "could not accept a connection");
                tokio::time::sleep(ACCEPT_RETRY).await;
                continue;
            }
        };
        // Small request/response traffic: send each reply right away instead
        // of letting Nagle's algorithm hold it back to batch with later ones.
        // On macOS this fails if the client has already hung up.
        if let Err(e) = socket.set_nodelay(true) {
            debug!(%peer, error = %e, "client left before it was served");
            continue;
        }
        let executor = executor.clone();
        let status = Arc::clone(&status);
        tokio::spawn(async move {
            debug!(%peer, "connected");
            if let Err(e) = handle(socket, &executor, &status).await {
                warn!(%peer, error = format!("{e:#}"), "connection closed");
            }
            debug!(%peer, "disconnected");
        });
    }
}

/// Serve one client until it disconnects.
///
/// Loop: run every complete request already in the read buffer, wait once
/// for all of that batch's writes to be durable, send all the replies with
/// one `write_all`, then read more. A client pipelining 16 SETs gets one
/// durability wait and one write syscall, not 16 of each.
async fn handle(mut socket: TcpStream, executor: &Executor, status: &Status) -> anyhow::Result<()> {
    let mut inbuf = BytesMut::with_capacity(READ_BUF);
    let mut outbuf = BytesMut::with_capacity(READ_BUF);
    let mut parser = Parser::new();

    loop {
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
        if !batch.is_empty() {
            let Some((replies, seq)) = executor.run(batch).await else {
                return Ok(()); // the single-writer thread died: hang up
            };
            for reply in &replies {
                reply.encode(&mut outbuf);
            }
            last_seq = seq;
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

        if let Some(e) = protocol_error {
            // Like Redis: report the protocol error, then hang up. We cannot
            // resynchronise with a client whose byte stream we no longer
            // understand.
            Frame::error(format!("ERR Protocol error: {e}")).encode(&mut outbuf);
            socket.write_all(&outbuf).await?;
            return Ok(());
        }
        if !outbuf.is_empty() {
            socket.write_all(&outbuf).await?;
            outbuf.clear();
        }
        // Make room, then read. `reserve` reuses the existing allocation
        // when it can and allocates a fresh one when parsed frames still
        // point into the old one.
        inbuf.reserve(READ_BUF);
        if socket.read_buf(&mut inbuf).await? == 0 {
            return Ok(()); // EOF: the client closed the connection.
        }
    }
}
