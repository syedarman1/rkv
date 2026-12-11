//! rkv-server library: the network layer.
//!
//! Accepts TCP connections, parses RESP2 requests, runs them against the
//! engine and writes the replies back. The logic lives in a library (not only
//! `main.rs`) so integration tests can start a real server on a random port.

pub mod command;
pub mod resp;

use std::sync::Arc;

use bytes::BytesMut;
use rkv_core::Engine;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, info, warn};

use crate::command::Command;
use crate::resp::{Frame, Parser};

/// Read buffer size per connection. Large enough for a deep pipeline of small
/// commands in one `read` call.
const READ_BUF: usize = 16 * 1024;

/// Accept connections forever, spawning one task per connection.
///
/// Each task gets its own `Arc<Engine>` clone: shared ownership of one
/// engine, which is freed when the last connection and `main` let go of it.
pub async fn serve(listener: TcpListener, engine: Arc<Engine>) -> std::io::Result<()> {
    info!(addr = %listener.local_addr()?, "listening");
    loop {
        let (socket, peer) = listener.accept().await?;
        // Small request/response traffic: send each reply right away instead
        // of letting Nagle's algorithm hold it back to batch with later ones.
        socket.set_nodelay(true)?;
        let engine = Arc::clone(&engine);
        tokio::spawn(async move {
            debug!(%peer, "connected");
            if let Err(e) = handle(socket, &engine).await {
                warn!(%peer, error = %e, "connection error");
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
async fn handle(mut socket: TcpStream, engine: &Engine) -> std::io::Result<()> {
    let mut inbuf = BytesMut::with_capacity(READ_BUF);
    let mut outbuf = BytesMut::with_capacity(READ_BUF);
    let mut parser = Parser::new();

    loop {
        let mut last_seq: Option<u64> = None;
        let mut protocol_error = None;
        loop {
            match parser.parse(&mut inbuf) {
                Ok(Some(frame)) => {
                    let (reply, seq) = match Command::from_frame(frame) {
                        Ok(cmd) => cmd.execute(engine),
                        Err(reply) => (reply, None),
                    };
                    // Sequence numbers only grow, so the last one in the
                    // batch covers all the others.
                    last_seq = seq.or(last_seq);
                    reply.encode(&mut outbuf);
                }
                Ok(None) => break,
                Err(e) => {
                    protocol_error = Some(e);
                    break;
                }
            }
        }

        // Never acknowledge a write before it is durable. If durability
        // fails, hang up without sending the replies: the client sees an
        // error and must treat those writes as unknown, which is the truth.
        if let Some(seq) = last_seq
            && let Err(e) = engine.wait_durable(seq).await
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
