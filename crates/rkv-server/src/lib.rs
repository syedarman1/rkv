//! rkv-server library: the network layer.
//!
//! Accepts TCP connections, parses RESP2 requests, runs them against the
//! store and writes the replies back. The logic lives in a library (not only
//! `main.rs`) so integration tests can start a real server on a random port.

pub mod command;
pub mod resp;

use std::sync::{Arc, RwLock};

use bytes::BytesMut;
use rkv_core::MemStore;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, info, warn};

use crate::command::Command;
use crate::resp::{Frame, Parser};

/// The database shared by all connections.
///
/// M1 starts with the simplest design from the brief: one `RwLock` around
/// one `HashMap`. `Arc` gives every connection task an owning handle to it.
/// M4 measures this against sharded locks and a single-writer task.
pub type Db = Arc<RwLock<MemStore>>;

pub fn new_db() -> Db {
    Arc::new(RwLock::new(MemStore::new()))
}

/// Read buffer size per connection. Large enough for a deep pipeline of small
/// commands in one `read` call.
const READ_BUF: usize = 16 * 1024;

/// Accept connections forever, spawning one task per connection.
pub async fn serve(listener: TcpListener, db: Db) -> std::io::Result<()> {
    info!(addr = %listener.local_addr()?, "listening");
    loop {
        let (socket, peer) = listener.accept().await?;
        // Small request/response traffic: send each reply right away instead
        // of letting Nagle's algorithm hold it back to batch with later ones.
        socket.set_nodelay(true)?;
        let db = Arc::clone(&db);
        tokio::spawn(async move {
            debug!(%peer, "connected");
            if let Err(e) = handle(socket, &db).await {
                warn!(%peer, error = %e, "connection error");
            }
            debug!(%peer, "disconnected");
        });
    }
}

/// Serve one client until it disconnects.
///
/// Loop: run every complete request already in the read buffer, write all
/// their replies with one `write_all`, then read more. A client that
/// pipelines 16 commands in one packet gets 16 replies in one packet, so we
/// make one write syscall instead of 16.
async fn handle(mut socket: TcpStream, db: &RwLock<MemStore>) -> std::io::Result<()> {
    let mut inbuf = BytesMut::with_capacity(READ_BUF);
    let mut outbuf = BytesMut::with_capacity(READ_BUF);
    let mut parser = Parser::new();

    loop {
        loop {
            match parser.parse(&mut inbuf) {
                Ok(Some(frame)) => {
                    let reply = match Command::from_frame(frame) {
                        Ok(cmd) => cmd.execute(db),
                        Err(reply) => reply,
                    };
                    reply.encode(&mut outbuf);
                }
                Ok(None) => break,
                Err(e) => {
                    // Like Redis: report the protocol error, then hang up.
                    // We cannot resynchronise with a client whose byte stream
                    // we no longer understand.
                    Frame::error(format!("ERR Protocol error: {e}")).encode(&mut outbuf);
                    socket.write_all(&outbuf).await?;
                    return Ok(());
                }
            }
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
