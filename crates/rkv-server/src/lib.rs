//! rkv-server library: the network layer.
//!
//! In M0 this is a TCP echo server, the warm-up for async Rust and shared
//! state. M1 replaces the echo loop with a RESP parser and command dispatch.
//!
//! The logic lives in a library (not only `main.rs`) so integration tests can
//! start a real server on a random port and talk to it over TCP.

use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, info, warn};

/// Counters shared by every connection task.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Stats {
    pub connections: u64,
    pub bytes_echoed: u64,
}

/// `Arc<Mutex<Stats>>`, the standard way to share mutable state between tasks.
///
/// - `Arc` (atomically reference-counted pointer) gives several owners to one
///   heap value. Each task holds its own `Arc` clone; the `Stats` is freed
///   when the last clone is dropped. A plain reference would not work,
///   because a spawned task can outlive the function that spawned it, and the
///   compiler cannot prove the reference stays valid.
/// - `Mutex` makes mutation through that shared pointer safe: `Arc` alone
///   only hands out shared (`&`) access, and you need exclusive access to
///   write. `lock()` returns a guard that unlocks when it is dropped.
///
/// We use `std::sync::Mutex`, not `tokio::sync::Mutex`, because we never hold
/// the lock across an `.await`. The std one is faster, and tokio's own docs
/// recommend it for this case. (For two plain counters, `AtomicU64` would be
/// cheaper still. We use a Mutex here on purpose, as the exercise.)
pub type SharedStats = Arc<Mutex<Stats>>;

/// Accept connections forever, spawning one task per connection.
pub async fn serve(listener: TcpListener, stats: SharedStats) -> std::io::Result<()> {
    info!(addr = %listener.local_addr()?, "listening");
    loop {
        let (socket, peer) = listener.accept().await?;
        // Clone the Arc (bumps a counter; Stats itself is not copied) and
        // *move* the clone into the task. `async move` makes the task own
        // everything it uses, which `tokio::spawn` requires ('static).
        let stats = Arc::clone(&stats);
        tokio::spawn(async move {
            debug!(%peer, "connected");
            if let Err(e) = handle(socket, &stats).await {
                warn!(%peer, error = %e, "connection error");
            }
            debug!(%peer, "disconnected");
        });
    }
}

/// Echo bytes back until the client closes the connection.
async fn handle(mut socket: TcpStream, stats: &Mutex<Stats>) -> std::io::Result<()> {
    // The guard is a temporary, so it is dropped (unlocked) at the `;`.
    stats.lock().expect("stats mutex poisoned").connections += 1;

    let mut buf = vec![0u8; 4096];
    loop {
        // `read` borrows `buf` mutably only for the duration of this call.
        let n = socket.read(&mut buf).await?;
        if n == 0 {
            return Ok(()); // EOF: the client closed its side.
        }
        // Count before writing, so a client that has received the echo can
        // rely on the counter already being updated.
        stats.lock().expect("stats mutex poisoned").bytes_echoed += n as u64;
        socket.write_all(&buf[..n]).await?;
    }
}
