//! Integration test: start a real server on a random port and talk to it over TCP.

use std::sync::{Arc, Mutex};

use rkv_server::{Stats, serve};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn start() -> (std::net::SocketAddr, rkv_server::SharedStats) {
    // Port 0 asks the OS for any free port, so tests never collide.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stats = Arc::new(Mutex::new(Stats::default()));
    tokio::spawn(serve(listener, Arc::clone(&stats)));
    (addr, stats)
}

/// Takes `msg` by value (owned `Vec`), so a spawned task can own it.
/// `tokio::spawn` needs `'static` data, and a borrowed `&[u8]` from the caller
/// is not `'static`.
async fn round_trip(addr: std::net::SocketAddr, msg: Vec<u8>) -> Vec<u8> {
    let c = TcpStream::connect(addr).await.unwrap();
    // Write and read at the same time. Writing everything first could
    // deadlock on a large payload: the server blocks writing its echo because
    // our receive buffer is full, while we block writing because its receive
    // buffer is full. `into_split` gives two owned halves we can drive at once.
    let (mut rd, mut wr) = c.into_split();
    let mut got = vec![0u8; msg.len()];
    let (w, r) = tokio::join!(wr.write_all(&msg), rd.read_exact(&mut got));
    w.unwrap();
    r.unwrap();
    got
}

#[tokio::test]
async fn echoes_bytes_back() {
    let (addr, _) = start().await;
    assert_eq!(
        round_trip(addr, b"hello rkv\r\n".to_vec()).await,
        b"hello rkv\r\n"
    );
}

#[tokio::test]
async fn echoes_payload_larger_than_buffer() {
    let (addr, _) = start().await;
    let big: Vec<u8> = (0..100_000u32).map(|i| (i % 251) as u8).collect();
    assert_eq!(round_trip(addr, big.clone()).await, big);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_clients_share_stats() {
    let (addr, stats) = start().await;
    let tasks: Vec<_> = (0..16)
        .map(|i| tokio::spawn(round_trip(addr, format!("client-{i:02}").into_bytes())))
        .collect();
    for (i, t) in tasks.into_iter().enumerate() {
        assert_eq!(t.await.unwrap(), format!("client-{i:02}").into_bytes());
    }
    let s = *stats.lock().unwrap();
    assert_eq!(s.connections, 16);
    assert_eq!(s.bytes_echoed, 16 * "client-00".len() as u64);
}
