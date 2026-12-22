//! Integration tests: start a real server on a random port and talk RESP to
//! it over TCP, checking the exact bytes that come back.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use rkv_core::{Engine, FsyncPolicy};
use rkv_server::executor::Executor;
use rkv_server::replication::Status;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Start a server on a random port with a fresh data dir. The dir is left in
/// the temp folder (each test gets a unique one); the OS cleans it up.
async fn start() -> SocketAddr {
    static N: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "rkv-it-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    let (engine, _) = Engine::open(&dir, FsyncPolicy::Always).unwrap();
    // Port 0: the OS picks a free port, so tests never collide.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(rkv_server::serve(
        listener,
        Executor::Direct(Arc::new(engine)),
        Arc::new(Status::leader()),
    ));
    addr
}

/// Encode a command the way real clients do: an array of bulk strings.
fn cmd(parts: &[&str]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", parts.len()).into_bytes();
    for p in parts {
        out.extend_from_slice(format!("${}\r\n{p}\r\n", p.len()).as_bytes());
    }
    out
}

/// Read exactly `want.len()` bytes and compare.
async fn expect(conn: &mut TcpStream, want: &[u8]) {
    let mut got = vec![0u8; want.len()];
    conn.read_exact(&mut got).await.unwrap();
    assert_eq!(String::from_utf8_lossy(&got), String::from_utf8_lossy(want));
}

async fn call(conn: &mut TcpStream, parts: &[&str], want: &[u8]) {
    conn.write_all(&cmd(parts)).await.unwrap();
    expect(conn, want).await;
}

#[tokio::test]
async fn all_m1_commands() {
    let mut c = TcpStream::connect(start().await).await.unwrap();
    call(&mut c, &["PING"], b"+PONG\r\n").await;
    call(&mut c, &["PING", "hey"], b"$3\r\nhey\r\n").await;
    call(&mut c, &["GET", "k"], b"$-1\r\n").await;
    call(&mut c, &["SET", "k", "v1"], b"+OK\r\n").await;
    call(&mut c, &["SET", "k", "v2"], b"+OK\r\n").await;
    call(&mut c, &["GET", "k"], b"$2\r\nv2\r\n").await;
    call(&mut c, &["EXISTS", "k", "x"], b":1\r\n").await;
    call(&mut c, &["DBSIZE"], b":1\r\n").await;
    call(&mut c, &["DEL", "k", "x"], b":1\r\n").await;
    call(&mut c, &["DBSIZE"], b":0\r\n").await;
}

#[tokio::test]
async fn errors_keep_the_connection_open() {
    let mut c = TcpStream::connect(start().await).await.unwrap();
    call(
        &mut c,
        &["GET"],
        b"-ERR wrong number of arguments for 'get' command\r\n",
    )
    .await;
    call(
        &mut c,
        &["NOPE"],
        b"-ERR unknown command 'NOPE', with args beginning with:\r\n",
    )
    .await;
    call(&mut c, &["PING"], b"+PONG\r\n").await;
}

#[tokio::test]
async fn binary_values_survive() {
    let mut c = TcpStream::connect(start().await).await.unwrap();
    c.write_all(b"*3\r\n$3\r\nSET\r\n$3\r\nbin\r\n$4\r\n\x00\r\n\xff\r\n")
        .await
        .unwrap();
    expect(&mut c, b"+OK\r\n").await;
    call(&mut c, &["GET", "bin"], b"$4\r\n\x00\r\n\xff\r\n").await;
}

#[tokio::test]
async fn pipelined_commands_get_replies_in_order() {
    let mut c = TcpStream::connect(start().await).await.unwrap();
    let mut batch = Vec::new();
    let mut want = Vec::new();
    for i in 0..500 {
        batch.extend(cmd(&["SET", &format!("key:{i}"), &format!("v{i}")]));
        want.extend_from_slice(b"+OK\r\n");
    }
    for i in 0..500 {
        batch.extend(cmd(&["GET", &format!("key:{i}")]));
        let v = format!("v{i}");
        want.extend(format!("${}\r\n{v}\r\n", v.len()).into_bytes());
    }
    // Write and read concurrently, so neither side's socket buffer fills
    // up and blocks the other.
    let (mut rd, mut wr) = c.split();
    let mut got = vec![0u8; want.len()];
    let (w, r) = tokio::join!(wr.write_all(&batch), rd.read_exact(&mut got));
    w.unwrap();
    r.unwrap();
    assert_eq!(got, want);
}

#[tokio::test]
async fn command_split_across_many_writes() {
    let mut c = TcpStream::connect(start().await).await.unwrap();
    for byte in cmd(&["SET", "slow", "drip"]) {
        c.write_all(&[byte]).await.unwrap();
        c.flush().await.unwrap();
    }
    expect(&mut c, b"+OK\r\n").await;
    call(&mut c, &["GET", "slow"], b"$4\r\ndrip\r\n").await;
}

#[tokio::test]
async fn inline_commands_work() {
    let mut c = TcpStream::connect(start().await).await.unwrap();
    c.write_all(b"PING\r\nSET a 1\nGET a\r\n").await.unwrap();
    expect(&mut c, b"+PONG\r\n+OK\r\n$1\r\n1\r\n").await;
}

#[tokio::test]
async fn protocol_error_replies_then_closes() {
    let mut c = TcpStream::connect(start().await).await.unwrap();
    c.write_all(b"*1\r\n$x\r\n").await.unwrap();
    let mut got = Vec::new();
    c.read_to_end(&mut got).await.unwrap(); // returns once the server closes
    assert_eq!(got, b"-ERR Protocol error: invalid bulk length\r\n");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_clients_share_one_database() {
    let addr = start().await;
    let tasks: Vec<_> = (0..16)
        .map(|client| {
            tokio::spawn(async move {
                let mut c = TcpStream::connect(addr).await.unwrap();
                for i in 0..100 {
                    call(&mut c, &["SET", &format!("c{client}:{i}"), "x"], b"+OK\r\n").await;
                }
            })
        })
        .collect();
    for t in tasks {
        t.await.unwrap();
    }
    let mut c = TcpStream::connect(addr).await.unwrap();
    call(&mut c, &["DBSIZE"], b":1600\r\n").await;
}
