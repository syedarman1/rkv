//! Crash test: write in a loop, `kill -9` the server at a random moment,
//! restart it, and check that every acknowledged write survived.
//!
//! Each run:
//! 1. Start the real `rkv-server` binary on a fresh data dir.
//! 2. Several client threads each run their own numbered sequence of SETs
//!    (some with an expiry), EXPIREs and DELs over a small set of keys. The
//!    server snapshots after every few KB of log, so kills land before,
//!    during and after snapshots.
//!    Each client records the number of its last *acknowledged* op.
//! 3. After a random delay, kill the server with SIGKILL. It gets no chance to
//!    clean up or to write out what it still has in memory.
//! 4. Restart on the same data dir and read every key.
//! 5. For each client, the recovered keys must equal the state after its
//!    last acknowledged op, or after one more op (a write the server may
//!    have logged but never got to acknowledge). Anything else fails the test:
//!    an acknowledged write that is gone, a deleted key that is back, a wrong
//!    expiry, or a key nobody wrote.
//!
//! Settings (env):
//!   CRASH_RUNS   number of kill/restart cycles (default 10; RESULTS.md uses 200)
//!   CRASH_FSYNC  always | batch | never  (default always)
//!   CRASH_SNAPSHOT_BYTES  log size that triggers a snapshot (default 2000)
//!
//! Run: `CRASH_RUNS=200 cargo test --release -p rkv-server --test crash -- --nocapture`

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

const CLIENTS: usize = 4;
const KEYS_PER_CLIENT: u64 = 20;

/// Expiries far longer than a run: this checks that they are remembered.
const SET_EX: &str = "5000";
const EXPIRE: &str = "9000";

/// The op a client performs at step `n`: mostly SETs, some with an expiry,
/// every 5th a DEL and every 7th an EXPIRE.
fn op(client: usize, n: u64) -> Vec<String> {
    let key = format!("c{client}:k{}", n % KEYS_PER_CLIENT);
    let value = format!("v{n}");
    let parts: &[&str] = if n % 5 == 4 {
        &["DEL", &key]
    } else if n % 7 == 6 {
        &["EXPIRE", &key, EXPIRE]
    } else if n % 3 == 2 {
        &["SET", &key, &value, "EX", SET_EX]
    } else {
        &["SET", &key, &value]
    };
    parts.iter().map(|p| p.to_string()).collect()
}

/// Key -> (value, the expiry it was given).
type State = HashMap<String, (String, Option<&'static str>)>;

/// Client `client`'s keys after ops `0..count`.
fn expected_state(client: usize, count: u64) -> State {
    let mut state = State::new();
    for n in 0..count {
        let op = op(client, n);
        let key = op[1].clone();
        match op[0].as_str() {
            "SET" => {
                let ttl = (op.len() > 3).then_some(SET_EX);
                state.insert(key, (op[2].clone(), ttl));
            }
            "DEL" => drop(state.remove(&key)),
            _ => {
                if let Some((_, ttl)) = state.get_mut(&key) {
                    *ttl = Some(EXPIRE);
                }
            }
        }
    }
    state
}

// ----- a tiny blocking RESP client --------------------------------------

struct Conn {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
}

impl Conn {
    fn connect(addr: &str) -> std::io::Result<Conn> {
        let stream = TcpStream::connect(addr)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(Duration::from_secs(10)))?;
        Ok(Conn {
            reader: BufReader::new(stream.try_clone()?),
            writer: stream,
        })
    }

    fn send(&mut self, parts: &[impl AsRef<str>]) -> std::io::Result<()> {
        let mut out = format!("*{}\r\n", parts.len());
        for p in parts.iter().map(AsRef::as_ref) {
            out.push_str(&format!("${}\r\n{p}\r\n", p.len()));
        }
        self.writer.write_all(out.as_bytes())
    }

    fn line(&mut self) -> std::io::Result<String> {
        let mut line = String::new();
        if self.reader.read_line(&mut line)? == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        Ok(line.trim_end().to_string())
    }

    /// Returns the bulk string reply, or None for a null reply.
    fn get(&mut self, key: &str) -> std::io::Result<Option<String>> {
        self.send(&["GET", key])?;
        let header = self.line()?;
        if header == "$-1" {
            return Ok(None);
        }
        let len: usize = header[1..].parse().expect("bulk header");
        let mut buf = vec![0; len + 2];
        self.reader.read_exact(&mut buf)?;
        buf.truncate(len);
        Ok(Some(String::from_utf8(buf).expect("utf8 value")))
    }
}

/// Which of the test's expiries a key has, judged by its remaining time.
fn get_ttl(conn: &mut Conn, key: &str) -> Option<&'static str> {
    conn.send(&["TTL", key]).unwrap();
    match conn.line().unwrap()[1..].parse::<i64>().unwrap() {
        -1 => None,
        4900..=5000 => Some(SET_EX),
        8900..=9000 => Some(EXPIRE),
        ttl => panic!("{key} has an impossible TTL {ttl}"),
    }
}

// ----- server process ----------------------------------------------------

fn snapshot_bytes() -> String {
    std::env::var("CRASH_SNAPSHOT_BYTES").unwrap_or_else(|_| "2000".into())
}

fn start_server(dir: &Path, fsync: &str) -> (Child, String) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_rkv-server"))
        .args(["--addr", "127.0.0.1:0", "--fsync", fsync, "--data-dir"])
        .arg(dir)
        .args(["--snapshot-log-bytes", &snapshot_bytes()])
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn rkv-server");
    let mut line = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut line)
        .expect("read listening line");
    let addr = line
        .trim()
        .strip_prefix("rkv listening on ")
        .unwrap_or_else(|| panic!("unexpected first line: {line:?}"))
        .to_string();
    (child, addr)
}

// ----- one kill/restart cycle ------------------------------------------

struct ClientResult {
    /// Number of ops acknowledged (ops 0..acked).
    acked: u64,
    /// Whether op `acked` was sent but its reply never arrived.
    in_flight: bool,
}

fn writer(addr: String, client: usize, stop: Arc<AtomicBool>) -> ClientResult {
    let mut conn = Conn::connect(&addr).expect("connect writer");
    let mut acked = 0;
    while !stop.load(Ordering::Relaxed) {
        let sent = conn.send(&op(client, acked));
        if sent.is_err() {
            return ClientResult {
                acked,
                in_flight: true,
            }; // may have reached the server
        }
        match conn.line() {
            Ok(reply) if reply == "+OK" || reply.starts_with(':') => acked += 1,
            Ok(reply) => panic!("client {client}: unexpected reply {reply:?}"),
            Err(_) => {
                return ClientResult {
                    acked,
                    in_flight: true,
                };
            }
        }
    }
    ClientResult {
        acked,
        in_flight: false,
    }
}

/// What one run did, to show the kills landed where they should.
#[derive(Default)]
struct RunResult {
    acked: u64,
    /// Restarted from a snapshot.
    had_snapshot: bool,
    /// Killed while a snapshot file was being written.
    mid_snapshot: bool,
}

fn one_run(run: usize, dir: &Path, fsync: &str) -> RunResult {
    let _ = std::fs::remove_dir_all(dir);
    let (mut server, addr) = start_server(dir, fsync);

    let stop = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..CLIENTS)
        .map(|c| {
            let (addr, stop) = (addr.clone(), Arc::clone(&stop));
            thread::spawn(move || writer(addr, c, stop))
        })
        .collect();

    let delay = Duration::from_millis(rand::random_range(50..400));
    thread::sleep(delay);
    server.kill().expect("SIGKILL server"); // Child::kill is SIGKILL on Unix
    server.wait().unwrap();
    stop.store(true, Ordering::Relaxed);
    let results: Vec<ClientResult> = writers.into_iter().map(|w| w.join().unwrap()).collect();

    let files: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();

    // Restart and verify.
    let (mut server, addr) = start_server(dir, fsync);
    let mut conn = Conn::connect(&addr).expect("connect verifier");
    let mut total_keys = 0;
    for (client, result) in results.iter().enumerate() {
        let got: State = (0..KEYS_PER_CLIENT)
            .filter_map(|k| {
                let key = format!("c{client}:k{k}");
                let value = conn.get(&key).unwrap()?;
                let ttl = get_ttl(&mut conn, &key);
                Some((key, (value, ttl)))
            })
            .collect();
        let exact = expected_state(client, result.acked);
        let plus_one = expected_state(client, result.acked + 1);
        let ok = got == exact || (result.in_flight && got == plus_one);
        assert!(
            ok,
            "run {run}: client {client} lost data (acked {} ops, in flight: {}, kill after {delay:?})\n\
             expected: {exact:?}\n\
             got:      {got:?}",
            result.acked, result.in_flight
        );
        total_keys += got.len();
    }
    conn.send(&["DBSIZE"]).unwrap();
    assert_eq!(
        conn.line().unwrap(),
        format!(":{total_keys}"),
        "run {run}: stray keys"
    );
    server.kill().unwrap();
    server.wait().unwrap();
    RunResult {
        acked: results.iter().map(|r| r.acked).sum(),
        had_snapshot: files.iter().any(|f| f.ends_with(".snap")),
        mid_snapshot: files.iter().any(|f| f.ends_with(".tmp")),
    }
}

fn temp_dir() -> PathBuf {
    std::env::temp_dir().join(format!("rkv-crash-{}", std::process::id()))
}

#[test]
fn kill_9_loses_no_acknowledged_writes() {
    let runs: usize = std::env::var("CRASH_RUNS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(10);
    let fsync = std::env::var("CRASH_FSYNC").unwrap_or_else(|_| "always".into());
    let dir = temp_dir();
    let started = Instant::now();
    let (mut acked_total, mut had_snapshot, mut mid_snapshot) = (0, 0, 0);
    for run in 0..runs {
        let result = one_run(run, &dir, &fsync);
        acked_total += result.acked;
        had_snapshot += usize::from(result.had_snapshot);
        mid_snapshot += usize::from(result.mid_snapshot);
    }
    let _ = std::fs::remove_dir_all(&dir);
    println!(
        "crash test: fsync={fsync} runs={runs} acknowledged_writes={acked_total} lost=0 \
         restarts_from_snapshot={had_snapshot} killed_mid_snapshot={mid_snapshot} elapsed={:.1}s",
        started.elapsed().as_secs_f64()
    );
}
