//! Replication between real `rkv-server` processes.
//!
//! The random test kills leaders and followers with SIGKILL. Settings (env):
//!   REPL_RUNS   number of failovers (default 5; RESULTS.md uses 200)
//!   REPL_FSYNC  always | batch | never  (default always)
//!
//! Run: `REPL_RUNS=200 cargo test --release -p rkv-server --test replication random -- --nocapture`

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

const PATIENCE: Duration = Duration::from_secs(30);

struct Conn {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
}

impl Conn {
    fn open(addr: &str) -> std::io::Result<Conn> {
        let stream = TcpStream::connect(addr)?;
        stream.set_nodelay(true)?;
        stream.set_read_timeout(Some(PATIENCE))?;
        Ok(Conn {
            reader: BufReader::new(stream.try_clone()?),
            writer: stream,
        })
    }

    /// Send several commands at once and return their replies.
    fn try_all(&mut self, commands: &[Vec<String>]) -> std::io::Result<Vec<String>> {
        let mut out = String::new();
        for parts in commands {
            out.push_str(&format!("*{}\r\n", parts.len()));
            for p in parts {
                out.push_str(&format!("${}\r\n{p}\r\n", p.len()));
            }
        }
        self.writer.write_all(out.as_bytes())?;
        commands.iter().map(|_| self.reply()).collect()
    }

    /// One reply as text: a bulk string's contents, "(nil)", or the line.
    fn reply(&mut self) -> std::io::Result<String> {
        let mut line = String::new();
        if self.reader.read_line(&mut line)? == 0 {
            return Err(std::io::ErrorKind::UnexpectedEof.into());
        }
        let line = line.trim_end();
        match line.strip_prefix('$') {
            None => Ok(line.to_string()),
            Some("-1") => Ok("(nil)".into()),
            Some(len) => {
                let mut buf = vec![0; len.parse::<usize>().unwrap() + 2];
                self.reader.read_exact(&mut buf)?;
                buf.truncate(buf.len() - 2);
                Ok(String::from_utf8(buf).unwrap())
            }
        }
    }
}

fn words(command: &str) -> Vec<String> {
    command.split(' ').map(String::from).collect()
}

struct Server {
    child: Child,
    addr: String,
}

impl Server {
    fn start(dir: &Path, addr: &str, leader: Option<&str>, fsync: &str) -> Server {
        let mut command = Command::new(env!("CARGO_BIN_EXE_rkv-server"));
        command
            .args(["--addr", addr, "--fsync", fsync, "--data-dir"])
            .arg(dir)
            // Tiny, so that log segments disappear all the time.
            .args(["--snapshot-log-bytes", "20000"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(leader) = leader {
            command.args(["--follower-of", leader]);
        }
        let mut child = command.spawn().expect("spawn rkv-server");
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let Some(addr) = line.trim().strip_prefix("rkv listening on ") else {
            let _ = child.kill();
            let out = child.wait_with_output().unwrap();
            let log = String::from_utf8_lossy(&out.stderr);
            panic!("the server did not start: {}\n{log}", out.status);
        };
        let addr = addr.to_string();
        // Keep reading its log, or the pipe fills up and blocks the server.
        let mut log = child.stderr.take().unwrap();
        thread::spawn(move || std::io::copy(&mut log, &mut std::io::sink()));
        Server { child, addr }
    }

    fn run(&self, command: &str) -> String {
        self.run_all(&[words(command)]).remove(0)
    }

    fn run_all(&self, commands: &[Vec<String>]) -> Vec<String> {
        let mut conn = Conn::open(&self.addr).unwrap();
        conn.try_all(commands).unwrap()
    }

    fn info(&self, field: &str) -> String {
        let info = self.run("INFO");
        let line = info.lines().find_map(|l| l.strip_prefix(field));
        line.and_then(|l| l.strip_prefix(':'))
            .unwrap_or_else(|| panic!("no {field} in {info}"))
            .to_string()
    }

    fn seq(&self) -> u64 {
        self.info("last_seq").parse().unwrap()
    }

    /// Wait until this follower has everything `leader` has.
    fn catch_up(&self, leader: &Server) {
        let started = Instant::now();
        while self.info("history") != leader.info("history") || self.seq() != leader.seq() {
            assert!(
                started.elapsed() < PATIENCE,
                "stuck\nfollower: {}\nleader: {}",
                self.run("INFO"),
                leader.run("INFO")
            );
            thread::sleep(Duration::from_millis(5));
        }
    }

    /// SIGKILL: no shutdown code runs.
    fn kill(mut self) {
        self.stop();
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop();
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> TempDir {
        static N: AtomicU64 = AtomicU64::new(0);
        let n = N.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("rkv-repl-{}-{n}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        TempDir(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const ANY: &str = "127.0.0.1:0";

/// An address nobody listens on, for a server that must come back on it.
fn free_addr() -> String {
    let listener = TcpListener::bind(ANY).unwrap();
    listener.local_addr().unwrap().to_string()
}

fn sets(keys: std::ops::Range<u32>, value: &str) -> Vec<Vec<String>> {
    keys.map(|i| words(&format!("SET key:{i} {value}{i}")))
        .collect()
}

fn values(server: &Server, keys: u32) -> Vec<String> {
    let gets: Vec<_> = (0..keys).map(|i| words(&format!("GET key:{i}"))).collect();
    server.run_all(&gets)
}

#[test]
fn follower_copies_live_writes_and_refuses_its_own() {
    let (a, b) = (TempDir::new(), TempDir::new());
    let leader = Server::start(&a.0, ANY, None, "always");
    let follower = Server::start(&b.0, ANY, Some(&leader.addr), "always");
    leader.run_all(&sets(0..100, "v"));
    leader.run("DEL key:3");
    leader.run("EXPIRE key:4 1000");
    follower.catch_up(&leader);
    assert_eq!(values(&follower, 100), values(&leader, 100));
    assert_eq!(follower.run("GET key:3"), "(nil)");
    assert_eq!(follower.run("TTL key:4"), leader.run("TTL key:4"));

    for command in ["SET a 1", "DEL key:1", "EXPIRE key:1 5"] {
        assert!(follower.run(command).starts_with("-READONLY "));
    }
    assert_eq!(follower.info("role"), "follower");
    assert_eq!(leader.info("role"), "leader");
    assert_eq!(leader.info("followers"), "1");
    // Followers of followers aren't supported.
    assert!(follower.run("REPLSYNC 0 -").starts_with("-ERR "));
}

/// Each follower can hold a deleted snapshot and log file open, and so keep
/// their disk space in use. There used to be no limit on how many.
#[test]
fn a_leader_takes_only_so_many_followers() {
    let dir = TempDir::new();
    let leader = Server::start(&dir.0, ANY, None, "never");
    leader.run("SET a 1");
    let ask = || {
        let mut conn = Conn::open(&leader.addr).unwrap();
        let answer = conn.try_all(&[words("REPLSYNC 0 -")]).unwrap().remove(0);
        (conn, answer)
    };
    let mut followers: Vec<_> = (0..16).map(|_| ask()).collect();
    for (_, answer) in &followers {
        assert!(answer.starts_with("+CONTINUE "), "{answer}");
    }
    assert_eq!(ask().1, "-ERR too many followers");

    // One leaves, and its place is free again.
    followers.pop();
    let started = Instant::now();
    while !ask().1.starts_with("+CONTINUE ") {
        assert!(started.elapsed() < PATIENCE, "the place was never freed");
        thread::sleep(Duration::from_millis(5));
    }
}

/// The brief's catch-up test: a follower is down while 10,000 keys are
/// written, and ends up identical. Once from the log, once by full copy.
#[test]
fn restarted_follower_catches_up_on_10k_keys() {
    for full_copy in [false, true] {
        let (a, b) = (TempDir::new(), TempDir::new());
        let leader = Server::start(&a.0, ANY, None, "never");
        let follower = Server::start(&b.0, ANY, Some(&leader.addr), "never");
        leader.run("SET key:0 old");
        follower.catch_up(&leader);
        if !full_copy {
            // Stay connected for the first part, to get past its snapshots.
            leader.run_all(&sets(0..9_900, "early"));
            follower.catch_up(&leader);
        }
        follower.kill();
        leader.run_all(&sets(
            if full_copy { 0..10_000 } else { 9_900..10_000 },
            "v",
        ));
        if full_copy {
            // Until a snapshot has replaced the first log file, the leader can
            // still send everything from its log, and no copy is needed.
            let first_log = a.0.join(format!("wal-{:020}.log", 1));
            let started = Instant::now();
            while first_log.exists() {
                assert!(started.elapsed() < PATIENCE, "the log was never deleted");
                thread::sleep(Duration::from_millis(5));
            }
        }
        let follower = Server::start(&b.0, ANY, Some(&leader.addr), "never");
        follower.catch_up(&leader);
        assert_eq!(leader.run("DBSIZE"), ":10000");
        assert_eq!(follower.run("DBSIZE"), ":10000");
        assert_eq!(values(&follower, 10_000), values(&leader, 10_000));
        if full_copy {
            assert_eq!(follower.info("full_copies"), "1");
            let started = Instant::now();
            while follower.info("copying") != "no" {
                assert!(started.elapsed() < PATIENCE, "never finished its copy");
                thread::sleep(Duration::from_millis(5));
            }
        }
    }
}

#[test]
fn follower_reconnects_when_the_leader_comes_back() {
    let (a, b) = (TempDir::new(), TempDir::new());
    let addr = free_addr();
    let leader = Server::start(&a.0, &addr, None, "always");
    let follower = Server::start(&b.0, ANY, Some(&addr), "always");
    leader.run("SET a 1");
    follower.catch_up(&leader);
    leader.kill();
    assert_eq!(follower.run("GET a"), "1", "still answers reads");
    let leader = Server::start(&a.0, &addr, None, "always");
    leader.run("SET b 2");
    follower.catch_up(&leader);
    assert_eq!(follower.run("GET b"), "2");
    assert_eq!(follower.info("full_copies"), "0");
}

/// What `docker stop` does. `never` relies on it for its final fsync.
#[test]
fn sigterm_shuts_down_cleanly() {
    let dir = TempDir::new();
    let mut server = Server::start(&dir.0, ANY, None, "never");
    server.run("SET a 1");
    let pid = server.child.id().to_string();
    let sent = Command::new("kill").args(["-TERM", &pid]).status().unwrap();
    assert!(sent.success());
    assert!(server.child.wait().unwrap().success(), "exited by itself");
    let server = Server::start(&dir.0, ANY, None, "never");
    assert_eq!(server.run("GET a"), "1");
}

// ----- random kills and failovers -----------------------------------------

const CLIENTS: usize = 4;
const KEYS: u64 = 20;

/// The op client `c` performs at step `n`.
fn op(c: usize, n: u64) -> Vec<String> {
    let key = n % KEYS;
    if n % 5 == 4 {
        words(&format!("DEL c{c}:k{key}"))
    } else {
        words(&format!("SET c{c}:k{key} v{n}"))
    }
}

type State = BTreeMap<u64, String>;

fn state_after(c: usize, ops: u64) -> State {
    let mut state = State::new();
    // Older ops have been overwritten by the last round over the keys.
    for n in ops.saturating_sub(KEYS)..ops {
        match &op(c, n)[..] {
            [_, _, value] => drop(state.insert(n % KEYS, value.clone())),
            _ => drop(state.remove(&(n % KEYS))),
        }
    }
    state
}

fn read_state(server: &Server, c: usize) -> State {
    let gets: Vec<_> = (0..KEYS)
        .map(|k| words(&format!("GET c{c}:k{k}")))
        .collect();
    let values = server.run_all(&gets);
    (0..KEYS)
        .zip(values)
        .filter(|(_, v)| v != "(nil)")
        .collect()
}

/// Each run: a leader and a follower under load; the follower is sometimes
/// killed and restarted; then the leader is killed and the follower promoted.
///
/// 1. The new leader must hold, for every client, exactly the state after
///    some number of its ops: never a gap, a reordering or a mixture. Ops may
///    be missing from the end, since replication is asynchronous. That number
///    is reported.
/// 2. The old leader, with its own unreplicated writes, rejoins as a follower
///    while the new one takes writes, and must end up identical.
#[test]
fn random_kills_and_failovers() {
    let runs = std::env::var("REPL_RUNS").map_or(5, |s| s.parse().unwrap());
    let fsync = std::env::var("REPL_FSYNC").unwrap_or_else(|_| "always".into());
    let (mut acked_total, mut lost_total, mut lost_runs, mut lost_most) = (0, 0, 0, 0);
    let (mut follower_kills, mut full_copies, mut half_copied) = (0, 0, 0);
    let started = Instant::now();
    for run in 0..runs {
        let (a, b) = (TempDir::new(), TempDir::new());
        let old = Server::start(&a.0, ANY, None, &fsync);
        let mut follower = Server::start(&b.0, ANY, Some(&old.addr), &fsync);

        let stop = Arc::new(AtomicBool::new(false));
        let writers: Vec<_> = (0..CLIENTS)
            .map(|c| {
                let (addr, stop) = (old.addr.clone(), Arc::clone(&stop));
                thread::spawn(move || {
                    let mut conn = Conn::open(&addr).unwrap();
                    let mut acked = 0;
                    while !stop.load(Ordering::Relaxed) && conn.try_all(&[op(c, acked)]).is_ok() {
                        acked += 1;
                    }
                    acked
                })
            })
            .collect();
        let pause = |ms| thread::sleep(Duration::from_millis(rand::random_range(ms)));
        if rand::random_bool(0.5) {
            pause(0..150);
            full_copies += follower.info("full_copies").parse::<u64>().unwrap();
            follower.kill();
            follower_kills += 1;
            pause(0..50);
            follower = Server::start(&b.0, ANY, Some(&old.addr), &fsync);
        }
        // Not before the follower is connected, or there'd be nothing to test.
        while follower.info("leader_link") != "up" {
            thread::sleep(Duration::from_millis(1));
        }
        pause(0..150);
        full_copies += follower.info("full_copies").parse::<u64>().unwrap();
        old.kill();
        stop.store(true, Ordering::Relaxed);
        let acked: Vec<u64> = writers.into_iter().map(|w| w.join().unwrap()).collect();

        // Promote, as the failover guide says: once the link is down, the
        // follower has applied everything that reached it.
        while follower.info("leader_link") != "down" {
            thread::sleep(Duration::from_millis(1));
        }
        // The leader died during a full copy. The guide says to promote another
        // follower, and here there is none.
        if follower.info("copying") == "yes" {
            half_copied += 1;
            continue;
        }
        follower.kill();
        let new = Server::start(&b.0, ANY, None, &fsync);
        let mut lost = 0;
        for (c, &acked) in acked.iter().enumerate() {
            let got = read_state(&new, c);
            // One more than acknowledged: its reply may not have arrived.
            let ops = (0..=acked + 1).rev().find(|&n| state_after(c, n) == got);
            let ops = ops.unwrap_or_else(|| {
                panic!("run {run}: client {c} acked {acked}; no prefix of its ops gives {got:?}")
            });
            lost += acked.saturating_sub(ops);
        }
        acked_total += acked.iter().sum::<u64>();
        lost_total += lost;
        lost_runs += u64::from(lost > 0);
        lost_most = lost_most.max(lost);

        // The old leader rejoins.
        new.run_all(&sets(0..50, "after"));
        let old = Server::start(&a.0, ANY, Some(&new.addr), &fsync);
        new.run_all(&sets(50..100, "after"));
        old.catch_up(&new);
        full_copies += old.info("full_copies").parse::<u64>().unwrap();
        assert_eq!(old.run("DBSIZE"), new.run("DBSIZE"), "run {run}");
        assert_eq!(values(&old, 100), values(&new, 100), "run {run}");
        for c in 0..CLIENTS {
            assert_eq!(read_state(&old, c), read_state(&new, c), "run {run}");
        }
    }
    println!(
        "failover test: fsync={fsync} runs={runs} acknowledged_writes={acked_total} \
         missing_after_failover={lost_total} runs_with_missing={lost_runs} most_missing={lost_most} \
         follower_kills={follower_kills} full_copies={full_copies} not_promotable={half_copied} elapsed={:.1}s",
        started.elapsed().as_secs_f64()
    );
}
