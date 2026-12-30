//! What replication costs and how far followers lag, with real servers on
//! this machine.
//!
//!   cargo build --release && target/release/replication lag
//!   ... replication catch-up
//!   ... replication cost
//!
//! Prints CSV.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::{Context, bail, ensure};
use clap::{Parser, Subcommand};
use hdrhistogram::Histogram;

#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    what: What,
    #[arg(long, global = true, default_value_t = 3)]
    runs: usize,
}

#[derive(Subcommand)]
enum What {
    /// Time from the leader's OK until a follower shows the write.
    Lag,
    /// Time for a restarted follower to catch up with the leader.
    CatchUp,
    /// The leader's write throughput with 0, 1 and 2 followers.
    Cost,
}

struct Conn {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
}

impl Conn {
    fn open(addr: &str) -> anyhow::Result<Conn> {
        let stream = TcpStream::connect(addr)?;
        stream.set_nodelay(true)?;
        Ok(Conn {
            reader: BufReader::new(stream.try_clone()?),
            writer: stream,
        })
    }

    fn send(&mut self, parts: &[&str]) -> anyhow::Result<String> {
        let mut out = format!("*{}\r\n", parts.len());
        for p in parts {
            out.push_str(&format!("${}\r\n{p}\r\n", p.len()));
        }
        self.writer.write_all(out.as_bytes())?;
        self.reply()
    }

    fn reply(&mut self) -> anyhow::Result<String> {
        let mut line = String::new();
        self.reader.read_line(&mut line)?;
        let line = line.trim_end();
        match line.chars().next() {
            Some('$') if line != "$-1" => {
                let mut buf = vec![0; line[1..].parse::<usize>()? + 2];
                self.reader.read_exact(&mut buf)?;
                buf.truncate(buf.len() - 2);
                Ok(String::from_utf8(buf)?)
            }
            None | Some('-') => bail!("server said {line:?}"),
            _ => Ok(line.to_string()),
        }
    }

    fn seq(&mut self) -> anyhow::Result<u64> {
        let info = self.send(&["INFO"])?;
        let line = info.lines().find_map(|l| l.strip_prefix("last_seq:"));
        Ok(line.context("no last_seq in INFO")?.parse()?)
    }

    fn wait_for_seq(&mut self, seq: u64) -> anyhow::Result<()> {
        let started = Instant::now();
        while self.seq()? < seq {
            ensure!(started.elapsed().as_secs() < 60, "follower is stuck");
            thread::sleep(Duration::from_micros(500));
        }
        Ok(())
    }

    /// Write `n` keys with 100-byte values, 1000 at a time.
    fn fill(&mut self, n: u32) -> anyhow::Result<()> {
        let value = "x".repeat(100);
        for start in (0..n).step_by(1000) {
            let end = n.min(start + 1000);
            let mut out = String::new();
            for i in start..end {
                out.push_str(&format!(
                    "*3\r\n$3\r\nSET\r\n$11\r\nkey:{i:07}\r\n$100\r\n{value}\r\n"
                ));
            }
            self.writer.write_all(out.as_bytes())?;
            for _ in start..end {
                self.reply()?;
            }
        }
        Ok(())
    }
}

fn sibling(name: &str) -> anyhow::Result<PathBuf> {
    Ok(std::env::current_exe()?.with_file_name(name))
}

struct Server {
    child: Child,
    dir: PathBuf,
    addr: String,
    flags: Vec<String>,
}

impl Server {
    fn start(fsync: &str, snapshots: bool, leader: Option<&str>) -> anyhow::Result<Server> {
        static N: AtomicU64 = AtomicU64::new(0);
        let n = N.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("rkv-bench-repl-{}-{n}", std::process::id()));
        let mut flags = vec!["--fsync".to_string(), fsync.into()];
        if !snapshots {
            flags.extend(["--snapshot-log-bytes".into(), "0".into()]);
        }
        if let Some(leader) = leader {
            flags.extend(["--follower-of".into(), leader.into()]);
        }
        let (child, addr) = Server::spawn(&dir, &flags)?;
        Ok(Server {
            child,
            dir,
            addr,
            flags,
        })
    }

    fn spawn(dir: &PathBuf, flags: &[String]) -> anyhow::Result<(Child, String)> {
        let mut child = Command::new(sibling("rkv-server")?)
            .args(["--addr", "127.0.0.1:0", "--data-dir"])
            .arg(dir)
            .args(flags)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .context("build rkv-server first: cargo build --release")?;
        let mut line = String::new();
        BufReader::new(child.stdout.take().context("stdout")?).read_line(&mut line)?;
        let addr = line.trim().strip_prefix("rkv listening on ");
        Ok((child, addr.context("server did not start")?.to_string()))
    }

    fn stop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }

    fn restart(&mut self) -> anyhow::Result<()> {
        (self.child, self.addr) = Server::spawn(&self.dir, &self.flags)?;
        Ok(())
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        self.stop();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn lag(runs: usize) -> anyhow::Result<()> {
    println!("fsync,other_writers,run,probes,p50_ms,p99_ms,max_ms,leader_writes_per_sec");
    for run in 1..=runs {
        for fsync in ["always", "never"] {
            for writers in [0, 32] {
                let leader = Server::start(fsync, true, None)?;
                let follower = Server::start(fsync, true, Some(&leader.addr))?;
                let mut to = Conn::open(&leader.addr)?;
                let mut from = Conn::open(&follower.addr)?;
                to.send(&["SET", "warm", "up"])?;
                from.wait_for_seq(to.seq()?)?;

                let stop = Arc::new(AtomicBool::new(false));
                let load: Vec<_> = (0..writers)
                    .map(|w| {
                        let (addr, stop) = (leader.addr.clone(), Arc::clone(&stop));
                        thread::spawn(move || -> anyhow::Result<()> {
                            let mut conn = Conn::open(&addr)?;
                            let value = "x".repeat(100);
                            for i in 0u64.. {
                                if stop.load(Ordering::Relaxed) {
                                    break;
                                }
                                conn.send(&["SET", &format!("w{w}:{}", i % 1000), &value])?;
                            }
                            Ok(())
                        })
                    })
                    .collect();
                thread::sleep(Duration::from_millis(200));

                let mut h = Histogram::<u64>::new(3)?;
                let (first, started) = (to.seq()?, Instant::now());
                for i in 0.. {
                    if started.elapsed() > Duration::from_secs(2) {
                        break;
                    }
                    let value = i.to_string();
                    to.send(&["SET", "probe", &value])?;
                    let acked = Instant::now();
                    while from.send(&["GET", "probe"])? != value {}
                    h.record(acked.elapsed().as_nanos() as u64)?;
                    thread::sleep(Duration::from_millis(1));
                }
                let rate = (to.seq()? - first) as f64 / started.elapsed().as_secs_f64();
                stop.store(true, Ordering::Relaxed);
                for t in load {
                    t.join().expect("writer thread")?;
                }
                let ms = |q| h.value_at_quantile(q) as f64 / 1e6;
                println!(
                    "{fsync},{writers},{run},{},{:.3},{:.3},{:.3},{rate:.0}",
                    h.len(),
                    ms(0.5),
                    ms(0.99),
                    ms(1.0)
                );
            }
        }
    }
    Ok(())
}

fn catch_up(runs: usize) -> anyhow::Result<()> {
    println!("keys_missed,how,run,ms");
    for run in 1..=runs {
        for keys in [10_000, 1_000_000] {
            for how in ["log", "full copy"] {
                // Without snapshots the leader keeps its whole log. For the
                // full copy, we give the follower's old data an unknown history
                // ID. Only the follower's fsyncs matter here; filling the
                // leader with `always` would take a minute.
                let leader = Server::start("never", false, None)?;
                let mut follower = Server::start("always", false, Some(&leader.addr))?;
                let mut to = Conn::open(&leader.addr)?;
                to.send(&["SET", "warm", "up"])?;
                Conn::open(&follower.addr)?.wait_for_seq(1)?;
                follower.stop();
                if how == "full copy" {
                    std::fs::write(follower.dir.join("HISTORY"), "follower unrelated\n")?;
                }
                to.fill(keys)?;
                let last = to.seq()?;
                let started = Instant::now();
                follower.restart()?;
                Conn::open(&follower.addr)?.wait_for_seq(last)?;
                let ms = started.elapsed().as_secs_f64() * 1e3;
                println!("{keys},{how},{run},{ms:.1}");
            }
        }
    }
    Ok(())
}

fn cost(runs: usize) -> anyhow::Result<()> {
    println!("fsync,pipeline,followers,run,ops_per_sec,p50_us,p99_us,drain_ms");
    for run in 1..=runs {
        for (fsync, pipeline) in [("always", "1"), ("never", "1"), ("never", "16")] {
            for n in 0..=2 {
                let leader = Server::start(fsync, true, None)?;
                let followers = (0..n)
                    .map(|_| Server::start(fsync, true, Some(&leader.addr)))
                    .collect::<anyhow::Result<Vec<_>>>()?;
                let out = Command::new(sibling("loadgen")?)
                    .args(["--addr", &leader.addr, "--clients", "32", "--reads", "0"])
                    .args(["--pipeline", pipeline])
                    // loadgen fills all keys first; few are enough here.
                    .args(["--keys", "1000"])
                    .output()?;
                ensure!(out.status.success(), "loadgen failed");
                // How long until the followers have it all: their backlog.
                let stopped = Instant::now();
                let last = Conn::open(&leader.addr)?.seq()?;
                for f in &followers {
                    Conn::open(&f.addr)?.wait_for_seq(last)?;
                }
                let drain = stopped.elapsed().as_secs_f64() * 1e3;
                let line = String::from_utf8(out.stdout)?;
                let line = line.trim().split_once(',').context("loadgen output")?.1;
                println!("{fsync},{pipeline},{n},{run},{line},{drain:.1}");
            }
        }
    }
    Ok(())
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    match args.what {
        What::Lag => lag(args.runs),
        What::CatchUp => catch_up(args.runs),
        What::Cost => cost(args.runs),
    }
}
