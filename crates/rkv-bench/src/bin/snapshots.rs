//! What snapshots buy (restart time) and what they cost (write pauses).
//!
//!   cargo run --release -p rkv-bench --bin snapshots -- restart
//!   cargo run --release -p rkv-bench --bin snapshots -- pause
//!
//! Both use the engine directly, without the network. Keys are 11 bytes,
//! written in a scattered order.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use anyhow::Context;
use bytes::Bytes;
use clap::{Parser, Subcommand};
use hdrhistogram::Histogram;
use rkv_core::{Engine, FsyncPolicy, Options};

#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    what: What,
    #[arg(long, global = true, default_value_t = 1_000_000)]
    keys: u64,
    #[arg(long, global = true, default_value_t = 100)]
    value_bytes: usize,
    #[arg(long, global = true, default_value_t = 5)]
    runs: usize,
}

#[derive(Subcommand)]
enum What {
    /// Time `Engine::open` with and without a snapshot.
    Restart,
    /// Time individual SETs with and without a snapshot running.
    Pause,
    /// (Internal) Open a data dir once and print the time.
    Open { dir: PathBuf },
}

/// Snapshots only when the benchmark asks for one.
fn options(fsync: FsyncPolicy) -> Options {
    Options {
        snapshot_log_bytes: None,
        ..fsync.into()
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> anyhow::Result<TempDir> {
        let dir = std::env::temp_dir().join(format!("rkv-bench-{name}-{}", std::process::id()));
        std::fs::create_dir(&dir)?;
        Ok(TempDir(dir))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The key for write `i`. Multiplying by a prime visits every key once per
/// `keys` writes, but not in order.
fn key(i: u64, keys: u64) -> Bytes {
    Bytes::from(format!("key:{:07}", i.wrapping_mul(7_919) % keys))
}

fn fill(db: &Engine, args: &Args, writes: u64) -> anyhow::Result<()> {
    for i in 0..writes {
        let seq = db.set(
            key(i, args.keys),
            Bytes::from(vec![b'x'; args.value_bytes]),
            None,
        )?;
        db.write_to_os(seq)?; // as a server does before replying
    }
    Ok(())
}

fn dir_bytes(dir: &Path) -> anyhow::Result<u64> {
    let mut total = 0;
    for entry in std::fs::read_dir(dir)? {
        total += entry?.metadata()?.len();
    }
    Ok(total)
}

fn median(mut v: Vec<f64>) -> f64 {
    v.sort_by(f64::total_cmp);
    v[v.len() / 2]
}

/// Open `dir` in a fresh process each time, so no run benefits from memory that
/// an earlier one already set up. The OS still has the files in memory (its page
/// cache): this measures parsing and map building, not the disk.
fn time_open(name: &str, dir: &Path, args: &Args) -> anyhow::Result<()> {
    let mut times = Vec::new();
    let mut found = String::new();
    for _ in 0..args.runs {
        let out = Command::new(std::env::current_exe()?)
            .arg("open")
            .arg(dir)
            .output()?;
        anyhow::ensure!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let out = String::from_utf8(out.stdout)?;
        let (ms, rest) = out.trim().split_once(',').context("bad output")?;
        times.push(ms.parse::<f64>()?);
        found = rest.to_string();
    }
    let (min, max) = times
        .iter()
        .fold((f64::MAX, 0f64), |(a, b), &t| (a.min(t), b.max(t)));
    let mb = dir_bytes(dir)? as f64 / 1e6;
    println!(
        "{name},{found},{mb:.1},{:.0},{min:.0},{max:.0}",
        median(times)
    );
    Ok(())
}

fn restart(args: &Args) -> anyhow::Result<()> {
    println!("case,snapshot_keys,log_records,keys,disk_mb,open_ms_median,min,max");
    for writes_per_key in [1, 5] {
        let dir = TempDir::new("restart")?;
        let (db, _) = Engine::open(&dir.0, options(FsyncPolicy::Never))?;
        fill(&db, args, args.keys * writes_per_key)?;
        db.shutdown();
        drop(db);
        time_open(
            &format!("log only ({writes_per_key} writes/key)"),
            &dir.0,
            args,
        )?;
        if writes_per_key == 1 {
            continue;
        }
        let (db, _) = Engine::open(&dir.0, options(FsyncPolicy::Never))?;
        db.snapshot()?.context("no snapshot taken")?;
        time_after(db, "snapshot, empty log", &dir.0, args)?;
        // Just before the next automatic snapshot: the log is as big as the
        // snapshot. The most replay the default settings allow at this size.
        let (db, _) = Engine::open(&dir.0, options(FsyncPolicy::Never))?;
        fill(&db, args, args.keys)?;
        time_after(db, "snapshot + 1 write/key of log", &dir.0, args)?;
    }
    Ok(())
}

fn time_after(db: Engine, name: &str, dir: &Path, args: &Args) -> anyhow::Result<()> {
    drop(db); // releases the directory lock
    time_open(name, dir, args)
}

fn pause(args: &Args) -> anyhow::Result<()> {
    println!("fsync,phase,sets,p50_us,p99_us,p99.9_us,max_ms,shard_pause_ms,snapshot_ms");
    for (name, policy) in [
        ("never", FsyncPolicy::Never),
        ("always", FsyncPolicy::Always),
    ] {
        let dir = TempDir::new("pause")?;
        let (db, _) = Engine::open(&dir.0, options(policy))?;
        fill(&db, args, args.keys)?;
        drop(db);
        // Reopen, so the first snapshot is one taken after a restart.
        let (db, _) = Engine::open(&dir.0, options(policy))?;
        let report = |phase: &str, h: &Histogram<u64>, extra: String| {
            let us = |q| h.value_at_quantile(q) as f64 / 1e3;
            println!(
                "{name},{phase},{},{:.1},{:.1},{:.1},{:.1},{extra}",
                h.len(),
                us(0.5),
                us(0.99),
                us(0.999),
                h.max() as f64 / 1e6
            );
        };
        let idle = set_until(&db, args, |_| thread::sleep(Duration::from_secs(2)))?.1;
        report("no snapshot", &idle, ",".into());
        for run in 1..=args.runs {
            let (stats, h) = set_until(&db, args, |db| db.snapshot())?;
            let stats = stats?.context("no snapshot taken")?;
            let ms = |d: Duration| d.as_secs_f64() * 1e3;
            let extra = format!("{:.1},{:.0}", ms(stats.longest_pause), ms(stats.elapsed));
            report(&format!("snapshot {run}"), &h, extra);
        }
    }
    Ok(())
}

/// Time SETs one after another on this thread while `work` runs on another.
/// About 20,000 a second: enough to notice any pause, without filling the
/// disk's write queue.
fn set_until<T: Send>(
    db: &Engine,
    args: &Args,
    work: impl FnOnce(&Engine) -> T + Send,
) -> anyhow::Result<(T, Histogram<u64>)> {
    let done = AtomicBool::new(false);
    let mut h = Histogram::<u64>::new(3)?;
    let result = thread::scope(|s| {
        let worker = s.spawn(|| {
            let result = work(db);
            done.store(true, Ordering::Release);
            result
        });
        let mut i = 0;
        while !done.load(Ordering::Acquire) {
            let (k, v) = (key(i, args.keys), Bytes::from(vec![b'y'; args.value_bytes]));
            let t = Instant::now();
            let seq = db.set(k, v, None)?;
            db.write_to_os(seq)?;
            h.record(t.elapsed().as_nanos() as u64)?;
            while t.elapsed() < Duration::from_micros(50) {
                std::hint::spin_loop();
            }
            i += 1;
        }
        worker
            .join()
            .map_err(|_| anyhow::anyhow!("worker panicked"))
    })?;
    Ok((result, h))
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    match &args.what {
        What::Restart => restart(&args),
        What::Pause => pause(&args),
        What::Open { dir } => {
            let (_db, s) = Engine::open(dir, options(FsyncPolicy::Never))?;
            let ms = s.elapsed.as_secs_f64() * 1e3;
            println!("{ms},{},{},{}", s.snapshot_keys, s.records, s.keys);
            Ok(())
        }
    }
}
