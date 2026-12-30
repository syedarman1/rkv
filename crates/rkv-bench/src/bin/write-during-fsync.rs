//! A small test: does `write()` to a file stall while another thread fsyncs it
//! (waits for the file's data to be on the disk)? Also measures the least one
//! write that survives power loss can take: `write` + fsync, back to back.
//!
//! This measurement is why the write-ahead log has its own thread
//! (docs/DESIGN.md, M2).
//! Run: `cargo run --release -p rkv-bench --bin write-during-fsync [dir]`

use std::fs::OpenOptions;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

const SAMPLES: usize = 2000;
const RECORD: [u8; 40] = [1; 40]; // about the size of a small SET record

fn percentiles(mut v: Vec<Duration>) -> (Duration, Duration) {
    v.sort();
    (v[v.len() / 2], v[v.len() * 99 / 100])
}

fn main() {
    let dir = std::env::args()
        .nth(1)
        .map(std::path::PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let path = dir.join(format!("rkv-write-during-fsync-{}", std::process::id()));
    let file = Arc::new(
        OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&path)
            .expect("open test file"),
    );

    let mut alone = Vec::with_capacity(SAMPLES);
    for _ in 0..SAMPLES {
        let t = Instant::now();
        (&*file).write_all(&RECORD).unwrap();
        alone.push(t.elapsed());
        std::thread::sleep(Duration::from_micros(200));
    }

    let stop = Arc::new(AtomicBool::new(false));
    let syncer = {
        let (file, stop) = (Arc::clone(&file), Arc::clone(&stop));
        std::thread::spawn(move || {
            let (mut n, mut total) = (0u32, Duration::ZERO);
            while !stop.load(Ordering::Relaxed) {
                let t = Instant::now();
                file.sync_data().unwrap(); // F_FULLFSYNC on macOS, fdatasync on Linux
                total += t.elapsed();
                n += 1;
            }
            (n, total)
        })
    };
    std::thread::sleep(Duration::from_millis(20));
    let mut during = Vec::with_capacity(SAMPLES);
    for _ in 0..SAMPLES {
        let t = Instant::now();
        (&*file).write_all(&RECORD).unwrap();
        during.push(t.elapsed());
        std::thread::sleep(Duration::from_micros(200));
    }
    stop.store(true, Ordering::Relaxed);
    let (n, total) = syncer.join().unwrap();

    let mut durable = Vec::with_capacity(SAMPLES / 4);
    for _ in 0..SAMPLES / 4 {
        let t = Instant::now();
        (&*file).write_all(&RECORD).unwrap();
        file.sync_data().unwrap();
        durable.push(t.elapsed());
    }
    let _ = std::fs::remove_file(&path);

    let (a50, a99) = percentiles(alone);
    let (w50, w99) = percentiles(durable);
    let (d50, d99) = percentiles(during);
    println!("file: {}", path.display());
    println!("write() with no fsync running:   p50 {a50:>10.1?}  p99 {a99:>10.1?}");
    println!("write() while fsync loops:       p50 {d50:>10.1?}  p99 {d99:>10.1?}");
    println!("write() + fsync, back to back:   p50 {w50:>10.1?}  p99 {w99:>10.1?}");
    println!(
        "fsync calls in the loop: {n}, mean {:.1?}",
        total / n.max(1)
    );
}
