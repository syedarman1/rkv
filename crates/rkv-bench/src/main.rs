//! rkv-bench: the programs that measure rkv.
//!
//! Each is its own program in `src/bin/`; `scripts/bench_*.sh` run most of them.
//! This one only lists them.

fn main() {
    eprintln!(
        "rkv-bench: choose a program with --bin: loadgen, replication, snapshots or write-during-fsync"
    );
    std::process::exit(2);
}
