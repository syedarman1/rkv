use std::net::IpAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use clap::{Parser, ValueEnum};
use rkv_core::{Engine, FsyncPolicy, Options};
use rkv_server::executor::Executor;
use rkv_server::replication::{self, Status};
use tokio::net::TcpListener;
use tokio::signal::unix::{SignalKind, signal};

#[derive(Debug, Parser)]
#[command(
    version,
    about = "rkv: a key-value server that speaks the Redis protocol"
)]
struct Args {
    /// Address to listen on. Port 6380 so it does not clash with a local Redis
    /// on 6379. Use port 0 to let the OS pick one.
    #[arg(long, default_value = "127.0.0.1:6380")]
    addr: String,

    /// Directory for the write-ahead log and snapshots.
    #[arg(long, default_value = "data")]
    data_dir: PathBuf,

    /// When to fsync the WAL before acknowledging a write.
    #[arg(long, value_enum, default_value_t = Fsync::Always)]
    fsync: Fsync,

    /// With `--fsync batch`: how long to collect writes before each fsync.
    #[arg(long, default_value_t = 5)]
    fsync_interval_ms: u64,

    /// Snapshot once this many bytes of log have piled up (and the log is at
    /// least as big as the last snapshot). 0 turns snapshots off.
    #[arg(long, default_value_t = 64 << 20)]
    snapshot_log_bytes: u64,

    /// Number of independently locked parts the keys are split into.
    #[arg(long, default_value_t = rkv_core::DEFAULT_SHARDS)]
    shards: usize,

    /// Copy everything from the leader at this address (host:port), and refuse
    /// writes from clients. To promote a follower, restart it without this.
    #[arg(long, value_name = "HOST:PORT")]
    follower_of: Option<String>,

    /// Refuse connections beyond this many. Lowered automatically if the OS
    /// doesn't let us open enough files (see `ulimit -n`).
    #[arg(long, default_value_t = 10_000)]
    max_connections: usize,

    /// Run every command on one thread. Only for comparing designs in
    /// benchmarks.
    #[arg(long, hide = true)]
    single_writer: bool,
}

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Fsync {
    /// Every acknowledged write is on disk; concurrent writes share fsyncs.
    Always,
    /// Like always, but wait up to the interval to group more writes.
    Batch,
    /// Leave flushing to the OS: survives a process crash, not a power loss.
    Never,
}

// `anyhow::Result` is for applications: any error converts into it with `?`,
// and `.context(...)` adds a message. Libraries use typed `thiserror` enums
// instead, so callers can match on the variants.
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    let args = Args::parse();
    // `docker stop` and systemd send SIGTERM. In a container we are process 1,
    // where a signal without a handler is ignored, and Docker would wait ten
    // seconds and then kill us.
    let mut terminate = signal(SignalKind::terminate())?;

    let policy = match args.fsync {
        Fsync::Always => FsyncPolicy::Always,
        Fsync::Batch => FsyncPolicy::Batch(Duration::from_millis(args.fsync_interval_ms)),
        Fsync::Never => FsyncPolicy::Never,
    };
    let options = Options {
        fsync: policy,
        snapshot_log_bytes: (args.snapshot_log_bytes > 0).then_some(args.snapshot_log_bytes),
        shards: args.shards,
        follower: args.follower_of.is_some(),
    };
    let (engine, stats) = Engine::open(&args.data_dir, options)
        .with_context(|| format!("opening data dir {}", args.data_dir.display()))?;
    tracing::info!(
        snapshot_keys = stats.snapshot_keys,
        log_records = stats.records,
        keys = stats.keys,
        last_seq = stats.last_seq,
        torn_bytes_discarded = stats.discarded_bytes,
        elapsed_ms = stats.elapsed.as_secs_f64() * 1000.0,
        ?policy,
        "recovered"
    );
    let engine = Arc::new(engine);

    let max_connections = rkv_server::connection_limit(args.max_connections)?;
    if max_connections < args.max_connections {
        tracing::warn!(
            max_connections,
            "taking fewer connections: the open file limit is too low for {}",
            args.max_connections
        );
    }

    let listener = TcpListener::bind(&args.addr)
        .await
        .with_context(|| format!("binding {}", args.addr))?;
    let addr = listener.local_addr()?;
    if !only_this_machine(addr.ip()) {
        tracing::warn!(
            %addr,
            "other machines may be able to connect, and rkv has no password: \
             anyone who can reach this address can read, change and copy all the data"
        );
    }
    // One line on stdout so scripts and tests can find the port (logs go to
    // stderr).
    println!("rkv listening on {addr}");

    let executor = if args.single_writer {
        Executor::single_writer(Arc::clone(&engine))
    } else {
        Executor::Direct(Arc::clone(&engine))
    };
    let status = Arc::new(match &args.follower_of {
        Some(leader) => Status::follower_of(leader),
        None => Status::leader(),
    });
    if args.follower_of.is_some() {
        tokio::spawn(replication::follow(
            Arc::clone(&engine),
            Arc::clone(&status),
        ));
    }
    tokio::select! {
        res = rkv_server::serve(listener, executor, status, max_connections) => res.context("server failed")?,
        _ = tokio::signal::ctrl_c() => tracing::info!("shutting down"),
        _ = terminate.recv() => tracing::info!("shutting down"),
    }
    engine.shutdown(); // final fsync
    Ok(())
}

/// Whether only programs on this machine can connect to `ip`.
fn only_this_machine(ip: IpAddr) -> bool {
    ip.to_canonical().is_loopback() // canonical: ::ffff:127.0.0.1 is 127.0.0.1
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn knows_which_addresses_others_can_reach() {
        for ip in ["127.0.0.1", "127.0.0.2", "::1", "::ffff:127.0.0.1"] {
            assert!(only_this_machine(ip.parse().unwrap()), "{ip}");
        }
        for ip in ["0.0.0.0", "::", "192.168.1.5", "::ffff:10.0.0.1"] {
            assert!(!only_this_machine(ip.parse().unwrap()), "{ip}");
        }
    }
}
