use std::sync::{Arc, Mutex};

use anyhow::Context;
use clap::Parser;
use rkv_server::{Stats, serve};
use tokio::net::TcpListener;

#[derive(Debug, Parser)]
#[command(version, about = "rkv server")]
struct Args {
    /// Address to listen on. Port 6380 so it does not clash with a local Redis on 6379.
    #[arg(long, default_value = "127.0.0.1:6380")]
    addr: String,
}

// `#[tokio::main]` builds a multi-threaded runtime and runs this async fn on it.
// `anyhow::Result` is for applications: any error type converts into it with
// `?`, and `.context(...)` adds a human-readable message. Libraries (rkv-core)
// use a typed `thiserror` enum instead, so callers can match on the variants.
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    let args = Args::parse();

    let listener = TcpListener::bind(&args.addr)
        .await
        .with_context(|| format!("binding {}", args.addr))?;
    let stats = Arc::new(Mutex::new(Stats::default()));

    tokio::select! {
        res = serve(listener, Arc::clone(&stats)) => res.context("server failed")?,
        _ = tokio::signal::ctrl_c() => {
            let s = *stats.lock().expect("stats mutex poisoned");
            tracing::info!(connections = s.connections, bytes = s.bytes_echoed, "shutting down");
        }
    }
    Ok(())
}
