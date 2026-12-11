use anyhow::Context;
use clap::Parser;
use tokio::net::TcpListener;

#[derive(Debug, Parser)]
#[command(
    version,
    about = "rkv: a key-value server that speaks the Redis protocol"
)]
struct Args {
    /// Address to listen on. Port 6380 so it does not clash with a local Redis on 6379.
    #[arg(long, default_value = "127.0.0.1:6380")]
    addr: String,
}

// `anyhow::Result` is for applications: any error converts into it with `?`,
// and `.context(...)` adds a message. Libraries use typed `thiserror` enums
// instead, so callers can match on the variants.
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    let args = Args::parse();

    let listener = TcpListener::bind(&args.addr)
        .await
        .with_context(|| format!("binding {}", args.addr))?;
    let db = rkv_server::new_db();

    tokio::select! {
        res = rkv_server::serve(listener, db) => res.context("server failed")?,
        _ = tokio::signal::ctrl_c() => tracing::info!("shutting down"),
    }
    Ok(())
}
