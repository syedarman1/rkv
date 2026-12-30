//! Load generator for the concurrency comparison: many clients, each sending
//! a batch of random GETs and SETs, waiting for the replies, and repeating.
//!
//! Why not redis-benchmark: it sends one kind of command at a time, and the
//! designs differ most when reads and writes compete.
//!
//!   loadgen --addr 127.0.0.1:6380 --clients 1,8,32,128 --pipeline 16 --reads 80
//!
//! Prints one CSV line per client count: clients, commands per second, and the
//! p50 and p99 time for one batch in microseconds. (Half of the batches took
//! longer than p50, the median; 1 in 100 took longer than p99.)

use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use bytes::BytesMut;
use clap::Parser;
use hdrhistogram::Histogram;
use rkv_server::resp::{self, Frame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Parser, Clone)]
struct Args {
    #[arg(long)]
    addr: String,
    #[arg(long, value_delimiter = ',', default_value = "1,8,32,128")]
    clients: Vec<usize>,
    /// Commands per batch, sent together before waiting for the replies.
    #[arg(long, default_value_t = 1)]
    pipeline: usize,
    /// Percentage of GETs; the rest are SETs.
    #[arg(long, default_value_t = 80)]
    reads: u32,
    #[arg(long, default_value_t = 1.0)]
    seconds: f64,
    #[arg(long, default_value_t = 100_000)]
    keys: u32,
    #[arg(long, default_value_t = 100)]
    value_bytes: usize,
}

struct Client {
    socket: TcpStream,
    parser: resp::Parser,
    inbuf: BytesMut,
    out: Vec<u8>,
}

impl Client {
    async fn connect(addr: &str) -> anyhow::Result<Client> {
        let socket = TcpStream::connect(addr).await?;
        socket.set_nodelay(true)?;
        Ok(Client {
            socket,
            parser: resp::Parser::new(),
            inbuf: BytesMut::with_capacity(64 * 1024),
            out: Vec::new(),
        })
    }

    fn push(&mut self, parts: &[&[u8]]) {
        self.out.extend(format!("*{}\r\n", parts.len()).bytes());
        for p in parts {
            self.out.extend(format!("${}\r\n", p.len()).bytes());
            self.out.extend_from_slice(p);
            self.out.extend_from_slice(b"\r\n");
        }
    }

    /// Send everything pushed and wait for `n` replies.
    async fn round_trip(&mut self, n: usize) -> anyhow::Result<()> {
        self.socket.write_all(&self.out).await?;
        self.out.clear();
        for _ in 0..n {
            loop {
                match self.parser.parse(&mut self.inbuf)? {
                    Some(Frame::Error(e)) => bail!("server error: {e:?}"),
                    Some(_) => break,
                    None => {
                        self.inbuf.reserve(16 * 1024);
                        if self.socket.read_buf(&mut self.inbuf).await? == 0 {
                            bail!("server hung up");
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

fn key(i: u32) -> String {
    format!("key:{i:07}")
}

async fn client(args: Args, warm_until: Instant, end: Instant) -> anyhow::Result<Histogram<u64>> {
    let mut client = Client::connect(&args.addr).await?;
    let mut h = Histogram::new(3)?;
    let value = vec![b'x'; args.value_bytes];
    loop {
        for _ in 0..args.pipeline {
            let key = key(rand::random_range(0..args.keys));
            if rand::random_range(0..100) < args.reads {
                client.push(&[b"GET", key.as_bytes()]);
            } else {
                client.push(&[b"SET", key.as_bytes(), &value]);
            }
        }
        let started = Instant::now();
        client.round_trip(args.pipeline).await?;
        let now = Instant::now();
        if now >= end {
            return Ok(h);
        }
        if started >= warm_until {
            h.record((now - started).as_nanos() as u64)?;
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = Args::parse();

    // Fill every key first, so every GET finds a value.
    let mut c = Client::connect(&args.addr).await.context("connecting")?;
    let value = vec![b'x'; args.value_bytes];
    for i in 0..args.keys {
        c.push(&[b"SET", key(i).as_bytes(), &value]);
        if i % 1000 == 999 || i + 1 == args.keys {
            c.round_trip((i % 1000 + 1) as usize).await?;
        }
    }

    for &clients in &args.clients {
        let warm_until = Instant::now() + Duration::from_millis(200);
        let end = warm_until + Duration::from_secs_f64(args.seconds);
        let tasks: Vec<_> = (0..clients)
            .map(|_| tokio::spawn(client(args.clone(), warm_until, end)))
            .collect();
        let mut all = Histogram::<u64>::new(3)?;
        for t in tasks {
            all.add(t.await??)?;
        }
        println!(
            "{clients},{:.0},{:.1},{:.1}",
            all.len() as f64 * args.pipeline as f64 / args.seconds,
            all.value_at_quantile(0.50) as f64 / 1e3,
            all.value_at_quantile(0.99) as f64 / 1e3,
        );
    }
    Ok(())
}
