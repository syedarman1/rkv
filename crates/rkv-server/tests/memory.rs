//! How much memory a client can make the server use. Needs a real process,
//! since memory is measured per process.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

const MIB: usize = 1 << 20;

struct Server {
    child: Child,
    addr: String,
    dir: PathBuf,
}

impl Server {
    fn start(name: &str) -> Server {
        let dir = std::env::temp_dir().join(format!("rkv-mem-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut child = Command::new(env!("CARGO_BIN_EXE_rkv-server"))
            .args(["--addr", "127.0.0.1:0", "--fsync", "never", "--data-dir"])
            .arg(&dir)
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let addr = line.trim().strip_prefix("rkv listening on ").unwrap();
        Server {
            addr: addr.to_string(),
            child,
            dir,
        }
    }

    fn connect(&self) -> TcpStream {
        let conn = TcpStream::connect(&self.addr).unwrap();
        conn.set_read_timeout(Some(Duration::from_secs(30)))
            .unwrap();
        conn
    }

    /// Memory in use now, in MiB.
    fn memory(&self) -> usize {
        let pid = self.child.id().to_string();
        let out = Command::new("ps")
            .args(["-o", "rss=", "-p", &pid])
            .output()
            .unwrap();
        let kib: usize = String::from_utf8(out.stdout)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        kib / 1024
    }
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn set(conn: &mut TcpStream, value: &[u8]) {
    write!(conn, "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n${}\r\n", value.len()).unwrap();
    conn.write_all(value).unwrap();
    conn.write_all(b"\r\n").unwrap();
    let mut ok = [0; 5];
    conn.read_exact(&mut ok).unwrap();
    assert_eq!(&ok, b"+OK\r\n");
}

/// 400 replies of 1 MiB used to be put together in memory before the first
/// one was sent.
#[test]
fn unread_replies_do_not_pile_up() {
    let server = Server::start("replies");
    let mut conn = server.connect();
    let value = vec![b'x'; MIB];
    set(&mut conn, &value);

    conn.write_all("GET k\n".repeat(400).as_bytes()).unwrap();
    let mut peak = 0;
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(1) {
        peak = peak.max(server.memory());
        thread::sleep(Duration::from_millis(20));
    }
    assert!(peak < 100, "the server used {peak} MiB");

    // They all still arrive, whole.
    let mut want = format!("${MIB}\r\n").into_bytes();
    want.extend(value);
    want.extend(b"\r\n");
    let mut got = vec![0; want.len()];
    for _ in 0..400 {
        conn.read_exact(&mut got).unwrap();
        assert!(got == want);
    }
}
