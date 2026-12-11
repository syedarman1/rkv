//! Turning frames into commands, and running them against the store.

use bytes::Bytes;
use rkv_core::Engine;

use crate::resp::Frame;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Ping(Option<Bytes>),
    Get(Bytes),
    Set(Bytes, Bytes),
    Del(Vec<Bytes>),
    Exists(Vec<Bytes>),
    DbSize,
}

impl Command {
    /// Parse a request. Every request is an array of bulk strings: the
    /// command name, then its arguments. On failure, returns the error reply
    /// to send, worded like Redis's so client libraries recognise it.
    pub fn from_frame(frame: Frame) -> Result<Command, Frame> {
        let Frame::Array(items) = frame else {
            return Err(Frame::error(
                "ERR Protocol error: expected an array of bulk strings",
            ));
        };
        let mut args = Vec::with_capacity(items.len());
        for item in items {
            match item {
                Frame::Bulk(b) => args.push(b),
                _ => {
                    return Err(Frame::error(
                        "ERR Protocol error: expected an array of bulk strings",
                    ));
                }
            }
        }
        let mut args = args.into_iter();
        let Some(name) = args.next() else {
            return Err(Frame::error("ERR empty command"));
        };
        let args: Vec<Bytes> = args.collect();

        let is = |s: &str| name.eq_ignore_ascii_case(s.as_bytes());
        let arity_err = || {
            Frame::error(format!(
                "ERR wrong number of arguments for '{}' command",
                String::from_utf8_lossy(&name).to_lowercase()
            ))
        };

        // `match` on a slice pattern checks the argument count and binds the
        // arguments in one step.
        let cmd = if is("PING") {
            match args.as_slice() {
                [] => Command::Ping(None),
                [msg] => Command::Ping(Some(msg.clone())),
                _ => return Err(arity_err()),
            }
        } else if is("GET") {
            match args.as_slice() {
                [key] => Command::Get(key.clone()),
                _ => return Err(arity_err()),
            }
        } else if is("SET") {
            match args.as_slice() {
                [key, value] => Command::Set(key.clone(), value.clone()),
                // EX/PX/NX/XX options arrive in M3.
                [_, _, ..] => return Err(Frame::error("ERR syntax error")),
                _ => return Err(arity_err()),
            }
        } else if is("DEL") {
            if args.is_empty() {
                return Err(arity_err());
            }
            Command::Del(args)
        } else if is("EXISTS") {
            if args.is_empty() {
                return Err(arity_err());
            }
            Command::Exists(args)
        } else if is("DBSIZE") {
            if !args.is_empty() {
                return Err(arity_err());
            }
            Command::DbSize
        } else {
            return Err(unknown_command(&name, &args));
        };
        Ok(cmd)
    }

    /// Run the command against the engine and build its reply.
    ///
    /// Returns the reply and, for a write that changed something, its WAL
    /// sequence number. The caller must not send the reply until
    /// `engine.wait_durable(seq)` has succeeded: an "+OK" is a promise that
    /// the write survives a crash.
    ///
    /// Synchronous on purpose: the engine's locks are `std::sync` locks, and
    /// keeping this function free of `.await` guarantees no lock is ever held
    /// across one.
    pub fn execute(self, engine: &Engine) -> (Frame, Option<u64>) {
        match self {
            Command::Ping(None) => (Frame::Simple(Bytes::from_static(b"PONG")), None),
            Command::Ping(Some(msg)) => (Frame::Bulk(msg), None),
            Command::Get(key) => match engine.get(&key) {
                Some(value) => (Frame::Bulk(value), None),
                None => (Frame::Null, None),
            },
            Command::Set(key, value) => {
                // Copy key and value out of the connection's read buffer.
                // The parser's `Bytes` point into that buffer, and storing
                // them would keep the whole buffer (kilobytes) alive for as
                // long as a 3-byte value lives in the map. One small copy on
                // write is far cheaper than that memory overhead.
                let key = Bytes::copy_from_slice(&key);
                let value = Bytes::copy_from_slice(&value);
                match engine.set(key, value) {
                    Ok(seq) => (Frame::ok(), Some(seq)),
                    Err(e) => (Frame::error(format!("ERR {e}")), None),
                }
            }
            Command::Del(keys) => match engine.del(&keys) {
                Ok((n, seq)) => (Frame::Integer(n as i64), seq),
                Err(e) => (Frame::error(format!("ERR {e}")), None),
            },
            Command::Exists(keys) => {
                // Like Redis, a key named twice is counted twice.
                let n = keys.iter().filter(|k| engine.contains(k)).count();
                (Frame::Integer(n as i64), None)
            }
            Command::DbSize => (Frame::Integer(engine.len() as i64), None),
        }
    }
}

fn unknown_command(name: &[u8], args: &[Bytes]) -> Frame {
    let mut msg = format!(
        "ERR unknown command '{}', with args beginning with:",
        String::from_utf8_lossy(name)
    );
    for arg in args.iter().take(5) {
        msg.push_str(&format!(" '{}'", String::from_utf8_lossy(arg)));
    }
    Frame::error(msg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rkv_core::FsyncPolicy;

    struct TestDb {
        engine: Engine,
        dir: std::path::PathBuf,
    }

    impl TestDb {
        fn new(name: &str) -> TestDb {
            let dir = std::env::temp_dir().join(format!("rkv-cmd-{name}-{}", std::process::id()));
            let _ = std::fs::remove_dir_all(&dir);
            let (engine, _) = Engine::open(&dir, FsyncPolicy::Never).unwrap();
            TestDb { engine, dir }
        }
    }

    impl Drop for TestDb {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    fn req(parts: &[&str]) -> Frame {
        Frame::Array(
            parts
                .iter()
                .map(|p| Frame::Bulk(Bytes::copy_from_slice(p.as_bytes())))
                .collect(),
        )
    }

    fn run(db: &TestDb, parts: &[&str]) -> Frame {
        match Command::from_frame(req(parts)) {
            Ok(cmd) => cmd.execute(&db.engine).0,
            Err(reply) => reply,
        }
    }

    fn bulk(s: &str) -> Frame {
        Frame::Bulk(Bytes::copy_from_slice(s.as_bytes()))
    }

    #[test]
    fn basic_commands() {
        let db = TestDb::new("basic");
        assert_eq!(run(&db, &["PING"]), Frame::Simple("PONG".into()));
        assert_eq!(run(&db, &["ping", "hi"]), bulk("hi"));
        assert_eq!(run(&db, &["GET", "k"]), Frame::Null);
        assert_eq!(run(&db, &["SET", "k", "v"]), Frame::ok());
        assert_eq!(run(&db, &["get", "k"]), bulk("v"));
        assert_eq!(run(&db, &["EXISTS", "k", "k", "nope"]), Frame::Integer(2));
        assert_eq!(run(&db, &["DBSIZE"]), Frame::Integer(1));
        assert_eq!(run(&db, &["DEL", "k", "nope"]), Frame::Integer(1));
        assert_eq!(run(&db, &["DBSIZE"]), Frame::Integer(0));
    }

    #[test]
    fn only_changing_writes_return_a_sequence_number() {
        let db = TestDb::new("seq");
        let exec = |parts: &[&str]| {
            Command::from_frame(req(parts))
                .unwrap()
                .execute(&db.engine)
                .1
        };
        assert_eq!(exec(&["SET", "a", "1"]), Some(1));
        assert_eq!(exec(&["GET", "a"]), None);
        assert_eq!(exec(&["DEL", "missing"]), None);
        assert_eq!(exec(&["DEL", "a"]), Some(2));
    }

    #[test]
    fn arity_and_syntax_errors() {
        let db = TestDb::new("arity");
        assert_eq!(
            run(&db, &["GET"]),
            Frame::error("ERR wrong number of arguments for 'get' command")
        );
        assert_eq!(
            run(&db, &["Del"]),
            Frame::error("ERR wrong number of arguments for 'del' command")
        );
        assert_eq!(
            run(&db, &["SET", "k", "v", "EX", "10"]),
            Frame::error("ERR syntax error")
        );
        assert_eq!(
            run(&db, &["FLUSHALL", "now"]),
            Frame::error("ERR unknown command 'FLUSHALL', with args beginning with: 'now'")
        );
    }

    #[test]
    fn rejects_non_array_and_non_bulk_requests() {
        assert!(Command::from_frame(Frame::Simple("PING".into())).is_err());
        assert!(Command::from_frame(Frame::Array(vec![Frame::Integer(1)])).is_err());
        assert!(Command::from_frame(Frame::Array(vec![])).is_err());
    }

    #[test]
    fn set_copies_out_of_the_read_buffer() {
        let db = TestDb::new("copy");
        let big = Bytes::from(vec![b'x'; 4096]);
        let value = big.slice(0..3); // like a parsed value inside a read buffer
        Command::Set(Bytes::from_static(b"k"), value.clone()).execute(&db.engine);
        let stored = db.engine.get(b"k").unwrap();
        assert_eq!(stored, value);
        assert_ne!(stored.as_ptr(), value.as_ptr(), "value must be copied");
    }
}
