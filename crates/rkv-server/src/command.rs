//! Turning requests into commands, and running them against the engine. A
//! request arrives as a frame, one value of the Redis protocol (`resp.rs`).

use bytes::Bytes;
use rkv_core::{Engine, EngineError, now_ms};

use crate::resp::{Frame, parse_int};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Ping(Option<Bytes>),
    Get(Bytes),
    /// Key, value, and seconds to live if `EX` was given.
    Set(Bytes, Bytes, Option<u64>),
    /// Key and seconds from now; zero or less deletes the key.
    Expire(Bytes, i64),
    Ttl(Bytes),
    Del(Vec<Bytes>),
    Exists(Vec<Bytes>),
    DbSize,
    Info,
    /// A follower asking for every write after `last_seq`. See
    /// `replication.rs`; handled by the connection, not by `execute`.
    ReplSync {
        last_seq: u64,
        history: Option<String>,
    },
}

impl Command {
    /// Parse a request. Every request is an array of bulk strings (the
    /// protocol's strings that can hold any bytes): the command name, then its
    /// arguments. On failure, returns the error reply to send, worded like
    /// Redis's so client libraries recognise it.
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
        let wrong_arg_count = || {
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
                _ => return Err(wrong_arg_count()),
            }
        } else if is("GET") {
            match args.as_slice() {
                [key] => Command::Get(key.clone()),
                _ => return Err(wrong_arg_count()),
            }
        } else if is("SET") {
            match args.as_slice() {
                [key, value] => Command::Set(key.clone(), value.clone(), None),
                [key, value, opt, secs] if opt.eq_ignore_ascii_case(b"EX") => {
                    let secs = u64::try_from(int(secs)?)
                        .ok()
                        .filter(|&s| s > 0 && expire_at(s).is_some())
                        .ok_or_else(|| invalid_expire("set"))?;
                    Command::Set(key.clone(), value.clone(), Some(secs))
                }
                // PX, NX, XX and the rest are not supported.
                [_, _, ..] => return Err(Frame::error("ERR syntax error")),
                _ => return Err(wrong_arg_count()),
            }
        } else if is("EXPIRE") {
            match args.as_slice() {
                [key, secs] => {
                    let secs = int(secs)?;
                    let out_of_range = match u64::try_from(secs) {
                        Ok(secs) => expire_at(secs).is_none(),
                        Err(_) => secs.checked_mul(1000).is_none(),
                    };
                    if out_of_range {
                        return Err(invalid_expire("expire"));
                    }
                    Command::Expire(key.clone(), secs)
                }
                // Redis's NX/XX/GT/LT flags are not supported.
                [_, _, ..] => return Err(Frame::error("ERR syntax error")),
                _ => return Err(wrong_arg_count()),
            }
        } else if is("TTL") {
            match args.as_slice() {
                [key] => Command::Ttl(key.clone()),
                _ => return Err(wrong_arg_count()),
            }
        } else if is("DEL") {
            if args.is_empty() {
                return Err(wrong_arg_count());
            }
            Command::Del(args)
        } else if is("EXISTS") {
            if args.is_empty() {
                return Err(wrong_arg_count());
            }
            Command::Exists(args)
        } else if is("DBSIZE") {
            if !args.is_empty() {
                return Err(wrong_arg_count());
            }
            Command::DbSize
        } else if is("INFO") {
            // There is only one section, so a section name changes nothing.
            Command::Info
        } else if is("REPLSYNC") {
            let [seq, history] = args.as_slice() else {
                return Err(wrong_arg_count());
            };
            let history = String::from_utf8_lossy(history).into_owned();
            Command::ReplSync {
                last_seq: u64::try_from(int(seq)?)
                    .map_err(|_| Frame::error("ERR the write number can't be negative"))?,
                history: (history != "-").then_some(history),
            }
        } else {
            return Err(unknown_command(&name, &args));
        };
        Ok(cmd)
    }

    /// Run the command against the engine and build its reply.
    ///
    /// Returns the reply and, for a write that changed something, its
    /// sequence number in the log. The caller must not send the reply until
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
            Command::Set(key, value, secs) => {
                // Copy key and value out of the connection's read buffer.
                // The parser's `Bytes` point into that buffer, and storing
                // them would keep the whole buffer (kilobytes) alive for as
                // long as a 3-byte value lives in the map. One small copy on
                // write is far cheaper than that memory overhead.
                let key = Bytes::copy_from_slice(&key);
                let value = Bytes::copy_from_slice(&value);
                match engine.set(key, value, secs.and_then(expire_at)) {
                    Ok(seq) => (Frame::ok(), Some(seq)),
                    Err(e) => (engine_error(&e), None),
                }
            }
            Command::Expire(key, secs) => {
                let at = match u64::try_from(secs) {
                    Ok(secs) => expire_at(secs).unwrap_or(u64::MAX),
                    Err(_) => 0, // negative: already in the past
                };
                match engine.expire(&key, at) {
                    Ok(seq) => (Frame::Integer(seq.is_some().into()), seq),
                    Err(e) => (engine_error(&e), None),
                }
            }
            Command::Ttl(key) => {
                let reply = match engine.expiry(&key) {
                    None => -2,
                    Some(None) => -1,
                    // Rounded to the nearest second, as Redis does.
                    Some(Some(at)) => (at.saturating_sub(now_ms()) + 500) as i64 / 1000,
                };
                (Frame::Integer(reply), None)
            }
            Command::Del(keys) => match engine.del(&keys) {
                Ok((n, seq)) => (Frame::Integer(n as i64), seq),
                Err(e) => (engine_error(&e), None),
            },
            Command::Exists(keys) => {
                // Like Redis, a key named twice is counted twice.
                let n = keys.iter().filter(|k| engine.contains(k)).count();
                (Frame::Integer(n as i64), None)
            }
            Command::DbSize => (Frame::Integer(engine.len() as i64), None),
            Command::Info => (Frame::error("ERR INFO is not available here"), None),
            Command::ReplSync { .. } if engine.is_follower() => (
                Frame::error("ERR this server is a follower; follow its leader instead"),
                None,
            ),
            Command::ReplSync { .. } => (
                Frame::error("ERR send REPLSYNC by itself, not together with other commands"),
                None,
            ),
        }
    }
}

/// Client libraries look for Redis's READONLY code to find out that they are
/// talking to a follower (Redis calls it a replica).
fn engine_error(e: &EngineError) -> Frame {
    match e {
        EngineError::ReadOnly => {
            Frame::error("READONLY You can't write against a read only replica.")
        }
        _ => Frame::error(format!("ERR {e}")),
    }
}

/// Seconds from now as an absolute time, or `None` if it is out of range.
fn expire_at(secs: u64) -> Option<u64> {
    let at = secs.checked_mul(1000)?.checked_add(now_ms())?;
    (at <= i64::MAX as u64).then_some(at)
}

fn invalid_expire(command: &str) -> Frame {
    Frame::error(format!("ERR invalid expire time in '{command}' command"))
}

fn int(arg: &[u8]) -> Result<i64, Frame> {
    parse_int(arg).map_err(|_| Frame::error("ERR value is not an integer or out of range"))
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
    fn expiry_commands() {
        let db = TestDb::new("expiry");
        let int = Frame::Integer;
        assert_eq!(run(&db, &["TTL", "k"]), int(-2));
        assert_eq!(run(&db, &["EXPIRE", "k", "10"]), int(0));
        assert_eq!(run(&db, &["SET", "k", "v", "ex", "100"]), Frame::ok());
        assert_eq!(run(&db, &["TTL", "k"]), int(100));
        assert_eq!(run(&db, &["SET", "k", "v"]), Frame::ok());
        assert_eq!(run(&db, &["TTL", "k"]), int(-1), "plain SET clears it");
        assert_eq!(run(&db, &["EXPIRE", "k", "50"]), int(1));
        assert_eq!(run(&db, &["TTL", "k"]), int(50));
        assert_eq!(run(&db, &["EXPIRE", "k", "-1"]), int(1));
        assert_eq!(run(&db, &["EXISTS", "k"]), int(0));

        let not_int = Frame::error("ERR value is not an integer or out of range");
        let bad_set = Frame::error("ERR invalid expire time in 'set' command");
        let bad_expire = Frame::error("ERR invalid expire time in 'expire' command");
        let max = i64::MAX.to_string();
        assert_eq!(run(&db, &["SET", "k", "v", "EX", "x"]), not_int);
        assert_eq!(run(&db, &["SET", "k", "v", "EX", "0"]), bad_set);
        assert_eq!(run(&db, &["SET", "k", "v", "EX", &max]), bad_set);
        assert_eq!(run(&db, &["EXPIRE", "k", &max]), bad_expire);
        let min = i64::MIN.to_string();
        assert_eq!(run(&db, &["EXPIRE", "k", &min]), bad_expire);
        assert_eq!(run(&db, &["GET", "k"]), Frame::Null, "nothing was set");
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
    fn argument_count_and_syntax_errors() {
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
            run(&db, &["SET", "k", "v", "NX"]),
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
        Command::Set(Bytes::from_static(b"k"), value.clone(), None).execute(&db.engine);
        let stored = db.engine.get(b"k").unwrap();
        assert_eq!(stored, value);
        assert_ne!(stored.as_ptr(), value.as_ptr(), "value must be copied");
    }
}
