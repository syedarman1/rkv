//! RESP2, version 2 of the Redis protocol: the values it is made of (frames),
//! and the code to read and write them.
//!
//! The first byte says what kind of value follows, and every line ends in
//! `\r\n`:
//!
//! ```text
//! +OK\r\n                  simple string
//! -ERR bad\r\n             error
//! :42\r\n                  integer
//! $5\r\nhello\r\n          bulk string (its length comes first, so it can hold any bytes)
//! $-1\r\n                  null bulk string
//! *2\r\n$3\r\nGET\r\n$1\r\nk\r\n   array (here: the command GET k)
//! *-1\r\n                  null array
//! ```
//!
//! Clients send commands as arrays of bulk strings. Redis also accepts
//! "inline" commands, a bare line such as `PING\r\n`, which is what you type
//! into `nc` or `telnet` and what `redis-benchmark` uses for PING_INLINE.

use std::fmt::Write as _;

use bytes::{Buf, BufMut, Bytes, BytesMut};

/// Longest line (header or inline command) we accept. Same as Redis.
pub const MAX_LINE_LEN: usize = 64 * 1024;
/// Largest bulk string. Same as Redis's default `proto-max-bulk-len`.
pub const MAX_BULK_LEN: usize = 512 * 1024 * 1024;
/// Largest array length a client may announce.
pub const MAX_ARRAY_LEN: usize = 1024 * 1024;
/// Most memory one request may take: the largest value, plus room for its key
/// and options. Without this, a client could send an array of tiny elements,
/// each of which costs us far more than the few bytes it was sent as, or of
/// many large ones, and never finish it.
const MAX_REQUEST_MEMORY: usize = MAX_BULK_LEN + (1 << 20);
/// How deep arrays may be nested. Commands are 1 deep; this stops a client from
/// nesting them without end and using up our memory.
pub const MAX_DEPTH: usize = 32;
/// We never reserve memory for more than this many elements of an announced
/// array, so a short header can't make us set aside a lot of it before any data
/// arrives.
const MAX_PREALLOC: usize = 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Frame {
    Simple(Bytes),
    Error(Bytes),
    Integer(i64),
    Bulk(Bytes),
    Null,
    Array(Vec<Frame>),
    NullArray,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ProtocolError {
    #[error("invalid type byte '{}'", char::from(*.0).escape_default())]
    InvalidType(u8),
    #[error("this is a web request, not a Redis command")]
    WebRequest,
    #[error("invalid integer")]
    InvalidInteger,
    #[error("invalid bulk length")]
    InvalidBulkLength,
    #[error("invalid multibulk length")]
    InvalidArrayLength,
    #[error("expected '\\r\\n'")]
    ExpectedCrlf,
    #[error("line too long")]
    LineTooLong,
    #[error("arrays nested too deeply")]
    TooDeep,
    #[error("request takes too much memory")]
    RequestTooLarge,
}

impl Frame {
    pub fn ok() -> Frame {
        Frame::Simple(Bytes::from_static(b"OK"))
    }

    /// An error reply. By convention the message starts with an error code
    /// such as `ERR` or `WRONGTYPE`.
    pub fn error(msg: impl Into<String>) -> Frame {
        Frame::Error(Bytes::from(msg.into()))
    }

    /// Append this frame to `out`, as the bytes to send.
    pub fn encode(&self, out: &mut BytesMut) {
        match self {
            Frame::Simple(s) => put_line(out, b'+', s),
            Frame::Error(s) => put_line(out, b'-', s),
            Frame::Integer(n) => put_header(out, b':', *n),
            Frame::Bulk(data) => {
                put_header(out, b'$', data.len() as i64);
                out.extend_from_slice(data);
                out.put_slice(b"\r\n");
            }
            Frame::Null => out.put_slice(b"$-1\r\n"),
            Frame::Array(items) => {
                put_header(out, b'*', items.len() as i64);
                for item in items {
                    item.encode(out);
                }
            }
            Frame::NullArray => out.put_slice(b"*-1\r\n"),
        }
    }
}

/// Error messages quote what the client sent, which may contain line breaks. A
/// line break would end the reply early, and the client would take the rest for
/// its next reply. So they become spaces, as in Redis.
fn put_line(out: &mut BytesMut, prefix: u8, body: &[u8]) {
    out.put_u8(prefix);
    let start = out.len();
    out.extend_from_slice(body);
    for b in &mut out[start..] {
        if matches!(b, b'\r' | b'\n') {
            *b = b' ';
        }
    }
    out.put_slice(b"\r\n");
}

pub(crate) fn put_header(out: &mut BytesMut, prefix: u8, n: i64) {
    out.put_u8(prefix);
    // `BytesMut` implements `fmt::Write`, and writing to memory cannot fail.
    write!(out, "{n}\r\n").expect("writing to BytesMut cannot fail");
}

/// RESP parser that can be given its input piece by piece.
///
/// TCP delivers bytes, not messages. One `read()` can return half a command, or
/// three and a half commands. The parser takes each complete piece (a header
/// line, or the contents of a bulk string) off the front of the buffer as soon
/// as it has arrived, and remembers where it is in between calls:
///
/// - `stack`: arrays still being filled, innermost last, each with the number
///   of elements it still needs;
/// - `bulk_len`: set after a `$n` header while we wait for the n bytes it announced;
/// - `scanned`: how much of an unfinished line we already searched for `\n`;
/// - `used`: how much memory the unfinished request takes.
///
/// Each input byte is looked at once, however the input is split up. (It would
/// be simpler to start again from the front of the buffer on every read. But for
/// a large array arriving in small pieces, twice the size would then take four
/// times as long.)
///
/// After an `Err` the parser can't be used any more; the caller should close
/// the connection, which is what Redis does.
#[derive(Debug, Default)]
pub struct Parser {
    stack: Vec<(usize, Vec<Frame>)>,
    bulk_len: Option<usize>,
    scanned: usize,
    used: usize,
}

impl Parser {
    pub fn new() -> Self {
        Self::default()
    }

    /// Try to take one complete frame off the front of `buf`.
    ///
    /// Returns `Ok(None)` if more input is needed. Bytes belonging to the
    /// unfinished frame may already have been consumed from `buf`; the parser
    /// keeps them in its own state.
    ///
    /// The contents of bulk strings come out as `Bytes` that share `buf`'s
    /// memory (no copy).
    pub fn parse(&mut self, buf: &mut BytesMut) -> Result<Option<Frame>, ProtocolError> {
        loop {
            let frame = if let Some(len) = self.bulk_len {
                if buf.len() < len + 2 {
                    return Ok(None);
                }
                if &buf[len..len + 2] != b"\r\n" {
                    return Err(ProtocolError::ExpectedCrlf);
                }
                self.bulk_len = None;
                let data = buf.split_to(len).freeze();
                buf.advance(2);
                Frame::Bulk(data)
            } else {
                let Some((line, had_cr)) = self.next_line(buf)? else {
                    return Ok(None);
                };
                match self.parse_line(line, had_cr)? {
                    Some(frame) => frame,
                    None => continue, // it was a header, keep going
                }
            };
            self.take_memory(size_of::<Frame>())?;
            if let Some(done) = self.complete(frame) {
                self.used = 0;
                return Ok(Some(done));
            }
        }
    }

    /// Count `bytes` towards the limit for one request.
    fn take_memory(&mut self, bytes: usize) -> Result<(), ProtocolError> {
        self.used += bytes;
        if self.used > MAX_REQUEST_MEMORY {
            return Err(ProtocolError::RequestTooLarge);
        }
        Ok(())
    }

    /// Take one line off `buf`, without its line ending. `had_cr` says whether
    /// it ended in `\r\n` (required for RESP) or a bare `\n` (allowed inline).
    fn next_line(&mut self, buf: &mut BytesMut) -> Result<Option<(Bytes, bool)>, ProtocolError> {
        let Some(i) = buf[self.scanned..].iter().position(|&b| b == b'\n') else {
            self.scanned = buf.len();
            // +1: a line of exactly MAX_LINE_LEN may still be waiting on "\n"
            // with its "\r" already here.
            if buf.len() > MAX_LINE_LEN + 1 {
                return Err(ProtocolError::LineTooLong);
            }
            return Ok(None);
        };
        let nl = self.scanned + i;
        self.scanned = 0;
        let had_cr = nl > 0 && buf[nl - 1] == b'\r';
        let content_len = if had_cr { nl - 1 } else { nl };
        if content_len > MAX_LINE_LEN {
            return Err(ProtocolError::LineTooLong);
        }
        let line = buf.split_to(content_len).freeze();
        buf.advance(nl + 1 - content_len);
        Ok(Some((line, had_cr)))
    }

    /// Interpret one line. Returns a finished frame, or `None` if the line was
    /// a header that changed the parser's state (or a blank inline line).
    fn parse_line(&mut self, line: Bytes, had_cr: bool) -> Result<Option<Frame>, ProtocolError> {
        let top_level = self.stack.is_empty();
        let prefix = line.first().copied();
        let is_resp = matches!(prefix, Some(b'+' | b'-' | b':' | b'$' | b'*'));

        if !is_resp {
            if !top_level {
                // Inside an array every element must be a RESP value.
                return Err(ProtocolError::InvalidType(prefix.unwrap_or(b'\n')));
            }
            if is_web_request(&line) {
                return Err(ProtocolError::WebRequest);
            }
            return Ok(inline_command(&line));
        }
        if !had_cr {
            return Err(ProtocolError::ExpectedCrlf);
        }

        let body = line.slice(1..);
        self.take_memory(body.len())?;
        let frame = match prefix {
            Some(b'+') => Frame::Simple(body),
            Some(b'-') => Frame::Error(body),
            Some(b':') => Frame::Integer(parse_int(&body)?),
            Some(b'$') => match parse_int(&body).map_err(|_| ProtocolError::InvalidBulkLength)? {
                -1 => Frame::Null,
                n if n < -1 || n as u64 > MAX_BULK_LEN as u64 => {
                    return Err(ProtocolError::InvalidBulkLength);
                }
                n => {
                    // Counted now, so that we never wait for contents that we
                    // would refuse.
                    self.take_memory(n as usize)?;
                    self.bulk_len = Some(n as usize);
                    return Ok(None);
                }
            },
            Some(b'*') => match parse_int(&body).map_err(|_| ProtocolError::InvalidArrayLength)? {
                -1 => Frame::NullArray,
                0 => Frame::Array(Vec::new()),
                n if n < -1 || n as u64 > MAX_ARRAY_LEN as u64 => {
                    return Err(ProtocolError::InvalidArrayLength);
                }
                n => {
                    if self.stack.len() >= MAX_DEPTH {
                        return Err(ProtocolError::TooDeep);
                    }
                    let n = n as usize;
                    self.stack
                        .push((n, Vec::with_capacity(n.min(MAX_PREALLOC))));
                    return Ok(None);
                }
            },
            _ => unreachable!("is_resp checked the prefix"),
        };
        Ok(Some(frame))
    }

    /// Hand a finished frame to the innermost open array. Closes every array
    /// this completes. Returns the frame once nothing above it is still open.
    fn complete(&mut self, mut frame: Frame) -> Option<Frame> {
        loop {
            match self.stack.last_mut() {
                None => return Some(frame),
                Some((remaining, items)) => {
                    items.push(frame);
                    *remaining -= 1;
                    if *remaining > 0 {
                        return None;
                    }
                }
            }
            let (_, items) = self.stack.pop().expect("stack is non-empty here");
            frame = Frame::Array(items);
        }
    }
}

/// Where the browser allows it, a web page can send text to its visitor's own
/// computer, so even to a server that only listens on 127.0.0.1. We would run
/// each line of it as a command. The browser puts a `POST` or a `Host:` line
/// before that text, so we hang up when we see one. Redis does the same.
fn is_web_request(line: &[u8]) -> bool {
    let word = line.split(|b| b.is_ascii_whitespace()).next();
    word.is_some_and(|w| w.eq_ignore_ascii_case(b"POST") || w.eq_ignore_ascii_case(b"Host:"))
}

/// `SET k v` → `["SET", "k", "v"]`, split on whitespace. Blank lines are
/// ignored, like Redis. (Redis also handles quotes in inline commands; we
/// don't, since real clients always send RESP arrays.)
fn inline_command(line: &Bytes) -> Option<Frame> {
    let args: Vec<Frame> = line
        .split(|b| b.is_ascii_whitespace())
        .filter(|part| !part.is_empty())
        .map(|part| Frame::Bulk(line.slice_ref(part)))
        .collect();
    (!args.is_empty()).then_some(Frame::Array(args))
}

/// A whole number: optional `-`, then 1-19 digits, no spaces or `+`.
pub(crate) fn parse_int(s: &[u8]) -> Result<i64, ProtocolError> {
    let (neg, digits) = match s.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, s),
    };
    if digits.is_empty() || digits.len() > 19 {
        return Err(ProtocolError::InvalidInteger);
    }
    let mut n: i64 = 0;
    for &d in digits {
        if !d.is_ascii_digit() {
            return Err(ProtocolError::InvalidInteger);
        }
        // Accumulate as a negative number so i64::MIN parses without overflow.
        n = n
            .checked_mul(10)
            .and_then(|n| n.checked_sub(i64::from(d - b'0')))
            .ok_or(ProtocolError::InvalidInteger)?;
    }
    if neg {
        Ok(n)
    } else {
        n.checked_neg().ok_or(ProtocolError::InvalidInteger)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MIB: usize = 1 << 20;

    fn bulk(s: &str) -> Frame {
        Frame::Bulk(Bytes::copy_from_slice(s.as_bytes()))
    }

    /// Parse everything in `input`, asserting nothing is left over.
    fn parse_all(input: &[u8]) -> Result<Vec<Frame>, ProtocolError> {
        let mut p = Parser::new();
        let mut buf = BytesMut::from(input);
        let mut out = Vec::new();
        while let Some(f) = p.parse(&mut buf)? {
            out.push(f);
        }
        Ok(out)
    }

    fn parse_one(input: &[u8]) -> Frame {
        let mut frames = parse_all(input).unwrap();
        assert_eq!(frames.len(), 1, "expected exactly one frame");
        frames.pop().unwrap()
    }

    #[test]
    fn parses_each_type() {
        assert_eq!(parse_one(b"+OK\r\n"), Frame::Simple("OK".into()));
        assert_eq!(parse_one(b"-ERR no\r\n"), Frame::Error("ERR no".into()));
        assert_eq!(parse_one(b":-42\r\n"), Frame::Integer(-42));
        assert_eq!(parse_one(b"$5\r\nhello\r\n"), bulk("hello"));
        assert_eq!(parse_one(b"$0\r\n\r\n"), bulk(""));
        assert_eq!(parse_one(b"$-1\r\n"), Frame::Null);
        assert_eq!(parse_one(b"*0\r\n"), Frame::Array(vec![]));
        assert_eq!(parse_one(b"*-1\r\n"), Frame::NullArray);
    }

    #[test]
    fn parses_command_array() {
        assert_eq!(
            parse_one(b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n"),
            Frame::Array(vec![bulk("SET"), bulk("k"), bulk("v")])
        );
    }

    #[test]
    fn parses_nested_arrays() {
        assert_eq!(
            parse_one(b"*2\r\n*1\r\n:1\r\n*0\r\n"),
            Frame::Array(vec![
                Frame::Array(vec![Frame::Integer(1)]),
                Frame::Array(vec![])
            ])
        );
    }

    #[test]
    fn bulk_is_binary_safe() {
        assert_eq!(parse_one(b"$4\r\na\r\nb\r\n"), bulk("a\r\nb"));
    }

    #[test]
    fn integer_edges() {
        assert_eq!(
            parse_one(b":9223372036854775807\r\n"),
            Frame::Integer(i64::MAX)
        );
        assert_eq!(
            parse_one(b":-9223372036854775808\r\n"),
            Frame::Integer(i64::MIN)
        );
        assert_eq!(
            parse_all(b":9223372036854775808\r\n"),
            Err(ProtocolError::InvalidInteger)
        );
        assert_eq!(parse_all(b":\r\n"), Err(ProtocolError::InvalidInteger));
        assert_eq!(parse_all(b":+1\r\n"), Err(ProtocolError::InvalidInteger));
        assert_eq!(parse_all(b": 1\r\n"), Err(ProtocolError::InvalidInteger));
    }

    #[test]
    fn pipelined_frames_come_out_in_order() {
        assert_eq!(
            parse_all(b"+a\r\n:1\r\n$1\r\nb\r\n").unwrap(),
            vec![Frame::Simple("a".into()), Frame::Integer(1), bulk("b")]
        );
    }

    #[test]
    fn byte_at_a_time() {
        let input = b"*2\r\n$3\r\nGET\r\n$10\r\nkey:000001\r\n";
        let mut p = Parser::new();
        let mut buf = BytesMut::new();
        for (i, &byte) in input.iter().enumerate() {
            buf.put_u8(byte);
            let got = p.parse(&mut buf).unwrap();
            if i + 1 < input.len() {
                assert_eq!(got, None, "frame finished early at byte {i}");
            } else {
                assert_eq!(
                    got,
                    Some(Frame::Array(vec![bulk("GET"), bulk("key:000001")]))
                );
            }
        }
        assert!(buf.is_empty());
    }

    #[test]
    fn inline_commands() {
        assert_eq!(parse_one(b"PING\r\n"), Frame::Array(vec![bulk("PING")]));
        assert_eq!(
            parse_one(b"  SET   k\tv \n"),
            Frame::Array(vec![bulk("SET"), bulk("k"), bulk("v")])
        );
        // Blank lines are skipped.
        assert_eq!(
            parse_one(b"\r\n\n   \r\nPING\r\n"),
            Frame::Array(vec![bulk("PING")])
        );
    }

    /// Browsers put these lines before the text a web page sends.
    #[test]
    fn refuses_web_requests() {
        for line in [
            "POST / HTTP/1.1\r\n",
            "Host: 127.0.0.1:6380\r\n",
            "host: x\r\n",
        ] {
            let input = format!("{line}\r\nSET a 1\r\n");
            assert_eq!(parse_all(input.as_bytes()), Err(ProtocolError::WebRequest));
        }
        // Only as a command, not as data.
        assert_eq!(
            parse_one(b"SET POST Host:\r\n"),
            Frame::Array(vec![bulk("SET"), bulk("POST"), bulk("Host:")])
        );
    }

    #[test]
    fn rejects_malformed_input() {
        use ProtocolError::*;
        assert_eq!(parse_all(b"$-2\r\n"), Err(InvalidBulkLength));
        assert_eq!(parse_all(b"$x\r\n"), Err(InvalidBulkLength));
        assert_eq!(parse_all(b"$536870913\r\n"), Err(InvalidBulkLength));
        assert_eq!(parse_all(b"*-5\r\n"), Err(InvalidArrayLength));
        assert_eq!(parse_all(b"*2147483647\r\n"), Err(InvalidArrayLength));
        assert_eq!(parse_all(b"$3\r\nabcX\r\n"), Err(ExpectedCrlf));
        assert_eq!(parse_all(b"+OK\n"), Err(ExpectedCrlf));
        assert_eq!(parse_all(b"*1\r\nPING\r\n"), Err(InvalidType(b'P')));
        let deep = "*1\r\n".repeat(MAX_DEPTH + 1);
        assert_eq!(parse_all(deep.as_bytes()), Err(TooDeep));
    }

    #[test]
    fn rejects_overlong_line_without_waiting_for_newline() {
        let mut p = Parser::new();
        let mut buf = BytesMut::from(&vec![b'a'; MAX_LINE_LEN + 2][..]);
        assert_eq!(p.parse(&mut buf), Err(ProtocolError::LineTooLong));
    }

    #[test]
    fn huge_array_header_does_not_preallocate() {
        let mut p = Parser::new();
        let mut buf = BytesMut::from(format!("*{MAX_ARRAY_LEN}\r\n").as_bytes());
        assert_eq!(p.parse(&mut buf), Ok(None));
        assert!(p.stack[0].1.capacity() <= MAX_PREALLOC);
    }

    #[test]
    fn refuses_a_request_that_needs_too_much_memory() {
        // Tiny elements, a few bytes each, but not on our side.
        let mut p = Parser::new();
        p.used = MAX_REQUEST_MEMORY - 11 * size_of::<Frame>();
        let mut buf = BytesMut::from(format!("*100\r\n{}", ":1\r\n".repeat(10)).as_bytes());
        assert_eq!(p.parse(&mut buf), Ok(None));
        buf.extend_from_slice(b":1\r\n");
        assert_eq!(p.parse(&mut buf), Err(ProtocolError::RequestTooLarge));

        // Large elements are refused before they arrive.
        let mut p = Parser::new();
        let mut buf = BytesMut::from(format!("*3\r\n$1\r\nk\r\n${MIB}\r\n").as_bytes());
        buf.extend_from_slice(&vec![b'x'; MIB]);
        buf.extend_from_slice(format!("\r\n${MAX_BULK_LEN}\r\n").as_bytes());
        assert_eq!(p.parse(&mut buf), Err(ProtocolError::RequestTooLarge));

        // The limit is per request, not per connection.
        let mut p = Parser::new();
        for _ in 0..3 {
            p.used = MAX_REQUEST_MEMORY - 1000;
            let mut buf = BytesMut::from(&b"*1\r\n$4\r\nPING\r\n"[..]);
            assert!(p.parse(&mut buf).unwrap().is_some());
            assert_eq!(p.used, 0);
        }
    }

    #[test]
    fn the_largest_value_with_the_largest_key_fits() {
        let mut p = Parser::new();
        let key = "k".repeat(64 * 1024);
        let request = format!("*5\r\n$3\r\nSET\r\n$65536\r\n{key}\r\n${MAX_BULK_LEN}\r\n");
        assert_eq!(p.parse(&mut BytesMut::from(request.as_bytes())), Ok(None));
    }

    #[test]
    fn bulk_payload_shares_input_memory() {
        let mut buf = BytesMut::from(&b"$5\r\nhello\r\n"[..]);
        let start = buf.as_ptr();
        let Some(Frame::Bulk(data)) = Parser::new().parse(&mut buf).unwrap() else {
            panic!("expected bulk");
        };
        // The payload starts 4 bytes into the original buffer: no copy made.
        assert_eq!(data.as_ptr(), start.wrapping_add(4));
    }

    /// Error replies quote what the client sent. A line break in there would
    /// end the reply, and the rest would pass for the next one.
    #[test]
    fn an_error_is_always_one_line() {
        for frame in [
            Frame::error("ERR unknown command 'a\r\n$4\r\nfake\r\n'"),
            Frame::Simple("a\r\n$4\r\nfake\r\n".into()),
        ] {
            let mut out = BytesMut::new();
            frame.encode(&mut out);
            assert_eq!(parse_all(&out).unwrap().len(), 1, "{out:?}");
        }
    }

    #[test]
    fn encodes_each_type() {
        let cases: Vec<(Frame, &[u8])> = vec![
            (Frame::ok(), b"+OK\r\n"),
            (Frame::error("ERR x"), b"-ERR x\r\n"),
            (Frame::Integer(-7), b":-7\r\n"),
            (bulk("hi"), b"$2\r\nhi\r\n"),
            (Frame::Null, b"$-1\r\n"),
            (Frame::NullArray, b"*-1\r\n"),
            (
                Frame::Array(vec![bulk("a"), Frame::Integer(1)]),
                b"*2\r\n$1\r\na\r\n:1\r\n",
            ),
        ];
        for (frame, want) in cases {
            let mut out = BytesMut::new();
            frame.encode(&mut out);
            assert_eq!(&out[..], want, "{frame:?}");
        }
    }
}
