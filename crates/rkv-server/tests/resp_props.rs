//! Property tests for the RESP parser.
//!
//! Instead of hand-picked examples, proptest generates thousands of random
//! inputs and checks that a property holds for all of them. When one fails,
//! it shrinks the input to the smallest case that still fails.

use bytes::{Bytes, BytesMut};
use proptest::collection::vec;
use proptest::prelude::*;
use rkv_server::resp::{Frame, Parser};

/// Any frame, up to 4 levels of nesting.
fn arb_frame() -> impl Strategy<Value = Frame> {
    // Simple strings and errors cannot contain CR or LF (bulk strings exist
    // for binary data), so generate their bodies without them.
    let line = "[^\r\n]{0,16}".prop_map(Bytes::from);
    let leaf = prop_oneof![
        line.clone().prop_map(Frame::Simple),
        line.prop_map(Frame::Error),
        any::<i64>().prop_map(Frame::Integer),
        vec(any::<u8>(), 0..64).prop_map(|v| Frame::Bulk(Bytes::from(v))),
        Just(Frame::Null),
        Just(Frame::NullArray),
    ];
    leaf.prop_recursive(4, 64, 8, |inner| vec(inner, 0..8).prop_map(Frame::Array))
}

fn encode_all(frames: &[Frame]) -> BytesMut {
    let mut out = BytesMut::new();
    for f in frames {
        f.encode(&mut out);
    }
    out
}

/// Feed `input` to one parser in the given chunk sizes, collecting frames.
fn parse_in_chunks(input: &[u8], chunk_sizes: &[usize]) -> Vec<Frame> {
    let mut parser = Parser::new();
    let mut buf = BytesMut::new();
    let mut frames = Vec::new();
    let mut rest = input;
    let mut sizes = chunk_sizes.iter().cycle();
    while !rest.is_empty() {
        let n = (*sizes.next().unwrap()).clamp(1, rest.len());
        buf.extend_from_slice(&rest[..n]);
        rest = &rest[n..];
        while let Some(f) = parser.parse(&mut buf).expect("valid input must parse") {
            frames.push(f);
        }
    }
    assert!(buf.is_empty(), "leftover bytes after parsing valid input");
    frames
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2_000))]

    /// encode, then parse, gives back exactly the frames we started with.
    #[test]
    fn round_trip(frames in vec(arb_frame(), 1..6)) {
        let encoded = encode_all(&frames);
        prop_assert_eq!(parse_in_chunks(&encoded, &[encoded.len()]), frames);
    }

    /// The result doesn't depend on how TCP happens to split the bytes.
    #[test]
    fn chunking_does_not_matter(
        frames in vec(arb_frame(), 1..6),
        chunk_sizes in vec(1usize..16, 1..32),
    ) {
        let encoded = encode_all(&frames);
        prop_assert_eq!(parse_in_chunks(&encoded, &chunk_sizes), frames);
    }

    /// Garbage input may be rejected, but must never panic or loop forever.
    #[test]
    fn arbitrary_bytes_never_panic(input in vec(any::<u8>(), 0..512)) {
        let mut parser = Parser::new();
        let mut buf = BytesMut::from(&input[..]);
        // Every Ok(Some) consumes at least one byte, so this terminates.
        while let Ok(Some(_)) = parser.parse(&mut buf) {}
    }

    /// Same, but starting from valid RESP with one byte flipped, which
    /// reaches far deeper into the parser than random bytes do.
    #[test]
    fn corrupted_resp_never_panics(
        frames in vec(arb_frame(), 1..4),
        idx in any::<prop::sample::Index>(),
        byte in any::<u8>(),
    ) {
        let mut encoded = encode_all(&frames);
        let i = idx.index(encoded.len());
        encoded[i] = byte;
        let mut parser = Parser::new();
        while let Ok(Some(_)) = parser.parse(&mut encoded) {}
    }
}
