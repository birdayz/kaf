//! Schema Registry wire formats (RFC 0005).
//!
//! A record's schema can be identified by a header (`__value_schema_id` /
//! `__key_schema_id`), a V1 payload prefix (`0x01` + 16-byte GUID) or the classic
//! V0 prefix (`0x00` + big-endian int32 ID). Protobuf indexes follow the ID in
//! the prefix or header. Only legacy bare headers leave indexes in the payload.
//! Everything here is pure byte handling: no I/O, no panics on arbitrary input.

use serde::Serialize;
use uuid::Uuid;

/// Header carrying the schema ID of the record key.
pub const KEY_SCHEMA_ID_HEADER: &str = "__key_schema_id";
/// Header carrying the schema ID of the record value.
pub const VALUE_SCHEMA_ID_HEADER: &str = "__value_schema_id";

/// Magic byte of the classic prefix: `0x00` + int32 ID.
pub const MAGIC_V0: u8 = 0x00;
/// Magic byte of the GUID prefix: `0x01` + 16-byte GUID.
pub const MAGIC_V1: u8 = 0x01;
/// First byte of AWS Glue Schema Registry framing.
pub const GLUE_HEADER_VERSION: u8 = 0x03;

/// How a schema is identified in the registry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum SchemaId {
    /// Numeric ID, unique per context.
    Id(i32),
    /// Globally unique ID (Confluent Platform 8 / Cloud).
    Guid(Uuid),
}

impl std::fmt::Display for SchemaId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SchemaId::Id(id) => write!(f, "id {id}"),
            SchemaId::Guid(g) => write!(f, "guid {g}"),
        }
    }
}

/// Where the schema ID of a record was found.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum IdSource {
    /// `__key_schema_id` / `__value_schema_id` header; the payload has no prefix.
    Header,
    /// `0x00` + int32 ID payload prefix.
    PrefixV0,
    /// `0x01` + GUID payload prefix.
    PrefixV1,
}

impl IdSource {
    pub fn as_str(self) -> &'static str {
        match self {
            IdSource::Header => "header",
            IdSource::PrefixV0 => "prefix-v0",
            IdSource::PrefixV1 => "prefix-v1",
        }
    }
}

/// A record payload with its schema identification removed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame<'a> {
    pub id: SchemaId,
    pub source: IdSource,
    /// The payload after the ID prefix, or the whole key/value for header IDs.
    pub payload: &'a [u8],
    /// Bytes after a header ID. Only Protobuf headers have message indexes.
    pub header_indexes: &'a [u8],
}

impl<'a> Frame<'a> {
    /// Confluent keeps the indexes with the ID, not with the message (audit C10).
    /// Early kaf 2 builds wrote ID-only headers and left indexes in the payload.
    pub fn protobuf_parts(&self) -> Result<(Vec<i32>, &'a [u8]), WireError> {
        if self.header_indexes.is_empty() {
            return read_message_indexes(self.payload);
        }
        let (indexes, rest) = read_message_indexes(self.header_indexes)?;
        if !rest.is_empty() {
            return Err(WireError::TrailingIndexes);
        }
        Ok((indexes, self.payload))
    }
}

/// AWS Glue Schema Registry framing: recognized and reported, not decoded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GlueFrame<'a> {
    /// 0 = none, 5 = zlib.
    pub compression: u8,
    pub schema_version_id: Uuid,
    pub payload: &'a [u8],
}

/// Result of looking at the first bytes of a payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Prefix<'a> {
    Registry(Frame<'a>),
    Glue(GlueFrame<'a>),
    None,
}

/// Errors of the Protobuf message-index encoding.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum WireError {
    #[error("truncated message indexes")]
    Truncated,
    #[error("message index varint is too long")]
    VarintOverflow,
    #[error("invalid message index count {0}")]
    BadCount(i32),
    #[error("negative message index {0}")]
    NegativeIndex(i32),
    #[error("unexpected bytes after Protobuf message indexes in schema header")]
    TrailingIndexes,
}

/// Parses a header ID, optionally followed by one complete Protobuf index path.
pub fn parse_header_value(value: &[u8]) -> Option<SchemaId> {
    let frame = header_frame(value, &[])?;
    if !frame.header_indexes.is_empty() {
        frame.protobuf_parts().ok()?;
    }
    Some(frame.id)
}

fn header_frame<'a>(value: &'a [u8], payload: &'a [u8]) -> Option<Frame<'a>> {
    let Prefix::Registry(prefix) = parse_prefix(value) else {
        return None;
    };
    // Keep a recognizable header authoritative even if its indexes are corrupt:
    // the unframed payload might coincidentally look like another schema ID.
    Some(Frame {
        id: prefix.id,
        source: IdSource::Header,
        header_indexes: prefix.payload,
        payload,
    })
}

/// Encodes a schema ID as a header value.
pub fn header_value(id: SchemaId) -> Vec<u8> {
    let mut v = Vec::with_capacity(17);
    write_id(id, &mut v);
    v
}

/// Parses a payload prefix (V0, V1, or AWS Glue).
pub fn parse_prefix(bytes: &[u8]) -> Prefix<'_> {
    match bytes {
        [MAGIC_V0, a, b, c, d, payload @ ..] => {
            match valid_id(i32::from_be_bytes([*a, *b, *c, *d])) {
                Some(id) => Prefix::Registry(Frame {
                    id: SchemaId::Id(id),
                    source: IdSource::PrefixV0,
                    header_indexes: &[],
                    payload,
                }),
                None => Prefix::None,
            }
        }
        [MAGIC_V1, rest @ ..] if rest.len() >= 16 => match Uuid::from_slice(&rest[..16]) {
            Ok(g) => Prefix::Registry(Frame {
                id: SchemaId::Guid(g),
                source: IdSource::PrefixV1,
                header_indexes: &[],
                payload: &rest[16..],
            }),
            Err(_) => Prefix::None,
        },
        [GLUE_HEADER_VERSION, compression @ (0 | 5), rest @ ..] if rest.len() >= 16 => {
            match Uuid::from_slice(&rest[..16]) {
                Ok(g) => Prefix::Glue(GlueFrame {
                    compression: *compression,
                    schema_version_id: g,
                    payload: &rest[16..],
                }),
                Err(_) => Prefix::None,
            }
        }
        _ => Prefix::None,
    }
}

/// Finds the schema identification of a key or value: the header wins over the
/// payload prefix (like Confluent's `DualSchemaIdDeserializer`); with a header the
/// payload carries no prefix at all.
pub fn find_frame<'a, K, V>(
    headers: &'a [(K, Option<V>)],
    bytes: &'a [u8],
    is_key: bool,
) -> Prefix<'a>
where
    K: AsRef<str>,
    V: AsRef<[u8]>,
{
    let name = if is_key {
        KEY_SCHEMA_ID_HEADER
    } else {
        VALUE_SCHEMA_ID_HEADER
    };
    let from_header = headers
        .iter()
        .rev() // the last header with a given key wins, like Kafka's Headers.lastHeader
        .find(|(k, _)| k.as_ref() == name)
        .and_then(|(_, v)| v.as_ref())
        .and_then(|v| header_frame(v.as_ref(), bytes));
    match from_header {
        Some(frame) => Prefix::Registry(frame),
        None => parse_prefix(bytes),
    }
}

/// Writes the payload prefix for `id`: V0 for numeric IDs, V1 for GUIDs.
pub fn write_id(id: SchemaId, out: &mut Vec<u8>) {
    match id {
        SchemaId::Id(id) => {
            out.push(MAGIC_V0);
            out.extend_from_slice(&id.to_be_bytes());
        }
        SchemaId::Guid(g) => {
            out.push(MAGIC_V1);
            out.extend_from_slice(g.as_bytes());
        }
    }
}

/// Reads Protobuf message indexes: a zigzag varint count followed by that many
/// zigzag varint indexes. A count of 0 (the single byte `0x00`) means `[0]`, the
/// first message in the file.
pub fn read_message_indexes(bytes: &[u8]) -> Result<(Vec<i32>, &[u8]), WireError> {
    let (count, mut rest) = read_zigzag(bytes)?;
    if count == 0 {
        return Ok((vec![0], rest));
    }
    // Every index takes at least one byte; this bounds allocation on garbage input.
    if count < 0 || count as usize > rest.len() {
        return Err(WireError::BadCount(count));
    }
    let mut indexes = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let (i, r) = read_zigzag(rest)?;
        if i < 0 {
            return Err(WireError::NegativeIndex(i));
        }
        indexes.push(i);
        rest = r;
    }
    Ok((indexes, rest))
}

/// Writes Protobuf message indexes; `[0]` is written as the single byte `0x00`.
pub fn write_message_indexes(indexes: &[i32], out: &mut Vec<u8>) {
    if indexes == [0] || indexes.is_empty() {
        out.push(0);
        return;
    }
    write_zigzag(indexes.len() as i32, out);
    for &i in indexes {
        write_zigzag(i, out);
    }
}

fn valid_id(id: i32) -> Option<i32> {
    // Registry IDs start at 1; 0 and negatives are never valid frames.
    (id > 0).then_some(id)
}

fn read_zigzag(bytes: &[u8]) -> Result<(i32, &[u8]), WireError> {
    let mut value: u32 = 0;
    for (i, &b) in bytes.iter().enumerate() {
        if i == 4 && b > 0x0f {
            return Err(WireError::VarintOverflow);
        }
        value |= u32::from(b & 0x7f) << (7 * i);
        if b & 0x80 == 0 {
            let decoded = ((value >> 1) as i32) ^ -((value & 1) as i32);
            return Ok((decoded, &bytes[i + 1..]));
        }
    }
    Err(WireError::Truncated)
}

fn write_zigzag(v: i32, out: &mut Vec<u8>) {
    let mut z = ((v << 1) ^ (v >> 31)) as u32;
    while z >= 0x80 {
        out.push((z as u8 & 0x7f) | 0x80);
        z >>= 7;
    }
    out.push(z as u8);
}

#[cfg(test)]
mod tests {
    use super::*;

    const GUID: &str = "8a1d2e3c-4b5f-4a6d-9e7f-0a1b2c3d4e5f";

    fn guid() -> Uuid {
        Uuid::parse_str(GUID).unwrap()
    }

    #[test]
    fn v0_prefix() {
        let b = [0, 0, 0, 0, 42, b'h', b'i'];
        assert_eq!(
            parse_prefix(&b),
            Prefix::Registry(Frame {
                id: SchemaId::Id(42),
                source: IdSource::PrefixV0,
                header_indexes: &[],
                payload: b"hi",
            })
        );
        // Exactly 5 bytes: empty payload is valid (e.g. an empty Avro record).
        assert!(
            matches!(parse_prefix(&[0, 0, 0, 1, 0]), Prefix::Registry(f) if f.payload.is_empty())
        );
    }

    #[test]
    fn v0_rejects_short_zero_and_negative_ids() {
        assert_eq!(parse_prefix(&[0, 0, 0, 1]), Prefix::None);
        assert_eq!(parse_prefix(&[0, 0, 0, 0, 0, 1]), Prefix::None);
        assert_eq!(parse_prefix(&[0, 0xff, 0xff, 0xff, 0xff]), Prefix::None);
        assert_eq!(parse_prefix(b""), Prefix::None);
        assert_eq!(parse_prefix(b"{\"a\":1}"), Prefix::None);
    }

    #[test]
    fn v1_prefix() {
        let mut b = vec![1];
        b.extend_from_slice(guid().as_bytes());
        b.extend_from_slice(b"payload");
        match parse_prefix(&b) {
            Prefix::Registry(f) => {
                assert_eq!(f.id, SchemaId::Guid(guid()));
                assert_eq!(f.source, IdSource::PrefixV1);
                assert_eq!(f.payload, b"payload");
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(parse_prefix(&b[..16]), Prefix::None);
    }

    #[test]
    fn glue_is_recognized() {
        let mut b = vec![3, 0];
        b.extend_from_slice(guid().as_bytes());
        b.push(9);
        match parse_prefix(&b) {
            Prefix::Glue(g) => {
                assert_eq!(g.compression, 0);
                assert_eq!(g.schema_version_id, guid());
                assert_eq!(g.payload, [9]);
            }
            other => panic!("{other:?}"),
        }
        b[1] = 7; // unknown compression byte
        assert_eq!(parse_prefix(&b), Prefix::None);
    }

    #[test]
    fn header_values() {
        let mut v = vec![1];
        v.extend_from_slice(guid().as_bytes());
        assert_eq!(parse_header_value(&v), Some(SchemaId::Guid(guid())));
        assert_eq!(parse_header_value(&[0, 0, 0, 0, 7]), Some(SchemaId::Id(7)));
        assert_eq!(parse_header_value(&[0, 0, 0, 7]), None);
        assert_eq!(parse_header_value(&v[..16]), None);
        assert_eq!(parse_header_value(b"42"), None);
        assert_eq!(header_value(SchemaId::Guid(guid())), v);
        assert_eq!(header_value(SchemaId::Id(7)), [0, 0, 0, 0, 7]);
    }

    #[test]
    fn header_wins_over_prefix_and_last_header_counts() {
        let payload = [0, 0, 0, 0, 9, 1, 2];
        let headers: Vec<(&str, Option<Vec<u8>>)> = vec![
            (VALUE_SCHEMA_ID_HEADER, Some(vec![0, 0, 0, 0, 5])),
            (VALUE_SCHEMA_ID_HEADER, Some(header_value(SchemaId::Id(6)))),
            (KEY_SCHEMA_ID_HEADER, Some(vec![0, 0, 0, 0, 1])),
        ];
        match find_frame(&headers, &payload, false) {
            Prefix::Registry(f) => {
                assert_eq!(f.id, SchemaId::Id(6));
                assert_eq!(f.source, IdSource::Header);
                assert_eq!(f.payload, payload, "no prefix stripping with header IDs");
            }
            other => panic!("{other:?}"),
        }
        match find_frame(&headers, &payload, true) {
            Prefix::Registry(f) => assert_eq!(f.id, SchemaId::Id(1)),
            other => panic!("{other:?}"),
        }
        let none: Vec<(&str, Option<&[u8]>)> = vec![(VALUE_SCHEMA_ID_HEADER, None)];
        match find_frame(&none, &payload, false) {
            Prefix::Registry(f) => assert_eq!(f.source, IdSource::PrefixV0),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn protobuf_header_indexes_are_separate_from_message_bytes() {
        // Both ID versions support a header index path. A malformed path must
        // not steal bytes from the message or let it masquerade as another ID.
        let payload = [0, 0, 0, 0, 42];
        for id in [SchemaId::Guid(guid()), SchemaId::Id(7)] {
            for tail in [&[0][..], &[4, 2, 0], &[0x80], &[0, 1], &[2, 1]] {
                let mut header = header_value(id);
                header.extend(tail);
                let headers = [(KEY_SCHEMA_ID_HEADER, Some(&header))];
                let Prefix::Registry(f) = find_frame(&headers, &payload, true) else {
                    panic!()
                };
                assert_eq!(f.id, id);
                assert_eq!(f.source, IdSource::Header);
                assert_eq!(f.payload, payload);
                let expected = match tail {
                    [0] => Ok((vec![0], payload.as_slice())),
                    [4, 2, 0] => Ok((vec![1, 0], payload.as_slice())),
                    [0x80] => Err(WireError::Truncated),
                    [0, 1] => Err(WireError::TrailingIndexes),
                    _ => Err(WireError::NegativeIndex(-1)),
                };
                assert_eq!(parse_header_value(&header), expected.is_ok().then_some(id));
                assert_eq!(f.protobuf_parts(), expected);
            }
        }
    }

    #[test]
    fn message_indexes_confluent_vectors() {
        // Vectors from Confluent's MessageIndexes serialization.
        let cases: &[(&[i32], &[u8])] = &[
            (&[0], &[0x00]),
            (&[1], &[0x02, 0x02]),
            (&[0, 1], &[0x04, 0x00, 0x02]),
            (&[2, 0, 64], &[0x06, 0x04, 0x00, 0x80, 0x01]),
        ];
        for (indexes, bytes) in cases {
            let mut out = Vec::new();
            write_message_indexes(indexes, &mut out);
            assert_eq!(&out, bytes, "{indexes:?}");
            let mut with_payload = bytes.to_vec();
            with_payload.push(0xaa);
            let (back, rest) = read_message_indexes(&with_payload).unwrap();
            assert_eq!(&back, indexes);
            assert_eq!(rest, [0xaa]);
        }
    }

    #[test]
    fn message_index_errors() {
        assert_eq!(read_message_indexes(&[]), Err(WireError::Truncated));
        assert_eq!(read_message_indexes(&[0x80]), Err(WireError::Truncated));
        assert_eq!(read_message_indexes(&[0x01]), Err(WireError::BadCount(-1)));
        assert_eq!(
            read_message_indexes(&[0x08, 0x00]),
            Err(WireError::BadCount(4))
        );
        assert_eq!(
            read_message_indexes(&[0x02, 0x01]),
            Err(WireError::NegativeIndex(-1))
        );
        assert_eq!(
            read_message_indexes(&[0xff, 0xff, 0xff, 0xff, 0xff, 0x01]),
            Err(WireError::VarintOverflow)
        );
    }

    #[test]
    fn zigzag_round_trip_extremes() {
        for v in [0, 1, -1, 63, -64, 64, i32::MAX, i32::MIN, 300, -300] {
            let mut out = Vec::new();
            write_zigzag(v, &mut out);
            assert!(out.len() <= 5);
            assert_eq!(read_zigzag(&out).unwrap(), (v, &[][..]));
        }
    }

    /// Small deterministic PRNG so the fuzz-style tests need no extra crates.
    struct XorShift(u64);
    impl XorShift {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn bytes(&mut self, max_len: usize) -> Vec<u8> {
            let len = (self.next() % (max_len as u64 + 1)) as usize;
            // Bias the first byte towards the interesting magic bytes.
            (0..len)
                .map(|i| {
                    let r = self.next();
                    if i == 0 && r.is_multiple_of(2) {
                        (r % 4) as u8
                    } else {
                        r as u8
                    }
                })
                .collect()
        }
    }

    #[test]
    fn fuzz_arbitrary_bytes_never_panic_and_stay_in_bounds() {
        let mut rng = XorShift(0x9e37_79b9_7f4a_7c15);
        for _ in 0..200_000 {
            let b = rng.bytes(40);
            match parse_prefix(&b) {
                Prefix::Registry(f) => {
                    let header = match f.source {
                        IdSource::PrefixV0 => 5,
                        IdSource::PrefixV1 => 17,
                        IdSource::Header => unreachable!(),
                    };
                    assert_eq!(f.payload, &b[header..]);
                    let mut again = Vec::new();
                    write_id(f.id, &mut again);
                    assert_eq!(again, b[..header]);
                }
                Prefix::Glue(g) => assert_eq!(g.payload, &b[18..]),
                Prefix::None => {}
            }
            let _ = parse_header_value(&b);
            if let Ok((idx, rest)) = read_message_indexes(&b) {
                assert!(rest.len() < b.len());
                assert!(idx.iter().all(|&i| i >= 0));
            }
        }
    }

    #[test]
    fn fuzz_message_index_round_trip() {
        let mut rng = XorShift(42);
        for _ in 0..50_000 {
            let n = (rng.next() % 6) as usize + 1;
            let idx: Vec<i32> = (0..n)
                .map(|_| {
                    (rng.next() % 1_000_000) as i32
                        * if rng.next().is_multiple_of(3) { 0 } else { 1 }
                })
                .collect();
            let mut out = Vec::new();
            write_message_indexes(&idx, &mut out);
            let tail = rng.bytes(8);
            out.extend_from_slice(&tail);
            let (back, rest) = read_message_indexes(&out).unwrap();
            assert_eq!(back, idx);
            assert_eq!(rest, tail);
        }
    }
}
