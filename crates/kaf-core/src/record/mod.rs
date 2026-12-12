//! Records: the model shared by every front end, its text encodings (RFC 0009
//! "kaf record schema", kaf 0.2 `json-each-row` and `json`), produce input
//! parsing, filters, partitioning strategies, offsets and timestamps.
//!
//! Null is never confused with empty and bytes are never mangled (audit C7):
//! a key, value or header value is either `None` (Kafka null) or bytes, and
//! every text form says how the bytes were encoded (`*_encoding`).

pub mod amqp;
pub mod decode;
pub mod filter;
pub mod format;
pub mod input;
pub mod json;
pub mod offset;
pub mod partitioner;
pub mod placement;
pub mod template;

pub use kaf_client::{
    Bytes, ConsumedRecord as Record, Header, ProduceRecord, StartOffset, TimestampType,
};

use base64::Engine as _;
use serde::{Deserialize, Serialize};

/// How bytes are represented in a JSON record field.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Encoding {
    /// The field holds the bytes' JSON document itself.
    Json,
    /// The field is a string with the bytes as UTF-8 text.
    Utf8,
    /// The field is a string with the bytes in standard base64.
    Base64,
}

impl Encoding {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Json => "json",
            Self::Utf8 => "utf8",
            Self::Base64 => "base64",
        }
    }
}

/// Errors of record encoding, input parsing and offset/time parsing. All
/// messages are meant for users.
#[derive(Debug, thiserror::Error)]
pub enum RecordError {
    /// Invalid produce input; `line` is 1-based.
    #[error("line {line}: {message}")]
    Input { line: u64, message: String },
    #[error(transparent)]
    Time(#[from] crate::time::TimeError),
    #[error("invalid offset {input:?}: {hint}")]
    Offset { input: String, hint: String },
    #[error("{0}")]
    Invalid(String),
    #[error("template: {0}")]
    Template(String),
    #[error("reading input: {0}")]
    Io(#[from] std::io::Error),
}

/// Standard base64 with padding.
pub fn b64_encode(b: &[u8]) -> String {
    base64::engine::general_purpose::STANDARD.encode(b)
}

/// Decodes standard base64, padded or not (kaf 0.2 `--raw-key` used the
/// unpadded alphabet).
pub fn b64_decode(s: &str) -> Result<Vec<u8>, RecordError> {
    let s = s.trim();
    base64::engine::general_purpose::STANDARD
        .decode(s)
        .or_else(|_| base64::engine::general_purpose::STANDARD_NO_PAD.decode(s))
        .map_err(|e| RecordError::Invalid(format!("invalid base64: {e}")))
}

/// Lower-case hex of `b`.
pub fn hex_encode(b: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(b.len() * 2);
    for &x in b {
        s.push(DIGITS[(x >> 4) as usize] as char);
        s.push(DIGITS[(x & 0xf) as usize] as char);
    }
    s
}

/// Decodes hex (either case, surrounding whitespace ignored).
pub fn hex_decode(s: &[u8]) -> Result<Vec<u8>, RecordError> {
    let s = s.trim_ascii();
    if !s.len().is_multiple_of(2) {
        return Err(RecordError::Invalid(format!(
            "invalid hex: odd number of digits ({})",
            s.len()
        )));
    }
    let nibble = |c: u8| -> Result<u8, RecordError> {
        match c {
            b'0'..=b'9' => Ok(c - b'0'),
            b'a'..=b'f' => Ok(c - b'a' + 10),
            b'A'..=b'F' => Ok(c - b'A' + 10),
            _ => Err(RecordError::Invalid(format!(
                "invalid hex: unexpected character {:?}",
                c as char
            ))),
        }
    };
    s.as_chunks::<2>()
        .0
        .iter()
        .map(|[hi, lo]| Ok((nibble(*hi)? << 4) | nibble(*lo)?))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_round_trip_and_errors() {
        assert_eq!(hex_encode(&[0, 0xab, 0xff]), "00abff");
        assert_eq!(hex_decode(b"00ABff\n").unwrap(), vec![0, 0xab, 0xff]);
        assert!(hex_decode(b"abc").is_err());
        assert!(hex_decode(b"zz").is_err());
    }

    #[test]
    fn base64_padded_and_unpadded() {
        assert_eq!(b64_decode("aGk=").unwrap(), b"hi");
        assert_eq!(b64_decode("aGk").unwrap(), b"hi");
        assert!(b64_decode("!!").is_err());
    }
}
