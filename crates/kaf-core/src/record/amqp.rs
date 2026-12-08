//! Azure Event Hubs header values (audit C9).
//!
//! Event Hubs' Kafka endpoint stores header values of AMQP-produced events as
//! AMQP 1.0 encoded primitives (`0xA1 len bytes` for a string, `0x83` + 8
//! bytes for a timestamp, ...). kaf 0.2 guessed this for *every* cluster from
//! the first byte alone and, for `0x83`, read 8 bytes without checking the
//! length (a panic). Here the decoding is applied only for
//! `provider: eventhubs`, and a value is decoded only when the whole value is
//! exactly one well-formed primitive; anything else stays raw bytes.

use super::{Bytes, Header};

/// Whether `provider` (from the cluster config) is Azure Event Hubs.
pub fn is_event_hubs(provider: Option<&str>) -> bool {
    provider.is_some_and(|p| p.eq_ignore_ascii_case("eventhubs"))
}

/// Decodes one AMQP-encoded primitive that makes up all of `b`: strings and
/// symbols (`str8`, `str32`, `sym8`, `sym32`; UTF-8 only) and 8-byte
/// `ulong`, `long` and `timestamp` (epoch milliseconds). Returns `None`
/// for anything else, including truncated or over-long values.
///
/// Only format codes `>= 0x80` are recognized: they are never the first byte
/// of ASCII text, so ordinary text headers (`plain` starts with `0x70`, the
/// AMQP `uint` code) are not mistaken for numbers.
pub fn decode_value(b: &[u8]) -> Option<String> {
    let (&code, rest) = b.split_first()?;
    match code {
        0xa1 | 0xa3 => {
            let (&len, body) = rest.split_first()?;
            utf8_exact(body, len as usize)
        }
        0xb1 | 0xb3 => {
            let (len, body) = rest.split_first_chunk::<4>()?;
            utf8_exact(body, u32::from_be_bytes(*len) as usize)
        }
        0x80 => Some(u64::from_be_bytes(*exact::<8>(rest)?).to_string()),
        0x81 | 0x83 => Some(i64::from_be_bytes(*exact::<8>(rest)?).to_string()),
        _ => None,
    }
}

fn exact<const N: usize>(b: &[u8]) -> Option<&[u8; N]> {
    b.try_into().ok()
}

fn utf8_exact(body: &[u8], len: usize) -> Option<String> {
    if body.len() != len {
        return None;
    }
    std::str::from_utf8(body).ok().map(str::to_string)
}

/// Replaces AMQP-encoded header values with their text form, in place.
pub fn normalize_headers(headers: &mut [Header]) {
    for h in headers {
        if let Some(text) = h.value.as_deref().and_then(decode_value) {
            h.value = Some(Bytes::from(text));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decodes_well_formed_values() {
        assert_eq!(
            decode_value(&[0xa1, 3, b'a', b'b', b'c']).as_deref(),
            Some("abc")
        );
        assert_eq!(decode_value(&[0xa3, 0]).as_deref(), Some(""));
        assert_eq!(
            decode_value(&[0xb1, 0, 0, 0, 2, 0xc3, 0xa9]).as_deref(),
            Some("é")
        );
        let mut ts = vec![0x83];
        ts.extend(1_751_626_426_841i64.to_be_bytes());
        assert_eq!(decode_value(&ts).as_deref(), Some("1751626426841"));
        let mut l = vec![0x81];
        l.extend((-5i64).to_be_bytes());
        assert_eq!(decode_value(&l).as_deref(), Some("-5"));
        assert_eq!(decode_value(b"plain"), None);
    }

    #[test]
    fn malformed_values_stay_raw_and_never_panic() {
        // kaf 0.2 panicked on a bare 0x83 or a short one.
        for b in [
            &[][..],
            &[0x83],
            &[0x83, 1, 2, 3],
            &[0x83, 0, 0, 0, 0, 0, 0, 0, 0, 0], // too long
            &[0xa1],
            &[0xa1, 5, b'a'],       // truncated
            &[0xa1, 1, b'a', b'b'], // trailing bytes
            &[0xa1, 1, 0xff],       // not UTF-8
            &[0xb1, 0, 0, 0],       // short length
            &[0xb1, 0xff, 0xff, 0xff, 0xff, 1],
            &[0x00, 1, 2],
            b"plain text",
        ] {
            assert_eq!(decode_value(b), None, "{b:?}");
        }
    }

    #[test]
    fn only_for_event_hubs() {
        assert!(is_event_hubs(Some("eventhubs")));
        assert!(is_event_hubs(Some("EventHubs")));
        assert!(!is_event_hubs(Some("confluent")));
        assert!(!is_event_hubs(None));
        let mut hs = vec![
            Header::new("a", Some(Bytes::from_static(&[0xa1, 2, b'h', b'i']))),
            Header::new("b", Some(Bytes::from_static(b"raw"))),
            Header::new("c", None),
        ];
        normalize_headers(&mut hs);
        assert_eq!(hs[0].value.as_deref(), Some(&b"hi"[..]));
        assert_eq!(hs[1].value.as_deref(), Some(&b"raw"[..]));
        assert_eq!(hs[2].value, None);
    }
}
