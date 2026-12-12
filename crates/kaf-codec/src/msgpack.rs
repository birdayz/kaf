//! MessagePack ↔ JSON (kaf 0.2 `--decode-msgpack`).
//!
//! Binary values become base64 strings, non-string map keys are stringified and
//! extension types become `{"ext": type, "data": base64}`.

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use rmpv::Value as Mp;
use serde_json::{Map, Number, Value as Json};

/// Nesting limit for untrusted payloads.
const MAX_DEPTH: usize = 256;

/// Decodes exactly one MessagePack value; trailing bytes are an error.
pub fn decode(bytes: &[u8]) -> Result<Json, String> {
    let mut cursor = bytes;
    let v = rmpv::decode::read_value_with_max_depth(&mut cursor, MAX_DEPTH)
        .map_err(|e| format!("invalid MessagePack: {e}"))?;
    if !cursor.is_empty() {
        return Err(format!(
            "{} unexpected bytes after the MessagePack value",
            cursor.len()
        ));
    }
    Ok(to_json(v))
}

/// Encodes JSON as MessagePack.
pub fn encode(json: &Json) -> Vec<u8> {
    let mut out = Vec::new();
    // Writing into a Vec cannot fail.
    let _ = rmpv::encode::write_value(&mut out, &from_json(json));
    out
}

fn utf8_lossy(s: &rmpv::Utf8String) -> String {
    String::from_utf8_lossy(s.as_bytes()).into_owned()
}

fn to_json(v: Mp) -> Json {
    match v {
        Mp::Nil => Json::Null,
        Mp::Boolean(b) => Json::Bool(b),
        Mp::Integer(i) => match (i.as_i64(), i.as_u64()) {
            (Some(n), _) => Json::from(n),
            (None, Some(n)) => Json::from(n),
            _ => Json::Null,
        },
        Mp::F32(f) => Number::from_f64(f64::from(f)).map_or(Json::Null, Json::Number),
        Mp::F64(f) => Number::from_f64(f).map_or(Json::Null, Json::Number),
        Mp::String(s) => Json::String(utf8_lossy(&s)),
        Mp::Binary(b) => Json::String(B64.encode(b)),
        Mp::Array(a) => Json::Array(a.into_iter().map(to_json).collect()),
        Mp::Map(m) => {
            let mut out = Map::new();
            for (k, v) in m {
                let key = match k {
                    Mp::String(s) => utf8_lossy(&s),
                    other => match to_json(other) {
                        Json::String(s) => s,
                        j => j.to_string(),
                    },
                };
                out.insert(key, to_json(v));
            }
            Json::Object(out)
        }
        Mp::Ext(t, data) => serde_json::json!({"ext": t, "data": B64.encode(data)}),
    }
}

fn from_json(j: &Json) -> Mp {
    match j {
        Json::Null => Mp::Nil,
        Json::Bool(b) => Mp::Boolean(*b),
        Json::Number(n) => {
            if let Some(i) = n.as_i64() {
                Mp::from(i)
            } else if let Some(u) = n.as_u64() {
                Mp::from(u)
            } else {
                Mp::F64(n.as_f64().unwrap_or_default())
            }
        }
        Json::String(s) => Mp::from(s.as_str()),
        Json::Array(a) => Mp::Array(a.iter().map(from_json).collect()),
        Json::Object(o) => Mp::Map(
            o.iter()
                .map(|(k, v)| (Mp::from(k.as_str()), from_json(v)))
                .collect(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn round_trip() {
        let v =
            json!({"a": 1, "b": [true, null, -5, 1.5, "x"], "c": {"d": 18446744073709551615u64}});
        assert_eq!(decode(&encode(&v)).unwrap(), v);
    }

    #[test]
    fn invalid_utf8_strings_are_lossy_not_null() {
        // Invalid UTF-8 becomes U+FFFD instead of null.
        assert_eq!(
            decode(&[0xa2, 0xff, 0xfe]).unwrap(),
            json!("\u{fffd}\u{fffd}")
        );
        let mut b = Vec::new();
        let m = Mp::Map(vec![(Mp::from("a"), Mp::from(1))]);
        rmpv::encode::write_value(&mut b, &m).unwrap();
        assert_eq!(decode(&b).unwrap(), json!({"a": 1}));
    }

    #[test]
    fn binary_ext_and_keys() {
        let mut b = Vec::new();
        let m = Mp::Map(vec![
            (Mp::from(1), Mp::Binary(vec![0, 1, 2])),
            (Mp::from("e"), Mp::Ext(5, vec![9])),
        ]);
        rmpv::encode::write_value(&mut b, &m).unwrap();
        assert_eq!(
            decode(&b).unwrap(),
            json!({"1": "AAEC", "e": {"ext": 5, "data": "CQ=="}})
        );
    }

    #[test]
    fn errors() {
        assert!(decode(&[0x01, 0x02]).is_err(), "trailing bytes");
        assert!(decode(&[0x92, 0x01]).is_err(), "truncated array");
        // Deeply nested arrays are rejected, not a stack overflow.
        assert!(decode(&vec![0x91; 100_000]).is_err());
    }
}
