//! Produce input: splitting stdin into units and turning units into records
//! (RFC 0009 "Producing from pipes", RFC 0006 "Produce pipeline").

use std::collections::HashMap;
use std::io::BufRead;

use serde_json::value::RawValue;

use super::{Bytes, Encoding, Header, ProduceRecord, RecordError, b64_decode, hex_decode, json};
use crate::time::parse_timestamp;

/// How stdin is cut into units (one record each, before `--repeat`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Split {
    /// Units end at `delimiter` (`\n`, or NUL with `-0`). With `\n`, a
    /// trailing `\r` is removed too (kaf 0.2 / bufio.ScanLines).
    Delimited { delimiter: u8 },
    /// All of stdin is one unit (`--input-mode full`).
    Full,
}

/// Reads units from a reader. No line length limit unless one is set
/// (audit P9).
pub struct Units<R> {
    reader: R,
    split: Split,
    max_len: Option<usize>,
    line: u64,
    done: bool,
}

impl<R: BufRead> Units<R> {
    pub fn new(reader: R, split: Split, max_len: Option<usize>) -> Self {
        Self {
            reader,
            split,
            max_len,
            line: 0,
            done: false,
        }
    }
}

impl<R: BufRead> Iterator for Units<R> {
    /// `(line number starting at 1, bytes)`.
    type Item = Result<(u64, Vec<u8>), RecordError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        self.line += 1;
        let line = self.line;
        let mut buf = Vec::new();
        match self.split {
            Split::Full => {
                self.done = true;
                if let Err(e) = self.reader.read_to_end(&mut buf) {
                    return Some(Err(e.into()));
                }
            }
            Split::Delimited { delimiter } => {
                match self.reader.read_until(delimiter, &mut buf) {
                    Err(e) => return Some(Err(e.into())),
                    Ok(0) => {
                        self.done = true;
                        return None;
                    }
                    Ok(_) => {}
                }
                if buf.last() == Some(&delimiter) {
                    buf.pop();
                    if delimiter == b'\n' && buf.last() == Some(&b'\r') {
                        buf.pop();
                    }
                }
            }
        }
        if let Some(max) = self.max_len
            && buf.len() > max
        {
            return Some(Err(RecordError::Input {
                line,
                message: format!(
                    "input is {} bytes, over --line-length-limit {max}",
                    buf.len()
                ),
            }));
        }
        Some(Ok((line, buf)))
    }
}

/// What a unit contains.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InputFormat {
    /// The value itself (`lines`, kaf 0.2 `default`).
    Lines,
    /// A record object: the kaf record schema or kaf 0.2 json-each-row.
    Jsonl,
    /// The value, hex encoded.
    Hex,
    /// The value, base64 encoded.
    Base64,
}

/// A record parsed from input, before flags are applied.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InputRecord {
    pub record: ProduceRecord,
    /// Whether the input set the key (null included), so `-k` overrides
    /// only when given.
    pub has_key: bool,
    /// `key_schema` / `value_schema` of jsonl input (RFC 0005): produce
    /// re-encodes the JSON key/value with that schema.
    pub key_schema: Option<super::decode::SchemaInfo>,
    pub value_schema: Option<super::decode::SchemaInfo>,
}

/// Parses one unit. `key_separator` (`-K`) applies to `Lines`, `Hex` and
/// `Base64`: the key is everything before the first separator, encoded
/// like the value; without a separator the record has no key.
pub fn parse_unit(
    unit: &[u8],
    format: InputFormat,
    key_separator: Option<&[u8]>,
    line: u64,
) -> Result<InputRecord, RecordError> {
    let at = |e: RecordError| match e {
        RecordError::Input { .. } => e,
        other => RecordError::Input {
            line,
            message: other.to_string(),
        },
    };
    let decode = |b: &[u8]| -> Result<Bytes, RecordError> {
        Ok(match format {
            InputFormat::Hex => Bytes::from(hex_decode(b)?),
            InputFormat::Base64 => {
                let s = std::str::from_utf8(b)
                    .map_err(|_| RecordError::Invalid("invalid base64: not text".into()))?;
                Bytes::from(b64_decode(s)?)
            }
            _ => Bytes::copy_from_slice(b),
        })
    };
    match format {
        InputFormat::Jsonl => parse_record_object(unit, line),
        _ => {
            let (key, value) = match key_separator.filter(|s| !s.is_empty()) {
                Some(sep) => match find(unit, sep) {
                    Some(i) => (Some(&unit[..i]), &unit[i + sep.len()..]),
                    None => (None, unit),
                },
                None => (None, unit),
            };
            Ok(InputRecord {
                record: ProduceRecord {
                    key: key.map(decode).transpose().map_err(at)?,
                    value: Some(decode(value).map_err(at)?),
                    ..Default::default()
                },
                has_key: key_separator.is_some(),
                ..Default::default()
            })
        }
    }
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

/// Parses a record object: the kaf record schema (`value`) or kaf 0.2
/// json-each-row / json (`payload`), detected by field names. `topic`,
/// `offset` and `timestamp_type` are ignored; `partition` and
/// `timestamp` are honored (audit P4).
pub fn parse_record_object(unit: &[u8], line: u64) -> Result<InputRecord, RecordError> {
    let err = |message: String| RecordError::Input { line, message };
    let fields: HashMap<String, Box<RawValue>> =
        serde_json::from_slice(unit).map_err(|e| err(format!("not a JSON record object: {e}")))?;
    let get = |k: &str| fields.get(k).map(|v| v.get());
    let encoding = |k: &str| -> Result<Option<Encoding>, RecordError> {
        match get(k) {
            None | Some("null") => Ok(None),
            Some(raw) => serde_json::from_str(raw)
                .map(Some)
                .map_err(|_| err(format!("{k} must be \"json\", \"utf8\" or \"base64\""))),
        }
    };

    let (value_field, value_enc) = if fields.contains_key("value") {
        ("value", encoding("value_encoding")?)
    } else if fields.contains_key("payload") {
        ("payload", encoding("payload_encoding")?)
    } else {
        return Err(err(
            "record object has no \"value\" (kaf record schema) or \"payload\" (json-each-row) field; use \"value\": null without value_encoding for a tombstone".into(),
        ));
    };
    let value =
        bytes_field(get(value_field), value_enc).map_err(|m| err(format!("{value_field}: {m}")))?;
    let has_key = fields.contains_key("key");
    let key =
        bytes_field(get("key"), encoding("key_encoding")?).map_err(|m| err(format!("key: {m}")))?;

    let mut headers = Vec::new();
    if let Some(raw) = get("headers")
        && raw != "null"
    {
        let list: Vec<HashMap<String, Box<RawValue>>> =
            serde_json::from_str(raw).map_err(|_| {
                err("headers must be a list of {\"key\":..., \"value\":...} objects".into())
            })?;
        for h in list {
            let key: String = h
                .get("key")
                .and_then(|k| serde_json::from_str(k.get()).ok())
                .ok_or_else(|| err("every header needs a string \"key\"".into()))?;
            let enc = match h.get("value_encoding").map(|v| v.get()) {
                None | Some("null") => None,
                Some(raw) => Some(serde_json::from_str(raw).map_err(|_| {
                    err("header value_encoding must be \"json\", \"utf8\" or \"base64\"".into())
                })?),
            };
            let value = bytes_field(h.get("value").map(|v| v.get()), enc)
                .map_err(|m| err(format!("header {key:?}: {m}")))?;
            headers.push(Header::new(key, value));
        }
    }

    let partition = match get("partition") {
        None | Some("null") => None,
        Some(raw) => Some(
            serde_json::from_str::<i32>(raw)
                .map_err(|_| err(format!("partition must be an integer, got {raw}")))?,
        ),
    };
    let timestamp = match get("timestamp") {
        None | Some("null") => None,
        Some(raw) => Some(match serde_json::from_str::<i64>(raw) {
            Ok(ms) => ms,
            Err(_) => {
                let s: String = serde_json::from_str(raw).map_err(|_| {
                    err(format!(
                        "timestamp must be RFC 3339 or epoch milliseconds, got {raw}"
                    ))
                })?;
                parse_timestamp(&s, 0).map_err(|e| err(e.to_string()))?
            }
        }),
    };
    let schema = |k: &str| -> Result<Option<super::decode::SchemaInfo>, RecordError> {
        match get(k) {
            None | Some("null") => Ok(None),
            Some(raw) => serde_json::from_str(raw)
                .map(Some)
                .map_err(|e| err(format!("{k}: {e}"))),
        }
    };
    Ok(InputRecord {
        record: ProduceRecord {
            key,
            value,
            headers,
            partition,
            timestamp,
        },
        has_key,
        key_schema: schema("key_schema")?,
        value_schema: schema("value_schema")?,
    })
}

/// Bytes from a JSON field per its encoding. Without an encoding, strings
/// are UTF-8 text and other JSON is taken as a document (compacted).
fn bytes_field(raw: Option<&str>, enc: Option<Encoding>) -> Result<Option<Bytes>, String> {
    let Some(raw) = raw else { return Ok(None) };
    // A decoded Avro union or JSON Schema value can be the JSON document
    // null. Without the JSON encoding, null denotes a missing key/value.
    if raw == "null" && enc != Some(Encoding::Json) {
        return Ok(None);
    }
    let as_string = || -> Result<String, String> {
        serde_json::from_str::<String>(raw).map_err(|_| "expected a string".to_string())
    };
    Ok(Some(match enc {
        Some(Encoding::Base64) => {
            Bytes::from(b64_decode(&as_string()?).map_err(|e| e.to_string())?)
        }
        Some(Encoding::Utf8) => Bytes::from(as_string()?),
        Some(Encoding::Json) => Bytes::from(json::minify(raw)),
        None => match serde_json::from_str::<String>(raw) {
            Ok(s) => Bytes::from(s),
            Err(_) => Bytes::from(json::minify(raw)),
        },
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn units(input: &[u8], split: Split) -> Vec<(u64, Vec<u8>)> {
        Units::new(input, split, None)
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    }

    #[test]
    fn splits_lines() {
        let nl = Split::Delimited { delimiter: b'\n' };
        assert_eq!(
            units(b"a\r\n\nb", nl),
            vec![(1, b"a".to_vec()), (2, vec![]), (3, b"b".to_vec())]
        );
        assert_eq!(units(b"a\n", nl), vec![(1, b"a".to_vec())]);
        assert!(units(b"", nl).is_empty());
        let nul = Split::Delimited { delimiter: 0 };
        assert_eq!(
            units(b"x\ny\0z\0", nul),
            vec![(1, b"x\ny".to_vec()), (2, b"z".to_vec())]
        );
        assert_eq!(units(b"a\nb\n", Split::Full), vec![(1, b"a\nb\n".to_vec())]);
    }

    #[test]
    fn line_limit_is_opt_in() {
        let long = vec![b'x'; 1 << 20];
        let nl = Split::Delimited { delimiter: b'\n' };
        assert_eq!(units(&long, nl)[0].1.len(), 1 << 20);
        let mut it = Units::new(&b"abc\nabcdef\n"[..], nl, Some(4));
        assert!(it.next().unwrap().is_ok());
        let e = it.next().unwrap().unwrap_err().to_string();
        assert!(e.starts_with("line 2:"), "{e}");
    }

    #[test]
    fn key_separator() {
        let r = parse_unit(b"k1:v:1", InputFormat::Lines, Some(b":"), 1).unwrap();
        assert_eq!(r.record.key.as_deref(), Some(&b"k1"[..]));
        assert_eq!(r.record.value.as_deref(), Some(&b"v:1"[..]));
        let r = parse_unit(b"novalue", InputFormat::Lines, Some(b":"), 1).unwrap();
        assert_eq!(r.record.key, None);
        let r = parse_unit(b"6b:ff00", InputFormat::Hex, Some(b":"), 1).unwrap();
        assert_eq!(r.record.key.as_deref(), Some(&b"k"[..]));
        assert_eq!(r.record.value.as_deref(), Some(&[0xff, 0][..]));
    }

    #[test]
    fn bad_hex_is_an_error() {
        // audit P6: nothing is sent for undecodable input.
        let e = parse_unit(b"zz", InputFormat::Hex, None, 3)
            .unwrap_err()
            .to_string();
        assert!(e.starts_with("line 3: invalid hex"), "{e}");
    }

    #[test]
    fn kaf_record_schema() {
        let r = parse_record_object(
            br#"{"topic":"x","partition":2,"offset":9,"timestamp":"2025-07-04T10:53:46.841Z","headers":[{"key":"a","value":null},{"key":"b","value":"gA==","value_encoding":"base64"},{"key":"c","value":{"x":1},"value_encoding":"json"}],"key":null,"value":{"n": 12345678901234567890.5},"value_encoding":"json"}"#,
            1,
        )
        .unwrap();
        assert!(r.has_key);
        let p = r.record;
        assert_eq!(p.key, None);
        assert_eq!(
            p.value.as_deref(),
            Some(&br#"{"n":12345678901234567890.5}"#[..])
        );
        assert_eq!(p.partition, Some(2));
        assert_eq!(p.timestamp, Some(1_751_626_426_841));
        assert_eq!(
            p.headers,
            vec![
                Header::new("a", None),
                Header::new("b", Some(Bytes::from_static(&[0x80]))),
                Header::new("c", Some(Bytes::from_static(br#"{"x":1}"#))),
            ]
        );
    }

    #[test]
    fn json_null_is_not_a_tombstone() {
        let input = br#"{"key":null,"key_encoding":"json","value":null,"value_encoding":"json","value_schema":{"format":"json","id":7},"headers":[{"key":"h","value":null,"value_encoding":"json"}]}"#;
        let r = parse_record_object(input, 1).unwrap();
        let document = Some(b"null".as_slice());
        assert_eq!(r.record.key.as_deref(), document);
        assert_eq!(r.record.value.as_deref(), document);
        assert_eq!(r.record.headers[0].value.as_deref(), document);
        assert_eq!(r.value_schema.unwrap().id, Some(7));
    }

    #[test]
    fn tombstone_and_empty() {
        let r = parse_record_object(br#"{"key":"k","value":null}"#, 1).unwrap();
        assert_eq!(r.record.value, None);
        for enc in [Encoding::Utf8, Encoding::Base64] {
            assert_eq!(bytes_field(Some("null"), Some(enc)).unwrap(), None);
        }
        let r = parse_record_object(br#"{"key":"","value":""}"#, 1).unwrap();
        assert_eq!(r.record.key.as_deref(), Some(&b""[..]));
        assert_eq!(r.record.value.as_deref(), Some(&b""[..]));
        let r = parse_record_object(br#"{"value":"v"}"#, 1).unwrap();
        assert!(!r.has_key);
    }

    #[test]
    fn json_each_row_from_kaf_02() {
        let r = parse_record_object(
            br#"{"topic":"t","partition":0,"offset":0,"timestamp":"2025-07-04T12:53:46.841+02:00","headers":[{"key":"h1","value":"hv1"}],"key":"1","payload":"{\"data\":1}"}"#,
            1,
        )
        .unwrap()
        .record;
        assert_eq!(r.key.as_deref(), Some(&b"1"[..]));
        assert_eq!(r.value.as_deref(), Some(&br#"{"data":1}"#[..]));
        assert_eq!(r.partition, Some(0));
        assert_eq!(r.timestamp, Some(1_751_626_426_841));
        assert_eq!(
            r.headers,
            vec![Header::new("h1", Some(Bytes::from_static(b"hv1")))]
        );
        let bin = parse_record_object(
            br#"{"key":"/w==","key_encoding":"base64","payload":"x"}"#,
            1,
        )
        .unwrap()
        .record;
        assert_eq!(bin.key.as_deref(), Some(&[0xff][..]));
    }

    #[test]
    fn errors_name_the_line() {
        for bad in [
            &b"not json"[..],
            br#"{"key":"k"}"#,
            br#"{"value":"v","partition":"x"}"#,
            br#"{"value":"v","timestamp":"soon"}"#,
        ] {
            let e = parse_record_object(bad, 7).unwrap_err().to_string();
            assert!(e.starts_with("line 7: "), "{e}");
        }
    }
}
