//! Record encodings for pipes: the kaf record schema (`-o jsonl`, RFC 0009)
//! and kaf 0.2's `json-each-row` and `json`.

use serde::Serialize;
use serde::ser::SerializeMap;
use serde_json::value::RawValue;

use super::decode::{Decoded, SchemaInfo, ValueDecoder};
use super::{Encoding, Header, Record, TimestampType, b64_encode, json};
use crate::time::{format_go_local, format_utc};

/// A record with its key and value run through the decode hook.
#[derive(Clone, Debug)]
pub struct DecodedRecord {
    pub record: Record,
    pub key: Option<Decoded>,
    pub value: Option<Decoded>,
}

impl DecodedRecord {
    /// A record without decoding (`--exact`, raw formats).
    pub fn plain(record: Record) -> Self {
        Self {
            record,
            key: None,
            value: None,
        }
    }

    /// Runs `decoder` on the key and value.
    pub async fn decode(record: Record, decoder: &dyn ValueDecoder) -> Self {
        let [key, value] = Self::decode_sides(
            &record.topic,
            &record.headers,
            record.key.as_deref(),
            record.value.as_deref(),
            decoder,
        )
        .await;
        Self { record, key, value }
    }

    /// Prepare both present sides before decoding either one: a value lookup
    /// can identify an encryption rule for the key's GUID (and vice versa).
    pub async fn decode_sides(
        topic: &str,
        headers: &[Header],
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        decoder: &dyn ValueDecoder,
    ) -> [Option<Decoded>; 2] {
        let sides = [(key, true), (value, false)];
        if decoder.needs_prepare() {
            for (bytes, is_key) in sides {
                if let Some(bytes) = bytes {
                    decoder.prepare(topic, headers, bytes, is_key).await;
                }
            }
        }
        sides.map(|(bytes, is_key)| bytes.and_then(|b| decoder.decode(topic, headers, b, is_key)))
    }
}

/// A JSON field holding bytes: null, an embedded document, or a string.
#[derive(Clone, Debug)]
pub enum Field {
    Null,
    Json(Box<RawValue>),
    Str(String),
}

impl Serialize for Field {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Field::Null => s.serialize_none(),
            Field::Json(raw) => raw.serialize(s),
            Field::Str(text) => s.serialize_str(text),
        }
    }
}

/// Bytes as a JSON field. JSON documents are embedded unless `exact`; UTF-8
/// becomes a string; anything else base64. The encoding is `None` for null.
pub fn field(
    bytes: Option<&[u8]>,
    decoded: Option<&Decoded>,
    exact: bool,
) -> (Field, Option<Encoding>) {
    let Some(b) = bytes else {
        return (Field::Null, None);
    };
    if !exact {
        if let Some(d) = decoded {
            return (Field::Json(d.json.clone()), Some(Encoding::Json));
        }
        if let Some(raw) = json::parse_compact(b) {
            return (Field::Json(raw), Some(Encoding::Json));
        }
    }
    text_field(b)
}

/// Bytes as a string field: UTF-8 if possible, else base64.
fn text_field(b: &[u8]) -> (Field, Option<Encoding>) {
    match std::str::from_utf8(b) {
        Ok(s) => (Field::Str(s.to_string()), Some(Encoding::Utf8)),
        Err(_) => (Field::Str(b64_encode(b)), Some(Encoding::Base64)),
    }
}

/// `*_encoding` is omitted for UTF-8 strings and nulls: absent means UTF-8,
/// so readers that don't know the field are unaffected (RFC 0002).
fn shown(e: Option<Encoding>) -> Option<Encoding> {
    e.filter(|e| *e != Encoding::Utf8)
}

#[derive(Serialize)]
struct HeaderOut {
    key: String,
    value: Field,
    #[serde(skip_serializing_if = "Option::is_none")]
    value_encoding: Option<Encoding>,
}

fn headers_out(headers: &[Header], exact: bool, embed: bool) -> Vec<HeaderOut> {
    headers
        .iter()
        .map(|h| {
            let (value, enc) = if embed {
                field(h.value.as_deref(), None, exact)
            } else {
                match h.value.as_deref() {
                    Some(b) => text_field(b),
                    None => (Field::Null, None),
                }
            };
            HeaderOut {
                key: h.key.clone(),
                value,
                value_encoding: shown(enc),
            }
        })
        .collect()
}

#[derive(Serialize)]
struct JsonlOut<'a> {
    topic: &'a str,
    partition: i32,
    offset: i64,
    timestamp: String,
    timestamp_type: TimestampType,
    headers: Vec<HeaderOut>,
    key: Field,
    #[serde(skip_serializing_if = "Option::is_none")]
    key_encoding: Option<Encoding>,
    #[serde(skip_serializing_if = "Option::is_none")]
    key_schema: Option<&'a SchemaInfo>,
    value: Field,
    #[serde(skip_serializing_if = "Option::is_none")]
    value_encoding: Option<Encoding>,
    #[serde(skip_serializing_if = "Option::is_none")]
    value_schema: Option<&'a SchemaInfo>,
}

/// One line of the kaf record schema (`-o jsonl`), without newline.
pub fn to_jsonl(d: &DecodedRecord, exact: bool) -> String {
    let r = &d.record;
    let (key, key_encoding) = field(r.key.as_deref(), d.key.as_ref(), exact);
    let (value, value_encoding) = field(r.value.as_deref(), d.value.as_ref(), exact);
    fn schema(x: &Option<Decoded>, exact: bool) -> Option<&SchemaInfo> {
        if exact {
            None
        } else {
            x.as_ref().and_then(|d| d.schema.as_ref())
        }
    }
    let out = JsonlOut {
        topic: &r.topic,
        partition: r.partition,
        offset: r.offset,
        timestamp: format_utc(r.timestamp),
        timestamp_type: r.timestamp_type,
        headers: headers_out(&r.headers, exact, true),
        key,
        key_encoding: shown(key_encoding),
        key_schema: schema(&d.key, exact),
        value,
        value_encoding: shown(value_encoding),
        value_schema: schema(&d.value, exact),
    };
    to_string(&out)
}

#[derive(Serialize)]
struct EachRowOut<'a> {
    topic: &'a str,
    partition: i32,
    offset: i64,
    timestamp: String,
    headers: Vec<HeaderOut>,
    key: Field,
    #[serde(skip_serializing_if = "Option::is_none")]
    key_encoding: Option<Encoding>,
    payload: Field,
    #[serde(skip_serializing_if = "Option::is_none")]
    payload_encoding: Option<Encoding>,
}

/// Key or payload of kaf 0.2's `json-each-row`: always a string. Schema
/// decoded values are shown as their JSON text, as 0.2 did for Avro.
fn each_row_field(bytes: Option<&[u8]>, decoded: Option<&Decoded>) -> (Field, Option<Encoding>) {
    match (bytes, decoded) {
        (None, _) => (Field::Null, None),
        (Some(_), Some(d)) if d.schema.is_some() => (Field::Str(d.json.get().to_string()), None),
        (Some(b), _) => text_field(b),
    }
}

/// One line of kaf 0.2's `json-each-row` format, field for field; null
/// keys/payloads are `null` and non-UTF-8 bytes are base64 with a
/// `*_encoding` field (audit C7).
pub fn to_json_each_row(d: &DecodedRecord) -> String {
    let r = &d.record;
    let (key, key_encoding) = each_row_field(r.key.as_deref(), d.key.as_ref());
    let (payload, payload_encoding) = each_row_field(r.value.as_deref(), d.value.as_ref());
    to_string(&EachRowOut {
        topic: &r.topic,
        partition: r.partition,
        offset: r.offset,
        timestamp: format_go_local(r.timestamp),
        headers: headers_out(&r.headers, true, false),
        key,
        key_encoding: shown(key_encoding),
        payload,
        payload_encoding: shown(payload_encoding),
    })
}

/// kaf 0.2's `-o json`: keys sorted (it was a Go map), key and payload
/// embedded as JSON when they parse, headers as strings instead of base64
/// byte arrays (audit C8), `headers` only when present.
pub fn to_json_v02(d: &DecodedRecord) -> String {
    struct Out<'a>(&'a DecodedRecord);
    impl Serialize for Out<'_> {
        fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
            let r = &self.0.record;
            let (key, key_enc) = field(r.key.as_deref(), self.0.key.as_ref(), false);
            let (payload, payload_enc) = field(r.value.as_deref(), self.0.value.as_ref(), false);
            let mut m = s.serialize_map(None)?;
            if !r.headers.is_empty() {
                m.serialize_entry("headers", &headers_out(&r.headers, true, false))?;
            }
            m.serialize_entry("key", &key)?;
            if let Some(e) = key_enc.filter(|e| *e == Encoding::Base64) {
                m.serialize_entry("key_encoding", &e)?;
            }
            m.serialize_entry("offset", &r.offset)?;
            m.serialize_entry("partition", &r.partition)?;
            m.serialize_entry("payload", &payload)?;
            if let Some(e) = payload_enc.filter(|e| *e == Encoding::Base64) {
                m.serialize_entry("payload_encoding", &e)?;
            }
            m.serialize_entry("timestamp", &format_go_local(r.timestamp))?;
            m.end()
        }
    }
    to_string(&Out(d))
}

fn to_string<T: Serialize>(v: &T) -> String {
    // Serializing these types into a String cannot fail (no maps with
    // non-string keys, no fallible Serialize impls).
    serde_json::to_string(v).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::Bytes;

    pub(crate) fn rec() -> Record {
        Record {
            topic: "t".into(),
            partition: 0,
            offset: 0,
            timestamp: 1_751_626_426_841,
            timestamp_type: TimestampType::Create,
            headers: vec![Header::new("h1", Some(Bytes::from_static(b"hv1")))],
            key: Some(Bytes::from_static(b"1")),
            value: Some(Bytes::from_static(br#"{"data":1}"#)),
        }
    }

    #[test]
    fn json_each_row_matches_kaf_02() {
        // RFC 0002 example; timestamp zone depends on the local zone, so
        // compare everything around it.
        let line = to_json_each_row(&DecodedRecord::plain(rec()));
        let ts = format_go_local(1_751_626_426_841);
        assert_eq!(
            line,
            format!(
                r#"{{"topic":"t","partition":0,"offset":0,"timestamp":"{ts}","headers":[{{"key":"h1","value":"hv1"}}],"key":"1","payload":"{{\"data\":1}}"}}"#
            )
        );
    }

    #[test]
    fn json_each_row_nulls_and_binary() {
        let mut r = rec();
        r.key = None;
        r.value = Some(Bytes::from_static(&[0xff, 0x00]));
        r.headers = vec![Header::new("n", None)];
        let line = to_json_each_row(&DecodedRecord::plain(r));
        assert!(
            line.ends_with(r#""headers":[{"key":"n","value":null}],"key":null,"payload":"/wA=","payload_encoding":"base64"}"#),
            "{line}"
        );
    }

    #[test]
    fn jsonl_embeds_json_and_marks_encodings() {
        let mut r = rec();
        r.headers
            .push(Header::new("bin", Some(Bytes::from_static(&[0x80]))));
        let line = to_jsonl(&DecodedRecord::plain(r.clone()), false);
        assert_eq!(
            line,
            r#"{"topic":"t","partition":0,"offset":0,"timestamp":"2025-07-04T10:53:46.841Z","timestamp_type":"create","headers":[{"key":"h1","value":"hv1"},{"key":"bin","value":"gA==","value_encoding":"base64"}],"key":1,"key_encoding":"json","value":{"data":1},"value_encoding":"json"}"#
        );
        let exact = to_jsonl(&DecodedRecord::plain(r), true);
        assert!(
            exact.contains(r#""key":"1","value":"{\"data\":1}"}"#),
            "{exact}"
        );
    }

    #[test]
    fn jsonl_null_vs_empty() {
        let mut r = rec();
        r.key = Some(Bytes::new());
        r.value = None;
        r.headers.clear();
        let line = to_jsonl(&DecodedRecord::plain(r), false);
        assert!(
            line.ends_with(r#""headers":[],"key":"","value":null}"#),
            "{line}"
        );
    }

    #[test]
    fn jsonl_includes_schema_info() {
        let r = rec();
        let d = DecodedRecord {
            value: Some(Decoded::from_value(
                &serde_json::json!({"id": 7}),
                Some(SchemaInfo {
                    format: "avro".into(),
                    id: Some(42),
                    ..Default::default()
                }),
            )),
            key: None,
            record: r,
        };
        let line = to_jsonl(&d, false);
        assert!(
            line.ends_with(r#""value":{"id":7},"value_encoding":"json","value_schema":{"format":"avro","id":42}}"#),
            "{line}"
        );
    }

    #[test]
    fn json_v02_sorted_keys() {
        let line = to_json_v02(&DecodedRecord::plain(rec()));
        let ts = format_go_local(1_751_626_426_841);
        assert_eq!(
            line,
            format!(
                r#"{{"headers":[{{"key":"h1","value":"hv1"}}],"key":1,"offset":0,"partition":0,"payload":{{"data":1}},"timestamp":"{ts}"}}"#
            )
        );
    }
}
