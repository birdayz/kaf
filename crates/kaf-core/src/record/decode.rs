//! The decode hook: how record bytes become something to show.
//!
//! Front ends ask a [`ValueDecoder`] for every key and value. The default
//! ([`JsonDecoder`]) recognizes JSON; Schema Registry support (RFC 0005)
//! plugs in as another implementation chained in front of it, without
//! changes to the record formats or the CLI.

use std::future::Future;
use std::pin::Pin;

use serde::Serialize;
use serde_json::value::RawValue;

use super::Header;
use super::json;

/// Schema information of a decoded key or value (RFC 0005 "Decoding"). Read
/// back from jsonl input, so produce can re-encode with the same schema.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, serde::Deserialize)]
#[serde(default)]
pub struct SchemaInfo {
    /// `avro`, `protobuf`, `json`, `msgpack`, ...
    pub format: String,
    /// Logical types use physical Avro JSON values, not human-readable strings.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub avro_json: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub guid: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context: Option<String>,
    /// Where the schema ID was found: `header`, `prefix-v0`, `prefix-v1`
    /// (`local` for local .proto files).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    /// Protobuf message full name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_type: Option<String>,
    /// Paths of fields shown as `<encrypted>` (data-contract encryption rules).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub encrypted: Vec<String>,
}

/// A decoded key or value: a JSON document plus where it came from.
#[derive(Clone, Debug)]
pub struct Decoded {
    /// Compact JSON text. Raw rather than `serde_json::Value` so numbers keep
    /// their exact digits.
    pub json: Box<RawValue>,
    /// `None` for plain JSON payloads.
    pub schema: Option<SchemaInfo>,
}

impl Decoded {
    /// From a `serde_json::Value` (e.g. an Avro/Protobuf decoder's output).
    pub fn from_value(value: &serde_json::Value, schema: Option<SchemaInfo>) -> Self {
        // Serializing a Value cannot fail; the default is JSON `null`.
        let json = serde_json::value::to_raw_value(value).unwrap_or_default();
        Self { json, schema }
    }
}

/// Turns key/value bytes into JSON, or declines (`None`) so the caller falls
/// back to text or binary rendering.
pub trait ValueDecoder: Send + Sync {
    fn decode(
        &self,
        topic: &str,
        headers: &[Header],
        bytes: &[u8],
        is_key: bool,
    ) -> Option<Decoded>;

    /// Whether [`prepare`](Self::prepare) does anything. Hot paths skip the
    /// boxed future per key and value when it does not.
    fn needs_prepare(&self) -> bool {
        true
    }

    /// Called (and awaited) before [`decode`](Self::decode) for every key and
    /// value, so decoders that need network lookups (Schema Registry) can
    /// fetch and cache what `decode` will need. Default: nothing.
    fn prepare<'a>(
        &'a self,
        _topic: &'a str,
        _headers: &'a [Header],
        _bytes: &'a [u8],
        _is_key: bool,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(std::future::ready(()))
    }
}

/// Recognizes JSON documents (RFC 0005 auto step 3).
#[derive(Clone, Copy, Debug, Default)]
pub struct JsonDecoder;

impl ValueDecoder for JsonDecoder {
    fn needs_prepare(&self) -> bool {
        false
    }

    fn decode(&self, _: &str, _: &[Header], bytes: &[u8], _: bool) -> Option<Decoded> {
        json::parse_compact(bytes).map(|json| Decoded { json, schema: None })
    }
}

/// Tries decoders in order; the first that accepts wins.
pub struct DecoderChain(pub Vec<Box<dyn ValueDecoder>>);

impl Default for DecoderChain {
    fn default() -> Self {
        Self(vec![Box::new(JsonDecoder)])
    }
}

impl ValueDecoder for DecoderChain {
    fn needs_prepare(&self) -> bool {
        self.0.iter().any(|d| d.needs_prepare())
    }

    fn decode(
        &self,
        topic: &str,
        headers: &[Header],
        bytes: &[u8],
        is_key: bool,
    ) -> Option<Decoded> {
        self.0
            .iter()
            .find_map(|d| d.decode(topic, headers, bytes, is_key))
    }

    fn prepare<'a>(
        &'a self,
        topic: &'a str,
        headers: &'a [Header],
        bytes: &'a [u8],
        is_key: bool,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            for d in &self.0 {
                d.prepare(topic, headers, bytes, is_key).await;
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn json_decoder_accepts_json_only() {
        let d = JsonDecoder;
        assert_eq!(
            d.decode("t", &[], b"{ \"a\" : 1.50 }", false)
                .unwrap()
                .json
                .get(),
            r#"{"a":1.50}"#
        );
        assert!(d.decode("t", &[], b"hello", false).is_none());
        assert!(d.decode("t", &[], b"", false).is_none());
    }

    #[test]
    fn json_chain_needs_no_prepare() {
        assert!(!DecoderChain::default().needs_prepare());
        struct Network;
        impl ValueDecoder for Network {
            fn decode(&self, _: &str, _: &[Header], _: &[u8], _: bool) -> Option<Decoded> {
                None
            }
        }
        // Decoders that fetch schemas keep their prepare step by default.
        assert!(DecoderChain(vec![Box::new(JsonDecoder), Box::new(Network)]).needs_prepare());
    }

    #[test]
    fn from_value_keeps_schema() {
        let d = Decoded::from_value(
            &serde_json::json!({"x": 1}),
            Some(SchemaInfo {
                format: "avro".into(),
                id: Some(42),
                ..Default::default()
            }),
        );
        assert_eq!(d.json.get(), r#"{"x":1}"#);
        assert_eq!(d.schema.unwrap().id, Some(42));
    }
}
