//! Schema Registry, Protobuf and MessagePack in the record pipelines (RFC 0005):
//! a [`ValueDecoder`] for consume and a [`RecordEncoder`] for produce.

mod interactive;
pub use interactive::{InteractiveEncoding, is_schema_header};

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use kaf_codec::registry::{NewSchema, RegistryClient};
use kaf_codec::subject::{SubjectVersion, Version};
use kaf_codec::wire;
use kaf_codec::{
    AvroJson, CodecError, Decoder, EncodeSchema, Encoder, EncoderOptions, IdPlacement, LocalProtos,
    SchemaRef, SchemaSelector, SchemaSource, Subject, protobuf,
};
use prost_reflect::MessageDescriptor;
use serde_json::Value as Json;

use crate::record::decode::{Decoded, SchemaInfo, ValueDecoder};
use crate::record::{Bytes, Header, ProduceRecord};

/// kaf's [`SchemaInfo`] for a codec [`SchemaRef`].
pub fn schema_info(s: &SchemaRef) -> SchemaInfo {
    SchemaInfo {
        format: s.format.as_str().to_string(),
        avro_json: false,
        id: s.id.map(i64::from),
        guid: s.guid.clone(),
        subject: s.subject.clone(),
        version: s.version,
        context: s.context.clone(),
        source: Some(source_name(s.source).to_string()),
        message_type: s.message_type.clone(),
        encrypted: s.encrypted.clone(),
    }
}

fn source_name(s: SchemaSource) -> &'static str {
    match s {
        SchemaSource::Header => "header",
        SchemaSource::PrefixV0 => "prefix-v0",
        SchemaSource::PrefixV1 => "prefix-v1",
        SchemaSource::Local => "local",
    }
}

/// Only the schema ID headers matter for decoding.
fn id_headers(headers: &[Header]) -> Vec<(&str, Option<&[u8]>)> {
    headers
        .iter()
        .filter(|h| is_schema_header(&h.key))
        .map(|h| (h.key.as_str(), h.value.as_deref()))
        .collect()
}

/// Registry/Protobuf/MessagePack decoding as a [`ValueDecoder`]. Errors of
/// explicit formats can't fail the record through this hook; they are reported
/// via [`Decoder::take_warnings`]. Ordinary failures fall back to the next
/// decoder; malformed encrypted frames stay masked.
pub struct SchemaDecoder(pub Arc<Decoder>);

impl ValueDecoder for SchemaDecoder {
    fn decode(
        &self,
        topic: &str,
        headers: &[Header],
        bytes: &[u8],
        is_key: bool,
    ) -> Option<Decoded> {
        let d = match self
            .0
            .decode_prepared(topic, &id_headers(headers), bytes, is_key)
        {
            Ok(Some(d)) => d,
            Ok(None) => return None,
            Err(CodecError::EncryptedFrame { message, masked }) => {
                self.0.report(message);
                *masked
            }
            Err(e) => {
                self.0.report(e.to_string());
                return None;
            }
        };
        let info = match &d.schema {
            Some(s) => SchemaInfo {
                avro_json: s.format == kaf_codec::SchemaType::Avro
                    && self.0.options().avro_json == AvroJson::Avro,
                ..schema_info(s)
            },
            None => SchemaInfo {
                format: "msgpack".into(),
                ..Default::default()
            },
        };
        Some(Decoded::from_value(&d.value, Some(info)))
    }

    fn prepare<'a>(
        &'a self,
        _topic: &'a str,
        headers: &'a [Header],
        bytes: &'a [u8],
        is_key: bool,
    ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
        Box::pin(async move {
            let hs = id_headers(headers);
            self.0.prepare(&hs, bytes, is_key).await;
        })
    }
}

/// How produce encodes keys and values.
#[derive(Clone, Debug, Default)]
pub struct EncodeSettings {
    /// `--key-schema` / `--value-schema` (`SUBJECT[@V]`, `id:N`, `guid:U`, `auto`).
    pub key_schema: Option<SchemaSelector>,
    pub value_schema: Option<SchemaSelector>,
    /// `--key-schema-file` / `--value-schema-file` with the subject to use
    /// (`None`: naming strategy).
    pub key_schema_file: Option<(NewSchema, Option<Subject>)>,
    pub value_schema_file: Option<(NewSchema, Option<Subject>)>,
    /// Register schema files (otherwise they must already be registered).
    pub register: bool,
    pub options: EncoderOptions,
    /// Explicit --schema-id-in overrides both profile and JSONL placement.
    pub placement_override: Option<IdPlacement>,
    /// Protobuf message types: select the message of a registry schema, or
    /// encode unframed with local .proto files (kaf 0.2).
    pub key_proto_type: Option<String>,
    pub value_proto_type: Option<String>,
    pub local_protos: Option<Arc<LocalProtos>>,
}

/// Per-side encoding chosen by flags.
enum Fixed {
    Registry(Box<EncodeSchema>),
    Local(MessageDescriptor),
}

/// Encodes produce records: flags first, then the `key_schema`/`value_schema`
/// of jsonl input (so `consume -o jsonl | produce --input jsonl` re-encodes
/// Schema Registry records with the schema they were read with).
pub struct RecordEncoder {
    encoder: Option<Encoder>,
    options: EncoderOptions,
    placement_override: Option<IdPlacement>,
    local: Option<Arc<LocalProtos>>,
    key: Option<Fixed>,
    value: Option<Fixed>,
    /// Schemas of input records, by (selector text, placement, message type).
    from_input: Mutex<HashMap<InputKey, Arc<EncodeSchema>>>,
    /// Test seam: runs after every side is staged, before the writers are rechecked.
    #[cfg(test)]
    stage_hook: Mutex<Option<Box<dyn Fn() + Send + Sync>>>,
}

impl RecordEncoder {
    /// Resolves the flag schemas once, before any input is read.
    pub async fn new(
        registry: Option<Arc<RegistryClient>>,
        topic: &str,
        mut s: EncodeSettings,
    ) -> Result<Self, CodecError> {
        if let Some(placement) = s.placement_override {
            s.options.placement = placement;
        }
        let need_registry = || {
            CodecError::Usage(
                "--key-schema/--value-schema need a schema registry; set schema-registry-url or pass --schema-registry URL".into(),
            )
        };
        let encoder = registry.map(|reg| Encoder::new(reg, s.options.clone()));
        let mut sides = [None, None];
        for (slot, (selector, file, proto_type, is_key)) in sides.iter_mut().zip([
            (&s.key_schema, &s.key_schema_file, &s.key_proto_type, true),
            (
                &s.value_schema,
                &s.value_schema_file,
                &s.value_proto_type,
                false,
            ),
        ]) {
            *slot = match (selector, file) {
                (Some(sel), _) => {
                    let enc = encoder.as_ref().ok_or_else(need_registry)?;
                    Some(Fixed::Registry(Box::new(
                        enc.resolve(topic, sel, is_key, proto_type.as_deref())
                            .await?,
                    )))
                }
                (None, Some((schema, subject))) => {
                    let enc = encoder.as_ref().ok_or_else(need_registry)?;
                    Some(Fixed::Registry(Box::new(
                        enc.from_file(
                            topic,
                            schema,
                            subject.clone(),
                            s.register,
                            is_key,
                            proto_type.as_deref(),
                        )
                        .await?,
                    )))
                }
                (None, None) => match (proto_type, &s.local_protos) {
                    (Some(t), Some(p)) => {
                        Some(Fixed::Local(p.message(t).map_err(CodecError::Usage)?))
                    }
                    (Some(_), None) => {
                        return Err(CodecError::Usage(
                            "--proto-type/--key-proto-type need --proto-include with your .proto directories".into(),
                        ));
                    }
                    (None, _) => None,
                },
            };
        }
        let [key, value] = sides;
        Ok(Self {
            encoder,
            options: s.options,
            placement_override: s.placement_override,
            local: s.local_protos,
            key,
            value,
            from_input: Mutex::default(),
            #[cfg(test)]
            stage_hook: Mutex::default(),
        })
    }

    /// Encodes key and value in place. `key_schema`/`value_schema` come from
    /// jsonl input; flags win over them. Header placement adds the schema ID
    /// header (replacing one from the input).
    pub async fn encode(
        &self,
        topic: &str,
        record: &mut ProduceRecord,
        key_schema: Option<&SchemaInfo>,
        value_schema: Option<&SchemaInfo>,
    ) -> Result<(), CodecError> {
        self.encode_with_headers(topic, record, key_schema, value_schema, None)
            .await
    }

    /// Like [Self::encode], but replace the input headers (produce -H) without
    /// losing the original ID kind needed to regenerate each schema header.
    /// A failed or cancelled encode leaves the entire input untouched.
    pub async fn encode_with_headers(
        &self,
        topic: &str,
        record: &mut ProduceRecord,
        key_schema: Option<&SchemaInfo>,
        value_schema: Option<&SchemaInfo>,
        headers: Option<&[Header]>,
    ) -> Result<(), CodecError> {
        // Phase 1 resolves every writer the record needs (the only awaits, so
        // cancelling here changes nothing). Phase 2 encodes both sides into
        // staging. Phase 3 asks the registry again whether each writer still
        // stands, so one revoked while the other side was being encoded
        // (another task may share the client) is rejected before any mutation.
        let mut plans: [Option<Plan<'_>>; 2] = [None, None];
        for (slot, (is_key, info)) in plans
            .iter_mut()
            .zip([(true, key_schema), (false, value_schema)])
        {
            let Some(bytes) = (if is_key { &record.key } else { &record.value }) else {
                continue;
            };
            let fixed = if is_key { &self.key } else { &self.value };
            let what = if is_key { "key" } else { "value" };
            if let Some(info) = info.filter(|i| !i.encrypted.is_empty()) {
                return Err(CodecError::Usage(format!(
                    "the {what} contains masked data ({} paths): kaf cannot decrypt or re-encrypt it; copy the original bytes with consume --exact -o jsonl",
                    info.encrypted.len()
                )));
            }
            // A local descriptor can decode a registry frame, but does not
            // establish the registered message order or original indexes.
            if !matches!(fixed, Some(Fixed::Registry(_)))
                && info.is_some_and(|i| {
                    i.format == "protobuf"
                        && i.source.as_deref() == Some("local")
                        && (i.id.is_some() || i.guid.is_some())
                })
            {
                return Err(CodecError::Usage(format!(
                    "the {what} was decoded with a local Protobuf type but has registry framing; copy the original bytes with consume --exact -o jsonl or select the registered schema with --{what}-schema and its message type"
                )));
            }
            let source = match (fixed, info) {
                (Some(f), _) => Source::Fixed(f),
                (None, Some(info)) => {
                    match self
                        .input_schema(topic, info, &record.headers, is_key)
                        .await?
                    {
                        Some(schema) => Source::Input(schema, info),
                        None => continue,
                    }
                }
                (None, None) => continue,
            };
            *slot = Some(Plan {
                what,
                bytes,
                info,
                source,
            });
        }
        let mut staged = [None, None];
        for (slot, plan) in staged.iter_mut().zip(&plans) {
            let Some(Plan {
                what,
                bytes: b,
                info,
                source,
                ..
            }) = plan
            else {
                continue;
            };
            // The same schema ID can occur in both styles in a single stream.
            let style = if info.is_some_and(|i| i.avro_json) {
                AvroJson::Avro
            } else {
                AvroJson::Plain
            };
            let (encoded, header) = match source {
                Source::Fixed(Fixed::Local(desc)) => {
                    let json = parse_json(b, what)?;
                    (
                        protobuf::encode(desc, &json).map_err(|e| enc_err(what, &e))?,
                        None,
                    )
                }
                Source::Fixed(Fixed::Registry(schema)) => self.encode_registry(schema, b, style)?,
                Source::Input(InputSchema::Registry(schema), info) => {
                    check_schema_identity(schema, info, what)?;
                    self.encode_registry(schema, b, style)?
                }
                Source::Input(InputSchema::Local(desc), _) => {
                    let json = parse_json(b, what)?;
                    (
                        protobuf::encode(desc, &json).map_err(|e| enc_err(what, &e))?,
                        None,
                    )
                }
                Source::Input(InputSchema::Msgpack, _) => {
                    (kaf_codec::msgpack::encode(&parse_json(b, what)?), None)
                }
            };
            *slot = Some((encoded, header));
        }
        #[cfg(test)]
        if let Some(hook) = lock(&self.stage_hook).as_ref() {
            hook();
        }
        for plan in plans.iter().flatten() {
            if let Some(schema) = plan.source.registry() {
                schema.validate_writer()?;
            }
        }
        // Everything staged is valid: from here nothing can fail.
        drop(plans);
        if let Some(replacements) = headers {
            record.headers = replacements.to_vec();
        }
        for (is_key, side) in [true, false].into_iter().zip(staged) {
            let Some((encoded, header)) = side else {
                continue;
            };
            let encoded = Some(Bytes::from(encoded));
            if is_key {
                record.key = encoded;
            } else {
                record.value = encoded;
            }
            // The side was re-encoded, so a schema ID header that came with
            // the input describes the old bytes. Readers trust the header
            // over a payload prefix, so drop it before adding a new one.
            let stale = if is_key {
                kaf_codec::wire::KEY_SCHEMA_ID_HEADER
            } else {
                kaf_codec::wire::VALUE_SCHEMA_ID_HEADER
            };
            record.headers.retain(|h| h.key != stale);
            if let Some((name, value)) = header {
                record.headers.retain(|h| h.key != name);
                record
                    .headers
                    .push(Header::new(name, Some(Bytes::from(value))));
            }
        }
        Ok(())
    }

    fn encode_registry(
        &self,
        schema: &EncodeSchema,
        bytes: &[u8],
        style: AvroJson,
    ) -> Result<EncodedParts, CodecError> {
        let enc = self
            .encoder
            .as_ref()
            .ok_or_else(|| CodecError::Usage("no schema registry configured".into()))?;
        let e = enc.encode_json(schema, bytes, style)?;
        Ok((e.bytes, e.header))
    }

    async fn input_schema(
        &self,
        topic: &str,
        info: &SchemaInfo,
        headers: &[Header],
        is_key: bool,
    ) -> Result<Option<InputSchema>, CodecError> {
        match info.format.as_str() {
            "msgpack" => return Ok(Some(InputSchema::Msgpack)),
            "protobuf" if info.source.as_deref() == Some("local") => {
                let t = info.message_type.as_deref().unwrap_or_default();
                return match &self.local {
                    Some(p) => p
                        .message(t)
                        .map(|m| Some(InputSchema::Local(m)))
                        .map_err(CodecError::Usage),
                    None => Err(CodecError::Usage(format!(
                        "input records are local Protobuf ({t}); pass --proto-include and --proto-type to encode them"
                    ))),
                };
            }
            _ => {}
        }
        let placement = self
            .placement_override
            .unwrap_or_else(|| input_placement(info, headers, is_key));
        let selector = match (placement, &info.guid, info.id, &info.subject) {
            (IdPlacement::PrefixGuid | IdPlacement::Header, Some(g), _, _)
            | (_, Some(g), None, _) => {
                SchemaSelector::parse(&format!("guid:{g}"), None).map_err(CodecError::Usage)?
            }
            (_, _, Some(id), _) => SchemaSelector::Id(
                i32::try_from(id)
                    .map_err(|_| CodecError::Usage(format!("invalid schema id {id} in input")))?,
            ),
            (_, _, None, Some(subject)) => SchemaSelector::Subject(SubjectVersion {
                subject: Subject::parse(subject, info.context.as_deref()),
                version: info.version.map_or(Version::Latest, Version::Number),
            }),
            _ => return Ok(None),
        };
        let key = input_key(&selector, info, placement, is_key);
        // A cached writer is reused only while the registry still stands behind
        // it. A retired one is evicted (unless another task already replaced it)
        // and resolved again; the fresh writer's identity is checked against the
        // row like any other.
        let hit = lock(&self.from_input).get(&key).cloned();
        if let Some(hit) = hit {
            if hit.validate_writer().is_ok() {
                return Ok(Some(InputSchema::Registry(hit)));
            }
            let mut cache = lock(&self.from_input);
            if cache.get(&key).is_some_and(|c| Arc::ptr_eq(c, &hit)) {
                cache.remove(&key);
            }
        }
        let enc = self.encoder.as_ref().ok_or_else(|| {
            CodecError::Usage(
                "input records carry Schema Registry info (key_schema/value_schema) but no schema registry is configured; set schema-registry-url, pass --schema-registry URL, or use consume --exact -o jsonl".into(),
            )
        })?;
        let enc = Encoder::new(
            enc.registry().clone(),
            EncoderOptions {
                placement,
                ..self.options.clone()
            },
        );
        let schema = Arc::new(
            enc.resolve(topic, &selector, is_key, info.message_type.as_deref())
                .await?,
        );
        lock(&self.from_input).insert(key, schema.clone());
        Ok(Some(InputSchema::Registry(schema)))
    }
}

/// (selector and context, placement, message type, is_key) of input schema
/// info. `is_key` matters: the resolved schema decides the header name and
/// error wording, so a key and a value with the same schema must not share it.
type InputKey = (String, IdPlacement, Option<String>, bool);

fn input_key(
    selector: &SchemaSelector,
    info: &SchemaInfo,
    placement: IdPlacement,
    is_key: bool,
) -> InputKey {
    (
        format!(
            "{selector:?}{}",
            info.context.as_deref().unwrap_or_default()
        ),
        placement,
        info.message_type.clone(),
        is_key,
    )
}

/// Encoded bytes plus the schema ID header for header placement.
type EncodedParts = (Vec<u8>, Option<(&'static str, Vec<u8>)>);

enum InputSchema {
    Registry(Arc<EncodeSchema>),
    Local(MessageDescriptor),
    Msgpack,
}

/// Where one side's writer comes from, resolved before any encoding.
enum Source<'a> {
    Fixed(&'a Fixed),
    /// A writer resolved from the row's own schema info.
    Input(InputSchema, &'a SchemaInfo),
}

impl Source<'_> {
    /// The registry writer to revalidate before committing, if any.
    fn registry(&self) -> Option<&EncodeSchema> {
        match self {
            Self::Fixed(Fixed::Registry(s)) => Some(s),
            Self::Input(InputSchema::Registry(s), _) => Some(s),
            _ => None,
        }
    }
}

/// One side of a record to encode, with its resolved writer.
struct Plan<'a> {
    what: &'static str,
    bytes: &'a [u8],
    info: Option<&'a SchemaInfo>,
    source: Source<'a>,
}

/// Numeric IDs are only unique in their registry context. Check the original
/// identity on every row, including hits in the selector/placement cache.
fn check_schema_identity(
    schema: &EncodeSchema,
    info: &SchemaInfo,
    what: &str,
) -> Result<(), CodecError> {
    if !info.format.is_empty() && info.format.parse() != Ok(schema.schema_type()) {
        return Err(CodecError::Usage(format!(
            "the destination {what} schema format ({}) differs from the recorded format; check schema-registry.context or select --{what}-schema explicitly",
            schema.schema_type()
        )));
    }
    let matches = match (&info.guid, &schema.info.guid) {
        (Some(expected), Some(actual)) => uuid::Uuid::parse_str(expected)
            .is_ok_and(|id| uuid::Uuid::parse_str(actual).is_ok_and(|other| other == id)),
        (Some(_), None) => false,
        (None, _) => info.context.is_none() || info.context == schema.info.context,
    };
    if !matches {
        return Err(CodecError::Usage(format!(
            "cannot verify that the destination schema ID identifies the same {what} schema (GUID or registry context mismatch); check schema-registry.context or select --{what}-schema explicitly"
        )));
    }
    Ok(())
}

fn input_placement(info: &SchemaInfo, headers: &[Header], is_key: bool) -> IdPlacement {
    match info.source.as_deref() {
        Some("prefix-v1") => IdPlacement::PrefixGuid,
        Some("header") => {
            // The registry can return both identifiers. The original header
            // determines which one was actually on the wire.
            match wire::find_frame(&id_headers(headers), &[], is_key) {
                wire::Prefix::Registry(frame) if matches!(frame.id, wire::SchemaId::Id(_)) => {
                    IdPlacement::HeaderId
                }
                wire::Prefix::None if info.guid.is_none() && info.id.is_some() => {
                    IdPlacement::HeaderId
                }
                _ => IdPlacement::Header,
            }
        }
        _ => IdPlacement::Prefix,
    }
}

fn parse_json(b: &[u8], what: &str) -> Result<Json, CodecError> {
    serde_json::from_slice(b).map_err(|e| {
        CodecError::Encode(format!(
            "the {what} must be JSON to encode it with a schema: {e}"
        ))
    })
}

fn enc_err(what: &str, e: &str) -> CodecError {
    CodecError::Encode(format!("cannot encode {what} as protobuf: {e}"))
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;
    use kaf_codec::{DecodeAs, DecoderOptions};

    /// A key writer revoked after both sides are staged and before the final
    /// checks (simulating another task sharing the client revoking it while the
    /// value was encoded) must not be committed; unrelated deletions and no
    /// deletion still succeed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn writer_revoked_after_staging_is_rejected_before_any_edit() {
        use kaf_codec::{RegistryClient, RegistryConfig, Subject, SubjectVersion, Version};
        let count = r#"syntax = "proto3"; message Count { int32 n = 1; }"#;
        let price = r#"syntax = "proto3"; message Price { int32 amount = 1; }"#;
        let order =
            r#"syntax = "proto3"; import "price.proto"; message Order { Price price = 1; }"#;
        // Any pin can be revoked: the fixed key, the writer the row selects, or
        // the imported type that writer depends on.
        for (delete, ok) in [
            ("orders-key", false),
            ("orders-value", false),
            ("price", false),
            ("other", true),
            ("", true),
        ] {
            let key = serde_json::json!({"subject":"orders-key","version":1,"id":8,"guid":"02020202-0202-0202-0202-020202020202","schemaType":"PROTOBUF","schema":count}).to_string();
            let val = serde_json::json!({"schemaType":"PROTOBUF","schema":order,"subject":"orders-value","version":1,"id":7,"guid":"01010101-0101-0101-0101-010101010101","references":[{"name":"price.proto","subject":"price","version":1}]}).to_string();
            let dep = serde_json::json!({"subject":"price","version":1,"id":9,"schemaType":"PROTOBUF","schema":price}).to_string();
            let m = kaf_testkit::registry::serve_with(move |method, target, _, _| {
                match (method, target) {
                    ("GET", "/subjects/orders-key/versions/1") => (200, key.clone(), vec![]),
                    ("GET", "/subjects/orders-value/versions/1") => (200, val.clone(), vec![]),
                    ("GET", "/subjects/price/versions/1") => (200, dep.clone(), vec![]),
                    ("DELETE", t) if t.starts_with("/subjects/") => (200, "1".into(), vec![]),
                    _ => (404, r#"{"error_code":40401,"message":"x"}"#.into(), vec![]),
                }
            })
            .await;
            let reg = Arc::new(RegistryClient::new(RegistryConfig::new(&m.url)).unwrap());
            let enc = RecordEncoder::new(
                Some(reg.clone()),
                "t",
                EncodeSettings {
                    key_schema: Some(SchemaSelector::Subject(SubjectVersion {
                        subject: Subject::new("orders-key"),
                        version: Version::Number(1),
                    })),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
            let doomed = delete.to_string();
            *lock(&enc.stage_hook) = Some(Box::new(move || {
                if doomed.is_empty() {
                    return;
                }
                let (reg, doomed) = (reg.clone(), doomed.clone());
                tokio::task::block_in_place(|| {
                    tokio::runtime::Handle::current().block_on(async move {
                        reg.delete_version(&Subject::new(&doomed), Version::Number(1), false)
                            .await
                            .unwrap();
                    })
                });
            }));
            let info = SchemaInfo {
                format: "protobuf".into(),
                source: Some("header".into()),
                subject: Some("orders-value".into()),
                version: Some(1),
                ..Default::default()
            };
            let mut r = ProduceRecord {
                key: Some(Bytes::from_static(br#"{"n":42}"#)),
                value: Some(Bytes::from_static(br#"{"price":{"amount":1}}"#)),
                headers: vec![Header::new("old", Some(Bytes::from_static(b"1")))],
                ..Default::default()
            };
            let original = r.clone();
            let trace = [Header::new("trace", Some(Bytes::from_static(b"new")))];
            let result = enc
                .encode_with_headers("t", &mut r, None, Some(&info), Some(&trace))
                .await;
            if ok {
                result.unwrap_or_else(|e| panic!("{delete:?}: {e}"));
                assert_eq!(r.key.as_deref(), Some(&[0, 0, 0, 0, 8, 0, 8, 42][..]));
                assert_eq!(r.value.as_deref(), Some(&[10, 2, 8, 1][..]), "{delete:?}");
                assert_eq!(r.headers.len(), 2, "{:?}", r.headers);
                assert_eq!(r.headers[0], trace[0], "replacement headers applied");
            } else {
                let e = result.unwrap_err();
                // The error names the exact stale pin (subject and version), not another.
                let text = e.to_string();
                assert!(text.contains("conflicting writers"), "{delete:?}: {e}");
                assert!(
                    text.contains(&format!("/subjects/{delete}/versions/1")),
                    "{delete:?}: {e}"
                );
                for other in ["orders-key", "orders-value", "price"] {
                    assert_eq!(text.contains(other), other == delete, "{delete:?}: {e}");
                }
                assert_eq!(r, original, "{delete:?}: no partial edit");
            }
        }
    }

    #[tokio::test]
    async fn msgpack_decoder_and_input_round_trip() {
        let dec = SchemaDecoder(Arc::new(
            Decoder::new(
                None,
                DecoderOptions {
                    value: DecodeAs::Msgpack,
                    ..Default::default()
                },
            )
            .unwrap(),
        ));
        let packed = kaf_codec::msgpack::encode(&serde_json::json!({"a": 1}));
        dec.prepare("t", &[], &packed, false).await;
        let d = dec.decode("t", &[], &packed, false).unwrap();
        assert_eq!(d.json.get(), r#"{"a":1}"#);
        let info = d.schema.unwrap();
        assert_eq!(info.format, "msgpack");

        let enc = RecordEncoder::new(None, "t", EncodeSettings::default())
            .await
            .unwrap();
        let mut r = ProduceRecord {
            value: Some(Bytes::from_static(br#"{"a":1}"#)),
            ..Default::default()
        };
        enc.encode("t", &mut r, None, Some(&info)).await.unwrap();
        assert_eq!(r.value.as_deref(), Some(packed.as_slice()));
        // Explicit-format errors become warnings, not panics.
        assert!(dec.decode("t", &[], &[0x92], false).is_none());
        assert_eq!(dec.0.take_warnings().len(), 1);
    }

    /// A schema-ID header from jsonl input must not outlive re-encoding of
    /// its side (it would override the new payload's prefix on read).
    #[tokio::test]
    async fn re_encoding_drops_the_stale_schema_id_header() {
        let enc = RecordEncoder::new(None, "t", EncodeSettings::default())
            .await
            .unwrap();
        let mut r = ProduceRecord {
            key: Some(Bytes::from_static(br#"{"k":1}"#)),
            value: Some(Bytes::from_static(br#"{"a":1}"#)),
            headers: vec![
                Header::new(
                    kaf_codec::wire::VALUE_SCHEMA_ID_HEADER,
                    Some(Bytes::from_static(b"stale")),
                ),
                Header::new(
                    kaf_codec::wire::KEY_SCHEMA_ID_HEADER,
                    Some(Bytes::from_static(b"keep")),
                ),
                Header::new("other", Some(Bytes::from_static(b"x"))),
            ],
            ..Default::default()
        };
        let info = SchemaInfo {
            format: "msgpack".into(),
            ..Default::default()
        };
        // Only the value is re-encoded: its header goes, the key's stays.
        enc.encode("t", &mut r, None, Some(&info)).await.unwrap();
        let names: Vec<&str> = r.headers.iter().map(|h| h.key.as_str()).collect();
        assert_eq!(names, [kaf_codec::wire::KEY_SCHEMA_ID_HEADER, "other"]);
        enc.encode("t", &mut r, Some(&info), None).await.unwrap();
        let names: Vec<&str> = r.headers.iter().map(|h| h.key.as_str()).collect();
        assert_eq!(names, ["other"]);
    }

    #[test]
    fn replay_uses_the_last_header_on_each_side_when_both_ids_are_known() {
        let info = SchemaInfo {
            format: "protobuf".into(),
            id: Some(7),
            guid: Some("01010101-0101-0101-0101-010101010101".into()),
            source: Some("header".into()),
            ..Default::default()
        };
        let guid = Bytes::from([&[1; 17][..], &[0]].concat());
        let headers = [
            Header::new(wire::KEY_SCHEMA_ID_HEADER, Some(guid.clone())),
            Header::new(wire::VALUE_SCHEMA_ID_HEADER, Some(guid)),
            Header::new(
                wire::KEY_SCHEMA_ID_HEADER,
                Some(Bytes::from_static(&[0, 0, 0, 0, 7, 0])),
            ),
        ];
        assert_eq!(
            input_placement(&info, &headers, true),
            IdPlacement::HeaderId
        );
        assert_eq!(input_placement(&info, &headers, false), IdPlacement::Header);
    }

    #[tokio::test]
    async fn numeric_override_does_not_drop_a_guid_only_schema() {
        let info = SchemaInfo {
            format: "json".into(),
            guid: Some("01010101-0101-0101-0101-010101010101".into()),
            source: Some("header".into()),
            ..Default::default()
        };
        let enc = RecordEncoder::new(
            None,
            "t",
            EncodeSettings {
                placement_override: Some(IdPlacement::Prefix),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let mut r = ProduceRecord {
            value: Some(Bytes::from_static(b"{}")),
            ..Default::default()
        };
        let error = enc
            .encode("t", &mut r, None, Some(&info))
            .await
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("no schema registry is configured")
                && error.to_string().contains("consume --exact -o jsonl"),
            "{error}"
        );
    }

    #[test]
    fn input_schema_cache_key_separates_key_and_value() {
        let sel = SchemaSelector::Id(7);
        let info = SchemaInfo {
            format: "avro".into(),
            id: Some(7),
            ..Default::default()
        };
        let k = input_key(&sel, &info, IdPlacement::Header, true);
        let v = input_key(&sel, &info, IdPlacement::Header, false);
        assert_ne!(k, v);
        assert_eq!(k, input_key(&sel, &info, IdPlacement::Header, true));
    }

    #[tokio::test]
    async fn registry_schemas_need_a_registry() {
        let s = EncodeSettings {
            value_schema: Some(SchemaSelector::Id(1)),
            ..Default::default()
        };
        assert!(RecordEncoder::new(None, "t", s).await.is_err());
        let enc = RecordEncoder::new(None, "t", EncodeSettings::default())
            .await
            .unwrap();
        let mut r = ProduceRecord {
            value: Some(Bytes::from_static(b"{}")),
            ..Default::default()
        };
        let info = SchemaInfo {
            format: "avro".into(),
            id: Some(1),
            source: Some("prefix-v0".into()),
            ..Default::default()
        };
        let e = enc
            .encode("t", &mut r, None, Some(&info))
            .await
            .unwrap_err();
        assert!(
            e.to_string().contains("no schema registry is configured"),
            "{e}"
        );
    }
}
