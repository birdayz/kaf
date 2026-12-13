//! Record decoding (RFC 0005 "Decoding").
//!
//! `auto`: a record's key/value is decoded via the registry when it is
//! registry-framed (header, V1 or V0 prefix), the lookup succeeds and the payload
//! decodes; otherwise it falls through, so a text value that happens to start with
//! `0x00` is shown as text. Lookup failures are reported once per schema ID (see
//! [`Decoder::take_warnings`]), not per record. Explicit formats turn every
//! failure into an error. Once an encryption contract is known, format, framing
//! and payload failures mask the whole key or value instead of falling through.
//! Strict errors carry the same mask for callers that display the record.

use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use std::sync::{Arc, Mutex};

use prost_reflect::MessageDescriptor;
use serde::Serialize;
use serde_json::Value as Json;
use tokio::sync::OnceCell;
use uuid::Uuid;

use crate::avro::AvroJson;
use crate::compiled::Compiled;
use crate::contract::{Contract, ENCRYPTED};
use crate::error::CodecError;
use crate::protobuf::{self, LocalProtos};
use crate::registry::{
    CodecProof, MaskDependencies, NumericRead, RegistryClient, RegistryError, Schema, SchemaType,
    SubjectVersionRef,
};
use crate::subject::Subject;
use crate::wire::{self, Frame, IdSource, Prefix, SchemaId};
use crate::{json_schema, msgpack};

/// How to decode a key or value.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DecodeAs {
    /// Registry wire formats when present, then local Protobuf, else nothing
    /// (the caller renders JSON/text/binary itself).
    #[default]
    Auto,
    Avro,
    Protobuf,
    JsonSchema,
    Msgpack,
    /// Never decode; the caller renders the bytes (`string`, `json`, `hex`, ...).
    Raw,
}

impl FromStr for DecodeAs {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "avro" => Ok(Self::Avro),
            "protobuf" | "proto" => Ok(Self::Protobuf),
            "json-schema" | "jsonschema" => Ok(Self::JsonSchema),
            "msgpack" | "messagepack" => Ok(Self::Msgpack),
            "raw" | "none" => Ok(Self::Raw),
            _ => Err(format!(
                "unknown format {s:?}: expected auto, avro, protobuf, json-schema, msgpack or raw"
            )),
        }
    }
}

impl DecodeAs {
    fn expected(self) -> Option<SchemaType> {
        match self {
            DecodeAs::Avro => Some(SchemaType::Avro),
            DecodeAs::Protobuf => Some(SchemaType::Protobuf),
            DecodeAs::JsonSchema => Some(SchemaType::Json),
            _ => None,
        }
    }

    fn name(self) -> &'static str {
        match self {
            DecodeAs::Auto => "auto",
            DecodeAs::Avro => "avro",
            DecodeAs::Protobuf => "protobuf",
            DecodeAs::JsonSchema => "json-schema",
            DecodeAs::Msgpack => "msgpack",
            DecodeAs::Raw => "raw",
        }
    }
}

/// Decoder settings.
#[derive(Clone, Debug)]
pub struct DecoderOptions {
    pub key: DecodeAs,
    pub value: DecodeAs,
    pub avro_json: AvroJson,
    /// Validate JSON Schema payloads.
    pub validate: bool,
    /// Local .proto files (kaf 0.2 `--proto-include`).
    pub local_protos: Option<Arc<LocalProtos>>,
    /// `--key-proto-type`.
    pub key_proto_type: Option<String>,
    /// `--proto-type`.
    pub value_proto_type: Option<String>,
    /// Cache each ID's owners until its writer changes or a registration or
    /// deletion in the same context may have changed the subject list.
    pub resolve_subjects: bool,
}

impl Default for DecoderOptions {
    fn default() -> Self {
        Self {
            key: DecodeAs::Auto,
            value: DecodeAs::Auto,
            avro_json: AvroJson::Plain,
            validate: false,
            local_protos: None,
            key_proto_type: None,
            value_proto_type: None,
            resolve_subjects: true,
        }
    }
}

/// Where the schema of a decoded record came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum SchemaSource {
    Header,
    PrefixV0,
    PrefixV1,
    /// Local .proto files (`--proto-type`).
    Local,
}

impl From<IdSource> for SchemaSource {
    fn from(s: IdSource) -> Self {
        match s {
            IdSource::Header => SchemaSource::Header,
            IdSource::PrefixV0 => SchemaSource::PrefixV0,
            IdSource::PrefixV1 => SchemaSource::PrefixV1,
        }
    }
}

/// Schema info carried by decoded records (`value_schema` / `key_schema`).
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct SchemaRef {
    pub format: SchemaType,
    pub id: Option<i32>,
    pub guid: Option<String>,
    pub subject: Option<String>,
    pub version: Option<i32>,
    pub context: Option<String>,
    pub source: SchemaSource,
    /// Protobuf message full name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message_type: Option<String>,
    /// Paths of fields shown as `<encrypted>` (data-contract encryption rules).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub encrypted: Vec<String>,
}

/// A decoded key or value.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Decoded {
    pub value: Json,
    pub schema: Option<SchemaRef>,
}

/// Cached `/schemas/ids/{id}/versions` result (`None` when the lookup failed).
type SubjectLookup = Arc<OnceCell<Option<Arc<Vec<SubjectVersionRef>>>>>;

// Replace a stale cell rather than retaining every revision. A late reply
// can only fill its own cell, not a new one allocated for the same ID.
#[derive(Default)]
struct SubjectCache {
    cells: HashMap<(String, i32), SubjectCell>,
}

#[derive(Default)]
struct SubjectCell {
    writer: u64,
    owners: u64,
    lookup: SubjectLookup,
}

impl SubjectCache {
    fn lookup(&mut self, reg: &RegistryClient, read: &NumericRead) -> Option<SubjectLookup> {
        // A late preparation for an older writer must not displace a newer cell.
        reg.check_numeric(read).ok()?;
        let (context, id, writer) = read.subject_key();
        let owners = reg.subjects_revision(&context);
        let cell = self.cells.entry((context, id)).or_default();
        if (cell.writer, cell.owners) != (writer, owners) {
            *cell = SubjectCell {
                writer,
                owners,
                lookup: SubjectLookup::default(),
            };
        }
        Some(cell.lookup.clone())
    }

    fn cached(&self, read: &NumericRead) -> Option<(u64, SubjectLookup)> {
        let (context, id, writer) = read.subject_key();
        let cell = self.cells.get(&(context, id))?;
        (cell.writer == writer).then(|| (cell.owners, cell.lookup.clone()))
    }
}

/// A decoded payload: JSON, Protobuf message type, paths shown as `<encrypted>`.
type Decoding = (Json, Option<String>, Vec<String>);

const VERIFY_FAILURE: &str =
    "cannot verify protected writer schema; check the registry context and schema identity";

/// A decoder has one ID lookup context. A successful lookup can teach us
/// about another frame even when its own cache cell was filled much earlier.
/// These links are evidence for masking, not for publishing an identity.
#[derive(Default)]
struct Aliases {
    numeric: HashMap<i32, (Uuid, String)>,
    writers: HashMap<Uuid, Writer>,
}

struct Writer {
    first: Arc<Schema>,
    context: String,
    protected: bool,
    conflict: bool,
    // Only a successful GUID preparation can independently verify a denied ID.
    guid_codec: Option<Arc<VerifiedCodec>>,
}

impl Aliases {
    fn observe(
        &mut self,
        id: SchemaId,
        schema: &Arc<Schema>,
        context: &str,
        verified: Option<&Arc<VerifiedCodec>>,
    ) {
        let guid = match id {
            SchemaId::Id(n) => {
                let Some(g) = schema.guid.as_deref().and_then(|s| Uuid::parse_str(s).ok()) else {
                    return;
                };
                self.numeric.insert(n, (g, context.into()));
                g
            }
            SchemaId::Guid(g) => {
                // verify_guid clears any ID that did not match locally.
                if let Some(n) = schema.id {
                    self.numeric.entry(n).or_insert_with(|| (g, context.into()));
                }
                g
            }
        };
        let writer = self.writers.entry(guid).or_insert_with(|| Writer {
            first: schema.clone(),
            context: context.into(),
            protected: false,
            conflict: false,
            guid_codec: None,
        });
        if matches!(id, SchemaId::Guid(_)) {
            writer.guid_codec = verified.cloned();
        }
        writer.protected |= Contract::enabled(schema.rule_set.as_ref());
        let prior = &writer.first;
        writer.conflict |= verified.is_none()
            || !prior.same_writer_across(&writer.context, schema, context)
            || prior.metadata != schema.metadata
            || prior.rule_set != schema.rule_set;
    }

    fn fallback(
        &self,
        id: SchemaId,
        entry: Option<&Entry>,
        failed: Option<&NumericRead>,
        reg: &RegistryClient,
        stale: bool,
    ) -> Option<Entry> {
        let (writer, alias_context) = match id {
            SchemaId::Id(n) => match self.numeric.get(&n) {
                Some((g, ctx)) => (self.writers.get(g), Some(ctx.as_str())),
                None => (None, None),
            },
            SchemaId::Guid(g) => (self.writers.get(&g), None),
        };
        let current = entry.filter(|e| e.contract.is_some());
        let context = entry.map(|e| e.context.as_str()).or(alias_context);
        let (context, format) = if let Some(old) = current.filter(|_| stale) {
            (old.context.clone(), old.format)
        } else if let Some(writer) =
            writer.filter(|w| w.protected && (current.is_none() || w.conflict))
        {
            (
                context.unwrap_or(reg.context()).to_owned(),
                writer.first.schema_type,
            )
        } else {
            // Even without a verified alias, another lookup may have learned
            // protection for this exact frame after its cache cell was filled.
            reg.protected_format(
                context,
                id,
                entry.and_then(Entry::numeric).or(failed),
                current.map(|e| (e.has_metadata, &e.dependencies)),
            )?
        };
        // Missing or inconsistent evidence cannot support a selective mask or
        // a derived identity. Keep only the ID or GUID present on the wire.
        let (id, guid) = frame_identity(id, None);
        Some(Entry {
            format: entry.map_or(format, |e| e.format),
            compiled: if stale {
                Prepared::Disputed
            } else if let Some(entry) = entry {
                entry.compiled.clone()
            } else if let Some(codec) = writer
                .filter(|w| !w.conflict)
                .and_then(|w| w.guid_codec.as_ref())
                && id.is_some()
            {
                Prepared::MaskedAlias(codec.clone())
            } else {
                Prepared::Unverified
            },
            contract: Some(Contract::whole()),
            has_metadata: false,
            dependencies: MaskDependencies::default(),
            context,
            id,
            guid,
        })
    }
}

/// Only a verified registry reply may supply a second identity.
fn frame_identity(id: SchemaId, verified: Option<&Schema>) -> (Option<i32>, Option<String>) {
    match id {
        SchemaId::Id(i) => (Some(i), verified.and_then(|s| s.guid.clone())),
        SchemaId::Guid(g) => (verified.and_then(|s| s.id), Some(g.to_string())),
    }
}

#[derive(Debug)]
struct VerifiedCodec {
    compiled: Compiled,
    numeric: Option<NumericRead>,
    pins: CodecProof,
}

#[derive(Clone, Debug)]
enum Prepared {
    Ready(Arc<VerifiedCodec>),
    Unverified,
    // A denied numeric frame can use a verified alias for subjects, never for decoding.
    MaskedAlias(Arc<VerifiedCodec>),
    // A verified numeric ID can outlive failure to compile the schema itself.
    PreparationFailed(Option<NumericRead>),
    // Only the whole-side mask survives a dispute. Even public Protobuf
    // indexes and subject names cannot be interpreted with the old writer.
    Disputed,
}

#[derive(Debug)]
struct Entry {
    format: SchemaType,
    // Protected entries keep their identity and mask even on preparation
    // failure. Ordinary preparation failures are cached as lookup errors.
    compiled: Prepared,
    /// Encryption rules of the schema (RFC 0005 "Data contracts").
    contract: Option<Contract>,
    has_metadata: bool,
    dependencies: MaskDependencies,
    context: String,
    id: Option<i32>,
    guid: Option<String>,
}

impl Entry {
    fn numeric(&self) -> Option<&NumericRead> {
        match &self.compiled {
            Prepared::Ready(writer) | Prepared::MaskedAlias(writer) => writer.numeric.as_ref(),
            Prepared::PreparationFailed(read) => read.as_ref(),
            Prepared::Unverified | Prepared::Disputed => None,
        }
    }

    fn check(&self, reg: &RegistryClient) -> Result<(), RegistryError> {
        if let Some(read) = self.numeric() {
            reg.check_numeric(read)?;
        }
        if let Prepared::Ready(writer) | Prepared::MaskedAlias(writer) = &self.compiled {
            writer.pins.check(reg)?;
        }
        Ok(())
    }

    fn subject_read(&self) -> Option<&NumericRead> {
        self.numeric()
            .filter(|read| self.id == Some(read.id) && self.context == read.context)
    }
}

#[derive(Clone)]
struct LoadFailure {
    message: String,
    // Never use this for decoding or owner discovery. It only records which
    // preferred miss preceded a failed default lookup or verification.
    fallback: Option<Arc<NumericRead>>,
}

/// One in-flight lookup per ID. A late failure cannot overwrite an entry
/// whose encryption rules are already known to another caller.
type EntryCell = Arc<OnceCell<Result<Arc<Entry>, LoadFailure>>>;

/// Decodes record keys and values. Share one per consume session: it caches
/// schemas, compiled codecs and subject lookups.
pub struct Decoder {
    registry: Option<Arc<RegistryClient>>,
    opts: DecoderOptions,
    key_proto: Option<MessageDescriptor>,
    value_proto: Option<MessageDescriptor>,
    entries: Mutex<HashMap<SchemaId, EntryCell>>,
    aliases: Mutex<Aliases>,
    subjects: Mutex<SubjectCache>,
    warned: Mutex<HashSet<String>>,
    warnings: Mutex<Vec<String>>,
}

impl Decoder {
    /// Resolves `--proto-type` / `--key-proto-type` up front so typos fail
    /// before any record is read.
    pub fn new(
        registry: Option<Arc<RegistryClient>>,
        opts: DecoderOptions,
    ) -> Result<Self, CodecError> {
        let resolve =
            |ty: &Option<String>, flag: &str| -> Result<Option<MessageDescriptor>, CodecError> {
                match (ty, &opts.local_protos) {
                    (None, _) => Ok(None),
                    (Some(t), Some(p)) => p.message(t).map(Some).map_err(CodecError::Usage),
                    (Some(_), None) => Err(CodecError::Usage(format!(
                        "{flag} needs --proto-include with the directories of your .proto files"
                    ))),
                }
            };
        let key_proto = resolve(&opts.key_proto_type, "--key-proto-type")?;
        let value_proto = resolve(&opts.value_proto_type, "--proto-type")?;
        Ok(Self {
            registry,
            opts,
            key_proto,
            value_proto,
            entries: Mutex::default(),
            aliases: Mutex::default(),
            subjects: Mutex::default(),
            warned: Mutex::default(),
            warnings: Mutex::default(),
        })
    }

    pub fn options(&self) -> &DecoderOptions {
        &self.opts
    }

    /// Warnings gathered since the last call (each reported once per decoder).
    /// Front ends print them to stderr.
    pub fn take_warnings(&self) -> Vec<String> {
        std::mem::take(&mut *lock(&self.warnings))
    }

    /// Decodes a key (`is_key`) or value. `Ok(None)` means "not decoded by a
    /// schema-aware codec": render the bytes as JSON/text/binary.
    pub async fn decode<K, V>(
        &self,
        topic: &str,
        headers: &[(K, Option<V>)],
        bytes: &[u8],
        is_key: bool,
    ) -> Result<Option<Decoded>, CodecError>
    where
        K: AsRef<str>,
        V: AsRef<[u8]>,
    {
        self.prepare(headers, bytes, is_key).await;
        self.decode_prepared(topic, headers, bytes, is_key)
    }

    /// Caches the frame's writer or its preparation error for
    /// [`decode_prepared`](Self::decode_prepared). Subject resolution is optional:
    /// lookup failures leave the subject and version unset without failing the
    /// record. Invalid owner lists are retried on the next preparation. Other
    /// misses are cached until the writer or the context's owners change.
    pub async fn prepare<K, V>(&self, headers: &[(K, Option<V>)], bytes: &[u8], is_key: bool)
    where
        K: AsRef<str>,
        V: AsRef<[u8]>,
    {
        let mode = if is_key {
            self.opts.key
        } else {
            self.opts.value
        };
        if matches!(mode, DecodeAs::Raw | DecodeAs::Msgpack) || self.registry.is_none() {
            return;
        }
        if let Prefix::Registry(frame) = wire::find_frame(headers, bytes, is_key)
            && let Ok(entry) = self.entry(frame.id).await
        {
            self.load_subjects(&entry).await;
        }
    }

    /// Decodes with what [`prepare`](Self::prepare) cached, without I/O. A frame
    /// whose schema was not prepared counts as a failed lookup.
    pub fn decode_prepared<K, V>(
        &self,
        topic: &str,
        headers: &[(K, Option<V>)],
        bytes: &[u8],
        is_key: bool,
    ) -> Result<Option<Decoded>, CodecError>
    where
        K: AsRef<str>,
        V: AsRef<[u8]>,
    {
        let mode = if is_key {
            self.opts.key
        } else {
            self.opts.value
        };
        let local = if is_key {
            &self.key_proto
        } else {
            &self.value_proto
        };
        let what = if is_key { "key" } else { "value" };
        let strict = mode != DecodeAs::Auto;
        match mode {
            DecodeAs::Raw => return Ok(None),
            DecodeAs::Msgpack => {
                return msgpack::decode(bytes)
                    .map(|value| {
                        Some(Decoded {
                            value,
                            schema: None,
                        })
                    })
                    .map_err(|e| CodecError::Decode(format!("{what} of topic {topic}: {e}")));
            }
            _ => {}
        }

        let check_local_header = || {
            let reserved = if is_key {
                wire::KEY_SCHEMA_ID_HEADER
            } else {
                wire::VALUE_SCHEMA_ID_HEADER
            };
            if headers.iter().any(|(name, _)| name.as_ref() == reserved) {
                return Err(CodecError::Decode(format!(
                    "{what} of topic {topic} has an invalid {reserved} header; cannot safely decode with a local Protobuf type"
                )));
            }
            Ok(())
        };
        match wire::find_frame(headers, bytes, is_key) {
            Prefix::Registry(frame) => {
                match &self.registry {
                    Some(_) => {
                        match self.cached_entry(frame.id) {
                            Ok(entry) => {
                                let decoded = if let Some(want) = mode.expected()
                                    && want != entry.format
                                {
                                    Err(format!(
                                        "expected {}; use --{what}-format auto",
                                        mode.name()
                                    ))
                                } else {
                                    self.decode_with(&entry, &frame)
                                };
                                match decoded {
                                    Ok((value, message_type, encrypted)) => {
                                        let schema = self.schema_ref(
                                            &entry,
                                            &frame,
                                            topic,
                                            is_key,
                                            message_type,
                                            encrypted,
                                        );
                                        return Ok(Some(Decoded {
                                            value,
                                            schema: Some(schema),
                                        }));
                                    }
                                    Err(e) => {
                                        let msg = format!(
                                            "{what} of topic {topic}: {} payload does not decode with schema {}: {e}",
                                            entry.format, frame.id
                                        );
                                        if entry.contract.is_some() {
                                            // Never pass protected data to local or raw rendering.
                                            let masked = Decoded {
                                                value: Json::String(ENCRYPTED.into()),
                                                schema: Some(self.schema_ref(
                                                    &entry,
                                                    &frame,
                                                    topic,
                                                    is_key,
                                                    None,
                                                    vec!["$".into()],
                                                )),
                                            };
                                            if strict {
                                                return Err(CodecError::EncryptedFrame {
                                                    message: msg,
                                                    masked: Box::new(masked),
                                                });
                                            }
                                            self.warn_once(format!("decode {}", frame.id), msg);
                                            return Ok(Some(masked));
                                        }
                                        if strict {
                                            return Err(CodecError::Decode(msg));
                                        }
                                        self.warn_once(format!("decode {}", frame.id), msg);
                                    }
                                }
                            }
                            Err(e) => {
                                if strict {
                                    return Err(CodecError::Decode(format!(
                                        "{what} of topic {topic} references schema {}: {e}",
                                        frame.id
                                    )));
                                }
                                self.warn_once(
                                format!("lookup {}", frame.id),
                                format!(
                                    "{what}s of topic {topic} look Schema Registry framed (schema {}), but the lookup failed: {e}",
                                    frame.id
                                ),
                            );
                            }
                        }
                    }
                    None if strict && local.is_none() => {
                        return Err(CodecError::Usage(format!(
                            "{what} of topic {topic} is Schema Registry framed (schema {}), but no schema registry is configured; set schema-registry-url for the cluster or pass --schema-registry URL",
                            frame.id
                        )));
                    }
                    None => {}
                }
                // Local Protobuf for framed payloads (e.g. registry unreachable).
                if let Some(desc) = local {
                    if frame.source != IdSource::Header {
                        check_local_header()?;
                    }
                    let decoded = frame
                        .protobuf_parts()
                        .map_err(|e| e.to_string())
                        .and_then(|(_, rest)| protobuf::decode(desc, rest));
                    // A payload prefix might be coincidental. A recognized ID
                    // header must never be downgraded to unframed local data.
                    if let Err(e) = &decoded
                        && frame.source == IdSource::Header
                    {
                        return Err(CodecError::Decode(format!(
                            "{what} of topic {topic} with schema header {} is not a framed {}: {e}",
                            frame.id,
                            desc.full_name()
                        )));
                    }
                    if let Ok(value) = decoded {
                        let (id, guid) = frame_identity(frame.id, None);
                        return Ok(Some(Decoded {
                            value,
                            schema: Some(SchemaRef {
                                format: SchemaType::Protobuf,
                                id,
                                guid,
                                subject: None,
                                version: None,
                                context: None,
                                source: SchemaSource::Local,
                                message_type: Some(desc.full_name().to_string()),
                                encrypted: Vec::new(),
                            }),
                        }));
                    }
                }
                if self.registry.is_none() {
                    self.warn_once(
                        "no registry".into(),
                        format!(
                            "{what}s of topic {topic} look Schema Registry framed (schema {}), but no schema registry is configured; set schema-registry-url or pass --schema-registry URL",
                            frame.id
                        ),
                    );
                }
                if strict && local.is_none() {
                    return Err(CodecError::Decode(format!(
                        "{what} of topic {topic} could not be decoded as {}",
                        mode.name()
                    )));
                }
            }
            Prefix::Glue(g) => {
                let msg = format!(
                    "{what}s of topic {topic} use AWS Glue Schema Registry framing (schema version {}); Glue decoding is not supported",
                    g.schema_version_id
                );
                if strict {
                    return Err(CodecError::Decode(msg));
                }
                self.warn_once("glue".into(), msg);
            }
            Prefix::None => {
                if strict && local.is_none() {
                    return Err(CodecError::Decode(format!(
                        "{what} of topic {topic} is not Schema Registry framed (no schema ID header or prefix); use --{what}-format auto"
                    )));
                }
            }
        }

        if let Some(desc) = local {
            check_local_header()?;
            return protobuf::decode(desc, bytes)
                .map(|value| {
                    Some(Decoded {
                        value,
                        schema: Some(SchemaRef {
                            format: SchemaType::Protobuf,
                            id: None,
                            guid: None,
                            subject: None,
                            version: None,
                            context: None,
                            source: SchemaSource::Local,
                            message_type: Some(desc.full_name().to_string()),
                            encrypted: Vec::new(),
                        }),
                    })
                })
                .map_err(|e| {
                    CodecError::Decode(format!(
                        "{what} of topic {topic} is not a {}: {e}",
                        desc.full_name()
                    ))
                });
        }
        Ok(None)
    }

    fn cached_entry(&self, id: SchemaId) -> Result<Arc<Entry>, String> {
        let cached = lock(&self.entries)
            .get(&id)
            .and_then(|cell| cell.get())
            .cloned()
            .unwrap_or_else(|| {
                Err(LoadFailure {
                    message: "schema was not loaded (Decoder::prepare was not called)".into(),
                    fallback: None,
                })
            });
        // A successful preparation can become stale, including during the
        // subsequent subject lookup. Failure never bypasses protection learned
        // for an earlier denied, missing or now-disputed entry.
        let fallback = if let Some(reg) = &self.registry {
            let entry = cached.as_deref().ok();
            let failed = cached.as_ref().err().and_then(|e| e.fallback.as_deref());
            let conflict = entry.and_then(|e| e.check(reg).err());
            let stale = conflict.is_some() || failed.is_some_and(|r| reg.check_numeric(r).is_err());
            let mask = lock(&self.aliases).fallback(id, entry, failed, reg, stale);
            if mask.is_none()
                && let Some(error) = conflict
            {
                return Err(error.to_string());
            }
            mask
        } else {
            None
        };
        let (entry, reason) = match fallback {
            Some(masked) => (
                Arc::new(masked),
                "incomplete or conflicting protection information",
            ),
            None => (
                cached.map_err(|e| e.message)?,
                "data-contract encryption rules",
            ),
        };
        // References and aliases can invalidate the compiled field selection
        // even before the first decode. Announce only the effective mask.
        if let Some(c) = &entry.contract {
            self.warn_once_with(format!("encrypted {id}"), || {
                let scope = if c.payload {
                    "the whole payload".into()
                } else {
                    c.fields
                        .iter()
                        .map(|p| p.escape_debug().to_string())
                        .collect::<Vec<_>>()
                        .join(", ")
                };
                format!("schema {id} has {reason}; kaf masks {scope} as {ENCRYPTED} and does not decrypt")
            });
        }
        Ok(entry)
    }

    async fn entry(&self, id: SchemaId) -> Result<Arc<Entry>, LoadFailure> {
        let cell = lock(&self.entries).entry(id).or_default().clone();
        cell.get_or_init(|| async {
            let mut fallback = None;
            let error = match self.load(id, &mut fallback).await {
                Ok(entry) => return Ok(Arc::new(entry)),
                Err(error) => error,
            };
            // The root binding set can exceed the reference budget before
            // compilation. Preserve the same whole-side mask and redacted
            // diagnostic as exhaustion deeper in the dependency walk.
            if matches!(error, CodecError::Registry(RegistryError::ReferenceLimit))
                && let Some(reg) = &self.registry
                && let Some(mut mask) =
                    lock(&self.aliases).fallback(id, None, fallback.as_ref(), reg, false)
            {
                mask.compiled = Prepared::PreparationFailed(None);
                return Ok(Arc::new(mask));
            }
            Err(LoadFailure {
                message: error.to_string(),
                fallback: fallback.map(Arc::new),
            })
        })
        .await
        .clone()
    }

    async fn load(
        &self,
        id: SchemaId,
        fallback: &mut Option<NumericRead>,
    ) -> Result<Entry, CodecError> {
        let Some(reg) = &self.registry else {
            return Err(CodecError::Usage("no schema registry configured".into()));
        };
        let (context, schema, verified) = match id {
            SchemaId::Id(i) => {
                let mut read = reg.numeric_read(reg.context(), i)?;
                let result = reg.read_with_fallback(&mut read).await;
                if read.context != reg.context() {
                    *fallback = Some(read.clone());
                }
                let mut schema = result?;
                let context = read.context.clone();
                let verified = Compiled::verify_numeric(reg, &read, Arc::make_mut(&mut schema))
                    .await
                    .map(|()| Some(read));
                (context, schema, verified)
            }
            SchemaId::Guid(g) => {
                let mut schema = reg.schema_by_guid(g).await?;
                let mut ctx = reg.context().to_owned();
                let verified =
                    Compiled::verify_guid(reg, g, Arc::make_mut(&mut schema), false, &mut ctx)
                        .await;
                (ctx, schema, verified)
            }
        };
        let protected = Contract::enabled(schema.rule_set.as_ref());
        let mut failure = Prepared::Unverified;
        let prepared = async {
            let numeric = verified?;
            // A global lookup may already have outlived its numeric reply.
            if let Some(read) = &numeric {
                reg.check_numeric(read)?;
            }
            failure = Prepared::PreparationFailed(numeric.clone());
            let (refs, pins) = reg.resolve_tracked(&schema.references, &context).await?;
            let compiled =
                Compiled::compile(schema.schema_type, &schema.schema, &refs, &id.to_string())?;
            let contract = if protected {
                let mask = match &compiled {
                    Compiled::Protobuf(p) => Contract::of_protobuf(&schema, p.file().parent_pool()),
                    _ => {
                        let named: Vec<_> = refs
                            .iter()
                            .map(|r| (r.name.as_str(), r.info.schema.as_str()))
                            .collect();
                        Contract::of_named(&schema, &named)
                    }
                };
                Some(mask.unwrap_or_else(Contract::whole))
            } else {
                None
            };
            let dependencies = if contract.as_ref().is_some_and(|mask| !mask.payload) {
                MaskDependencies::new(&refs)
            } else {
                MaskDependencies::default()
            };
            // Commit the alias only after the final dependency read and
            // compilation. Failed lookups still contribute masking evidence.
            failure = Prepared::Unverified;
            let pins = reg
                .confirm_codec(&context, numeric.as_ref(), pins, &schema, refs)
                .inspect_err(|error| {
                    // A disputed import invalidates the field selection just
                    // as it would on reuse. Do not retain even a masked alias.
                    if matches!(error, RegistryError::WriterConflict(_))
                        && contract.as_ref().is_some_and(|mask| !mask.payload)
                    {
                        failure = Prepared::Disputed;
                    }
                })?;
            let writer = VerifiedCodec {
                compiled,
                numeric,
                pins,
            };
            Ok::<_, CodecError>((Arc::new(writer), contract, dependencies))
        }
        .await;
        lock(&self.aliases).observe(
            id,
            &schema,
            &context,
            prepared.as_ref().ok().map(|(writer, _, _)| writer),
        );
        let (num, guid) = frame_identity(id, prepared.is_ok().then_some(&schema));
        let (compiled, contract, dependencies) = match prepared {
            Ok((writer, contract, deps)) => (Prepared::Ready(writer), contract, deps),
            Err(_) if protected => (
                failure,
                Some(Contract::whole()),
                MaskDependencies::default(),
            ),
            Err(e) => return Err(e),
        };
        Ok(Entry {
            format: schema.schema_type,
            compiled,
            contract,
            has_metadata: schema.metadata.is_some(),
            dependencies,
            context,
            id: num,
            guid,
        })
    }

    fn decode_with(&self, entry: &Entry, frame: &Frame<'_>) -> Result<Decoding, String> {
        let compiled = match &entry.compiled {
            Prepared::Ready(writer) => &writer.compiled,
            Prepared::Unverified | Prepared::MaskedAlias(_) => return Err(VERIFY_FAILURE.into()),
            Prepared::PreparationFailed(_) => return Err("cannot prepare protected writer schema; check schema syntax and access to its references".into()),
            Prepared::Disputed => return Ok((Json::String(ENCRYPTED.into()), None, vec!["$".into()])),
        };
        let payload = frame.payload;
        let encrypted_payload = entry.contract.as_ref().is_some_and(|c| c.payload);
        // Validators and decoders may include offending values in errors. Drop
        // those details before they reach warnings, tracing or strict callers.
        let payload_error = |error: String| {
            if entry.contract.is_some() {
                "protected payload failed decoding or validation; check the writer schema"
                    .to_string()
            } else {
                error
            }
        };
        if !frame.header_indexes.is_empty() && !matches!(compiled, Compiled::Protobuf(_)) {
            return Err("unexpected bytes after a non-Protobuf schema header ID".into());
        }
        let (mut value, message_type) = match compiled {
            Compiled::Protobuf(p) => {
                let selected = frame
                    .protobuf_parts()
                    .map_err(|e| e.to_string())
                    .and_then(|(indexes, rest)| Ok((p.message_for_indexes(&indexes)?, rest)));
                if encrypted_payload {
                    // Validate public indexes. With older ID-only framing, the
                    // indexes themselves may be inside the encrypted payload.
                    let message_type = match selected {
                        Ok((desc, _)) => Some(desc.full_name().to_string()),
                        Err(e) if !frame.header_indexes.is_empty() => return Err(e),
                        Err(_) => None,
                    };
                    (Json::Null, message_type)
                } else {
                    let (desc, rest) = if frame.header_indexes.is_empty() {
                        selected.map_err(payload_error)?
                    } else {
                        selected?
                    };
                    let v = protobuf::decode_message(&desc, rest, entry.contract.is_some())
                        .map_err(payload_error)?;
                    (v, Some(desc.full_name().to_string()))
                }
            }
            _ if encrypted_payload => (Json::Null, None),
            Compiled::Avro(a) => (
                a.decode(payload, self.opts.avro_json)
                    .map_err(payload_error)?,
                None,
            ),
            Compiled::Json(j) => {
                let v = json_schema::decode(payload).map_err(payload_error)?;
                // Validate the ciphertext as written: it is what the schema describes.
                if self.opts.validate {
                    j.validate(&v).map_err(payload_error)?;
                }
                (v, None)
            }
        };
        let encrypted = match (&entry.contract, &message_type) {
            (Some(c), Some(m)) => c.mask_message(&mut value, m),
            (Some(c), None) => c.mask(&mut value),
            _ => Vec::new(),
        };
        Ok((value, message_type, encrypted))
    }

    async fn load_subjects(&self, entry: &Entry) {
        if let (true, Some(read), Some(reg)) = (
            self.opts.resolve_subjects,
            entry.subject_read(),
            &self.registry,
        ) {
            let Some(cell) = lock(&self.subjects).lookup(reg, read) else {
                return;
            };
            // A stale dependency proof is not a failed subject request. Let
            // another frame with current pins initialize the same revision.
            let _ = cell
                .get_or_try_init(|| async {
                    entry.check(reg)?;
                    match reg.tracked_owners(&read.context, read.id).await {
                        // Don't make a malformed list a permanent cache miss.
                        Err(e @ RegistryError::InvalidResponse { .. }) => Err(e),
                        result => Ok(result.ok()),
                    }
                })
                .await;
        }
    }

    fn schema_ref(
        &self,
        entry: &Entry,
        frame: &Frame<'_>,
        topic: &str,
        is_key: bool,
        message_type: Option<String>,
        encrypted: Vec<String>,
    ) -> SchemaRef {
        let mut r = SchemaRef {
            format: entry.format,
            id: entry.id,
            guid: entry.guid.clone(),
            subject: None,
            version: None,
            context: Some(entry.context.clone()),
            source: frame.source.into(),
            message_type,
            encrypted,
        };
        // A conflict can arrive while a lookup is running or after the
        // cell was filled. Never borrow another revision's result or failure.
        let cell = entry
            .subject_read()
            .and_then(|read| lock(&self.subjects).cached(read));
        if let Some((revision, cell)) = cell
            && let Some(Some(refs)) = cell.get()
            && let Some(reg) = &self.registry
            && entry.check(reg).is_ok()
        {
            let want = format!("{topic}-{}", if is_key { "key" } else { "value" });
            let pick = refs
                .iter()
                .filter(|v| Subject::parse(&v.subject, None).name == want)
                .max_by_key(|v| v.version)
                .or_else(|| refs.first());
            if let Some(p) = pick
                && reg.subjects_revision(&entry.context) == revision
            {
                r.subject = Some(p.subject.clone());
                r.version = Some(p.version);
            }
        }
        r
    }

    /// Records a problem to report once (e.g. errors of explicit formats when the
    /// caller can only fall back to raw rendering).
    pub fn report(&self, message: String) {
        self.warn_once(message.clone(), message);
    }

    fn warn_once(&self, key: String, message: String) {
        self.warn_once_with(key, || message);
    }

    fn warn_once_with(&self, key: String, message: impl FnOnce() -> String) {
        if lock(&self.warned).insert(key) {
            let message = message();
            tracing::warn!("{message}");
            lock(&self.warnings).push(message);
        }
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
mod tests {
    use super::*;

    type Headers = Vec<(String, Option<Vec<u8>>)>;

    #[tokio::test]
    async fn auto_without_registry_falls_through_and_warns_once() {
        let d = Decoder::new(None, DecoderOptions::default()).unwrap();
        let framed = [0, 0, 0, 0, 1, b'x'];
        for _ in 0..3 {
            assert_eq!(
                d.decode("t", &Headers::new(), &framed, false)
                    .await
                    .unwrap(),
                None
            );
        }
        let w = d.take_warnings();
        assert_eq!(w.len(), 1, "{w:?}");
        assert!(w[0].contains("no schema registry is configured"));
        assert!(d.take_warnings().is_empty());
        assert_eq!(
            d.decode("t", &Headers::new(), b"plain", false)
                .await
                .unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn explicit_formats_are_strict() {
        let opts = DecoderOptions {
            value: DecodeAs::Avro,
            ..Default::default()
        };
        let d = Decoder::new(None, opts).unwrap();
        let e = d
            .decode("t", &Headers::new(), b"plain", false)
            .await
            .unwrap_err();
        assert!(e.to_string().contains("not Schema Registry framed"), "{e}");
        let e = d
            .decode("t", &Headers::new(), &[0, 0, 0, 0, 1], false)
            .await
            .unwrap_err();
        assert!(e.to_string().contains("no schema registry"), "{e}");
    }

    #[tokio::test]
    async fn msgpack_and_raw() {
        let opts = DecoderOptions {
            key: DecodeAs::Raw,
            value: DecodeAs::Msgpack,
            ..Default::default()
        };
        let d = Decoder::new(None, opts).unwrap();
        let v = d
            .decode("t", &Headers::new(), &[0x81, 0xa1, b'a', 0x01], false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(v.value, serde_json::json!({"a": 1}));
        assert_eq!(
            d.decode("t", &Headers::new(), b"x", true).await.unwrap(),
            None
        );
        assert!(
            d.decode("t", &Headers::new(), &[0x92], false)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn glue_is_reported() {
        let d = Decoder::new(None, DecoderOptions::default()).unwrap();
        let mut b = vec![3, 0];
        b.extend_from_slice(&[7; 16]);
        assert_eq!(
            d.decode("t", &Headers::new(), &b, false).await.unwrap(),
            None
        );
        assert!(d.take_warnings()[0].contains("AWS Glue"));
    }

    #[test]
    fn proto_type_requires_includes() {
        let opts = DecoderOptions {
            value_proto_type: Some("x.Y".into()),
            ..Default::default()
        };
        assert!(Decoder::new(None, opts).is_err());
        assert_eq!(
            "json-schema".parse::<DecodeAs>().unwrap(),
            DecodeAs::JsonSchema
        );
        assert!("bogus".parse::<DecodeAs>().is_err());
    }
}
