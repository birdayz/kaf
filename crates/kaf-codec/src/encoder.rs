//! Record encoding for produce (RFC 0005 "Encoding").

use std::fmt;
use std::str::FromStr;
use std::sync::Arc;

use prost_reflect::MessageDescriptor;
use serde_json::Value as Json;
use uuid::Uuid;

use crate::avro::AvroJson;
use crate::compiled::Compiled;
use crate::contract::Contract;
use crate::decoder::{SchemaRef, SchemaSource};
use crate::error::CodecError;
use crate::protobuf::{self, message_indexes};
use crate::registry::{NewSchema, RegistryClient, Schema, SchemaType};
use crate::subject::{Subject, SubjectVersion, Version};
use crate::wire::{self, SchemaId};

/// Which registered schema to encode with (`--value-schema` / `--key-schema`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SchemaSelector {
    /// `SUBJECT`, `SUBJECT@3`, `SUBJECT@latest`.
    Subject(SubjectVersion),
    /// `id:42`
    Id(i32),
    /// `guid:<uuid>`
    Guid(Uuid),
    /// `auto`: latest version of the subject from the naming strategy.
    Auto,
}

impl SchemaSelector {
    /// Parses a selector; unqualified subjects land in `context`.
    pub fn parse(s: &str, context: Option<&str>) -> Result<Self, String> {
        if let Some(id) = s.strip_prefix("id:") {
            return match id.parse::<i32>() {
                Ok(n) if n > 0 => Ok(Self::Id(n)),
                _ => Err(format!(
                    "invalid schema ID {id:?}: expected a positive number"
                )),
            };
        }
        if let Some(g) = s.strip_prefix("guid:") {
            return Uuid::parse_str(g)
                .map(Self::Guid)
                .map_err(|e| format!("invalid schema GUID {g:?}: {e}"));
        }
        if s == "auto" {
            return Ok(Self::Auto);
        }
        SubjectVersion::parse(s, context).map(Self::Subject)
    }
}

impl FromStr for SchemaSelector {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s, None)
    }
}

/// Subject naming strategy.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SubjectStrategy {
    /// `<topic>-key` / `<topic>-value`
    #[default]
    Topic,
    /// `<record full name>`
    Record,
    /// `<topic>-<record full name>`
    TopicRecord,
}

impl SubjectStrategy {
    /// The subject for a topic and (for record strategies) a record name.
    pub fn subject(
        self,
        topic: &str,
        is_key: bool,
        record: Option<&str>,
    ) -> Result<String, CodecError> {
        let need_record = || {
            record.map(str::to_string).ok_or_else(|| {
                CodecError::Usage(format!(
                    "subject strategy {self} needs the record name; pass a schema file or an explicit subject"
                ))
            })
        };
        Ok(match self {
            SubjectStrategy::Topic => format!("{topic}-{}", if is_key { "key" } else { "value" }),
            SubjectStrategy::Record => need_record()?,
            SubjectStrategy::TopicRecord => format!("{topic}-{}", need_record()?),
        })
    }
}

impl fmt::Display for SubjectStrategy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            SubjectStrategy::Topic => "topic",
            SubjectStrategy::Record => "record",
            SubjectStrategy::TopicRecord => "topic-record",
        })
    }
}

impl FromStr for SubjectStrategy {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        // Java class names are accepted too, as found in client configs.
        let short = s.rsplit('.').next().unwrap_or(s);
        match short.to_ascii_lowercase().as_str() {
            "topic" | "topicnamestrategy" => Ok(Self::Topic),
            "record" | "recordnamestrategy" => Ok(Self::Record),
            "topic-record" | "topicrecord" | "topicrecordnamestrategy" => Ok(Self::TopicRecord),
            _ => Err(format!(
                "unknown subject strategy {s:?}: expected topic, record or topic-record"
            )),
        }
    }
}

/// Where the schema ID goes (`--schema-id-in`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum IdPlacement {
    /// `0x00` + int32 ID (classic Confluent framing).
    #[default]
    Prefix,
    /// `0x01` + GUID.
    PrefixGuid,
    /// `__key_schema_id` / `__value_schema_id` header with the GUID; no prefix.
    Header,
    /// Replay a numeric schema ID header; not a CLI placement for new records.
    HeaderId,
}

impl FromStr for IdPlacement {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "prefix" => Ok(Self::Prefix),
            "prefix-guid" => Ok(Self::PrefixGuid),
            "header" => Ok(Self::Header),
            _ => Err(format!(
                "unknown ID placement {s:?}: expected prefix, prefix-guid or header"
            )),
        }
    }
}

/// Encoder settings.
#[derive(Clone, Debug, Default)]
pub struct EncoderOptions {
    pub strategy: SubjectStrategy,
    pub placement: IdPlacement,
    /// Normalize schemas when registering or looking them up.
    pub normalize: bool,
    /// Validate values against JSON Schemas before sending.
    pub validate: bool,
    /// Context for unqualified subjects.
    pub context: Option<String>,
}

/// A resolved schema, ready to encode many records.
#[derive(Debug, Clone)]
pub struct EncodeSchema {
    compiled: Arc<Compiled>,
    message: Option<(MessageDescriptor, Vec<i32>)>,
    is_key: bool,
    /// Payload errors can contain actual field values, even on validation failure.
    protected: bool,
    /// Placement used to resolve this schema, including the header ID kind.
    placement: IdPlacement,
    /// Schema info, as `key_schema` / `value_schema` in record output.
    pub info: SchemaRef,
}

impl EncodeSchema {
    pub fn schema_type(&self) -> SchemaType {
        self.compiled.schema_type()
    }

    fn input_error(&self, reg: &RegistryClient, detail: String) -> CodecError {
        let what = if self.is_key { "key" } else { "value" };
        let reason = if self.protected
            || reg.protect_input(
                self.info.context.as_deref().unwrap_or_default(),
                self.info.id,
                self.info.guid.as_deref(),
                false,
            ) {
            "protected input failed encoding or validation; check the input and writer schema"
        } else {
            &detail
        };
        CodecError::Encode(format!(
            "cannot encode {what} as {}: {reason}",
            self.schema_type()
        ))
    }
}

/// Encoded bytes plus the schema ID header for header placement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Encoded {
    pub bytes: Vec<u8>,
    pub header: Option<(&'static str, Vec<u8>)>,
}

/// Resolves schemas and encodes JSON values.
pub struct Encoder {
    registry: Arc<RegistryClient>,
    opts: EncoderOptions,
}

impl Encoder {
    pub fn new(registry: Arc<RegistryClient>, opts: EncoderOptions) -> Self {
        Self { registry, opts }
    }

    pub fn registry(&self) -> &Arc<RegistryClient> {
        &self.registry
    }

    /// Resolves a registered schema. `message_type` picks a Protobuf message
    /// (default: the first in the file).
    pub async fn resolve(
        &self,
        topic: &str,
        selector: &SchemaSelector,
        is_key: bool,
        message_type: Option<&str>,
    ) -> Result<EncodeSchema, CodecError> {
        let reg = &self.registry;
        let ctx = self.opts.context.as_deref();
        let (context, schema, subject, version) = match selector {
            SchemaSelector::Id(id) => {
                let (context, s) = reg.schema_by_id_any_context(*id).await?;
                let mut schema = Arc::unwrap_or_clone(s);
                schema.id = Some(*id);
                self.check_numeric(&context, &mut schema, None).await?;
                (context, schema, None, None)
            }
            SchemaSelector::Guid(g) => {
                let mut schema = Arc::unwrap_or_clone(reg.schema_by_guid(*g).await?);
                let numeric = matches!(
                    self.opts.placement,
                    IdPlacement::Prefix | IdPlacement::HeaderId
                );
                let checked =
                    Compiled::verify_guid(reg, *g, &mut schema, numeric, reg.context()).await;
                reg.protect_input(
                    checked.as_deref().unwrap_or(reg.context()),
                    schema.id,
                    Some(&g.to_string()),
                    Contract::enabled(schema.rule_set.as_ref()),
                );
                let context = checked?;
                (context, schema, None, None)
            }
            SchemaSelector::Subject(sv) => self.by_subject(&sv.subject, sv.version).await?,
            SchemaSelector::Auto => {
                let name = self.opts.strategy.subject(topic, is_key, None)?;
                self.by_subject(&Subject::parse(&name, ctx), Version::Latest)
                    .await?
            }
        };
        let compiled = Compiled::from_registry(
            reg,
            schema.schema_type,
            &schema.schema,
            &schema.references,
            &context,
            &describe(selector),
        )
        .await?;
        self.finish(
            compiled,
            is_key,
            message_type,
            context,
            schema.id,
            schema.guid,
            subject,
            version,
            Contract::enabled(schema.rule_set.as_ref()),
        )
    }

    /// Uses a local schema (`--value-schema-file`): registers it with `register`,
    /// otherwise looks up the identical registered version. The subject is
    /// `subject`, or comes from the naming strategy.
    #[allow(clippy::too_many_arguments)]
    pub async fn from_file(
        &self,
        topic: &str,
        schema: &NewSchema,
        subject: Option<Subject>,
        register: bool,
        is_key: bool,
        message_type: Option<&str>,
    ) -> Result<EncodeSchema, CodecError> {
        let ctx = subject
            .as_ref()
            .map(|s| s.context.clone())
            .or_else(|| self.opts.context.clone())
            .unwrap_or_else(|| crate::subject::DEFAULT_CONTEXT.into());
        let compiled = Compiled::from_registry(
            &self.registry,
            schema.schema_type,
            &schema.schema,
            &schema.references,
            &ctx,
            "file",
        )
        .await?;
        let subject = match subject {
            Some(s) => s,
            None => {
                let record = match (&compiled, message_type) {
                    (Compiled::Protobuf(p), Some(m)) => Some(
                        p.message(m)
                            .map_err(CodecError::Usage)?
                            .full_name()
                            .to_string(),
                    ),
                    _ => compiled.record_name(),
                };
                let name = self
                    .opts
                    .strategy
                    .subject(topic, is_key, record.as_deref())?;
                Subject::parse(&name, Some(&ctx))
            }
        };
        let (id, version, effective, unreadable) = if register {
            let r = self
                .registry
                .register(&subject, schema, self.opts.normalize)
                .await?;
            // Registration may return only an ID. Check the effective rules,
            // including server defaults, and withhold error details if unreadable.
            let local = self
                .registry
                .schema_by_id(&subject.context, r.id)
                .await
                .ok();
            let mut effective = Schema {
                id: Some(r.id),
                guid: r.guid,
                schema_type: r.schema_type.unwrap_or(schema.schema_type),
                schema: r.schema.unwrap_or_else(|| {
                    local.as_ref().map_or(&schema.schema, |s| &s.schema).clone()
                }),
                references: r.references.unwrap_or_else(|| {
                    local
                        .as_ref()
                        .map_or(&schema.references, |s| &s.references)
                        .clone()
                }),
                metadata: r.metadata,
                rule_set: r.rule_set,
            };
            self.check_numeric(&subject.context, &mut effective, local.as_deref())
                .await?;
            (r.id, r.version, effective, local.is_none())
        } else {
            match self
                .registry
                .lookup(&subject, schema, self.opts.normalize)
                .await
            {
                Ok(v) => {
                    let effective = self
                        .verified_version(&subject.context, v.to_schema())
                        .await?;
                    (v.id, Some(v.version), effective, false)
                }
                Err(e) if e.is_not_found() => {
                    return Err(CodecError::Usage(format!(
                        "the schema file is not registered under subject {subject}; pass --register to register it"
                    )));
                }
                Err(e) => return Err(e.into()),
            }
        };
        let protected = self.registry.protect_input(
            &subject.context,
            Some(id),
            effective.guid.as_deref(),
            Contract::enabled(effective.rule_set.as_ref())
                || Contract::enabled(schema.rule_set.as_ref()),
        );
        if effective.guid.is_some() {
            let conflict = || {
                CodecError::Usage("schema file and registry returned conflicting writer schemas or references; check the subject and registry context".into())
            };
            if effective.schema_type != schema.schema_type
                || effective.references != schema.references
            {
                return Err(conflict());
            }
            if effective.schema != schema.schema {
                let registered = Compiled::from_registry(
                    &self.registry,
                    effective.schema_type,
                    &effective.schema,
                    &effective.references,
                    &subject.context,
                    "registered writer",
                )
                .await?;
                if !compiled.same_writer(&registered) {
                    return Err(conflict());
                }
            }
        }
        self.finish(
            compiled,
            is_key,
            message_type,
            subject.context.clone(),
            Some(id),
            effective.guid,
            Some(subject.qualified()),
            version,
            protected || unreadable,
        )
    }

    /// A failed resolution can still reveal protection needed by a later
    /// row. Keep the requested ID, but only link a successfully verified GUID.
    async fn check_numeric(
        &self,
        context: &str,
        schema: &mut Schema,
        local: Option<&Schema>,
    ) -> Result<(), CodecError> {
        let result = Compiled::verify_numeric(&self.registry, schema, local).await;
        let protected = Contract::enabled(schema.rule_set.as_ref())
            || local.is_some_and(|s| Contract::enabled(s.rule_set.as_ref()));
        self.registry.protect_input(
            context,
            schema.id,
            if result.is_ok() {
                schema.guid.as_deref()
            } else {
                None
            },
            protected,
        );
        result
    }

    async fn verified_version(
        &self,
        context: &str,
        mut schema: Schema,
    ) -> Result<Schema, CodecError> {
        if let Some(id) = schema.id {
            let local = self.registry.schema_by_id(context, id).await.ok();
            self.check_numeric(context, &mut schema, local.as_deref())
                .await?;
        }
        Ok(schema)
    }

    async fn by_subject(
        &self,
        subject: &Subject,
        version: Version,
    ) -> Result<(String, Schema, Option<String>, Option<i32>), CodecError> {
        let v = self.registry.version(subject, version, false).await?;
        Ok((
            subject.context.clone(),
            self.verified_version(&subject.context, v.to_schema())
                .await?,
            Some(v.subject.clone()),
            Some(v.version),
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn finish(
        &self,
        compiled: Compiled,
        is_key: bool,
        message_type: Option<&str>,
        context: String,
        id: Option<i32>,
        guid: Option<String>,
        subject: Option<String>,
        version: Option<i32>,
        protected: bool,
    ) -> Result<EncodeSchema, CodecError> {
        let message = match &compiled {
            Compiled::Protobuf(p) => {
                let m = match message_type {
                    Some(t) => p.message(t),
                    None => p.first_message(),
                }
                .map_err(CodecError::Usage)?;
                let idx = message_indexes(&m);
                Some((m, idx))
            }
            _ if message_type.is_some() => {
                return Err(CodecError::Usage(format!(
                    "a message type only applies to Protobuf schemas, this one is {}",
                    compiled.schema_type()
                )));
            }
            _ => None,
        };
        match self.opts.placement {
            IdPlacement::Prefix | IdPlacement::HeaderId if id.is_none() => {
                return Err(CodecError::Usage(
                    "the registry returned no numeric ID for this schema; use --schema-id-in prefix-guid or header".into(),
                ));
            }
            IdPlacement::PrefixGuid | IdPlacement::Header if guid.is_none() => {
                return Err(CodecError::Usage(
                    "this registry does not return schema GUIDs (Confluent Platform 8+ / Cloud only); use --schema-id-in prefix".into(),
                ));
            }
            _ => {}
        }
        let source = match self.opts.placement {
            IdPlacement::Prefix => SchemaSource::PrefixV0,
            IdPlacement::PrefixGuid => SchemaSource::PrefixV1,
            IdPlacement::Header | IdPlacement::HeaderId => SchemaSource::Header,
        };
        let info = SchemaRef {
            format: compiled.schema_type(),
            id,
            guid,
            subject,
            version,
            context: Some(context),
            source,
            message_type: message.as_ref().map(|(m, _)| m.full_name().to_string()),
            encrypted: Vec::new(),
        };
        Ok(EncodeSchema {
            compiled: Arc::new(compiled),
            message,
            is_key,
            protected,
            placement: self.opts.placement,
            info,
        })
    }

    /// Encodes a JSON value with a resolved schema.
    pub fn encode(&self, schema: &EncodeSchema, value: &Json) -> Result<Encoded, CodecError> {
        self.encode_with_style(schema, value, AvroJson::Plain)
    }

    /// Parse and encode one JSON document. Avro schemas with both maps and
    /// big-decimals reject duplicate keys before parsing into a JSON value;
    /// otherwise the last key wins. Protected inputs omit payload details
    /// from diagnostics.
    pub fn encode_json(
        &self,
        schema: &EncodeSchema,
        bytes: &[u8],
        style: AvroJson,
    ) -> Result<Encoded, CodecError> {
        if let Compiled::Avro(a) = &*schema.compiled {
            a.check_input_keys(bytes)
                .map_err(|e| schema.input_error(&self.registry, e))?;
        }
        let value = serde_json::from_slice(bytes)
            .map_err(|e| schema.input_error(&self.registry, format!("expected JSON: {e}")))?;
        self.encode_with_style(schema, &value, style)
    }

    /// Use the Avro representation recorded on this side of a JSONL row.
    pub fn encode_with_style(
        &self,
        schema: &EncodeSchema,
        value: &Json,
        style: AvroJson,
    ) -> Result<Encoded, CodecError> {
        let fail = |e| schema.input_error(&self.registry, e);
        let id = match schema.placement {
            IdPlacement::Prefix | IdPlacement::HeaderId => schema
                .info
                .id
                .map(SchemaId::Id)
                .ok_or_else(|| CodecError::Usage("schema has no ID".into()))?,
            IdPlacement::PrefixGuid | IdPlacement::Header => schema
                .info
                .guid
                .as_deref()
                .and_then(|g| Uuid::parse_str(g).ok())
                .map(SchemaId::Guid)
                .ok_or_else(|| CodecError::Usage("schema has no valid GUID".into()))?,
        };
        let mut framing = wire::header_value(id);
        let body = match (&*schema.compiled, &schema.message) {
            (Compiled::Avro(a), _) => a.encode_with_style(value, style).map_err(fail)?,
            (Compiled::Protobuf(_), Some((m, idx))) => {
                // Confluent SchemaId.guidToBytes includes the indexes in the header.
                wire::write_message_indexes(idx, &mut framing);
                protobuf::encode(m, value).map_err(fail)?
            }
            (Compiled::Protobuf(_), None) => return Err(fail("no message type selected".into())),
            (Compiled::Json(j), _) => {
                if self.opts.validate {
                    j.validate(value).map_err(fail)?;
                }
                serde_json::to_vec(value).map_err(|e| fail(e.to_string()))?
            }
        };
        if matches!(
            schema.placement,
            IdPlacement::Header | IdPlacement::HeaderId
        ) {
            let name = if schema.is_key {
                wire::KEY_SCHEMA_ID_HEADER
            } else {
                wire::VALUE_SCHEMA_ID_HEADER
            };
            Ok(Encoded {
                bytes: body,
                header: Some((name, framing)),
            })
        } else {
            framing.extend(body);
            Ok(Encoded {
                bytes: framing,
                header: None,
            })
        }
    }
}

fn describe(s: &SchemaSelector) -> String {
    match s {
        SchemaSelector::Subject(sv) => sv.to_string(),
        SchemaSelector::Id(i) => format!("id {i}"),
        SchemaSelector::Guid(g) => format!("guid {g}"),
        SchemaSelector::Auto => "auto".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn selectors() {
        assert_eq!(
            SchemaSelector::parse("id:42", None).unwrap(),
            SchemaSelector::Id(42)
        );
        assert!(SchemaSelector::parse("id:0", None).is_err());
        assert!(SchemaSelector::parse("guid:nope", None).is_err());
        assert_eq!(
            SchemaSelector::parse("auto", None).unwrap(),
            SchemaSelector::Auto
        );
        match SchemaSelector::parse("orders-value@3", Some("billing")).unwrap() {
            SchemaSelector::Subject(sv) => {
                assert_eq!(sv.subject.qualified(), ":.billing:orders-value");
                assert_eq!(sv.version, Version::Number(3));
            }
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn strategies() {
        let t = SubjectStrategy::Topic;
        assert_eq!(t.subject("orders", false, None).unwrap(), "orders-value");
        assert_eq!(t.subject("orders", true, None).unwrap(), "orders-key");
        assert_eq!(
            SubjectStrategy::Record
                .subject("o", false, Some("shop.Order"))
                .unwrap(),
            "shop.Order"
        );
        assert_eq!(
            SubjectStrategy::TopicRecord
                .subject("o", false, Some("shop.Order"))
                .unwrap(),
            "o-shop.Order"
        );
        assert!(SubjectStrategy::Record.subject("o", false, None).is_err());
        assert_eq!(
            "io.confluent.kafka.serializers.subject.TopicRecordNameStrategy"
                .parse::<SubjectStrategy>(),
            Ok(SubjectStrategy::TopicRecord)
        );
        assert_eq!("header".parse::<IdPlacement>(), Ok(IdPlacement::Header));
        assert!("x".parse::<IdPlacement>().is_err());
    }
}
