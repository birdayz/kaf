//! Registry schemas compiled into codecs.

use crate::avro::AvroCodec;
use crate::contract::Contract;
use crate::error::CodecError;
use crate::json_schema::JsonSchemaCodec;
use crate::protobuf::ProtoSchema;
use crate::registry::{RegistryClient, ResolvedReference, Schema, SchemaType};

/// A schema ready to decode/encode.
#[derive(Debug)]
pub enum Compiled {
    Avro(AvroCodec),
    Protobuf(ProtoSchema),
    Json(JsonSchemaCodec),
}

impl Compiled {
    /// Compiles schema text with its resolved references (dependencies first).
    /// `what` names the schema in errors (e.g. "id 42", "orders-value@3").
    pub fn compile(
        schema_type: SchemaType,
        text: &str,
        references: &[ResolvedReference],
        what: &str,
    ) -> Result<Self, CodecError> {
        let err = |message: String| CodecError::Schema {
            format: schema_type,
            what: what.to_string(),
            message,
        };
        match schema_type {
            SchemaType::Avro => {
                let refs: Vec<&str> = references.iter().map(|r| r.info.schema.as_str()).collect();
                AvroCodec::parse(text, &refs)
                    .map(Compiled::Avro)
                    .map_err(err)
            }
            SchemaType::Protobuf => {
                let refs: Vec<(String, String)> = references
                    .iter()
                    .map(|r| (r.name.clone(), r.info.schema.clone()))
                    .collect();
                ProtoSchema::compile(text, &refs)
                    .map(Compiled::Protobuf)
                    .map_err(err)
            }
            SchemaType::Json => {
                let refs: Vec<(String, String)> = references
                    .iter()
                    .map(|r| (r.name.clone(), r.info.schema.clone()))
                    .collect();
                JsonSchemaCodec::parse(text, &refs)
                    .map(Compiled::Json)
                    .map_err(err)
            }
        }
    }

    /// A GUID is global but numeric IDs and unqualified references are not.
    /// Resolve against the configured context, verifying the GUID whenever
    /// the global endpoint supplies an ID needed for placement or references.
    pub(crate) async fn guid_schema(
        reg: &RegistryClient,
        guid: uuid::Uuid,
        source: &Schema,
        numeric: bool,
    ) -> Result<(String, Schema), CodecError> {
        if source
            .guid
            .as_deref()
            .and_then(|g| uuid::Uuid::parse_str(g).ok())
            != Some(guid)
        {
            return Err(CodecError::Usage("the registry returned an invalid or mismatched schema GUID; check the registry URL".into()));
        }
        let local_refs = source.references.iter().any(|r| {
            !r.subject
                .strip_prefix(":.")
                .is_some_and(|s| s.contains(':'))
        });
        let Some(id) = source.id.filter(|_| numeric || local_refs) else {
            return Ok((reg.context().to_string(), source.clone()));
        };
        let (ctx, destination) = reg.schema_by_id_any_context(id).await?;
        if destination
            .guid
            .as_deref()
            .and_then(|v| uuid::Uuid::parse_str(v).ok())
            != Some(guid)
        {
            return Err(CodecError::Usage(format!(
                "schema ID {id} in destination context {ctx} does not verify GUID {guid}; check schema-registry.context or select the registered subject explicitly"
            )));
        }
        let mut schema = (*destination).clone();
        schema.id = Some(id);
        // Either endpoint can omit optional metadata. Never discard an
        // encryption rule just because we performed the second lookup.
        if Contract::enabled(source.rule_set.as_ref()) {
            if Contract::enabled(schema.rule_set.as_ref()) && schema.rule_set != source.rule_set {
                return Err(CodecError::Usage("schema ID and GUID returned conflicting encryption rules; check the registry context".into()));
            }
            schema.rule_set.clone_from(&source.rule_set);
        }
        if let Some(meta) = &source.metadata {
            if schema.metadata.as_ref().is_some_and(|m| m != meta)
                && Contract::enabled(source.rule_set.as_ref())
            {
                return Err(CodecError::Usage("schema ID and GUID returned conflicting protection metadata; check the registry context".into()));
            }
            schema.metadata.get_or_insert_with(|| meta.clone());
        }
        Ok((ctx, schema))
    }

    /// Fetches references from the registry and compiles.
    pub async fn from_registry(
        registry: &RegistryClient,
        schema_type: SchemaType,
        text: &str,
        references: &[crate::registry::Reference],
        context: &str,
        what: &str,
    ) -> Result<Self, CodecError> {
        let refs = registry.resolve_references(references, context).await?;
        Self::compile(schema_type, text, &refs, what)
    }

    pub fn schema_type(&self) -> SchemaType {
        match self {
            Compiled::Avro(_) => SchemaType::Avro,
            Compiled::Protobuf(_) => SchemaType::Protobuf,
            Compiled::Json(_) => SchemaType::Json,
        }
    }

    /// Record name for record subject strategies: Avro full name, first Protobuf
    /// message, JSON Schema `title`.
    pub fn record_name(&self) -> Option<String> {
        match self {
            Compiled::Avro(a) => a.full_name(),
            Compiled::Protobuf(p) => p.first_message().ok().map(|m| m.full_name().to_string()),
            Compiled::Json(j) => j.title(),
        }
    }
}
