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

    /// Resolve a global GUID for browsing without attributing another
    /// context's subjects to it. An unverified numeric ID is never returned.
    pub async fn guid_in_context(
        reg: &RegistryClient,
        guid: uuid::Uuid,
        context: &str,
    ) -> Result<(String, std::sync::Arc<Schema>), CodecError> {
        let mut schema = reg.schema_by_guid(guid).await?;
        let ctx = Self::verify_guid(
            reg,
            guid,
            std::sync::Arc::make_mut(&mut schema),
            false,
            context,
        )
        .await?;
        Ok((ctx, schema))
    }

    /// A GUID is global but numeric IDs and unqualified references are not.
    /// Keep a numeric ID only after verification. Even on error, keep any
    /// encryption rule learned for this GUID so the decoder can mask the side.
    pub(crate) async fn verify_guid(
        reg: &RegistryClient,
        guid: uuid::Uuid,
        schema: &mut Schema,
        numeric: bool,
        context: &str,
    ) -> Result<String, CodecError> {
        let id = schema.id.take();
        let matches = |s: &Schema| {
            s.guid
                .as_deref()
                .and_then(|v| uuid::Uuid::parse_str(v).ok())
                == Some(guid)
        };
        if !matches(schema) {
            return Err(CodecError::Usage("the registry returned an invalid or mismatched schema GUID; check the registry URL".into()));
        }
        let Some(id) = id else {
            return Ok(context.to_string());
        };
        let required = numeric
            || schema
                .references
                .iter()
                .any(|r| crate::subject::Subject::split_qualified(&r.subject).is_none());
        let (ctx, destination) = match reg.schema_by_id_in_context(context, id).await {
            Ok((ctx, s)) if matches(&s) => (ctx, s),
            // Without local references, a GUID frame is self-sufficient.
            // Do not attribute another context's subjects to this schema.
            _ if !required => return Ok(context.to_string()),
            Err(e) => return Err(e.into()),
            Ok((ctx, _)) => {
                return Err(CodecError::Usage(format!(
                    "schema ID {id} in destination context {ctx} does not verify GUID {guid}; check schema-registry.context or select the registered subject explicitly"
                )));
            }
        };
        Self::reconcile(schema, &destination)?;
        schema.id = Some(id);
        Ok(ctx)
    }

    /// Also reconcile in the opposite direction. A numeric selection must
    /// not bypass tags or conflicts returned by its verified GUID alias.
    pub(crate) async fn verify_numeric(
        reg: &RegistryClient,
        schema: &mut Schema,
    ) -> Result<(), CodecError> {
        if let Some(guid) = schema
            .guid
            .as_deref()
            .and_then(|g| uuid::Uuid::parse_str(g).ok())
            && let Ok(global) = reg.schema_by_guid(guid).await
        {
            Self::reconcile(schema, &global)?;
        }
        Ok(())
    }

    pub(crate) fn reconcile(schema: &mut Schema, destination: &Schema) -> Result<(), CodecError> {
        if Contract::enabled(destination.rule_set.as_ref()) {
            if Contract::enabled(schema.rule_set.as_ref())
                && schema.rule_set != destination.rule_set
            {
                return Err(CodecError::Usage("schema ID and GUID returned conflicting encryption rules; check the registry context".into()));
            }
            schema.rule_set.clone_from(&destination.rule_set);
        }
        if let Some(meta) = &destination.metadata {
            if schema.metadata.as_ref().is_some_and(|m| m != meta)
                && Contract::enabled(schema.rule_set.as_ref())
            {
                return Err(CodecError::Usage("schema ID and GUID returned conflicting protection metadata; check the registry context".into()));
            }
            schema.metadata.get_or_insert_with(|| meta.clone());
        }
        if Contract::enabled(schema.rule_set.as_ref())
            && (schema.schema_type != destination.schema_type
                || schema.schema != destination.schema
                || schema.references != destination.references)
        {
            return Err(CodecError::Usage("schema ID and GUID returned conflicting protected schemas or references; check the registry context".into()));
        }
        if let (Some(a), Some(b)) = (&schema.guid, &destination.guid)
            && !a.eq_ignore_ascii_case(b)
        {
            return Err(CodecError::Usage(
                "the registry returned mismatched schema GUIDs; check the registry context".into(),
            ));
        }
        Ok(())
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
