//! Registry schemas compiled into codecs.

use crate::avro::AvroCodec;
use crate::error::CodecError;
use crate::json_schema::JsonSchemaCodec;
use crate::protobuf::ProtoSchema;
use crate::registry::{RegistryClient, ResolvedReference, SchemaType};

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
