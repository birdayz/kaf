//! Schema Registry / Protobuf / MessagePack flags of consume, query and produce
//! (RFC 0002, RFC 0005), and building the decoder and encoder from them.

use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{anyhow, bail};
use clap::Args;
use kaf_core::codec::registry::NewSchema;
use kaf_core::codec::{
    AvroJson, DecodeAs, Decoder, DecoderOptions, IdPlacement, LocalProtos, SchemaSelector,
    SubjectStrategy,
};
use kaf_core::record::Header;
use kaf_core::record::decode::{Decoded, DecoderChain, JsonDecoder, ValueDecoder};
use kaf_core::record_codec::{EncodeSettings, RecordEncoder, SchemaDecoder};

use crate::Ctx;

/// Decoding flags (consume, query).
#[derive(Args, Clone, Default)]
pub struct DecodeArgs {
    /// Decode values as: auto (Schema Registry framing, then JSON), avro,
    /// protobuf, json-schema, msgpack, json, string
    #[arg(long, value_name = "FORMAT")]
    value_format: Option<String>,
    /// Decode keys as (same choices as --value-format)
    #[arg(long, value_name = "FORMAT")]
    key_format: Option<String>,
    /// Decode values as MessagePack (= --value-format msgpack)
    #[arg(long)]
    decode_msgpack: bool,
    /// Directory with .proto files (repeatable); compiled without protoc
    #[arg(long = "proto-include", value_name = "DIR", value_delimiter = ',')]
    proto_include: Vec<PathBuf>,
    /// Skip .proto files under this path or matching this glob (repeatable)
    #[arg(long = "proto-exclude", value_name = "PATH", value_delimiter = ',')]
    proto_exclude: Vec<String>,
    /// Protobuf message type of values, e.g. pkg.Order (needs --proto-include)
    #[arg(long, value_name = "TYPE")]
    proto_type: Option<String>,
    /// Protobuf message type of keys (needs --proto-include)
    #[arg(long, value_name = "TYPE")]
    key_proto_type: Option<String>,
    /// Show Avro in the Avro JSON encoding (unions as {"type": value})
    #[arg(long)]
    avro_json: bool,
    /// Validate JSON Schema payloads against their schema
    #[arg(long)]
    validate: bool,
}

/// What a side's format means for the decoders.
fn side(format: Option<&str>) -> anyhow::Result<(DecodeAs, bool)> {
    // (codec mode, whether plain JSON is recognized)
    Ok(match format.unwrap_or("auto") {
        "json" => (DecodeAs::Raw, true),
        "string" | "text" | "raw" => (DecodeAs::Raw, false),
        other => (
            other
                .parse::<DecodeAs>()
                .map_err(|e| anyhow!("{e}, json or string"))?,
            true,
        ),
    })
}

/// The JSON decoder, limited to the sides that want it.
struct JsonFor {
    key: bool,
    value: bool,
}

impl ValueDecoder for JsonFor {
    fn needs_prepare(&self) -> bool {
        false
    }

    fn decode(
        &self,
        topic: &str,
        headers: &[Header],
        bytes: &[u8],
        is_key: bool,
    ) -> Option<Decoded> {
        let on = if is_key { self.key } else { self.value };
        on.then(|| JsonDecoder.decode(topic, headers, bytes, is_key))
            .flatten()
    }
}

impl DecodeArgs {
    /// The decoder chain plus the codec decoder, whose warnings the caller
    /// prints to stderr.
    pub fn build(&self, ctx: &Ctx) -> anyhow::Result<(DecoderChain, Arc<Decoder>)> {
        let mut value_format = self.value_format.as_deref();
        if self.decode_msgpack {
            if value_format.is_some_and(|f| f != "msgpack") {
                bail!(
                    "--decode-msgpack conflicts with --value-format {}",
                    value_format.unwrap_or_default()
                );
            }
            value_format = Some("msgpack");
        }
        let (value, value_json) = side(value_format)?;
        let (key, key_json) = side(self.key_format.as_deref())?;
        let local_protos = load_protos(&self.proto_include, &self.proto_exclude)?;
        let registry = ctx.registry()?;
        let decoder = Arc::new(Decoder::new(
            registry,
            DecoderOptions {
                key,
                value,
                avro_json: if self.avro_json {
                    AvroJson::Avro
                } else {
                    AvroJson::Plain
                },
                validate: self.validate,
                local_protos,
                key_proto_type: self.key_proto_type.clone(),
                value_proto_type: self.proto_type.clone(),
                resolve_subjects: true,
            },
        )?);
        let chain = DecoderChain(vec![
            Box::new(SchemaDecoder(decoder.clone())),
            Box::new(JsonFor {
                key: key_json,
                value: value_json,
            }),
        ]);
        Ok((chain, decoder))
    }
}

fn load_protos(
    include: &[PathBuf],
    exclude: &[String],
) -> anyhow::Result<Option<Arc<LocalProtos>>> {
    if include.is_empty() {
        if !exclude.is_empty() {
            bail!("--proto-exclude needs --proto-include");
        }
        return Ok(None);
    }
    LocalProtos::load(include, exclude)
        .map(|p| Some(Arc::new(p)))
        .map_err(|e| anyhow!("cannot compile .proto files: {e}"))
}

/// Prints decoder warnings (once each) to stderr.
pub fn print_warnings(decoder: &Decoder) {
    for w in decoder.take_warnings() {
        eprintln!("warning: {w}");
    }
}

/// Encoding flags (produce).
#[derive(Args, Clone, Default)]
pub struct EncodeArgs {
    /// Encode values (JSON input) with a registered schema: SUBJECT[@VERSION],
    /// id:N, guid:UUID, or auto (subject from the naming strategy)
    #[arg(long, value_name = "SCHEMA")]
    value_schema: Option<String>,
    /// Encode keys with a registered schema (same forms as --value-schema)
    #[arg(long, value_name = "SCHEMA")]
    key_schema: Option<String>,
    /// Encode values with this schema file (.avsc, .proto, .json); it must be
    /// registered under the strategy's subject, or pass --register
    #[arg(long, value_name = "FILE", conflicts_with = "value_schema")]
    value_schema_file: Option<PathBuf>,
    /// Encode keys with this schema file
    #[arg(long, value_name = "FILE", conflicts_with = "key_schema")]
    key_schema_file: Option<PathBuf>,
    /// Register --value-schema-file / --key-schema-file if needed
    #[arg(long)]
    register: bool,
    /// Where the schema ID goes: prefix (default), prefix-guid, header
    #[arg(long, value_name = "WHERE")]
    schema_id_in: Option<IdPlacement>,
    /// Subject naming strategy: topic (default), record, topic-record
    #[arg(long, value_name = "STRATEGY")]
    subject_strategy: Option<SubjectStrategy>,
    /// Avro schema ID for values (kaf 0.2; = --value-schema id:N)
    #[arg(long, value_name = "ID", conflicts_with_all = ["value_schema", "value_schema_file"])]
    avro_schema_id: Option<i32>,
    /// Avro schema ID for keys (kaf 0.2; = --key-schema id:N)
    #[arg(long, value_name = "ID", conflicts_with_all = ["key_schema", "key_schema_file"])]
    avro_key_schema_id: Option<i32>,
    /// Validate values against JSON Schemas before sending
    #[arg(long)]
    validate: bool,
    /// Directory with .proto files (repeatable)
    #[arg(long = "proto-include", value_name = "DIR", value_delimiter = ',')]
    proto_include: Vec<PathBuf>,
    /// Skip .proto files under this path or matching this glob (repeatable)
    #[arg(long = "proto-exclude", value_name = "PATH", value_delimiter = ',')]
    proto_exclude: Vec<String>,
    /// Protobuf message type of values: picks the message of a registry schema,
    /// or encodes unframed with --proto-include (kaf 0.2)
    #[arg(long, value_name = "TYPE")]
    proto_type: Option<String>,
    /// Protobuf message type of keys
    #[arg(long, value_name = "TYPE")]
    key_proto_type: Option<String>,
}

impl EncodeArgs {
    pub async fn build(&self, ctx: &Ctx, topic: &str) -> anyhow::Result<RecordEncoder> {
        let profile = ctx.profile()?;
        let registry = ctx.registry()?;
        let mut options = profile.encoder_options()?;
        if let Some(s) = self.subject_strategy {
            options.strategy = s;
        }
        if let Some(p) = self.schema_id_in {
            options.placement = p;
        }
        options.validate = self.validate;
        let ctx_name = options.context.clone();
        let selector =
            |s: &Option<String>, id: Option<i32>| -> anyhow::Result<Option<SchemaSelector>> {
                match (s, id) {
                    (Some(s), _) => SchemaSelector::parse(s, ctx_name.as_deref())
                        .map(Some)
                        .map_err(|e| anyhow!(e)),
                    (None, Some(id)) if id > 0 => Ok(Some(SchemaSelector::Id(id))),
                    (None, Some(id)) => bail!("invalid schema ID {id}"),
                    (None, None) => Ok(None),
                }
            };
        let file = |f: &Option<PathBuf>| -> anyhow::Result<Option<(NewSchema, Option<kaf_core::codec::Subject>)>> {
            let Some(path) = f else { return Ok(None) };
            let text = std::fs::read_to_string(path).map_err(|e| anyhow!("cannot read {}: {e}", path.display()))?;
            let schema_type = super::schema::infer_type(path, &text)?;
            Ok(Some((NewSchema::new(schema_type, text), None)))
        };
        let settings = EncodeSettings {
            key_schema: selector(&self.key_schema, self.avro_key_schema_id)?,
            value_schema: selector(&self.value_schema, self.avro_schema_id)?,
            key_schema_file: file(&self.key_schema_file)?,
            value_schema_file: file(&self.value_schema_file)?,
            register: self.register,
            options,
            key_proto_type: self.key_proto_type.clone(),
            value_proto_type: self.proto_type.clone(),
            local_protos: load_protos(&self.proto_include, &self.proto_exclude)?,
        };
        if self.register
            && settings.key_schema_file.is_none()
            && settings.value_schema_file.is_none()
        {
            bail!("--register needs --value-schema-file or --key-schema-file");
        }
        Ok(RecordEncoder::new(registry, topic, settings).await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats() {
        assert_eq!(side(None).unwrap(), (DecodeAs::Auto, true));
        assert_eq!(side(Some("json")).unwrap(), (DecodeAs::Raw, true));
        assert_eq!(side(Some("string")).unwrap(), (DecodeAs::Raw, false));
        assert_eq!(side(Some("avro")).unwrap(), (DecodeAs::Avro, true));
        assert!(side(Some("xml")).is_err());
    }
}
