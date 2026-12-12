//! Schema fields shared by the terminal and desktop produce editors.
//! Keep the decoded writer identities separate from editable selectors:
//! pre-filling a selector would bypass the replay identity checks on copy.

use std::sync::Arc;

use kaf_codec::{CodecError, EncoderOptions, RegistryClient, SchemaSelector, wire};

use super::{EncodeSettings, RecordEncoder};
use crate::record::decode::SchemaInfo;
use crate::record::{Header, ProduceRecord};

pub fn is_schema_header(key: &str) -> bool {
    matches!(
        key,
        wire::KEY_SCHEMA_ID_HEADER | wire::VALUE_SCHEMA_ID_HEADER
    )
}

/// Empty selectors mean the original writer on copy, plain text otherwise.
/// Empty placement keeps the original framing, or the profile default for
/// an explicitly selected writer. Schema inputs are JSON on either side.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct InteractiveEncoding {
    pub key_schema: String,
    pub value_schema: String,
    pub key_proto_type: String,
    pub value_proto_type: String,
    pub placement: String,
    pub key_info: Option<SchemaInfo>,
    pub value_info: Option<SchemaInfo>,
    /// Original binary ID headers, never editable text. Only used to tell
    /// numeric and GUID headers apart; the encoder regenerates the headers.
    pub schema_headers: Vec<Header>,
}

#[derive(Default)]
struct Side {
    selector: Option<SchemaSelector>,
    message: Option<String>,
    original: Option<SchemaInfo>,
}

impl InteractiveEncoding {
    pub fn uses_registry(&self) -> bool {
        !self.key_schema.trim().is_empty()
            || !self.value_schema.trim().is_empty()
            || self.key_info.is_some()
            || self.value_info.is_some()
    }

    fn side(&self, is_key: bool, present: bool, context: Option<&str>) -> Result<Side, CodecError> {
        let (side, header, info, name, message) = if is_key {
            (
                "key",
                wire::KEY_SCHEMA_ID_HEADER,
                &self.key_info,
                &self.key_schema,
                &self.key_proto_type,
            )
        } else {
            (
                "value",
                wire::VALUE_SCHEMA_ID_HEADER,
                &self.value_info,
                &self.value_schema,
                &self.value_proto_type,
            )
        };
        if info.as_ref().is_some_and(|s| !s.encrypted.is_empty()) {
            return Err(CodecError::Usage(format!(
                "Cannot copy a masked {side}. Use a new record instead."
            )));
        }
        // Tombstones and null keys have no framing. In particular, never
        // restore a header from a value that the user changed to null.
        if !present {
            return Ok(Side::default());
        }
        if info.is_none() && self.schema_headers.iter().any(|h| h.key == header) {
            return Err(CodecError::Usage(format!(
                "Cannot copy the {side}: its schema header was not resolved."
            )));
        }
        let mut input = Side {
            original: info.clone(),
            ..Default::default()
        };
        let message = nonempty(message).map(str::to_owned);
        if let Some(name) = nonempty(name) {
            input.selector = Some(SchemaSelector::parse(name, context).map_err(CodecError::Usage)?);
            input.message = message;
        } else if let Some(original) = &mut input.original {
            if original.id.is_none() && original.guid.is_none() && original.subject.is_none() {
                return Err(CodecError::Usage(format!(
                    "Cannot verify the original {side} schema. Choose a schema explicitly."
                )));
            }
            if message.is_some() {
                original.message_type = message;
            }
        } else if message.is_some() {
            return Err(CodecError::Usage(format!(
                "Select a {side} schema before choosing a Protobuf message type."
            )));
        }
        Ok(input)
    }

    /// Validate and encode a draft on the session worker, before enqueueing.
    /// The caller retains the original draft if preparation fails or is cancelled.
    pub async fn encode(
        &self,
        registry: Option<Arc<RegistryClient>>,
        mut options: EncoderOptions,
        topic: &str,
        record: &mut ProduceRecord,
    ) -> Result<(), CodecError> {
        if record.headers.iter().any(|h| is_schema_header(&h.key)) {
            return Err(CodecError::Usage(
                "Schema ID headers are generated automatically. Choose a schema and ID placement instead.".into(),
            ));
        }
        let placement = nonempty(&self.placement)
            .map(str::parse)
            .transpose()
            .map_err(CodecError::Usage)?;
        if options.context.is_none() {
            options.context = registry.as_ref().map(|r| r.context().to_string());
        }
        let context = options.context.as_deref();
        let key = self.side(true, record.key.is_some(), context)?;
        let value = self.side(false, record.value.is_some(), context)?;
        if !self.uses_registry() {
            if placement.is_some() {
                return Err(CodecError::Usage(
                    "Select a schema before choosing ID placement.".into(),
                ));
            }
            return Ok(());
        }
        if registry.is_none() {
            return Err(CodecError::Usage(
                "No Schema Registry configured. Set schema-registry-url for this cluster.".into(),
            ));
        }
        options.validate = true;
        let settings = EncodeSettings {
            key_schema: key.selector,
            value_schema: value.selector,
            key_proto_type: key.message,
            value_proto_type: value.message,
            placement_override: placement,
            options,
            ..Default::default()
        };
        let encoder = RecordEncoder::new(registry, topic, settings).await?;
        let mut staged = record.clone();
        staged.headers.clone_from(&self.schema_headers);
        encoder
            .encode_with_headers(
                topic,
                &mut staged,
                key.original.as_ref(),
                value.original.as_ref(),
                Some(&record.headers),
            )
            .await?;
        *record = staged;
        Ok(())
    }
}

fn nonempty(text: &str) -> Option<&str> {
    let text = text.trim();
    (!text.is_empty()).then_some(text)
}
