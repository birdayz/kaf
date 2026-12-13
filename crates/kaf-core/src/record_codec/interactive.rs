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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::Bytes;
    use crate::record_codec::{id_headers, schema_info};
    use kaf_codec::{Decoder, DecoderOptions, IdPlacement, RegistryConfig};
    use kaf_testkit::registry::{route, serve};
    use serde_json::json;
    use uuid::Uuid;

    const PROTO: &str = r#"syntax = "proto3"; package shop;
        message Preview { int32 n = 2; }
        message Batch {
            int32 n = 1;
            message Correction { int32 n = 3; }
        }"#;
    const AVRO: &str = r#"{"type":"record","name":"Count","fields":[{"name":"n","type":"int"}]}"#;
    const JSON: &str = r#"{"type":"object","properties":{"n":{"type":"integer"}}}"#;
    const VALUE: &[u8] = br#"{"n":9}"#;

    async fn registry() -> Arc<RegistryClient> {
        let mut routes = vec![];
        for (id, ty, schema) in [(7, "PROTOBUF", PROTO), (8, "AVRO", AVRO), (9, "JSON", JSON)] {
            let guid = Uuid::from_bytes([id; 16]);
            // Confluent's GUID endpoint does not supply a context-local ID.
            let mut body = json!({"schemaType": ty, "schema": schema, "guid": guid.to_string()});
            routes.push(route(
                "GET",
                &format!("/schemas/guids/{guid}"),
                200,
                &body.to_string(),
            ));
            body["subject"] = json!(format!("counts-{id}"));
            body["version"] = json!(1);
            routes.push(route(
                "GET",
                &format!("/schemas/ids/{id}"),
                200,
                &body.to_string(),
            ));
        }
        let server = serve(routes).await;
        Arc::new(RegistryClient::new(RegistryConfig::new(&server.url)).unwrap())
    }

    // Start with decoded writers, as both editors do. All three writers accept
    // the same document, so even a silently ignored override could encode it.
    async fn copy() -> (Arc<RegistryClient>, InteractiveEncoding, ProduceRecord) {
        let registry = registry().await;
        let decoder = Decoder::new(
            Some(registry.clone()),
            DecoderOptions {
                resolve_subjects: false,
                ..Default::default()
            },
        )
        .unwrap();
        let schema_headers = vec![
            Header::new(
                wire::KEY_SCHEMA_ID_HEADER,
                Some(Bytes::from_static(&[0, 0, 0, 0, 7, 2, 2])),
            ),
            Header::new(
                wire::VALUE_SCHEMA_ID_HEADER,
                Some(Bytes::from([&[1][..], &[9; 16]].concat())),
            ),
        ];
        let headers = id_headers(&schema_headers);
        let key = decoder
            .decode("counts", &headers, &[8, 21], true)
            .await
            .unwrap()
            .unwrap();
        let value = decoder
            .decode("counts", &headers, VALUE, false)
            .await
            .unwrap()
            .unwrap();
        let form = InteractiveEncoding {
            key_info: key.schema.as_ref().map(schema_info),
            value_info: value.schema.as_ref().map(schema_info),
            schema_headers,
            ..Default::default()
        };
        let draft = ProduceRecord {
            key: Some(Bytes::from(key.value.to_string())),
            value: Some(Bytes::from(value.value.to_string())),
            headers: vec![Header::new("trace", None)],
            ..Default::default()
        };
        (registry, form, draft)
    }

    #[tokio::test]
    async fn copy_replaces_key_writer_without_inheriting_its_protobuf_type_or_header() {
        let (registry, mut form, mut record) = copy().await;
        form.key_schema = "id:8".into();
        form.encode(Some(registry), Default::default(), "counts", &mut record)
            .await
            .unwrap();
        // Numeric prefix and Avro zigzag int, not a Protobuf field.
        assert_eq!(record.key.as_deref(), Some(&[0, 0, 0, 0, 8, 42][..]));
        assert_eq!(record.value.as_deref(), Some(VALUE));
        assert_eq!(
            record.headers,
            [Header::new("trace", None), form.schema_headers[1].clone()]
        );
    }

    #[tokio::test]
    async fn copy_uses_profile_placement_only_for_the_new_value_writer() {
        let (registry, mut form, mut record) = copy().await;
        form.value_schema = "id:7".into();
        form.value_proto_type = "shop.Batch.Correction".into();
        let options = EncoderOptions {
            placement: IdPlacement::Header,
            ..Default::default()
        };
        form.encode(Some(registry), options, "counts", &mut record)
            .await
            .unwrap();
        assert_eq!(record.key.as_deref(), Some(&[8, 21][..]));
        assert_eq!(record.value.as_deref(), Some(&[24, 9][..]));
        assert_eq!(
            record.headers,
            [
                Header::new("trace", None),
                form.schema_headers[0].clone(),
                Header::new(
                    wire::VALUE_SCHEMA_ID_HEADER,
                    Some(Bytes::from([&[1][..], &[7; 16], &[4, 2, 0]].concat())),
                ),
            ]
        );
    }

    #[tokio::test]
    async fn copy_changes_only_the_protobuf_message_then_moves_indexes_to_the_prefix() {
        let (registry, mut form, draft) = copy().await;
        form.key_proto_type = "shop.Batch.Correction".into();
        let mut record = draft.clone();
        form.encode(
            Some(registry.clone()),
            Default::default(),
            "counts",
            &mut record,
        )
        .await
        .unwrap();
        // Audit C10: index path [1, 0] replaces [1] in the numeric header;
        // only the message itself (now field 3 instead of 1) is in the key.
        assert_eq!(record.key.as_deref(), Some(&[24, 21][..]));
        assert_eq!(record.value.as_deref(), Some(VALUE));
        assert_eq!(
            record.headers,
            [
                Header::new("trace", None),
                Header::new(
                    wire::KEY_SCHEMA_ID_HEADER,
                    Some(Bytes::from_static(&[0, 0, 0, 0, 7, 4, 2, 0])),
                ),
                form.schema_headers[1].clone(),
            ]
        );

        let mut record = draft.clone();
        form.placement = "prefix-guid".into();
        form.encode(Some(registry), Default::default(), "counts", &mut record)
            .await
            .unwrap();
        assert_eq!(
            record.key.unwrap().as_ref(),
            [&[1][..], &[7; 16], &[4, 2, 0, 24, 21]].concat()
        );
        assert_eq!(
            record.value.unwrap().as_ref(),
            [&[1][..], &[9; 16], VALUE].concat()
        );
        assert_eq!(record.headers, draft.headers);
    }
}
