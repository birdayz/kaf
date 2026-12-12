//! Both interactive clients send edited text through the CLI's RecordEncoder.
use std::sync::Arc;

use kaf_core::client::{Bytes, Header, ProduceRecord};
use kaf_core::codec::{RegistryClient, RegistryConfig, wire};
use kaf_core::record::decode::SchemaInfo;
use kaf_core::record_codec::InteractiveEncoding;
use kaf_testkit::registry::{route, serve};
use serde_json::json;

fn draft() -> ProduceRecord {
    ProduceRecord {
        key: Some(Bytes::from_static(br#"{"n":21}"#)),
        value: Some(Bytes::from_static(b"null")),
        headers: vec![
            Header::new("trace", None),
            Header::new("trace", Some(Bytes::new())),
        ],
        partition: Some(0),
        ..Default::default()
    }
}

const GUID: &str = "01010101-0101-0101-0101-010101010101";
const KEY: &str = r#"syntax = "proto3"; message Other {} message Count { int32 n = 1; }"#;

async fn registry() -> Arc<RegistryClient> {
    let key = json!({"schemaType":"PROTOBUF","schema":KEY,"guid":GUID});
    let value = json!({"schemaType":"JSON", "schema":r#"{"type":"null"}"#,
        "guid":"02020202-0202-0202-0202-020202020202"});
    let mut routes = vec![];
    for (name, version, id, schema) in [("orders-key", "latest", 7, key), ("status", "3", 8, value)]
    {
        let mut v = schema.clone();
        v["subject"] = json!(format!(":.shop:{name}"));
        v["version"] = json!(if version == "3" { 3 } else { 1 });
        v["id"] = json!(id);
        routes.extend([
            route(
                "GET",
                &format!("/subjects/:.shop:{name}/versions/{version}"),
                200,
                &v.to_string(),
            ),
            route(
                "GET",
                &format!("/contexts/.shop/schemas/ids/{id}"),
                200,
                &schema.to_string(),
            ),
            route(
                "GET",
                &format!("/schemas/guids/{}", schema["guid"].as_str().unwrap()),
                200,
                &schema.to_string(),
            ),
        ]);
    }
    let m = serve(routes).await;
    let mut cfg = RegistryConfig::new(&m.url);
    cfg.context = ".shop".into();
    Arc::new(RegistryClient::new(cfg).unwrap())
}

#[tokio::test]
async fn editors_use_configured_context_and_validate_before_updating_either_side() {
    let registry = Some(registry().await);
    let form = InteractiveEncoding {
        key_schema: "auto".into(),
        key_proto_type: "Count".into(),
        value_schema: "status@3".into(),
        placement: "header".into(),
        ..Default::default()
    };
    let mut record = draft();
    record.value = Some(Bytes::from_static(b"42"));
    let before = record.clone();
    assert!(
        form.encode(registry.clone(), Default::default(), "orders", &mut record)
            .await
            .is_err()
    );
    assert_eq!(record, before);
    let mut record = draft();
    form.encode(registry, Default::default(), "orders", &mut record)
        .await
        .unwrap();
    assert_eq!(record.key.as_deref(), Some(&[8, 21][..]));
    assert_eq!(record.value.as_deref(), Some(&b"null"[..]));
    assert_eq!(record.headers.len(), 4);
    assert_eq!(record.headers[..2], draft().headers);
    assert_eq!(
        record.headers[2],
        Header::new(
            wire::KEY_SCHEMA_ID_HEADER,
            Some(Bytes::from([&[1; 17][..], &[2, 2]].concat()))
        )
    );
    assert_eq!(
        record.headers[3],
        Header::new(
            wire::VALUE_SCHEMA_ID_HEADER,
            Some(Bytes::from([&[1][..], &[2; 16]].concat()))
        )
    );
}

#[tokio::test]
async fn copy_keeps_header_kind_and_writer_but_never_restores_a_tombstone_header() {
    let registry = Some(registry().await);
    let header = Header::new(
        wire::KEY_SCHEMA_ID_HEADER,
        Some(Bytes::from_static(&[0, 0, 0, 0, 7, 2, 2])),
    );
    let mut form = InteractiveEncoding {
        key_info: Some(SchemaInfo {
            format: "protobuf".into(),
            id: Some(7),
            guid: Some(GUID.into()),
            message_type: Some("Count".into()),
            source: Some("header".into()),
            ..Default::default()
        }),
        value_info: Some(SchemaInfo {
            format: "json".into(),
            id: Some(8),
            source: Some("header".into()),
            ..Default::default()
        }),
        schema_headers: vec![
            header.clone(),
            Header::new(
                wire::VALUE_SCHEMA_ID_HEADER,
                Some(Bytes::from_static(&[0, 0, 0, 0, 8])),
            ),
        ],
        ..Default::default()
    };
    let mut record = draft();
    record.value = None;
    let before = record.clone();
    form.encode(registry.clone(), Default::default(), "orders", &mut record)
        .await
        .unwrap();
    assert_eq!(record.key.as_deref(), Some(&[8, 21][..]));
    assert_eq!(record.value, None);
    assert_eq!(record.headers.len(), 3);
    assert_eq!(record.headers[2], header);
    let mut record = before.clone();
    form.placement = "prefix-guid".into();
    form.encode(registry.clone(), Default::default(), "orders", &mut record)
        .await
        .unwrap();
    assert_eq!(
        record.key.unwrap().as_ref(),
        [&[1; 17][..], &[2, 2, 8, 21]].concat()
    );
    assert_eq!(record.headers, before.headers);
    let mut record = before.clone();
    form.placement.clear();
    form.key_info.as_mut().unwrap().guid = Some("02020202-0202-0202-0202-020202020202".into());
    let err = form
        .encode(registry, Default::default(), "orders", &mut record)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("mismatch"), "{err}");
    assert_eq!(record, before);
}

#[tokio::test]
async fn unsafe_or_incomplete_edits_never_turn_into_plain_records() {
    let mut plain = draft();
    let empty = InteractiveEncoding::default();
    empty
        .encode(None, Default::default(), "orders", &mut plain)
        .await
        .unwrap();
    assert_eq!(plain, draft());
    let header = Header::new(wire::VALUE_SCHEMA_ID_HEADER, None);
    for (form, expected) in [
        (
            InteractiveEncoding {
                key_schema: "id:7".into(),
                ..empty.clone()
            },
            "No Schema Registry",
        ),
        (
            InteractiveEncoding {
                key_schema: "id:oops".into(),
                ..empty.clone()
            },
            "invalid schema ID",
        ),
        (
            InteractiveEncoding {
                value_proto_type: "Count".into(),
                ..empty.clone()
            },
            "Select a value schema",
        ),
        (
            InteractiveEncoding {
                placement: "header".into(),
                ..empty.clone()
            },
            "Select a schema",
        ),
        (
            InteractiveEncoding {
                placement: "other".into(),
                ..empty.clone()
            },
            "unknown ID placement",
        ),
        (
            InteractiveEncoding {
                schema_headers: vec![header.clone()],
                ..empty.clone()
            },
            "not resolved",
        ),
        (
            InteractiveEncoding {
                key_info: Some(SchemaInfo::default()),
                ..empty.clone()
            },
            "original key",
        ),
        (
            InteractiveEncoding {
                value_info: Some(SchemaInfo {
                    encrypted: vec!["$".into()],
                    ..Default::default()
                }),
                value_schema: "auto".into(),
                ..empty.clone()
            },
            "masked value",
        ),
    ] {
        let mut record = draft();
        let e = form
            .encode(None, Default::default(), "orders", &mut record)
            .await
            .unwrap_err();
        assert!(e.to_string().contains(expected), "{e}");
        assert_eq!(record, draft());
    }
    plain.headers.push(header);
    assert!(
        empty
            .encode(None, Default::default(), "orders", &mut plain)
            .await
            .is_err()
    );
}
