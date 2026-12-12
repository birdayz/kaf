//! Replay registry-framed JSONL across producer and consumer settings (RFC 0005).
use std::sync::Arc;

use kaf_core::codec::{
    DecodeAs, Decoder, DecoderOptions, IdPlacement, LocalProtos, RegistryClient, RegistryConfig,
    SchemaSelector, wire,
};
use kaf_core::record::{
    Bytes, Header, ProduceRecord,
    decode::{SchemaInfo, ValueDecoder},
};
use kaf_core::record_codec::{EncodeSettings, RecordEncoder, SchemaDecoder};
use kaf_testkit::registry::{route, serve};
use serde_json::json;

const GUID: &str = "01010101-0101-0101-0101-010101010101";
const OTHER: &str = "02020202-0202-0202-0202-020202020202";
const COUNT: &str = r#"syntax = "proto3"; message Count { int32 n = 1; }"#;
const NUMERIC: &[u8] = &[0, 0, 0, 0, 7, 0];

fn client(url: &str, context: &str) -> Arc<RegistryClient> {
    let mut cfg = RegistryConfig::new(url);
    cfg.context = context.into();
    Arc::new(RegistryClient::new(cfg).unwrap())
}

fn value(bytes: &[u8]) -> ProduceRecord {
    ProduceRecord {
        value: Some(Bytes::copy_from_slice(bytes)),
        ..Default::default()
    }
}

#[tokio::test]
async fn replay_keeps_mixed_header_kinds_and_id_only_metadata() {
    let body = json!({"schemaType":"PROTOBUF","schema":COUNT,"id":7,"guid":GUID}).to_string();
    let m = serve(vec![
        route("GET", "/schemas/ids/7", 200, &body),
        route("GET", &format!("/schemas/guids/{GUID}"), 200, &body),
    ])
    .await;
    let reg = client(&m.url, ".");
    let enc = RecordEncoder::new(Some(reg.clone()), "t", EncodeSettings::default())
        .await
        .unwrap();
    let dec = SchemaDecoder(Arc::new(
        Decoder::new(Some(reg), DecoderOptions::default()).unwrap(),
    ));
    let headers = vec![
        Header::new(
            wire::KEY_SCHEMA_ID_HEADER,
            Some(Bytes::from_static(NUMERIC)),
        ),
        Header::new(
            wire::VALUE_SCHEMA_ID_HEADER,
            Some(Bytes::from([&[1; 17][..], &[0]].concat())),
        ),
    ];
    let mut infos = Vec::new();
    for key in [true, false] {
        dec.prepare("t", &headers, &[8, 42], key).await;
        let d = dec.decode("t", &headers, &[8, 42], key).unwrap();
        assert_eq!(d.json.get(), r#"{"n":42}"#);
        let info = d.schema.unwrap();
        assert_eq!(info.id, Some(7));
        assert_eq!(info.guid.as_deref(), Some(GUID));
        infos.push(info);
    }
    let mut r = value(br#"{"n":99}"#);
    r.key = Some(Bytes::from_static(br#"{"n":42}"#));
    r.headers = headers.clone();
    enc.encode("t", &mut r, Some(&infos[0]), Some(&infos[1]))
        .await
        .unwrap();
    assert_eq!(r.headers, headers);
    assert_eq!(r.key.as_deref(), Some(&[8, 42][..]));
    assert_eq!(r.value.as_deref(), Some(&[8, 99][..]));

    let mut r = value(br#"{"n":1}"#);
    infos[1].guid = None;
    enc.encode("t", &mut r, None, Some(&infos[1]))
        .await
        .unwrap();
    assert_eq!(
        r.headers,
        [Header::new(
            wire::VALUE_SCHEMA_ID_HEADER,
            Some(Bytes::from_static(NUMERIC))
        )]
    );
    assert_eq!(r.value.as_deref(), Some(&[8, 1][..]));
}

#[tokio::test]
async fn prefix_override_resolves_guid_only_rows_or_reports_missing_id() {
    for id in [Some(7), None] {
        let body = json!({"schemaType":"PROTOBUF","schema":COUNT,"id":id,"guid":GUID});
        let m = serve(vec![route(
            "GET",
            &format!("/schemas/guids/{GUID}"),
            200,
            &body.to_string(),
        )])
        .await;
        let enc = RecordEncoder::new(
            Some(client(&m.url, ".")),
            "t",
            EncodeSettings {
                placement_override: Some(IdPlacement::Prefix),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let info = SchemaInfo {
            format: "protobuf".into(),
            guid: Some(GUID.into()),
            source: Some("header".into()),
            ..Default::default()
        };
        let mut r = value(br#"{"n":42}"#);
        r.headers.push(Header::new(
            wire::VALUE_SCHEMA_ID_HEADER,
            Some(Bytes::from([&[1; 17][..], &[0]].concat())),
        ));
        let result = enc.encode("t", &mut r, None, Some(&info)).await;
        if id.is_some() {
            result.unwrap();
            assert_eq!(r.value.as_deref(), Some(&[0, 0, 0, 0, 7, 0, 8, 42][..]));
            assert!(r.headers.is_empty());
        } else {
            let err = result.unwrap_err();
            assert!(err.to_string().contains("no numeric ID"), "{err}");
        }
    }
}

#[tokio::test]
async fn numeric_replay_checks_guid_across_contexts_including_cache_hits() {
    let decimal = |scale, guid| {
        json!({"schemaType":"AVRO", "guid":guid,
        "schema":json!({"type":"bytes","logicalType":"decimal","precision":9,"scale":scale}).to_string()}).to_string()
    };
    let m = serve(vec![
        route(
            "GET",
            "/contexts/.billing/schemas/ids/7",
            200,
            &decimal(2, GUID),
        ),
        route(
            "GET",
            "/contexts/.other/schemas/ids/7",
            200,
            &decimal(0, OTHER),
        ),
    ])
    .await;
    let dec = SchemaDecoder(Arc::new(
        Decoder::new(
            Some(client(&m.url, ".billing")),
            DecoderOptions {
                avro_json: kaf_core::codec::AvroJson::Avro,
                ..Default::default()
            },
        )
        .unwrap(),
    ));
    let headers = [Header::new(
        wire::VALUE_SCHEMA_ID_HEADER,
        Some(Bytes::from_static(&NUMERIC[..5])),
    )];
    dec.prepare("t", &headers, b"1", false).await;
    let d = dec.decode("t", &headers, b"1", false).unwrap();
    let info = d.schema.unwrap();
    assert_eq!(info.guid.as_deref(), Some(GUID));
    assert_eq!(info.context.as_deref(), Some(".billing"));
    assert!(info.avro_json);
    // Without a GUID, even a GUID output override must not look up a
    // numeric ID in the wrong context and silently accept its schema.
    let enc = RecordEncoder::new(
        Some(client(&m.url, ".other")),
        "t",
        EncodeSettings {
            placement_override: Some(IdPlacement::Header),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut r = value(d.json.get().as_bytes());
    let no_guid = SchemaInfo {
        guid: None,
        ..info.clone()
    };
    let err = enc
        .encode("t", &mut r, None, Some(&no_guid))
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("registry context mismatch"),
        "{err}"
    );
    for placement_override in [None, Some(IdPlacement::Prefix)] {
        let enc = RecordEncoder::new(
            Some(client(&m.url, ".other")),
            "t",
            EncodeSettings {
                placement_override,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        for guid in [Some(GUID), Some(OTHER), Some(GUID), None] {
            let mut r = value(d.json.get().as_bytes());
            r.headers = headers.to_vec();
            let replay = SchemaInfo {
                guid: guid.map(str::to_string),
                ..info.clone()
            };
            let result = enc.encode("t", &mut r, None, Some(&replay)).await;
            if guid == Some(OTHER) {
                result.unwrap();
            } else {
                let err = result.unwrap_err();
                assert!(
                    err.to_string().contains("registry context mismatch"),
                    "{err}"
                );
            }
        }
    }
}

#[tokio::test]
async fn framed_local_protobuf_cannot_be_silently_replayed_unframed() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("count.proto"), COUNT).unwrap();
    let local = Arc::new(LocalProtos::load(&[dir.path().to_path_buf()], &[]).unwrap());
    let dec = SchemaDecoder(Arc::new(
        Decoder::new(
            None,
            DecoderOptions {
                local_protos: Some(local.clone()),
                value_proto_type: Some("Count".into()),
                ..Default::default()
            },
        )
        .unwrap(),
    ));
    for placement_override in [None, Some(IdPlacement::Header)] {
        let enc = RecordEncoder::new(
            None,
            "t",
            EncodeSettings {
                local_protos: Some(local.clone()),
                placement_override,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        for header in [NUMERIC.to_vec(), [&[1; 17][..], &[0]].concat()] {
            let headers = vec![Header::new(
                wire::VALUE_SCHEMA_ID_HEADER,
                Some(Bytes::from(header)),
            )];
            let d = dec.decode("t", &headers, &[8, 42], false).unwrap();
            let mut r = value(d.json.get().as_bytes());
            r.headers = headers.clone();
            let err = enc
                .encode("t", &mut r, None, d.schema.as_ref())
                .await
                .unwrap_err();
            assert!(err.to_string().contains("consume --exact"), "{err}");
            assert_eq!(r.headers, headers);
        }
    }
    let d = dec.decode("t", &[], &[8, 42], false).unwrap();
    let mut r = value(d.json.get().as_bytes());
    let enc = RecordEncoder::new(
        None,
        "t",
        EncodeSettings {
            local_protos: Some(local),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    enc.encode("t", &mut r, None, d.schema.as_ref())
        .await
        .unwrap();
    assert_eq!(r.value.as_deref(), Some(&[8, 42][..]));
    assert!(r.headers.is_empty());
}

#[tokio::test]
async fn explicit_schema_cannot_publish_masked_protobuf_fields() {
    let body = json!({"schemaType":"PROTOBUF", "schema":r#"syntax = "proto3";
        import "confluent/meta.proto";
        message User { string ssn = 1 [(confluent.field_meta).tags = "PII"]; }"#,
        "ruleSet":{"domainRules":[{"type":"ENCRYPT","tags":["PII"]}]}});
    let m = serve(vec![route("GET", "/schemas/ids/7", 200, &body.to_string())]).await;
    let reg = client(&m.url, ".");
    let dec = SchemaDecoder(Arc::new(
        Decoder::new(Some(reg.clone()), DecoderOptions::default()).unwrap(),
    ));
    let enc = RecordEncoder::new(
        Some(reg),
        "t",
        EncodeSettings {
            key_schema: Some(SchemaSelector::Id(7)),
            value_schema: Some(SchemaSelector::Id(7)),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    for (key, name) in [
        (true, wire::KEY_SCHEMA_ID_HEADER),
        (false, wire::VALUE_SCHEMA_ID_HEADER),
    ] {
        let headers = vec![Header::new(name, Some(Bytes::from_static(NUMERIC)))];
        let payload = b"\x0a\x04QUJD";
        dec.prepare("t", &headers, payload, key).await;
        let d = dec.decode("t", &headers, payload, key).unwrap();
        assert_eq!(d.json.get(), r#"{"ssn":"<encrypted>"}"#);
        let info = d.schema.unwrap();
        assert_eq!(info.encrypted, ["ssn"]);
        let mut r = value(d.json.get().as_bytes());
        r.headers = headers;
        if key {
            r.key = r.value.take();
        }
        let err = enc
            .encode("t", &mut r, key.then_some(&info), (!key).then_some(&info))
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("cannot decrypt or re-encrypt"),
            "{err}"
        );
    }
}

#[tokio::test]
async fn strict_display_keeps_malformed_encrypted_frames_masked() {
    let body = json!({"schemaType":"PROTOBUF", "schema":COUNT,
        "ruleSet":{"domainRules":[{"type":"ENCRYPT_PAYLOAD"}]}});
    let m = serve(vec![route("GET", "/schemas/ids/7", 200, &body.to_string())]).await;
    for (mode, reason) in [
        (DecodeAs::Protobuf, "truncated"),
        (DecodeAs::Avro, "expected avro"),
    ] {
        let dec = SchemaDecoder(Arc::new(
            Decoder::new(
                Some(client(&m.url, ".")),
                DecoderOptions {
                    value: mode,
                    ..Default::default()
                },
            )
            .unwrap(),
        ));
        let headers = [Header::new(
            wire::VALUE_SCHEMA_ID_HEADER,
            Some(Bytes::from_static(&[0, 0, 0, 0, 7, 0x80])),
        )];
        dec.prepare("t", &headers, b"secret", false).await;
        let d = dec.decode("t", &headers, b"secret", false).unwrap();
        assert_eq!(d.json.get(), r#""<encrypted>""#);
        assert_eq!(d.schema.unwrap().encrypted, ["$"]);
        let warnings = dec.0.take_warnings().join(" ");
        assert!(
            warnings.contains(reason) && !warnings.contains("secret"),
            "{warnings}"
        );
    }
}
