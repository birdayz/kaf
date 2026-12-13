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

    // -H replaces ordinary headers, not the kind of ID on either side.
    for numeric_key in [true, false] {
        let mut r = value(br#"{"n":99}"#);
        r.key = Some(Bytes::from_static(br#"{"n":42}"#));
        r.headers = headers.clone();
        if !numeric_key {
            let (k, v) = r.headers.split_at_mut(1);
            std::mem::swap(&mut k[0].value, &mut v[0].value);
        }
        let trace = Header::new("trace", Some(Bytes::from_static(b"new")));
        let mut expected = vec![trace.clone()];
        expected.extend(r.headers.clone());
        r.headers.push(Header::new("old", None));
        enc.encode_with_headers(
            "t",
            &mut r,
            Some(&infos[0]),
            Some(&infos[1]),
            Some(&[trace]),
        )
        .await
        .unwrap();
        assert_eq!(r.headers, expected);
        assert_eq!(r.key.as_deref(), Some(&[8, 42][..]));
        assert_eq!(r.value.as_deref(), Some(&[8, 99][..]));
    }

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
async fn failed_and_cancelled_header_replacement_leave_both_sides_retryable() {
    let body = json!({"schemaType":"PROTOBUF","schema":COUNT,"id":7,"guid":GUID}).to_string();
    let key = json!({"schemaType":"PROTOBUF","schema":COUNT,"id":8,"guid":OTHER});
    let m = serve(vec![
        route("GET", "/schemas/ids/7", 200, &body),
        route("GET", "/schemas/ids/8", 200, &key.to_string()),
    ])
    .await;
    let enc = RecordEncoder::new(
        Some(client(&m.url, ".")),
        "t",
        EncodeSettings {
            key_schema: Some(SchemaSelector::Id(8)),
            options: kaf_core::codec::EncoderOptions {
                placement: IdPlacement::HeaderId,
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let info = SchemaInfo {
        format: "protobuf".into(),
        source: Some("header".into()),
        guid: Some(GUID.into()),
        id: Some(7),
        ..Default::default()
    };
    let mut r = value(b"not JSON");
    r.key = Some(Bytes::from_static(br#"{"n":42}"#));
    r.headers = vec![
        Header::new(
            wire::KEY_SCHEMA_ID_HEADER,
            Some(Bytes::from_static(NUMERIC)),
        ),
        Header::new(
            wire::VALUE_SCHEMA_ID_HEADER,
            Some(Bytes::from_static(NUMERIC)),
        ),
    ];
    let original = r.clone();
    let trace = [Header::new("trace", Some(Bytes::from_static(b"new")))];
    // Key ID 8 was resolved on construction. The first pending lookup is
    // value ID 7; cancelling it happens before either side is encoded.
    tokio::select! {
        biased;
        result = enc.encode_with_headers("t", &mut r,Some(&info),Some(&info),Some(&trace)) => panic!("expected a pending lookup: {result:?}"),
        () = std::future::ready(()) => {}
    }
    assert_eq!(r, original);
    let err = enc
        .encode_with_headers("t", &mut r, Some(&info), Some(&info), Some(&trace))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("cannot encode value"), "{err}");
    assert_eq!(r, original);
    r.value = Some(Bytes::from_static(br#"{"n":1}"#));
    enc.encode_with_headers("t", &mut r, Some(&info), Some(&info), Some(&trace))
        .await
        .unwrap();
    assert_eq!(r.key.as_deref(), Some(&[8, 42][..]));
    assert_eq!(r.value.as_deref(), Some(&[8, 1][..]));
    let mut expected = original.headers;
    expected[0].value = Some(Bytes::from_static(&[0, 0, 0, 0, 8, 0]));
    assert_eq!(r.headers, [trace.to_vec(), expected].concat());
}

#[tokio::test]
async fn prefix_override_resolves_guid_only_rows_or_reports_missing_id() {
    for (id, destination) in [
        (Some(7), Some(GUID)),
        (Some(7), Some(OTHER)),
        (Some(7), None),
        (None, Some(GUID)),
    ] {
        let body = json!({"schemaType":"PROTOBUF","schema":COUNT,"id":id,"guid":GUID});
        let numeric = json!({"schemaType":"PROTOBUF","schema":COUNT,"guid":destination});
        let m = serve(vec![
            route(
                "GET",
                &format!("/schemas/guids/{GUID}"),
                200,
                &body.to_string(),
            ),
            route("GET", "/schemas/ids/7", 200, &body.to_string()),
            route(
                "GET",
                "/contexts/.other/schemas/ids/7",
                200,
                &numeric.to_string(),
            ),
        ])
        .await;
        let enc = RecordEncoder::new(
            Some(client(&m.url, ".other")),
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
        if id.is_some() && destination == Some(GUID) {
            result.unwrap();
            assert_eq!(r.value.as_deref(), Some(&[0, 0, 0, 0, 7, 0, 8, 42][..]));
            assert!(r.headers.is_empty());
        } else {
            let err = result.unwrap_err();
            let reason = if id.is_none() {
                "no numeric ID"
            } else {
                "does not verify GUID"
            };
            assert!(err.to_string().contains(reason), "{err}");
        }
    }
}

#[tokio::test]
async fn guid_to_numeric_compiles_references_in_verified_context() {
    let schema = r#"syntax = "proto3"; import "count.proto"; message Wrapper { Count count = 1; }"#;
    let body = json!({"schemaType":"PROTOBUF","schema":schema,"guid":GUID,"id":7,
        "references":[{"name":"count.proto","subject":"count","version":1}]})
    .to_string();
    let count = json!({"schemaType":"PROTOBUF","schema":COUNT,"id":8,"subject":":.other:count","version":1});
    let path = "/subjects/:.other:count/versions/1";
    let m = serve(vec![
        route("GET", &format!("/schemas/guids/{GUID}"), 200, &body),
        route("GET", "/contexts/.other/schemas/ids/7", 200, &body),
        route("GET", path, 200, &count.to_string()),
    ])
    .await;
    let enc = RecordEncoder::new(
        Some(client(&m.url, ".other")),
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
    let mut r = value(br#"{"count":{"n":42}}"#);
    enc.encode("t", &mut r, None, Some(&info)).await.unwrap();
    assert_eq!(
        r.value.as_deref(),
        Some(&[0, 0, 0, 0, 7, 0, 10, 2, 8, 42][..])
    );
    assert!(r.headers.is_empty());
    for (source, header) in [("header", true), ("prefix-v1", false)] {
        let dec = SchemaDecoder(Arc::new(
            Decoder::new(Some(client(&m.url, ".other")), DecoderOptions::default()).unwrap(),
        ));
        let framing = [&[1; 17][..], &[0]].concat();
        let mut wire = value(&[10, 2, 8, 42]);
        if header {
            wire.headers.push(Header::new(
                wire::VALUE_SCHEMA_ID_HEADER,
                Some(Bytes::from(framing)),
            ));
        } else {
            wire.value = Some(Bytes::from([framing.as_slice(), &[10, 2, 8, 42]].concat()));
        }
        let bytes = wire.value.as_ref().unwrap();
        dec.prepare("t", &wire.headers, bytes, false).await;
        let d = dec.decode("t", &wire.headers, bytes, false).unwrap();
        let meta = d.schema.unwrap();
        assert_eq!(meta.context.as_deref(), Some(".other"));
        assert_eq!(meta.source.as_deref(), Some(source));
        assert_eq!(d.json.get(), r#"{"count":{"n":42}}"#);
        let mut copy = value(d.json.get().as_bytes());
        copy.headers.clone_from(&wire.headers);
        let enc = RecordEncoder::new(
            Some(client(&m.url, ".other")),
            "t",
            EncodeSettings::default(),
        )
        .await
        .unwrap();
        enc.encode("t", &mut copy, None, Some(&meta)).await.unwrap();
        assert_eq!(copy, wire);
    }
    assert!(
        m.recorded
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|r| r.starts_with(&format!("GET {path}")))
    );
}

#[tokio::test]
async fn guid_references_follow_verified_fallback_or_explicit_subject_context() {
    let schema = r#"syntax = "proto3"; import "count.proto"; message Wrapper { Count count = 1; }"#;
    for (subject, expected_path, context) in [
        ("count", "/subjects/count/versions/1", "."),
        (
            ":.shared:count",
            "/subjects/:.shared:count/versions/1",
            ".other",
        ),
    ] {
        let fallback = subject == "count";
        let body = json!({"schemaType":"PROTOBUF","schema":schema,"guid":GUID,"id":7,
            "references":[{"name":"count.proto","subject":subject,"version":1}]})
        .to_string();
        let dep =
            json!({"schemaType":"PROTOBUF","schema":COUNT,"id":8,"subject":subject,"version":1});
        let other = json!({"schemaType":"PROTOBUF","schema":COUNT,"guid":OTHER});
        let wrong = json!({"schemaType":"PROTOBUF","schema":COUNT.replace("int32 n", "string x"),"id":9,"subject":":.other:count","version":1});
        let m = serve(vec![
            route("GET", &format!("/schemas/guids/{GUID}"), 200, &body),
            if fallback {
                route(
                    "GET",
                    "/contexts/.other/schemas/ids/7",
                    404,
                    r#"{"error_code":40403,"message":"not found"}"#,
                )
            } else {
                route(
                    "GET",
                    "/contexts/.other/schemas/ids/7",
                    200,
                    &other.to_string(),
                )
            },
            route("GET", "/schemas/ids/7", 200, &body),
            route(
                "GET",
                "/schemas/ids/7/versions",
                200,
                r#"[{"subject":"t-value","version":3}]"#,
            ),
            route(
                "GET",
                "/contexts/.other/schemas/ids/7/versions",
                200,
                r#"[{"subject":":.other:wrong","version":1}]"#,
            ),
            route(
                "GET",
                "/subjects/:.other:count/versions/1",
                200,
                &wrong.to_string(),
            ),
            route("GET", expected_path, 200, &dep.to_string()),
        ])
        .await;
        let dec = SchemaDecoder(Arc::new(
            Decoder::new(Some(client(&m.url, ".other")), DecoderOptions::default()).unwrap(),
        ));
        let bytes = [10, 2, 8, 42];
        let headers = [Header::new(
            wire::VALUE_SCHEMA_ID_HEADER,
            Some(Bytes::from([&[1; 17][..], &[0]].concat())),
        )];
        dec.prepare("t", &headers, &bytes, false).await;
        let d = dec.decode("t", &headers, &bytes, false).unwrap();
        assert_eq!(d.json.get(), r#"{"count":{"n":42}}"#);
        let meta = d.schema.unwrap();
        assert_eq!(meta.context.as_deref(), Some(context));
        assert_eq!(meta.id, fallback.then_some(7));
        assert_eq!(meta.subject.as_deref(), fallback.then_some("t-value"));
        assert_eq!(meta.version, fallback.then_some(3));
        let mut copy = value(d.json.get().as_bytes());
        copy.headers = headers.to_vec();
        let enc = RecordEncoder::new(
            Some(client(&m.url, ".other")),
            "t",
            EncodeSettings::default(),
        )
        .await
        .unwrap();
        enc.encode("t", &mut copy, None, Some(&meta)).await.unwrap();
        assert_eq!(copy.value.as_deref(), Some(&bytes[..]));
        assert_eq!(copy.headers, headers);
        let requests = m.recorded.requests.lock().unwrap();
        assert_eq!(
            requests
                .iter()
                .filter(|r| r.starts_with(&format!("GET {expected_path}")))
                .count(),
            2
        );
        assert!(
            !requests
                .iter()
                .any(|r| r.contains("/subjects/:.other:count/")
                    || r.contains("/contexts/.other/schemas/ids/7/versions"))
        );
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
                if placement_override.is_none() {
                    assert_eq!(r.value.as_deref(), Some(b"1".as_slice()));
                    assert_eq!(r.headers, headers);
                } else {
                    assert_eq!(r.value.as_deref(), Some(&[0, 0, 0, 0, 7, 0x31][..]));
                    assert!(r.headers.is_empty());
                }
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
async fn same_context_and_id_do_not_prove_identity_between_registries() {
    for destination in [Some(OTHER), None] {
        let body = json!({"schemaType":"PROTOBUF","schema":COUNT,"guid":destination});
        let m = serve(vec![route("GET", "/schemas/ids/7", 200, &body.to_string())]).await;
        let enc = RecordEncoder::new(Some(client(&m.url, ".")), "t", EncodeSettings::default())
            .await
            .unwrap();
        for guid in [Some(GUID), destination, Some(GUID)] {
            let info = SchemaInfo {
                format: "protobuf".into(),
                id: Some(7),
                guid: guid.map(str::to_string),
                source: Some("prefix-v0".into()),
                context: Some(".".into()),
                ..Default::default()
            };
            let mut r = value(br#"{"n":42}"#);
            let result = enc.encode("t", &mut r, None, Some(&info)).await;
            if guid == destination {
                result.unwrap();
                assert_eq!(r.value.as_deref(), Some(&[0, 0, 0, 0, 7, 0, 8, 42][..]));
            } else {
                let err = result.unwrap_err();
                assert!(
                    err.to_string()
                        .contains("GUID or registry context mismatch"),
                    "{err}"
                );
            }
        }
    }
}

#[tokio::test]
async fn same_context_and_id_do_not_override_a_known_different_format() {
    let body = json!({"schemaType":"AVRO","schema":r#""int""#});
    let m = serve(vec![route("GET", "/schemas/ids/7", 200, &body.to_string())]).await;
    let reg = client(&m.url, ".");
    let enc = RecordEncoder::new(Some(reg.clone()), "t", EncodeSettings::default())
        .await
        .unwrap();
    let info = SchemaInfo {
        format: "json".into(),
        id: Some(7),
        context: Some(".".into()),
        source: Some("header".into()),
        ..Default::default()
    };
    for format in ["json", "avro", "json"] {
        let mut r = value(br#""007""#);
        r.headers.push(Header::new(
            wire::VALUE_SCHEMA_ID_HEADER,
            Some(Bytes::copy_from_slice(&NUMERIC[..5])),
        ));
        let current = SchemaInfo {
            format: format.into(),
            ..info.clone()
        };
        let result = enc.encode("t", &mut r, None, Some(&current)).await;
        if format == "avro" {
            result.unwrap();
            assert_eq!(r.value.as_deref(), Some(&[14][..]));
        } else {
            let err = result.unwrap_err();
            assert!(
                err.to_string().contains("differs from the recorded format"),
                "{err}"
            );
        }
    }
    let explicit = RecordEncoder::new(
        Some(reg),
        "t",
        EncodeSettings {
            value_schema: Some(SchemaSelector::Id(7)),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut r = value(br#""007""#);
    explicit
        .encode("t", &mut r, None, Some(&info))
        .await
        .unwrap();
    assert_eq!(r.value.as_deref(), Some(&[0, 0, 0, 0, 7, 14][..]));
}

#[tokio::test]
async fn duplicate_physical_big_decimal_in_jsonl_is_rejected_before_map_materialization() {
    use kaf_core::record::input::parse_record_object;
    let body = json!({"schemaType":"AVRO", "schema":r#"{"type":"record","name":"Mixed","fields":[
        {"name":"n","type":"int"},{"name":"amounts","type":{"type":"map","values":{"type":"bytes","logicalType":"big-decimal"}}}]}"#});
    let m = serve(vec![route("GET", "/schemas/ids/7", 200, &body.to_string())]).await;
    let enc = RecordEncoder::new(Some(client(&m.url, ".")), "t", EncodeSettings::default())
        .await
        .unwrap();
    for (input, valid) in [
        (br#"{"value":{"n":42,"amounts":{"k":"\u0002","k":"\u0002\u0001\u0000"}},"value_encoding":"json","value_schema":{"format":"avro","avro_json":true,"id":7}}"#.as_slice(), false),
        (br#"{"value":{"n":42,"amounts":{"k":"\u0002\u0001\u0000"}},"value_encoding":"json","value_schema":{"format":"avro","avro_json":true,"id":7}}"#.as_slice(), true),
    ] {
        let mut row = parse_record_object(input, 1).unwrap();
        let result = enc.encode("t", &mut row.record, None, row.value_schema.as_ref()).await;
        if valid {
            result.unwrap();
            assert_eq!(row.record.value.as_deref(),Some(&[0,0,0,0,7,84,2,2,b'k',6,2,1,0,0][..]));
        } else {
            let err = result.unwrap_err();
            assert!(err.to_string().contains("duplicate Avro map key"),"{err}");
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
                key_proto_type: Some("Count".into()),
                value_proto_type: Some("Count".into()),
                ..Default::default()
            },
        )
        .unwrap(),
    ));
    for (key, name) in [
        (true, wire::KEY_SCHEMA_ID_HEADER),
        (false, wire::VALUE_SCHEMA_ID_HEADER),
    ] {
        let headers = [Header::new(
            name,
            Some(Bytes::from_static(&[0, 0, 0, 0, 7, 128])),
        )];
        assert!(dec.decode("t", &headers, &[8, 42], key).is_none());
        let warnings = dec.0.take_warnings().join(" ");
        assert!(warnings.contains("truncated message indexes"), "{warnings}");
        for truncated in [&[0, 0, 0, 7][..], &[1; 16]] {
            let headers = [Header::new(name, Some(Bytes::copy_from_slice(truncated)))];
            for payload in [&[8, 42][..], &[0, 0, 0, 0, 9, 0, 8, 42]] {
                assert!(dec.decode("t", &headers, payload, key).is_none());
                let err = dec
                    .0
                    .decode_prepared("t", &[(name, Some(truncated))], payload, key)
                    .unwrap_err();
                assert!(err.to_string().contains(name), "{err}");
            }
        }
        // Four legacy indexes followed by an invalid tag. The same bytes
        // without the header are valid Count with two unknown fields.
        let payload = &[8, 42, 16, 2, 24, 2];
        let headers = [Header::new(
            name,
            Some(Bytes::copy_from_slice(&NUMERIC[..5])),
        )];
        assert!(dec.decode("t", &headers, payload, key).is_none());
        let warnings = dec.0.take_warnings().join(" ");
        assert!(warnings.contains("not a framed Count"), "{warnings}");
        assert_eq!(
            dec.decode("t", &[], payload, key).unwrap().json.get(),
            r#"{"n":42}"#
        );
    }
    let body = json!({"schemaType":"PROTOBUF","schema":r#"syntax = "proto3"; message First {} message Count { int32 n = 1; }"#});
    let m = serve(vec![route("GET", "/schemas/ids/9", 200, &body.to_string())]).await;
    let registered = RecordEncoder::new(
        Some(client(&m.url, ".")),
        "t",
        EncodeSettings {
            value_schema: Some(SchemaSelector::Id(9)),
            value_proto_type: Some("Count".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    for (placement_override, value_proto_type) in [
        (None, None),
        (Some(IdPlacement::Header), Some("Count".into())),
    ] {
        let enc = RecordEncoder::new(
            None,
            "t",
            EncodeSettings {
                local_protos: Some(local.clone()),
                value_proto_type,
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
            assert!(
                err.to_string().contains("consume --exact -o jsonl"),
                "{err}"
            );
            assert_eq!(r.headers, headers);
            registered
                .encode("t", &mut r, None, d.schema.as_ref())
                .await
                .unwrap();
            // Count is the second registered type (index 1), not the local default.
            assert_eq!(r.value.as_deref(), Some(&[0, 0, 0, 0, 9, 2, 2, 8, 42][..]));
            assert!(r.headers.is_empty());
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
async fn strict_legacy_encrypted_payload_does_not_require_readable_indexes() {
    let body = json!({"schemaType":"PROTOBUF", "schema":COUNT,
        "ruleSet":{"domainRules":[{"type":"ENCRYPT_PAYLOAD"}]}});
    let m = serve(vec![route("GET", "/schemas/ids/7", 200, &body.to_string())]).await;
    let dec = Decoder::new(
        Some(client(&m.url, ".")),
        DecoderOptions {
            value: DecodeAs::Protobuf,
            ..Default::default()
        },
    )
    .unwrap();
    let headers = [(wire::VALUE_SCHEMA_ID_HEADER, Some(&NUMERIC[..5]))];
    let d = dec
        .decode("t", &headers, &[0x80], false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(d.value, "<encrypted>");
    let info = d.schema.unwrap();
    assert_eq!(info.encrypted, ["$"]);
    assert_eq!(info.message_type, None);
    let warnings = dec.take_warnings().join(" ");
    assert!(
        !warnings.contains("indexes") && !warnings.contains("does not decode"),
        "{warnings}"
    );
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

/// The key writer is proven when it is encoded. If it is deleted while the
/// value writer lookup is still pending, the record must not be committed with
/// the stale key: the whole encode fails and leaves the record untouched.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn key_deleted_while_the_value_lookup_is_pending_is_not_committed() {
    use kaf_core::codec::{Subject, SubjectVersion, Version};
    use kaf_testkit::registry::{response_gate, serve_with};
    // (subject to delete while the value GET is held, expected success)
    for (delete, ok) in [
        (Some("orders-key"), false),
        (Some("other"), true),
        (None, true),
    ] {
        let key = json!({"subject":"orders-key","version":1,"id":8,"guid":OTHER,"schemaType":"PROTOBUF","schema":COUNT}).to_string();
        let val = json!({"schemaType":"PROTOBUF","schema":COUNT,"id":7,"guid":GUID}).to_string();
        let (gate, hold) = response_gate();
        let m = serve_with(move |method, target, _, _| match (method, target) {
            ("GET", "/subjects/orders-key/versions/1") => (200, key.clone(), vec![]),
            ("GET", "/schemas/ids/7") => {
                hold();
                (200, val.clone(), vec![])
            }
            ("DELETE", t) if t.starts_with("/subjects/") => (200, "1".into(), vec![]),
            _ => (
                404,
                json!({"error_code":40401,"message":"x"}).to_string(),
                vec![],
            ),
        })
        .await;
        let reg = client(&m.url, ".");
        let enc = Arc::new(
            RecordEncoder::new(
                Some(reg.clone()),
                "t",
                EncodeSettings {
                    key_schema: Some(SchemaSelector::Subject(SubjectVersion {
                        subject: Subject::new("orders-key"),
                        version: Version::Number(1),
                    })),
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
        );
        let info = SchemaInfo {
            format: "protobuf".into(),
            source: Some("header".into()),
            id: Some(7),
            ..Default::default()
        };
        let mut r = value(br#"{"n":1}"#);
        r.key = Some(Bytes::from_static(br#"{"n":42}"#));
        let original = r.clone();
        let task = {
            let enc = enc.clone();
            tokio::spawn(async move {
                let result = enc.encode("t", &mut r, None, Some(&info)).await;
                (result, r)
            })
        };
        gate.started().await;
        if let Some(subject) = delete {
            reg.delete_version(&Subject::new(subject), Version::Number(1), false)
                .await
                .unwrap();
        }
        gate.release();
        let (result, r) = task.await.unwrap();
        if ok {
            result.unwrap_or_else(|e| panic!("{delete:?}: {e}"));
            assert_eq!(
                r.key.as_deref(),
                Some(&[0, 0, 0, 0, 8, 0, 8, 42][..]),
                "{delete:?}"
            );
            assert_ne!(r.value, original.value, "{delete:?}: value was encoded");
        } else {
            let e = result.unwrap_err();
            assert!(e.to_string().contains("key"), "{e}");
            assert_eq!(r, original, "no partial edit");
        }
    }
}

/// An uncertain registration retires the default-context fallback. The next
/// resolution may find the same fallback, or a different writer in .billing.
#[tokio::test]
async fn retired_cached_input_writer_is_resolved_again_by_the_same_encoder() {
    use kaf_codec::registry::{NewSchema, SchemaType};
    use kaf_core::codec::{CodecError, Subject};
    const NAMED: &str = "/contexts/.billing/schemas/ids/7";
    const REGISTER: &str = "/subjects/:.billing:new/versions";
    const MISS: &str = r#"{"error_code":40403,"message":"Schema 7 not found"}"#;
    // Both writers can encode the same JSON, but the wire bytes differ.
    const AVRO: &str = r#"{"type":"record","name":"Count","fields":[{"name":"n","type":"int"}]}"#;
    let proto = json!({"schemaType":"PROTOBUF","schema":COUNT,"id":7,"guid":GUID}).to_string();
    let avro = json!({"schemaType":"AVRO","schema":AVRO,"id":7,"guid":OTHER}).to_string();
    let mut preferred = route("GET", NAMED, 404, MISS);
    preferred
        .responses
        .extend([(404, MISS.into(), vec![]), (200, avro.clone(), vec![])]);
    let m = serve(vec![
        preferred,
        route("GET", "/schemas/ids/7", 200, &proto),
        route("GET", &format!("/schemas/guids/{GUID}"), 200, &proto),
        route("GET", &format!("/schemas/guids/{OTHER}"), 200, &avro),
        route(
            "POST",
            REGISTER,
            503,
            r#"{"error_code":50301,"message":"Unavailable"}"#,
        ),
    ])
    .await;
    let mut cfg = RegistryConfig::new(&m.url);
    cfg.context = ".billing".into();
    cfg.retries = 0;
    let reg = Arc::new(RegistryClient::new(cfg).unwrap());
    let enc = RecordEncoder::new(Some(reg.clone()), "t", EncodeSettings::default())
        .await
        .unwrap();
    let info = SchemaInfo {
        format: "protobuf".into(),
        source: Some("header".into()),
        id: Some(7),
        ..Default::default()
    };
    let retire = async || {
        let err = reg
            .register(
                &Subject::in_context("new", ".billing"),
                &NewSchema::new(SchemaType::Avro, AVRO),
                false,
            )
            .await
            .unwrap_err();
        assert_eq!(err.status(), Some(503));
    };
    let key = SchemaInfo {
        format: "msgpack".into(),
        ..Default::default()
    };
    let header = |bytes| {
        Header::new(
            wire::VALUE_SCHEMA_ID_HEADER,
            Some(Bytes::from_static(bytes)),
        )
    };
    let mut original = value(br#"{"n":1}"#);
    original.key = Some(Bytes::from_static(b"42"));
    original.headers = vec![Header::new("old", None), header(NUMERIC)];
    let trace = Header::new("trace", Some(Bytes::from_static(b"new")));
    let encode = async |row: &mut ProduceRecord, schema: &SchemaInfo| {
        enc.encode_with_headers(
            "t",
            row,
            Some(&key),
            Some(schema),
            Some(std::slice::from_ref(&trace)),
        )
        .await
    };
    let fallback = async || {
        let mut row = original.clone();
        encode(&mut row, &info).await.unwrap();
        assert_eq!(row.key.as_deref(), Some(&[42][..]));
        assert_eq!(row.value.as_deref(), Some(&[8, 1][..]));
        assert_eq!(row.headers, [trace.clone(), header(NUMERIC)]);
    };
    let named = || m.recorded.count("GET", NAMED);
    fallback().await;
    fallback().await;
    assert_eq!(named(), 1, "cache hit");
    retire().await;
    fallback().await;
    assert_eq!(named(), 2, "fresh miss, same fallback");

    retire().await;
    let mut row = original.clone();
    let err = encode(&mut row, &info).await.unwrap_err();
    assert!(
        matches!(&err, CodecError::Usage(msg)
        if msg.contains("value schema format (avro) differs from the recorded format")),
        "{err}"
    );
    assert_eq!(named(), 3);
    assert_eq!(
        row, original,
        "no staged key, value or header edit committed"
    );

    // Correct only the metadata. The same encoder can use the new writer and
    // emits a numeric header without the Protobuf message index.
    let corrected = SchemaInfo {
        format: "avro".into(),
        guid: Some(OTHER.into()),
        ..info
    };
    encode(&mut row, &corrected).await.unwrap();
    assert_eq!(row.key.as_deref(), Some(&[42][..]));
    assert_eq!(row.value.as_deref(), Some(&[2][..]));
    assert_eq!(row.headers, [trace, header(&NUMERIC[..5])]);
    assert_eq!(named(), 3);
    assert_eq!(m.recorded.count("GET", "/schemas/ids/7"), 1);
    for guid in [GUID, OTHER] {
        assert_eq!(
            m.recorded.count("GET", &format!("/schemas/guids/{guid}")),
            1
        );
    }
    assert_eq!(m.recorded.count("POST", REGISTER), 2);
    let calls = m.recorded.requests.lock().unwrap();
    assert_eq!(calls.len(), 8);
    for post in calls.iter().filter(|r| r.starts_with("POST ")) {
        let body = post.split_once("\r\n\r\n").unwrap().1;
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(body).unwrap(),
            json!({"schema":AVRO})
        );
    }
}
