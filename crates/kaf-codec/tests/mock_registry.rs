//! Confluent-only behavior (GUIDs, header IDs) and HTTP resilience against a
//! mock registry.

use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use kaf_codec::registry::{RegistryAuth, RegistryClient, RegistryConfig, RegistryError};
use kaf_codec::wire::{self, SchemaId};
use kaf_codec::{
    DecodeAs, Decoder, DecoderOptions, Encoder, EncoderOptions, IdPlacement, SchemaSelector,
    SchemaSource,
};
use kaf_testkit::registry::{Route, response_gate, route, serve, serve_with};
use serde_json::json;
use uuid::Uuid;

const GUID: &str = "0a1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d";
const AVRO: &str = r#"{"type":"record","name":"Order","fields":[{"name":"id","type":"long"}]}"#;

fn client(url: &str) -> Arc<RegistryClient> {
    let mut cfg = RegistryConfig::new(url);
    cfg.timeout = Duration::from_secs(5);
    Arc::new(RegistryClient::new(cfg).unwrap())
}

fn schema_body() -> String {
    json!({"schema": AVRO, "schemaType": "AVRO", "id": 7, "guid": GUID}).to_string()
}

#[tokio::test]
async fn guid_prefix_and_header_decode() {
    let m = serve(vec![
        route(
            "GET",
            &format!("/schemas/guids/{GUID}"),
            200,
            &schema_body(),
        ),
        route("GET", "/schemas/ids/7", 200, &schema_body()),
        route(
            "GET",
            "/schemas/ids/7/versions",
            200,
            r#"[{"subject":"orders-value","version":3}]"#,
        ),
    ])
    .await;
    let reg = client(&m.url);
    let d = Decoder::new(Some(reg.clone()), DecoderOptions::default()).unwrap();
    let guid = Uuid::parse_str(GUID).unwrap();
    let datum = [0x54]; // zigzag long 42

    let mut v1 = vec![1];
    v1.extend_from_slice(guid.as_bytes());
    v1.extend_from_slice(&datum);
    let none: Vec<(String, Option<Vec<u8>>)> = vec![];
    let got = d
        .decode("orders", &none, &v1, false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.value, json!({"id": 42}));
    let s = got.schema.unwrap();
    assert_eq!(s.source, SchemaSource::PrefixV1);
    assert_eq!(s.guid.as_deref(), Some(GUID));
    assert_eq!(s.id, Some(7));
    assert_eq!(
        (s.subject.as_deref(), s.version),
        (Some("orders-value"), Some(3))
    );

    // Header-based ID: the payload has no magic byte at all.
    let headers = vec![(
        wire::VALUE_SCHEMA_ID_HEADER.to_string(),
        Some(wire::header_value(SchemaId::Guid(guid))),
    )];
    let got = d
        .decode("orders", &headers, &datum, false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.value, json!({"id": 42}));
    assert_eq!(got.schema.unwrap().source, SchemaSource::Header);

    // The schema is fetched once (cached by GUID).
    let fetches = m
        .recorded
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|r| r.contains("/schemas/guids/"))
        .count();
    assert_eq!(fetches, 1);
}

#[tokio::test]
async fn an_unverified_optional_id_never_supplies_subject_metadata() {
    for (status, body) in [
        (
            200,
            json!({"schema":AVRO,"guid":"01010101-0202-0303-0404-050505050505"}),
        ),
        (403, json!({"error_code":403,"message":"denied"})),
    ] {
        let m = serve(vec![
            route(
                "GET",
                &format!("/schemas/guids/{GUID}"),
                200,
                &schema_body(),
            ),
            route("GET", "/schemas/ids/7", status, &body.to_string()),
            route(
                "GET",
                "/schemas/ids/7/versions",
                200,
                r#"[{"subject":"unrelated","version":4}]"#,
            ),
        ])
        .await;
        let d = Decoder::new(Some(client(&m.url)), DecoderOptions::default()).unwrap();
        let guid = Uuid::parse_str(GUID).unwrap();
        let header = [(
            wire::VALUE_SCHEMA_ID_HEADER,
            Some(wire::header_value(SchemaId::Guid(guid))),
        )];
        let got = d
            .decode("orders", &header, &[0x54], false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got.value, json!({"id":42}));
        let s = got.schema.unwrap();
        assert_eq!(s.guid.as_deref(), Some(GUID));
        assert_eq!((s.id, s.subject, s.version), (None, None, None));
        assert!(
            !m.recorded
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|r| r.contains("/versions"))
        );
    }
}

#[tokio::test]
async fn guid_unsupported_registry_is_reported_clearly() {
    let m = serve(vec![]).await;
    let reg = client(&m.url);
    let err = reg
        .schema_by_guid(Uuid::parse_str(GUID).unwrap())
        .await
        .unwrap_err();
    assert!(
        matches!(err, RegistryError::GuidUnsupported { .. }),
        "{err}"
    );
    // A known endpoint answering 40403 is "not found", not "unsupported".
    let m = serve(vec![route(
        "GET",
        &format!("/schemas/guids/{GUID}"),
        404,
        r#"{"error_code":40403,"message":"Schema not found"}"#,
    )])
    .await;
    let err = client(&m.url)
        .schema_by_guid(Uuid::parse_str(GUID).unwrap())
        .await
        .unwrap_err();
    assert_eq!(err.error_code(), Some(40403));

    // Auto decoding of a V1 frame against such a registry warns once and falls through.
    let m = serve(vec![]).await;
    let d = Decoder::new(Some(client(&m.url)), DecoderOptions::default()).unwrap();
    let mut v1 = vec![1];
    v1.extend_from_slice(Uuid::parse_str(GUID).unwrap().as_bytes());
    v1.push(0);
    let none: Vec<(String, Option<Vec<u8>>)> = vec![];
    for _ in 0..3 {
        assert!(d.decode("t", &none, &v1, false).await.unwrap().is_none());
    }
    let w = d.take_warnings();
    assert_eq!(w.len(), 1, "{w:?}");
    assert!(w[0].contains("GUID schema IDs are not supported"), "{w:?}");
}

#[tokio::test]
async fn producer_errors_and_decoder_warnings_omit_registry_bodies() {
    for (status, body, diagnostic) in [
        (
            200,
            r#"{"metadata":{"properties":{"key":"private-token"},"sensitive":["key"]}}"#,
            "line 1, column",
        ),
        // serde's type error itself quotes a string supplied instead of an ID.
        (
            200,
            r#"{"id":"private-token","schema":"X"}"#,
            "line 1, column",
        ),
        (
            403,
            r#"{"error_code":40301,"message":"denied: private-token"}"#,
            "HTTP 403, error 40301",
        ),
        (400, "proxy error: private-token", "HTTP 400"),
    ] {
        let server = serve(vec![
            route(
                "GET",
                "/subjects/orders-value/versions/latest",
                status,
                body,
            ),
            route("GET", "/schemas/ids/7", status, body),
        ])
        .await;
        let reg = client(&server.url);
        let err = Encoder::new(reg.clone(), EncoderOptions::default())
            .resolve("orders", &SchemaSelector::Auto, false, None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains(diagnostic), "{err}");
        assert!(!format!("{err} {err:?}").contains("private-token"));
        let d = Decoder::new(Some(reg), DecoderOptions::default()).unwrap();
        let headers: [(String, Option<Vec<u8>>); 0] = [];
        d.decode("orders", &headers, &[0, 0, 0, 0, 7, 42], false)
            .await
            .unwrap();
        let warnings = d.take_warnings().join(" ");
        assert!(warnings.contains(diagnostic), "{warnings}");
        assert!(!warnings.contains("private-token"));
    }
}

#[tokio::test]
async fn encoder_header_and_guid_placements() {
    let version =
        json!({"subject":"orders-value","version":3,"id":7,"guid":GUID,"schema":AVRO}).to_string();
    let m = serve(vec![
        route(
            "GET",
            "/subjects/orders-value/versions/latest",
            200,
            &version,
        ),
        route("GET", "/schemas/ids/7", 200, &schema_body()),
        route(
            "GET",
            &format!("/schemas/guids/{GUID}"),
            200,
            &schema_body(),
        ),
    ])
    .await;
    let reg = client(&m.url);
    let decoder = Decoder::new(Some(reg.clone()), DecoderOptions::default()).unwrap();
    let sel = SchemaSelector::parse("auto", None).unwrap();
    for (placement, check) in [
        (IdPlacement::Prefix, vec![0u8, 0, 0, 0, 7, 0x54]),
        (IdPlacement::PrefixGuid, {
            let mut v = vec![1];
            v.extend_from_slice(Uuid::parse_str(GUID).unwrap().as_bytes());
            v.push(0x54);
            v
        }),
        (IdPlacement::Header, vec![0x54]),
    ] {
        let e = Encoder::new(
            reg.clone(),
            EncoderOptions {
                placement,
                ..Default::default()
            },
        );
        let s = e.resolve("orders", &sel, false, None).await.unwrap();
        assert_eq!(s.info.subject.as_deref(), Some("orders-value"));
        // Placement belongs to the resolved schema, not the encoding caller.
        let other = Encoder::new(reg.clone(), EncoderOptions::default());
        let out = other.encode(&s, &json!({"id": 42})).unwrap();
        assert_eq!(e.encode(&s, &json!({"id":42})).unwrap(), out);
        assert_eq!(out.bytes, check, "{placement:?}");
        let expected = (placement == IdPlacement::Header).then(|| {
            let mut id = vec![1];
            id.extend_from_slice(Uuid::parse_str(GUID).unwrap().as_bytes());
            ("__value_schema_id", id)
        });
        assert_eq!(out.header, expected);
        let headers: Vec<_> = out.header.into_iter().map(|(k, v)| (k, Some(v))).collect();
        let got = decoder
            .decode("orders", &headers, &out.bytes, false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got.value, json!({"id":42}));
        assert_eq!(got.schema.unwrap().source, s.info.source);
    }
}

#[tokio::test]
async fn protobuf_header_indexes_select_nested_message_even_with_empty_payload() {
    // Audit C10: indexes belong to the header. Check independent wire bytes
    // rather than relying on our encoder and decoder agreeing with each other.
    let proto =
        r#"syntax = "proto3"; message First {} message Outer { message Inner { int32 n = 1; } }"#;
    let schema = json!({"schemaType":"PROTOBUF", "schema":proto});
    let m = serve(vec![route(
        "GET",
        &format!("/schemas/guids/{GUID}"),
        200,
        &schema.to_string(),
    )])
    .await;
    let reg = client(&m.url);
    let decoder = Decoder::new(
        Some(reg.clone()),
        DecoderOptions {
            key: DecodeAs::Protobuf,
            ..Default::default()
        },
    )
    .unwrap();
    let encoder = Encoder::new(
        reg,
        EncoderOptions {
            placement: IdPlacement::Header,
            ..Default::default()
        },
    );
    let guid = Uuid::parse_str(GUID).unwrap();
    let s = encoder
        .resolve("t", &SchemaSelector::Guid(guid), true, Some("Outer.Inner"))
        .await
        .unwrap();
    let mut id = vec![1];
    id.extend_from_slice(guid.as_bytes());
    let mut header = id.clone();
    header.extend([4, 2, 0]); // [1, 0]
    let headers = [(wire::KEY_SCHEMA_ID_HEADER, Some(&header))];
    for (n, payload) in [(0, &[][..]), (42, &[8, 42])] {
        let value = json!({"n": n});
        let out = encoder.encode(&s, &value).unwrap();
        assert_eq!(out.header, Some(("__key_schema_id", header.clone())));
        assert_eq!(out.bytes, payload);
        let got = decoder
            .decode("t", &headers, payload, true)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got.value, value);
        assert_eq!(
            got.schema.unwrap().message_type.as_deref(),
            Some("Outer.Inner")
        );
    }
    // Compatibility with old kaf: a bare GUID header and indexes in the key.
    let old = [(wire::KEY_SCHEMA_ID_HEADER, Some(&id))];
    let got = decoder
        .decode("t", &old, &[4, 2, 0, 8, 42], true)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.value, json!({"n":42}));
    header.push(0);
    let bad = [(wire::KEY_SCHEMA_ID_HEADER, Some(header))];
    let err = decoder.decode("t", &bad, &[8, 42], true).await.unwrap_err();
    assert!(err.to_string().contains("unexpected bytes"), "{err}");
}

#[tokio::test]
async fn local_protobuf_keeps_header_guid_without_registry() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("local.proto"),
        r#"syntax = "proto3"; package shop; message Order { int32 n = 1; }"#,
    )
    .unwrap();
    let local = kaf_codec::LocalProtos::load(&[dir.path().to_path_buf()], &[]).unwrap();
    let decoder = Decoder::new(
        None,
        DecoderOptions {
            local_protos: Some(Arc::new(local)),
            value_proto_type: Some("shop.Order".into()),
            ..Default::default()
        },
    )
    .unwrap();
    let mut header = vec![1];
    header.extend_from_slice(Uuid::parse_str(GUID).unwrap().as_bytes());
    header.push(0);
    let headers = [(wire::VALUE_SCHEMA_ID_HEADER, Some(header))];
    let got = decoder
        .decode("t", &headers, &[8, 42], false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.value, json!({"n":42}));
    let info = got.schema.unwrap();
    assert_eq!(info.source, SchemaSource::Local);
    assert_eq!(info.message_type.as_deref(), Some("shop.Order"));
    assert_eq!(info.guid.as_deref(), Some(GUID));
}

#[tokio::test]
async fn encrypted_protobuf_selects_the_message_from_the_header() {
    let body = json!({
        "schemaType":"PROTOBUF",
        "schema": r#"syntax = "proto3"; message First {} message Second {}"#,
        "ruleSet": {"domainRules":[{"type":"ENCRYPT_PAYLOAD"}]}
    });
    let m = serve(vec![route(
        "GET",
        &format!("/schemas/guids/{GUID}"),
        200,
        &body.to_string(),
    )])
    .await;
    let decoder = Decoder::new(Some(client(&m.url)), DecoderOptions::default()).unwrap();
    let mut header = vec![1];
    header.extend_from_slice(Uuid::parse_str(GUID).unwrap().as_bytes());
    header.extend([2, 2]); // [1]
    let headers = [(wire::VALUE_SCHEMA_ID_HEADER, Some(header))];
    let got = decoder
        .decode("t", &headers, &[0xde, 0xad], false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.value, "<encrypted>");
    let info = got.schema.unwrap();
    assert_eq!(info.message_type.as_deref(), Some("Second"));
    assert_eq!(info.encrypted, ["$"]);
}

#[tokio::test]
async fn encrypted_payloads_still_require_valid_public_indexes() {
    let rule = json!({"domainRules":[{"type":"ENCRYPT_PAYLOAD"}]});
    let proto = r#"syntax = "proto3"; message First {}"#;
    for (mode, ty, schema, suffix, reason) in [
        (DecodeAs::Avro, "AVRO", AVRO, &[0][..], "non-Protobuf"),
        (DecodeAs::JsonSchema, "JSON", "{}", &[0], "non-Protobuf"),
        (DecodeAs::Protobuf, "PROTOBUF", proto, &[0x80], "truncated"),
        (
            DecodeAs::Protobuf,
            "PROTOBUF",
            proto,
            &[0, 0],
            "unexpected bytes",
        ),
        (
            DecodeAs::Protobuf,
            "PROTOBUF",
            proto,
            &[2, 2],
            "does not exist",
        ),
    ] {
        let body = json!({"schemaType":ty, "schema":schema, "ruleSet":rule});
        let m = serve(vec![route("GET", "/schemas/ids/7", 200, &body.to_string())]).await;
        let reg = client(&m.url);
        let header = [&[0, 0, 0, 0, 7][..], suffix].concat();
        let headers = [(wire::VALUE_SCHEMA_ID_HEADER, Some(header))];
        let strict = Decoder::new(
            Some(reg.clone()),
            DecoderOptions {
                value: mode,
                ..Default::default()
            },
        )
        .unwrap();
        let err = strict
            .decode("t", &headers, b"secret", false)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains(reason) && !err.to_string().contains("secret"),
            "{err}"
        );
        let auto = Decoder::new(Some(reg), DecoderOptions::default()).unwrap();
        let got = auto
            .decode("t", &headers, b"secret", false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got.value, "<encrypted>");
        assert_eq!(got.schema.unwrap().encrypted, ["$"]);
        let warnings = auto.take_warnings().join(" ");
        assert!(
            warnings.contains(reason) && !warnings.contains("secret"),
            "{warnings}"
        );
    }
}

#[tokio::test]
async fn non_protobuf_headers_reject_message_indexes() {
    for (mode, body, payload) in [
        (DecodeAs::Avro, schema_body(), &[0x54][..]),
        (
            DecodeAs::JsonSchema,
            json!({"schemaType":"JSON", "schema":"{}"}).to_string(),
            b"{}",
        ),
    ] {
        let m = serve(vec![route(
            "GET",
            &format!("/schemas/guids/{GUID}"),
            200,
            &body,
        )])
        .await;
        let reg = client(&m.url);
        let strict = Decoder::new(
            Some(reg.clone()),
            DecoderOptions {
                value: mode,
                ..Default::default()
            },
        )
        .unwrap();
        let auto = Decoder::new(Some(reg), DecoderOptions::default()).unwrap();
        let mut header = vec![1];
        header.extend_from_slice(Uuid::parse_str(GUID).unwrap().as_bytes());
        header.push(0);
        let headers = [(wire::VALUE_SCHEMA_ID_HEADER, Some(header))];
        let err = strict
            .decode("t", &headers, payload, false)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("non-Protobuf schema header"),
            "{err}"
        );
        assert!(
            auto.decode("t", &headers, payload, false)
                .await
                .unwrap()
                .is_none()
        );
        let warnings = auto.take_warnings();
        assert_eq!(warnings.len(), 1, "{warnings:?}");
        assert!(
            warnings[0].contains("non-Protobuf schema header")
                && !warnings[0].contains("falling back")
        );
    }
}

#[tokio::test]
async fn encoder_refuses_guid_placement_without_guids() {
    let version = json!({"subject":"t-value","version":1,"id":7,"schema":AVRO}).to_string();
    let m = serve(vec![route(
        "GET",
        "/subjects/t-value/versions/latest",
        200,
        &version,
    )])
    .await;
    let e = Encoder::new(
        client(&m.url),
        EncoderOptions {
            placement: IdPlacement::Header,
            ..Default::default()
        },
    );
    let err = e
        .resolve("t", &SchemaSelector::Auto, false, None)
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("does not return schema GUIDs"),
        "{err}"
    );
}

#[tokio::test]
async fn retries_5xx_and_429_then_succeeds() {
    let m = serve(vec![Route {
        method: "GET",
        path: "/subjects".into(),
        responses: VecDeque::from([
            (503, "busy".to_string(), vec![]),
            (
                429,
                "{}".to_string(),
                vec![("Retry-After".to_string(), "0".to_string())],
            ),
            (200, r#"["a"]"#.to_string(), vec![]),
        ]),
    }])
    .await;
    let subjects = client(&m.url).subjects(None, false).await.unwrap();
    assert_eq!(subjects, ["a"]);
    assert_eq!(m.recorded.requests.lock().unwrap().len(), 3);

    // Errors without retries left keep the HTTP status and registry code.
    let m = serve(vec![route(
        "GET",
        "/subjects",
        500,
        r#"{"error_code":50001,"message":"boom"}"#,
    )])
    .await;
    let mut cfg = RegistryConfig::new(&m.url);
    cfg.retries = 1;
    let err = RegistryClient::new(cfg)
        .unwrap()
        .subjects(None, false)
        .await
        .unwrap_err();
    assert_eq!((err.status(), err.error_code()), (Some(500), Some(50001)));
    assert_eq!(m.recorded.requests.lock().unwrap().len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn uncertain_registrations_expire_pending_subject_lists_but_refusals_do_not() {
    use kaf_codec::registry::NewSchema;
    use kaf_codec::{SchemaType, Subject};

    const REGISTER: &str = "/subjects/orders/versions";
    for (status, cancel) in [
        (200, true),
        (200, false),
        (408, false),
        (503, false),
        (409, false),
    ] {
        let (list, hold_list) = response_gate();
        let (post, hold_post) = response_gate();
        let server = serve_with(move |method, path, _, _| match (method, path) {
            ("GET", "/schemas/ids/7") => (200, json!({"schema":AVRO}).to_string(), vec![]),
            ("GET", "/schemas/ids/7/versions") => {
                hold_list();
                (200, "[]".into(), vec![])
            }
            ("POST", REGISTER) => {
                if cancel {
                    hold_post();
                }
                // Even a 200 that fails subsequent writer checks can have
                // added the subject to ID 7.
                (
                    status,
                    json!({"id":7,"subject":"wrong"}).to_string(),
                    vec![],
                )
            }
            _ => (400, "{}".into(), vec![]),
        })
        .await;
        let mut cfg = RegistryConfig::new(&server.url);
        cfg.retries = 0;
        let reg = RegistryClient::new(cfg).unwrap();
        let pending = reg.inspect_id(".", 7).await.unwrap();
        let (details, ()) = tokio::join!(pending.details(), async {
            list.started().await;
            let orders = Subject::new("orders");
            let schema = NewSchema::new(SchemaType::Avro, AVRO);
            let registration = reg.register(&orders, &schema, false);
            if cancel {
                tokio::select! {
                    _ = registration => panic!("registration did not wait for release"),
                    () = post.started() => (),
                }
                post.release();
            } else {
                let error = registration.await.unwrap_err();
                assert_eq!(error.status(), (status != 200).then_some(status));
            }
            list.release();
        });
        assert_eq!(server.recorded.count("POST", REGISTER), 1);
        if status == 409 {
            assert!(details.unwrap().subjects.unwrap().is_empty());
        } else {
            assert!(
                matches!(details, Err(RegistryError::InvalidResponse { ref message, .. })
                if message.contains("subjects may have changed")),
                "status {status}, cancel {cancel}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_registration_retires_old_owners_before_retrying_only_if_it_may_have_applied() {
    use kaf_codec::registry::NewSchema;
    use kaf_codec::{SchemaType, Subject};
    use std::sync::atomic::{AtomicBool, Ordering};

    const REGISTER: &str = "/subjects/orders/versions";
    const LIST: &str = "/schemas/ids/7/versions";
    for first_status in [503, 429] {
        let (list, hold_list) = response_gate();
        let (retry, hold_retry) = response_gate();
        let attempted = AtomicBool::new(false);
        let server = serve_with(move |method, path, _, _| match (method, path) {
            ("GET", "/schemas/ids/7") => (200, json!({"schema":AVRO}).to_string(), vec![]),
            ("GET", LIST) => {
                let owners = if hold_list() || first_status == 429 {
                    json!([])
                } else {
                    json!([{"subject":"orders","version":1}])
                };
                (200, owners.to_string(), vec![])
            }
            ("POST", REGISTER) if !attempted.swap(true, Ordering::SeqCst) => (
                first_status,
                "{}".into(),
                vec![("Retry-After".into(), "0".into())],
            ),
            ("POST", REGISTER) => {
                hold_retry();
                (403, r#"{"error_code":40301}"#.into(), vec![])
            }
            _ => (400, "{}".into(), vec![]),
        })
        .await;
        let reg = client(&server.url);
        let reader = reg.clone();
        let pending =
            tokio::spawn(async move { reader.inspect_id(".", 7).await.unwrap().details().await });
        list.started().await;
        let writer = reg.clone();
        let task = tokio::spawn(async move {
            writer
                .register(
                    &Subject::new("orders"),
                    &NewSchema::new(SchemaType::Avro, AVRO),
                    false,
                )
                .await
        });
        retry.started().await;
        list.release();
        let details = pending.await.unwrap();
        if first_status == 503 {
            assert!(
                matches!(details, Err(RegistryError::InvalidResponse { ref message, .. })
                if message.contains("subjects may have changed"))
            );
            let fresh = reg
                .inspect_id(".", 7)
                .await
                .unwrap()
                .details()
                .await
                .unwrap();
            let owners = fresh.subjects.unwrap();
            assert_eq!(owners.len(), 1);
            assert_eq!(
                (owners[0].subject.as_str(), owners[0].version),
                ("orders", 1)
            );
        } else {
            assert!(details.unwrap().subjects.unwrap().is_empty());
        }
        retry.release();
        assert_eq!(task.await.unwrap().unwrap_err().status(), Some(403));
        assert_eq!(server.recorded.count("POST", REGISTER), 2);
        assert_eq!(
            server.recorded.count("GET", LIST),
            if first_status == 503 { 2 } else { 1 }
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_registration_cannot_leave_owners_cached_before_it_was_applied() {
    use kaf_codec::registry::NewSchema;
    use kaf_codec::{SchemaType, Subject};
    use std::sync::atomic::{AtomicBool, Ordering};

    const LIST: &str = "/schemas/ids/7/versions";
    let (post, hold_post) = response_gate();
    let applied = AtomicBool::new(false);
    let server = serve_with(move |method, path, _, _| {
        let reply = match (method, path) {
            ("GET", "/schemas/ids/7") => json!({"schema":"\"int\""}),
            ("GET", LIST) if !applied.load(Ordering::SeqCst) => {
                json!([{"subject":"old","version":1}])
            }
            ("GET", LIST) => {
                json!([{"subject":"old","version":1},{"subject":"orders-value","version":2}])
            }
            ("POST", "/subjects/orders-value/versions") => {
                hold_post();
                applied.store(true, Ordering::SeqCst);
                json!({"id":7,"version":2})
            }
            _ => return (400, "{}".into(), vec![]),
        };
        (200, reply.to_string(), vec![])
    })
    .await;
    let reg = client(&server.url);
    let decoder = Decoder::new(Some(reg.clone()), DecoderOptions::default()).unwrap();
    let bytes = [0, 0, 0, 0, 7, 2];
    let owner = || {
        decoder
            .decode_prepared::<&str, &[u8]>("orders", &[], &bytes, false)
            .unwrap()
            .unwrap()
            .schema
            .unwrap()
            .subject
    };
    let subject = Subject::new("orders-value");
    let schema = NewSchema::new(SchemaType::Avro, r#""int""#);
    tokio::select! {
        _ = reg.register(&subject, &schema, false) => panic!("registration did not wait for release"),
        () = post.started() => (),
    }
    decoder.prepare::<&str, &[u8]>(&[], &bytes, false).await;
    assert_eq!(owner().as_deref(), Some("old"));
    post.release();
    tokio::time::timeout(Duration::from_secs(5), async {
        while owner().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("late registration left a stale list cached");
    decoder.prepare::<&str, &[u8]>(&[], &bytes, false).await;
    assert_eq!(owner().as_deref(), Some("orders-value"));
    assert_eq!(
        server
            .recorded
            .count("POST", "/subjects/orders-value/versions"),
        1
    );
    assert_eq!(server.recorded.count("GET", LIST), 2);
}

#[tokio::test]
async fn numbered_deletes_cannot_accidentally_target_latest() {
    use kaf_codec::{Subject, Version};
    let server = serve(vec![]).await;
    let reg = client(&server.url);
    for n in [-1, 0] {
        assert!(matches!(
            reg.delete_version(&Subject::new("orders"), Version::Number(n), false)
                .await,
            Err(RegistryError::Config(_))
        ));
    }
    assert!(server.recorded.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn delete_latest_retries_a_rate_limit_but_not_an_ambiguous_server_error() {
    use kaf_codec::{Subject, Version};
    let subject = Subject::new("orders");
    for status in [429, 503] {
        let server = serve(vec![Route {
            method: "DELETE",
            path: "/subjects/orders/versions/latest".into(),
            responses: VecDeque::from([
                (
                    status,
                    "{}".into(),
                    vec![("Retry-After".into(), "0".into())],
                ),
                (200, "1".into(), vec![]),
            ]),
        }])
        .await;
        let result = client(&server.url)
            .delete_version(&subject, Version::Latest, false)
            .await;
        let requests = server.recorded.requests.lock().unwrap();
        if status == 429 {
            assert_eq!(result.unwrap(), 1);
            assert_eq!(requests.len(), 2);
        } else {
            assert_eq!(result.unwrap_err().status(), Some(503));
            assert_eq!(requests.len(), 1);
        }
        assert!(
            requests
                .iter()
                .all(|request| request.starts_with("DELETE /subjects/orders/versions/latest "))
        );
    }
}

#[tokio::test]
async fn a_lost_delete_response_must_not_remove_the_next_version() {
    use kaf_codec::{Subject, Version};
    use tokio::io::AsyncBufReadExt;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut config = RegistryConfig::new(&format!("http://{}", listener.local_addr().unwrap()));
    config.timeout = Duration::from_millis(500);
    config.retries = 1;
    let reg = RegistryClient::new(config).unwrap();
    let mut delete = tokio::spawn(async move {
        reg.delete_version(&Subject::new("orders"), Version::Latest, false)
            .await
    });
    let mut lines = tokio::select! {
        incoming = listener.accept() => tokio::io::BufReader::new(incoming.unwrap().0).lines(),
        result = &mut delete => panic!("expected a DELETE, got {result:?}"),
    };
    let first = tokio::time::timeout(Duration::from_secs(3), lines.next_line())
        .await
        .unwrap();
    assert_eq!(
        first.unwrap().as_deref(),
        Some("DELETE /subjects/orders/versions/latest HTTP/1.1")
    );
    // Leave the connection open after receiving the request. The server
    // could have applied the deletion before the client timed out.
    tokio::select! {
        _ = listener.accept() => panic!("retried DELETE after a timeout"),
        result = delete => assert!(matches!(result.unwrap(), Err(RegistryError::Transport { .. }))),
    }
}

#[tokio::test]
async fn auth_headers_and_failover() {
    let m = serve(vec![route("GET", "/contexts", 200, r#"["."]"#)]).await;
    // First URL refuses connections; the client fails over to the second.
    let mut cfg = RegistryConfig::new(&format!("http://127.0.0.1:1,{}", m.url));
    cfg.auth = RegistryAuth::Bearer {
        token: "t0k".into(),
        logical_cluster: Some("lsrc-1".into()),
        identity_pool: Some("pool-2".into()),
    };
    let reg = RegistryClient::new(cfg).unwrap();
    assert_eq!(reg.contexts().await.unwrap(), ["."]);
    let req = m.recorded.requests.lock().unwrap()[0].to_ascii_lowercase();
    assert!(req.contains("authorization: bearer t0k"), "{req}");
    assert!(req.contains("target-sr-cluster: lsrc-1"), "{req}");
    assert!(req.contains("confluent-identity-pool-id: pool-2"), "{req}");

    let m = serve(vec![route(
        "GET",
        "/contexts",
        401,
        r#"{"error_code":40101,"message":"Unauthorized"}"#,
    )])
    .await;
    let mut cfg = RegistryConfig::new(&m.url);
    cfg.auth = RegistryAuth::Basic {
        username: "u".into(),
        password: "p".into(),
    };
    let err = RegistryClient::new(cfg)
        .unwrap()
        .contexts()
        .await
        .unwrap_err();
    assert!(err.is_auth());
    assert!(
        err.to_string().contains("schema-registry-credentials"),
        "{err}"
    );
    let req = m.recorded.requests.lock().unwrap()[0].to_ascii_lowercase();
    assert!(req.contains("authorization: basic dtpw"), "{req}");
}

/// audit S4: a provider-backed bearer token is asked for on every request, so
/// a refreshed token is used as soon as the source has it.
#[tokio::test]
async fn bearer_source_is_asked_per_request() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let m = serve(vec![route("GET", "/contexts", 200, r#"["."]"#)]).await;
    let n = Arc::new(AtomicUsize::new(0));
    let calls = n.clone();
    let mut cfg = RegistryConfig::new(&m.url);
    cfg.auth = RegistryAuth::BearerSource(kaf_codec::BearerSource::new(move || {
        let i = calls.fetch_add(1, Ordering::SeqCst) + 1;
        Box::pin(async move { Ok(format!("tok-{i}")) })
    }));
    let reg = RegistryClient::new(cfg).unwrap();
    reg.contexts().await.unwrap();
    reg.contexts().await.unwrap();
    let reqs = m.recorded.requests.lock().unwrap().clone();
    assert!(
        reqs[0]
            .to_ascii_lowercase()
            .contains("authorization: bearer tok-1")
    );
    assert!(
        reqs[1]
            .to_ascii_lowercase()
            .contains("authorization: bearer tok-2")
    );

    let mut cfg = RegistryConfig::new(&m.url);
    cfg.auth = RegistryAuth::BearerSource(kaf_codec::BearerSource::new(|| {
        Box::pin(async { Err("provider \"acme\": run `kaf provider login acme`".to_string()) })
    }));
    let err = RegistryClient::new(cfg)
        .unwrap()
        .contexts()
        .await
        .unwrap_err();
    assert!(matches!(err, RegistryError::Token { .. }), "{err:?}");
    assert!(err.to_string().contains("kaf provider login acme"), "{err}");
    assert_eq!(
        m.recorded.requests.lock().unwrap().len(),
        2,
        "no request without a token"
    );
}

/// A registry that accepts connections but never answers must not hang a
/// command: requests time out, retries are announced and the overall deadline
/// ends the operation.
#[tokio::test]
async fn stalled_registry_hits_the_deadline_and_reports_retries() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let held = tokio::spawn(async move {
        let mut conns = Vec::new();
        while let Ok((c, _)) = listener.accept().await {
            conns.push(c); // never answer
        }
    });
    let mut cfg = RegistryConfig::new(&url);
    cfg.timeout = std::time::Duration::from_millis(300);
    cfg.deadline = std::time::Duration::from_millis(1500);
    cfg.retries = 10;
    let notes = std::sync::Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let sink = notes.clone();
    cfg.on_retry = Some(kaf_codec::RetryNotice(std::sync::Arc::new(move |m| {
        sink.lock().unwrap().push(m.to_string());
    })));
    let started = std::time::Instant::now();
    let err = RegistryClient::new(cfg)
        .unwrap()
        .subjects(None, false)
        .await
        .unwrap_err();
    let took = started.elapsed();
    held.abort();
    assert!(took < std::time::Duration::from_secs(4), "{took:?}");
    assert!(
        err.to_string().contains("cannot reach schema registry"),
        "{err}"
    );
    let notes = notes.lock().unwrap();
    assert!(
        !notes.is_empty() && notes[0].contains("retrying"),
        "{notes:?}"
    );
}

#[tokio::test]
async fn unreachable_registry_has_a_helpful_error() {
    let mut cfg = RegistryConfig::new("http://127.0.0.1:1");
    cfg.retries = 0;
    let err = RegistryClient::new(cfg)
        .unwrap()
        .subjects(None, false)
        .await
        .unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("cannot reach schema registry at http://127.0.0.1:1"),
        "{msg}"
    );
    assert!(msg.contains("schema-registry-url"), "{msg}");
}

#[tokio::test]
async fn encrypted_fields_are_marked_and_reported_once() {
    let schema = r#"{"type":"record","name":"U","fields":[{"name":"id","type":"long"},{"name":"ssn","type":"string","confluent:tags":["PII"]}]}"#;
    let body = json!({
        "schema": schema, "schemaType": "AVRO",
        "ruleSet": {"domainRules": [{"name": "enc", "kind": "TRANSFORM", "type": "ENCRYPT", "mode": "WRITEREAD", "tags": ["PII"]}]}
    })
    .to_string();
    let m = serve(vec![
        route("GET", "/schemas/ids/9", 200, &body),
        route(
            "GET",
            "/schemas/ids/9/versions",
            200,
            r#"[{"subject":"u-value","version":1}]"#,
        ),
    ])
    .await;
    let d = Decoder::new(Some(client(&m.url)), DecoderOptions::default()).unwrap();
    // id=1, ssn="QUJD" (ciphertext as written by the Confluent serializer)
    let mut rec = vec![0, 0, 0, 0, 9, 0x02, 0x08];
    rec.extend_from_slice(b"QUJD");
    let none: Vec<(String, Option<Vec<u8>>)> = vec![];
    for _ in 0..3 {
        let got = d.decode("u", &none, &rec, false).await.unwrap().unwrap();
        assert_eq!(got.value, json!({"id": 1, "ssn": "<encrypted>"}));
        assert_eq!(got.schema.unwrap().encrypted, ["ssn"]);
    }
    let w = d.take_warnings();
    assert_eq!(w.len(), 1, "{w:?}");
    assert!(
        w[0].contains("U.ssn") && w[0].contains("does not decrypt"),
        "{w:?}"
    );

    // ENCRYPT_PAYLOAD: the payload is not decodable at all.
    let body = json!({"schema": schema, "ruleSet": {"domainRules": [{"type": "ENCRYPT_PAYLOAD"}]}})
        .to_string();
    let m = serve(vec![route("GET", "/schemas/ids/4", 200, &body)]).await;
    let d = Decoder::new(Some(client(&m.url)), DecoderOptions::default()).unwrap();
    let got = d
        .decode("u", &none, &[0, 0, 0, 0, 4, 0xde, 0xad], false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.value, json!("<encrypted>"));
}

#[tokio::test]
async fn oauth_client_credentials_fetch_cache_and_refresh() {
    use kaf_codec::OAuthConfig;
    // Two tokens: the registry rejects the first one (revoked), accepts the second.
    let idp = serve(vec![Route {
        method: "POST",
        path: "/token".into(),
        responses: VecDeque::from([
            (
                200,
                r#"{"access_token":"tok-1","expires_in":3600,"token_type":"Bearer"}"#.to_string(),
                vec![],
            ),
            (
                200,
                r#"{"access_token":"tok-2","expires_in":3600}"#.to_string(),
                vec![],
            ),
        ]),
    }])
    .await;
    let sr = serve(vec![Route {
        method: "GET",
        path: "/subjects".into(),
        responses: VecDeque::from([
            (200, r#"["a"]"#.to_string(), vec![]),
            (
                401,
                r#"{"error_code":40101,"message":"expired"}"#.to_string(),
                vec![],
            ),
            (200, r#"["b"]"#.to_string(), vec![]),
        ]),
    }])
    .await;
    let mut cfg = RegistryConfig::new(&sr.url);
    cfg.auth = RegistryAuth::OAuth(OAuthConfig {
        token_url: format!("{}/token", idp.url),
        client_id: "cid".into(),
        client_secret: "s e/cret".into(),
        scope: Some("sr:read".into()),
        logical_cluster: Some("lsrc-9".into()),
        identity_pool: Some("pool-3".into()),
    });
    let reg = RegistryClient::new(cfg).unwrap();
    assert_eq!(reg.subjects(None, false).await.unwrap(), ["a"]);
    assert_eq!(reg.subjects(None, false).await.unwrap(), ["b"]);
    let tokens = idp.recorded.requests.lock().unwrap().clone();
    assert_eq!(tokens.len(), 2, "one fetch, one refresh after the 401");
    assert!(
        tokens[0].contains("grant_type=client_credentials"),
        "{}",
        tokens[0]
    );
    assert!(tokens[0].contains("client_id=cid"), "{}", tokens[0]);
    assert!(
        tokens[0].contains("client_secret=s+e%2Fcret"),
        "{}",
        tokens[0]
    );
    assert!(tokens[0].contains("scope=sr%3Aread"), "{}", tokens[0]);
    let reqs: Vec<String> = sr
        .recorded
        .requests
        .lock()
        .unwrap()
        .iter()
        .map(|r| r.to_ascii_lowercase())
        .collect();
    assert_eq!(reqs.len(), 3);
    assert!(reqs[0].contains("authorization: bearer tok-1"));
    assert!(
        reqs[0].contains("target-sr-cluster: lsrc-9")
            && reqs[0].contains("confluent-identity-pool-id: pool-3")
    );
    assert!(reqs[1].contains("authorization: bearer tok-1"));
    assert!(reqs[2].contains("authorization: bearer tok-2"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writer_rechecks_its_destination_after_waiting_for_oauth_refresh() {
    use kaf_codec::registry::NewSchema;
    use kaf_codec::{OAuthConfig, SchemaType, Subject, Version};
    use std::sync::atomic::{AtomicBool, Ordering};

    const REGISTER: &str = "/subjects/orders/versions";
    const CHECK: &str = "/compatibility/subjects/orders/versions/1?verbose=true";
    for (target, deleted) in [(REGISTER, None), (CHECK, Some(1)), (CHECK, Some(2))] {
        let (delete, hold_delete) = response_gate();
        let (refresh, hold_refresh) = response_gate();
        let cached = AtomicBool::new(false);
        let server = serve_with(move |method, path, head, _| {
            let reply = match (method, path) {
                ("POST", "/token") => {
                    let token = if cached.swap(true, Ordering::SeqCst) {
                        hold_refresh();
                        "fresh"
                    } else {
                        "old"
                    };
                    json!({"access_token":token,"expires_in":3600})
                }
                ("DELETE", _) => {
                    hold_delete();
                    deleted.map_or_else(|| json!([1]), |n| json!(n))
                }
                ("POST", REGISTER | CHECK) if head.contains("Bearer old") => {
                    return (401, "{}".into(), vec![]);
                }
                ("POST", CHECK) => json!({"is_compatible":true}),
                ("POST", REGISTER) => json!({"id":7}),
                _ => return (400, "{}".into(), vec![]),
            };
            (200, reply.to_string(), vec![])
        })
        .await;
        let mut cfg = RegistryConfig::new(&server.url);
        cfg.auth = RegistryAuth::OAuth(OAuthConfig {
            token_url: format!("{}/token", server.url),
            client_id: "cid".into(),
            client_secret: "secret".into(),
            scope: None,
            logical_cluster: None,
            identity_pool: None,
        });
        let reg = RegistryClient::new(cfg).unwrap();
        let orders = Subject::new("orders");
        let schema = NewSchema::new(SchemaType::Avro, AVRO);
        // Dispatch DELETE first: while refreshing, the token lock prevents
        // another request from starting. Finish it *during* the token wait.
        let mut deletion = Box::pin(async {
            if let Some(n) = deleted {
                reg.delete_version(&orders, Version::Number(n), false)
                    .await
                    .unwrap();
            } else {
                reg.delete_subject(&orders, false).await.unwrap();
            }
        });
        tokio::select! {
            () = &mut deletion => panic!("DELETE did not wait for release"),
            () = delete.started() => (),
        }
        let (result, ()) = tokio::join!(
            async {
                if target == REGISTER {
                    reg.register(&orders, &schema, false).await.map(|_| ())
                } else {
                    reg.check_compatibility(&orders, Version::Number(1), &schema, false)
                        .await
                        .map(|_| ())
                }
            },
            async {
                refresh.started().await;
                delete.release();
                deletion.await;
                refresh.release();
            }
        );
        assert_eq!(server.recorded.count("POST", "/token"), 2);
        if deleted == Some(2) {
            result.unwrap();
            assert_eq!(server.recorded.count("POST", target), 2);
        } else {
            assert!(matches!(result, Err(RegistryError::WriterConflict(_))));
            assert_eq!(server.recorded.count("POST", target), 1);
        }
    }
}

#[tokio::test]
async fn oauth_token_endpoint_errors_are_actionable() {
    use kaf_codec::OAuthConfig;
    let idp = serve(vec![route(
        "POST",
        "/token",
        401,
        r#"{"error":"invalid_client","error_description":"Rejected secret: nope"}"#,
    )])
    .await;
    let sr = serve(vec![route("GET", "/subjects", 200, "[]")]).await;
    let mut cfg = RegistryConfig::new(&sr.url);
    cfg.auth = RegistryAuth::OAuth(OAuthConfig {
        token_url: format!("{}/token", idp.url),
        client_id: "cid".into(),
        client_secret: "nope".into(),
        scope: None,
        logical_cluster: None,
        identity_pool: None,
    });
    let err = RegistryClient::new(cfg)
        .unwrap()
        .subjects(None, false)
        .await
        .unwrap_err();
    let msg = err.to_string();
    assert!(
        msg.contains("Bad client credentials") && msg.contains("client-secret"),
        "{msg}"
    );
    assert!(!msg.contains("nope"));
    assert!(
        sr.recorded.requests.lock().unwrap().is_empty(),
        "no registry call without a token"
    );
}
