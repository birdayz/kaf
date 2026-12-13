//! Conflicting registry observations must never yield two writers for a wire ID.
use std::sync::Arc;

use kaf_codec::{
    EncodeSchema, Encoder, EncoderOptions, IdPlacement, RegistryClient, RegistryConfig,
    RegistryError, SchemaSelector, wire,
};
use kaf_testkit::registry::{Mock, route, serve, serve_with};
use serde_json::{Value, json};

#[path = "common/response_gate.rs"]
mod response_gate;
use response_gate::response_gate;

const GUID: &str = "6e505ab6-b6f3-6e9d-c1ad-4114614a3806";
const INT: &str = r#""int""#;
const STRING: &str = r#""string""#;
const DENIED: &str = r#"{"error_code":40301,"message":"Forbidden"}"#;

// Like the Confluent 8.4.1 contract fixture, the global GET has no local ID,
// subject or version. Only a subject-version GET returns the numeric ID.
fn global(schema: &str) -> Value {
    json!({"guid":GUID, "schemaType":"AVRO", "schema":schema, "ts":1797097219242_i64, "deleted":false})
}

fn local(name: &str, id: Option<i32>, schema: &str) -> String {
    let mut doc = global(schema);
    doc["subject"] = json!(name);
    doc["version"] = json!(1);
    if let Some(id) = id {
        doc["id"] = json!(id);
    }
    doc.to_string()
}

fn client(server: &Mock) -> Arc<RegistryClient> {
    Arc::new(RegistryClient::new(RegistryConfig::new(&server.url)).unwrap())
}

fn encoder(reg: &Arc<RegistryClient>) -> Encoder {
    Encoder::new(
        reg.clone(),
        EncoderOptions {
            placement: IdPlacement::Header,
            ..Default::default()
        },
    )
}

fn gets(server: &Mock, path: &str) -> usize {
    let request = format!("GET {path} ");
    server
        .recorded
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|r| r.starts_with(&request))
        .count()
}

fn assert_conflict(err: &RegistryError) {
    assert!(
        matches!(err, RegistryError::InvalidResponse { message, .. } if message.contains("conflicting writers")),
        "{err}"
    );
}

fn assert_int(enc: &Encoder, writer: &EncodeSchema, id: Option<i32>, header: &'static str) {
    assert_eq!(writer.info.id, id);
    assert_eq!(writer.info.guid.as_deref(), Some(GUID));
    let frame = enc.encode(writer, &json!(42)).unwrap();
    assert_eq!(frame.bytes, [0x54]);
    let guid = wire::SchemaId::Guid(GUID.parse().unwrap());
    assert_eq!(frame.header, Some((header, wire::header_value(guid))));
}

#[tokio::test]
async fn denied_global_get_still_binds_one_writer_across_ids_subjects_and_contexts() {
    let global_path = format!("/schemas/guids/{GUID}");
    for (key, value, subject, id, path) in [
        ("a@1", "b@1", "b", 8, "/schemas/ids/8"),
        ("id:7", "id:8", "b", 8, "/schemas/ids/8"),
        // The same number in another context is a different local identity.
        (
            "id:7",
            ":.sales:b@1",
            ":.sales:b",
            7,
            "/contexts/.sales/schemas/ids/7",
        ),
    ] {
        for schema in [INT, STRING] {
            let server = serve(vec![
                route("GET", &global_path, 403, DENIED),
                route(
                    "GET",
                    "/subjects/a/versions/1",
                    200,
                    &local("a", Some(7), INT),
                ),
                route("GET", "/schemas/ids/7", 200, &local("a", None, INT)),
                route(
                    "GET",
                    &format!("/subjects/{subject}/versions/1"),
                    200,
                    &local(subject, Some(id), schema),
                ),
                route("GET", path, 200, &local(subject, None, schema)),
            ])
            .await;
            let enc = encoder(&client(&server));
            let key = SchemaSelector::parse(key, None).unwrap();
            let value = SchemaSelector::parse(value, None).unwrap();
            let first = enc.resolve("t", &key, true, None).await.unwrap();
            assert_int(&enc, &first, Some(7), wire::KEY_SCHEMA_ID_HEADER);
            let second = enc.resolve("t", &value, false, None).await;
            if schema == INT {
                assert_int(
                    &enc,
                    &second.unwrap(),
                    Some(id),
                    wire::VALUE_SCHEMA_ID_HEADER,
                );
            } else {
                let err = second.unwrap_err();
                assert_conflict(err.registry().unwrap());
                // Rejecting the alias must not replace the first verified writer.
                let retry = enc.resolve("t", &key, true, None).await.unwrap();
                assert_int(&enc, &retry, Some(7), wire::KEY_SCHEMA_ID_HEADER);
            }
            assert_eq!(gets(&server, "/schemas/ids/7"), 1);
            assert_eq!(gets(&server, path), 1);
            assert!(gets(&server, &global_path) >= 1);
        }
    }
}

#[tokio::test]
async fn a_guid_only_writer_keeps_its_qualified_reference_identity() {
    // The global and local writers have byte-for-byte identical root schemas
    // and references. A relative subject nevertheless identifies two different
    // dependencies when the second selector targets another context.
    let amount = |subject: &str, ty: &str| {
        let schema = json!({"type":"record", "name":"Amount", "fields":[{"name":"n", "type":ty}]});
        route(
            "GET",
            &format!("/subjects/{subject}/versions/1"),
            200,
            &json!({"subject":subject, "id":2, "version":1, "schemaType":"AVRO",
                "schema":schema.to_string()})
            .to_string(),
        )
    };
    for (dependency, missing_default) in [("amount", false), (":.:amount", false), ("amount", true)]
    {
        let mut doc = global(
            r#"{"type":"record","name":"Order","fields":[{"name":"price","type":"Amount"}]}"#,
        );
        doc["references"] = json!([{"name":"Amount", "subject":dependency, "version":1}]);
        let global = route(
            "GET",
            &format!("/schemas/guids/{GUID}"),
            200,
            &doc.to_string(),
        );
        doc["subject"] = json!(":.sales:orders");
        doc["version"] = json!(1);
        let numeric = route(
            "GET",
            "/contexts/.sales/schemas/ids/7",
            200,
            &doc.to_string(),
        );
        doc["id"] = json!(7);
        let server = serve(vec![
            global,
            numeric,
            route(
                "GET",
                "/subjects/:.sales:orders/versions/1",
                200,
                &doc.to_string(),
            ),
            if missing_default {
                route(
                    "GET",
                    "/subjects/amount/versions/1",
                    404,
                    r#"{"error_code":40401,"message":"Subject not found"}"#,
                )
            } else {
                amount("amount", "int")
            },
            amount(":.sales:amount", "string"),
        ])
        .await;
        let enc = encoder(&client(&server));
        let guid = SchemaSelector::Guid(GUID.parse().unwrap());
        let first = enc.resolve("t", &guid, false, None).await;
        let pin = SchemaSelector::parse(":.sales:orders@1", None).unwrap();
        if missing_default {
            // A failed attempt to compile in the wrong context is not
            // evidence that the GUID's relative binding belongs there.
            assert!(
                first
                    .unwrap_err()
                    .registry()
                    .unwrap()
                    .is_subject_not_found()
            );
            let orders = enc.resolve("t", &pin, false, None).await.unwrap();
            let value = json!({"price":{"n":"x"}});
            assert_eq!(enc.encode(&orders, &value).unwrap().bytes, [2, b'x']);
            continue;
        }
        let first = first.unwrap();
        let input = json!({"price":{"n":42}});
        let frame = enc.encode(&first, &input).unwrap();
        assert_eq!(frame.bytes, [0x54]);
        let second = enc.resolve("t", &pin, false, None).await;
        if dependency == "amount" {
            let err = second.unwrap_err();
            assert_conflict(err.registry().unwrap());
        } else {
            assert_eq!(enc.encode(&second.unwrap(), &input).unwrap(), frame);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn racing_guid_only_misses_cannot_overwrite_the_first_writer() {
    for (delayed_text, verify_first) in [(STRING, false), (STRING, true), (INT, false), (INT, true)]
    {
        let (gate, hold) = response_gate();
        let server = serve_with(move |method, path, _, body| {
            assert_eq!((method, body), ("GET", ""));
            assert_eq!(path, format!("/schemas/guids/{GUID}"));
            let schema = if hold() { delayed_text } else { INT };
            (200, global(schema).to_string(), vec![])
        })
        .await;
        let reg = client(&server);
        let enc = encoder(&reg);
        let guid = GUID.parse().unwrap();
        let selector = SchemaSelector::Guid(guid);
        let (late, winner) = tokio::join!(enc.resolve("t", &selector, false, None), async {
            gate.started().await;
            // A plain registry read can win before any encoder sees it. Check
            // both that case and one where the first writer is already in use.
            let first = reg.schema_by_guid(guid).await.unwrap();
            if verify_first {
                let key = enc.resolve("t", &selector, true, None).await.unwrap();
                assert_int(&enc, &key, None, wire::KEY_SCHEMA_ID_HEADER);
            }
            gate.release();
            first
        });
        assert_eq!(winner.schema, INT);
        assert_eq!(winner.id, None);
        if delayed_text == INT {
            assert_int(&enc, &late.unwrap(), None, wire::VALUE_SCHEMA_ID_HEADER);
        } else {
            let err = late.unwrap_err();
            assert_conflict(err.registry().unwrap());
        }
        let cached = reg.schema_by_guid(guid).await.unwrap();
        assert!(Arc::ptr_eq(&winner, &cached));
        let key = enc.resolve("t", &selector, true, None).await.unwrap();
        assert_int(&enc, &key, None, wire::KEY_SCHEMA_ID_HEADER);
        assert_eq!(server.recorded.requests.lock().unwrap().len(), 2);
    }
}

#[tokio::test]
async fn malformed_global_bindings_cannot_poison_a_retry() {
    let path = format!("/schemas/guids/{GUID}");
    let mut bad = global(INT);
    bad["references"] = json!([{"name":"Amount","subject":":.::.other:amount","version":1}]);
    let mut excessive = global(INT);
    excessive["references"] = json!(vec![
        json!({"name":"Amount","subject":"amount","version":1});
        1025
    ]);
    let mut replies = route("GET", &path, 200, &bad.to_string());
    for response in [excessive, global(INT)] {
        replies
            .responses
            .push_back((200, response.to_string(), vec![]));
    }
    let server = serve(vec![replies]).await;
    let reg = client(&server);
    let guid = GUID.parse().unwrap();
    let err = reg.schema_by_guid(guid).await.unwrap_err();
    assert!(
        matches!(err, RegistryError::InvalidResponse { ref message, .. } if message.contains("reference")),
        "{err}"
    );
    assert!(matches!(
        reg.schema_by_guid(guid).await,
        Err(RegistryError::ReferenceLimit)
    ));
    let writer = reg.schema_by_guid(guid).await.unwrap();
    assert!(writer.references.is_empty());
    assert_eq!(gets(&server, &path), 3);
}

#[tokio::test]
async fn a_later_guid_only_get_must_honor_the_writer_certified_during_denial() {
    let path = format!("/schemas/guids/{GUID}");
    let mut replies = route("GET", &path, 403, DENIED);
    for text in [STRING, INT] {
        replies
            .responses
            .push_back((200, global(text).to_string(), vec![]));
    }
    let server = serve(vec![
        replies,
        route("GET", "/schemas/ids/7", 200, &local("a", None, INT)),
    ])
    .await;
    let reg = client(&server);
    let enc = encoder(&reg);
    let key = enc
        .resolve("t", &SchemaSelector::Id(7), true, None)
        .await
        .unwrap();
    assert_int(&enc, &key, Some(7), wire::KEY_SCHEMA_ID_HEADER);
    assert_eq!(gets(&server, &path), 1);
    let guid = GUID.parse().unwrap();
    assert_conflict(&reg.schema_by_guid(guid).await.unwrap_err());
    let corrected = enc
        .resolve("t", &SchemaSelector::Guid(guid), false, None)
        .await
        .unwrap();
    assert_int(&enc, &corrected, None, wire::VALUE_SCHEMA_ID_HEADER);
    assert_eq!(gets(&server, &path), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_reconciliation_failure_does_not_evict_a_corrected_numeric_writer() {
    let (other, delayed_id) = response_gate();
    let (global_reply, delayed_guid) = response_gate();
    let first = std::sync::atomic::AtomicBool::new(true);
    let server = serve_with(move |method, path, _, _| {
        assert_eq!(method, "GET");
        let doc = match path {
            "/subjects/a/versions/1" => json!({"subject":"a","version":1,"id":7,"schema":INT}),
            "/schemas/ids/7" if delayed_id() => json!({"schema":INT}),
            "/schemas/ids/7" if first.swap(false, std::sync::atomic::Ordering::SeqCst) => {
                global(STRING)
            }
            "/schemas/ids/7" => json!({"schema":INT}),
            _ if path == format!("/schemas/guids/{GUID}") && delayed_guid() => global(STRING),
            _ => panic!("unexpected request {path}"),
        };
        (200, doc.to_string(), vec![])
    })
    .await;
    let reg = client(&server);
    let pending = reg.clone();
    let competing = tokio::spawn(async move { pending.schema_by_id(".", 7).await });
    other.started().await;
    let enc = Encoder::new(reg.clone(), EncoderOptions::default());
    let pin = SchemaSelector::parse("a@1", None).unwrap();
    let (rejected, corrected) = tokio::join!(enc.resolve("t", &pin, false, None), async {
        global_reply.started().await;
        other.release();
        assert_conflict(&competing.await.unwrap().unwrap_err());
        let corrected = reg.schema_by_id(".", 7).await.unwrap();
        global_reply.release();
        corrected
    });
    assert!(
        rejected
            .unwrap_err()
            .to_string()
            .contains("conflicting writer schemas")
    );
    assert_eq!(corrected.schema, INT);
    let retry = enc.resolve("t", &pin, false, None).await.unwrap();
    assert_eq!(
        enc.encode(&retry, &json!(42)).unwrap().bytes,
        [0, 0, 0, 0, 7, 84]
    );
    assert!(Arc::ptr_eq(
        &corrected,
        &reg.schema_by_id(".", 7).await.unwrap()
    ));
    assert_eq!(gets(&server, "/schemas/ids/7"), 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_third_numeric_miss_cannot_repopulate_a_disputed_revision() {
    let (stale, hold_stale) = response_gate();
    let (dispute, hold_dispute) = response_gate();
    let server = serve_with(move |method, path, _, body| {
        assert_eq!((method, path, body), ("GET", "/schemas/ids/7", ""));
        // Only the second request contradicts the winner. The stale response
        // matches it exactly, so only the pre-dispute revision can reject it.
        let text = if !hold_stale() && hold_dispute() {
            STRING
        } else {
            INT
        };
        (200, local("a", None, text), vec![])
    })
    .await;
    let reg = client(&server);
    let miss = || {
        let reader = reg.clone();
        tokio::spawn(async move { reader.schema_by_id(".", 7).await })
    };
    let late = miss();
    stale.started().await;
    let other = miss();
    dispute.started().await;
    let winner = reg.schema_by_id(".", 7).await.unwrap();
    assert_eq!(winner.schema, INT);
    dispute.release();
    assert_conflict(&other.await.unwrap().unwrap_err());
    stale.release();
    assert_conflict(&late.await.unwrap().unwrap_err());
    assert_eq!(gets(&server, "/schemas/ids/7"), 3);

    let fresh = reg.schema_by_id(".", 7).await.unwrap();
    assert_eq!(fresh.schema, INT);
    assert_eq!(gets(&server, "/schemas/ids/7"), 4);
    let hit = reg.schema_by_id(".", 7).await.unwrap();
    assert!(Arc::ptr_eq(&fresh, &hit));
    assert_eq!(gets(&server, "/schemas/ids/7"), 4);
}
