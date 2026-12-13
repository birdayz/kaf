//! Conflicting registry observations must never yield two writers for a wire ID.
use std::sync::Arc;

use kaf_codec::{EncodeSchema, Encoder, EncoderOptions, RegistryError, SchemaSelector, wire};
use kaf_testkit::registry::{Mock, route, serve, serve_with};
use serde_json::{Value, json};

#[path = "common/registry.rs"]
mod registry;
use kaf_testkit::registry::response_gate;
use registry::{client, encoder};

const GUID: &str = "6e505ab6-b6f3-6e9d-c1ad-4114614a3806";
const INT: &str = r#""int""#;
const STRING: &str = r#""string""#;
const DENIED: &str = r#"{"error_code":40301,"message":"Forbidden"}"#;

// Like the Confluent 8.4.1 contract fixture, the global GET has no local ID,
// subject or version. Only a subject-version GET returns the numeric ID.
fn global(schema: &str) -> Value {
    json!({"guid":GUID, "schemaType":"AVRO", "schema":schema, "ts":1797097219242_i64, "deleted":false})
}

fn at_subject(mut doc: Value, name: &str, id: Option<i32>) -> Value {
    doc["subject"] = json!(name);
    doc["version"] = json!(1);
    if let Some(id) = id {
        doc["id"] = json!(id);
    }
    doc
}

fn local(name: &str, id: Option<i32>, schema: &str) -> String {
    at_subject(global(schema), name, id).to_string()
}

fn order(dependency: &str) -> Value {
    let mut doc =
        global(r#"{"type":"record","name":"Order","fields":[{"name":"price","type":"Amount"}]}"#);
    doc["references"] = json!([{"name":"Amount", "subject":dependency, "version":1}]);
    doc
}

fn amount(subject: &str, ty: &str) -> Value {
    let schema = json!({"type":"record", "name":"Amount", "fields":[{"name":"n", "type":ty}]});
    json!({"subject":subject, "id":2, "version":1, "schemaType":"AVRO", "schema":schema.to_string()})
}

fn assert_gets(server: &Mock, paths: &[&str]) {
    let requests = server.recorded.requests.lock().unwrap();
    assert_eq!(requests.len(), paths.len(), "{requests:?}");
    for (request, path) in requests.iter().zip(paths) {
        assert!(
            request.starts_with(&format!("GET {path} HTTP/")),
            "{request}"
        );
        assert!(request.ends_with("\r\n\r\n"));
    }
}

fn assert_conflict(err: &RegistryError) {
    assert!(
        matches!(err, RegistryError::InvalidResponse { message, .. } if message.contains("conflicting writers")),
        "{err}"
    );
}

fn assert_guid_conflict(err: &RegistryError) {
    assert_conflict(err);
    assert!(
        matches!(err, RegistryError::InvalidResponse { url, .. }
        if url.ends_with(&format!("/schemas/guids/{GUID}"))),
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

fn assert_order(enc: &Encoder, writer: &EncodeSchema, id: Option<i32>, field: &str) {
    assert_eq!(writer.info.id, id);
    assert_eq!(writer.info.guid.as_deref(), Some(GUID));
    let frame = enc.encode(writer, &json!({(field):{"n":42}})).unwrap();
    assert_eq!(frame.bytes, [0x54]);
    let guid = wire::SchemaId::Guid(GUID.parse().unwrap());
    assert_eq!(
        frame.header,
        Some((wire::VALUE_SCHEMA_ID_HEADER, wire::header_value(guid)))
    );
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
            assert_eq!(server.recorded.count("GET", "/schemas/ids/7"), 1);
            assert_eq!(server.recorded.count("GET", path), 1);
            assert!(server.recorded.count("GET", &global_path) >= 1);
        }
    }
}

#[tokio::test]
async fn a_guid_only_writer_keeps_its_qualified_reference_identity() {
    // The global and local writers have byte-for-byte identical root schemas
    // and references. A relative subject nevertheless identifies two different
    // dependencies when the second selector targets another context.
    let amount_route = |subject: &str, ty: &str| {
        route(
            "GET",
            &format!("/subjects/{subject}/versions/1"),
            200,
            &amount(subject, ty).to_string(),
        )
    };
    for (dependency, missing_default) in [("amount", false), (":.:amount", false), ("amount", true)]
    {
        let mut doc = order(dependency);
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
                amount_route("amount", "int")
            },
            amount_route(":.sales:amount", "string"),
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
    assert_eq!(server.recorded.count("GET", &path), 3);
}

#[tokio::test]
async fn oversized_verifiers_are_not_unavailable_aliases() {
    let version = "/subjects/a/versions/1";
    let id = "/schemas/ids/7";
    let guid = format!("/schemas/guids/{GUID}");
    for (selector, first, verifier) in [("a@1", version, id), ("id:7", id, guid.as_str())] {
        for protected in [false, true] {
            let mut numeric = route("GET", id, 200, &local("a", None, INT));
            let mut alias = route("GET", &guid, 200, &global(INT).to_string());
            // Only the verifier is oversized. Falling back to the first,
            // valid response would otherwise produce a usable codec.
            let (endpoint, mut excessive) = if verifier == id {
                (&mut numeric, at_subject(global(INT), "a", None))
            } else {
                (&mut alias, global(INT))
            };
            excessive["references"] = Value::Array(
                (0..1025)
                    .map(|n| {
                        json!({"name":format!("Amount{n}"), "subject":format!("amount-{n}"), "version":1})
                    })
                    .collect(),
            );
            if protected {
                excessive["ruleSet"] = json!({"encodingRules":[{"type":"ENCRYPT_PAYLOAD",
                    "name":"enc", "kind":"TRANSFORM", "mode":"WRITEREAD"}]});
            }
            endpoint
                .responses
                .push_front((200, excessive.to_string(), vec![]));
            let server = serve(vec![
                route("GET", version, 200, &local("a", Some(7), INT)),
                numeric,
                alias,
            ])
            .await;
            let enc = encoder(&client(&server));
            let selector = SchemaSelector::parse(selector, None).unwrap();
            let err = enc.resolve("t", &selector, false, None).await.unwrap_err();
            assert!(
                matches!(err.registry(), Some(RegistryError::ReferenceLimit)),
                "{err}"
            );
            assert_gets(&server, &[first, verifier]);

            // Corrected replies have no rules, but earlier protection survives.
            let retry = enc.resolve("t", &selector, false, None).await.unwrap();
            assert_int(&enc, &retry, Some(7), wire::VALUE_SCHEMA_ID_HEADER);
            let error = enc
                .encode(&retry, &json!("private-123"))
                .unwrap_err()
                .to_string();
            assert_eq!(error.contains("protected input"), protected, "{error}");
            assert_eq!(error.contains("private-123"), !protected, "{error}");
            assert_gets(&server, &[first, verifier, id, &guid]);
        }
    }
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
    assert_eq!(server.recorded.count("GET", &path), 1);
    let guid = GUID.parse().unwrap();
    assert_conflict(&reg.schema_by_guid(guid).await.unwrap_err());
    let corrected = enc
        .resolve("t", &SchemaSelector::Guid(guid), false, None)
        .await
        .unwrap();
    assert_int(&enc, &corrected, None, wire::VALUE_SCHEMA_ID_HEADER);
    assert_eq!(server.recorded.count("GET", &path), 3);
}

#[tokio::test]
async fn a_late_guid_reply_interprets_relative_imports_in_the_verified_owner() {
    let subject = ":.sales:orders";
    let pin = SchemaSelector::parse(":.sales:orders@1", None).unwrap();
    let version = "/subjects/:.sales:orders/versions/1";
    let id = "/contexts/.sales/schemas/ids/7";
    let dependency = "/subjects/:.sales:amount/versions/1";
    let path = format!("/schemas/guids/{GUID}");
    for (binding, agrees) in [
        ("amount", true),
        (":.sales:amount", true),
        (":.:amount", false),
    ] {
        let mut replies = route("GET", &path, 403, DENIED);
        replies
            .responses
            .push_back((200, order(binding).to_string(), vec![]));
        let version_doc = at_subject(order("amount"), subject, Some(7));
        let numeric = at_subject(order("amount"), subject, None);
        let dep = amount(":.sales:amount", "int");
        let server = serve(vec![
            route("GET", version, 200, &version_doc.to_string()),
            route("GET", id, 200, &numeric.to_string()),
            replies,
            route("GET", dependency, 200, &dep.to_string()),
        ])
        .await;
        let reg = client(&server);
        assert_eq!(reg.context(), ".");
        let enc = encoder(&reg);
        let writer = enc.resolve("t", &pin, false, None).await.unwrap();
        assert_eq!(writer.info.context.as_deref(), Some(".sales"));
        assert_gets(&server, &[version, id, &path, dependency]);

        // The global response carries no subject, so the client's default
        // must not replace the context used for the successful compilation.
        let guid = GUID.parse().unwrap();
        let late = reg.schema_by_guid(guid).await;
        if agrees {
            let cached = late.unwrap();
            assert_eq!(cached.references[0].subject, binding);
            assert!(Arc::ptr_eq(
                &cached,
                &reg.schema_by_guid(guid).await.unwrap()
            ));
        } else {
            assert_guid_conflict(&late.unwrap_err());
        }
        assert_order(&enc, &writer, Some(7), "price");
        assert_gets(&server, &[version, id, &path, dependency, &path]);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_guid_get_can_win_after_denial_but_before_numeric_certification() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let id = "/schemas/ids/7";
    let dependency = "/subjects/amount/versions/1";
    let path = format!("/schemas/guids/{GUID}");
    let mut changed = order("amount");
    changed["schema"] =
        json!(r#"{"type":"record","name":"Order","fields":[{"name":"cost","type":"Amount"}]}"#);
    for (reply, agrees) in [
        (order(":.:amount"), true),
        (order(":.other:amount"), false),
        (changed, false),
    ] {
        let expected = reply.clone();
        let (gate, hold) = response_gate();
        let deny = AtomicBool::new(true);
        let server = serve_with(move |method, target, _, body| {
            assert_eq!((method, body), ("GET", ""));
            let doc = if target == id {
                at_subject(order("amount"), "orders", None)
            } else if target == dependency {
                hold();
                amount("amount", "int")
            } else {
                assert_eq!(target, format!("/schemas/guids/{GUID}"));
                if deny.swap(false, Ordering::SeqCst) {
                    return (403, DENIED.into(), vec![]);
                }
                reply.clone()
            };
            (200, doc.to_string(), vec![])
        })
        .await;
        let reg = client(&server);
        let enc = encoder(&reg);
        let guid = GUID.parse().unwrap();
        let (result, winner) = tokio::join!(
            enc.resolve("t", &SchemaSelector::Id(7), false, None),
            async {
                gate.started().await;
                assert_gets(&server, &[id, &path, dependency]);
                // Publish a plain GET, not a second selector: no codec has
                // certified this GUID when the pending numeric read resumes.
                let first = reg.schema_by_guid(guid).await.unwrap();
                gate.release();
                first
            }
        );
        assert_eq!(winner.schema, expected["schema"]);
        assert_eq!(json!(winner.references), expected["references"]);
        if agrees {
            assert_order(&enc, &result.unwrap(), Some(7), "price");
        } else {
            assert_guid_conflict(result.unwrap_err().registry().unwrap());
        }
        assert!(Arc::ptr_eq(
            &winner,
            &reg.schema_by_guid(guid).await.unwrap()
        ));
        assert_gets(&server, &[id, &path, dependency, &path]);
    }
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
    assert_eq!(server.recorded.count("GET", "/schemas/ids/7"), 3);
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
    assert_eq!(server.recorded.count("GET", "/schemas/ids/7"), 3);

    let fresh = reg.schema_by_id(".", 7).await.unwrap();
    assert_eq!(fresh.schema, INT);
    assert_eq!(server.recorded.count("GET", "/schemas/ids/7"), 4);
    let hit = reg.schema_by_id(".", 7).await.unwrap();
    assert!(Arc::ptr_eq(&fresh, &hit));
    assert_eq!(server.recorded.count("GET", "/schemas/ids/7"), 4);
}

/// A later global GET may spell the certified writer differently: it publishes,
/// is cached once, and leaves the numeric writer's encoding unchanged.
#[tokio::test]
async fn a_late_guid_get_may_spell_the_certified_writer_differently() {
    let path = format!("/schemas/guids/{GUID}");
    for (spelling, agrees) in [(r#"{"type":"int"}"#, true), (STRING, false)] {
        let mut replies = route("GET", &path, 403, DENIED);
        replies
            .responses
            .push_back((200, global(spelling).to_string(), vec![]));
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
        let guid = GUID.parse().unwrap();
        if agrees {
            let cached = reg.schema_by_guid(guid).await.unwrap();
            assert!(Arc::ptr_eq(
                &cached,
                &reg.schema_by_guid(guid).await.unwrap()
            ));
            assert_eq!(server.recorded.count("GET", &path), 2);
        } else {
            assert_conflict(&reg.schema_by_guid(guid).await.unwrap_err());
        }
        // An equivalent late spelling leaves the numeric encoding unchanged.
        if agrees {
            assert_int(&enc, &key, Some(7), wire::KEY_SCHEMA_ID_HEADER);
        }
    }
}

/// The ID and GUID routes spell an imported Avro type differently (short and
/// qualified, in one namespace). Resolved cold in either order, the selectors
/// agree only after compiling both against the pinned import.
#[tokio::test]
async fn direct_id_and_guid_selectors_compare_imported_avro_names_typed() {
    let order = |ty: &str, field: &str| {
        let schema = json!({"type":"record","name":"Order","namespace":"shop",
            "fields":[{"name":field,"type":ty}]});
        let mut doc = global(&schema.to_string());
        doc["references"] = json!([{"name":"shop.Amount","subject":"amount","version":1}]);
        doc
    };
    let amount = json!({"subject":"amount","id":2,"version":1,"schemaType":"AVRO",
        "schema":json!({"type":"record","name":"Amount","namespace":"shop",
            "fields":[{"name":"n","type":"int"}]}).to_string()});
    let guid_path = format!("/schemas/guids/{GUID}");
    for changed in [false, true] {
        for id_first in [true, false] {
            let field = if changed { "cost" } else { "price" };
            let by_guid = order("shop.Amount", field);
            let by_id = order("Amount", "price");
            let server = serve(vec![
                route("GET", &guid_path, 200, &by_guid.to_string()),
                route("GET", "/schemas/ids/7", 200, &by_id.to_string()),
                route(
                    "GET",
                    "/subjects/amount/versions/1",
                    200,
                    &amount.to_string(),
                ),
            ])
            .await;
            let reg = client(&server);
            let enc = encoder(&reg);
            let id = SchemaSelector::Id(7);
            let guid = SchemaSelector::Guid(GUID.parse().unwrap());
            let numeric = enc.resolve("t", &id, false, None);
            let global = enc.resolve("t", &guid, false, None);
            let (numeric, global) = if id_first {
                (numeric.await, global.await)
            } else {
                let global = global.await;
                (numeric.await, global)
            };
            // The GUID-only writer stands on its own, even after an ID dispute.
            assert_order(&enc, &global.unwrap(), None, field);
            if changed {
                let err = numeric.unwrap_err();
                assert!(
                    err.to_string().contains("conflicting writer schemas"),
                    "id_first={id_first}: {err}"
                );
            } else {
                assert_order(&enc, &numeric.unwrap(), Some(7), "price");
            }
        }
    }
}
