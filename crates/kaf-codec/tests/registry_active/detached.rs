//! A caller can drop its writer plan before the registry identifies the
//! numbered slot. The issued request must still fence conflicting evidence.
use super::*;
use kaf_testkit::registry::{Mock, Response, ResponseGate};
use std::time::Duration;

fn ok(reply: Value) -> Response {
    (200, reply.to_string(), vec![])
}

async fn gated(
    respond: impl Fn(&str, &str) -> Response + Send + Sync + 'static,
) -> (Mock, ResponseGate) {
    let (gate, hold) = response_gate();
    let server = serve_with(move |method, path, _, _| match (method, path) {
        ("GET", "/schemas/ids/55") => ok(json!({"schema":"\"int\""})),
        ("GET", "/schemas/ids/55/versions") => ok(json!([{"subject":"marker-value","version":1}])),
        _ => {
            if method == "POST" && path == REGISTER {
                hold();
            }
            respond(method, path)
        }
    })
    .await;
    (server, gate)
}

async fn cancel_and_complete(reg: &Arc<RegistryClient>, gate: ResponseGate, schema: &NewSchema) {
    cancel_for(reg, gate, &Subject::new("orders"), schema).await;
}

async fn cancel_for(
    reg: &Arc<RegistryClient>,
    gate: ResponseGate,
    subject: &Subject,
    schema: &NewSchema,
) {
    cancel(reg, &gate, subject, schema).await;
    complete(reg, gate).await;
}

async fn cancel(reg: &RegistryClient, gate: &ResponseGate, subject: &Subject, schema: &NewSchema) {
    tokio::select! {
        result = reg.register(subject, schema, false) => panic!("expected a held POST: {result:?}"),
        () = gate.started() => (),
    }
}

async fn complete(reg: &Arc<RegistryClient>, gate: ResponseGate) {
    // Cache an unrelated owner *after* the immediate cancellation fence.
    // Its retirement signals completion of the detached attempt, not just
    // the server writing a response to the socket.
    let decoder = Decoder::new(Some(reg.clone()), DecoderOptions::default()).unwrap();
    let frame = [0, 0, 0, 0, 55, 2];
    decoder.prepare::<&str, &[u8]>(&[], &frame, false).await;
    let owner = || {
        decoder
            .decode_prepared::<&str, &[u8]>("marker", &[], &frame, false)
            .unwrap()
            .unwrap()
            .schema
            .unwrap()
            .subject
    };
    assert_eq!(owner().as_deref(), Some("marker-value"));
    gate.release();
    tokio::time::timeout(Duration::from_secs(5), async {
        while owner().is_some() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("detached registration did not finish");
}

async fn delete_during_registration(
    receipt: Value,
    live_guid: Option<&str>,
    whole_subject: bool,
) -> (Mock, Arc<RegistryClient>, ResponseGate) {
    let mut writer = order();
    if let Some(guid) = live_guid {
        writer["guid"] = json!(guid);
    }
    let (server, gate) = gated(move |method, path| match (method, path) {
        ("POST", REGISTER) => ok(receipt.clone()),
        ("DELETE", NUMBERED) => ok(json!(3)),
        ("DELETE", LOOKUP) => ok(json!([3])),
        ("GET", NUMBERED) => ok(writer.clone()),
        ("GET", "/schemas/ids/7") => ok(json!({"schemaType":"JSON", "schema":"{}", "guid":B})),
        ("GET", "/schemas/ids/9") => {
            let parent = importing("orders", 3);
            ok(json!({"schemaType":"JSON", "schema":parent.schema, "references":parent.references}))
        }
        _ => (403, "{}".into(), vec![]),
    })
    .await;
    let reg = client(&server.url);
    let subject = Subject::new("orders");
    let schema = NewSchema::new(SchemaType::Json, "{}");
    cancel(&reg, &gate, &subject, &schema).await;
    if whole_subject {
        reg.delete_subject(&subject, false).await.unwrap();
    } else {
        reg.delete_version(&subject, PIN, false).await.unwrap();
    }
    (server, reg, gate)
}

/// An old receipt for another ID cannot remove the refill's GUID. Nor can
/// one for the same ID add its GUID to a refill that never disclosed one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_detached_receipt_cannot_evict_or_enrich_a_replacement_version() {
    for whole_subject in [false, true] {
        for (receipt, live_guid) in [
            (json!({"id":7, "version":3, "guid":A}), None),
            (json!({"id":8, "version":3}), Some(A)),
        ] {
            let case = format!("whole_subject={whole_subject}, receipt={receipt}");
            let (server, reg, gate) =
                delete_during_registration(receipt, live_guid, whole_subject).await;
            // Pin the replacement as an import without certifying ID 7.
            let enc = Encoder::new(reg.clone(), EncoderOptions::default());
            let held = enc
                .resolve("t", &SchemaSelector::Id(9), false, None)
                .await
                .unwrap();
            let row = json!({"value":42});
            let frame = enc.encode(&held, &row).unwrap();
            assert_eq!(server.recorded.count("GET", "/schemas/ids/7"), 0);
            complete(&reg, gate).await;

            assert_eq!(enc.encode(&held, &row).unwrap(), frame, "{case}");
            let id = reg.schema_by_id(".", 7).await;
            if live_guid.is_some() {
                assert!(
                    matches!(&id, Err(RegistryError::WriterConflict(name)) if name == "schema GUID"),
                    "{case}: {id:?}"
                );
            } else {
                assert_eq!(id.unwrap().guid.as_deref(), Some(B));
                assert_eq!(enc.encode(&held, &row).unwrap(), frame, "{case}");
            }
            assert_eq!(server.recorded.count("GET", NUMBERED), 1);
            assert_eq!(server.recorded.count("GET", "/schemas/ids/7"), 1);
        }
    }
}

/// The slot is newer than the registration. Its numeric ID still has to
/// answer the receipt's contradictory GUID and retain its protection rule.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_detached_receipt_still_disputes_and_protects_the_disclosed_id() {
    let receipt = json!({
        "id":7, "version":3, "guid":A,
        "ruleSet":{"domainRules":[{"name":"private", "type":"ENCRYPT_PAYLOAD"}]}
    });
    let (server, reg, gate) = delete_during_registration(receipt, Some(B), false).await;
    let subject = Subject::new("orders");
    let replacement = reg.version(&subject, PIN, false).await.unwrap();
    let dec = Decoder::new(Some(reg.clone()), DecoderOptions::default()).unwrap();
    let frame = b"\0\0\0\0\x07{}";
    dec.prepare::<&str, &[u8]>(&[], frame, false).await;
    let decode = || {
        dec.decode_prepared::<&str, &[u8]>("orders", &[], frame, false)
            .unwrap()
            .unwrap()
            .value
    };
    assert_eq!(decode(), json!({}));
    complete(&reg, gate).await;

    assert_eq!(decode(), ENCRYPTED);
    reg.schema_by_id(".", 7).await.unwrap();
    assert_eq!(server.recorded.count("GET", "/schemas/ids/7"), 2);
    assert!(Arc::ptr_eq(
        &replacement,
        &reg.version(&subject, PIN, false).await.unwrap()
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn only_an_explicit_detached_guid_can_restore_a_withdrawn_claim() {
    for disclosed in [false, true] {
        let (server, gate) = gated(move |method, path| match (method, path) {
            ("GET", NUMBERED) => {
                let mut writer = order();
                writer["guid"] = json!(A);
                ok(writer)
            }
            ("GET", "/schemas/ids/7") => ok(json!({"schemaType":"JSON", "schema":"{}", "guid":B})),
            ("POST", REGISTER) => {
                let mut receipt = json!({"id":7, "version":3});
                if disclosed {
                    receipt["guid"] = json!(A);
                }
                ok(receipt)
            }
            _ => (403, "{}".into(), vec![]),
        })
        .await;
        let reg = client(&server.url);
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let selector = SchemaSelector::parse("orders@3", None).unwrap();
        let err = enc
            .resolve("orders", &selector, false, None)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("mismatched schema GUIDs"), "{err}");

        cancel_and_complete(&reg, gate, &NewSchema::new(SchemaType::Json, "{}")).await;
        let result = reg.schema_by_id(".", 7).await;
        if disclosed {
            assert!(
                matches!(&result, Err(RegistryError::WriterConflict(name)) if name == "schema GUID"),
                "{result:?}"
            );
        } else {
            assert_eq!(result.unwrap().guid.as_deref(), Some(B));
        }
        assert_eq!(server.recorded.count("GET", NUMBERED), 1);
        assert_eq!(server.recorded.count("GET", "/schemas/ids/7"), 2);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_receipt_revokes_only_the_contradicted_writer() {
    const ID: &str = "/schemas/ids/7";
    let references = |subject| json!([{"name":"leaf.json", "subject":subject, "version":1}]);
    for (reply, stale_version, stale_id) in [
        (json!({"version":3,"id":8}), true, false),
        (json!({"version":3,"id":7,"schema":"false"}), true, true),
        (json!({"version":3,"id":7,"schemaType":"AVRO"}), true, true),
        (json!({"version":3,"id":7,"guid":B}), true, true),
        (json!({"version":3,"id":7,"guid":"invalid"}), true, false),
        (json!({"version":3,"id":7,"deleted":true}), true, false),
        (
            json!({"version":3,"id":7,"references":references(":.other:leaf")}),
            true,
            true,
        ),
        (
            json!({"version":3,"id":7,"references":references(":.:leaf")}),
            false,
            false,
        ),
        (json!({"version":3,"id":7,"guid":A}), false, false),
        (json!({"version":4,"id":8}), false, false),
    ] {
        let late = reply.clone();
        let (server, gate) = gated(move |method, path| match (method, path) {
            ("GET", NUMBERED) => {
                let mut writer = order();
                writer["guid"] = json!(A);
                writer["references"] = references("leaf");
                ok(writer)
            }
            ("GET", ID | "/contexts/.other/schemas/ids/7") => {
                ok(json!({"schemaType":"JSON", "schema":"{}", "guid":A, "references":references(":.:leaf")}))
            }
            ("GET", "/subjects/leaf/versions/1") => ok(json!({
                "subject":"leaf", "version":1, "id":12, "schemaType":"JSON", "schema":"{}"
            })),
            ("POST", REGISTER) => ok(late.clone()),
            _ => (403, "{}".into(), vec![]),
        })
        .await;
        let reg = client(&server.url);
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let version = enc
            .resolve(
                "orders",
                &SchemaSelector::parse("orders@3", None).unwrap(),
                false,
                None,
            )
            .await
            .unwrap();
        let numeric = enc
            .resolve("orders", &SchemaSelector::Id(7), false, None)
            .await
            .unwrap();
        let other = reg.schema_by_id(".other", 7).await.unwrap();
        let row = json!({"value":42});
        let bytes = enc.encode(&version, &row).unwrap().bytes;
        assert_eq!(enc.encode(&numeric, &row).unwrap().bytes, bytes);
        let mut submitted = NewSchema::new(SchemaType::Json, "{}");
        submitted.references = importing("leaf", 1).references;
        cancel_and_complete(&reg, gate, &submitted).await;
        assert_eq!(
            enc.encode(&version, &row).is_err(),
            stale_version,
            "{reply}"
        );
        assert_eq!(enc.encode(&numeric, &row).is_err(), stale_id, "{reply}");
        // A corrected GET can refill the old writer but never revive a pin.
        assert_eq!(
            reg.version(&Subject::new("orders"), PIN, false)
                .await
                .unwrap()
                .id,
            7
        );
        reg.schema_by_id(".", 7).await.unwrap();
        assert!(Arc::ptr_eq(
            &other,
            &reg.schema_by_id(".other", 7).await.unwrap()
        ));
        assert_eq!(
            server.recorded.count("GET", NUMBERED),
            1 + usize::from(stale_version),
            "{reply}"
        );
        assert_eq!(
            server.recorded.count("GET", ID),
            1 + usize::from(stale_id),
            "{reply}"
        );
        assert_eq!(server.recorded.count("POST", REGISTER), 1);
        assert_eq!(
            enc.encode(&version, &row).is_err(),
            stale_version,
            "{reply}"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_disclosed_writer_can_dispute_an_id_even_when_the_id_endpoint_is_denied() {
    for (schema, stale, cancel) in [
        ("{}", false, true),
        ("{}", false, false),
        ("{ }", false, true),
        ("{ }", false, false),
        ("false", true, true),
        ("false", true, false),
    ] {
        let (server, gate) = gated(move |method, path| match (method, path) {
            ("GET", NUMBERED) => ok(order()),
            ("POST", REGISTER) => ok(json!({
                "id":7, "version":4, "schemaType":"JSON", "schema":schema, "references":[],
            })),
            _ => (403, "{}".into(), vec![]),
        })
        .await;
        let reg = client(&server.url);
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let writer = enc
            .resolve(
                "orders",
                &SchemaSelector::parse("orders@3", None).unwrap(),
                false,
                None,
            )
            .await
            .unwrap();
        let row = json!({});
        enc.encode(&writer, &row).unwrap();
        let submitted = NewSchema::new(SchemaType::Json, schema);
        if cancel {
            cancel_and_complete(&reg, gate, &submitted).await;
        } else {
            gate.release();
            let receipt = reg
                .register(&Subject::new("orders"), &submitted, false)
                .await;
            if stale {
                assert!(receipt.unwrap_err().is_writer_error());
            } else {
                assert_eq!(receipt.unwrap().version, Some(4));
            }
        }
        assert_eq!(
            enc.encode(&writer, &row).is_err(),
            stale,
            "schema={schema} cancel={cancel}"
        );
        assert_eq!(server.recorded.count("POST", REGISTER), 1);
        assert_eq!(server.recorded.count("GET", "/schemas/ids/7"), 1);
    }
}

#[tokio::test]
async fn a_deleted_document_retires_only_the_identified_active_slot() {
    const INCLUSIVE: &str = "/subjects/orders/versions/3?deleted=true";
    const SIBLING: &str = "/subjects/orders/versions/2";
    for (path, foreign) in [
        (INCLUSIVE, false),
        (NUMBERED, false),
        (LOOKUP, false),
        (REGISTER, false),
        (INCLUSIVE, true),
        (REGISTER, true),
    ] {
        let mut deleted = order();
        deleted["deleted"] = json!(true);
        if foreign {
            deleted["subject"] = json!("other");
        }
        let server = serve_with(move |method, route, _, _| match (method, route) {
            ("GET", LATEST) => ok(order()),
            ("GET", SIBLING) => ok(json!({"subject":"orders", "version":2, "id":6, "schemaType":"JSON", "schema":"{}"})),
            ("GET", "/schemas/ids/7" | "/schemas/ids/6") => ok(json!({"schemaType":"JSON", "schema":"{}"})),
            (_, r) if r == path => ok(deleted.clone()),
            _ => (400, "{}".into(), vec![]),
        }).await;
        let reg = client(&server.url);
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let resolve = async |selector| {
            enc.resolve(
                "orders",
                &SchemaSelector::parse(selector, None).unwrap(),
                false,
                None,
            )
            .await
            .unwrap()
        };
        let held = resolve("orders").await;
        let sibling = resolve("orders@2").await;
        let numeric = enc
            .resolve("orders", &SchemaSelector::Id(7), false, None)
            .await
            .unwrap();
        let row = json!({});
        let frame = enc.encode(&held, &row).unwrap();
        let second = enc.encode(&sibling, &row).unwrap();
        let subject = Subject::new("orders");
        let schema = NewSchema::new(SchemaType::Json, "{}");
        match path {
            REGISTER => {
                reg.register(&subject, &schema, false).await.unwrap_err();
            }
            LOOKUP => {
                reg.lookup(&subject, &schema, false).await.unwrap_err();
            }
            INCLUSIVE if !foreign => {
                assert!(reg.version(&subject, PIN, true).await.unwrap().deleted)
            }
            _ => {
                reg.version(&subject, PIN, path == INCLUSIVE)
                    .await
                    .unwrap_err();
            }
        }
        assert_eq!(
            enc.encode(&held, &row).is_ok(),
            foreign,
            "{path}, foreign={foreign}"
        );
        assert_eq!(enc.encode(&numeric, &row).unwrap(), frame);
        assert_eq!(enc.encode(&sibling, &row).unwrap(), second);
        assert_eq!(server.recorded.count("GET", LATEST), 1);
        assert_eq!(
            server.recorded.count(
                if matches!(path, LOOKUP | REGISTER) {
                    "POST"
                } else {
                    "GET"
                },
                path
            ),
            1
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_old_deleted_document_cannot_retire_a_newer_publication() {
    for registration in [false, true] {
        let (gate, hold) = response_gate();
        let server = serve_with(move |method, path, _, _| match (method, path) {
            ("GET", LATEST) => ok(order()),
            ("GET", "/schemas/ids/7") => ok(json!({"schemaType":"JSON", "schema":"{}"})),
            ("GET", "/subjects/orders/versions/3?deleted=true") | ("POST", REGISTER) => {
                hold();
                let mut deleted = order();
                deleted["deleted"] = json!(true);
                ok(deleted)
            }
            _ => (400, "{}".into(), vec![]),
        })
        .await;
        let reg = client(&server.url);
        let subject = Subject::new("orders");
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let delayed = async {
            if registration {
                reg.register(&subject, &NewSchema::new(SchemaType::Json, "{}"), false)
                    .await
                    .unwrap_err();
            } else {
                assert!(reg.version(&subject, PIN, true).await.unwrap().deleted);
            }
        };
        let ((), fresh) = tokio::join!(delayed, async {
            gate.started().await;
            let writer = enc
                .resolve(
                    "orders",
                    &SchemaSelector::parse("orders", None).unwrap(),
                    false,
                    None,
                )
                .await
                .unwrap();
            gate.release();
            writer
        });
        assert_eq!(enc.encode(&fresh, &json!({})).unwrap().bytes[4], 7);
    }
}

fn importing(name: &str, version: i32) -> NewSchema {
    let file = format!("{name}.json");
    let mut schema = NewSchema::new(SchemaType::Json, json!({"$ref":file}).to_string());
    schema.references.push(Reference {
        name: file,
        subject: name.into(),
        version,
    });
    schema
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_late_dependency_receipt_fences_a_pending_parent_retry() {
    const PARENT: &str = "/subjects/parent/versions";
    for (warm, reply, stale) in [
        (false, json!({"version":3,"id":7}), true),
        (false, json!({"version":4,"id":8}), false),
        (true, json!({"version":3,"id":7,"guid":A}), true),
        (true, json!({"version":3,"id":7}), false),
    ] {
        let (first, hold) = response_gate();
        let late = reply.clone();
        let (server, gate) = gated(move |method, path| match (method, path) {
            ("GET", NUMBERED) => ok(order()),
            ("POST", PARENT) if hold() => {
                (429, "{}".into(), vec![("Retry-After".into(), "0".into())])
            }
            ("POST", PARENT) => ok(json!({"id":9,"version":1})),
            ("POST", REGISTER) => ok(late.clone()),
            ("DELETE", "/subjects/leaf/versions/1") => ok(json!(1)),
            _ => (400, "{}".into(), vec![]),
        })
        .await;
        let reg = client(&server.url);
        let dep = if warm {
            reg.version(&Subject::new("orders"), PIN, false)
                .await
                .unwrap();
            NewSchema::new(SchemaType::Json, "{}")
        } else {
            importing("leaf", 1)
        };
        let parent = reg.clone();
        let task = tokio::spawn(async move {
            parent
                .register(&Subject::new("parent"), &importing("orders", 3), false)
                .await
        });
        first.started().await;
        cancel_and_complete(&reg, gate, &dep).await;
        reg.delete_version(&Subject::new("leaf"), Version::Number(1), false)
            .await
            .unwrap();
        first.release();
        let result = task.await.unwrap();
        if stale {
            assert!(
                result.unwrap_err().is_writer_error(),
                "warm={warm}: {reply}"
            );
        } else {
            assert_eq!(result.unwrap().id, 9);
        }
        assert_eq!(
            server.recorded.count("POST", PARENT),
            if stale { 1 } else { 2 }
        );
        assert_eq!(server.recorded.count("POST", REGISTER), 1);
        assert_eq!(server.recorded.count("GET", NUMBERED), usize::from(warm));
    }
}

/// The first POST is held, the same writer is read again (which refreshes
/// its publication without contradicting anything), the 429 sends a second
/// POST and only that retry reports the version deleted. The retry must act
/// on the refreshed publication, not on the one the first attempt saw.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_deleted_receipt_on_a_retry_retires_the_writer_refreshed_in_between() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    for (receipt, retired) in [
        (json!({"version":3,"id":7,"deleted":true}), true),
        (json!({"version":4,"id":8,"deleted":true}), false),
        (json!({"version":3,"id":7}), false),
    ] {
        let posts = AtomicUsize::new(0);
        let late = receipt.clone();
        let (server, gate) = gated(move |method, path| match (method, path) {
            ("GET", NUMBERED | LATEST) => ok(order()),
            ("GET", "/schemas/ids/7") => ok(json!({"schemaType":"JSON", "schema":"{}"})),
            ("POST", REGISTER) if posts.fetch_add(1, Ordering::SeqCst) == 0 => {
                (429, "{}".into(), vec![("Retry-After".into(), "0".into())])
            }
            ("POST", REGISTER) => ok(late.clone()),
            _ => (403, "{}".into(), vec![]),
        })
        .await;
        let reg = client(&server.url);
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let subject = Subject::new("orders");
        let held = enc
            .resolve(
                "orders",
                &SchemaSelector::parse("orders@3", None).unwrap(),
                false,
                None,
            )
            .await
            .unwrap();
        let row = json!({});
        enc.encode(&held, &row).unwrap();
        let submitted = NewSchema::new(SchemaType::Json, "{}");
        let (result, ()) = tokio::join!(reg.register(&subject, &submitted, false), async {
            gate.started().await;
            let latest = reg.version(&subject, Version::Latest, false).await.unwrap();
            assert_eq!((latest.version, latest.id), (3, 7));
            gate.release();
        });
        // A deleted receipt always fails, but only version 3 retires this writer.
        if receipt["deleted"] == true {
            assert!(
                matches!(result, Err(RegistryError::WriterConflict(_))),
                "{receipt}"
            );
        } else {
            assert_eq!(result.unwrap().version, Some(3));
        }
        assert_eq!(enc.encode(&held, &row).is_err(), retired, "{receipt}");
        assert_eq!(server.recorded.count("POST", REGISTER), 2, "{receipt}");
        assert_eq!(server.recorded.count("GET", LATEST), 1, "{receipt}");
    }
}

/// A late receipt that spells the writer differently from the cached one,
/// in a way the abandoned request cannot check, only expires the old numeric
/// proof. It is not a dispute: a new subject selector certifies the writer
/// again while the ID endpoint stays denied. Identical text is the control.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unverifiable_late_spelling_expires_the_old_proof_without_a_dispute() {
    let proto = |text: &str| format!("syntax = \"proto3\"; {text}");
    let cases = [
        (
            SchemaType::Avro,
            r#""string""#.to_string(),
            r#"{"type":"string"}"#.to_string(),
            json!("x"),
        ),
        (
            SchemaType::Protobuf,
            "syntax=\"proto3\"; message M { string a = 1; }".to_string(),
            proto("message M { string a = 1; }"),
            json!({"a":"x"}),
        ),
    ];
    for (kind, cached, spelled, row) in cases {
        for (late, expired) in [(spelled.clone(), true), (cached.clone(), false)] {
            let (text, reply) = (cached.clone(), late.clone());
            let (server, gate) = gated(move |method, path| match (method, path) {
                ("GET", NUMBERED) => ok(json!({
                    "subject":"orders", "version":3, "id":7,
                    "schemaType":kind.as_str(), "schema":text,
                })),
                // Another subject holding the same ID and writer.
                ("GET", "/subjects/other/versions/1") => ok(json!({
                    "subject":"other", "version":1, "id":7,
                    "schemaType":kind.as_str(), "schema":text,
                })),
                ("POST", REGISTER) => ok(json!({
                    "id":7, "version":3, "schemaType":kind.as_str(), "schema":reply,
                })),
                _ => (403, "{}".into(), vec![]),
            })
            .await;
            let reg = client(&server.url);
            let enc = Encoder::new(reg.clone(), EncoderOptions::default());
            let selector = SchemaSelector::parse("orders@3", None).unwrap();
            let old = enc.resolve("orders", &selector, false, None).await.unwrap();
            let frame = enc.encode(&old, &row).unwrap();
            let other_selector = SchemaSelector::parse("other@1", None).unwrap();
            let other = enc
                .resolve("orders", &other_selector, false, None)
                .await
                .unwrap();
            assert_eq!(enc.encode(&other, &row).unwrap(), frame);
            cancel_and_complete(&reg, gate, &NewSchema::new(kind, &late)).await;
            let case = format!("{kind:?}, expired: {expired}");
            // The numeric proof of the ID expires for every holder of it, not
            // only for the subject version that was being registered.
            assert_eq!(enc.encode(&old, &row).is_err(), expired, "{case}");
            assert_eq!(enc.encode(&other, &row).is_err(), expired, "{case}");
            if expired {
                // Never revived, and not a sticky dispute either.
                assert!(enc.encode(&old, &row).is_err(), "{case}");
                assert!(enc.encode(&other, &row).is_err(), "{case}");
                let fresh = enc.resolve("orders", &selector, false, None).await.unwrap();
                assert_eq!(enc.encode(&fresh, &row).unwrap(), frame, "{case}");
                let again = enc
                    .resolve("orders", &other_selector, false, None)
                    .await
                    .unwrap();
                assert_eq!(enc.encode(&again, &row).unwrap(), frame, "{case}");
            }
            assert_eq!(
                server.recorded.count("GET", NUMBERED),
                1 + usize::from(expired),
                "{case}"
            );
            // Only the numeric proof expired: the cached version is read once.
            assert_eq!(
                server.recorded.count("GET", "/subjects/other/versions/1"),
                1,
                "{case}"
            );
            assert_eq!(server.recorded.count("POST", REGISTER), 1, "{case}");
        }
    }
}

/// A file registered with only an ID (and no readable ID endpoint) proves its
/// writer only through the typed file it was registered from. A POST on a
/// different subject can contradict that file even if it omits references or
/// finishes after cancellation. That expires the encoder, but doesn't make
/// the ID a permanent dispute. Equivalent spellings keep the encoder usable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_file_only_proof_compares_later_disclosures_with_its_typed_writer() {
    const OTHER: &str = "/subjects/other/versions";
    // A reply that agrees with the second request can still contradict the
    // first file. Exercise that independently of a request/reply mismatch.
    for (submitted, disclosed, references, contradicts) in [
        ("{}", "{}", true, false),
        ("{}", "{ }", true, false),
        ("{}", "{ }", false, false),
        ("false", "false", true, true),
        ("false", "false", false, true),
        ("{}", "false", true, true),
        ("{}", "false", false, true),
    ] {
        for cancel in [false, true] {
            let (gate, hold) = response_gate();
            let server = serve_with(move |method, path, _, _| match (method, path) {
                ("GET", "/schemas/ids/55") => ok(json!({"schema":"\"int\""})),
                ("GET", "/schemas/ids/55/versions") => {
                    ok(json!([{"subject":"marker-value","version":1}]))
                }
                ("POST", OTHER) => {
                    if cancel {
                        hold();
                    }
                    let mut receipt = json!({
                        "id":7, "version":1, "schemaType":"JSON", "schema":disclosed,
                    });
                    if references {
                        receipt["references"] = json!([]);
                    }
                    ok(receipt)
                }
                ("POST", REGISTER) => ok(json!({"id":7})),
                _ => (403, "{}".into(), vec![]),
            })
            .await;
            let reg = client(&server.url);
            let enc = Encoder::new(reg.clone(), EncoderOptions::default());
            let file = NewSchema::new(SchemaType::Json, "{}");
            let register = || {
                enc.from_file(
                    "orders",
                    &file,
                    Some(Subject::new("orders")),
                    true,
                    false,
                    None,
                )
            };
            let held = register().await.unwrap();
            let row = json!({});
            let frame = enc.encode(&held, &row).unwrap();
            let case =
                format!("{submitted} -> {disclosed}, references {references}, cancel {cancel}");
            let other = Subject::new("other");
            let second = NewSchema::new(SchemaType::Json, submitted);
            if cancel {
                cancel_for(&reg, gate, &other, &second).await;
            } else {
                let receipt = reg.register(&other, &second, false).await;
                if contradicts {
                    assert!(receipt.unwrap_err().is_writer_error(), "{case}");
                } else {
                    assert_eq!(receipt.unwrap().id, 7, "{case}");
                }
            }
            if contradicts {
                assert!(enc.encode(&held, &row).is_err(), "{case}");
            } else {
                assert_eq!(enc.encode(&held, &row).unwrap(), frame, "{case}");
            }
            let fresh = register().await.unwrap();
            assert_eq!(enc.encode(&fresh, &row).unwrap(), frame, "{case}");
            assert_eq!(server.recorded.count("POST", REGISTER), 2, "{case}");
            assert_eq!(server.recorded.count("POST", OTHER), 1, "{case}");
        }
    }
}
