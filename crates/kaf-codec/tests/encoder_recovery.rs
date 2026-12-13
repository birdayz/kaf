//! Registry fault injection: distinguish a disputed numeric writer from
//! other selector failures, and retain protection across retries and replay.
use std::sync::Arc;

use kaf_codec::registry::{NewSchema, Reference};
use kaf_codec::{
    CodecError, EncodeSchema, Encoder, EncoderOptions, RegistryClient, RegistryConfig,
    SchemaSelector, SchemaType,
};
use kaf_testkit::registry::{Mock, Response, route, serve, serve_with};
use serde_json::{Value, json};

use kaf_testkit::registry::response_gate;

const REGISTER: &str = "/subjects/orders-value/versions";
const ID: &str = "/schemas/ids/7";
const GUID: &str = "01010101-0101-0101-0101-010101010101";
const GLOBAL: &str = "/schemas/guids/01010101-0101-0101-0101-010101010101";
const INT: &str = r#""int""#;
const STRING: &str = r#""string""#;
const CUSTOMER: &str = r#"{"type":"object","properties":{"ssn":{"type":"string","minLength":16}}}"#;

fn rules() -> Value {
    json!({"domainRules":[{"name":"protect","kind":"TRANSFORM","type":"ENCRYPT",
        "mode":"WRITEREAD","tags":["PII"]}]})
}

fn ok(reply: Value) -> Response {
    (200, reply.to_string(), vec![])
}

fn encoder(server: &Mock) -> Encoder {
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    Encoder::new(
        Arc::new(reg),
        EncoderOptions {
            validate: true,
            ..Default::default()
        },
    )
}

fn numeric_reads(server: &Mock) -> usize {
    server
        .recorded
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|s| s.starts_with("GET /schemas/ids/7 "))
        .count()
}

async fn register(enc: &Encoder, file: &NewSchema) -> Result<EncodeSchema, CodecError> {
    enc.from_file("orders", file, None, true, false, None).await
}

async fn by_id(enc: &Encoder) -> EncodeSchema {
    enc.resolve("orders", &SchemaSelector::Id(7), false, None)
        .await
        .unwrap()
}

fn check_input(enc: &Encoder, cached: &EncodeSchema, protected: bool) {
    let error = enc
        .encode(cached, &json!({"ssn":"private-123"}))
        .unwrap_err()
        .to_string();
    assert_eq!(error.contains("protected input"), protected, "{error}");
    assert_eq!(error.contains("private-123"), !protected, "{error}");
}

#[tokio::test]
async fn disputed_id_only_registration_requires_a_fresh_numeric_writer() {
    for fault in ["text", "references", "invalid text", "field number"] {
        let (file, request, wrong, bytes) = if fault == "references" {
            let mut file = NewSchema::new(SchemaType::Json, r#"{"$ref":"amount.json"}"#);
            file.references.push(Reference {
                name: "amount.json".into(),
                subject: "amount".into(),
                version: 1,
            });
            let request = json!({"schemaType":"JSON", "schema":file.schema,
                "references":[{"name":"amount.json","subject":"amount","version":1}]});
            let mut wrong = request.clone();
            wrong["references"][0]["version"] = json!(2);
            (file, request, wrong, &b"\0\0\0\0\x0742"[..])
        } else if fault == "field number" {
            let text = r#"syntax="proto3"; message Order { int32 amount = 1; }"#;
            let file = NewSchema::new(SchemaType::Protobuf, text);
            let request = json!({"schemaType":"PROTOBUF","schema":text});
            let wrong = json!({"schemaType":"PROTOBUF","schema":text.replace("= 1", "= 2")});
            (file, request, wrong, &b"\0\0\0\0\x07\0\x08\x2a"[..])
        } else {
            let file = NewSchema::new(SchemaType::Avro, INT);
            let text = if fault == "text" { STRING } else { "{" };
            (
                file,
                json!({"schema":INT}),
                json!({"schema":text}),
                &b"\0\0\0\0\x07\x54"[..],
            )
        };
        let row = if fault == "field number" {
            json!({"amount":42})
        } else {
            json!(42)
        };
        for (direct, partial) in [(true, false), (false, false), (true, true), (false, true)] {
            // Some providers omit just one of the two fields.
            let mut receipt = json!({"id":7});
            let mut disputed = wrong.clone();
            if partial {
                // Only this rejected reply supplies protection. The corrected
                // writer must retain it even when the numeric GET is evicted.
                disputed["ruleSet"] = rules();
                if fault == "references" {
                    receipt["schemaType"] = json!("JSON");
                    receipt["schema"] = json!(file.schema);
                } else {
                    receipt["references"] = json!([]);
                }
            }
            let mut numeric = route("GET", ID, 200, &request.to_string());
            numeric.responses.push_front(ok(disputed));
            let amount = json!({"subject":"amount","id":8,"version":1,"schemaType":"JSON",
                "schema":r#"{"type":"integer"}"#});
            let server = serve(vec![
                route(
                    "GET",
                    "/subjects/amount/versions/1",
                    200,
                    &amount.to_string(),
                ),
                route("POST", REGISTER, 200, &receipt.to_string()),
                numeric,
            ])
            .await;
            let enc = encoder(&server);
            let error = register(&enc, &file).await.unwrap_err();
            if fault == "invalid text" {
                assert!(matches!(error, CodecError::Schema { .. }), "{error}");
            } else {
                assert!(
                    error.to_string().contains("conflicting writer schemas"),
                    "{error}"
                );
            }
            assert_eq!(numeric_reads(&server), 1);
            let retry = if direct {
                by_id(&enc).await
            } else {
                register(&enc, &file).await.unwrap()
            };
            assert_eq!(
                numeric_reads(&server),
                2,
                "{fault}, direct: {direct}, partial: {partial}"
            );
            assert_eq!(enc.encode(&retry, &row).unwrap().bytes, bytes);
            let error = enc
                .encode(&retry, &json!("private-123"))
                .unwrap_err()
                .to_string();
            assert_eq!(error.contains("protected input"), partial, "{error}");
            if partial {
                assert!(!error.contains("private-123"), "{error}");
            }
            assert_eq!(enc.encode(&by_id(&enc).await, &row).unwrap().bytes, bytes);
            assert_eq!(numeric_reads(&server), 2);
            let requests = server.recorded.requests.lock().unwrap();
            let posts: Vec<_> = requests.iter().filter(|s| s.starts_with("POST ")).collect();
            assert_eq!(posts.len(), if direct { 1 } else { 2 });
            for post in posts {
                assert!(post.starts_with(&format!("POST {REGISTER} ")));
                let body = post.split_once("\r\n\r\n").unwrap().1;
                assert_eq!(serde_json::from_str::<Value>(body).unwrap(), request);
            }
            assert!(
                !requests
                    .iter()
                    .any(|s| s.starts_with("GET /subjects/amount/versions/2 "))
            );
        }
    }
}

#[tokio::test]
async fn metadata_disagreement_cannot_hide_a_distinct_numeric_writer() {
    let receipt = json!({"id":7,"metadata":{"properties":{"owner":"orders"}},"ruleSet":rules()});
    let file = NewSchema::new(SchemaType::Avro, INT);
    // Both numeric replies disagree with the POST on metadata. Only the
    // string is also an incompatible writer; the other is a normalization.
    for (text, reads) in [(STRING, 2), (r#"{"type":"int"}"#, 1)] {
        let local = json!({"schema":text,"metadata":{}});
        let mut numeric = route("GET", ID, 200, &local.to_string());
        numeric.responses.push_back(ok(json!({"schema":INT})));
        let server = serve(vec![
            route("POST", REGISTER, 200, &receipt.to_string()),
            numeric,
        ])
        .await;
        let enc = encoder(&server);
        let err = register(&enc, &file).await.unwrap_err();
        assert!(
            err.to_string().contains("conflicting protection metadata"),
            "{err}"
        );
        let retry = by_id(&enc).await;
        assert_eq!(numeric_reads(&server), reads);
        assert_eq!(
            enc.encode(&retry, &json!(42)).unwrap().bytes,
            b"\0\0\0\0\x07\x54"
        );
    }
}

#[tokio::test]
async fn a_normalized_numeric_reply_is_reusable_after_id_only_registration() {
    let normalized = json!({"schema":r#"{"type":"int"}"#});
    let server = serve(vec![
        route("POST", REGISTER, 200, r#"{"id":7}"#),
        route("GET", ID, 200, &normalized.to_string()),
    ])
    .await;
    let enc = encoder(&server);
    let file = NewSchema::new(SchemaType::Avro, INT);
    let registered = register(&enc, &file).await.unwrap();
    let direct = by_id(&enc).await;
    for writer in [registered, direct] {
        assert_eq!(
            enc.encode(&writer, &json!(42)).unwrap().bytes,
            b"\0\0\0\0\x07\x54"
        );
    }
    assert_eq!(numeric_reads(&server), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_file_rejection_cannot_evict_a_new_numeric_revision() {
    let (gate, hold) = response_gate();
    let first = std::sync::atomic::AtomicBool::new(true);
    let server = serve_with(move |method, path, _, _| match (method, path) {
        ("POST", REGISTER) => ok(json!({"id":7,"guid":GUID})),
        ("GET", ID) => {
            let old = first.swap(false, std::sync::atomic::Ordering::SeqCst);
            ok(json!({"schema": if old {STRING} else {INT}}))
        }
        ("GET", GLOBAL) => {
            hold();
            (
                403,
                r#"{"error_code":40301,"message":"denied"}"#.into(),
                vec![],
            )
        }
        ("GET", "/subjects/other/versions/1") => {
            ok(json!({"subject":"other","id":7,"version":1,"schema":INT}))
        }
        _ => (400, "{}".into(), vec![]),
    })
    .await;
    let enc = encoder(&server);
    let file = NewSchema::new(SchemaType::Avro, INT);
    let (late, corrected) = tokio::join!(register(&enc, &file), async {
        gate.started().await;
        // A second selector rejects the same string writer and recovers
        // before the file's global lookup comes back.
        let other = SchemaSelector::parse("other@1", None).unwrap();
        let err = enc
            .resolve("orders", &other, false, None)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("conflicting writer schemas"),
            "{err}"
        );
        let fresh = by_id(&enc).await;
        assert_eq!(numeric_reads(&server), 2);
        gate.release();
        fresh
    });
    let error = late.unwrap_err();
    assert!(
        error.to_string().contains("conflicting writer schemas"),
        "{error}"
    );
    for writer in [corrected, by_id(&enc).await] {
        assert_eq!(
            enc.encode(&writer, &json!(42)).unwrap().bytes,
            b"\0\0\0\0\x07\x54"
        );
    }
    assert_eq!(numeric_reads(&server), 2);
}

#[tokio::test]
async fn replay_also_observes_rules_known_only_to_the_replay_client() {
    let mut reply = json!({"schemaType":"JSON","schema":CUSTOMER});
    let mut numeric = route("GET", ID, 200, &reply.to_string());
    reply["ruleSet"] = rules();
    numeric.responses.push_back(ok(reply));
    let server = serve(vec![numeric]).await;
    let original = encoder(&server);
    let replay = encoder(&server);
    let cached = by_id(&original).await;
    check_input(&replay, &cached, false);
    replay.registry().schema_by_id(".", 7).await.unwrap();
    check_input(&replay, &cached, true);
    check_input(&original, &cached, false);
    assert_eq!(
        replay.encode(&cached, &json!({})).unwrap().bytes,
        b"\0\0\0\0\x07{}"
    );
    assert_eq!(numeric_reads(&server), 2);
}

#[tokio::test]
async fn protection_metadata_alone_cannot_evict_a_valid_numeric_codec() {
    for guid in [false, true] {
        let mut local = json!({"schemaType":"JSON","schema":CUSTOMER,"metadata":{}});
        let mut protected = json!({"id":7,"schemaType":"JSON","schema":CUSTOMER,
            "metadata":{"tags":{"$.ssn":["PII"]}},"ruleSet":rules()});
        let (second, endpoint) = if guid {
            local["guid"] = json!(GUID);
            protected["guid"] = json!(GUID);
            let mut global = route("GET", GLOBAL, 200, &protected.to_string());
            global.responses.push_front((
                403,
                r#"{"error_code":40301,"message":"denied"}"#.into(),
                vec![],
            ));
            (format!("guid:{GUID}"), global)
        } else {
            protected["version"] = json!(1);
            protected["subject"] = json!("customers");
            (
                "customers@1".to_owned(),
                route(
                    "GET",
                    "/subjects/customers/versions/1",
                    200,
                    &protected.to_string(),
                ),
            )
        };
        let server = serve(vec![route("GET", ID, 200, &local.to_string()), endpoint]).await;
        let enc = encoder(&server);
        let cached = by_id(&enc).await;
        check_input(&enc, &cached, false);
        let prior = enc.registry().schema_by_id(".", 7).await.unwrap();
        let selector = SchemaSelector::parse(&second, None).unwrap();
        let err = enc
            .resolve("orders", &selector, false, None)
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("conflicting protection metadata"),
            "{second}: {err}"
        );
        check_input(&enc, &cached, true);
        assert_eq!(
            enc.encode(&cached, &json!({})).unwrap().bytes,
            b"\0\0\0\0\x07{}"
        );
        let retained = enc.registry().schema_by_id(".", 7).await.unwrap();
        assert!(Arc::ptr_eq(&prior, &retained));
        assert_eq!(numeric_reads(&server), 1);
    }
}

#[tokio::test]
async fn same_guid_with_different_text_requires_a_fresh_numeric_get() {
    let global = json!({"id":7,"guid":GUID,"schema":INT});
    let mut numeric = route(
        "GET",
        ID,
        200,
        &json!({"guid":GUID,"schema":STRING}).to_string(),
    );
    numeric
        .responses
        .push_back(ok(json!({"guid":GUID,"schema":INT})));
    let server = serve(vec![
        route("GET", GLOBAL, 200, &global.to_string()),
        numeric,
    ])
    .await;
    let enc = encoder(&server);
    // Raw inspection caches a number, not a verified global writer.
    let wrong = enc.registry().schema_by_id(".", 7).await.unwrap();
    assert_eq!(wrong.schema, STRING);
    let guid = SchemaSelector::parse(&format!("guid:{GUID}"), None).unwrap();
    let err = enc.resolve("orders", &guid, false, None).await.unwrap_err();
    assert!(
        err.to_string().contains("conflicting writer schemas"),
        "{err}"
    );
    assert_eq!(numeric_reads(&server), 1);
    let corrected = enc.resolve("orders", &guid, false, None).await.unwrap();
    assert_eq!(corrected.info.guid.as_deref(), Some(GUID));
    assert_eq!(
        enc.encode(&corrected, &json!(42)).unwrap().bytes,
        b"\0\0\0\0\x07\x54"
    );
    assert_eq!(numeric_reads(&server), 2);
}

/// The public lookup and register never report an ID that another reply has
/// disputed (only the file encoder, which reads the ID afresh, may use it
/// provisionally); a fresh read of the ID lifts the dispute.
#[tokio::test]
async fn public_lookup_and_register_do_not_report_a_disputed_id_until_it_is_read_afresh() {
    use kaf_codec::Subject;
    const GUID_B: &str = "02020202-0202-0202-0202-020202020202";
    let miss = || {
        (
            404,
            json!({"error_code":40403,"message":"no schema"}).to_string(),
            vec![],
        )
    };
    let server = serve_with(move |method, path, _, _| match (method, path) {
        ("GET", ID) => ok(json!({"schema":INT,"guid":GUID})),
        ("POST", "/subjects/t" | "/subjects/u") => miss(),
        ("POST", "/subjects/t/versions") => ok(json!({"id":7,"guid":GUID_B})),
        ("POST", "/subjects/u/versions") => ok(json!({"id":7})),
        ("POST", "/subjects/e") => ok(json!({"subject":"e","version":2,"id":7,"schema":INT})),
        _ => (400, "{}".into(), vec![]),
    })
    .await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let schema = NewSchema::new(SchemaType::Avro, INT);
    let (t, u, e) = (Subject::new("t"), Subject::new("u"), Subject::new("e"));
    reg.inspect_id_with_fallback(".", 7).await.unwrap();
    // Control: undisputed, an existing schema is reported.
    assert_eq!(reg.lookup(&e, &schema, false).await.unwrap().id, 7);
    // Another subject reports the ID under a different GUID: refused, and the ID is disputed.
    assert!(reg.register(&t, &schema, false).await.is_err());
    for error in [
        reg.lookup(&e, &schema, false).await.unwrap_err(),
        reg.register(&u, &schema, false).await.unwrap_err(),
    ] {
        let text = error.to_string();
        assert!(
            text.contains("conflicting writers") && text.contains("schema ID 7"),
            "{text}"
        );
    }
    // Fresh read: the registry agrees with the first reply again.
    reg.inspect_id_with_fallback(".", 7).await.unwrap();
    assert_eq!(reg.lookup(&e, &schema, false).await.unwrap().id, 7);
    assert_eq!(reg.register(&u, &schema, false).await.unwrap().id, 7);
}
