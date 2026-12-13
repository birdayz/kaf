//! Contradictory replies across registry endpoints. Hold the verification
//! request, not the initial lookup, to change a specific pin before publication.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use kaf_codec::registry::{NewSchema, Reference};
use kaf_codec::{
    AvroJson, CodecError, DecodeAs, Decoder, DecoderOptions, EncodeSchema, Encoder, EncoderOptions,
    RegistryClient, RegistryError, SchemaSelector, SchemaType, Subject, Version,
};
use kaf_testkit::registry::{Mock, Response, Route, route, serve, serve_with};
use serde_json::{Value, json};

use kaf_testkit::registry::response_gate;

#[path = "common/registry.rs"]
mod registry;
use registry::client;

const A: &str = "01010101-0101-0101-0101-010101010101";
const B: &str = "02020202-0202-0202-0202-020202020202";
const LOOKUP: &str = "/subjects/orders";
const REGISTER: &str = "/subjects/orders/versions";
const NUMBERED: &str = "/subjects/orders/versions/1";
const LATEST: &str = "/subjects/orders/versions/latest";
const ID: &str = "/schemas/ids/7";
const GLOBAL: &str = "/schemas/guids/01010101-0101-0101-0101-010101010101";
const PIN: Version = Version::Number(1);
const INT: &str = r#""int""#;
const STRING: &str = r#""string""#;

fn reads(server: &Mock, path: &str) -> usize {
    server.recorded.count("GET", path)
}

fn ok(reply: Value) -> Response {
    (200, reply.to_string(), vec![])
}

fn denied() -> Response {
    (
        403,
        r#"{"error_code":40301,"message":"denied"}"#.into(),
        vec![],
    )
}

fn order(text: &str) -> Value {
    json!({"subject":"orders","version":1,"id":7,"schema":text})
}

fn dependency(name: &str, subject: &str) -> Reference {
    Reference {
        name: name.into(),
        subject: subject.into(),
        version: 1,
    }
}

async fn select(enc: &Encoder, source: &str, file: &NewSchema) -> Result<EncodeSchema, CodecError> {
    match source {
        "lookup" | "register" => {
            enc.from_file(
                "orders",
                file,
                Some(Subject::new("orders")),
                source == "register",
                false,
                None,
            )
            .await
        }
        selector => {
            enc.resolve(
                "orders",
                &SchemaSelector::parse(selector, None).unwrap(),
                false,
                None,
            )
            .await
        }
    }
}

fn assert_stale<T>(result: Result<T, CodecError>, path: &str, case: &str) {
    let Err(error) = result else {
        panic!("{case} accepted a stale writer for {path}");
    };
    assert!(
        matches!(error.registry(), Some(RegistryError::InvalidResponse { url, message })
        if url.ends_with(path) && message.contains("conflicting writers")),
        "{case}, {path}: {error}"
    );
}

async fn dispute(reg: &RegistryClient, subject: &Subject) {
    let err = reg
        .version(subject, Version::Latest, false)
        .await
        .unwrap_err();
    assert!(
        matches!(err, RegistryError::InvalidResponse { ref message, .. }
        if message.contains("conflicting writers")),
        "{err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replaced_dependencies_invalidate_pending_encoders() {
    let mut file = NewSchema::new(
        SchemaType::Avro,
        r#"{"type":"record","name":"Order","fields":[
        {"name":"price","type":"Price"},{"name":"paid","type":"Paid"}]}"#,
    );
    file.references = vec![dependency("Price", "price"), dependency("Paid", "paid")];
    const PRICE: &str = "/subjects/price/versions/1";
    const PAID: &str = "/subjects/paid/versions/1";
    let guid = format!("guid:{A}");
    // Files compile before their POST and ID checks. Pause both inside that
    // compilation and afterwards. A GUID-only writer has no numeric read.
    for (source, pause) in [
        ("id:7", PAID),
        (guid.as_str(), PAID),
        ("orders@1", PAID),
        ("lookup", PAID),
        ("lookup", ID),
        ("register", ID),
    ] {
        let (gate, hold) = response_gate();
        let first = AtomicBool::new(true);
        let schema = file.clone();
        let server = serve_with(move |method, path, _, _| {
            if method == "GET" && path == pause {
                hold();
            }
            let reply = match (method, path) {
                ("GET", ID | GLOBAL) => json!({"schema":schema.schema,"references":schema.references}),
                ("GET", NUMBERED) | ("POST", LOOKUP) => {
                    let mut reply = order(&schema.schema);
                    reply["references"] = json!(schema.references);
                    reply
                }
                ("POST", REGISTER) => json!({"id":7,"version":1}),
                ("GET", PRICE | "/subjects/price/versions/latest") => {
                    let ty = if path == PRICE && first.swap(false, Ordering::SeqCst) { "int" } else { "string" };
                    let price = json!({"type":"record","name":"Price","fields":[{"name":"amount","type":ty}]});
                    json!({"subject":"price","version":1,"id":8,"schema":price.to_string()})
                }
                ("GET", PAID) => json!({"subject":"paid","version":1,"id":9,
                    "schema":r#"{"type":"record","name":"Paid","fields":[{"name":"yes","type":"boolean"}]}"#}),
                _ => return (400, "{}".into(), vec![]),
            };
            ok(reply)
        }).await;
        let reg = client(&server);
        let by_guid = source == guid;
        let enc = if by_guid {
            registry::encoder(&reg)
        } else {
            Encoder::new(reg.clone(), EncoderOptions::default())
        };
        let (late, ()) = tokio::join!(select(&enc, source, &file), async {
            gate.started().await;
            assert_eq!(reads(&server, PRICE), 1);
            let price = Subject::new("price");
            dispute(&reg, &price).await;
            let replacement = reg.version(&price, Version::Latest, false).await.unwrap();
            assert_eq!((replacement.id, replacement.version), (8, 1));
            assert!(replacement.schema.contains("string"));
            gate.release();
        });
        assert_stale(late, PRICE, &format!("{source} at {pause}"));
        let retry = select(&enc, source, &file).await.unwrap();
        let row = json!({"price":{"amount":"ok"},"paid":{"yes":true}});
        let encoded = enc.encode(&retry, &row).unwrap();
        if by_guid {
            assert_eq!(encoded.header.unwrap().1, [1; 17]);
            assert_eq!(encoded.bytes, b"\x04ok\x01");
        } else {
            assert_eq!(encoded.bytes, b"\0\0\0\0\x07\x04ok\x01");
        }
        assert_eq!(reads(&server, PRICE), 2);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_id_refills_and_detached_generations_cannot_certify_a_pending_writer() {
    for source in ["orders@1", "lookup", "register"] {
        for change in ["refill", "delete subject", "delete version"] {
            let (gate, hold) = response_gate();
            let first = AtomicBool::new(true);
            let server = serve_with(move |method, path, _, _| match (method, path) {
                ("GET", NUMBERED) => ok(order(if first.swap(false, Ordering::SeqCst) {
                    INT
                } else {
                    STRING
                })),
                ("POST", LOOKUP) => ok(order(INT)),
                ("POST", REGISTER) => ok(json!({"id":7,"version":1})),
                ("GET", LATEST) => ok(order(STRING)),
                ("GET", ID) => {
                    hold();
                    denied()
                }
                ("DELETE", LOOKUP) => ok(json!([1])),
                ("DELETE", NUMBERED) => ok(json!(1)),
                _ => (400, "{}".into(), vec![]),
            })
            .await;
            let reg = client(&server);
            let subject = Subject::new("orders");
            // File POSTs agree with a cached GET. Both file and subject
            // selectors now hold the same GUID-less version during the 403.
            assert_eq!(reg.version(&subject, PIN, false).await.unwrap().schema, INT);
            let enc = Encoder::new(reg.clone(), EncoderOptions::default());
            let file = NewSchema::new(SchemaType::Avro, INT);
            let (late, ()) = tokio::join!(select(&enc, source, &file), async {
                gate.started().await;
                match change {
                    "refill" => dispute(&reg, &subject).await,
                    "delete subject" => {
                        assert_eq!(reg.delete_subject(&subject, false).await.unwrap(), [1])
                    }
                    _ => assert_eq!(reg.delete_version(&subject, PIN, false).await.unwrap(), 1),
                }
                let replacement = reg.version(&subject, Version::Latest, false).await.unwrap();
                assert_eq!((replacement.id, replacement.version), (7, 1));
                assert!(replacement.guid.is_none());
                assert_eq!(replacement.schema, STRING);
                gate.release();
            });
            assert_stale(late, NUMBERED, &format!("{source} after {change}"));
            let retry = select(&enc, "orders@1", &file).await.unwrap();
            assert_eq!(
                enc.encode(&retry, &json!("ok")).unwrap().bytes,
                b"\0\0\0\0\x07\x04ok"
            );
            assert_eq!(reads(&server, NUMBERED), 2);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_disputed_pin_must_still_exist_after_global_verification() {
    let (gate, hold) = response_gate();
    let server = serve_with(move |method, path, _, _| match (method, path) {
        ("GET", NUMBERED) => {
            let mut pin = order(INT);
            pin["guid"] = json!(A);
            ok(pin)
        }
        ("GET", ID) => ok(json!({"schema":INT,"guid":A})),
        ("GET", GLOBAL) => {
            hold();
            ok(json!({"schema":INT,"guid":A}))
        }
        ("GET", LATEST) => ok(order(STRING)),
        _ => (400, "{}".into(), vec![]),
    })
    .await;
    let reg = client(&server);
    let subject = Subject::new("orders");
    let enc = Encoder::new(reg.clone(), EncoderOptions::default());
    let selector = SchemaSelector::parse("orders@1", None).unwrap();
    let (late, ()) = tokio::join!(enc.resolve("orders", &selector, false, None), async {
        gate.started().await;
        dispute(&reg, &subject).await;
        gate.release();
    });
    assert_stale(late, NUMBERED, "global verification");
    let retry = reg.version(&subject, PIN, false).await.unwrap();
    assert_eq!(retry.schema, INT);
    assert_eq!(retry.guid.as_deref(), Some(A));
    assert_eq!(reads(&server, NUMBERED), 2);
}

const ADDRESS: &str = "/subjects/address/versions/1";
const NORMALIZED: &str = r#"{"type":"record","name":"Order","namespace":"shop",
    "fields":[{"name":"ship","type":"shop.Address"}]}"#;

fn submission() -> NewSchema {
    let mut schema = NewSchema::new(
        SchemaType::Avro,
        r#"{"type":"record","name":"shop.Order","fields":[{"name":"ship","type":"shop.Address"}]}"#,
    );
    schema
        .references
        .push(dependency("shop.Address", "address"));
    schema
}

fn normalized() -> Value {
    let mut reply = order(NORMALIZED);
    reply["references"] = json!(submission().references);
    reply
}

fn address() -> Value {
    json!({"subject":"address","id":8,"version":1,
        "schema":r#"{"type":"record","name":"shop.Address","fields":[{"name":"city","type":"string"}]}"#})
}

#[tokio::test]
async fn corrected_reads_cannot_revive_a_disputed_resolved_encoder() {
    for path in [NUMBERED, ADDRESS, ID] {
        let local = json!({"schema":NORMALIZED,"references":submission().references});
        let mut numeric = route("GET", ID, 200, &local.to_string());
        if path == ID {
            // No cached numeric GET to hide the later contradiction. The
            // subject is initially sufficient to encode with this ID.
            numeric.responses.push_front(ok(json!({"schema":STRING})));
            numeric.responses.push_front(denied());
        }
        let server = serve(vec![
            numeric,
            route("GET", NUMBERED, 200, &normalized().to_string()),
            route("GET", ADDRESS, 200, &address().to_string()),
            route("GET", LATEST, 200, &order(STRING).to_string()),
            route(
                "GET",
                "/subjects/address/versions/latest",
                200,
                &json!({"subject":"address","version":1,"id":8,"schema":STRING}).to_string(),
            ),
        ])
        .await;
        let reg = client(&server);
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let selector = SchemaSelector::parse("orders@1", None).unwrap();
        let row = json!({"ship":{"city":"LA"}});
        let resolved = enc.resolve("orders", &selector, false, None).await.unwrap();
        let bytes = enc.encode(&resolved, &row).unwrap().bytes;
        assert_eq!(bytes, b"\0\0\0\0\x07\x04LA");
        match path {
            NUMBERED => dispute(&reg, &Subject::new("orders")).await,
            ADDRESS => dispute(&reg, &Subject::new("address")).await,
            _ => assert_stale(
                reg.schema_by_id(".", 7).await.map_err(CodecError::from),
                ID,
                "numeric GET",
            ),
        }
        assert_stale(enc.encode(&resolved, &row), path, "before refill");
        // A fresh resolution proves the original writer again, but a
        // retained codec (as in replay) cannot borrow that new proof.
        let fresh = enc.resolve("orders", &selector, false, None).await.unwrap();
        assert_eq!(enc.encode(&fresh, &row).unwrap().bytes, bytes);
        assert_stale(
            enc.encode_json(&resolved, row.to_string().as_bytes(), AvroJson::Plain),
            path,
            "after refill",
        );
        assert_eq!(reads(&server, path), if path == ID { 3 } else { 2 });
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn normalizing_lookup_rechecks_the_pin_after_its_child_read() {
    for conflict in [false, true] {
        let (gate, hold) = response_gate();
        let server = serve_with(move |method, path, _, body| match (method, path) {
            ("POST", "/subjects/orders?normalize=true") => {
                let expected = submission();
                if serde_json::from_str::<Value>(body).unwrap()
                    != json!({
                        "schema":expected.schema, "references":expected.references
                    })
                {
                    return (400, "{}".into(), vec![]);
                }
                ok(normalized())
            }
            ("GET", ADDRESS) => {
                hold();
                ok(address())
            }
            ("GET", NUMBERED) => {
                let mut reply = normalized();
                if conflict {
                    reply["schema"] = json!(NORMALIZED.replace("ship", "bill"));
                }
                ok(reply)
            }
            _ => (400, "{}".into(), vec![]),
        })
        .await;
        let reg = client(&server);
        let subject = Subject::new("orders");
        let file = submission();
        let (late, intervening) = tokio::join!(reg.lookup(&subject, &file, true), async {
            gate.started().await;
            let pin = reg.version(&subject, PIN, false).await.unwrap();
            gate.release();
            pin
        });
        if conflict {
            assert!(
                matches!(late, Err(RegistryError::WriterConflict(ref name)) if name == "orders@1"),
                "{late:?}"
            );
            assert!(intervening.schema.contains("bill"));
        } else {
            assert_eq!(late.unwrap().schema, NORMALIZED);
        }
        assert!(Arc::ptr_eq(
            &intervening,
            &reg.version(&subject, PIN, false).await.unwrap()
        ));
        assert_eq!(reads(&server, NUMBERED), 1);
    }
}

#[tokio::test]
async fn first_numbered_get_must_match_an_unreturned_registration_writer() {
    let file = NewSchema::new(
        SchemaType::Avro,
        r#"{"type":"record","name":"Order","fields":[{"name":"amount","type":"int"}]}"#,
    );
    let wrong = order(&file.schema.replace("int", "string"));
    let mut versions = route("GET", NUMBERED, 200, &wrong.to_string());
    versions.responses.push_back(ok(order(&file.schema)));
    let server = serve(vec![
        route("POST", REGISTER, 200, r#"{"id":7,"version":1}"#),
        versions,
    ])
    .await;
    let reg = client(&server);
    let subject = Subject::new("orders");
    reg.register(&subject, &file, false).await.unwrap();
    // No encoder or numeric lookup can independently reject the mismatch.
    let err = reg.version(&subject, PIN, false).await.unwrap_err();
    assert!(
        matches!(err, RegistryError::WriterConflict(ref name) if name == "orders@1"),
        "{err}"
    );
    let corrected = reg.version(&subject, PIN, false).await.unwrap();
    assert_eq!(corrected.schema, file.schema);
    assert!(Arc::ptr_eq(
        &corrected,
        &reg.version(&subject, PIN, false).await.unwrap()
    ));
    assert_eq!(reads(&server, NUMBERED), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn normalizing_version_get_must_recheck_a_concurrent_registration_guid() {
    let (gate, hold) = response_gate();
    let first_post = AtomicBool::new(true);
    let first_get = AtomicBool::new(true);
    let server = serve_with(move |method, path, _, _| match (method, path) {
        ("POST", REGISTER) => {
            let mut receipt = json!({"id":7,"version":1});
            if !first_post.swap(false, Ordering::SeqCst) {
                receipt["guid"] = json!(B);
            }
            ok(receipt)
        }
        ("GET", NUMBERED) => {
            let mut reply = normalized();
            reply["guid"] = json!(if first_get.swap(false, Ordering::SeqCst) {
                A
            } else {
                B
            });
            ok(reply)
        }
        ("GET", ADDRESS) => {
            hold();
            ok(address())
        }
        _ => (400, "{}".into(), vec![]),
    })
    .await;
    let reg = client(&server);
    let subject = Subject::new("orders");
    let file = submission();
    assert_eq!(
        reg.register(&subject, &file, false).await.unwrap().guid,
        None
    );
    let (late, ()) = tokio::join!(reg.version(&subject, PIN, false), async {
        gate.started().await;
        let second = reg.register(&subject, &file, false).await.unwrap();
        assert_eq!(second.guid.as_deref(), Some(B));
        gate.release();
    });
    assert!(
        matches!(late, Err(RegistryError::WriterConflict(ref name)) if name == "orders@1"),
        "{late:?}"
    );
    let corrected = reg.version(&subject, PIN, false).await.unwrap();
    assert_eq!(corrected.guid.as_deref(), Some(B));
    assert_eq!(corrected.schema, NORMALIZED);
    assert!(Arc::ptr_eq(
        &corrected,
        &reg.version(&subject, PIN, false).await.unwrap()
    ));
    assert_eq!(reads(&server, NUMBERED), 2);
}

#[tokio::test]
async fn delete_results_distinguish_rejection_from_an_absent_or_deleted_target() {
    const SECOND: &str = "/subjects/orders/versions/2";
    const LONG: &str = r#""long""#;
    // Number of pins that must be revoked: neither, only v2 or the subject.
    // The response contains a deleted version (200) or an API error code.
    for (path, status, result, lost) in [
        (LOOKUP, 403, 40301, 0),
        (LOOKUP, 404, 40405, 0),
        (SECOND, 422, 42206, 0),
        (SECOND, 404, 40407, 0),
        (SECOND, 404, 40402, 1),
        (SECOND, 404, 40406, 1),
        (SECOND, 408, 40801, 1),
        (SECOND, 500, 50001, 1),
        (LATEST, 200, 2, 1),
        (SECOND, 200, 2, 1),
        (SECOND, 200, 0, 1),
        (SECOND, 200, 1, 2),
        (LATEST, 200, -1, 2),
        // An ambiguous latest deletion could have removed either pin.
        (LATEST, 408, 40801, 2),
        (LATEST, 500, 50001, 2),
        (SECOND, 404, 40401, 2),
        (LOOKUP, 404, 40404, 2),
    ] {
        let reply = if status == 200 {
            json!(result)
        } else {
            json!({"error_code":result,"message":"rejected"})
        };
        let path_with_query = if matches!(result, 40405 | 40407) {
            format!("{path}?permanent=true")
        } else {
            path.to_owned()
        };
        let server = serve(vec![
            route("GET", NUMBERED, 200, &order(INT).to_string()),
            route(
                "GET",
                SECOND,
                200,
                &json!({"subject":"orders","version":2,"id":8,"schema":LONG}).to_string(),
            ),
            route("GET", ID, 200, &json!({"schema":INT}).to_string()),
            route(
                "GET",
                "/schemas/ids/8",
                200,
                &json!({"schema":LONG}).to_string(),
            ),
            route("DELETE", path, status, &reply.to_string()),
        ])
        .await;
        let reg = client(&server);
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let schema = NewSchema::new(SchemaType::Avro, INT);
        let first = select(&enc, "orders@1", &schema).await.unwrap();
        let second = select(&enc, "orders@2", &schema).await.unwrap();
        let subject = Subject::new("orders");
        let error = if path == LOOKUP {
            reg.delete_subject(&subject, result == 40405).await.err()
        } else {
            let version = if path == LATEST {
                Version::Latest
            } else {
                Version::Number(2)
            };
            reg.delete_version(&subject, version, result == 40407)
                .await
                .err()
        };
        match (status, result) {
            (200, 2) => assert!(error.is_none(), "{error:?}"),
            (200, _) => assert!(matches!(error, Some(RegistryError::InvalidResponse { .. }))),
            _ => assert_eq!(
                error.as_ref().and_then(RegistryError::error_code),
                Some(result),
                "{status} {path_with_query}"
            ),
        }
        // A retry after a lost 'latest' response could delete another version.
        let deletes: Vec<_> = server
            .recorded
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter_map(|r| {
                r.strip_prefix("DELETE ")?
                    .split_whitespace()
                    .next()
                    .map(str::to_owned)
            })
            .collect();
        assert_eq!(deletes, [path_with_query]);
        for (writer, target, id, revoked) in [
            (&first, NUMBERED, 7, lost == 2),
            (&second, SECOND, 8, lost >= 1),
        ] {
            let result = enc.encode(writer, &json!(5));
            if revoked {
                assert_stale(result, target, path);
            } else {
                assert_eq!(result.unwrap().bytes, [0, 0, 0, 0, id, 10]);
            }
        }
    }
}

#[tokio::test]
async fn a_failed_lookup_revokes_a_get_only_if_the_registry_itself_disagrees() {
    for conflict in [false, true] {
        let response = order(if conflict { STRING } else { INT });
        let server = serve(vec![
            route("GET", NUMBERED, 200, &order(INT).to_string()),
            route("GET", ID, 403, r#"{"error_code":40301,"message":"denied"}"#),
            route("POST", LOOKUP, 200, &response.to_string()),
        ])
        .await;
        let reg = client(&server);
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let file = NewSchema::new(SchemaType::Avro, STRING);
        let held = select(&enc, "orders@1", &file).await.unwrap();
        let frame = enc.encode(&held, &json!(5)).unwrap();
        let err = reg
            .lookup(&Subject::new("orders"), &file, false)
            .await
            .unwrap_err();
        assert!(matches!(err, RegistryError::WriterConflict(_)), "{err}");
        if conflict {
            assert_stale(enc.encode(&held, &json!(5)), NUMBERED, "contradictory POST");
        } else {
            // Rejection of the string file isn't evidence against the int
            // writer independently returned by both registry endpoints.
            assert_eq!(enc.encode(&held, &json!(5)).unwrap(), frame);
        }
    }
}

fn registration_body(server: &Mock) -> Value {
    assert_eq!(server.recorded.count("POST", REGISTER), 1);
    let requests = server.recorded.requests.lock().unwrap();
    let prefix = format!("POST {REGISTER} ");
    let request = requests.iter().find(|r| r.starts_with(&prefix)).unwrap();
    serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap()
}

async fn rejected_registration(
    version: &Value,
    reply: &Value,
    mut routes: Vec<Route>,
    file: &NewSchema,
    value: &Value,
    revoke: bool,
) -> Mock {
    routes.extend([
        route("GET", NUMBERED, 200, &version.to_string()),
        route("GET", ID, 403, r#"{"error_code":40301,"message":"denied"}"#),
        route("POST", REGISTER, 200, &reply.to_string()),
    ]);
    let server = serve(routes).await;
    let reg = client(&server);
    let enc = Encoder::new(reg.clone(), EncoderOptions::default());
    let held = select(&enc, "orders@1", file).await.unwrap();
    let frame = enc.encode(&held, value).unwrap();
    let err = reg
        .register(&Subject::new("orders"), file, false)
        .await
        .unwrap_err();
    assert!(
        matches!(err, RegistryError::WriterConflict(ref v) if v == "orders@1"),
        "{err}"
    );
    if revoke {
        assert_stale(enc.encode(&held, value), NUMBERED, &reply.to_string());
    } else {
        assert_eq!(enc.encode(&held, value).unwrap(), frame, "{reply}");
    }
    server
}

#[tokio::test]
async fn a_registration_disputes_only_fields_reported_by_the_registry() {
    const PROTO: &str = r#"syntax = "proto3"; message Order { int32 n = 1; }"#;
    const BOTH: &str = r#"{"type":"string"}"#;
    for (known, file, value) in [
        (
            NewSchema::new(SchemaType::Avro, INT),
            NewSchema::new(SchemaType::Avro, STRING),
            json!(5),
        ),
        (
            NewSchema::new(SchemaType::Protobuf, PROTO),
            NewSchema::new(SchemaType::Protobuf, PROTO.replace("int32", "string")),
            json!({"n":5}),
        ),
        (
            NewSchema::new(SchemaType::Avro, BOTH),
            NewSchema::new(SchemaType::Json, BOTH),
            json!("ok"),
        ),
        // A bad submitted type must not hide an independently contradicted text.
        (
            NewSchema::new(SchemaType::Avro, INT),
            NewSchema::new(SchemaType::Json, BOTH),
            json!(5),
        ),
    ] {
        let mut version = order(&known.schema);
        version["schemaType"] = known.schema_type.registry_name().into();
        let kind = file.schema_type.registry_name();
        let mut submitted = json!({"schema":file.schema});
        if file.schema_type != SchemaType::Avro {
            submitted["schemaType"] = kind.into();
        }
        for (reply, revoke) in [
            (json!({"id":7,"version":1}), false),
            (
                json!({"id":7,"version":1,"schema":file.schema}),
                known.schema != file.schema,
            ),
            (
                json!({"id":7,"version":1,"schemaType":kind}),
                known.schema_type != file.schema_type,
            ),
            (
                json!({"id":7,"version":1,"schemaType":kind,"schema":file.schema}),
                true,
            ),
        ] {
            let server =
                rejected_registration(&version, &reply, vec![], &file, &value, revoke).await;
            assert_eq!(registration_body(&server), submitted);
        }
    }
}

#[tokio::test]
async fn partial_registration_compares_real_writers_with_the_held_imports() {
    const PROTO: &str =
        r#"syntax="proto3"; import "address.proto"; message Order { Address ship = 1; }"#;
    const SECOND: &str = "/subjects/address/versions/2";
    let row = json!({"ship":{"city":"LA"}});
    for conflict in [false, true] {
        // Both replies spell the writer differently. Only renaming the field
        // changes it. Neither reply supplies its own reference list.
        let reply = |text: &str| {
            let text = if conflict {
                text.replace("ship", "bill")
            } else {
                text.into()
            };
            json!({"id":7,"version":1,"schema":text})
        };
        // The submitted Avro writer has no imports. Both provider documents
        // need shop.Address from the held writer to compile at all.
        let server = rejected_registration(
            &normalized(),
            &reply(&submission().schema),
            vec![route("GET", ADDRESS, 200, &address().to_string())],
            &NewSchema::new(SchemaType::Avro, STRING),
            &row,
            conflict,
        )
        .await;
        assert_eq!(registration_body(&server), json!({"schema":STRING}));
        assert_eq!(reads(&server, ADDRESS), 1);

        // The submitted Protobuf import has the same filename but points to
        // another version, which defines Location rather than Address.
        let mut version = order(PROTO);
        version["schemaType"] = json!("PROTOBUF");
        version["references"] = json!([dependency("address.proto", "address")]);
        let mut file = NewSchema::new(SchemaType::Protobuf, PROTO.replace("Address", "Location"));
        file.references.push(Reference {
            version: 2,
            ..dependency("address.proto", "address")
        });
        let proto = |path, version, id, name| {
            let schema = format!(r#"syntax="proto3"; message {name} {{ string city = 1; }}"#);
            let body = json!({"subject":"address","version":version,"id":id,"schemaType":"PROTOBUF","schema":schema});
            route("GET", path, 200, &body.to_string())
        };
        let server = rejected_registration(
            &version,
            &reply(&PROTO.replace("= 1", "=1")),
            vec![
                proto(ADDRESS, 1, 8, "Address"),
                proto(SECOND, 2, 9, "Location"),
            ],
            &file,
            &row,
            conflict,
        )
        .await;
        assert_eq!(
            registration_body(&server),
            json!({"schemaType":"PROTOBUF","schema":file.schema,
            "references":[{"name":"address.proto","subject":"address","version":2}]})
        );
        assert_eq!(reads(&server, ADDRESS), 1);
        assert_eq!(reads(&server, SECOND), 1);
    }
}

#[tokio::test]
async fn full_registration_keeps_provider_contracts_and_local_proof_out_of_summaries() {
    let mut file = submission();
    file.schema = file.schema.replace("Order", "PrivateOrder");
    file.metadata = Some(json!({"properties":{"owner":"private-owner"},"sensitive":["owner"]}));
    file.rule_set = Some(
        json!({"domainRules":[{"name":"privateRule","kind":"CONDITION",
        "mode":"WRITE","type":"CEL","expr":"message.ship.city.size() > 0"}]}),
    );
    let full = json!({"subject":"orders","id":7,"version":1,"guid":A,"schemaType":"AVRO",
        "schema":NORMALIZED.replace("Order", "PrivateOrder"), "references":file.references,
        "metadata":file.metadata,"ruleSet":file.rule_set});
    let server = serve(vec![
        route("GET", ADDRESS, 200, &address().to_string()),
        route("POST", REGISTER, 200, &full.to_string()),
    ])
    .await;
    let reg = client(&server);
    let orders = Subject::new("orders");
    let registered = reg.register(&orders, &file, false).await.unwrap();
    // Verifying the provider's normalized spelling requires the referenced writer.
    assert_eq!(reads(&server, ADDRESS), 1);
    assert_eq!(
        registration_body(&server),
        json!({"schema":file.schema,"references":file.references,
        "metadata":file.metadata,"ruleSet":file.rule_set})
    );
    assert_eq!(
        reg.registration_version(&orders, &file, false, &registered)
            .await
            .unwrap(),
        Some(1)
    );
    assert_eq!(
        serde_json::to_value(&registered).unwrap(),
        json!({"id":7,"version":1,"guid":A})
    );
    let debug = format!("{registered:?} {registered:#?}");
    for private in [
        "PrivateOrder",
        "shop.Address",
        "private-owner",
        "privateRule",
        "publication",
        "RegistrationProof",
    ] {
        assert!(
            !debug.contains(private),
            "registration Debug exposed {private}"
        );
    }
}

#[tokio::test]
async fn deferred_import_comparison_revokes_only_a_contradicted_submission() {
    for conflict in [false, true] {
        let mut reply = normalized();
        if conflict {
            reply["schema"] = json!(NORMALIZED.replace("ship", "bill"));
        }
        let mut versions = route(
            "GET",
            NUMBERED,
            403,
            r#"{"error_code":40301,"message":"denied"}"#,
        );
        versions.responses.push_back(ok(reply));
        versions.responses.push_back(ok(normalized()));
        let server = serve(vec![
            route("GET", ADDRESS, 200, &address().to_string()),
            route("POST", REGISTER, 200, r#"{"id":7,"version":1}"#),
            route("GET", ID, 403, r#"{"error_code":40301,"message":"denied"}"#),
            versions,
        ])
        .await;
        let reg = client(&server);
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let held = select(&enc, "register", &submission()).await.unwrap();
        let row = json!({"ship":{"city":"LA"}});
        let frame = enc.encode(&held, &row).unwrap();
        let imports = [dependency("shop.Order", "orders")];
        // A denied import request is not evidence against the registered writer.
        assert_eq!(
            reg.resolve_references(&imports, ".")
                .await
                .unwrap_err()
                .status(),
            Some(403)
        );
        assert_eq!(enc.encode(&held, &row).unwrap(), frame);
        let result = reg.resolve_references(&imports, ".").await;
        if conflict {
            assert!(
                matches!(result, Err(RegistryError::WriterConflict(ref name)) if name == "orders@1")
            );
            assert_stale(
                enc.encode(&held, &row),
                NUMBERED,
                "after deferred comparison",
            );
            reg.resolve_references(&imports, ".").await.unwrap();
            assert_stale(enc.encode(&held, &row), NUMBERED, "after corrected import");
        } else {
            result.unwrap();
            assert_eq!(enc.encode(&held, &row).unwrap(), frame);
        }
        let fresh = select(&enc, "register", &submission()).await.unwrap();
        assert_eq!(enc.encode(&fresh, &row).unwrap(), frame);
        assert_eq!(reads(&server, NUMBERED), if conflict { 3 } else { 2 });
    }
}

/// A conflicting version GET paused at its child read holds the numeric
/// generation it started from. When another registration disputes the ID and a
/// read refills it meanwhile, the stale GET fails without evicting the refill.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stale_conflicting_get_cannot_evict_a_refilled_numeric_id() {
    const OTHER: &str = "/subjects/other/versions";
    let (gate, hold) = response_gate();
    let armed = Arc::new(AtomicBool::new(false));
    let (armed_in, ids, gets) = (
        armed.clone(),
        std::sync::atomic::AtomicUsize::new(0),
        std::sync::atomic::AtomicUsize::new(0),
    );
    let server = serve_with(move |method, path, _, _| match (method, path) {
        ("POST", REGISTER) => ok(json!({"id":7,"version":1})),
        ("GET", ID) if ids.fetch_add(1, Ordering::SeqCst) == 0 => {
            ok(json!({"schema":NORMALIZED, "references":submission().references}))
        }
        ("GET", ID) => ok(json!({"schema":r#""long""#})),
        ("GET", ADDRESS) => {
            if armed_in.load(Ordering::SeqCst) {
                hold();
            }
            ok(address())
        }
        ("GET", NUMBERED | LATEST) => {
            // The first read agrees with the writer; the next one contradicts it.
            let mut reply = normalized();
            if gets.fetch_add(1, Ordering::SeqCst) > 0 {
                reply["schema"] = json!(NORMALIZED.replace("ship", "bill"));
            }
            ok(reply)
        }
        ("POST", OTHER) => {
            ok(json!({"subject":"other","version":1,"id":7,"schema":r#""long""#,"references":[]}))
        }
        _ => (400, "{}".into(), vec![]),
    })
    .await;
    let reg = client(&server);
    let subject = Subject::new("orders");
    assert!(
        reg.schema_by_id(".", 7)
            .await
            .unwrap()
            .schema
            .contains("Address")
    );
    // Published by a plain GET: its import has not been fetched yet.
    reg.version(&subject, PIN, false).await.unwrap();
    armed.store(true, Ordering::SeqCst);
    let (stale, ()) = tokio::join!(reg.version(&subject, Version::Latest, false), async {
        gate.started().await;
        let dispute = reg
            .register(
                &Subject::new("other"),
                &NewSchema::new(SchemaType::Avro, r#""long""#),
                false,
            )
            .await;
        assert!(dispute.is_err(), "{dispute:?}");
        assert_eq!(reg.schema_by_id(".", 7).await.unwrap().schema, r#""long""#);
        gate.release();
    });
    let err = stale.unwrap_err();
    assert!(err.to_string().contains("conflicting writers"), "{err:?}");
    // The refilled writer survived the late conflict: served from memory.
    assert_eq!(reg.schema_by_id(".", 7).await.unwrap().schema, r#""long""#);
    assert_eq!(reads(&server, ID), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_dispute_does_not_fence_another_version_of_the_subject() {
    let (gate, hold) = response_gate();
    let server = serve_with(move |method, path, _, _| match (method, path) {
        ("GET", NUMBERED) => {
            hold();
            ok(order(INT))
        }
        ("GET", "/subjects/orders/versions/2" | LATEST) => ok(json!({
            "subject":"orders", "version":2, "id":8,
            "schema":if path == LATEST { STRING } else { INT }
        })),
        _ => (400, "{}".into(), vec![]),
    })
    .await;
    let reg = client(&server);
    let subject = Subject::new("orders");
    reg.version(&subject, Version::Number(2), false)
        .await
        .unwrap();
    let (first, ()) = tokio::join!(reg.version(&subject, PIN, false), async {
        gate.started().await;
        dispute(&reg, &subject).await;
        gate.release();
    });
    let first = first.unwrap();
    assert_eq!(first.schema, INT);
    assert!(Arc::ptr_eq(
        &first,
        &reg.version(&subject, PIN, false).await.unwrap()
    ));
    assert_eq!(reads(&server, NUMBERED), 1);
}

fn conflicting<T: std::fmt::Debug>(result: Result<T, CodecError>, case: &str) {
    let err = result.expect_err(case);
    assert!(
        err.to_string().contains("conflicting writers"),
        "{case}: {err}"
    );
}

fn strict(reg: &Arc<RegistryClient>) -> Decoder {
    Decoder::new(
        Some(reg.clone()),
        DecoderOptions {
            value: DecodeAs::Avro,
            ..Default::default()
        },
    )
    .unwrap()
}

const NO_HEADERS: [(&str, Option<&[u8]>); 0] = [];

#[tokio::test]
async fn a_get_that_contradicts_a_post_only_version_revokes_retained_file_encoders() {
    for source in ["register", "lookup"] {
        for change in ["different id", "same id, different writer"] {
            let mut conflicting_reply = order(INT);
            match change {
                "different id" => conflicting_reply["id"] = json!(8),
                _ => conflicting_reply = order(STRING),
            }
            let mut numbered = route("GET", NUMBERED, 200, &conflicting_reply.to_string());
            numbered.responses.push_back(ok(order(INT)));
            let server = serve(vec![
                route("POST", REGISTER, 200, r#"{"id":7,"version":1}"#),
                route("POST", LOOKUP, 200, &order(INT).to_string()),
                route("GET", ID, 403, r#"{"error_code":40301,"message":"denied"}"#),
                numbered,
            ])
            .await;
            let reg = client(&server);
            let enc = Encoder::new(reg.clone(), EncoderOptions::default());
            let file = NewSchema::new(SchemaType::Avro, INT);
            let case = format!("{source}, {change}");
            let held = select(&enc, source, &file).await.unwrap();
            assert_eq!(
                enc.encode(&held, &json!(5)).unwrap().bytes,
                b"\0\0\0\0\x07\x0a"
            );

            let subject = Subject::new("orders");
            let err = reg.version(&subject, PIN, false).await.unwrap_err();
            assert!(
                matches!(err, RegistryError::WriterConflict(_)),
                "{case}: {err}"
            );
            conflicting(enc.encode(&held, &json!(5)), &case);

            // The corrected read agrees with the registration, but cannot
            // restore the proof of the codec that was already contradicted.
            let corrected = reg.version(&subject, PIN, false).await.unwrap();
            assert_eq!(corrected.schema, INT);
            conflicting(enc.encode(&held, &json!(5)), &format!("{case}, corrected"));
            let fresh = select(&enc, source, &file).await.unwrap();
            assert_eq!(
                enc.encode(&fresh, &json!(5)).unwrap().bytes,
                b"\0\0\0\0\x07\x0a",
                "{case}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_latest_reply_cannot_republish_a_version_disputed_in_flight() {
    let (gate, hold) = response_gate();
    let latest = std::sync::atomic::AtomicUsize::new(0);
    let server = serve_with(move |method, path, _, _| match (method, path) {
        ("GET", NUMBERED) => ok(order(if latest.load(Ordering::SeqCst) == 0 {
            INT
        } else {
            STRING
        })),
        ("GET", ID) => denied(),
        ("GET", LATEST) => {
            if latest.fetch_add(1, Ordering::SeqCst) == 0 {
                hold();
                ok(order(INT))
            } else {
                ok(order(STRING))
            }
        }
        _ => (400, "{}".into(), vec![]),
    })
    .await;
    let reg = client(&server);
    let subject = Subject::new("orders");
    assert_eq!(reg.version(&subject, PIN, false).await.unwrap().schema, INT);
    let enc = Encoder::new(reg.clone(), EncoderOptions::default());
    let selector = SchemaSelector::parse("orders", None).unwrap();
    let (late, ()) = tokio::join!(enc.resolve("orders", &selector, false, None), async {
        gate.started().await;
        dispute(&reg, &subject).await;
        gate.release();
    });
    // The outdated reply arrives after the dispute and before any retry.
    conflicting(late, "delayed latest");
    let retry = enc.resolve("orders", &selector, false, None).await.unwrap();
    assert_eq!(
        enc.encode(&retry, &json!("ok")).unwrap().bytes,
        b"\0\0\0\0\x07\x04ok"
    );
    assert_eq!(
        reg.version(&subject, PIN, false).await.unwrap().schema,
        STRING
    );
}

const PRICE_PATH: &str = "/subjects/price/versions/1";
const PRICE_TWO: &str = "/subjects/price/versions/2";
const PRICE_TEXT: &str =
    r#"{"type":"record","name":"Price","fields":[{"name":"amount","type":"string"}]}"#;
const WITH_PRICE: &str =
    r#"{"type":"record","name":"Order","fields":[{"name":"price","type":"Price"}]}"#;
const FRAME: &[u8] = b"\0\0\0\0\x07\x04ok";

#[tokio::test]
async fn refused_or_successful_deletes_of_another_version_keep_verified_dependency_pins() {
    for refused in [true, false] {
        let other = if refused {
            route(
                "DELETE",
                PRICE_TWO,
                403,
                r#"{"error_code":40301,"message":"denied"}"#,
            )
        } else {
            route("DELETE", PRICE_TWO, 200, "2")
        };
        let server = serve(vec![
            route(
                "GET",
                ID,
                200,
                &json!({"schema":WITH_PRICE,"references":[dependency("Price","price")]})
                    .to_string(),
            ),
            route(
                "GET",
                PRICE_PATH,
                200,
                &json!({"subject":"price","version":1,"id":8,"schema":PRICE_TEXT}).to_string(),
            ),
            other,
            route("DELETE", PRICE_PATH, 200, "1"),
        ])
        .await;
        let reg = client(&server);
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let selector = SchemaSelector::parse("id:7", None).unwrap();
        let row = json!({"price":{"amount":"ok"}});
        let held = enc.resolve("orders", &selector, false, None).await.unwrap();
        let dec = strict(&reg);
        assert!(
            dec.decode("t", &NO_HEADERS, FRAME, false)
                .await
                .unwrap()
                .is_some()
        );
        assert_eq!(enc.encode(&held, &row).unwrap().bytes, FRAME);
        let price = Subject::new("price");

        let two = reg.delete_version(&price, Version::Number(2), false).await;
        if refused {
            assert_eq!(two.unwrap_err().status(), Some(403));
        } else {
            assert_eq!(two.unwrap(), 2);
        }
        assert_eq!(enc.encode(&held, &row).unwrap().bytes, FRAME, "{refused}");
        assert!(
            dec.decode_prepared("t", &NO_HEADERS, FRAME, false)
                .unwrap()
                .is_some()
        );
        assert_eq!(reads(&server, PRICE_PATH), 1);
        assert_eq!(server.recorded.count("DELETE", PRICE_TWO), 1);

        // Deleting the pinned version itself must invalidate both retained codecs.
        assert_eq!(reg.delete_version(&price, PIN, false).await.unwrap(), 1);
        conflicting(enc.encode(&held, &row), "deleted pin");
        assert!(dec.decode_prepared("t", &NO_HEADERS, FRAME, false).is_err());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_disputed_leaf_invalidates_retained_codecs_of_a_three_level_graph() {
    const MID: &str = r#"{"type":"record","name":"Mid","fields":[{"name":"leaf","type":"Leaf"}]}"#;
    const ROOT: &str = r#"{"type":"record","name":"Root","fields":[{"name":"mid","type":"Mid"}]}"#;
    const LEAF: &str = r#"{"type":"record","name":"Leaf","fields":[{"name":"v","type":"string"}]}"#;
    const OTHER: &str = r#"{"type":"record","name":"Leaf","fields":[{"name":"v","type":"int"}]}"#;
    let server = serve(vec![
        route(
            "GET",
            ID,
            200,
            &json!({"schema":ROOT,"references":[dependency("Mid","mid")]}).to_string(),
        ),
        route(
            "GET",
            "/subjects/mid/versions/1",
            200,
            &json!({"subject":"mid","version":1,"id":9,"schema":MID,
                "references":[dependency("Leaf","leaf")]})
            .to_string(),
        ),
        route(
            "GET",
            "/subjects/leaf/versions/1",
            200,
            &json!({"subject":"leaf","version":1,"id":8,"schema":LEAF}).to_string(),
        ),
        route(
            "GET",
            "/subjects/leaf/versions/latest",
            200,
            &json!({"subject":"leaf","version":1,"id":8,"schema":OTHER}).to_string(),
        ),
    ])
    .await;
    let reg = client(&server);
    let enc = Encoder::new(reg.clone(), EncoderOptions::default());
    let selector = SchemaSelector::parse("id:7", None).unwrap();
    let row = json!({"mid":{"leaf":{"v":"ok"}}});
    let held = enc.resolve("orders", &selector, false, None).await.unwrap();
    assert_eq!(enc.encode(&held, &row).unwrap().bytes, FRAME);
    let dec = strict(&reg);
    assert!(
        dec.decode("t", &NO_HEADERS, FRAME, false)
            .await
            .unwrap()
            .is_some()
    );

    // Only the grandchild is disputed, then its number is refilled correctly.
    let leaf = Subject::new("leaf");
    dispute(&reg, &leaf).await;
    assert_eq!(reg.version(&leaf, PIN, false).await.unwrap().schema, LEAF);
    conflicting(enc.encode(&held, &row), "retained encoder");
    assert!(dec.decode_prepared("t", &NO_HEADERS, FRAME, false).is_err());

    // Fresh resolutions prove the refilled graph again.
    let fresh = enc.resolve("orders", &selector, false, None).await.unwrap();
    assert_eq!(enc.encode(&fresh, &row).unwrap().bytes, FRAME);
    assert!(
        strict(&reg)
            .decode("t", &NO_HEADERS, FRAME, false)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_numbered_reply_cannot_republish_a_version_disputed_in_flight() {
    let (gate, hold) = response_gate();
    let latest = std::sync::atomic::AtomicUsize::new(0);
    let numbered = std::sync::atomic::AtomicUsize::new(0);
    let server = serve_with(move |method, path, _, _| match (method, path) {
        ("GET", NUMBERED) => {
            if numbered.fetch_add(1, Ordering::SeqCst) == 0 {
                hold();
            }
            ok(order(INT))
        }
        ("GET", LATEST) => ok(order(if latest.fetch_add(1, Ordering::SeqCst) == 0 {
            INT
        } else {
            STRING
        })),
        _ => (400, "{}".into(), vec![]),
    })
    .await;
    let reg = client(&server);
    let subject = Subject::new("orders");
    let (late, ()) = tokio::join!(reg.version(&subject, PIN, false), async {
        gate.started().await;
        // A competing read caches the same writer, then another disputes it.
        assert_eq!(
            reg.version(&subject, Version::Latest, false)
                .await
                .unwrap()
                .schema,
            INT
        );
        dispute(&reg, &subject).await;
        gate.release();
    });
    let err = late.unwrap_err();
    assert!(err.to_string().contains("conflicting writers"), "{err}");
    // Once the dispute is settled, the next read can publish the version again.
    assert_eq!(reg.version(&subject, PIN, false).await.unwrap().schema, INT);
}
