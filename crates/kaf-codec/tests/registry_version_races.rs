//! Contradictory replies across registry endpoints. Hold the verification
//! request, not the initial lookup, to change a specific pin before publication.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use kaf_codec::registry::{NewSchema, Reference};
use kaf_codec::{
    AvroJson, CodecError, EncodeSchema, Encoder, EncoderOptions, IdPlacement, RegistryClient,
    RegistryConfig, RegistryError, SchemaSelector, SchemaType, Subject, Version,
};
use kaf_testkit::registry::{Mock, Response, route, serve, serve_with};
use serde_json::{Value, json};

#[path = "common/response_gate.rs"]
mod response_gate;
use response_gate::response_gate;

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

fn client(server: &Mock) -> Arc<RegistryClient> {
    Arc::new(RegistryClient::new(RegistryConfig::new(&server.url)).unwrap())
}

fn reads(server: &Mock, path: &str) -> usize {
    let prefix = format!("GET {path} ");
    server
        .recorded
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|s| s.starts_with(&prefix))
        .count()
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
        let enc = Encoder::new(
            reg.clone(),
            EncoderOptions {
                placement: if by_guid {
                    IdPlacement::Header
                } else {
                    IdPlacement::Prefix
                },
                ..Default::default()
            },
        );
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
