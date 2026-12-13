//! Writer replies must check the original dependency pins, even when version
//! reporting starts a fresh plan. No prepared-file proof backs these calls.
use super::*;
use kaf_testkit::registry::{Mock, ResponseGate};

#[path = "registration/contended.rs"]
mod contended;

const PRICE: &str = "/subjects/price/versions/1";
const OTHER_PRICE: &str = "/subjects/price/versions/2";

fn order_replies(writer: &Value) -> (Value, Value) {
    let mut registered = writer.clone();
    registered["id"] = json!(7);
    registered["version"] = json!(3);
    registered["guid"] = json!(A);
    let mut found = registered.clone();
    found["subject"] = json!("orders");
    (registered, found)
}

#[track_caller]
fn assert_stale_price(error: RegistryError) {
    assert_stale(error, PRICE);
}

#[track_caller]
fn assert_stale(error: RegistryError, path: &str) {
    assert!(
        error.is_writer_error() && !error.is_lookup_miss(),
        "{error:?}"
    );
    assert!(
        matches!(&error, RegistryError::WriterReference(source)
        if matches!(source.as_ref(), RegistryError::InvalidResponse { url, message }
            if url.ends_with(path) && message.contains("conflicting writers"))),
        "{error:?}"
    );
}

fn assert_requests(mock: &Mock, calls: &[(&str, &str)], writer: &Value) {
    assert_bodies(mock, calls, |_| writer);
}

fn assert_bodies<'a>(mock: &Mock, calls: &[(&str, &str)], writer: impl Fn(&str) -> &'a Value) {
    let requests = mock.recorded.requests.lock().unwrap();
    assert_eq!(requests.len(), calls.len(), "{requests:?}");
    for (request, &(method, path)) in requests.iter().zip(calls) {
        assert!(
            request.starts_with(&format!("{method} {path} HTTP/")),
            "{request}"
        );
        let body = request.split_once("\r\n\r\n").unwrap().1;
        if method == "POST" {
            assert_eq!(serde_json::from_str::<Value>(body).unwrap(), *writer(path));
        } else {
            assert!(body.is_empty());
        }
    }
}

#[tokio::test]
async fn registration_proof_binds_the_client_subject_id_and_guid() {
    let orders = Subject::new("orders");
    let other = Subject::new("other");
    let namesake = Subject::in_context("orders", "sales");
    let schema = NewSchema::new(SchemaType::Json, "{}");
    let writer = json!({"schemaType":"JSON", "schema":"{}"});
    let (full, found) = order_replies(&writer);
    for (numbered, reply) in [(false, json!({"id":7})), (true, full)] {
        let mock = serve(vec![
            route("POST", REGISTER, 200, &reply.to_string()),
            route("POST", LOOKUP, 200, &found.to_string()),
        ])
        .await;
        let reg = client(&mock.url);
        let peer = client(&mock.url);
        let original = reg.register(&orders, &schema, false).await.unwrap();
        assert_eq!(original.version, numbered.then_some(3));
        assert_eq!(original.guid.as_deref(), numbered.then_some(A));
        let mut edited_id = original.clone();
        edited_id.id = 8;
        let mut edited_guid = original.clone();
        edited_guid.guid = Some(B.into());
        for (case, receiver, owner, receipt) in [
            ("subject", &reg, &other, &original),
            ("context", &reg, &namesake, &original),
            ("client", &peer, &orders, &original),
            ("ID", &reg, &orders, &edited_id),
            ("GUID", &reg, &orders, &edited_guid),
        ] {
            let result = receiver
                .registration_version(owner, &schema, false, receipt)
                .await;
            assert!(
                matches!(&result, Err(RegistryError::WriterConflict(pin)) if pin == &owner.qualified()),
                "{case}, numbered={numbered}: {result:?}"
            );
        }
        // None of the rejected receipts may reach a lookup, even for ID-only.
        let mut calls = vec![("POST", REGISTER)];
        assert_requests(&mock, &calls, &writer);
        let version = reg
            .registration_version(&orders, &schema, false, &original)
            .await
            .unwrap();
        assert_eq!(version, Some(3));
        if !numbered {
            calls.push(("POST", LOOKUP));
        }
        assert_requests(&mock, &calls, &writer);
    }
}

fn proto_order_with_price() -> (NewSchema, Value) {
    let mut parent = NewSchema::new(
        SchemaType::Protobuf,
        r#"syntax="proto3"; import "price.proto"; message Order { Price price=1; }"#,
    );
    parent.references.push(Reference {
        name: "price.proto".into(),
        subject: "price".into(),
        version: 1,
    });
    let writer =
        json!({"schemaType":"PROTOBUF", "schema":parent.schema, "references":parent.references});
    (parent, writer)
}

#[tokio::test]
async fn offline_registration_version_requires_the_original_dependency_pin() {
    const OTHER: &str = "/subjects/other/versions/1";
    let price = |subject| {
        json!({"subject":subject, "id":4, "guid":B, "version":1,
        "schemaType":"PROTOBUF", "schema":r#"syntax="proto3"; message Price { int32 n=1; }"#})
        .to_string()
    };
    let orders = Subject::new("orders");
    let (parent, writer) = proto_order_with_price();
    let (reply, _) = order_replies(&writer);
    for (changed, path) in [("price", PRICE), ("other", OTHER)] {
        let mock = serve(vec![
            route("GET", PRICE, 200, &price("price")),
            route("GET", OTHER, 200, &price("other")),
            route("POST", REGISTER, 200, &reply.to_string()),
            route("DELETE", path, 200, "1"),
        ])
        .await;
        let reg = client(&mock.url);
        let pin = Version::Number(1);
        reg.version(&Subject::new("other"), pin, false)
            .await
            .unwrap();
        // Protobuf preflight fetches price@1 in register's short-lived plan.
        let original = reg.register(&orders, &parent, false).await.unwrap();
        assert_eq!(original.version, Some(3));
        // Simulate recreation with the same version, schema, ID and GUID.
        let subject = Subject::new(changed);
        for permanent in [false, true] {
            assert_eq!(
                reg.delete_version(&subject, pin, permanent).await.unwrap(),
                1
            );
        }
        assert_eq!(reg.version(&subject, pin, false).await.unwrap().id, 4);
        let result = reg
            .registration_version(&orders, &parent, false, &original)
            .await;
        if path == PRICE {
            assert_stale_price(result.unwrap_err());
        } else {
            assert_eq!(result.unwrap(), Some(3));
        }
        assert_requests(
            &mock,
            &[
                ("GET", OTHER),
                ("GET", PRICE),
                ("POST", REGISTER),
                ("DELETE", path),
                ("DELETE", &format!("{path}?permanent=true")),
                ("GET", path),
            ],
            &writer,
        );
    }
}

// JSON preflight can leave price@1 unread. Its first GET reveals another pin.
fn order_with_price() -> (NewSchema, Value) {
    let mut schema = NewSchema::new(SchemaType::Json, r#"{"$ref":"price.json"}"#);
    schema.references.push(Reference {
        name: "price.json".into(),
        subject: "price".into(),
        version: 1,
    });
    let writer =
        json!({"schemaType":"JSON", "schema":schema.schema, "references":schema.references});
    (schema, writer)
}

fn json_price(version: i32) -> Value {
    json!({"subject":"price", "id":version + 3, "version":version,
        "schemaType":"JSON", "schema":r#"{"$ref":"currency.json"}"#,
        "references":[{"name":"currency.json", "subject":"currency", "version":version}]})
}

#[tokio::test]
async fn a_terminal_subject_miss_revokes_only_same_subject_historical_imports() {
    let (schema, writer) = order_with_price();
    let price = Subject::new("price");
    for subject in [&price, &Subject::new("orders")] {
        for compatibility in [false, true] {
            let path = if compatibility {
                format!("/compatibility/subjects/{subject}/versions/latest?verbose=true")
            } else {
                format!("/subjects/{subject}")
            };
            let miss =
                json!({"error_code":40401, "message":format!("Subject '{subject}' not found.")});
            let mock = serve(vec![
                route("GET", PRICE, 200, &json_price(1).to_string()),
                route(
                    "POST",
                    path.trim_end_matches("?verbose=true"),
                    404,
                    &miss.to_string(),
                ),
            ])
            .await;
            let reg = client(&mock.url);
            reg.version(&price, Version::Number(1), false)
                .await
                .unwrap();
            let err = if compatibility {
                reg.check_compatibility(subject, Version::Latest, &schema, false)
                    .await
                    .unwrap_err()
            } else {
                reg.lookup(subject, &schema, false).await.unwrap_err()
            };
            if subject == &price {
                assert_stale_price(err);
            } else {
                assert!(
                    err.is_subject_not_found() && err.is_lookup_miss(),
                    "{err:?}"
                );
            }
            assert_requests(&mock, &[("GET", PRICE), ("POST", &path)], &writer);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_replies_recheck_a_previously_unseen_dependency() {
    const CHECK: &str = "/compatibility/subjects/orders/versions/latest?verbose=true";
    let orders = Subject::new("orders");
    let (schema, writer) = order_with_price();
    let (_, found) = order_replies(&writer);
    let missing_schema = json!({"error_code":40403, "message":"Schema not found"});
    let missing_subject = json!({"error_code":40401, "message":"Subject 'orders' not found."});
    for (path, status, reply) in [
        (LOOKUP, 404, missing_schema),
        (LOOKUP, 200, found),
        (CHECK, 404, missing_subject),
        (CHECK, 200, json!({"is_compatible":true})),
    ] {
        for (learned, read) in [(1, PRICE), (2, OTHER_PRICE)] {
            let (gate, hold) = response_gate();
            let body = reply.to_string();
            let mock = serve_with(move |method, target, _, _| match (method, target) {
                ("POST", p) if p == path => {
                    hold();
                    (status, body.clone(), vec![])
                }
                ("GET", p) if p == read => (200, json_price(learned).to_string(), vec![]),
                _ => (400, "{}".into(), vec![]),
            })
            .await;
            let reg = client(&mock.url);
            let pending = async {
                if path == LOOKUP {
                    reg.lookup(&orders, &schema, false)
                        .await
                        .map(|row| (row.id, row.version) == (7, 3))
                } else {
                    reg.check_compatibility(&orders, Version::Latest, &schema, false)
                        .await
                        .map(|reply| reply.is_compatible)
                }
            };
            let (result, ()) = tokio::join!(pending, async {
                gate.started().await;
                let child = reg
                    .version(&Subject::new("price"), Version::Number(learned), false)
                    .await
                    .unwrap();
                assert_eq!(child.references[0].version, learned);
                gate.release();
            });
            // No retry or registration preflight can catch the error for us.
            let case = format!("{path} {status}, read price@{learned}");
            if learned == 1 {
                assert_stale_price(result.expect_err(&case));
            } else if status == 200 {
                assert!(result.expect(&case), "{case}");
            } else if path == LOOKUP {
                let miss = result.expect_err(&case);
                assert!(
                    miss.is_lookup_miss() && miss.is_schema_not_found(),
                    "{case}"
                );
            } else {
                assert!(result.expect_err(&case).is_subject_not_found(), "{case}");
            }
            assert_requests(&mock, &[("POST", path), ("GET", read)], &writer);
        }
    }
}

fn numeric(writer: &Value, guid: &str) -> Value {
    json!({"schemaType":"JSON", "guid":guid,
        "schema":writer["schema"], "references":writer["references"]})
}

const CURRENCY: &str = "/subjects/currency/versions/1";

fn currency() -> String {
    json!({"subject":"currency", "version":1, "id":2, "schemaType":"PROTOBUF",
        "schema":r#"syntax="proto3"; message Currency { string code=1; }"#})
    .to_string()
}

// Both spellings must compile. A different field number changes the wire format.
fn proto_price(imported: bool, tag: &str) -> (NewSchema, Value) {
    let (import, kind) = if imported {
        (r#"import "common/currency.proto"; "#, "Currency")
    } else {
        ("", "string")
    };
    let mut price = NewSchema::new(
        SchemaType::Protobuf,
        format!(r#"syntax="proto3"; {import}message Price {{ {kind} currency{tag}; }}"#),
    );
    let mut writer = json!({"schemaType":"PROTOBUF", "schema":price.schema});
    if imported {
        price.references.push(Reference {
            name: "common/currency.proto".into(),
            subject: "currency".into(),
            version: 1,
        });
        writer["references"] = json!(price.references);
    }
    (price, writer)
}

/// Neither endpoint returns a GUID, so compare the writer and its pins.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn post_only_dependency_must_agree_with_the_numeric_writer() {
    let found = json_price(1);
    let mut price = NewSchema::new(SchemaType::Json, found["schema"].as_str().unwrap());
    price.references = serde_json::from_value(found["references"].clone()).unwrap();
    let child = json!({"schemaType":"JSON", "schema":price.schema, "references":price.references});
    let mut normalized = child.clone();
    normalized["schema"] = json!(r#"{ "$ref": "currency.json" }"#);
    let mut changed = child.clone();
    changed["schema"] = json!("false");
    let mut redirected = child.clone();
    redirected["references"][0]["version"] = json!(2);
    let cases = [
        (child.clone(), true),
        (normalized, true),
        (changed, false),
        (redirected, false),
    ];
    check_post_only_dependency(price, child, &cases).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reused_plan_compiles_a_post_only_price_against_its_numeric_spelling() {
    for imported in [false, true] {
        let (price, child) = proto_price(imported, "=1");
        let cases = [
            (proto_price(imported, " = 1").1, true),
            (proto_price(imported, " = 2").1, false),
        ];
        check_post_only_dependency(price, child, &cases).await;
    }
}

// A lookup, not a version GET, supplied the only document for price@1.
async fn check_post_only_dependency(price: NewSchema, child: Value, cases: &[(Value, bool)]) {
    const LOOKUP_PRICE: &str = "/subjects/price";
    const ID: &str = "/schemas/ids/4";
    let orders = Subject::new("orders");
    let protobuf = price.schema_type == SchemaType::Protobuf;
    let (schema, writer) = if protobuf {
        proto_order_with_price()
    } else {
        order_with_price()
    };
    let mut found = child.clone();
    found["subject"] = json!("price");
    found["version"] = json!(1);
    found["id"] = json!(4);
    if protobuf {
        found["guid"] = json!(B);
    }
    for (inspected, agrees) in cases {
        let mut read = inspected.clone();
        if protobuf {
            read["guid"] = json!(B);
        }
        for during in [false, true] {
            let (gate, hold) = response_gate();
            let read = read.to_string();
            let reply = found.to_string();
            let registered = order_replies(&writer).0.to_string();
            let mock = serve_with(move |method, path, _, _| match (method, path) {
                ("GET", CURRENCY) => (200, currency(), vec![]),
                ("POST", LOOKUP_PRICE) => (200, reply.clone(), vec![]),
                ("GET", ID) => (200, read.clone(), vec![]),
                ("POST", REGISTER) => {
                    if during {
                        hold();
                    }
                    (200, registered.clone(), vec![])
                }
                _ => (400, "{}".into(), vec![]),
            })
            .await;
            let reg = client(&mock.url);
            let mut plan = reg.writer_checks();
            let pin = plan
                .lookup(&Subject::new("price"), &price, false)
                .await
                .unwrap();
            assert_eq!(
                (pin.id, pin.version, pin.guid.as_deref()),
                (4, 1, protobuf.then_some(B))
            );
            let mut calls = Vec::new();
            if !protobuf {
                // JSON starts a fresh plan. Protobuf reuses the already pinned
                // writer with the same GUID, even when it has its own import.
                plan = reg.writer_checks();
            } else if !price.references.is_empty() {
                calls.push(("GET", CURRENCY));
            }
            calls.push(("POST", LOOKUP_PRICE));
            let inspect = async {
                let observed = reg.schema_by_id(".", 4).await.unwrap();
                assert_eq!(observed.guid, pin.guid);
                assert_eq!(observed.schema, inspected["schema"].as_str().unwrap());
            };
            let submit = plan.register(&orders, &schema, false);
            let result = if during {
                calls.extend([("POST", REGISTER), ("GET", ID)]);
                let (result, ()) = tokio::join!(submit, async {
                    gate.started().await;
                    inspect.await;
                    gate.release();
                });
                result
            } else {
                inspect.await;
                calls.push(("GET", ID));
                if *agrees {
                    calls.push(("POST", REGISTER));
                }
                submit.await
            };
            let case = format!("during={during}: {inspected}");
            if *agrees {
                let receipt = result.expect(&case);
                assert_eq!(
                    reg.registration_version(&orders, &schema, false, &receipt)
                        .await
                        .unwrap(),
                    Some(3)
                );
            } else {
                let expected = if protobuf { "price@1" } else { "schema ID 4" };
                assert!(
                    matches!(&result, Err(RegistryError::WriterConflict(pin)) if pin == expected),
                    "{case}: {result:?}"
                );
            }
            assert_bodies(&mock, &calls, |path| {
                if path == LOOKUP_PRICE {
                    &child
                } else {
                    &writer
                }
            });
        }
    }
}

#[tokio::test]
async fn portable_readback_must_agree_with_numeric_owner_guid() {
    const ID: &str = "/schemas/ids/7";
    let orders = Subject::new("orders");
    let (schema, writer) = order_with_price();
    for guid in [A, B] {
        let (_, mut stored) = order_replies(&writer);
        stored["guid"] = json!(guid);
        let mock = serve(vec![
            route("GET", ID, 200, &numeric(&writer, A).to_string()),
            route("POST", REGISTER, 200, r#"{"id":7,"version":3}"#),
            route("GET", NUMBERED, 200, &stored.to_string()),
        ])
        .await;
        let reg = client(&mock.url);
        reg.schema_by_id(".", 7).await.unwrap();
        // No other plan row knows the GUID. Only the ID endpoint can
        // contradict the readback required by this portable JSON import.
        let mut plan = reg.writer_checks();
        plan.require_portable(&orders);
        let result = plan.register(&orders, &schema, false).await;
        if guid == A {
            let receipt = result.unwrap();
            assert_eq!(receipt.guid, None);
            assert_eq!(
                plan.registration_version(&orders, &schema, false, &receipt)
                    .await
                    .unwrap(),
                3
            );
        } else {
            assert!(
                matches!(&result, Err(RegistryError::WriterConflict(pin)) if pin == "orders@3"),
                "{result:?}"
            );
        }
        assert_requests(
            &mock,
            &[("GET", ID), ("POST", REGISTER), ("GET", NUMBERED)],
            &writer,
        );
    }
}

#[tokio::test]
async fn numeric_guids_bind_both_ends_of_a_registration_and_its_receipt() {
    let orders = Subject::new("orders");
    let (schema, writer) = order_with_price();
    for (id, path) in [(4, "/schemas/ids/4"), (7, "/schemas/ids/7")] {
        // Inspect before preflight, or after the POST but before reporting
        // the version. Only the ID endpoint supplies this writer's GUID.
        for (before, guid, numbered) in [
            (true, A, true),
            (true, B, true),
            (false, A, true),
            (false, A, false),
        ] {
            let mut price = json_price(1);
            let mut reply = if numbered {
                order_replies(&writer).0
            } else {
                json!({"id":7,"guid":A})
            };
            let inspected = if id == 7 {
                price["guid"] = json!(A);
                reply.as_object_mut().unwrap().remove("guid");
                numeric(&writer, guid)
            } else {
                numeric(&price, guid)
            };
            let mock = serve(vec![
                route("GET", PRICE, 200, &price.to_string()),
                route("GET", path, 200, &inspected.to_string()),
                route("POST", REGISTER, 200, &reply.to_string()),
            ])
            .await;
            let reg = client(&mock.url);
            reg.version(&Subject::new("price"), Version::Number(1), false)
                .await
                .unwrap();
            let mut calls = vec![("GET", PRICE)];
            if before {
                reg.schema_by_id(".", id).await.unwrap();
                calls.push(("GET", path));
            }
            let receipt = reg.register(&orders, &schema, false).await;
            calls.push(("POST", REGISTER));
            if before && guid == A {
                assert!(
                    matches!(receipt, Err(RegistryError::WriterConflict(pin)) if pin == "orders@3")
                );
            } else {
                let receipt = receipt.unwrap();
                assert_eq!(receipt.version, numbered.then_some(3));
                assert_eq!(receipt.guid.as_deref(), (id == 4).then_some(A));
                if !before {
                    reg.schema_by_id(".", id).await.unwrap();
                    calls.push(("GET", path));
                }
                let result = reg
                    .registration_version(&orders, &schema, false, &receipt)
                    .await;
                if before {
                    assert_eq!(result.unwrap(), Some(3));
                } else {
                    assert_stale(result.unwrap_err(), if id == 4 { PRICE } else { path });
                }
            }
            assert_requests(&mock, &calls, &writer);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn numeric_dependency_reads_during_post_fence_replies_and_retries() {
    let orders = Subject::new("orders");
    let (schema, writer) = order_with_price();
    let (registered, found) = order_replies(&writer);
    for (target, recovery) in [(REGISTER, false), (LOOKUP, false), (LOOKUP, true)] {
        // An unrelated numeric ID must not stop a retry. A distinct GUID
        // learned for the actual import is safe on a terminal success.
        for (status, id, guid) in [
            (200, 4, A),
            (200, 4, B),
            (429, 4, A),
            (429, 5, B),
            (404, 4, A),
            (404, 5, B),
        ] {
            if status == 404 && !recovery {
                continue;
            }
            let (gate, hold) = response_gate();
            let path = format!("/schemas/ids/{id}");
            let read = path.clone();
            let inspected = numeric(&json_price(id - 3), guid).to_string();
            let reply = if target == REGISTER {
                &registered
            } else {
                &found
            }
            .to_string();
            let mock = serve_with(move |method, path, _, _| match (method, path) {
                ("GET", PRICE) => (200, json_price(1).to_string(), vec![]),
                ("GET", p) if p == read => (200, inspected.clone(), vec![]),
                ("POST", p) if p == target => {
                    if hold() && status == 429 {
                        return (429, "{}".into(), vec![("Retry-After".into(), "0".into())]);
                    }
                    if status == 404 {
                        return (
                            404,
                            json!({"error_code":40403, "message":"Schema not found"}).to_string(),
                            vec![],
                        );
                    }
                    (200, reply.clone(), vec![])
                }
                ("POST", REGISTER) if recovery => {
                    (200, json!({"id":7, "guid":A}).to_string(), vec![])
                }
                _ => (400, "{}".into(), vec![]),
            })
            .await;
            let reg = client(&mock.url);
            reg.version(&Subject::new("price"), Version::Number(1), false)
                .await
                .unwrap();
            let pending = async {
                if target == LOOKUP && !recovery {
                    return reg
                        .lookup(&orders, &schema, false)
                        .await
                        .map(|row| Some(row.version));
                }
                let receipt = reg.register(&orders, &schema, false).await?;
                assert!(
                    recovery || guid == B,
                    "a conflicting registration returned a receipt"
                );
                assert_eq!(receipt.version, (!recovery).then_some(3));
                reg.registration_version(&orders, &schema, false, &receipt)
                    .await
            };
            let (result, ()) = tokio::join!(pending, async {
                gate.started().await;
                let observed = reg.schema_by_id(".", id).await.unwrap();
                assert_eq!(observed.guid.as_deref(), Some(guid));
                gate.release();
            });
            let mut calls = vec![("GET", PRICE)];
            if recovery {
                calls.push(("POST", REGISTER));
            }
            calls.extend([("POST", target), ("GET", &path)]);
            let case = format!("{target} {status}, recovery={recovery}, id={id}, guid={guid}");
            if guid == B {
                assert_eq!(result.expect(&case), (status != 404).then_some(3));
                if status == 429 {
                    calls.push(("POST", target));
                }
            } else if status == 200 {
                assert!(
                    matches!(&result, Err(RegistryError::WriterConflict(pin)) if pin == "orders@3"),
                    "{case}: {result:?}"
                );
            } else {
                assert_stale_price(result.expect_err(&case));
            }
            assert_requests(&mock, &calls, &writer);
        }
    }
}

#[tokio::test]
async fn receipt_checks_owner_evidence_learned_after_registration() {
    let orders = Subject::new("orders");
    let (schema, writer) = order_with_price();
    let mut price = json_price(1);
    price["guid"] = json!(A);
    let (mut registered, mut latest) = order_replies(&writer);
    registered.as_object_mut().unwrap().remove("guid");
    for guid in [A, B] {
        // Same owner, ID, version and document. Only latest supplies the
        // owner's GUID, which may collide with the original import.
        latest["guid"] = json!(guid);
        let mock = serve(vec![
            route("GET", PRICE, 200, &price.to_string()),
            route("POST", REGISTER, 200, &registered.to_string()),
            route("GET", LATEST, 200, &latest.to_string()),
        ])
        .await;
        let reg = client(&mock.url);
        reg.version(&Subject::new("price"), Version::Number(1), false)
            .await
            .unwrap();
        let receipt = reg.register(&orders, &schema, false).await.unwrap();
        assert_eq!((receipt.version, receipt.guid.as_deref()), (Some(3), None));
        let observed = reg.version(&orders, Version::Latest, false).await.unwrap();
        assert_eq!(
            (observed.version, observed.guid.as_deref()),
            (3, Some(guid))
        );
        let result = reg
            .registration_version(&orders, &schema, false, &receipt)
            .await;
        if guid == A {
            assert_stale(result.unwrap_err(), "/schemas/ids/7");
        } else {
            assert_eq!(result.unwrap(), Some(3));
        }
        assert_requests(
            &mock,
            &[("GET", PRICE), ("POST", REGISTER), ("GET", LATEST)],
            &writer,
        );
    }
}

#[tokio::test]
async fn a_leaf_receipt_checks_the_first_numeric_owner_writer_and_guid() {
    let schema = NewSchema::new(SchemaType::Json, "{}");
    let writer = json!({"schemaType":"JSON", "schema":"{}"});
    for (guid, text, conflict) in [
        (Some(A), "{}", None),
        (Some(B), "{}", Some("schema GUID")),
        (None, "{ }", None),
        (None, "false", Some("schema ID 7")),
    ] {
        let mut read = json!({"schemaType":"JSON", "schema":text});
        if let Some(guid) = guid {
            read["guid"] = json!(guid);
        }
        check_numeric_owner(&schema, &writer, read, conflict).await;
    }
}

#[tokio::test]
async fn late_numeric_spelling_uses_the_imports_pinned_by_registration() {
    for imported in [false, true] {
        let (price, writer) = proto_price(imported, "=1");
        for (tag, conflict) in [(" = 1", None), (" = 2", Some("schema ID 7"))] {
            let (_, mut read) = proto_price(imported, tag);
            read["guid"] = json!(A);
            check_numeric_owner(&price, &writer, read, conflict).await;
        }
    }
}

async fn check_numeric_owner(
    schema: &NewSchema,
    writer: &Value,
    read: Value,
    conflict: Option<&str>,
) {
    const ID: &str = "/schemas/ids/7";
    let orders = Subject::new("orders");
    let guid = read["guid"].as_str();
    let mut registered = order_replies(writer).0;
    if guid.is_none() {
        registered.as_object_mut().unwrap().remove("guid");
    }
    let mock = serve(vec![
        route("GET", CURRENCY, 200, &currency()),
        route("POST", REGISTER, 200, &registered.to_string()),
        route("GET", ID, 200, &read.to_string()),
    ])
    .await;
    let reg = client(&mock.url);
    // Preflight resolves any imports, but that plan is gone by recovery.
    let receipt = reg.register(&orders, schema, false).await.unwrap();
    assert_eq!(
        (receipt.id, receipt.version, receipt.guid.as_deref()),
        (7, Some(3), guid.map(|_| A))
    );
    let inspected = reg.schema_by_id(".", 7).await;
    if conflict == Some("schema GUID") {
        // The numeric writer matches the active version, but contradicts
        // its GUID. Reject both inspection and the subsequent receipt.
        assert!(
            matches!(&inspected, Err(RegistryError::WriterConflict(pin)) if pin == "schema GUID"),
            "{inspected:?}"
        );
    } else {
        let observed = inspected.unwrap();
        assert_eq!(observed.guid.as_deref(), guid);
        assert_eq!(observed.schema, read["schema"].as_str().unwrap());
    }
    let result = reg
        .registration_version(&orders, schema, false, &receipt)
        .await;
    if let Some(expected) = conflict {
        assert!(
            matches!(&result, Err(RegistryError::WriterReference(source))
            if matches!(source.as_ref(), RegistryError::WriterConflict(pin) if pin == expected)),
            "{read}: {result:?}"
        );
    } else {
        assert_eq!(result.unwrap(), Some(3));
    }
    let mut calls = Vec::new();
    if !schema.references.is_empty() {
        calls.push(("GET", CURRENCY));
    }
    calls.extend([("POST", REGISTER), ("GET", ID)]);
    assert_requests(&mock, &calls, writer);
}

#[tokio::test]
async fn registration_version_checks_evidence_missing_when_the_post_completed() {
    const LATEST_PRICE: &str = "/subjects/price/versions/latest";
    let orders = Subject::new("orders");
    let child = Subject::new("price");
    let (schema, writer) = order_with_price();
    let (full, found) = order_replies(&writer);
    for (numbered, reply) in [(false, json!({"id":7})), (true, full)] {
        // Either discover the graph, or learn that a GUID-less dependency
        // shares the owner's GUID. Neither change replaces the structural pin.
        for (warm, learned, guid) in [(false, 1, B), (false, 2, B), (true, 1, A), (true, 2, B)] {
            let mut latest = json_price(learned);
            latest["guid"] = json!(guid);
            let mock = serve(vec![
                route("GET", PRICE, 200, &json_price(1).to_string()),
                route("GET", OTHER_PRICE, 200, &json_price(2).to_string()),
                route("GET", LATEST_PRICE, 200, &latest.to_string()),
                route("POST", REGISTER, 200, &reply.to_string()),
                route("POST", LOOKUP, 200, &found.to_string()),
            ])
            .await;
            let reg = client(&mock.url);
            let mut calls = Vec::new();
            if warm {
                for (n, target) in [(1, PRICE), (2, OTHER_PRICE)] {
                    let before = reg
                        .version(&child, Version::Number(n), false)
                        .await
                        .unwrap();
                    assert_eq!(before.guid, None);
                    calls.push(("GET", target));
                    if n == learned {
                        break;
                    }
                }
            }
            let receipt = reg.register(&orders, &schema, false).await.unwrap();
            assert_eq!(receipt.version, numbered.then_some(3));
            assert_eq!(receipt.guid.as_deref(), numbered.then_some(A));
            let after = reg.version(&child, Version::Latest, false).await.unwrap();
            assert_eq!(
                (after.version, after.guid.as_deref()),
                (learned, Some(guid))
            );
            calls.extend([("POST", REGISTER), ("GET", LATEST_PRICE)]);
            // A new plan gets only the original receipt, not the preflight state.
            let result = reg
                .registration_version(&orders, &schema, false, &receipt)
                .await;
            let case = format!("numbered={numbered}, warm={warm}, learned price@{learned}");
            if learned == 1 {
                assert_stale_price(result.expect_err(&case));
            } else {
                assert_eq!(result.expect(&case), Some(3), "{case}");
                if !numbered {
                    calls.push(("POST", LOOKUP));
                }
            }
            assert_requests(&mock, &calls, &writer);
        }
    }
}

fn avro_order(field_type: &str, field: &str) -> (NewSchema, Value) {
    let text = json!({"type":"record", "name":"Order", "namespace":"shop",
        "fields":[{"name":field, "type":field_type}]})
    .to_string();
    let mut schema = NewSchema::new(SchemaType::Avro, text);
    schema.references.push(Reference {
        name: "shop.Price".into(),
        subject: "price".into(),
        version: 1,
    });
    let writer =
        json!({"schemaType":"AVRO", "schema":schema.schema, "references":schema.references});
    (schema, writer)
}

const ORDER_ID: &str = "/schemas/ids/7";

// Avro requests omit the default schemaType, even when the response includes it.
fn avro_body(schema: &NewSchema) -> Value {
    json!({"schema":schema.schema,"references":schema.references})
}

fn avro_price() -> Value {
    json!({"subject":"price", "version":1, "id":5, "schemaType":"AVRO",
        "schema":json!({"type":"record", "name":"Price", "namespace":"shop", "fields":[]}).to_string()})
}

#[track_caller]
fn assert_receipt_conflict(error: RegistryError, expected: &str) {
    assert!(
        matches!(&error, RegistryError::WriterReference(source)
        if matches!(source.as_ref(), RegistryError::WriterConflict(pin) if pin == expected)),
        "expected a conflict on {expected}, got {error:?}"
    );
}

fn incompatible_order_bindings(writer: &Value) -> [Value; 2] {
    let mut different_pin = writer.clone();
    different_pin["references"][0]["version"] = json!(2);
    let different_kind = json!({"schemaType":"JSON", "schema":r#"{"$ref":"shop.Price"}"#,
        "references":writer["references"]});
    [different_pin, different_kind]
}

/// The price child is never read while registering a cold Avro writer. A
/// later numeric read may spell the same type with the short name; that is
/// the same writer, and only a real change is a conflict. Missing compiler
/// inputs are never a contradiction.
#[tokio::test]
async fn a_cold_avro_receipt_compares_a_later_numeric_spelling_with_its_imports() {
    let orders = Subject::new("orders");
    let (schema, writer) = avro_order("shop.Price", "price");
    let body = avro_body(&schema);
    let ids = json!({"id":7});
    let [different_pin, different_kind] = incompatible_order_bindings(&writer);
    let exact = order_replies(&writer).1;
    let mut omitted = exact.clone();
    omitted.as_object_mut().unwrap().remove("schema");
    omitted.as_object_mut().unwrap().remove("references");
    for (case, reply) in [
        ("ID only", ids),
        ("numbered exact", exact),
        ("numbered omitted", omitted),
    ] {
        // Only a spelling difference with compatible bindings needs Price.
        for (read, same, fetch) in [
            (avro_order("Price", "price").1, true, true),
            (writer.clone(), true, false),
            (avro_order("Price", "cost").1, false, true),
            (different_pin.clone(), false, false),
            (different_kind.clone(), false, false),
        ] {
            let numbered = reply.get("version").is_some();
            let mock = serve(vec![
                route("POST", REGISTER, 200, &reply.to_string()),
                route("POST", LOOKUP, 200, &order_replies(&writer).1.to_string()),
                route("GET", ORDER_ID, 200, &read.to_string()),
                route("GET", PRICE, 200, &avro_price().to_string()),
            ])
            .await;
            let reg = client(&mock.url);
            let receipt = reg.register(&orders, &schema, false).await.unwrap();
            assert_eq!(receipt.version, numbered.then_some(3), "{case}");
            reg.schema_by_id(".", 7).await.unwrap();
            let result = reg
                .registration_version(&orders, &schema, false, &receipt)
                .await;
            let case = format!("{case}, read={read}");
            let mut calls = vec![("POST", REGISTER), ("GET", ORDER_ID)];
            if fetch {
                calls.push(("GET", PRICE));
            }
            if same {
                assert_eq!(result.expect(&case), Some(3), "{case}");
                if !numbered {
                    calls.push(("POST", LOOKUP));
                }
            } else {
                assert_receipt_conflict(result.expect_err(&case), "schema ID 7");
            }
            assert_requests(&mock, &calls, &body);
        }
    }
}

/// An incompatible global binding is conclusive both during the original
/// POST and when a later recovery first sees the GUID response.
#[tokio::test]
async fn a_cold_avro_receipt_rejects_incompatible_guid_bindings_before_imports() {
    let orders = Subject::new("orders");
    let (schema, writer) = avro_order("shop.Price", "price");
    let body = avro_body(&schema);
    let path = format!("/schemas/guids/{A}");
    let denied = r#"{"error_code":40301,"message":"Not authorized"}"#;
    let alias = avro_order("Price", "price").1;
    for global in incompatible_order_bindings(&writer) {
        for (before_post, numeric) in [(false, false), (false, true), (true, false)] {
            let mock = serve(vec![
                route("POST", REGISTER, 200, &json!({"id":7,"guid":A}).to_string()),
                route("GET", &path, 200, &global.to_string()),
                route("GET", ORDER_ID, 200, &alias.to_string()),
                route("GET", PRICE, 403, denied),
                route("GET", OTHER_PRICE, 403, denied),
            ])
            .await;
            let reg = client(&mock.url);
            let read = reg.schema_by_guid(A.parse().unwrap());
            let register = reg.register(&orders, &schema, false);
            let mut calls = vec![("POST", REGISTER), ("GET", path.as_str())];
            let error = if before_post {
                read.await.unwrap();
                calls.reverse();
                register.await.unwrap_err()
            } else {
                let receipt = register.await.unwrap();
                read.await.unwrap();
                if numeric {
                    // Even an ID alias needing Price cannot defer this conflict.
                    reg.schema_by_id(".", 7).await.unwrap();
                    calls.push(("GET", ORDER_ID));
                }
                reg.registration_version(&orders, &schema, false, &receipt)
                    .await
                    .unwrap_err()
            };
            assert_receipt_conflict(error, "schema GUID");
            assert_requests(&mock, &calls, &body);
        }
    }
}

/// A cached global response and the ID document can independently use the
/// short name. Neither can vouch for a different writer on the other route.
#[tokio::test]
async fn a_cold_avro_receipt_reconciles_cached_guid_spelling() {
    let orders = Subject::new("orders");
    let (schema, writer) = avro_order("shop.Price", "price");
    let body = avro_body(&schema);
    let short = avro_order("Price", "price").1;
    let changed = avro_order("Price", "cost").1;
    let path = format!("/schemas/guids/{A}");
    let (numbered, found) = order_replies(&writer);
    for (numeric, global, conflict) in [
        (Some(&short), &short, None),
        (Some(&writer), &short, None),
        (Some(&short), &writer, None),
        (Some(&writer), &writer, None),
        (Some(&short), &changed, Some("schema GUID")),
        (Some(&changed), &short, Some("schema ID 7")),
        (None, &short, None),
        (None, &changed, Some("schema GUID")),
    ] {
        // With no ID read the registration itself is the only GUID claim.
        let mut partial = json!({"id":7});
        if numeric.is_none() {
            partial["guid"] = json!(A);
        }
        for reply in [&partial, &numbered] {
            let mut routes = vec![
                route("POST", REGISTER, 200, &reply.to_string()),
                route("POST", LOOKUP, 200, &found.to_string()),
                route("GET", &path, 200, &global.to_string()),
                route("GET", PRICE, 200, &avro_price().to_string()),
            ];
            if let Some(mut doc) = numeric.cloned() {
                doc["guid"] = json!(A);
                routes.push(route("GET", ORDER_ID, 200, &doc.to_string()));
            }
            let mock = serve(routes).await;
            let reg = client(&mock.url);
            let mut plan = reg.writer_checks();
            let receipt = plan.register(&orders, &schema, false).await.unwrap();
            let mut calls = vec![("POST", REGISTER)];
            if numeric.is_some() {
                let read = reg.schema_by_id(".", 7).await.unwrap();
                assert_eq!(read.guid.as_deref(), Some(A));
                calls.push(("GET", ORDER_ID));
            }
            let cached = reg.schema_by_guid(A.parse().unwrap()).await.unwrap();
            assert_eq!(cached.schema, global["schema"]);
            calls.push(("GET", &path));
            assert_requests(&mock, &calls, &body);
            let result = if receipt.version.is_some() {
                // The registering plan also retains a cold owner watch.
                plan.registration_version(&orders, &schema, false, &receipt)
                    .await
                    .map(Some)
            } else {
                reg.registration_version(&orders, &schema, false, &receipt)
                    .await
            };
            if global != &writer || numeric.is_some_and(|doc| doc != &writer) {
                calls.push(("GET", PRICE));
            }
            let case = format!("{reply}, numeric={numeric:?}, global={global}");
            if let Some(pin) = conflict {
                assert_receipt_conflict(result.expect_err(&case), pin);
            } else {
                assert_eq!(result.expect(&case), Some(3), "{case}");
                if receipt.version.is_none() {
                    calls.push(("POST", LOOKUP));
                }
            }
            assert_requests(&mock, &calls, &body);
        }
    }
}

#[track_caller]
fn assert_denied_reference(error: RegistryError, path: &str, canary: &str) {
    assert!(
        matches!(&error, RegistryError::WriterReference(source)
        if matches!(source.as_ref(), RegistryError::Api { status: 403, code: Some(40301), url, .. }
            if url.ends_with(path))),
        "{error:?}"
    );
    assert!(error.is_auth() && !error.is_lookup_miss());
    assert!(!format!("{error} {error:?}").contains(canary));
}

#[tokio::test]
async fn a_cold_avro_receipt_preserves_a_denied_reference_and_can_retry() {
    let orders = Subject::new("orders");
    let (schema, writer) = avro_order("shop.Price", "price");
    let body = avro_body(&schema);
    let alias = avro_order("Price", "price").1;
    let denied = json!({"error_code":40301, "message":"Not authorized: private-price-contract"});
    let mut child = route("GET", PRICE, 403, &denied.to_string());
    child
        .responses
        .push_back((200, avro_price().to_string(), vec![]));
    let mock = serve(vec![
        route("POST", REGISTER, 200, r#"{"id":7}"#),
        route("POST", LOOKUP, 200, &order_replies(&writer).1.to_string()),
        route("GET", ORDER_ID, 200, &alias.to_string()),
        child,
    ])
    .await;
    let reg = client(&mock.url);
    let receipt = reg.register(&orders, &schema, false).await.unwrap();
    reg.schema_by_id(".", 7).await.unwrap();
    let mut calls = vec![("POST", REGISTER), ("GET", ORDER_ID)];
    // The alias would normally need Price. Reject a different submission
    // before contacting the child or attempting the optional lookup.
    let changed = avro_order("shop.Price", "cost").0;
    let wrong = reg
        .registration_version(&orders, &changed, false, &receipt)
        .await;
    assert!(
        matches!(&wrong, Err(RegistryError::WriterConflict(pin)) if pin == "orders"),
        "{wrong:?}"
    );
    assert_requests(&mock, &calls, &body);
    let error = reg
        .registration_version(&orders, &schema, false, &receipt)
        .await
        .unwrap_err();
    assert_denied_reference(error, PRICE, "private-price-contract");
    calls.push(("GET", PRICE));
    assert_requests(&mock, &calls, &body);
    assert_eq!(
        reg.registration_version(&orders, &schema, false, &receipt)
            .await
            .unwrap(),
        Some(3)
    );
    calls.extend([("GET", PRICE), ("POST", LOOKUP)]);
    assert_requests(&mock, &calls, &body);
}

fn avro_imports() -> (Value, Value) {
    let price = json!({"subject":"price", "id":5, "version":1, "schemaType":"AVRO",
        "references":[{"name":"shop.Currency", "subject":"currency", "version":1}],
        "schema":json!({"type":"record", "name":"Price", "namespace":"shop",
            "fields":[{"name":"currency", "type":"shop.Currency"}]}).to_string()});
    let currency = json!({"subject":"currency", "id":4, "version":1, "schemaType":"AVRO",
        "schema":json!({"type":"record", "name":"Currency", "namespace":"shop", "fields":[]}).to_string()});
    (price, currency)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AliasSource {
    Numeric,
    Lookup,
    LateNumeric {
        field: &'static str,
        lookup: &'static str,
        refill: Option<&'static str>,
    },
    ChangedLookupGuid,
}

impl AliasSource {
    fn during_lookup(self) -> bool {
        matches!(self, Self::LateNumeric { .. } | Self::ChangedLookupGuid)
    }
}

#[derive(Clone, Copy, Debug)]
enum RetryBoundary {
    Grandchild,
    FirstChild,
    NewNumericRevision,
    IncompatibleGuid(usize),
}

const DISPUTING_LOOKUP: &str = "/subjects/other";

/// Price is known before Currency is denied or the recovery is dropped.
/// Its publication isn't a removal, but the client must retain both fences.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cold_avro_receipt_retries_an_interrupted_graph_without_losing_pins() {
    for source in [
        AliasSource::Numeric,
        AliasSource::Lookup,
        AliasSource::LateNumeric {
            field: "price",
            lookup: "price",
            refill: Some("price"),
        },
    ] {
        for cancel in [false, true] {
            for removed in [None, Some(("price", PRICE)), Some(("currency", CURRENCY))] {
                check_interrupted_graph(source, cancel, removed, RetryBoundary::Grandchild).await;
            }
        }
    }
}

/// The original lookup, the late ID and any replacement GET must all
/// agree with the receipt once the grandchild becomes readable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cold_avro_receipt_rechecks_the_interrupted_numeric_alias() {
    for (field, lookup, refill) in [
        ("price", "price", None),
        ("cost", "price", None),
        ("price", "cost", None),
        ("price", "price", Some("cost")),
        ("cost", "price", Some("price")),
    ] {
        for cancel in [false, true] {
            let source = AliasSource::LateNumeric {
                field,
                lookup,
                refill,
            };
            check_interrupted_graph(source, cancel, None, RetryBoundary::Grandchild).await;
        }
    }
    for cancel in [false, true] {
        check_interrupted_graph(
            AliasSource::ChangedLookupGuid,
            cancel,
            None,
            RetryBoundary::Grandchild,
        )
        .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cold_avro_receipt_checks_the_first_interrupted_child() {
    for field in ["price", "cost"] {
        let source = AliasSource::LateNumeric {
            field,
            lookup: "price",
            refill: None,
        };
        for cancel in [false, true] {
            check_interrupted_graph(source, cancel, None, RetryBoundary::FirstChild).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cold_avro_receipt_cannot_cross_a_second_numeric_revision() {
    let source = AliasSource::LateNumeric {
        field: "price",
        lookup: "price",
        refill: Some("price"),
    };
    check_interrupted_graph(source, false, None, RetryBoundary::NewNumericRevision).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cold_avro_receipt_rechecks_a_guid_learned_by_the_interrupted_lookup() {
    let source = AliasSource::LateNumeric {
        field: "price",
        lookup: "price",
        refill: None,
    };
    for variant in [0, 1] {
        check_interrupted_graph(
            source,
            false,
            None,
            RetryBoundary::IncompatibleGuid(variant),
        )
        .await;
    }
}

async fn interrupted_graph_registry(
    source: AliasSource,
    writer: &Value,
    alias: &Value,
    refill: Option<&Value>,
    boundary: RetryBoundary,
) -> (Mock, ResponseGate, ResponseGate) {
    let lookup_alias = source == AliasSource::Lookup;
    let found = order_replies(if lookup_alias { alias } else { writer }).1;
    let (price, currency) = avro_imports();
    let (lookup, hold_lookup) = response_gate();
    let (gate, hold) = response_gate();
    let numeric = std::sync::Mutex::new(Some(alias.to_string()));
    let next = refill.unwrap_or(alias).to_string();
    let guid_path = format!("/schemas/guids/{A}");
    let global = match boundary {
        RetryBoundary::IncompatibleGuid(variant) => {
            incompatible_order_bindings(writer)[variant].to_string()
        }
        _ => String::new(),
    };
    let child = interrupted_child(boundary);
    let mock = serve_with(move |method, path, _, _| match (method, path) {
        ("POST", REGISTER) => (200, r#"{"id":7}"#.into(), vec![]),
        ("POST", LOOKUP) => {
            let mut reply = found.clone();
            let retry = source.during_lookup() && !hold_lookup();
            if retry && source == AliasSource::ChangedLookupGuid {
                reply["guid"] = json!(B);
            }
            (200, reply.to_string(), vec![])
        }
        ("GET", ORDER_ID) => {
            let initial = numeric.lock().unwrap().take();
            (200, initial.unwrap_or_else(|| next.clone()), vec![])
        }
        ("POST", DISPUTING_LOOKUP) => (200,
            r#"{"subject":"other","id":7,"version":1,"schemaType":"AVRO","schema":"\"long\"","references":[]}"#.into(),
            vec![],
        ),
        ("GET", path) if path == guid_path && !global.is_empty() => (200, global.clone(), vec![]),
        ("GET", path) if path == child && hold() => (
            403,
            r#"{"error_code":40301,"message":"Not authorized: private-import-contract"}"#.into(),
            vec![],
        ),
        ("GET", PRICE) => (200, price.to_string(), vec![]),
        ("GET", CURRENCY) => (200, currency.to_string(), vec![]),
        ("GET", "/subjects/price/versions" | "/subjects/currency/versions") => {
            (200, "[2]".into(), vec![])
        }
        _ => (400, "{}".into(), vec![]),
    })
    .await;
    (mock, lookup, gate)
}

fn interrupted_child(boundary: RetryBoundary) -> &'static str {
    if matches!(boundary, RetryBoundary::FirstChild) {
        PRICE
    } else {
        CURRENCY
    }
}

async fn check_interrupted_graph(
    source: AliasSource,
    cancel: bool,
    removed: Option<(&str, &str)>,
    boundary: RetryBoundary,
) {
    let orders = Subject::new("orders");
    let schema = avro_order("shop.Price", "price").0;
    let body = avro_body(&schema);
    let (field, reported, refill) = match source {
        AliasSource::LateNumeric {
            field,
            lookup,
            refill,
        } => (field, lookup, refill),
        _ => ("price", "price", None),
    };
    let writer = avro_order("shop.Price", reported).1;
    let alias = avro_order("Price", field).1;
    let next = refill.map(|name| avro_order("Price", name).1);
    let (mock, lookup, gate) =
        interrupted_graph_registry(source, &writer, &alias, next.as_ref(), boundary).await;
    let reg = client(&mock.url);
    let receipt = reg.register(&orders, &schema, false).await.unwrap();
    let copy = receipt.clone();
    let mut calls = vec![("POST", REGISTER)];
    if source == AliasSource::Numeric {
        reg.schema_by_id(".", 7).await.unwrap();
        calls.push(("GET", ORDER_ID));
    } else {
        calls.push(("POST", LOOKUP));
    }
    let case = format!("source={source:?}, cancel={cancel}, removed={removed:?}, {boundary:?}");
    let mut pending = Box::pin(reg.registration_version(&orders, &schema, false, &receipt));
    if source.during_lookup() {
        // Force two real registry spellings into the interrupted comparison.
        tokio::select! {
            result = &mut pending => panic!("{case}: finished early: {result:?}"),
            () = lookup.started() => {}
        }
        let observed = reg.schema_by_id(".", 7).await.unwrap();
        assert_eq!(observed.schema, alias["schema"]);
        calls.push(("GET", ORDER_ID));
        assert_requests(&mock, &calls, &body);
        lookup.release();
    }
    tokio::select! {
        result = &mut pending => panic!("{case}: finished early: {result:?}"),
        () = gate.started() => {}
    }
    let child = interrupted_child(boundary);
    calls.push(("GET", PRICE));
    if child == CURRENCY {
        calls.push(("GET", CURRENCY));
    }
    assert_requests(&mock, &calls, &body);
    // Observe an external removal either while the GET is outstanding or
    // between attempts, after the registry denied the request.
    let omit = async {
        if let Some((name, path)) = removed {
            assert_eq!(reg.versions(&Subject::new(name), false).await.unwrap(), [2]);
            calls.push(("GET", path.strip_suffix("/1").unwrap()));
        }
    };
    if cancel {
        omit.await;
        drop(pending);
        gate.release();
    } else {
        gate.release();
        assert_denied_reference(pending.await.unwrap_err(), child, "private-import-contract");
        omit.await;
    }
    if let Some(next) = next {
        // An abandoned comparison requires a new GET, not a permanent ban.
        let refreshed = reg.schema_by_id(".", 7).await.unwrap();
        assert_eq!(refreshed.schema, next["schema"]);
        calls.push(("GET", ORDER_ID));
        assert_requests(&mock, &calls, &body);
    }
    let guid_path = format!("/schemas/guids/{A}");
    let other = NewSchema::new(SchemaType::Avro, r#""long""#);
    let other_body = json!({"schema":other.schema});
    match boundary {
        RetryBoundary::IncompatibleGuid(variant) => {
            let global = reg.schema_by_guid(A.parse().unwrap()).await.unwrap();
            assert_eq!(
                global.schema,
                incompatible_order_bindings(&writer)[variant]["schema"]
            );
            calls.push(("GET", &guid_path));
        }
        RetryBoundary::NewNumericRevision => {
            let error = reg
                .lookup(&Subject::new("other"), &other, false)
                .await
                .unwrap_err();
            assert!(error.is_writer_error(), "{error:?}");
            calls.push(("POST", DISPUTING_LOOKUP));
            let refreshed = reg.schema_by_id(".", 7).await.unwrap();
            assert_eq!(refreshed.schema, alias["schema"]);
            calls.push(("GET", ORDER_ID));
        }
        _ => {}
    }
    let retry = reg
        .registration_version(&orders, &schema, false, &copy)
        .await;
    if let Some((_, path)) = removed {
        assert_stale(retry.expect_err(&case), path);
    } else if matches!(boundary, RetryBoundary::NewNumericRevision) {
        assert_receipt_conflict(retry.expect_err(&case), "schema ID 7");
        // Retry must not evict the replacement or make the cache refill it again.
        assert_eq!(
            reg.schema_by_id(".", 7).await.unwrap().schema,
            alias["schema"]
        );
    } else if matches!(boundary, RetryBoundary::IncompatibleGuid(_)) {
        assert_receipt_conflict(retry.expect_err(&case), "schema GUID");
    } else {
        if child == PRICE {
            calls.push(("GET", PRICE));
        }
        calls.push(("GET", CURRENCY));
        if field == "cost" || reported == "cost" || refill == Some("cost") {
            assert_receipt_conflict(retry.expect_err(&case), "schema ID 7");
            assert_requests(&mock, &calls, &body);
            return;
        }
        if source == AliasSource::ChangedLookupGuid {
            assert!(
                matches!(&retry, Err(RegistryError::WriterConflict(pin)) if pin == "orders@3"),
                "{case}: {retry:?}"
            );
        } else {
            assert_eq!(retry.expect(&case), Some(3), "{case}");
        }
        // Retry the missing leaf before another POST, even when the first
        // lookup was what disclosed the normalized spelling.
        calls.push(("POST", LOOKUP));
    }
    assert_bodies(&mock, &calls, |path| {
        if path == DISPUTING_LOOKUP {
            &other_body
        } else {
            &body
        }
    });
}

async fn held_order_lookup(
    status: u16,
    writer: &Value,
    alias: &Value,
    numeric: Option<&Value>,
) -> (Mock, ResponseGate) {
    let (price, currency) = avro_imports();
    let found = if status == 404 {
        json!({"error_code":40403, "message":"Schema not found"})
    } else if numeric.is_some() {
        order_replies(writer).1
    } else {
        order_replies(alias).1
    };
    let (gate, hold) = response_gate();
    // After the disputed ID, serve a corrected document on the next GET.
    let first = std::sync::Mutex::new(numeric.map(Value::to_string));
    let refill = writer.to_string();
    let target = format!("/schemas/guids/{A}");
    let short = alias.to_string();
    let mock = serve_with(move |method, path, _, _| match (method, path) {
        ("POST", REGISTER) => (200, r#"{"id":7}"#.into(), vec![]),
        ("POST", LOOKUP) => {
            hold();
            (status, found.to_string(), vec![])
        }
        ("GET", ORDER_ID) => {
            let initial = first.lock().unwrap().take();
            (200, initial.unwrap_or_else(|| refill.clone()), vec![])
        }
        ("GET", path) if path == target => (200, short.clone(), vec![]),
        ("GET", PRICE) => (200, price.to_string(), vec![]),
        ("GET", CURRENCY) => (200, currency.to_string(), vec![]),
        ("DELETE", CURRENCY) => (200, "1".into(), vec![]),
        _ => (400, "{}".into(), vec![]),
    })
    .await;
    (mock, gate)
}

// A fresh plan cannot report the disputed ID on the strength of the same
// version reply. Only another GET from the numeric endpoint clears it.
async fn check_disputed_order(reg: &RegistryClient, mock: &Mock, schema: &NewSchema) {
    let orders = Subject::new("orders");
    let blocked = reg.lookup(&orders, schema, false).await.unwrap_err();
    assert_receipt_conflict(blocked, "schema ID 7");
    assert_eq!(mock.recorded.count("GET", ORDER_ID), 1);
    let refreshed = reg.schema_by_id(".", 7).await.unwrap();
    assert_eq!(refreshed.schema, schema.schema);
    let found = reg.lookup(&orders, schema, false).await.unwrap();
    assert_eq!((found.id, found.version), (7, 3));
}

/// The first short spelling can arrive on either GET while recovery waits,
/// or in the lookup itself with no numeric read at all.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cold_avro_receipt_reconciles_evidence_during_lookup() {
    let orders = Subject::new("orders");
    let (schema, writer) = avro_order("shop.Price", "price");
    let body = avro_body(&schema);
    let alias = avro_order("Price", "price").1;
    let changed = avro_order("Price", "cost").1;
    let mut exact = writer.clone();
    exact["guid"] = json!(A);
    let guid_path = format!("/schemas/guids/{A}");
    for (status, numeric, global) in [
        (200, Some(&alias), false),
        (200, Some(&changed), false),
        (404, Some(&alias), false),
        (404, Some(&changed), false),
        (200, None, false),
        (200, Some(&exact), true),
        (404, Some(&exact), true),
    ] {
        let (mock, gate) = held_order_lookup(status, &writer, &alias, numeric).await;
        let reg = client(&mock.url);
        let receipt = reg.register(&orders, &schema, false).await.unwrap();
        assert_eq!((receipt.id, receipt.version), (7, None));
        let copy = receipt.clone();
        let mut calls = vec![("POST", REGISTER), ("POST", LOOKUP)];
        let pending = reg.registration_version(&orders, &schema, false, &receipt);
        let (result, ()) = tokio::join!(pending, async {
            gate.started().await;
            if let Some(doc) = numeric {
                let observed = reg.schema_by_id(".", 7).await.unwrap();
                assert_eq!(observed.schema, doc["schema"]);
                calls.push(("GET", ORDER_ID));
                if global {
                    assert_eq!(observed.guid.as_deref(), Some(A));
                    let cached = reg.schema_by_guid(A.parse().unwrap()).await.unwrap();
                    assert_eq!(cached.schema, alias["schema"]);
                    calls.push(("GET", &guid_path));
                }
            }
            assert_requests(&mock, &calls, &body);
            gate.release();
        });
        calls.extend([("GET", PRICE), ("GET", CURRENCY)]);
        assert_requests(&mock, &calls, &body);
        let case = format!("lookup={status}, numeric={numeric:?}, global={global}");
        if numeric == Some(&changed) {
            assert_receipt_conflict(result.expect_err(&case), "schema ID 7");
            if status == 200 {
                check_disputed_order(&reg, &mock, &schema).await;
                calls.extend([("POST", LOOKUP), ("GET", ORDER_ID), ("POST", LOOKUP)]);
            } else {
                // A miss left only a submission mismatch, not two conflicting
                // registry documents. The numeric result stays cached.
                let cached = reg.schema_by_id(".", 7).await.unwrap();
                assert_eq!(cached.schema, changed["schema"]);
            }
            assert_requests(&mock, &calls, &body);
            continue;
        }
        assert_eq!(result.expect(&case), (status == 200).then_some(3), "{case}");
        // Even when the version was unavailable, the clone must check the
        // exact transitive lease before it can make another request.
        reg.delete_version(&Subject::new("currency"), Version::Number(1), false)
            .await
            .unwrap();
        let stale = reg
            .registration_version(&orders, &schema, false, &copy)
            .await;
        assert_stale(stale.expect_err(&case), CURRENCY);
        calls.push(("DELETE", CURRENCY));
        assert_requests(&mock, &calls, &body);
    }
}

/// Import plans reuse their WriterChecks, whereas a cloned receipt can be
/// checked on a fresh plan. Both must retain the transitive version tokens.
#[tokio::test]
async fn a_cold_avro_receipt_pins_late_imports_across_plans() {
    let orders = Subject::new("orders");
    let (schema, writer) = avro_order("shop.Price", "price");
    let reply = order_replies(&writer).0;
    let writer = avro_body(&schema);
    let alias = avro_order("Price", "price").1;
    let (price, currency) = avro_imports();
    let mock = serve(vec![
        route("POST", REGISTER, 200, &reply.to_string()),
        route("GET", ORDER_ID, 200, &alias.to_string()),
        route("GET", PRICE, 200, &price.to_string()),
        route("GET", CURRENCY, 200, &currency.to_string()),
        route("DELETE", CURRENCY, 200, "1"),
    ])
    .await;
    let reg = client(&mock.url);
    let mut plan = reg.writer_checks();
    let receipt = plan.register(&orders, &schema, false).await.unwrap();
    let copy = receipt.clone();
    reg.schema_by_id(".", 7).await.unwrap();
    let wrong = reg
        .registration_version(&Subject::new("other"), &schema, false, &copy)
        .await;
    assert!(wrong.unwrap_err().is_writer_error());
    let mut calls = vec![("POST", REGISTER), ("GET", ORDER_ID)];
    assert_requests(&mock, &calls, &writer);
    assert_eq!(
        plan.registration_version(&orders, &schema, false, &receipt)
            .await
            .unwrap(),
        3
    );
    assert_eq!(
        reg.registration_version(&orders, &schema, false, &copy)
            .await
            .unwrap(),
        Some(3)
    );
    calls.extend([("GET", PRICE), ("GET", CURRENCY)]);
    assert_requests(&mock, &calls, &writer);
    reg.delete_version(&Subject::new("currency"), Version::Number(1), false)
        .await
        .unwrap();
    let stale = reg
        .registration_version(&orders, &schema, false, &copy)
        .await;
    assert_stale(stale.unwrap_err(), CURRENCY);
    calls.push(("DELETE", CURRENCY));
    assert_requests(&mock, &calls, &writer);
}

const CUSTOMERS: &str = "/subjects/customers/versions";

fn avro_customer() -> NewSchema {
    NewSchema::new(
        SchemaType::Avro,
        r#"{"type":"record","name":"shop.Customer","fields":[]}"#,
    )
}

fn assert_transfer(mock: &Mock, calls: &[(&str, &str)], orders: &Value, customers: &Value) {
    assert_bodies(mock, calls, |path| {
        if path == CUSTOMERS { customers } else { orders }
    });
}

/// Resolving Orders out of sequence must not replace the registering
/// plan's current Customer watch with the old row's new import graph.
#[tokio::test]
async fn a_cold_avro_receipt_preserves_the_next_transfer_rows_guid_watch() {
    let orders = Subject::new("orders");
    let (schema, writer) = avro_order("shop.Price", "price");
    let body = avro_body(&schema);
    let alias = avro_order("Price", "price").1;
    let customer = avro_customer();
    let customer_body = json!({"schema":customer.schema});
    let path = format!("/schemas/guids/{B}");
    let registered = json!({"id":6,"guid":B});
    for conflict in [false, true] {
        let global = if conflict {
            json!({"schema":r#"{"type":"record","name":"shop.Other","fields":[]}"#})
        } else {
            customer_body.clone()
        };
        let mock = serve(vec![
            route("POST", REGISTER, 200, &order_replies(&writer).0.to_string()),
            route("POST", CUSTOMERS, 200, &registered.to_string()),
            route("GET", &path, 200, &global.to_string()),
            route("GET", ORDER_ID, 200, &alias.to_string()),
            route("GET", PRICE, 200, &avro_price().to_string()),
        ])
        .await;
        let reg = client(&mock.url);
        let mut plan = reg.writer_checks();
        let receipt = plan.register(&orders, &schema, false).await.unwrap();
        assert_eq!(receipt.version, Some(3));
        let next = plan
            .register(&Subject::new("customers"), &customer, false)
            .await
            .unwrap();
        assert_eq!(next.guid.as_deref(), Some(B));
        reg.schema_by_guid(B.parse().unwrap()).await.unwrap();
        reg.schema_by_id(".", 7).await.unwrap();
        let result = plan
            .registration_version(&orders, &schema, false, &receipt)
            .await;
        if conflict {
            assert_receipt_conflict(result.unwrap_err(), "schema GUID");
        } else {
            assert_eq!(result.unwrap(), 3);
        }
        let calls = [
            ("POST", REGISTER),
            ("POST", CUSTOMERS),
            ("GET", path.as_str()),
            ("GET", ORDER_ID),
            ("GET", PRICE),
        ];
        assert_transfer(&mock, &calls, &body, &customer_body);
        // The veto belongs to the reused plan, not to the Orders receipt.
        assert_eq!(
            reg.registration_version(&orders, &schema, false, &receipt)
                .await
                .unwrap(),
            Some(3)
        );
        assert_transfer(&mock, &calls, &body, &customer_body);
    }
}

/// The earlier registration has no version or numeric GET. Only the reused
/// plan knows that its ID or GUID would give Currency two different writers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cold_avro_receipt_checks_late_imports_against_earlier_transfer_rows() {
    const C: &str = "03030303-0303-0303-0303-030303030303";
    for (prior, collision) in [
        (json!({"id":6}), false),
        (json!({"id":4}), true),
        (json!({"id":6,"guid":C}), false),
        (json!({"id":6,"guid":B}), true),
    ] {
        for numbered in [true, false] {
            check_transfer_receipt(&prior, collision, numbered).await;
        }
    }
}

async fn check_transfer_receipt(prior: &Value, collision: bool, numbered: bool) {
    let customer = avro_customer();
    let customer_body = json!({"schema":customer.schema});
    let orders = Subject::new("orders");
    let (schema, writer) = avro_order("shop.Price", "price");
    let body = avro_body(&schema);
    let mut alias = avro_order("Price", "price").1;
    alias["guid"] = json!(A);
    let (price, mut currency) = avro_imports();
    currency["guid"] = json!(B);
    let (gate, hold) = response_gate();
    let prior_reply = prior.to_string();
    let mock = serve_with(move |method, path, _, _| match (method, path) {
        ("POST", CUSTOMERS) => (200, prior_reply.clone(), vec![]),
        ("POST", REGISTER) if numbered => (200, order_replies(&writer).0.to_string(), vec![]),
        ("POST", REGISTER) => (200, r#"{"id":7}"#.into(), vec![]),
        ("POST", LOOKUP) if !numbered => {
            hold();
            (
                404,
                r#"{"error_code":40403,"message":"Schema not found"}"#.into(),
                vec![],
            )
        }
        ("GET", ORDER_ID) => (200, alias.to_string(), vec![]),
        ("GET", PRICE) => (200, price.to_string(), vec![]),
        ("GET", CURRENCY) => (200, currency.to_string(), vec![]),
        _ => (400, "{}".into(), vec![]),
    })
    .await;
    let reg = client(&mock.url);
    let mut plan = reg.writer_checks();
    let earlier = plan
        .register(&Subject::new("customers"), &customer, false)
        .await
        .unwrap();
    assert_eq!(earlier.version, None);
    let receipt = plan.register(&orders, &schema, false).await.unwrap();
    assert_eq!(receipt.version, numbered.then_some(3));
    let mut calls = vec![("POST", CUSTOMERS), ("POST", REGISTER)];
    if !numbered {
        calls.push(("POST", LOOKUP));
    }
    calls.push(("GET", ORDER_ID));
    let disclose = async {
        reg.schema_by_id(".", 7).await.unwrap();
        assert_transfer(&mock, &calls, &body, &customer_body);
    };
    let pending = plan.registration_version(&orders, &schema, false, &receipt);
    let result = if numbered {
        disclose.await;
        pending.await
    } else {
        // Force resolution on the miss path, not before lookup dispatch.
        let (result, ()) = tokio::join!(pending, async {
            gate.started().await;
            disclose.await;
            gate.release();
        });
        result
    };
    if collision {
        assert!(
            matches!(&result, Err(RegistryError::WriterConflict(pin)) if pin == "currency@1"),
            "customers={prior}, numbered={numbered}: {result:?}"
        );
    } else if numbered {
        assert_eq!(result.unwrap(), 3);
    } else {
        let miss = result.unwrap_err();
        assert!(
            miss.is_lookup_miss() && miss.is_schema_not_found(),
            "{miss:?}"
        );
    }
    calls.extend([("GET", PRICE), ("GET", CURRENCY)]);
    assert_transfer(&mock, &calls, &body, &customer_body);
}

/// Recovery compares the schema it is given with the one that was
/// registered: another text or other references under the same ID are not
/// the registered writer, even when nothing numeric was read.
#[tokio::test]
async fn recovery_rejects_a_changed_submission_without_a_numeric_read() {
    let orders = Subject::new("orders");
    let (schema, writer) = order_with_price();
    let mut other_text = schema.clone();
    other_text.schema = r#"{"type":"object","properties":{"price":{"$ref":"price.json"}}}"#.into();
    let no_refs = NewSchema::new(SchemaType::Json, r#"{"type":"string"}"#);
    let mut other_ref = schema.clone();
    other_ref.references[0].version = 2;
    let mut renamed = schema.clone();
    renamed.references[0].name = "other.json".into();
    let (full, mut found) = order_replies(&writer);
    found["version"] = json!(4);
    for (numbered, reply) in [(false, json!({"id":7})), (true, full)] {
        let mock = serve(vec![
            route("POST", REGISTER, 200, &reply.to_string()),
            route("POST", LOOKUP, 200, &found.to_string()),
        ])
        .await;
        let reg = client(&mock.url);
        let receipt = reg.register(&orders, &schema, false).await.unwrap();
        for (case, changed) in [
            ("text", &other_text),
            ("no references", &no_refs),
            ("version", &other_ref),
            ("name", &renamed),
        ] {
            let result = reg
                .registration_version(&orders, changed, false, &receipt)
                .await;
            assert!(
                matches!(&result, Err(RegistryError::WriterConflict(pin)) if pin == "orders"),
                "numbered={numbered} {case}: {result:?}"
            );
        }
        let mut calls = vec![("POST", REGISTER)];
        assert_requests(&mock, &calls, &writer);
        // Control: the registered schema recovers a version.
        let version = reg
            .registration_version(&orders, &schema, false, &receipt)
            .await
            .unwrap();
        assert_eq!(version, Some(if numbered { 3 } else { 4 }));
        if !numbered {
            calls.push(("POST", LOOKUP));
        }
        assert_requests(&mock, &calls, &writer);
    }
}
