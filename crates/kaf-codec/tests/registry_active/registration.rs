//! Writer replies must check the original dependency pins, even when version
//! reporting starts a fresh plan. No prepared-file proof backs these calls.
use super::*;
use kaf_testkit::registry::Mock;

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
    assert!(
        error.is_writer_error() && !error.is_lookup_miss(),
        "{error:?}"
    );
    assert!(
        matches!(&error, RegistryError::WriterReference(source)
        if matches!(source.as_ref(), RegistryError::InvalidResponse { url, message }
            if url.ends_with(PRICE) && message.contains("conflicting writers"))),
        "{error:?}"
    );
}

fn assert_requests(mock: &Mock, calls: &[(&str, &str)], writer: &Value) {
    let requests = mock.recorded.requests.lock().unwrap();
    assert_eq!(requests.len(), calls.len(), "{requests:?}");
    for (request, &(method, path)) in requests.iter().zip(calls) {
        assert!(
            request.starts_with(&format!("{method} {path} HTTP/")),
            "{request}"
        );
        let body = request.split_once("\r\n\r\n").unwrap().1;
        if method == "POST" {
            assert_eq!(serde_json::from_str::<Value>(body).unwrap(), *writer);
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

#[tokio::test]
async fn offline_registration_version_requires_the_original_dependency_pin() {
    const OTHER: &str = "/subjects/other/versions/1";
    let price = |subject| {
        json!({"subject":subject, "id":4, "guid":B, "version":1,
        "schemaType":"PROTOBUF", "schema":r#"syntax="proto3"; message Price { int32 n=1; }"#})
        .to_string()
    };
    let orders = Subject::new("orders");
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
