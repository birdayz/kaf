//! Successful HTTP responses can still be unusable active writers. These
//! fault variants surround otherwise ordinary Confluent lookup/version replies.

use std::sync::Arc;

use kaf_codec::registry::{NewSchema, Reference};
use kaf_codec::{
    Decoder, DecoderOptions, ENCRYPTED, Encoder, EncoderOptions, RegistryClient, RegistryConfig,
    RegistryError, SchemaSelector, SchemaType, Subject, Version,
};
use kaf_testkit::registry::{route, serve, serve_with};
use serde_json::{Value, json};

use kaf_testkit::registry::response_gate;

#[path = "registry_active/detached.rs"]
mod detached;
#[path = "registry_active/disclosures.rs"]
mod disclosures;
#[path = "registry_active/mixed.rs"]
mod mixed;
#[path = "registry_active/omissions.rs"]
mod omissions;
#[path = "registry_active/owner_age.rs"]
mod owner_age;
#[path = "registry_active/registration.rs"]
mod registration;
#[path = "registry_active/unnumbered.rs"]
mod unnumbered;
#[path = "registry_active/verification.rs"]
mod verification;

const A: &str = "01010101-0101-0101-0101-010101010101";
const B: &str = "02020202-0202-0202-0202-020202020202";
const LOOKUP: &str = "/subjects/orders";
const REGISTER: &str = "/subjects/orders/versions";
const NUMBERED: &str = "/subjects/orders/versions/3";
const LATEST: &str = "/subjects/orders/versions/latest";
const PIN: Version = Version::Number(3);

fn client(url: &str) -> Arc<RegistryClient> {
    Arc::new(RegistryClient::new(RegistryConfig::new(url)).unwrap())
}

fn order() -> Value {
    json!({"subject":"orders", "version":3, "id":7, "schemaType":"JSON", "schema":"{}"})
}

#[tokio::test]
async fn deleted_post_is_a_hard_writer_error_but_still_protects_the_cached_id() {
    let mut deleted = order();
    deleted["deleted"] = json!(true);
    deleted["ruleSet"] = json!({"domainRules":[{"name":"private-rule", "type":"ENCRYPT_PAYLOAD"}]});
    for op in ["lookup", "register", "recovery"] {
        let mut reply = deleted.clone();
        reply["guid"] = json!(A);
        let registration = if op == "register" {
            reply.clone()
        } else {
            json!({"id":7})
        };
        let mock = serve(vec![
            route(
                "GET",
                "/schemas/ids/7",
                200,
                r#"{"schemaType":"JSON","schema":"{}"}"#,
            ),
            route("POST", LOOKUP, 200, &reply.to_string()),
            route("POST", REGISTER, 200, &registration.to_string()),
        ])
        .await;
        let reg = client(&mock.url);
        let decoder = Decoder::new(
            Some(reg.clone()),
            DecoderOptions {
                resolve_subjects: false,
                ..Default::default()
            },
        )
        .unwrap();
        let frame = [("__value_schema_id", Some([0_u8, 0, 0, 0, 7]))];
        let payload = br#"{"city":"Berlin"}"#;
        let before = decoder
            .decode("t", &frame, payload, false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(before.value["city"], "Berlin");
        let subject = Subject::new("orders");
        let schema = NewSchema::new(SchemaType::Json, "{}");
        let err = match op {
            "lookup" => reg.lookup(&subject, &schema, false).await.unwrap_err(),
            "register" => reg.register(&subject, &schema, false).await.unwrap_err(),
            _ => {
                let r = reg.register(&subject, &schema, false).await.unwrap();
                // Optional recovery must not downgrade deleted to 'no version'.
                reg.registration_version(&subject, &schema, false, &r)
                    .await
                    .unwrap_err()
            }
        };
        assert!(
            err.is_writer_error() && !err.is_lookup_miss(),
            "{op}: {err}"
        );
        assert!(err.to_string().contains("deleted") && !format!("{err:?}").contains("private-"));
        let after = decoder
            .decode_prepared("t", &frame, payload, false)
            .unwrap()
            .unwrap();
        assert_eq!(after.value, ENCRYPTED, "{op}");
        let reqs = mock.recorded.requests.lock().unwrap();
        let paths = match op {
            "lookup" => &[LOOKUP][..],
            "register" => &[REGISTER][..],
            _ => &[REGISTER, LOOKUP][..],
        };
        assert_eq!(reqs.len(), 1 + paths.len());
        for (request, path) in reqs[1..].iter().zip(paths) {
            assert!(request.starts_with(&format!("POST {path} ")));
            let body: Value =
                serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
            assert_eq!(body, json!({"schemaType":"JSON","schema":"{}"}));
        }
    }
}

#[tokio::test]
async fn id_only_recovery_rejects_redirects_for_the_registered_writer() {
    let subject = Subject::new("orders");
    let mut schema = NewSchema::new(SchemaType::Json, r#"{"$ref":"dep.json"}"#);
    schema.references.push(Reference {
        name: "dep.json".into(),
        subject: "dep".into(),
        version: 1,
    });
    let mut reply = order();
    reply["schema"] = json!(schema.schema);
    reply["references"] = json!(schema.references);
    reply["references"][0]["subject"] = json!(":.::.private-ctx:private-dep");
    let mut unrelated = reply.clone();
    unrelated["id"] = json!(8);
    for (status, response, conflict) in [
        (200, reply, true),
        (200, unrelated, false),
        (404, json!({"error_code":404,"message":"Not Found"}), false),
    ] {
        let mock = serve(vec![
            route("POST", REGISTER, 200, r#"{"id":7}"#),
            route("POST", LOOKUP, status, &response.to_string()),
        ])
        .await;
        let reg = client(&mock.url);
        let registered = reg.register(&subject, &schema, false).await.unwrap();
        let recovered = reg
            .registration_version(&subject, &schema, false, &registered)
            .await;
        if conflict {
            let err = recovered.unwrap_err();
            assert!(matches!(err, RegistryError::WriterConflict(_)));
            assert!(!err.is_lookup_miss());
            let msg = err.to_string();
            assert!(
                msg.contains("orders@3") && msg.contains("invalid subject in schema reference")
            );
            assert!(!msg.contains("private-") && !format!("{err:?}").contains("private-"));
        } else {
            assert_eq!(recovered.unwrap(), None);
        }
        let requests = mock.recorded.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        for (request, path) in requests.iter().zip([REGISTER, LOOKUP]) {
            assert!(request.starts_with(&format!("POST {path} ")));
            let body: Value =
                serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
            assert_eq!(
                body,
                json!({"schemaType":"JSON", "schema":schema.schema,
                "references":[{"name":"dep.json", "subject":"dep", "version":1}]})
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compatibility_rechecks_the_head_or_the_explicit_pin_on_success_and_retry() {
    use std::sync::atomic::{AtomicBool, Ordering};

    #[derive(Debug, Clone, Copy)]
    enum Change {
        Delete(Version),
        DeleteSubject,
        Register(&'static str),
        ReadHead(Option<i32>),
        List(&'static [i32], bool),
        ReadNumber,
        FirstNumber,
        MissingNumber(i32),
        MissingList(bool),
        MissingLookup(i64),
        MissingCompatibility,
        Lookup,
        Owners(i32),
    }
    use Change::*;
    use Version::{Latest, Number};

    let subject = Subject::new("orders");
    let schema = NewSchema::new(SchemaType::Json, "{}");
    for (version, change, conflict) in [
        (Latest, Delete(PIN), true),
        (Latest, Delete(Latest), true),
        (Latest, DeleteSubject, true),
        (Latest, Register("orders"), true),
        (Latest, Register(":.other:orders"), false),
        (Latest, Register("other"), false),
        (PIN, Delete(PIN), true),
        (PIN, DeleteSubject, true),
        (PIN, Delete(Number(2)), false),
        (PIN, Register("orders"), false),
        // An external writer can change the active head without a local POST.
        // Warm latest=3, then observe the change while the check is pending.
        (Latest, ReadHead(Some(4)), true),
        (Latest, ReadHead(Some(3)), false),
        (Latest, ReadHead(None), true),
        (Latest, List(&[4, 1, 3], false), true),
        (Latest, List(&[2, 1], false), true),
        (Latest, List(&[], false), true),
        (Latest, List(&[3, 1, 2], false), false),
        (Latest, List(&[1, 2, 3, 4], true), false),
        (Latest, ReadNumber, true),
        (Latest, FirstNumber, true),
        (Latest, MissingNumber(3), true),
        (Latest, MissingNumber(2), false),
        (Latest, Lookup, true),
        (Latest, Owners(4), true),
        (Latest, Owners(2), false),
        (PIN, ReadHead(Some(4)), false),
        (PIN, List(&[4, 1, 3], false), false),
        (PIN, List(&[2, 1], false), true),
        // Negative evidence from a second request, with no warm version
        // slot whose invalidation could mask a missing head observation.
        (Latest, MissingList(false), true),
        (Latest, MissingList(true), true),
        (Latest, MissingLookup(40401), true),
        (Latest, MissingLookup(40403), false),
        (Latest, MissingCompatibility, true),
        (PIN, MissingList(false), true),
        (PIN, MissingList(true), true),
    ] {
        let check = format!("/compatibility/subjects/orders/versions/{version}?verbose=true");
        let warm = !matches!(
            change,
            Delete(_)
                | DeleteSubject
                | Register(_)
                | FirstNumber
                | MissingList(_)
                | MissingLookup(_)
                | MissingCompatibility
        );
        let statuses = if matches!(
            (version, change),
            (
                Latest,
                Register(_) | FirstNumber | ReadHead(Some(3)) | MissingNumber(2)
            )
        ) {
            // Include a terminal miss against the same and unrelated evidence.
            &[200, 429, 404][..]
        } else {
            &[200, 429]
        };
        for &status in statuses {
            // Refreshing Exact(3) leaves a verdict or retry valid, but it
            // contradicts an older "no versions" reply. A miss for 2 does not.
            let conflict = conflict || (status == 404 && matches!(change, ReadHead(Some(3))));
            let (gate, hold) = response_gate();
            let target = check.clone();
            let first = AtomicBool::new(warm);
            let server = serve_with(move |method, path, _, _| {
                let missing = || {
                    (
                        404,
                        r#"{"error_code":40401,"message":"Subject not found"}"#.into(),
                        vec![],
                    )
                };
                let new_head = || {
                    json!({"subject":"orders", "version":4, "id":8,
                    "schemaType":"JSON", "schema":r#"{"type":"string"}"#})
                };
                let value = match (method, path, change) {
                    ("POST", p, _) if p == target => {
                        if hold() {
                            match status {
                                429 => {
                                    return (
                                        429,
                                        "{}".into(),
                                        vec![("Retry-After".into(), "0".into())],
                                    );
                                }
                                404 => return missing(),
                                _ => {}
                            }
                        }
                        json!({"is_compatible":true})
                    }
                    ("GET", LATEST, _) if first.swap(false, Ordering::SeqCst) => order(),
                    ("GET", LATEST, ReadHead(Some(3))) => order(),
                    ("GET", LATEST, ReadHead(None))
                    | ("GET", REGISTER, MissingList(false))
                    | ("GET", "/subjects/orders/versions?deleted=true", MissingList(true))
                    | ("POST", LOOKUP, MissingLookup(40401))
                    | ("POST", "/compatibility/subjects/orders/versions/latest?verbose=true&normalize=true", MissingCompatibility) => return missing(),
                    ("POST", LOOKUP, MissingLookup(40403)) => {
                        return (404, r#"{"error_code":40403,"message":"Schema not found"}"#.into(), vec![]);
                    }
                    ("GET", REGISTER, List(numbers, false))
                    | ("GET", "/subjects/orders/versions?deleted=true", List(numbers, true)) => {
                        json!(numbers)
                    }
                    ("GET", LATEST, ReadHead(Some(4)))
                    | ("GET", "/subjects/orders/versions/4", ReadNumber | FirstNumber)
                    | ("POST", LOOKUP, Lookup) => new_head(),
                    ("GET", p, MissingNumber(n)) if p == format!("{REGISTER}/{n}") => {
                        return (
                            404,
                            r#"{"error_code":40402,"message":"Version not found"}"#.into(),
                            vec![],
                        );
                    }
                    ("GET", "/schemas/ids/8/versions", Owners(n)) => {
                        json!([{"subject":"orders", "version":n}])
                    }
                    ("DELETE", NUMBERED | LATEST, Delete(_)) => json!(3),
                    ("DELETE", "/subjects/orders/versions/2", Delete(_)) => json!(2),
                    ("DELETE", LOOKUP, DeleteSubject) => json!([1, 2, 3]),
                    ("POST", p, Register(name)) if p == format!("/subjects/{name}/versions") => {
                        json!({"id":8,"version":if status == 404 {1} else {4}})
                    }
                    _ => return (400, "{}".into(), vec![]),
                };
                (200, value.to_string(), vec![])
            })
            .await;
            let reg = client(&server.url);
            if warm {
                assert_eq!(
                    reg.version(&subject, Latest, false).await.unwrap().version,
                    3
                );
            }
            let (result, ()) = tokio::join!(
                reg.check_compatibility(&subject, version, &schema, false),
                async {
                    gate.started().await;
                    match change {
                        Delete(v) => {
                            reg.delete_version(&subject, v, false).await.unwrap();
                        }
                        DeleteSubject => {
                            reg.delete_subject(&subject, false).await.unwrap();
                        }
                        ReadHead(expected) => {
                            let head = reg.version(&subject, Latest, false).await;
                            if let Some(n) = expected {
                                assert_eq!(head.unwrap().version, n);
                            } else {
                                assert!(head.unwrap_err().is_subject_not_found());
                            }
                        }
                        List(numbers, deleted) => {
                            assert_eq!(reg.versions(&subject, deleted).await.unwrap(), numbers);
                        }
                        ReadNumber | FirstNumber => {
                            reg.version(&subject, Number(4), false).await.unwrap();
                        }
                        MissingNumber(n) => {
                            let error = reg.version(&subject, Number(n), false).await.unwrap_err();
                            assert_eq!(error.error_code(), Some(40402));
                        }
                        MissingList(deleted) => {
                            let error = reg.versions(&subject, deleted).await.unwrap_err();
                            assert!(error.is_subject_not_found());
                        }
                        MissingLookup(code) => {
                            let error = reg.lookup(&subject, &schema, false).await.unwrap_err();
                            assert_eq!(error.error_code(), Some(code));
                        }
                        MissingCompatibility => {
                            let error = reg
                                .check_compatibility(&subject, Latest, &schema, true)
                                .await
                                .unwrap_err();
                            assert!(error.is_subject_not_found());
                        }
                        Lookup => {
                            let new = NewSchema::new(SchemaType::Json, r#"{"type":"string"}"#);
                            reg.lookup(&subject, &new, false).await.unwrap();
                        }
                        Owners(n) => {
                            assert_eq!(reg.subjects_for_id(".", 8).await.unwrap()[0].version, n);
                        }
                        Register(name) => {
                            let new = NewSchema::new(SchemaType::Json, r#"{"type":"string"}"#);
                            reg.register(&Subject::parse(name, None), &new, false)
                                .await
                                .unwrap();
                        }
                    }
                    gate.release();
                }
            );
            let case = format!("orders@{version}, {change:?}, status={status}");
            if conflict {
                assert!(
                    matches!(result, Err(RegistryError::WriterConflict(_))),
                    "{case}: {result:?}"
                );
            } else if status == 404 {
                assert!(result.unwrap_err().is_subject_not_found(), "{case}");
            } else {
                assert!(result.unwrap().is_compatible, "{case}");
            }
            let expected = 1 + usize::from(status == 429 && !conflict);
            assert_eq!(server.recorded.count("POST", &check), expected, "{case}");
            assert_eq!(
                server.recorded.requests.lock().unwrap().len(),
                expected + 1 + usize::from(warm),
                "{case}"
            );
        }
    }
}

// Preflight itself establishes AtLeast(3) via the historical import. This
// must not stale the check, but the first exact head can reveal removal of
// a higher version, even if it happens to be the very same number 3.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compatibility_rechecks_the_head_after_a_cold_same_subject_import() {
    const CHECK: &str = "/compatibility/subjects/orders/versions/latest?verbose=true";
    let subject = Subject::new("orders");
    let mut schema = NewSchema::new(
        SchemaType::Protobuf,
        r#"syntax="proto3"; import "past.proto"; message Order { Past previous = 1; }"#,
    );
    schema.references.push(Reference {
        name: "past.proto".into(),
        subject: "orders".into(),
        version: 3,
    });
    for (path, head) in [
        (None, 3),
        (Some(LATEST), 3),
        (Some(REGISTER), 3),
        (Some(LATEST), 4),
    ] {
        for retry in [false, true] {
            let (gate, hold) = response_gate();
            let server = serve_with(move |method, target, _, _| {
                let reply = match (method, target) {
                    ("GET", NUMBERED | LATEST) => {
                        let n = if target == NUMBERED { 3 } else { head };
                        let text = if n == 3 {
                            r#"syntax="proto3"; message Past { string id = 1; }"#
                        } else {
                            r#"syntax="proto3"; message Recent { int32 id = 1; }"#
                        };
                        json!({"subject":"orders","version":n,"id":n + 4,"schemaType":"PROTOBUF","schema":text})
                    }
                    ("GET", REGISTER) => json!([3]),
                    ("POST", CHECK) => {
                        if hold() && retry {
                            return (429, "{}".into(), vec![("Retry-After".into(), "0".into())]);
                        }
                        json!({"is_compatible":true})
                    }
                    _ => return (400, "{}".into(), vec![]),
                };
                (200, reply.to_string(), vec![])
            }).await;
            let reg = client(&server.url);
            let (result, ()) = tokio::join!(
                reg.check_compatibility(&subject, Version::Latest, &schema, false),
                async {
                    gate.started().await;
                    if path == Some(REGISTER) {
                        assert_eq!(reg.versions(&subject, false).await.unwrap(), [3]);
                    } else if path == Some(LATEST) {
                        assert_eq!(
                            reg.version(&subject, Version::Latest, false)
                                .await
                                .unwrap()
                                .version,
                            head
                        );
                    }
                    gate.release();
                }
            );
            let expected = 1 + usize::from(retry && path.is_none());
            assert_eq!(server.recorded.count("POST", CHECK), expected);
            assert_eq!(server.recorded.count("GET", NUMBERED), 1);
            assert_eq!(
                server.recorded.requests.lock().unwrap().len(),
                expected + 1 + usize::from(path.is_some())
            );
            if path.is_none() {
                assert!(result.unwrap().is_compatible);
            } else {
                assert!(
                    matches!(result, Err(RegistryError::WriterConflict(_))),
                    "{path:?}, {head}, {retry}: {result:?}"
                );
            }
        }
    }
}

#[tokio::test]
async fn reporting_a_version_requires_the_original_registration_and_owner() {
    let orders = Subject::new("orders");
    let schema = NewSchema::new(SchemaType::Json, "{}");
    for version in [None, Some(3)] {
        let summary = version.map_or_else(|| json!({"id":7}), |v| json!({"id":7,"version":v}));
        let mock = serve(vec![
            route("POST", REGISTER, 200, &summary.to_string()),
            route(
                "POST",
                LOOKUP,
                404,
                r#"{"error_code":40403,"message":"not found"}"#,
            ),
            route("DELETE", NUMBERED, 200, "3"),
            route("DELETE", "/subjects/orders/versions/2", 200, "2"),
        ])
        .await;
        let reg = client(&mock.url);
        let registration = reg.register(&orders, &schema, false).await.unwrap();
        assert_eq!(serde_json::to_value(&registration).unwrap(), summary);
        let serialized = serde_json::from_value(summary).unwrap();
        let mut changed = registration.clone();
        changed.version = Some(6);
        for untrusted in [&serialized, &changed] {
            assert!(matches!(
                reg.registration_version(&orders, &schema, false, untrusted)
                    .await,
                Err(RegistryError::WriterConflict(_))
            ));
        }
        if version.is_some() {
            reg.delete_version(&orders, Version::Number(2), false)
                .await
                .unwrap();
        }
        assert_eq!(
            reg.registration_version(&orders, &schema, false, &registration)
                .await
                .unwrap(),
            version
        );
        reg.delete_version(&orders, PIN, false).await.unwrap();
        // Deleting between POST and reporting invalidates even an ID-only
        // response. No new binding may turn a recovery miss into success.
        assert!(matches!(
            reg.registration_version(&orders, &schema, false, &registration)
                .await,
            Err(RegistryError::WriterConflict(_))
        ));
        assert_eq!(
            mock.recorded.count("POST", LOOKUP),
            usize::from(version.is_none())
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn id_only_file_encoders_retain_the_owner_during_alias_reads_and_encoding() {
    let orders = Subject::new("orders");
    let schema = NewSchema::new(SchemaType::Json, "{}");
    for deleted in [orders.clone(), Subject::new("other")] {
        let (gate, hold) = response_gate();
        let mock = serve_with(move |method, path, _, _| {
            let reply = match (method, path) {
                ("POST", REGISTER) => json!({"id":7}),
                ("GET", "/schemas/ids/7") => {
                    hold();
                    json!({"schemaType":"JSON", "schema":"{}"})
                }
                ("DELETE", NUMBERED | "/subjects/other/versions/3") => json!(3),
                _ => return (400, "{}".into(), vec![]),
            };
            (200, reply.to_string(), vec![])
        })
        .await;
        let reg = client(&mock.url);
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let (pending, ()) = tokio::join!(
            enc.from_file("t", &schema, Some(orders.clone()), true, false, None),
            async {
                gate.started().await;
                reg.delete_version(&deleted, PIN, false).await.unwrap();
                gate.release();
            }
        );
        let error = if deleted == orders {
            pending.unwrap_err()
        } else {
            let writer = pending.unwrap();
            enc.encode(&writer, &json!({})).unwrap();
            reg.delete_version(&orders, PIN, false).await.unwrap();
            enc.encode(&writer, &json!({})).unwrap_err()
        };
        assert!(
            matches!(error.registry(), Some(RegistryError::InvalidResponse { url, .. })
            if url.ends_with(REGISTER)),
            "{error}"
        );
        assert_eq!(mock.recorded.count("POST", REGISTER), 1);
        assert_eq!(mock.recorded.count("GET", "/schemas/ids/7"), 1);
        assert_eq!(mock.recorded.count("POST", LOOKUP), 0);
    }
}

#[tokio::test]
async fn only_inclusive_reads_can_use_a_deleted_version_and_active_retries_fetch_again() {
    let mut deleted = order();
    deleted["deleted"] = json!(true);
    let parent = json!({"schemaType":"JSON", "schema":r#"{"$ref":"order.json"}"#,
        "references":[{"name":"order.json", "subject":"orders", "version":3}]});
    for op in ["browse", "selector", "dependency"] {
        let mut versions = route("GET", NUMBERED, 200, &deleted.to_string());
        versions
            .responses
            .push_back((200, deleted.to_string(), vec![]));
        versions
            .responses
            .push_back((200, order().to_string(), vec![]));
        let mock = serve(vec![
            versions,
            route(
                "GET",
                "/schemas/ids/7",
                200,
                r#"{"schemaType":"JSON","schema":"{}"}"#,
            ),
            route("GET", "/schemas/ids/8", 200, &parent.to_string()),
        ])
        .await;
        let reg = client(&mock.url);
        let subject = Subject::new("orders");
        assert!(reg.version(&subject, PIN, true).await.unwrap().deleted);
        if op == "browse" {
            let err = reg.version(&subject, PIN, false).await.unwrap_err();
            assert!(
                matches!(err, RegistryError::InvalidResponse { .. }),
                "{err}"
            );
            assert!(err.to_string().contains("deleted"));
        } else {
            let enc = Encoder::new(reg.clone(), EncoderOptions::default());
            let selector = if op == "selector" {
                SchemaSelector::parse("orders@3", None).unwrap()
            } else {
                SchemaSelector::Id(8)
            };
            let err = enc.resolve("t", &selector, false, None).await.unwrap_err();
            assert!(
                matches!(err.registry(), Some(RegistryError::InvalidResponse { .. })),
                "{op}: {err}"
            );
            assert!(err.to_string().contains("deleted"));
            let ok = enc.resolve("t", &selector, false, None).await.unwrap();
            let expected = if op == "selector" { 7 } else { 8 };
            assert_eq!(ok.info.id, Some(expected));
            assert_eq!(
                enc.encode(&ok, &json!({})).unwrap().bytes[4],
                expected as u8
            );
        }
        let good = reg.version(&subject, PIN, false).await.unwrap();
        assert!(!good.deleted);
        assert!(Arc::ptr_eq(
            &good,
            &reg.version(&subject, PIN, false).await.unwrap()
        ));
        let reqs = mock.recorded.requests.lock().unwrap();
        let reads: Vec<_> = reqs
            .iter()
            .filter(|req| req.starts_with("GET /subjects/"))
            .map(|req| req.split_whitespace().nth(1).unwrap())
            .collect();
        assert_eq!(
            reads,
            [
                "/subjects/orders/versions/3?deleted=true",
                NUMBERED,
                NUMBERED
            ],
            "{op}"
        );
    }
}

#[tokio::test]
async fn post_guid_does_not_replace_a_guidless_numbered_reply_or_disappear_behind_it() {
    for register in [false, true] {
        let mut first = order();
        first["guid"] = json!(A);
        let mut conflicting = order();
        conflicting["guid"] = json!(B);
        let mock = serve(vec![
            route(
                "POST",
                if register { REGISTER } else { LOOKUP },
                200,
                &first.to_string(),
            ),
            route("GET", NUMBERED, 200, &order().to_string()),
            route("GET", LATEST, 200, &conflicting.to_string()),
        ])
        .await;
        let reg = client(&mock.url);
        let subject = Subject::new("orders");
        let schema = NewSchema::new(SchemaType::Json, "{}");
        if register {
            reg.register(&subject, &schema, false).await.unwrap();
        } else {
            reg.lookup(&subject, &schema, false).await.unwrap();
        }
        assert_eq!(reg.version(&subject, PIN, false).await.unwrap().guid, None);
        let err = reg
            .version(&subject, Version::Latest, false)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("conflicting writers"), "{err}");
        let calls = mock.recorded.requests.lock().unwrap();
        assert_eq!(calls.len(), 3);
        assert!(calls[1].starts_with(&format!("GET {NUMBERED} ")));
        assert!(calls[2].starts_with(&format!("GET {LATEST} ")));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delayed_post_verifies_against_its_original_subject_generation() {
    let (gate, hold) = response_gate();
    let mock = serve_with(move |method, path, _, _| {
        let mut value = order();
        value["guid"] = json!(match (method, path) {
            ("GET", LATEST) => A,
            ("GET", NUMBERED) => B,
            ("POST", LOOKUP) => {
                hold();
                B
            }
            ("DELETE", LOOKUP) => return (200, "[3]".into(), vec![]),
            _ => return (400, "{}".into(), vec![]),
        });
        (200, value.to_string(), vec![])
    })
    .await;
    let client = client(&mock.url);
    let subject = Subject::new("orders");
    let schema = NewSchema::new(SchemaType::Json, "{}");
    client
        .version(&subject, Version::Latest, false)
        .await
        .unwrap();
    let (late, ()) = tokio::join!(client.lookup(&subject, &schema, false), async {
        gate.started().await;
        client.delete_subject(&subject, false).await.unwrap();
        let new = client.version(&subject, PIN, false).await.unwrap();
        assert_eq!(new.guid.as_deref(), Some(B));
        gate.release();
    });
    assert!(
        matches!(late, Err(RegistryError::WriterConflict(_))),
        "{late:?}"
    );
    assert_eq!(
        client
            .lookup(&subject, &schema, false)
            .await
            .unwrap()
            .guid
            .as_deref(),
        Some(B)
    );
}

#[tokio::test]
async fn an_omitted_registration_writer_may_be_normalized_on_its_first_get() {
    let file = NewSchema::new(
        SchemaType::Avro,
        r#"{"type":"record","name":"shop.Order","fields":[]}"#,
    );
    let text = r#"{"type":"record","name":"Order","namespace":"shop","fields":[]}"#;
    let reply = json!({"subject":"orders","id":7,"version":3,"schema":text});
    for as_child in [false, true] {
        let mock = serve(vec![
            route("POST", REGISTER, 200, r#"{"id":7,"version":3}"#),
            route("GET", NUMBERED, 200, &reply.to_string()),
        ])
        .await;
        let reg = client(&mock.url);
        let subject = Subject::new("orders");
        reg.register(&subject, &file, false).await.unwrap();
        if as_child {
            let docs = reg
                .resolve_references(
                    &[Reference {
                        name: "shop.Order".into(),
                        subject: "orders".into(),
                        version: 3,
                    }],
                    ".",
                )
                .await
                .unwrap();
            assert_eq!(docs[0].info.schema, text);
        }
        assert_eq!(
            reg.version(&subject, PIN, false).await.unwrap().schema,
            text
        );
        assert_eq!(mock.recorded.requests.lock().unwrap().len(), 2);
    }
}
