//! A browser and a codec can share a registry client. Inspecting a binding
//! must not publish a disputed alias or make a failed read permanent.
use std::sync::Arc;

use kaf_codec::registry::{NewSchema, Reference, SchemaInspection};
use kaf_codec::{
    Decoder, DecoderOptions, ENCRYPTED, Encoder, RegistryClient, RegistryError, SchemaSelector,
    SchemaType, Subject, Version, wire,
};
use kaf_testkit::registry::{response_gate, route, serve, serve_with};
use serde_json::{Value, json};

#[path = "common/registry.rs"]
mod registry;
use registry::{client, encoder};

const G: &str = "01010101-0101-0101-0101-010101010101";
const GLOBAL: &str = "/schemas/guids/01010101-0101-0101-0101-010101010101";
const LOCAL: &str = "/schemas/ids/7";

fn protected(mut reply: Value) -> String {
    reply["ruleSet"] = json!({"encodingRules":[{"name":"private","type":"ENCRYPT_PAYLOAD","mode":"WRITEREAD","kind":"TRANSFORM"}]});
    reply.to_string()
}

async fn assert_protected(reg: Arc<RegistryClient>) {
    let decoder = Decoder::new(
        Some(reg),
        DecoderOptions {
            resolve_subjects: false,
            ..Default::default()
        },
    )
    .unwrap();
    let frame = [(wire::VALUE_SCHEMA_ID_HEADER, Some([0u8, 0, 0, 0, 7]))];
    let decoded = decoder
        .decode("t", &frame, &[0], false)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decoded.value, ENCRYPTED);
    assert_eq!(decoded.schema.unwrap().encrypted, ["$"]);
}

#[tokio::test]
async fn an_invalid_numeric_binding_is_not_followed_or_cached_but_its_rule_survives() {
    let bad = protected(json!({"schema":"\"int\"", "references":[
        {"name":"D","subject":":.::.other:dep","version":1}
    ]}));
    let mut replies = route("GET", LOCAL, 200, &bad);
    replies
        .responses
        .push_back((200, r#"{"schema":"\"int\""}"#.into(), vec![]));
    let server = serve(vec![replies]).await;
    let reg = client(&server);
    let err = reg.schema_by_id(".", 7).await.unwrap_err();
    assert!(
        matches!(err, RegistryError::InvalidResponse { ref message, .. } if message.contains("invalid subject in schema reference")),
        "{err}"
    );
    assert_eq!(reg.schema_by_id(".", 7).await.unwrap().schema, r#""int""#);
    assert_protected(reg).await;
    assert_eq!(server.recorded.count("GET", LOCAL), 2);
    assert_eq!(server.recorded.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn numeric_inspection_checks_existing_guid_authority_and_retries_only_the_disputed_id() {
    let writer = json!({"guid":G,"schema":"\"int\""});
    for cached in [false, true] {
        for denied in [false, true] {
            let mut local = route(
                "GET",
                LOCAL,
                200,
                &protected(json!({"guid":G,"schema":"\"string\""})),
            );
            local.responses.push_back((200, writer.to_string(), vec![]));
            let global = if denied {
                route(
                    "GET",
                    GLOBAL,
                    403,
                    r#"{"error_code":40301,"message":"Forbidden"}"#,
                )
            } else {
                route("GET", GLOBAL, 200, &writer.to_string())
            };
            let server = serve(vec![
                local,
                global,
                route("GET", "/schemas/ids/8", 200, &writer.to_string()),
            ])
            .await;
            let reg = client(&server);
            if cached {
                // No authoritative GUID read yet: this inspection alone does not bind G.
                assert_eq!(
                    reg.schema_by_id(".", 7).await.unwrap().schema,
                    r#""string""#
                );
                assert_eq!(server.recorded.count("GET", GLOBAL), 0);
            }
            if denied {
                encoder(&reg)
                    .resolve(
                        "t",
                        &SchemaSelector::parse("id:8", None).unwrap(),
                        false,
                        None,
                    )
                    .await
                    .unwrap();
            } else {
                assert!(
                    reg.schema_by_guid(G.parse().unwrap())
                        .await
                        .unwrap()
                        .id
                        .is_none()
                );
            }
            let err = if cached {
                reg.schema_by_id_any_context(7).await.unwrap_err()
            } else {
                reg.schema_by_id(".", 7).await.unwrap_err()
            };
            assert!(
                matches!(err, RegistryError::InvalidResponse { ref message, .. } if message.contains("conflicting writers for the same schema GUID")),
                "{err}"
            );
            assert_eq!(server.recorded.count("GET", LOCAL), 1);
            assert_eq!(server.recorded.count("GET", GLOBAL), 1);
            let corrected = reg.schema_by_id(".", 7).await.unwrap();
            assert_eq!(corrected.schema, r#""int""#);
            assert_eq!(corrected.guid.as_deref(), Some(G));
            assert_protected(reg).await;
            assert_eq!(server.recorded.count("GET", LOCAL), 2);
        }
    }
}

fn avro(name: &str, ty: &str) -> String {
    json!({"type":"record","name":name,"fields":[{"name":"n","type":ty}]}).to_string()
}

#[tokio::test]
async fn browsing_a_local_writer_does_not_assign_a_global_imports_owner() {
    let root = json!({"guid":G,"schema":avro("R", "D"),"references":[
        {"name":"D","subject":"dep","version":1}
    ]})
    .to_string();
    let a = "/contexts/.a/schemas/ids/7";
    let b = "/contexts/.b/schemas/ids/7";
    let dep = "/subjects/:.b:dep/versions/1";
    let server = serve(vec![
        route("GET", GLOBAL, 200, &root),
        route("GET", a, 200, &root),
        route("GET", b, 200, &root),
        route(
            "GET",
            dep,
            200,
            &json!({"subject":":.b:dep","id":1,"version":1,"schema":avro("D","int")}).to_string(),
        ),
    ])
    .await;
    let mut config = kaf_codec::RegistryConfig::new(&server.url);
    config.context = ".b".into();
    let reg = Arc::new(RegistryClient::new(config).unwrap());
    let global = reg.schema_by_guid(G.parse().unwrap()).await.unwrap();
    assert!(global.id.is_none());
    let pending = reg.inspect_id(".a", 7).await.unwrap();
    assert_eq!(pending.id(), Some(7));
    assert_eq!(server.recorded.requests.lock().unwrap().len(), 2);

    let enc = encoder(&reg);
    let writer = enc
        .resolve("t", &SchemaSelector::Id(7), false, None)
        .await
        .unwrap();
    let value = json!({"n":{"n":3}});
    assert_eq!(enc.encode(&writer, &value).unwrap().bytes, [6]);
    assert!(
        matches!(pending.details().await, Err(RegistryError::InvalidResponse { ref message, .. }) if message.contains("schema GUID"))
    );
    assert!(reg.schema_by_id(".a", 7).await.is_err());
    assert_eq!(enc.encode(&writer, &value).unwrap().bytes, [6]);
    for (path, count) in [(GLOBAL, 1), (a, 2), (b, 1), (dep, 1)] {
        assert_eq!(server.recorded.count("GET", path), count, "{path}");
    }
    let requests = server.recorded.requests.lock().unwrap().clone();
    assert_eq!(requests.len(), 5, "{requests:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inspection_does_not_mix_an_old_subject_list_with_a_new_revision() {
    for deletion in [false, true] {
        check_inspection_revision(deletion, None).await;
    }
}

#[tokio::test(start_paused = true)]
async fn inspection_rechecks_the_numeric_writer_when_the_owner_budget_expires() {
    let budget = std::time::Duration::from_secs(1);
    kaf_testkit::registry::with_manual_time(check_inspection_revision(false, Some(budget))).await;
}

async fn check_inspection_revision(deletion: bool, budget: Option<std::time::Duration>) {
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::time::{self, Duration, Instant};

    const LIST: &str = "/schemas/ids/7/versions";
    let (gate, hold) = response_gate();
    let started = Arc::new(tokio::sync::Notify::new());
    let signal = started.clone();
    let changed = AtomicBool::new(false);
    let server = serve_with(move |method, path, _, _| {
        let response = match (method, path) {
            ("GET", LOCAL) => {
                let ty = if changed.load(Ordering::SeqCst) {
                    "string"
                } else {
                    "int"
                };
                json!({"guid":G,"schema":format!(r#""{ty}""#)})
            }
            ("GET", GLOBAL) => {
                changed.store(!deletion, Ordering::SeqCst);
                let ty = if deletion { "int" } else { "string" };
                json!({"id":7,"guid":G,"schema":format!(r#""{ty}""#)})
            }
            ("GET", LIST) if budget.is_some() && !changed.load(Ordering::SeqCst) => {
                signal.notify_one();
                return kaf_testkit::registry::stall_reply();
            }
            ("GET", LIST) if budget.is_none() && hold() => json!([{"subject":"old","version":1}]),
            ("GET", LIST) => json!([{"subject":"new","version":2}]),
            ("DELETE", "/subjects/old") => json!([1]),
            _ => return (400, "{}".into(), vec![]),
        };
        (200, response.to_string(), vec![])
    })
    .await;
    let reg = client(&server);
    let guid = G.parse().unwrap();
    let pending = if deletion {
        reg.inspect_guid(guid, ".").await.unwrap()
    } else {
        reg.inspect_id_with_fallback(".", 7).await.unwrap()
    };
    let start = Instant::now();
    let (stale, ()) = tokio::join!(pending.details_within(budget), async {
        if budget.is_some() {
            started.notified().await;
        } else {
            gate.started().await;
        }
        if deletion {
            reg.delete_subject(&Subject::new("old"), false)
                .await
                .unwrap();
        } else {
            assert!(reg.inspect_guid(guid, ".").await.is_err());
            assert_eq!(
                reg.schema_by_id(".", 7).await.unwrap().schema,
                r#""string""#
            );
        }
        if let Some(budget) = budget {
            // No list reply: only expiry can end this request.
            assert_eq!(start.elapsed(), Duration::ZERO);
            time::advance(budget + Duration::from_millis(1)).await;
        } else {
            gate.release();
        }
    });
    let expected = if deletion {
        "subjects may have changed"
    } else {
        "conflicting writers"
    };
    assert!(
        matches!(stale, Err(RegistryError::InvalidResponse { ref message, .. }) if message.contains(expected))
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
    assert_eq!((owners[0].subject.as_str(), owners[0].version), ("new", 2));
    assert_eq!(server.recorded.count("GET", LIST), 2);
    assert_eq!(
        server.recorded.count("GET", LOCAL),
        if deletion { 1 } else { 2 }
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn history_misses_retire_held_and_pending_writers_only_for_the_missing_version() {
    use std::sync::atomic::{AtomicBool, Ordering};

    const LATEST: &str = "/subjects/orders/versions/latest";
    for (number, code, removed) in [
        (None, 40401, true),
        (Some(3), 40401, true),
        (Some(3), 40402, true),
        (Some(3), 40406, true),
        (Some(2), 40402, false),
        (Some(3), 404, false),
        (Some(3), 40403, false),
        (None, 404, false),
    ] {
        let history = format!(
            "/subjects/orders/versions{}?deleted=true",
            number.map_or_else(String::new, |n| format!("/{n}"))
        );
        let (gate, hold) = response_gate();
        let warm = AtomicBool::new(false);
        let server = serve_with(move |method, path, _, _| {
            let reply = match (method, path) {
                ("GET", LOCAL) => json!({"schema":r#""int""#}),
                ("GET", LATEST) => {
                    if warm.swap(true, Ordering::SeqCst) {
                        hold();
                    }
                    json!({"subject":"orders","version":3,"id":7,"schema":r#""int""#})
                }
                ("GET", p) if p == history => {
                    return (404, json!({"error_code":code}).to_string(), vec![]);
                }
                _ => return (400, "{}".into(), vec![]),
            };
            (200, reply.to_string(), vec![])
        })
        .await;
        let reg = client(&server);
        let subject = Subject::new("orders");
        let enc = Encoder::new(reg.clone(), Default::default());
        let selector = SchemaSelector::parse("orders", None).unwrap();
        let resolve = || enc.resolve("orders", &selector, false, None);
        // Latest leaves the numbered history route uncached.
        let held = resolve().await.unwrap();
        enc.encode(&held, &json!(1)).unwrap();
        let (pending, ()) = tokio::join!(resolve(), async {
            gate.started().await;
            let error = match number {
                Some(n) => reg
                    .version(&subject, Version::Number(n), true)
                    .await
                    .unwrap_err(),
                None => reg.versions(&subject, true).await.unwrap_err(),
            };
            assert_eq!(error.error_code(), Some(code));
            gate.release();
        });
        let encoded = enc.encode(&held, &json!(1));
        if removed {
            for err in [pending.unwrap_err(), encoded.unwrap_err()] {
                assert!(
                    err.to_string().contains("conflicting writers"),
                    "{number:?} {code}: {err}"
                );
            }
        } else {
            pending.unwrap();
            encoded.unwrap();
        }
    }
}

const ORDER_FRAME: &[u8] = &[0, 0, 0, 0, 7, 2];

fn prepared_owner(decoder: &Decoder) -> Option<(String, i32)> {
    let row = decoder
        .decode_prepared::<&str, &[u8]>("orders", &[], ORDER_FRAME, false)
        .unwrap()
        .unwrap();
    assert_eq!(row.value, 1);
    let schema = row.schema.unwrap();
    schema.subject.zip(schema.version)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn observed_removals_retire_cached_and_pending_owners_without_retiring_the_writer() {
    use std::sync::atomic::{AtomicBool, Ordering};

    const OWNERS: &str = "/schemas/ids/7/versions";
    const VERSIONS: &str = "/subjects/orders-value/versions";
    for (evidence, pending) in [
        "omitted",
        "missing subject",
        "missing version",
        "purged subject",
        "purged version",
        "deleted",
        "unchanged",
        "history",
    ]
    .into_iter()
    .flat_map(|case| [(case, false), (case, true)])
    {
        let removed = !matches!(evidence, "unchanged" | "history");
        let (gate, hold) = response_gate();
        let changed = AtomicBool::new(false);
        let server = serve_with(move |method, path, _, _| {
            let reply = match (method, path) {
                ("GET", LOCAL) => json!({"schema":r#""int""#}),
                ("GET", OWNERS) => {
                    let mut owners = vec![json!({"subject":"backup","version":3})];
                    if !changed.load(Ordering::Acquire) {
                        owners.push(json!({"subject":"orders-value","version":1}));
                    }
                    if pending {
                        hold();
                    }
                    json!(owners)
                }
                ("GET", VERSIONS | "/subjects/orders-value/versions?deleted=true") => {
                    changed.store(removed, Ordering::Release);
                    match evidence {
                        "missing subject" | "purged subject" => {
                            return (404, r#"{"error_code":40401}"#.into(), vec![]);
                        }
                        "unchanged" => json!([1, 2]),
                        _ => json!([2]),
                    }
                }
                ("GET", "/subjects/orders-value/versions/1") => {
                    changed.store(true, Ordering::Release);
                    return (404, r#"{"error_code":40402}"#.into(), vec![]);
                }
                ("GET", "/subjects/orders-value/versions/1?deleted=true") => {
                    changed.store(true, Ordering::Release);
                    if evidence == "purged version" {
                        return (404, r#"{"error_code":40402}"#.into(), vec![]);
                    }
                    json!({"subject":"orders-value","version":1,"id":7,"deleted":true,"schema":r#""int""#})
                }
                _ => return (400, "{}".into(), vec![]),
            };
            (200, reply.to_string(), vec![])
        })
        .await;
        let reg = client(&server);
        let decoder = Decoder::new(Some(reg.clone()), DecoderOptions::default()).unwrap();
        let prepare = || decoder.prepare::<&str, &[u8]>(&[], ORDER_FRAME, false);
        let owner = || prepared_owner(&decoder);
        let old = || Some(("orders-value".to_owned(), 1));
        // No subject GET prewarms version 1. The ID's owners may be the
        // only evidence of it, and they may not have arrived yet.
        tokio::join!(prepare(), async {
            if pending {
                gate.started().await;
            } else {
                prepare().await;
                assert_eq!(owner(), old());
            }
            let subject = Subject::new("orders-value");
            match evidence {
                "missing version" | "purged version" => assert_eq!(
                    reg.version(&subject, Version::Number(1), evidence == "purged version")
                        .await
                        .unwrap_err()
                        .error_code(),
                    Some(40402)
                ),
                "deleted" => assert!(
                    reg.version(&subject, Version::Number(1), true)
                        .await
                        .unwrap()
                        .deleted
                ),
                "missing subject" | "purged subject" => assert_eq!(
                    reg.versions(&subject, evidence == "purged subject")
                        .await
                        .unwrap_err()
                        .error_code(),
                    Some(40401)
                ),
                _ => {
                    reg.versions(&subject, evidence == "history").await.unwrap();
                }
            }
            if pending {
                gate.release();
            }
        });
        assert_eq!(
            owner(),
            if removed { None } else { old() },
            "{evidence} pending={pending}"
        );
        prepare().await;
        assert_eq!(
            owner(),
            if removed {
                Some(("backup".into(), 3))
            } else {
                old()
            }
        );
        assert_eq!(
            server.recorded.count("GET", OWNERS),
            1 + usize::from(removed)
        );
        assert_eq!(server.recorded.count("GET", LOCAL), 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn late_omissions_preserve_cached_and_pending_owners_of_newer_publications() {
    const OWNERS: &str = "/schemas/ids/7/versions";
    const VERSIONS: &str = "/subjects/orders-value/versions";
    for (publication, pending) in ["register", "id-only", "latest"]
        .into_iter()
        .flat_map(|case| [(case, false), (case, true)])
    {
        let (list_gate, hold_list) = response_gate();
        let (owner_gate, hold_owner) = response_gate();
        let server = serve_with(move |method, path, _, _| {
            let reply = match (method, path) {
                ("GET", LOCAL) => json!({"schema":r#""int""#}),
                ("GET", OWNERS) => {
                    if pending {
                        hold_owner();
                    }
                    json!([{"subject":"orders-value","version":1}])
                }
                ("GET", VERSIONS) => {
                    hold_list();
                    json!([])
                }
                ("GET", "/subjects/orders-value/versions/latest") => {
                    json!({"subject":"orders-value","version":1,"id":7,"schema":r#""int""#})
                }
                ("POST", VERSIONS) if publication == "id-only" => json!({"id":7}),
                ("POST", VERSIONS) => json!({"id":7,"version":1}),
                _ => return (400, "{}".into(), vec![]),
            };
            (200, reply.to_string(), vec![])
        })
        .await;
        let reg = client(&server);
        let subject = Subject::new("orders-value");
        let old = reg.versions(&subject, false);
        tokio::pin!(old);
        tokio::select! {
            _ = &mut old => panic!("list completed before publication"),
            () = list_gate.started() => (),
        }
        if publication == "latest" {
            reg.version(&subject, Version::Latest, false).await.unwrap();
        } else {
            let schema = NewSchema::new(SchemaType::Avro, r#""int""#);
            reg.register(&subject, &schema, false).await.unwrap();
        }
        let decoder = Decoder::new(Some(reg.clone()), DecoderOptions::default()).unwrap();
        let prepare = || decoder.prepare::<&str, &[u8]>(&[], ORDER_FRAME, false);
        let owner = || prepared_owner(&decoder);
        let fresh = || Some(("orders-value".into(), 1));
        let complete = async {
            list_gate.release();
            assert!(old.await.unwrap().is_empty());
        };
        if pending {
            tokio::join!(prepare(), async {
                owner_gate.started().await;
                complete.await;
                owner_gate.release();
            });
        } else {
            prepare().await;
            assert_eq!(owner(), fresh());
            complete.await;
        }
        assert_eq!(owner(), fresh(), "{publication} pending={pending}");
        prepare().await;
        assert_eq!(server.recorded.count("GET", OWNERS), 1);
        // A list dispatched *after* publication is still authoritative.
        assert!(reg.versions(&subject, false).await.unwrap().is_empty());
        assert_eq!(owner(), None);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_context_cannot_retire_a_pending_or_cached_owner_list() {
    use std::sync::atomic::{AtomicBool, Ordering};

    const ID: &str = "/contexts/.billing/schemas/ids/7";
    const LIST: &str = "/contexts/.billing/schemas/ids/7/versions";
    let (gate, hold) = response_gate();
    let warm = AtomicBool::new(false);
    let server = serve_with(move |method, path, _, _| {
        let response = match (method, path) {
            ("GET", ID) => json!({"schema":"\"int\""}),
            ("GET", LIST) => {
                if warm.swap(true, Ordering::SeqCst) {
                    hold();
                }
                json!([{"subject":"orders-value","version":2}])
            }
            ("GET", "/subjects/:.other:orders-value/versions") => {
                return (404, r#"{"error_code":40401}"#.into(), vec![]);
            }
            ("POST", "/subjects/:.other:orders-value/versions") => json!({"id":7,"version":1}),
            ("DELETE", "/subjects/:.other:orders-value") => json!([1]),
            _ => return (400, "{}".into(), vec![]),
        };
        (200, response.to_string(), vec![])
    })
    .await;
    let mut cfg = kaf_codec::RegistryConfig::new(&server.url);
    cfg.context = ".billing".into();
    let reg = Arc::new(RegistryClient::new(cfg).unwrap());
    let decoder = Decoder::new(Some(reg.clone()), DecoderOptions::default()).unwrap();
    let read = async || {
        let row = decoder
            .decode::<&str, &[u8]>("orders", &[], &[0, 0, 0, 0, 7, 2], false)
            .await
            .unwrap()
            .unwrap();
        let owner = row.schema.unwrap();
        assert_eq!(owner.subject.as_deref(), Some(":.billing:orders-value"));
        assert_eq!(owner.version, Some(2));
    };
    read().await;
    let pending = reg.inspect_id(".billing", 7).await.unwrap();
    let (details, ()) = tokio::join!(pending.details(), async {
        gate.started().await;
        let other = Subject::in_context("orders-value", ".other");
        assert!(
            reg.versions(&other, false)
                .await
                .unwrap_err()
                .is_subject_not_found()
        );
        read().await;
        reg.register(
            &other,
            &NewSchema::new(SchemaType::Avro, r#""string""#),
            false,
        )
        .await
        .unwrap();
        read().await;
        reg.delete_subject(&other, false).await.unwrap();
        read().await;
        gate.release();
    });
    let owners = details.unwrap().subjects.unwrap();
    assert_eq!(owners.len(), 1);
    assert_eq!(
        (owners[0].subject.as_str(), owners[0].version),
        (":.billing:orders-value", 2)
    );
    assert_eq!(server.recorded.count("GET", LIST), 2);
    assert_eq!(server.recorded.count("GET", ID), 1);
}

#[tokio::test]
async fn nonpositive_owner_versions_are_never_published_or_cached() {
    const LIST: &str = "/schemas/ids/7/versions";
    for number in [0, -1] {
        let body = json!([{"subject":"orders-value","version":number}]).to_string();
        let mut list = route("GET", LIST, 200, &body);
        list.responses.push_back((200, body, vec![]));
        list.responses.push_back((
            200,
            r#"[{"subject":"orders-value","version":3}]"#.into(),
            vec![],
        ));
        let server = serve(vec![
            route("GET", LOCAL, 200, r#"{"schema":"\"int\""}"#),
            list,
        ])
        .await;
        let reg = client(&server);
        let details = reg
            .inspect_id(".", 7)
            .await
            .unwrap()
            .details()
            .await
            .unwrap();
        let err = details.subjects.unwrap_err();
        assert!(
            err.to_string().contains("positive subject version"),
            "{err}"
        );
        let decoder = Decoder::new(Some(reg), DecoderOptions::default()).unwrap();
        for (subject, version) in [(None, None), (Some("orders-value"), Some(3))] {
            let row = decoder
                .decode::<&str, &[u8]>("orders", &[], &[0, 0, 0, 0, 7, 2], false)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(row.value, 1);
            let owner = row.schema.unwrap();
            assert_eq!(
                (owner.subject.as_deref(), owner.version),
                (subject, version)
            );
        }
        assert_eq!(server.recorded.count("GET", LIST), 3);
        assert_eq!(server.recorded.count("GET", LOCAL), 1);
    }
}

#[tokio::test]
async fn only_files_can_resolve_latest_and_must_pin_it_before_use() {
    let latest = "/subjects/dep/versions/latest";
    let mid_path = "/subjects/mid/versions/1";
    for nested in [false, true] {
        for version in [-1, 0] {
            let floating = json!({"name":"D","subject":"dep","version":version});
            let mid = json!({"subject":"mid","id":6,"version":1,"schema":avro("Mid", "D"),"references":[floating]});
            let reference = if nested {
                json!({"name":"Mid","subject":"mid","version":1})
            } else {
                floating.clone()
            };
            let root = json!({"guid":G,"schema":avro("R", if nested {"Mid"} else {"D"}),"references":[reference]});
            let dep = |number, ty| {
                json!({"subject":"dep","version":number,"id":number,"schema":avro("D", ty)})
                    .to_string()
            };
            let mut changes = route("GET", latest, 200, &dep(1, "int"));
            changes.responses.push_back((200, dep(2, "string"), vec![]));
            let server = serve(vec![
                route("GET", LOCAL, 200, &root.to_string()),
                route("GET", GLOBAL, 200, &root.to_string()),
                route("GET", mid_path, 200, &mid.to_string()),
                changes,
            ])
            .await;
            let reg = client(&server);
            let enc = encoder(&reg);
            for (number, ty) in [(1, "int"), (2, "string")] {
                for selector in [
                    SchemaSelector::parse("id:7", None).unwrap(),
                    SchemaSelector::Guid(G.parse().unwrap()),
                ] {
                    let err = enc.resolve("t", &selector, false, None).await.unwrap_err();
                    assert!(
                        err.to_string()
                            .contains("positive schema reference version"),
                        "{err}"
                    );
                }
                assert_eq!(server.recorded.count("GET", latest), (number - 1) as usize);
                let mut file = [Reference {
                    name: "D".into(),
                    subject: "dep".into(),
                    version: -1,
                }];
                let docs = reg.resolve_file_references(&mut file, ".").await.unwrap();
                assert_eq!(file[0].version, number);
                assert_eq!(docs[0].info.schema, avro("D", ty));
            }
            let calls = &server.recorded;
            let root_reads = if nested { 1 } else { 2 };
            assert_eq!(calls.count("GET", latest), 2);
            assert_eq!(calls.count("GET", mid_path), if nested { 4 } else { 0 });
            assert_eq!(calls.count("GET", LOCAL), root_reads);
            assert_eq!(calls.count("GET", GLOBAL), root_reads);
        }
    }
}

#[tokio::test]
async fn an_unpinned_post_reply_is_not_a_usable_registration_or_lookup() {
    let mut schema = NewSchema::new(SchemaType::Avro, avro("R", "D"));
    schema.references.push(Reference {
        name: "D".into(),
        subject: "dep".into(),
        version: 1,
    });
    let reply = json!({"subject":"s","id":7,"version":1,"schema":schema.schema,"references":[
        {"name":"D","subject":"dep","version":-1}
    ]})
    .to_string();
    let server = serve(vec![
        route("POST", "/subjects/s/versions", 200, &reply),
        route("POST", "/subjects/s", 200, &reply),
        route("GET", "/subjects/s/versions/1", 200, &reply),
    ])
    .await;
    let reg = client(&server);
    let subject = Subject::new("s");
    for err in [
        reg.register(&subject, &schema, false).await.unwrap_err(),
        reg.lookup(&subject, &schema, false).await.unwrap_err(),
    ] {
        assert!(
            matches!(&err, RegistryError::WriterConflict(msg) if msg.contains("positive schema reference version")),
            "{err}"
        );
    }
    let err = reg
        .version(&subject, Version::Number(1), false)
        .await
        .unwrap_err();
    assert!(
        err.to_string()
            .contains("positive schema reference version"),
        "{err}"
    );
    schema.references[0].version = -1;
    assert!(matches!(
        reg.register(&subject, &schema, false).await,
        Err(RegistryError::Config(_))
    ));
    assert_eq!(server.recorded.requests.lock().unwrap().len(), 3);
}

const OWNERS: &str = "/schemas/ids/7/versions";
const OWNER_LIST: &str = r#"[{"subject":"orders","version":2}]"#;

async fn inspect_alias(
    reg: &RegistryClient,
    by_id: bool,
) -> Result<SchemaInspection<'_>, kaf_codec::CodecError> {
    let guid = G.parse().unwrap();
    if by_id {
        reg.schema_by_guid(guid).await.unwrap();
        Ok(reg.inspect_id(".", 7).await?)
    } else {
        reg.inspect_guid(guid, ".").await
    }
}

fn assert_json_writer_conflict(error: &kaf_codec::CodecError, by_id: bool) {
    let conflict = match (by_id, error) {
        (true, kaf_codec::CodecError::Registry(RegistryError::InvalidResponse { message, .. })) => {
            message.contains("conflicting writers for the same schema GUID")
        }
        (false, kaf_codec::CodecError::Usage(message)) => {
            message.contains("conflicting writer schemas")
        }
        _ => false,
    };
    assert!(conflict, "{error}");
}

async fn check_details(inspection: SchemaInspection<'_>, subject: &str) {
    assert_eq!(inspection.id(), Some(7));
    let details = inspection.details().await.unwrap();
    assert_eq!(details.id, Some(7));
    let owners = details.subjects.unwrap();
    assert_eq!(owners.len(), 1);
    assert_eq!(
        (owners[0].subject.as_str(), owners[0].version),
        (subject, 2)
    );
}

/// The GUID and ID endpoints may spell one writer differently. Inspecting
/// either way, cold or after a codec used the ID, accepts the equivalent
/// spelling and keeps the held encoder; a changed writer is refused.
#[tokio::test]
async fn inspection_accepts_an_equivalent_spelling_across_id_and_guid() {
    for (global_text, agrees) in [("{ }", true), ("false", false)] {
        for (by_id, warm) in [(false, false), (false, true), (true, false), (true, true)] {
            let global = json!({"guid":G,"id":7,"schemaType":"JSON","schema":global_text});
            let local = json!({"guid":G,"schemaType":"JSON","schema":"{}"});
            let server = serve(vec![
                route("GET", GLOBAL, 200, &global.to_string()),
                route("GET", LOCAL, 200, &local.to_string()),
                route("GET", OWNERS, 200, OWNER_LIST),
            ])
            .await;
            let reg = client(&server);
            let enc = encoder(&reg);
            let held = if warm {
                let result = enc.resolve("t", &SchemaSelector::Id(7), false, None).await;
                if agrees {
                    Some(result.unwrap())
                } else {
                    assert!(
                        result
                            .unwrap_err()
                            .to_string()
                            .contains("conflicting writer schemas")
                    );
                    None
                }
            } else {
                None
            };
            let inspected = inspect_alias(&reg, by_id).await;
            if agrees {
                check_details(inspected.unwrap(), "orders").await;
                assert_eq!(reg.schema_by_id(".", 7).await.unwrap().schema, "{}");
                if let Some(writer) = held {
                    enc.encode(&writer, &json!({"a":1})).unwrap();
                }
                assert_eq!(server.recorded.count("GET", LOCAL), 1);
            } else {
                let err = inspected.err().expect("accepted a different JSON writer");
                assert_json_writer_conflict(&err, by_id);
                let reads = server.recorded.count("GET", LOCAL);
                assert!(reg.schema_by_id(".", 7).await.is_err());
                assert_eq!(server.recorded.count("GET", LOCAL), reads + 1);
            }
            assert_eq!(server.recorded.count("GET", GLOBAL), 1);
            assert_eq!(server.recorded.count("GET", OWNERS), usize::from(agrees));
        }
    }
}

/// Both documents describe the root. Their JSON meaning and registry bindings
/// can be compared even when the caller cannot read the referenced subject.
#[tokio::test]
async fn inspection_compares_json_aliases_without_reading_denied_imports() {
    const LEAF: &str = "/subjects/leaf/versions/1";
    const BASE: &str = r#"{"$ref":"leaf.json"}"#;
    for (spelling, agrees) in [
        (r#"{ "$ref": "leaf.json" }"#, true),
        (r#"{"$ref":"/leaf.json"}"#, true),
        (r#"{"not":{"$ref":"leaf.json"}}"#, false),
    ] {
        for by_id in [false, true] {
            let writer = |schema: &str| {
                json!({"guid":G,"schemaType":"JSON","schema":schema,
                "references":[{"name":"leaf.json","subject":"leaf","version":1}]})
            };
            let mut ids = route("GET", LOCAL, 200, &writer(spelling).to_string());
            let mut global = writer(BASE);
            ids.responses.push_back((200, global.to_string(), vec![]));
            global["id"] = json!(7);
            let server = serve(vec![
                ids,
                route("GET", GLOBAL, 200, &global.to_string()),
                route("GET", OWNERS, 200, OWNER_LIST),
                route(
                    "GET",
                    LEAF,
                    403,
                    r#"{"error_code":40301,"message":"Forbidden"}"#,
                ),
            ])
            .await;
            let reg = client(&server);
            let inspected = inspect_alias(&reg, by_id).await;
            let usable = if agrees {
                inspected.unwrap_or_else(|e| panic!("by_id={by_id}, {spelling}: {e}"))
            } else {
                let error = inspected.err().expect("accepted a different JSON writer");
                assert_json_writer_conflict(&error, by_id);
                // A genuine mismatch must retire the numeric reply, not the GUID.
                inspect_alias(&reg, by_id).await.unwrap()
            };
            check_details(usable, "orders").await;
            let retained = reg.schema_by_id(".", 7).await.unwrap();
            assert_eq!(retained.schema, if agrees { spelling } else { BASE });
            let ids = if agrees { 1 } else { 2 };
            assert_eq!(server.recorded.count("GET", LEAF), 0);
            assert_eq!(server.recorded.count("GET", GLOBAL), 1);
            assert_eq!(server.recorded.count("GET", LOCAL), ids);
            assert_eq!(server.recorded.count("GET", OWNERS), 1);
            assert_eq!(server.recorded.requests.lock().unwrap().len(), 2 + ids);
        }
    }
}

fn order(ty: &str, subject: &str) -> Value {
    let schema = json!({"type":"record","name":"Order","namespace":"shop",
        "fields":[{"name":"price","type":ty}]});
    json!({"guid":G,"schema":schema.to_string(),"references":[
        {"name":"shop.Amount","subject":subject,"version":1}
    ]})
}

fn amount(subject: &str) -> String {
    json!({"subject":subject,"id":2,"version":1,"schema":avro("shop.Amount","int")}).to_string()
}

const DEP: &str = "/subjects/amount/versions/1";
const OWNER: &str = "/subjects/u/versions/1";
const OTHER: &str = "02020202-0202-0202-0202-020202020202";

fn order_owner(guid: &str) -> Value {
    let mut doc = order("shop.Amount", "amount");
    doc["id"] = json!(7);
    doc["guid"] = json!(guid);
    doc["subject"] = json!("u");
    doc["version"] = json!(1);
    doc
}

fn assert_order_reads(mock: &kaf_testkit::registry::Mock, imports: usize) {
    for path in [GLOBAL, LOCAL, OWNER, OWNERS] {
        assert_eq!(mock.recorded.count("GET", path), 1, "{path}");
    }
    assert_eq!(mock.recorded.count("GET", DEP), imports);
    assert_eq!(mock.recorded.count("DELETE", OWNER), 1);
    assert_eq!(mock.recorded.requests.lock().unwrap().len(), 5 + imports);
}

#[tokio::test]
async fn inspection_resolves_avro_imports_only_to_compare_different_spellings() {
    for (exact, warm) in [(true, false), (true, true), (false, false), (false, true)] {
        for by_id in [false, true] {
            let local = order("Amount", "amount");
            let mut global = order(if exact { "Amount" } else { "shop.Amount" }, "amount");
            global["id"] = json!(7);
            // A previously compiled subject can certify yet another spelling,
            // even when the two endpoints being inspected are identical.
            let mut subject = order("shop.Amount", "amount");
            subject["id"] = json!(7);
            subject["subject"] = json!("orders");
            subject["version"] = json!(2);
            let dependency = if exact && !warm {
                route(
                    "GET",
                    DEP,
                    403,
                    r#"{"error_code":40301,"message":"Forbidden"}"#,
                )
            } else {
                route("GET", DEP, 200, &amount("amount"))
            };
            let server = serve(vec![
                route("GET", GLOBAL, 200, &global.to_string()),
                route("GET", LOCAL, 200, &local.to_string()),
                route("GET", OWNERS, 200, OWNER_LIST),
                route(
                    "GET",
                    "/subjects/orders/versions/2",
                    200,
                    &subject.to_string(),
                ),
                dependency,
                route("DELETE", DEP, 200, "1"),
            ])
            .await;
            let reg = client(&server);
            if warm {
                let selector = SchemaSelector::parse("orders@2", None).unwrap();
                encoder(&reg)
                    .resolve("t", &selector, false, None)
                    .await
                    .unwrap();
            }
            check_details(inspect_alias(&reg, by_id).await.unwrap(), "orders").await;
            assert_eq!(
                reg.schema_by_id(".", 7).await.unwrap().schema,
                local["schema"]
            );
            if !exact {
                let pending = inspect_alias(&reg, by_id).await.unwrap();
                reg.delete_version(&Subject::new("amount"), Version::Number(1), false)
                    .await
                    .unwrap();
                assert!(matches!(pending.details().await,
                    Err(RegistryError::InvalidResponse { ref message, .. }) if message.contains("subject version")));
            }
            for (path, count) in [
                (DEP, usize::from(!exact || warm)),
                (GLOBAL, 1),
                (LOCAL, 1),
                (OWNERS, 1),
            ] {
                assert_eq!(server.recorded.count("GET", path), count, "{path}");
            }
        }
    }
}

fn assert_owner_conflict<T>(result: Result<T, RegistryError>) {
    assert!(matches!(result, Err(RegistryError::WriterConflict(pin)) if pin == "schema GUID"));
}

/// The comparison starts without any version claims. One arrives while
/// resolving the spelling difference, before a subject list is even requested.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inspection_rechecks_owners_after_resolving_an_import() {
    for by_id in [false, true] {
        for claim in [G, OTHER] {
            let (gate, hold) = response_gate();
            let server = serve_with(move |method, path, _, _| {
                let body = match (method, path) {
                    ("GET", LOCAL) => order("Amount", "amount").to_string(),
                    ("GET", GLOBAL) => {
                        let mut global = order("shop.Amount", "amount");
                        global["id"] = json!(7);
                        global.to_string()
                    }
                    ("GET", DEP) => {
                        hold();
                        amount("amount")
                    }
                    ("GET", OWNER) => order_owner(claim).to_string(),
                    ("GET", OWNERS) => OWNER_LIST.into(),
                    ("DELETE", OWNER) => "1".into(),
                    _ => return (400, "{}".into(), vec![]),
                };
                (200, body, vec![])
            })
            .await;
            let reg = client(&server);
            let owner = Subject::new("u");
            let (result, ()) = tokio::join!(inspect_alias(&reg, by_id), async {
                gate.started().await;
                reg.version(&owner, Version::Number(1), false)
                    .await
                    .unwrap();
                gate.release();
            });
            if claim == G {
                assert_eq!(result.unwrap().id(), Some(7));
            } else {
                let error = result.err().expect("accepted a disputed ID");
                assert!(
                    matches!(error.registry(), Some(RegistryError::WriterConflict(pin)) if pin == "schema GUID"),
                    "{error}"
                );
            }
            assert_eq!(server.recorded.count("GET", OWNERS), 0);
            reg.delete_version(&owner, Version::Number(1), false)
                .await
                .unwrap();
            check_details(reg.inspect_id(".", 7).await.unwrap(), "orders").await;
            assert_order_reads(&server, 1);
        }
    }
}

/// One provisional GUID cannot conflict with a GUID-less ID by itself. A
/// conflicting cached global writer makes it necessary to match the owner.
#[tokio::test]
async fn inspection_resolves_a_lone_owner_only_on_global_disagreement() {
    let mut local = order("Amount", "amount");
    local.as_object_mut().unwrap().remove("guid");
    for conflict in [false, true] {
        let mut global = order("Amount", "amount");
        if conflict {
            global["schema"] = json!(avro("shop.Other", "shop.Amount"));
        }
        let server = serve(vec![
            route("GET", LOCAL, 200, &local.to_string()),
            route("GET", GLOBAL, 200, &global.to_string()),
            route("GET", OWNER, 200, &order_owner(G).to_string()),
            route("GET", DEP, 200, &amount("amount")),
            route("GET", OWNERS, 200, OWNER_LIST),
            route("DELETE", OWNER, 200, "1"),
        ])
        .await;
        let reg = client(&server);
        let owner = Subject::new("u");
        reg.version(&owner, Version::Number(1), false)
            .await
            .unwrap();
        let pending = reg.inspect_id(".", 7).await.unwrap();
        assert_eq!(server.recorded.count("GET", DEP), 0);
        assert_eq!(server.recorded.count("GET", GLOBAL), 0);
        reg.schema_by_guid(G.parse().unwrap()).await.unwrap();
        if conflict {
            assert_owner_conflict(reg.inspect_id(".", 7).await);
            assert_eq!(server.recorded.count("GET", DEP), 1);
            assert_owner_conflict(pending.details().await);
        } else {
            assert_eq!(reg.inspect_id(".", 7).await.unwrap().id(), Some(7));
        }
        reg.delete_version(&owner, Version::Number(1), false)
            .await
            .unwrap();
        check_details(reg.inspect_id(".", 7).await.unwrap(), "orders").await;
        assert_eq!(reg.schema_by_id(".", 7).await.unwrap().guid, None);
        assert_order_reads(&server, usize::from(conflict));
    }
}

/// The second owner appears while a list is in flight. Its differently
/// spelled Avro writer needs the import to establish that it matches.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inspection_rechecks_matching_owners_and_recovers_after_retirement() {
    for numeric_guid in [false, true] {
        for (first, last) in [("u", "v"), ("v", "u")] {
            let (gate, hold) = response_gate();
            let server = serve_with(move |method, path, _, _| {
                let mut doc = order("Amount", "amount");
                match (method, path) {
                    ("GET", LOCAL) => {
                        if !numeric_guid {
                            doc.as_object_mut().unwrap().remove("guid");
                        }
                    }
                    ("GET", GLOBAL) => doc["id"] = json!(7),
                    ("GET", "/subjects/u/versions/1" | "/subjects/v/versions/1") => {
                        if path.contains("/v/") {
                            doc = order("shop.Amount", "amount");
                            doc["guid"] = json!(OTHER);
                            doc["subject"] = json!("v");
                        } else {
                            doc["subject"] = json!("u");
                        }
                        doc["id"] = json!(7);
                        doc["version"] = json!(1);
                    }
                    ("GET", DEP) => return (200, amount("amount"), vec![]),
                    ("GET", OWNERS) => {
                        hold();
                        return (200, OWNER_LIST.into(), vec![]);
                    }
                    ("DELETE", "/subjects/u/versions/1" | "/subjects/v/versions/1") => {
                        doc = json!(1)
                    }
                    _ => return (400, "{}".into(), vec![]),
                }
                (200, doc.to_string(), vec![])
            })
            .await;
            let reg = client(&server);
            let guid = G.parse().unwrap();
            let v1 = Version::Number(1);
            reg.version(&Subject::new("u"), v1, false).await.unwrap();
            let pending = if numeric_guid {
                reg.inspect_guid(guid, ".").await.unwrap()
            } else {
                reg.inspect_id(".", 7).await.unwrap()
            };
            let before_list = reg.inspect_id_with_fallback(".", 7).await.unwrap();
            assert_eq!(server.recorded.count("GET", DEP), 0);
            let (during_list, ()) = tokio::join!(pending.details(), async {
                gate.started().await;
                reg.version(&Subject::new("v"), v1, false).await.unwrap();
                gate.release();
            });
            assert_owner_conflict(during_list);
            assert_owner_conflict(before_list.details().await);
            assert_owner_conflict(reg.inspect_id(".", 7).await);
            assert_owner_conflict(reg.schema_by_id_any_context(7).await);
            if numeric_guid {
                assert!(matches!(reg.inspect_guid(guid, ".").await,
                    Err(kaf_codec::CodecError::Registry(RegistryError::WriterConflict(pin))) if pin == "schema GUID"));
            }
            assert_eq!(server.recorded.count("GET", OWNERS), 1);
            reg.delete_version(&Subject::new(first), v1, false)
                .await
                .unwrap();
            let remaining = reg.schema_by_id(".", 7).await;
            if numeric_guid && last == "v" {
                assert_owner_conflict(remaining);
            } else {
                assert_eq!(
                    remaining.unwrap().guid.as_deref(),
                    numeric_guid.then_some(G)
                );
            }
            reg.delete_version(&Subject::new(last), v1, false)
                .await
                .unwrap();
            let restored = if numeric_guid {
                reg.inspect_guid(guid, ".").await.unwrap()
            } else {
                reg.inspect_id(".", 7).await.unwrap()
            };
            check_details(restored, "orders").await;
            for (path, count) in [
                (LOCAL, 1),
                (GLOBAL, usize::from(numeric_guid)),
                (DEP, 1),
                (OWNERS, 2),
            ] {
                assert_eq!(server.recorded.count("GET", path), count, "{path}");
            }
        }
    }
}

#[tokio::test]
async fn inspection_does_not_dispute_a_numeric_id_for_an_owners_global_conflict() {
    let server = serve(vec![
        route("GET", LOCAL, 200, r#"{"schemaType":"JSON","schema":"{}"}"#),
        route(
            "GET",
            GLOBAL,
            200,
            r#"{"schemaType":"JSON","schema":"false"}"#,
        ),
        route(
            "GET",
            "/subjects/u/versions/1",
            200,
            &json!({"subject":"u","version":1,"id":7,"guid":G,"schemaType":"JSON","schema":"{ }"})
                .to_string(),
        ),
        route("DELETE", "/subjects/u/versions/1", 200, "1"),
        route("GET", OWNERS, 200, OWNER_LIST),
    ])
    .await;
    let reg = client(&server);
    let owner = Subject::new("u");
    reg.version(&owner, Version::Number(1), false)
        .await
        .unwrap();
    let pending = reg.inspect_id(".", 7).await.unwrap();
    reg.schema_by_guid(G.parse().unwrap()).await.unwrap();
    assert_owner_conflict(pending.details().await);
    assert_owner_conflict(reg.inspect_id(".", 7).await);
    reg.delete_version(&owner, Version::Number(1), false)
        .await
        .unwrap();
    check_details(reg.inspect_id(".", 7).await.unwrap(), "orders").await;
    assert_eq!(server.recorded.count("GET", LOCAL), 1);
    assert_eq!(server.recorded.count("GET", OWNERS), 1);
}

#[tokio::test]
async fn numeric_inspection_compares_bindings_in_the_verified_and_local_contexts() {
    let a = "/contexts/.a/schemas/ids/7";
    let b = "/contexts/.b/schemas/ids/7";
    let dep = "/subjects/:.a:amount/versions/1";
    for binding in [None, Some(":.a:amount"), Some("amount")] {
        let (mut verified, local) = match binding {
            None => (
                json!({"guid":G,"schemaType":"JSON","schema":"{}"}),
                json!({"guid":G,"schemaType":"JSON","schema":"{ }"}),
            ),
            Some(subject) => (order("shop.Amount", "amount"), order("Amount", subject)),
        };
        verified["id"] = json!(7);
        let server = serve(vec![
            route("GET", GLOBAL, 200, &verified.to_string()),
            route("GET", a, 200, &verified.to_string()),
            route("GET", b, 200, &local.to_string()),
            route("GET", &format!("{b}/versions"), 200, OWNER_LIST),
            route("GET", dep, 200, &amount(":.a:amount")),
        ])
        .await;
        let reg = client(&server);
        assert_eq!(
            reg.inspect_guid(G.parse().unwrap(), ".a")
                .await
                .unwrap()
                .id(),
            Some(7)
        );
        let inspected = reg.inspect_id_with_fallback(".b", 7).await;
        if binding == Some("amount") {
            assert!(
                matches!(inspected, Err(RegistryError::InvalidResponse { ref message, .. }) if message.contains("schema GUID"))
            );
        } else {
            check_details(inspected.unwrap(), ":.b:orders").await;
        }
        assert_eq!(
            server.recorded.count("GET", dep),
            usize::from(binding == Some(":.a:amount"))
        );
        assert_eq!(
            server
                .recorded
                .count("GET", "/subjects/:.b:amount/versions/1"),
            0
        );
        assert_eq!(server.recorded.count("GET", b), 1);
    }
}
