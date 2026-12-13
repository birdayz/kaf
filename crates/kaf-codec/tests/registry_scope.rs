//! Run the same subject-list contract against a loopback registry and the
//! configured provider. Fault injection below is separate from the contract.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use kaf_codec::registry::{NewSchema, RegistryClient, RegistryConfig, SchemaType};
use kaf_codec::{
    DecodeAs, Decoder, DecoderOptions, Encoder, EncoderOptions, SchemaSelector, Subject,
};
use kaf_testkit::registry::{response_gate, route, serve, serve_with};
use kaf_testkit::{Cleanup, unique};
use serde_json::json;

async fn check_lists(client: &RegistryClient, named: &Subject) {
    // The default subject is soft deleted. Its namesake in the other context
    // is still active. A configured context must not change None or Some(".").
    let default = named.name.as_str();
    let qualified = named.qualified();
    let ctx = named.context.as_str();
    for (scope, deleted, mut expected) in [
        (None, false, vec![qualified.as_str()]),
        (None, true, vec![default, qualified.as_str()]),
        (Some("."), false, vec![]),
        (Some("."), true, vec![default]),
        (Some(ctx), false, vec![qualified.as_str()]),
        (Some(ctx), true, vec![qualified.as_str()]),
    ] {
        let mut names = client.subjects(scope, deleted).await.unwrap();
        // Ignore unrelated subjects on a shared provider, but never hide
        // duplicate entries or an unexpected context for this name.
        names.retain(|name| Subject::parse(name, None).name == default);
        names.sort();
        expected.sort();
        assert_eq!(names, expected, "scope={scope:?}, deleted={deleted}");
    }
}

#[tokio::test]
async fn subject_scope_client_contract() {
    let mock = serve_with(|method, target, _, body| {
        let names = match (method, target, body) {
            ("GET", "/subjects?deleted=true", "") => json!([":.billing:charge", "charge"]),
            (
                "GET",
                "/subjects"
                | "/contexts/.billing/subjects"
                | "/contexts/.billing/subjects?deleted=true",
                "",
            ) => json!([":.billing:charge"]),
            _ => return (400, "{}".into(), vec![]),
        };
        (200, names.to_string(), vec![])
    })
    .await;
    let mut cfg = RegistryConfig::new(&mock.url);
    cfg.context = ".billing".into();
    let client = RegistryClient::new(cfg).unwrap();
    check_lists(&client, &Subject::in_context("charge", ".billing")).await;
    let requests = mock.recorded.requests.lock().unwrap();
    assert_eq!(
        requests
            .iter()
            .map(|r| r.lines().next().unwrap())
            .collect::<Vec<_>>(),
        [
            "GET /subjects HTTP/1.1",
            "GET /subjects?deleted=true HTTP/1.1",
            "GET /subjects HTTP/1.1",
            "GET /subjects?deleted=true HTTP/1.1",
            "GET /contexts/.billing/subjects HTTP/1.1",
            "GET /contexts/.billing/subjects?deleted=true HTTP/1.1",
        ]
    );
}

#[tokio::test]
async fn subject_scope_provider_contract() {
    if kaf_testkit::redpanda_23() {
        eprintln!("Redpanda 23 does not support schema contexts; skipping subject scope contract");
        return;
    }
    let Ok(url) = std::env::var("KAF_TEST_SCHEMA_REGISTRY") else {
        eprintln!("KAF_TEST_SCHEMA_REGISTRY not set; skipping subject scope contract");
        return;
    };
    let guard = Cleanup::registry_only(&url);
    let mut cfg = RegistryConfig::new(&url);
    cfg.context = format!(".{}", unique("schema-it-scope"));
    let default = Subject::new(guard.subject(unique("schema-it-scope-value")));
    let named = Subject::in_context(&default.name, &cfg.context);
    guard.subject(named.qualified());
    let client = RegistryClient::new(cfg).unwrap();
    let schema = NewSchema::new(
        SchemaType::Avro,
        json!({"type":"record", "name":default.name.replace('-', "_"), "fields":[]}).to_string(),
    );
    for subject in [&default, &named] {
        let registered = client.register(subject, &schema, false).await.unwrap();
        // Before registering in the fresh context, only the fallback ID
        // exists. Follow the actual resolved context for its subject links.
        let (context, _) = client
            .schema_by_id_any_context(registered.id)
            .await
            .unwrap();
        assert_eq!(context, subject.context);
        let refs = client
            .subjects_for_id(&context, registered.id)
            .await
            .unwrap();
        assert_eq!(refs.len(), 1);
        assert_eq!(refs[0].subject, subject.qualified());
        assert_eq!(refs[0].version, 1);
    }
    client.delete_subject(&default, false).await.unwrap();
    check_lists(&client, &named).await;
}

const INVALID_SUBJECTS: [&str; 9] = [
    "",
    ".",
    "..",
    ":.:",
    ":.:.",
    ":.:..",
    ":.billing:",
    ":.billing:.",
    ":.billing:..",
];

#[tokio::test]
async fn a_numeric_id_can_cross_contexts_only_on_an_explicit_schema_miss() {
    for (status, body, missing) in [
        (
            404,
            r#"{"error_code":40403,"message":"Schema 7 not found"}"#,
            true,
        ),
        (
            404,
            r#"{"error_code":40401,"message":"Subject not found"}"#,
            false,
        ),
        (
            404,
            r#"{"error_code":40402,"message":"Version not found"}"#,
            false,
        ),
        (
            404,
            r#"{"error_code":404,"message":"HTTP 404 Not Found"}"#,
            false,
        ),
        (404, "route not found", false),
        (403, r#"{"error_code":40403,"message":"Denied"}"#, false),
    ] {
        let path = "/contexts/.billing/schemas/ids/7";
        let mock = serve(vec![
            route("GET", path, status, body),
            // ID 7 can have a different writer in the default context.
            route("GET", "/schemas/ids/7", 200, r#"{"schema":"\"string\""}"#),
        ])
        .await;
        let mut cfg = RegistryConfig::new(&mock.url);
        cfg.context = ".billing".into();
        let client = RegistryClient::new(cfg).unwrap();
        let result = client.schema_by_id_any_context(7).await;
        if missing {
            let (context, schema) = result.unwrap();
            assert_eq!(context, ".");
            assert_eq!(schema.schema, r#""string""#);
        } else {
            assert_eq!(result.unwrap_err().status(), Some(status));
        }
        let calls = mock.recorded.requests.lock().unwrap();
        assert_eq!(calls.len(), 1 + usize::from(missing), "{status}: {body}");
        assert!(calls[0].starts_with(&format!("GET {path} ")));
        if missing {
            assert!(calls[1].starts_with("GET /schemas/ids/7 "));
        }
    }
}

const NAMED: &str = "/contexts/.billing/schemas/ids/7";
const DEFAULT: &str = "/schemas/ids/7";
const OWNERS: &str = "/schemas/ids/7/versions";
const REGISTER: &str = "/subjects/:.billing:new/versions";
const MISSING: &str = r#"{"error_code":40403,"message":"Schema 7 not found"}"#;

fn billing(url: &str) -> Arc<RegistryClient> {
    let mut config = RegistryConfig::new(url);
    config.context = ".billing".into();
    Arc::new(RegistryClient::new(config).unwrap())
}

#[tokio::test]
async fn a_registration_or_version_at_the_preferred_id_retires_only_fallbacks() {
    // The bytes decode under either writer, so a successful but stale decode
    // could silently give the field a different meaning.
    let record = |name| {
        json!({"type":"record","name":"R","fields":[{"name":name,"type":"int"}]}).to_string()
    };
    let guid = "01010101-0101-0101-0101-010101010101";
    for (protect, browse) in [
        ("neither", false),
        ("default", false),
        ("preferred", false),
        ("preferred", true),
    ] {
        let registered = AtomicBool::new(false);
        let mut old = json!({"schema":record("old"),"guid":guid});
        let mut new = NewSchema::new(SchemaType::Avro, record("new"));
        let rules = json!({"encodingRules":[{"type":"ENCRYPT_PAYLOAD"}]});
        match protect {
            "default" => old["ruleSet"] = rules,
            "preferred" => new.rule_set = Some(rules),
            _ => {}
        }
        let mut global = old.clone();
        global["id"] = json!(7);
        let mut version = global.clone();
        version["subject"] = json!("prior");
        version["version"] = json!(1);
        let mut named = json!({"schema":new.schema});
        if let Some(rules) = &new.rule_set {
            named["ruleSet"] = rules.clone();
        }
        let mock = serve_with(move |method, path, _, body| {
            let reply = match (method, path) {
                ("GET", NAMED) if !registered.load(Ordering::Acquire) => {
                    return (404, MISSING.into(), vec![]);
                }
                ("GET", NAMED) => named.clone(),
                ("GET", DEFAULT) => old.clone(),
                ("GET", p) if p == format!("/schemas/guids/{guid}") => global.clone(),
                ("GET", OWNERS) => json!([{"subject":"prior","version":1}]),
                ("GET", "/contexts/.billing/schemas/ids/7/versions") => {
                    json!([{"subject":"new","version":1}])
                }
                ("GET", "/subjects/prior/versions/1") => version.clone(),
                ("GET", "/contexts/.billing/schemas/ids/8" | "/contexts/.other/schemas/ids/7") => {
                    json!({"schema":r#""int""#})
                }
                ("GET", "/subjects/:.billing:new/versions/latest") => {
                    registered.store(true, Ordering::Release);
                    let mut found = named.clone();
                    found["subject"] = json!(":.billing:new");
                    found["version"] = json!(1);
                    found["id"] = json!(7);
                    found
                }
                ("POST", REGISTER) => {
                    assert_eq!(
                        serde_json::from_str::<serde_json::Value>(body).unwrap(),
                        named
                    );
                    registered.store(true, Ordering::Release);
                    json!({"id":7})
                }
                _ => return (400, "{}".into(), vec![]),
            };
            (200, reply.to_string(), vec![])
        })
        .await;
        let client = billing(&mock.url);
        let decoder = || {
            Decoder::new(
                Some(client.clone()),
                DecoderOptions {
                    value: DecodeAs::Avro,
                    ..Default::default()
                },
            )
            .unwrap()
        };
        let cached = decoder();
        let headers: &[(&str, Option<&[u8]>)] = &[];
        let bytes = b"\x00\x00\x00\x00\x07\x02";
        cached.prepare(headers, bytes, false).await;
        let decode = || cached.decode_prepared("t", headers, bytes, false);
        let enc = Encoder::new(client.clone(), EncoderOptions::default());
        let prior = enc
            .resolve("t", &SchemaSelector::Id(7), false, None)
            .await
            .unwrap();
        let explicit = SchemaSelector::parse(":.:prior@1", Some(".billing")).unwrap();
        let exact = enc.resolve("t", &explicit, false, None).await.unwrap();
        let pending = client
            .inspect_id_with_fallback(".billing", 7)
            .await
            .unwrap();
        let alias = client
            .inspect_guid(guid.parse().unwrap(), ".billing")
            .await
            .unwrap();
        assert_eq!(alias.context(), ".");
        let default = client.inspect_id(".", 7).await.unwrap();
        client.schema_by_id(".other", 7).await.unwrap();
        client.schema_by_id(".billing", 8).await.unwrap();
        let before = decode().unwrap().unwrap();
        if protect != "default" {
            assert_eq!(before.value, json!({"old":1}));
        }
        assert_eq!(before.schema.unwrap().subject.as_deref(), Some("prior"));
        assert_eq!(enc.encode(&prior, &json!({"old":1})).unwrap().bytes, bytes);
        // Either observation alone suffices, before a named numeric GET.
        let subject = Subject::in_context("new", ".billing");
        if browse {
            client
                .version(&subject, kaf_codec::Version::Latest, false)
                .await
                .unwrap();
        } else {
            client.register(&subject, &new, false).await.unwrap();
        }
        for inspection in [pending, alias] {
            let error = inspection.details().await.err().unwrap();
            assert!(error.to_string().contains("preferred context"), "{error}");
        }
        assert_eq!(mock.recorded.count("GET", OWNERS), 1);
        let error = enc.encode(&prior, &json!({"old":1})).unwrap_err();
        assert!(error.to_string().contains("preferred context"), "{error}");
        if protect == "neither" {
            assert!(
                decode()
                    .unwrap_err()
                    .to_string()
                    .contains("preferred context")
            );
        } else {
            let masked = decode().unwrap().unwrap();
            assert_eq!(masked.value, kaf_codec::ENCRYPTED);
            let info = masked.schema.unwrap();
            assert_eq!(info.encrypted, ["$"]);
            assert_eq!((info.subject, info.version, info.guid), (None, None, None));
            let bad = enc.encode(&prior, &json!({"old":"private"})).unwrap_err();
            assert!(bad.to_string().contains("protected input"), "{bad}");
        }
        let fresh = decoder()
            .decode("t", headers, bytes, false)
            .await
            .unwrap()
            .unwrap();
        let info = fresh.schema.unwrap();
        assert_eq!(info.context.as_deref(), Some(".billing"));
        assert_eq!(info.subject.as_deref(), Some(":.billing:new"));
        if protect != "preferred" {
            assert_eq!(fresh.value, json!({"new":1}));
        }
        assert_eq!(
            default.details().await.unwrap().subjects.unwrap()[0].subject,
            "prior"
        );
        assert_eq!(enc.encode(&exact, &json!({"old":1})).unwrap().bytes, bytes);
        assert_eq!(mock.recorded.count("GET", DEFAULT), 1);
    }
}

#[tokio::test]
async fn only_a_scoped_owner_retires_a_preferred_miss() {
    for (owners, present) in [
        ("[]", false),
        (r#"[{"subject":":.other:new","version":1}]"#, false),
        (r#"[{"subject":":.billing:new","version":1}]"#, true),
    ] {
        let mock = serve(vec![
            route("GET", NAMED, 404, MISSING),
            route("GET", DEFAULT, 200, r#"{"schema":"\"int\""}"#),
            route("GET", OWNERS, 200, "[]"),
            route(
                "GET",
                "/contexts/.billing/schemas/ids/7/versions",
                200,
                owners,
            ),
        ])
        .await;
        let client = billing(&mock.url);
        let enc = Encoder::new(client.clone(), EncoderOptions::default());
        let prior = enc
            .resolve("t", &SchemaSelector::Id(7), false, None)
            .await
            .unwrap();
        let held = client
            .inspect_id_with_fallback(".billing", 7)
            .await
            .unwrap();
        let explicit = client.inspect_id(".", 7).await.unwrap();
        enc.encode(&prior, &json!(1)).unwrap();
        let refs = client.subjects_for_id(".billing", 7).await.unwrap();
        assert_eq!(refs.len(), usize::from(present));
        assert_eq!(enc.encode(&prior, &json!(1)).is_err(), present, "{owners}");
        assert_eq!(held.details().await.is_err(), present, "{owners}");
        explicit.details().await.unwrap().subjects.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_registration_observes_the_late_id_and_both_sources_of_protection() {
    for submitted in [true, false] {
        let rules = json!({"encodingRules":[{"type":"ENCRYPT_PAYLOAD"}]});
        let mut schema = NewSchema::new(SchemaType::Avro, r#""long""#);
        let mut registered = json!({"id":7});
        if submitted {
            schema.rule_set = Some(rules);
        } else {
            registered["ruleSet"] = rules;
        }
        let (gate, hold) = response_gate();
        let mock = serve_with(move |method, path, _, _| match (method, path) {
            ("GET", NAMED) => (404, MISSING.into(), vec![]),
            ("GET", DEFAULT) => (200, r#"{"schema":"\"int\""}"#.into(), vec![]),
            ("GET", OWNERS) => (200, "[]".into(), vec![]),
            ("POST", REGISTER) => {
                hold();
                (200, registered.to_string(), vec![])
            }
            _ => (400, "{}".into(), vec![]),
        })
        .await;
        let client = billing(&mock.url);
        let enc = Encoder::new(client.clone(), EncoderOptions::default());
        let resolve = || enc.resolve("t", &SchemaSelector::Id(7), false, None);
        let old = resolve().await.unwrap();
        let decoder = Decoder::new(Some(client.clone()), DecoderOptions::default()).unwrap();
        let bytes = b"\x00\x00\x00\x00\x07\x02";
        let headers: &[(&str, Option<&[u8]>)] = &[];
        decoder.prepare(headers, bytes, false).await;
        let decode = || decoder.decode_prepared("t", headers, bytes, false);
        assert_eq!(decode().unwrap().unwrap().value, json!(1));
        let subject = Subject::in_context("new", ".billing");
        tokio::select! {
            _ = client.register(&subject, &schema, false) => panic!("expected a pending POST"),
            () = gate.started() => (),
        }
        assert!(enc.encode(&old, &json!(1)).is_err());
        let bad = |writer| {
            enc.encode(writer, &json!("private"))
                .unwrap_err()
                .to_string()
        };
        assert_eq!(bad(&old).contains("protected input"), submitted);
        if submitted {
            assert_eq!(decode().unwrap().unwrap().value, kaf_codec::ENCRYPTED);
        } else {
            assert!(decode().unwrap().is_none()); // Auto declines the stale writer.
        }

        // The registry can still report a miss between cancellation and
        // applying the write. Completion must retire this new read too.
        let refilled = resolve().await.unwrap();
        assert!(!bad(&refilled).contains("protected input"));
        assert_eq!(enc.encode(&refilled, &json!(1)).unwrap().bytes, bytes);
        gate.release();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while enc.encode(&refilled, &json!(1)).is_ok() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("late reply did not retire the refilled fallback");
        assert!(bad(&refilled).contains("protected input"));
        assert_eq!(decode().unwrap().unwrap().value, kaf_codec::ENCRYPTED);
        assert_eq!(mock.recorded.count("POST", REGISTER), 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn protected_cancellation_masks_only_fallbacks_already_in_flight() {
    const GLOBAL: &str = "/schemas/guids/01010101-0101-0101-0101-010101010101";
    for delayed in [NAMED, DEFAULT, GLOBAL] {
        let (get, hold_get) = response_gate();
        let (post, hold_post) = response_gate();
        let mock = serve_with(move |method, path, _, _| {
            if path == delayed {
                hold_get();
            }
            let reply = match (method, path) {
                ("GET", NAMED) => return (404, MISSING.into(), vec![]),
                ("GET", DEFAULT | GLOBAL) => json!({
                    "schema":r#""int""#, "guid":"01010101-0101-0101-0101-010101010101"
                }),
                ("GET", OWNERS) => json!([{"subject":"prior","version":1}]),
                ("POST", REGISTER) => {
                    hold_post();
                    json!({"id":8})
                }
                _ => return (400, "{}".into(), vec![]),
            };
            (200, reply.to_string(), vec![])
        })
        .await;
        let client = billing(&mock.url);
        let decoder = || Decoder::new(Some(client.clone()), DecoderOptions::default()).unwrap();
        let old = decoder();
        let subject = Subject::in_context("new", ".billing");
        let mut schema = NewSchema::new(SchemaType::Avro, r#""long""#);
        schema.rule_set = Some(json!({"encodingRules":[{"type":"ENCRYPT_PAYLOAD"}]}));
        let headers: &[(&str, Option<&[u8]>)] = &[];
        let bytes = b"\x00\x00\x00\x00\x07\x02";
        tokio::join!(old.prepare(headers, bytes, false), async {
            get.started().await;
            tokio::select! {
                _ = client.register(&subject, &schema, false) => panic!("expected a pending POST"),
                () = post.started() => (),
            }
            get.release();
        });
        let masked = old.decode_prepared("t", headers, bytes, false);
        // A later lookup has its own miss. No protection was established
        // for the default writer or, yet, for any particular preferred ID.
        let fresh = decoder().decode("t", headers, bytes, false).await;
        post.release();
        let masked = masked
            .unwrap()
            .expect("auto must not fall through to raw bytes");
        assert_eq!(masked.value, kaf_codec::ENCRYPTED, "{delayed}");
        let info = masked.schema.unwrap();
        assert_eq!(info.encrypted, ["$"]);
        assert_eq!((info.subject, info.version, info.guid), (None, None, None));
        assert_eq!(fresh.unwrap().unwrap().value, json!(1), "{delayed}");
        assert_eq!(mock.recorded.count("GET", OWNERS), 1);
    }
}

#[tokio::test]
async fn only_an_indeterminate_registration_retires_unrelated_ids_in_its_context() {
    for (status, reply, uncertain) in [
        (403, r#"{"error_code":40301,"message":"Denied"}"#, false),
        (200, r#"{"id":8}"#, false),
        (503, r#"{"error_code":50301,"message":"Unavailable"}"#, true),
        (200, r#"{"id":8,"subject":"wrong"}"#, true),
        (200, "{}", true),
    ] {
        let mock = serve(vec![
            route("GET", NAMED, 404, MISSING),
            route("GET", "/contexts/.other/schemas/ids/7", 404, MISSING),
            route("GET", DEFAULT, 200, r#"{"schema":"\"int\""}"#),
            route("GET", OWNERS, 200, "[]"),
            route("POST", REGISTER, status, reply),
        ])
        .await;
        let mut config = RegistryConfig::new(&mock.url);
        config.retries = 0;
        let client = RegistryClient::new(config).unwrap();
        let held = client
            .inspect_id_with_fallback(".billing", 7)
            .await
            .unwrap();
        let other = client.inspect_id_with_fallback(".other", 7).await.unwrap();
        let explicit = client.inspect_id(".", 7).await.unwrap();
        let subject = Subject::in_context("new", ".billing");
        let schema = NewSchema::new(SchemaType::Avro, r#""long""#);
        let result = client.register(&subject, &schema, false).await;
        assert_eq!(result.is_ok(), status == 200 && !uncertain);
        assert_eq!(
            held.details().await.is_err(),
            uncertain,
            "{status}: {reply}"
        );
        other.details().await.unwrap().subjects.unwrap();
        explicit.details().await.unwrap().subjects.unwrap();
        assert_eq!(mock.recorded.count("POST", REGISTER), 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_concurrent_preferred_get_retires_pending_misses_default_gets_and_owner_lists() {
    for delayed in [NAMED, DEFAULT, OWNERS] {
        let first = AtomicBool::new(true);
        let (gate, hold) = response_gate();
        let mock = serve_with(move |method, path, _, _| {
            let response = match (method, path) {
                ("GET", NAMED) if first.swap(false, Ordering::Relaxed) => {
                    (404, MISSING.into(), vec![])
                }
                ("GET", NAMED) => (200, r#"{"schema":"\"int\""}"#.into(), vec![]),
                ("GET", DEFAULT) => (200, r#"{"schema":"\"string\""}"#.into(), vec![]),
                ("GET", OWNERS) => (200, r#"[{"subject":"prior","version":1}]"#.into(), vec![]),
                _ => return (400, "{}".into(), vec![]),
            };
            if path == delayed {
                hold();
            }
            response
        })
        .await;
        let client = billing(&mock.url);
        let (lookup, ()) = tokio::join!(
            async {
                client
                    .inspect_id_with_fallback(".billing", 7)
                    .await?
                    .details()
                    .await
            },
            async {
                gate.started().await;
                client.schema_by_id(".billing", 7).await.unwrap();
                gate.release();
            }
        );
        let error = lookup.err().unwrap();
        assert!(
            error.to_string().contains("preferred context"),
            "{delayed}: {error}"
        );
        assert_eq!(
            mock.recorded.count("GET", OWNERS),
            usize::from(delayed == OWNERS)
        );
        assert_eq!(
            client.schema_by_id_any_context(7).await.unwrap().0,
            ".billing"
        );
        assert_eq!(
            client.schema_by_id(".", 7).await.unwrap().schema,
            r#""string""#
        );
    }
}

#[tokio::test]
async fn id_links_use_the_resolved_context_and_preserve_distinct_versions() {
    let links = vec![
        json!({"subject":"charge","version":1}),
        json!({"subject":":.billing:charge","version":1}),
        json!({"subject":":.other:wrong","version":2}),
        json!({"subject":":.billing:charge","version":3}),
        json!({"subject":":.:charge","version":1}),
    ];
    let links = json!(links).to_string();
    let mock = serve(vec![
        route(
            "GET",
            "/contexts/.billing/schemas/ids/7/versions",
            200,
            &links,
        ),
        route("GET", "/schemas/ids/7/versions", 200, &links),
    ])
    .await;
    let client = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
    for (context, expected) in [
        (".", vec![("charge", 1)]),
        (
            ".billing",
            vec![(":.billing:charge", 1), (":.billing:charge", 3)],
        ),
    ] {
        let links = client.subjects_for_id(context, 7).await.unwrap();
        assert_eq!(
            links
                .iter()
                .map(|r| (r.subject.as_str(), r.version))
                .collect::<Vec<_>>(),
            expected
        );
    }
}

#[tokio::test]
async fn malformed_owner_names_invalidate_the_entire_id_list() {
    for invalid in INVALID_SUBJECTS
        .into_iter()
        .chain([":.::.other:nested", "secret\nname"])
    {
        let links = json!([{"subject":"charge","version":1},{"subject":invalid,"version":2}]);
        let body = links.to_string();
        let mock = serve(vec![
            route(
                "GET",
                "/contexts/.billing/schemas/ids/7/versions",
                200,
                &body,
            ),
            route("GET", "/schemas/ids/7/versions", 200, &body),
        ])
        .await;
        let client = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
        for context in [".", ".billing"] {
            let err = client.subjects_for_id(context, 7).await.unwrap_err();
            assert!(
                matches!(&err, kaf_codec::registry::RegistryError::InvalidResponse { message, .. } if message.contains("invalid subject name")),
                "{context} {invalid:?}: {err}"
            );
            assert!(!format!("{err:?}").contains("secret"));
        }
    }
}

#[tokio::test]
async fn aliases_and_foreign_subjects_are_resolved_before_pagination() {
    let reply = |names: &[&str]| {
        let mut all = names.to_vec();
        all.extend(INVALID_SUBJECTS);
        json!(all).to_string()
    };
    let mock = serve(vec![
        route(
            "GET",
            "/subjects",
            200,
            &reply(&[
                "charge",
                ":.:charge",
                ":.billing:charge",
                ":.billing:charge",
                ":.::.other:wrong",
            ]),
        ),
        route(
            "GET",
            "/contexts/.billing/subjects",
            200,
            &reply(&[
                "charge",
                ":.billing:charge",
                ":.billing:tax",
                ":.other:wrong",
                ":.:wrong",
            ]),
        ),
    ])
    .await;
    let client = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
    assert_eq!(
        client.subjects(None, false).await.unwrap(),
        ["charge", ":.billing:charge"]
    );
    assert_eq!(client.subjects(Some("."), false).await.unwrap(), ["charge"]);
    assert_eq!(
        client.subjects(Some("billing"), false).await.unwrap(),
        [":.billing:charge", ":.billing:tax"]
    );
}
