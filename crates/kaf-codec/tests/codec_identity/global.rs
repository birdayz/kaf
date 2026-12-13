//! An import is a claim, not a certification of a global writer.
use super::*;
use kaf_testkit::registry::{Route, response_gate, route, serve};

fn get(path: &str, body: Value) -> Route {
    route("GET", path, 200, &body.to_string())
}

#[tokio::test]
async fn a_disproved_version_retains_protection_learned_only_from_its_global_guid() {
    let global = format!("/schemas/guids/{GUID_A}");
    let local = "/schemas/ids/7";
    for protected in [false, true] {
        let mut reply = json!({"guid":GUID_A,"schema":"\"int\""});
        let mut version = reply.clone();
        version["subject"] = json!("v");
        version["version"] = json!(1);
        version["id"] = json!(7);
        if protected {
            reply["ruleSet"] = json!({"domainRules":[{"type":"ENCRYPT_PAYLOAD"}]});
        }
        let server = serve(vec![
            get("/subjects/v/versions/1", version),
            get(local, json!({"guid":GUID_B,"schema":"\"int\""})),
            get(&global, reply),
        ])
        .await;
        let reg = client(&server);
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let pin = SchemaSelector::parse("v@1", None).unwrap();
        let err = enc.resolve("t", &pin, false, None).await.unwrap_err();
        assert!(err.to_string().contains("mismatched schema GUIDs"), "{err}");
        // B can be read again; the only rule was on A's successful global
        // response, not on the disproved version or on either numeric read.
        let schema = reg.schema_by_id(".", 7).await.unwrap();
        assert_eq!(schema.guid.as_deref(), Some(GUID_B));
        assert!(schema.rule_set.is_none());
        let dec = Decoder::new(
            Some(reg),
            DecoderOptions {
                value: DecodeAs::Avro,
                resolve_subjects: false,
                ..Default::default()
            },
        )
        .unwrap();
        let frame = [0, 0, 0, 0, 7, 10];
        let decoded = dec
            .decode::<&str, &[u8]>("t", &[], &frame, false)
            .await
            .unwrap()
            .unwrap();
        let expected = if protected {
            json!("<encrypted>")
        } else {
            json!(5)
        };
        assert_eq!(decoded.value, expected);
        assert_eq!(server.recorded.count("GET", local), 2);
        assert_eq!(server.recorded.count("GET", &global), 1);
    }
}

fn independent_writer(agrees: bool) -> Value {
    let schema = if agrees { DEP } else { r#""string""# };
    json!({"schema":schema,"guid":GUID_A})
}

#[tokio::test]
async fn an_import_must_agree_with_an_independent_guid_writer() {
    // ID 2 certifies A despite a denied global endpoint. ID 5 imports ID 3
    // in another context. Neither preparation looks up ID 3 by number.
    for when in ["first", "later", "late import GUID", "global GET only"] {
        let late_guid = when == "late import GUID";
        let before = when == "first" || late_guid;
        let only_get = when == "global GET only";
        for agrees in [false, true] {
            let writer = independent_writer(agrees);
            let dep = json!({"subject":":.other:dep","version":1,"id":3,"schema":DEP});
            let numbered = with_guid(dep.clone(), (!late_guid).then_some(GUID_A));
            let global = format!("/schemas/guids/{GUID_A}");
            let server = serve(vec![
                get("/schemas/ids/2", writer.clone()),
                get(
                    "/schemas/ids/5",
                    json!({"schema":ROOT,"guid":GUID_B,
                    "references":[{"name":"D","subject":":.other:dep","version":1}]}),
                ),
                get("/subjects/:.other:dep/versions/1", numbered),
                get(
                    "/subjects/:.other:dep/versions/latest",
                    with_guid(dep, Some(GUID_A)),
                ),
                if only_get {
                    get(&global, writer)
                } else {
                    route(
                        "GET",
                        &global,
                        403,
                        r#"{"error_code":40301,"message":"denied"}"#,
                    )
                },
            ])
            .await;
            let reg = client(&server);
            let enc = Encoder::new(reg.clone(), EncoderOptions::default());
            let certify = || async {
                if only_get {
                    reg.schema_by_guid(GUID_A.parse().unwrap()).await.unwrap();
                } else {
                    let other = enc
                        .resolve("t", &SchemaSelector::Id(2), true, None)
                        .await
                        .unwrap();
                    assert_eq!(other.info.guid.as_deref(), Some(GUID_A));
                }
            };
            if before {
                certify().await;
            }
            let root = enc.resolve("t", &SchemaSelector::Id(5), false, None).await;
            if before && !late_guid && !agrees {
                assert_conflict(&root.unwrap_err());
                continue;
            }
            let held = root.unwrap();
            let frame = enc.encode(&held, &record()).unwrap().bytes;
            let decoder = Decoder::new(
                Some(reg.clone()),
                DecoderOptions {
                    value: DecodeAs::Avro,
                    resolve_subjects: false,
                    ..Default::default()
                },
            )
            .unwrap();
            let none: Vec<(String, Option<Vec<u8>>)> = vec![];
            assert_eq!(
                decoder
                    .decode("t", &none, &frame, false)
                    .await
                    .unwrap()
                    .unwrap()
                    .value,
                record()
            );
            if !before {
                certify().await;
            }
            if late_guid {
                reg.version(
                    &Subject::in_context("dep", ".other"),
                    Version::Latest,
                    false,
                )
                .await
                .unwrap();
            }
            let encoded = enc.encode(&held, &record());
            let decoded = decoder.decode_prepared("t", &none, &frame, false);
            if agrees {
                assert_eq!(encoded.unwrap().bytes, frame);
                assert_eq!(decoded.unwrap().unwrap().value, record());
            } else {
                assert_conflict(&encoded.unwrap_err());
                assert_conflict(&decoded.unwrap_err());
            }
            assert_eq!(
                server
                    .recorded
                    .count("GET", "/contexts/.other/schemas/ids/3"),
                0
            );
        }
    }
}

// Registration plans and their receipts must retain the import's watch,
// even though they never construct an encoder or decoder for the parent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_global_writer_can_contradict_an_import_before_during_or_after_registration() {
    const POST: &str = "/subjects/s/versions";
    for (when, partial) in [
        ("before", false),
        ("during", false),
        ("after", false),
        ("before", true),
        ("during", true),
        ("after", true),
    ] {
        for agrees in [false, true] {
            let (gate, hold) = response_gate();
            let server = serve_with(move |method, path, _, _| {
                let body = match (method, path) {
                    ("GET", "/subjects/dep/versions/1") => {
                        json!({"subject":"dep","version":1,"id":3,"schema":DEP,"guid":GUID_A})
                    }
                    ("POST", "/subjects/dep/versions") => json!({"version":1,"id":3,"guid":GUID_A}),
                    ("GET", "/schemas/ids/2") => independent_writer(agrees),
                    ("GET", p) if partial && p == format!("/schemas/guids/{GUID_A}") => {
                        independent_writer(agrees)
                    }
                    ("GET", p) if p == format!("/schemas/guids/{GUID_A}") => {
                        return (
                            403,
                            r#"{"error_code":40301,"message":"denied"}"#.into(),
                            vec![],
                        );
                    }
                    ("POST", POST) => {
                        if when == "during" {
                            hold();
                        }
                        json!({"id":5,"version":1,"guid":GUID_B,"schema":ROOT,
                            "references":[{"name":"D","subject":"dep","version":1}]})
                    }
                    _ => return (400, "{}".into(), vec![]),
                };
                (200, body.to_string(), vec![])
            })
            .await;
            let reg = client(&server);
            if partial {
                // The only evidence for dep@1 is a textless receipt and the
                // submitted writer. No numeric GET or version GET can help.
                let dep = NewSchema::new(SchemaType::Avro, DEP);
                reg.register(&Subject::new("dep"), &dep, false)
                    .await
                    .unwrap();
            } else {
                reg.version(&Subject::new("dep"), Version::Number(1), false)
                    .await
                    .unwrap();
            }
            let enc = Encoder::new(reg.clone(), EncoderOptions::default());
            let certify = || async {
                if partial {
                    reg.schema_by_guid(GUID_A.parse().unwrap()).await.unwrap();
                } else {
                    enc.resolve("t", &SchemaSelector::Id(2), true, None)
                        .await
                        .unwrap();
                }
            };
            let subject = Subject::new("s");
            let schema = file("dep");
            let post = reg.register(&subject, &schema, false);
            let result = if when == "during" {
                tokio::join!(post, async {
                    gate.started().await;
                    certify().await;
                    gate.release();
                })
                .0
            } else {
                if when == "before" {
                    certify().await;
                }
                post.await
            };
            assert_eq!(
                server.recorded.count("POST", POST),
                usize::from(agrees || when != "before")
            );
            if partial {
                assert_eq!(server.recorded.count("GET", "/subjects/dep/versions/1"), 0);
            }
            let checked = if agrees || when == "after" {
                let receipt = result.unwrap();
                if when == "after" {
                    certify().await;
                }
                reg.registration_version(&subject, &schema, false, &receipt)
                    .await
            } else {
                Err(result.unwrap_err())
            };
            if agrees {
                assert_eq!(checked.unwrap(), Some(1));
            } else {
                let error = checked.unwrap_err();
                assert!(
                    error.is_writer_error() && error.to_string().contains("schema GUID"),
                    "{when}: {error}"
                );
            }
        }
    }
}

// A new plan has no rows to compare against. ID 2 has nevertheless fixed
// the global writer for A, including when a receipt omits the writer text.
#[tokio::test]
async fn a_registered_owner_must_agree_with_the_global_writer() {
    for case in [
        "lookup",
        "register",
        "partial",
        "late authority",
        "late owner",
    ] {
        for agrees in [false, true] {
            let full = json!({"subject":"dep","version":1,"id":3,"schema":DEP,"guid":GUID_A});
            let reply = match case {
                "register" => full.clone(),
                "late owner" => json!({"id":3,"version":1}),
                _ => json!({"id":3,"version":1,"guid":GUID_A}),
            };
            let server = serve(vec![
                get("/schemas/ids/2", independent_writer(agrees)),
                get("/subjects/dep/versions/latest", full.clone()),
                route("POST", "/subjects/dep", 200, &full.to_string()),
                route("POST", "/subjects/dep/versions", 200, &reply.to_string()),
            ])
            .await;
            let reg = client(&server);
            let enc = Encoder::new(reg.clone(), EncoderOptions::default());
            let certify = || enc.resolve("t", &SchemaSelector::Id(2), true, None);
            let subject = Subject::new("dep");
            let schema = NewSchema::new(SchemaType::Avro, DEP);
            if case != "late authority" {
                certify().await.unwrap();
            }
            let result = match case {
                "lookup" => reg
                    .lookup(&subject, &schema, false)
                    .await
                    .map(|row| Some(row.version)),
                "late authority" | "late owner" => {
                    let receipt = reg.register(&subject, &schema, false).await.unwrap();
                    if case == "late authority" {
                        certify().await.unwrap();
                    } else {
                        reg.version(&subject, Version::Latest, false).await.unwrap();
                    }
                    reg.registration_version(&subject, &schema, false, &receipt)
                        .await
                }
                _ => reg
                    .register(&subject, &schema, false)
                    .await
                    .map(|row| row.version),
            };
            if agrees {
                assert_eq!(result.unwrap(), Some(1), "{case}");
            } else {
                let error = result.unwrap_err();
                assert!(
                    error.is_writer_error() && error.to_string().contains("schema GUID"),
                    "{case}: {error}"
                );
            }
        }
    }
}

#[tokio::test]
async fn a_guidless_numeric_root_observes_late_global_conflicts() {
    for imports in [false, true] {
        for authority_first in [false, true] {
            for agrees in [false, true] {
                let local = if imports {
                    json!({"schema":ROOT,"references":[{"name":"D","subject":"dep","version":1}]})
                } else {
                    json!({"schema":DEP})
                };
                let mut version = with_guid(local.clone(), Some(GUID_A));
                let other = if agrees {
                    version.clone()
                } else {
                    independent_writer(false)
                };
                version["subject"] = json!("s");
                version["version"] = json!(1);
                version["id"] = json!(5);
                let mut numbered = version.clone();
                numbered.as_object_mut().unwrap().remove("guid");
                let server = serve(vec![
                    get("/schemas/ids/2", other),
                    get("/schemas/ids/5", local),
                    get("/subjects/s/versions/1", numbered),
                    get("/subjects/s/versions/latest", version),
                    get(
                        "/subjects/dep/versions/1",
                        json!({"subject":"dep","version":1,"id":3,"schema":DEP,"guid":GUID_B}),
                    ),
                ])
                .await;
                let reg = client(&server);
                let enc = Encoder::new(reg.clone(), EncoderOptions::default());
                let root = || enc.resolve("t", &SchemaSelector::Id(5), false, None);
                let held = root().await.unwrap();
                // The numbered selector learns only from its own pin and the
                // numeric endpoint; the same global check must cover both.
                let pin = SchemaSelector::parse("s@1", None).unwrap();
                let pinned = enc.resolve("t", &pin, false, None).await.unwrap();
                assert_eq!(pinned.info.guid, None);
                assert_eq!(held.info.guid, None);
                let input = if imports { record() } else { json!({"x":1}) };
                let before = enc.encode(&held, &input).unwrap();
                let certify = || enc.resolve("t", &SchemaSelector::Id(2), true, None);
                if authority_first {
                    certify().await.unwrap();
                }
                reg.version(&Subject::new("s"), Version::Latest, false)
                    .await
                    .unwrap();
                if !authority_first {
                    held.validate_writer().unwrap();
                    certify().await.unwrap();
                }
                let encoded = enc.encode(&held, &input);
                if agrees {
                    assert_eq!(encoded.unwrap().bytes, before.bytes);
                    assert_eq!(enc.encode(&pinned, &input).unwrap().bytes, before.bytes);
                    root().await.unwrap();
                } else {
                    assert_conflict(&encoded.unwrap_err());
                    assert_conflict(&enc.encode(&pinned, &input).unwrap_err());
                    assert_conflict(&root().await.unwrap_err());
                }
            }
        }
    }
}

fn context_codecs(
    server: &Mock,
    placement: IdPlacement,
) -> (Arc<RegistryClient>, Encoder, Decoder) {
    let mut config = kaf_codec::RegistryConfig::new(&server.url);
    config.context = ".b".into();
    let reg = Arc::new(RegistryClient::new(config).unwrap());
    let enc = Encoder::new(
        reg.clone(),
        EncoderOptions {
            placement,
            ..Default::default()
        },
    );
    let dec = Decoder::new(
        Some(reg.clone()),
        DecoderOptions {
            value: DecodeAs::Avro,
            resolve_subjects: false,
            ..Default::default()
        },
    )
    .unwrap();
    (reg, enc, dec)
}

/// The same GUID was verified in .a. A numeric writer in .b can use the
/// same binding explicitly, including with a normalized Avro name. A local
/// reference in .b is not the same binding, even with identical schema text.
#[tokio::test]
async fn codecs_compare_the_global_alias_in_its_verified_context() {
    let order = |ty, subject| {
        let schema = json!({"type":"record","name":"Order","namespace":"shop",
            "fields":[{"name":"price","type":ty}]});
        json!({"guid":GUID_A,"schema":schema.to_string(),"references":[
            {"name":"shop.Amount","subject":subject,"version":1}
        ]})
    };
    let amount = |subject| {
        let schema = json!({"type":"record","name":"shop.Amount",
            "fields":[{"name":"n","type":"int"}]});
        json!({"subject":subject,"version":1,"id":2,"schema":schema.to_string()})
    };
    let global = format!("/schemas/guids/{GUID_A}");
    let local = "/contexts/.b/schemas/ids/7";
    let dep = "/subjects/:.a:amount/versions/1";
    let wrong = "/subjects/:.b:amount/versions/1";
    for (ty, subject) in [
        ("shop.Amount", ":.a:amount"),
        ("Amount", ":.a:amount"),
        ("shop.Amount", "amount"),
        ("Amount", "amount"),
    ] {
        let mut verified = order("shop.Amount", "amount");
        verified["id"] = json!(7);
        let mut version = order(ty, subject);
        version["id"] = json!(7);
        version["subject"] = json!(":.b:orders");
        version["version"] = json!(1);
        let server = serve(vec![
            get(&global, verified.clone()),
            get("/contexts/.a/schemas/ids/7", verified),
            get(local, order(ty, subject)),
            get("/subjects/:.b:orders/versions/1", version),
            get(dep, amount(":.a:amount")),
            get(wrong, amount(":.b:amount")),
        ])
        .await;
        let (reg, enc, dec) = context_codecs(&server, IdPlacement::Prefix);
        let guid = GUID_A.parse().unwrap();
        assert_eq!(reg.inspect_guid(guid, ".a").await.unwrap().id(), Some(7));
        let frame = [0, 0, 0, 0, 7, 84];
        let input = json!({"price":{"n":42}});
        let writer = enc.resolve("t", &SchemaSelector::Id(7), false, None).await;
        let decoded = dec.decode::<&str, &[u8]>("t", &[], &frame, false).await;
        if subject == "amount" {
            for err in [writer.unwrap_err(), decoded.unwrap_err()] {
                assert!(
                    err.to_string()
                        .contains("conflicting writers for the same schema GUID"),
                    "{err}"
                );
            }
            assert_eq!(server.recorded.count("GET", local), 2);
            assert_eq!(server.recorded.count("GET", dep), 0);
        } else {
            let held = writer.unwrap();
            assert_eq!(enc.encode(&held, &input).unwrap().bytes, frame);
            assert_eq!(decoded.unwrap().unwrap().value, input);
            let pin = SchemaSelector::parse(":.b:orders@1", None).unwrap();
            let pinned = enc.resolve("t", &pin, false, None).await.unwrap();
            assert_eq!(enc.encode(&pinned, &input).unwrap().bytes, frame);
            // A GUID selector would resolve relative imports in .b. Refusing
            // that selection must not dispute the explicitly bound numeric ID.
            let direct = SchemaSelector::Guid(guid);
            assert_conflict(&enc.resolve("t", &direct, false, None).await.unwrap_err());
            assert_eq!(enc.encode(&held, &input).unwrap().bytes, frame);
            let cached = dec.decode_prepared::<&str, &[u8]>("t", &[], &frame, false);
            assert_eq!(cached.unwrap().unwrap().value, input);
            assert_eq!(server.recorded.count("GET", local), 1);
            assert_eq!(server.recorded.count("GET", dep), 1);
        }
        assert_eq!(server.recorded.count("GET", wrong), 0);
        assert_eq!(server.recorded.count("GET", &global), 1);
    }
}

/// Confluent normally omits the local ID from the global response. A bare
/// inspection doesn't certify a context, but resolving s@1 in default does.
#[tokio::test]
async fn direct_guid_reads_cannot_rebind_a_verified_import() {
    let global = format!("/schemas/guids/{GUID_A}");
    let local = "/contexts/.b/schemas/ids/7";
    let dep = "/subjects/dep/versions/1";
    let wrong = "/subjects/:.b:dep/versions/1";
    let missing = r#"{"error_code":40403,"message":"missing"}"#;
    let denied = r#"{"error_code":40301,"message":"denied"}"#;
    let child = |subject, schema| json!({"subject":subject,"version":1,"id":3,"schema":schema});
    for (subject, status) in [
        ("dep", None),
        (":.:dep", None),
        ("dep", Some(403)),
        (":.:dep", Some(403)),
        ("dep", Some(404)),
    ] {
        let mut writer = json!({"guid":GUID_A,"schema":ROOT,"references":[
            {"name":"D","subject":subject,"version":1}
        ]});
        let numeric = writer.clone();
        if status.is_some() {
            writer["id"] = json!(7);
        }
        let response = get(&global, writer.clone());
        writer["id"] = json!(7);
        writer["subject"] = json!("s");
        writer["version"] = json!(1);
        let server = serve(vec![
            response,
            get("/subjects/s/versions/1", writer),
            get("/schemas/ids/7", numeric),
            if status == Some(404) {
                route("GET", local, 404, missing)
            } else {
                route("GET", local, 403, denied)
            },
            get(dep, child("dep", DEP)),
            get(wrong, child(":.b:dep", DEP_OTHER)),
        ])
        .await;
        let (reg, enc, dec) = context_codecs(&server, IdPlacement::PrefixGuid);
        let guid = GUID_A.parse().unwrap();
        if status.is_none() {
            let first = reg.inspect_guid(guid, ".b").await.unwrap();
            assert_eq!((first.context(), first.id()), (".b", None));
        }
        let pin = SchemaSelector::parse("s@1", None).unwrap();
        let held = enc.resolve("t", &pin, false, None).await.unwrap();
        let frame = enc.encode(&held, &record()).unwrap().bytes;
        let inspection = reg.inspect_guid(guid, ".b").await;
        let selector = SchemaSelector::Guid(guid);
        let direct = enc.resolve("t", &selector, false, None).await;
        let decoded = dec.decode::<&str, &[u8]>("t", &[], &frame, false).await;
        if subject == "dep" && status != Some(404) {
            let error = inspection.err().expect("accepted a relative import in .b");
            for err in [error, direct.unwrap_err(), decoded.unwrap_err()] {
                if status.is_none() {
                    assert_conflict(&err);
                } else {
                    assert!(err.to_string().contains("HTTP 403"), "{err}");
                }
            }
        } else {
            // A definite miss selects default before checking the binding.
            let expected = if status == Some(404) {
                (".", Some(7))
            } else {
                (".b", None)
            };
            let inspected = inspection.unwrap();
            assert_eq!((inspected.context(), inspected.id()), expected);
            let writer = direct.unwrap();
            assert_eq!(writer.info.id, expected.1);
            assert_eq!(enc.encode(&writer, &record()).unwrap().bytes, frame);
            assert_eq!(decoded.unwrap().unwrap().value, record());
        }
        assert_eq!(enc.encode(&held, &record()).unwrap().bytes, frame);
        assert_eq!(server.recorded.count("GET", wrong), 0);
        assert_eq!(server.recorded.count("GET", dep), 1);
        assert_eq!(
            server.recorded.count("GET", local),
            if status.is_some() { 3 } else { 0 }
        );
        assert_eq!(server.recorded.count("GET", "/schemas/ids/7"), 1);
        assert_eq!(server.recorded.count("GET", &global), 1);
    }
}

/// The unqualified global reply initially disagrees with the import's
/// explicit default-context binding. Certification resolves that ambiguity,
/// but cannot make a rooted JSON reference portable to dir/mid.json.
#[tokio::test]
async fn a_verified_context_can_clear_an_imports_tentative_global_conflict() {
    let mid = |path, prefix| {
        json!({"schemaType":"JSON","guid":GUID_A,"schema":json!({"$ref":path}).to_string(),
        "references":[
            {"name":"/dir/leaf.json","subject":format!("{prefix}integer"),"version":1},
            {"name":"/leaf.json","subject":format!("{prefix}string"),"version":1}
        ]})
    };
    let global = format!("/schemas/guids/{GUID_A}");
    for leaf in ["leaf.json", "/leaf.json"] {
        let mut imported = mid("leaf.json", ":.:");
        imported["subject"] = json!(":.other:mid");
        imported["version"] = json!(1);
        imported["id"] = json!(3);
        let server = serve(vec![
            get(&global, mid(leaf, "")),
            get("/schemas/ids/2", mid("leaf.json", "")),
            get(
                "/schemas/ids/5",
                json!({"schemaType":"JSON","schema":r#"{"$ref":"dir/mid.json"}"#,
                    "references":[{"name":"dir/mid.json","subject":":.other:mid","version":1}]}),
            ),
            get("/subjects/:.other:mid/versions/1", imported),
            get(
                "/subjects/integer/versions/1",
                json!({"subject":"integer","version":1,"id":4,"schemaType":"JSON",
                    "schema":r#"{"type":"integer"}"#}),
            ),
            get(
                "/subjects/string/versions/1",
                json!({"subject":"string","version":1,"id":6,"schemaType":"JSON",
                    "schema":r#"{"type":"string"}"#}),
            ),
        ])
        .await;
        let reg = client(&server);
        let enc = Encoder::new(
            reg.clone(),
            EncoderOptions {
                validate: true,
                ..Default::default()
            },
        );
        let held = enc
            .resolve("t", &SchemaSelector::Id(5), false, None)
            .await
            .unwrap();
        let before = enc.encode(&held, &json!(42)).unwrap();
        reg.schema_by_guid(GUID_A.parse().unwrap()).await.unwrap();
        assert_conflict(&enc.encode(&held, &json!(42)).unwrap_err());
        enc.resolve("t", &SchemaSelector::Id(2), false, None)
            .await
            .unwrap();
        let after = enc.encode(&held, &json!(42));
        if leaf == "leaf.json" {
            assert_eq!(after.unwrap(), before);
        } else {
            assert_conflict(&after.unwrap_err());
        }
        assert_eq!(server.recorded.count("GET", &global), 1);
        assert_eq!(
            server
                .recorded
                .count("GET", "/subjects/:.other:mid/versions/1"),
            1
        );
    }
}

#[tokio::test]
async fn a_verified_context_supersedes_an_imports_tentative_global_match() {
    // The global response alone has no owner. Its relative reference agrees
    // in the import's context, until an independent selector verifies it in
    // the default context. An explicitly qualified reference agrees in both.
    const WRAPPER: &str = r#"{"type":"record","name":"Outer","fields":[{"name":"r","type":"R"}]}"#;
    for qualified in [false, true] {
        let subject = if qualified { ":.other:dep" } else { "dep" };
        let global = json!({"schema":ROOT,"guid":GUID_A,
            "references":[{"name":"D","subject":subject,"version":1}]});
        let server = serve(vec![
            get(&format!("/schemas/guids/{GUID_A}"), global.clone()),
            get("/schemas/ids/2", global),
            get(
                "/schemas/ids/5",
                json!({"schema":WRAPPER,
                "references":[{"name":"R","subject":":.other:mid","version":1}]}),
            ),
            get(
                "/subjects/:.other:mid/versions/1",
                json!({"subject":":.other:mid","version":1,
                "id":3,"schema":ROOT,"guid":GUID_A,
                "references":[{"name":"D","subject":"dep","version":1}]}),
            ),
            get(
                "/subjects/:.other:dep/versions/1",
                json!({"subject":":.other:dep","version":1,"id":4,"schema":DEP}),
            ),
            get(
                "/subjects/dep/versions/1",
                json!({"subject":"dep","version":1,"id":4,"schema":DEP}),
            ),
        ])
        .await;
        let reg = client(&server);
        reg.schema_by_guid(GUID_A.parse().unwrap()).await.unwrap();
        let enc = Encoder::new(reg, EncoderOptions::default());
        let held = enc
            .resolve("t", &SchemaSelector::Id(5), false, None)
            .await
            .unwrap();
        let input = json!({"r":record()});
        let before = enc.encode(&held, &input).unwrap();
        enc.resolve("t", &SchemaSelector::Id(2), true, None)
            .await
            .unwrap();
        let after = enc.encode(&held, &input);
        if qualified {
            assert_eq!(after.unwrap().bytes, before.bytes);
        } else {
            assert_conflict(&after.unwrap_err());
        }
    }
}
