//! An import is a claim, not a certification of a global writer.
use super::*;
use kaf_testkit::registry::{Route, response_gate, route, serve};

fn get(path: &str, body: Value) -> Route {
    route("GET", path, 200, &body.to_string())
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
