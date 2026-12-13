//! A writer at the retrieval root and the same document at dir/mid.json
//! have different bases for resolving a relative JSON Schema reference.

use std::sync::Arc;

use kaf_codec::registry::{NewSchema, Reference};
use kaf_codec::{
    Compiled, DecodeAs, Decoder, DecoderOptions, Encoder, EncoderOptions, IdPlacement,
    RegistryClient, RegistryConfig, RegistryError, SchemaSelector, SchemaType, Subject, Version,
};
use kaf_testkit::registry::{Mock, response_gate, route, serve, serve_with};
use serde_json::{Value, json};

const REGISTER: &str = "/subjects/:.dst:mid/versions";
const NUMBERED: &str = "/subjects/:.dst:mid/versions/5";
const LATEST: &str = "/subjects/:.dst:mid/versions/latest";
const RELATIVE: &str = r#"{"$ref":"leaf.json","title":"Mid"}"#;
const ROOTED: &str = r#"{"$ref":"/leaf.json","title":"Mid"}"#;
const FORMATTED: &str = r#"{ "title": "Mid", "$ref": "leaf.json" }"#;

fn reference(name: &str, subject: &str, version: i32) -> Reference {
    Reference {
        name: name.into(),
        subject: subject.into(),
        version,
    }
}

fn mid() -> NewSchema {
    let mut file = NewSchema::new(SchemaType::Json, RELATIVE);
    file.references = vec![
        reference("/dir/leaf.json", ":.dst:integer", 1),
        reference("/leaf.json", ":.dst:string", 1),
    ];
    file
}

fn stored(text: &str) -> Value {
    json!({"subject":":.dst:mid","version":5,"id":11,"schemaType":"JSON","schema":text,
        "references":[reference("/leaf.json", "string", 1),reference("/dir/leaf.json", "integer", 1)]})
}

async fn registry(text: &str) -> (Mock, RegistryClient) {
    registry_with_lookup(text, text).await
}

async fn registry_with_lookup(text: &str, lookup: &str) -> (Mock, RegistryClient) {
    registry_with_posts(text, lookup, json!({"id":11,"version":5})).await
}

async fn registry_with_posts(
    text: &str,
    lookup: &str,
    registration: Value,
) -> (Mock, RegistryClient) {
    let leaf = |kind, id| {
        let subject = format!(":.dst:{kind}");
        route(
            "GET",
            &format!("/subjects/{subject}/versions/1"),
            200,
            &json!({"subject":subject,"version":1,"id":id,"schemaType":"JSON",
                "schema":json!({"type":kind}).to_string()})
            .to_string(),
        )
    };
    let reply = stored(text).to_string();
    let mock =
        serve(vec![
        route("POST", REGISTER, 200, &registration.to_string()),
        route("POST", "/subjects/:.dst:mid", 200, &stored(lookup).to_string()),
        route("GET", NUMBERED, 200, &reply),
        route("GET", LATEST, 200, &reply),
        route(
            "GET",
            "/contexts/.dst/schemas/ids/11",
            200,
            &json!({"schemaType":"JSON", "schema":text, "references":stored(text)["references"]})
                .to_string(),
        ),
        route(
            "GET",
            "/schemas/ids/12",
            200,
            &json!({"schemaType":"JSON", "schema":r#"{"$ref":"dir/mid.json"}"#,
                "references":[reference("dir/mid.json", ":.dst:mid", 5)]})
            .to_string(),
        ),
        leaf("integer", 2),
        leaf("string", 3),
    ])
        .await;
    let client = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
    (mock, client)
}

fn conflict(err: RegistryError) {
    assert!(
        matches!(err, RegistryError::WriterConflict(ref name) if name == ":.dst:mid@5"),
        "{err}"
    );
}

#[tokio::test]
async fn discovering_a_standalone_rewrite_expires_prepared_parents_but_not_the_root() {
    for (text, lookup, portable) in [
        (ROOTED, ROOTED, false),
        (FORMATTED, FORMATTED, false),
        (RELATIVE, ROOTED, false),
        (RELATIVE, ROOTED, true),
        (RELATIVE, FORMATTED, true),
    ] {
        let value = if text == ROOTED {
            json!("ok")
        } else {
            json!(42)
        };
        let (mock, client) = registry_with_lookup(text, lookup).await;
        let reg = Arc::new(client);
        let enc = Encoder::new(
            reg.clone(),
            EncoderOptions {
                validate: true,
                ..Default::default()
            },
        );
        let dec = Decoder::new(
            Some(reg.clone()),
            DecoderOptions {
                value: DecodeAs::JsonSchema,
                validate: true,
                resolve_subjects: false,
                ..Default::default()
            },
        )
        .unwrap();
        let selector = SchemaSelector::Id(12);
        let parent = enc.resolve("t", &selector, false, None).await.unwrap();
        let frame = enc.encode(&parent, &value).unwrap().bytes;
        let headers: &[(&str, Option<&[u8]>)] = &[];
        assert_eq!(
            dec.decode("t", headers, &frame, false)
                .await
                .unwrap()
                .unwrap()
                .value,
            value
        );
        let root = enc
            .resolve(
                "t",
                &SchemaSelector::parse(":.dst:mid@5", None).unwrap(),
                false,
                None,
            )
            .await
            .unwrap();
        let at_root = enc.encode(&root, &json!("ok")).unwrap();

        // A portable lookup must reject the rewrite. The contradictory
        // observation still matters to parents prepared before that failure.
        let subject = Subject::in_context("mid", "dst");
        let mut plan = reg.writer_checks();
        if portable {
            plan.require_portable(&subject);
        }
        let result = plan.lookup(&subject, &mid(), false).await;
        if portable && lookup == ROOTED {
            conflict(result.unwrap_err());
        } else {
            result.unwrap();
        }
        let before = mock.recorded.requests.lock().unwrap().len();
        assert_eq!(enc.encode(&root, &json!("ok")).unwrap(), at_root);
        let encoded = enc.encode(&parent, &value);
        let decoded = dec.decode_prepared("t", headers, &frame, false);
        assert_eq!(mock.recorded.requests.lock().unwrap().len(), before);
        let fresh = enc.resolve("t", &selector, false, None).await;
        if lookup == ROOTED {
            for err in [encoded.unwrap_err(), decoded.unwrap_err()] {
                let message = err.to_string();
                assert!(
                    message.contains("conflicting writers") && message.contains(NUMBERED),
                    "{message}"
                );
            }
            let err = fresh.unwrap_err();
            assert!(
                matches!(err.registry(), Some(RegistryError::WriterConflict(pin)) if pin == ":.dst:mid@5"),
                "{err}"
            );
        } else {
            assert_eq!(encoded.unwrap().bytes, frame);
            assert_eq!(decoded.unwrap().unwrap().value, value);
            assert_eq!(enc.encode(&fresh.unwrap(), &value).unwrap().bytes, frame);
        }
    }
}

#[tokio::test]
async fn only_contradictory_json_replies_revoke_the_standalone_writer() {
    let changed = r#"{"type":"integer"}"#;
    let mut rewritten = mid();
    rewritten.schema = changed.into();
    let mut repinned = mid();
    repinned.references[0].version = 2;
    let summary = json!({"id":11,"version":5});
    for (file, lookup, reply, revoke) in [
        (&rewritten, Some(FORMATTED), summary.clone(), false),
        (&rewritten, Some(changed), summary.clone(), true),
        (&rewritten, None, summary.clone(), false),
        (
            &rewritten,
            None,
            json!({"id":11,"version":5,"schema":changed}),
            true,
        ),
        (&repinned, None, summary, false),
        (
            &repinned,
            None,
            json!({"id":11,"version":5,"schema":RELATIVE}),
            false,
        ),
        (
            &repinned,
            None,
            json!({"id":11,"version":5,"references":null}),
            false,
        ),
        (
            &repinned,
            None,
            json!({"id":11,"version":5,"references":[]}),
            true,
        ),
        (
            &repinned,
            None,
            json!({"id":11,"version":5,"references":repinned.references}),
            true,
        ),
    ] {
        let (mock, client) = registry_with_posts(RELATIVE, lookup.unwrap_or(RELATIVE), reply).await;
        let reg = Arc::new(client);
        let enc = Encoder::new(
            reg.clone(),
            EncoderOptions {
                validate: true,
                ..Default::default()
            },
        );
        let selector = SchemaSelector::parse(":.dst:mid@5", None).unwrap();
        let held = enc.resolve("t", &selector, false, None).await.unwrap();
        let frame = enc.encode(&held, &json!("ok")).unwrap();
        let subject = Subject::in_context("mid", "dst");
        if lookup.is_some() {
            conflict(reg.lookup(&subject, file, false).await.unwrap_err());
        } else {
            conflict(reg.register(&subject, file, false).await.unwrap_err());
            assert_eq!(mock.recorded.count("POST", REGISTER), 1);
            let requests = mock.recorded.requests.lock().unwrap();
            let (_, body) = requests.last().unwrap().split_once("\r\n\r\n").unwrap();
            assert_eq!(
                serde_json::from_str::<Value>(body).unwrap(),
                json!({"schemaType":"JSON","schema":file.schema,"references":file.references})
            );
        }
        let result = enc.encode(&held, &json!("ok"));
        if revoke {
            let err = result.unwrap_err();
            assert!(
                matches!(err.registry(), Some(RegistryError::InvalidResponse { url, message })
                if url.ends_with(NUMBERED) && message.contains("conflicting writers")),
                "{err}"
            );
        } else {
            // A mismatched file alone is not evidence against the held writer.
            assert_eq!(result.unwrap(), frame);
        }
    }
}

#[tokio::test]
async fn portable_registration_reuses_a_verified_lookup_but_not_an_earlier_submission() {
    for verified in [true, false] {
        let mock = serve(vec![
            route(
                "POST",
                "/subjects/:.dst:mid",
                200,
                &stored(FORMATTED).to_string(),
            ),
            route("POST", REGISTER, 200, r#"{"id":11,"version":5}"#),
            if verified {
                route(
                    "GET",
                    NUMBERED,
                    403,
                    r#"{"error_code":40301,"message":"Forbidden"}"#,
                )
            } else {
                route("GET", NUMBERED, 200, &stored(ROOTED).to_string())
            },
        ])
        .await;
        let reg = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
        let subject = Subject::in_context("mid", "dst");
        let first = if verified {
            reg.lookup(&subject, &mid(), false).await.unwrap();
            "/subjects/:.dst:mid"
        } else {
            reg.register(&subject, &mid(), false).await.unwrap();
            REGISTER
        };
        let mut plan = reg.writer_checks();
        plan.require_portable(&subject);
        let registered = plan.register(&subject, &mid(), false).await;
        let requests = mock.recorded.requests.lock().unwrap();
        assert_eq!(requests.len(), if verified { 2 } else { 3 }, "{requests:?}");
        for (request, path) in requests.iter().zip([first, REGISTER]) {
            assert!(request.starts_with(&format!("POST {path} ")));
            let body: Value =
                serde_json::from_str(request.split_once("\r\n\r\n").unwrap().1).unwrap();
            assert_eq!(
                body,
                json!({"schemaType":"JSON","schema":RELATIVE,"references":mid().references})
            );
        }
        if verified {
            assert_eq!(registered.unwrap().version, Some(5));
        } else {
            conflict(registered.unwrap_err());
            assert!(requests[2].starts_with(&format!("GET {NUMBERED} ")));
        }
    }
}

#[tokio::test]
async fn deferred_dependency_cannot_use_the_standalone_root_rewrite() {
    let subject = Subject::in_context("mid", "dst");
    for browse in [None, Some(Version::Number(5)), Some(Version::Latest)] {
        let (mock, reg) = registry(ROOTED).await;
        reg.register(&subject, &mid(), false).await.unwrap();
        assert_eq!(mock.recorded.requests.lock().unwrap().len(), 1);
        if let Some(version) = browse {
            // Standalone control. Its accepted normalization cannot become
            // evidence that the stored writer is safe to use as a child.
            let root = reg.version(&subject, version, false).await.unwrap();
            assert_eq!(root.schema, ROOTED);
        }
        let dependency = [reference("dir/mid.json", "mid", 5)];
        conflict(
            reg.resolve_references(&dependency, ".dst")
                .await
                .unwrap_err(),
        );
        let requests = mock.recorded.requests.lock().unwrap();
        assert!(requests[0].starts_with(&format!("POST {REGISTER} ")));
        let version = if browse == Some(Version::Latest) {
            LATEST
        } else {
            NUMBERED
        };
        assert!(requests[1].starts_with(&format!("GET {version} ")));
        if browse.is_some() {
            assert_eq!(requests.len(), 2);
        }
    }
}

#[tokio::test]
async fn portable_readback_is_strict_even_on_a_later_standalone_browse() {
    let (mock, reg) = registry(ROOTED).await;
    let subject = Subject::in_context("mid", "dst");
    let mut plan = reg.writer_checks();
    plan.require_portable(&subject);
    conflict(plan.register(&subject, &mid(), false).await.unwrap_err());
    conflict(
        reg.version(&subject, Version::Number(5), false)
            .await
            .unwrap_err(),
    );
    let requests = mock.recorded.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert!(
        requests[1..]
            .iter()
            .all(|req| req.starts_with(&format!("GET {NUMBERED} ")))
    );
}

#[tokio::test]
async fn a_standalone_lookup_cannot_erase_the_original_submission() {
    let (mock, reg) = registry(ROOTED).await;
    let subject = Subject::in_context("mid", "dst");
    reg.register(&subject, &mid(), false).await.unwrap();
    let mut rooted = mid();
    rooted.schema = ROOTED.into();
    reg.lookup(&subject, &rooted, false).await.unwrap();
    reg.version(&subject, Version::Number(5), false)
        .await
        .unwrap();
    let dependency = [reference("dir/mid.json", "mid", 5)];
    conflict(
        reg.resolve_references(&dependency, ".dst")
            .await
            .unwrap_err(),
    );
    assert_eq!(mock.recorded.requests.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn formatting_only_is_portable_and_readback_warms_the_exact_pin() {
    for portable in [false, true] {
        let (mock, reg) = registry(FORMATTED).await;
        let subject = Subject::in_context("mid", "dst");
        let mut plan = reg.writer_checks();
        if portable {
            plan.require_portable(&subject);
        }
        plan.register(&subject, &mid(), false).await.unwrap();
        assert_eq!(
            mock.recorded.requests.lock().unwrap().len(),
            1 + usize::from(portable)
        );
        assert_eq!(
            reg.version(&subject, Version::Number(5), false)
                .await
                .unwrap()
                .schema,
            FORMATTED
        );
        let docs = reg
            .resolve_references(&[reference("dir/mid.json", "mid", 5)], ".dst")
            .await
            .unwrap();
        assert_eq!(docs.len(), 3);
        let parent = r#"{"$ref":"dir/mid.json"}"#;
        let Compiled::Json(codec) =
            Compiled::compile(SchemaType::Json, parent, &docs, "parent").unwrap()
        else {
            panic!("expected a JSON Schema writer");
        };
        codec.validate(&json!(42)).unwrap();
        assert!(codec.validate(&json!("42")).is_err());
        let requests = mock.recorded.requests.lock().unwrap();
        assert_eq!(requests.len(), 4);
        assert_eq!(
            requests
                .iter()
                .filter(|req| req.starts_with(&format!("GET {NUMBERED} ")))
                .count(),
            1
        );
    }
}

const MID_ID: &str = "/contexts/.dst/schemas/ids/11";
const PARENT_REGISTER: &str = "/subjects/parent/versions";
const PARENT_LOOKUP: &str = "/subjects/parent";

fn parent_file() -> NewSchema {
    let mut file = NewSchema::new(SchemaType::Json, PARENT);
    file.references = vec![reference("dir/mid.json", ":.dst:mid", 5)];
    file
}

// Only the ID GET changes: denied during certification, then readable.
// No GUID or version response can reveal the new spelling.
async fn numeric_world(
    late: &'static str,
    hold_parent: impl Fn() -> bool + Send + Sync + 'static,
) -> (Mock, Encoder) {
    numeric_server(Some(late), move |method, path| {
        if matches!((method, path), ("POST", PARENT_REGISTER | PARENT_LOOKUP)) {
            hold_parent();
        }
        None
    })
    .await
}

fn numeric_document(text: &str) -> Value {
    json!({"schemaType":"JSON","schema":text,"references":stored(text)["references"]})
}

// The first ID read is denied. With no default disclosure the endpoint
// stays denied unless the test explicitly supplies a reply.
async fn numeric_server(
    late: Option<&'static str>,
    reply: impl Fn(&str, &str) -> Option<Value> + Send + Sync + 'static,
) -> (Mock, Encoder) {
    use std::sync::atomic::{AtomicBool, Ordering};
    let deny = AtomicBool::new(true);
    let parent =
        json!({"schemaType":"JSON", "schema":PARENT, "references":parent_file().references});
    let server = serve_with(move |method, path, _, _| {
        let denied = || {
            (
                403,
                r#"{"error_code":40301,"message":"denied"}"#.into(),
                vec![],
            )
        };
        if method == "GET" && path == MID_ID && deny.swap(false, Ordering::Relaxed) {
            return denied();
        }
        if let Some(doc) = reply(method, path) {
            return (200, doc.to_string(), vec![]);
        }
        let reply = match (method, path) {
            ("GET", MID_ID) => match late {
                Some(text) => numeric_document(text),
                None => return denied(),
            },
            ("POST", REGISTER) => json!({"id":11}),
            ("GET", NUMBERED) => stored(RELATIVE),
            ("GET", "/subjects/:.dst:integer/versions/1") => json!({"subject":":.dst:integer",
                "version":1,"id":2,"schemaType":"JSON","schema":r#"{"type":"integer"}"#}),
            ("GET", "/subjects/:.dst:string/versions/1") => json!({"subject":":.dst:string",
                "version":1,"id":3,"schemaType":"JSON","schema":r#"{"type":"string"}"#}),
            ("GET", "/schemas/ids/12") => parent.clone(),
            ("POST", PARENT_REGISTER | PARENT_LOOKUP) => {
                let mut reply = parent.clone();
                reply["id"] = json!(12);
                reply["version"] = json!(1);
                reply["subject"] = json!("parent");
                reply
            }
            _ => return (400, "{}".into(), vec![]),
        };
        (200, reply.to_string(), vec![])
    })
    .await;
    let reg = Arc::new(RegistryClient::new(RegistryConfig::new(&server.url)).unwrap());
    let enc = Encoder::new(
        reg,
        EncoderOptions {
            validate: true,
            ..Default::default()
        },
    );
    (server, enc)
}

async fn register_file(
    enc: &Encoder,
    subject: Subject,
    file: &NewSchema,
) -> kaf_codec::EncodeSchema {
    enc.from_file("t", file, Some(subject), true, false, None)
        .await
        .unwrap()
}

#[track_caller]
fn numeric_conflict(error: impl std::fmt::Display) {
    let expected = RegistryError::WriterConflict("schema ID 11".into());
    assert!(error.to_string().contains(&expected.to_string()), "{error}");
}

#[tokio::test]
async fn numeric_disclosure_rechecks_held_imports_after_file_or_selector_certification() {
    for late in [ROOTED, FORMATTED] {
        for selector in [false, true] {
            let (server, enc) = numeric_world(late, || false).await;
            let reg = enc.registry();
            let root = if selector {
                let mid = SchemaSelector::parse(":.dst:mid@5", None).unwrap();
                enc.resolve("t", &mid, false, None).await.unwrap()
            } else {
                register_file(&enc, Subject::in_context("mid", "dst"), &mid()).await
            };
            let at_root = enc.encode(&root, &json!("ok")).unwrap();
            let parent = SchemaSelector::Id(12);
            let by_id = enc.resolve("t", &parent, false, None).await.unwrap();
            let file = register_file(&enc, Subject::new("parent"), &parent_file()).await;
            let frame = enc.encode(&by_id, &json!(42)).unwrap();
            assert_eq!(enc.encode(&file, &json!(42)).unwrap(), frame);
            let dec = Decoder::new(
                Some(reg.clone()),
                DecoderOptions {
                    value: DecodeAs::JsonSchema,
                    validate: true,
                    resolve_subjects: false,
                    ..Default::default()
                },
            )
            .unwrap();
            let headers: &[(&str, Option<&[u8]>)] = &[];
            assert_eq!(
                dec.decode("t", headers, &frame.bytes, false)
                    .await
                    .unwrap()
                    .unwrap()
                    .value,
                json!(42)
            );
            assert_eq!(server.recorded.count("GET", MID_ID), 1);
            assert_eq!(reg.schema_by_id(".dst", 11).await.unwrap().schema, late);

            let decoded = dec.decode_prepared("t", headers, &frame.bytes, false);
            if late == ROOTED {
                numeric_conflict(enc.encode(&by_id, &json!(42)).unwrap_err());
                numeric_conflict(enc.encode(&file, &json!(42)).unwrap_err());
                numeric_conflict(decoded.unwrap_err());
                numeric_conflict(enc.resolve("t", &parent, false, None).await.unwrap_err());
            } else {
                assert_eq!(decoded.unwrap().unwrap().value, json!(42));
                let fresh = enc.resolve("t", &parent, false, None).await.unwrap();
                for writer in [&by_id, &file, &fresh] {
                    assert_eq!(enc.encode(writer, &json!(42)).unwrap(), frame);
                }
            }
            assert_eq!(enc.encode(&root, &json!("ok")).unwrap(), at_root);
            assert_eq!(server.recorded.count("GET", MID_ID), 2);
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn numeric_disclosure_checks_the_import_before_and_during_parent_posts() {
    let subject = Subject::new("parent");
    let schema = parent_file();
    for late in [ROOTED, FORMATTED] {
        for register in [false, true] {
            let (gate, hold) = response_gate();
            let (server, enc) = numeric_world(late, hold).await;
            let reg = enc.registry();
            let child = Subject::in_context("mid", "dst");
            let root = register_file(&enc, child.clone(), &mid()).await;
            reg.version(&child, Version::Number(5), false)
                .await
                .unwrap();
            let post = || async {
                if register {
                    reg.register(&subject, &schema, false).await.map(|r| r.id)
                } else {
                    reg.lookup(&subject, &schema, false).await.map(|r| r.id)
                }
            };
            let (pending, ()) = tokio::join!(post(), async {
                gate.started().await;
                assert_eq!(server.recorded.count("GET", MID_ID), 1);
                assert_eq!(reg.schema_by_id(".dst", 11).await.unwrap().schema, late);
                gate.release();
            });
            for result in [pending, post().await] {
                if late == ROOTED {
                    numeric_conflict(result.unwrap_err());
                } else {
                    assert_eq!(result.unwrap(), 12);
                }
            }
            let path = if register {
                PARENT_REGISTER
            } else {
                PARENT_LOOKUP
            };
            assert_eq!(
                server.recorded.count("POST", path),
                if late == ROOTED { 1 } else { 2 }
            );
            assert_eq!(server.recorded.count("GET", MID_ID), 2);
            enc.encode(&root, &json!("ok")).unwrap();
        }
    }
}

async fn check_numeric_parents(enc: &Encoder, held: &kaf_codec::EncodeSchema, conflict: bool) {
    let encoded = enc.encode(held, &json!(42));
    let fresh = enc.resolve("t", &SchemaSelector::Id(12), false, None).await;
    if conflict {
        numeric_conflict(encoded.unwrap_err());
        numeric_conflict(fresh.unwrap_err());
    } else {
        assert_eq!(
            enc.encode(&fresh.unwrap(), &json!(42)).unwrap(),
            encoded.unwrap()
        );
    }
}

/// The two ID replies are both valid at the root. The GUID can enrich
/// the cached reply, but cannot erase either spelling for import purposes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn numeric_disclosure_overlapping_id_reads_keep_both_spellings() {
    for (first, late) in [
        (RELATIVE, ROOTED),
        (ROOTED, RELATIVE),
        (RELATIVE, FORMATTED),
    ] {
        for enrich in [true, false] {
            let (gate, hold) = response_gate();
            let (server, enc) = numeric_server(None, move |method, path| {
                if (method, path) != ("GET", MID_ID) {
                    return None;
                }
                let delayed = hold();
                let mut doc = numeric_document(if delayed { late } else { first });
                if delayed == enrich {
                    doc["guid"] = json!(GUID);
                }
                Some(doc)
            })
            .await;
            let root = register_file(&enc, Subject::in_context("mid", "dst"), &mid()).await;
            let parent = enc
                .resolve("t", &SchemaSelector::Id(12), false, None)
                .await
                .unwrap();
            enc.encode(&parent, &json!(42)).unwrap();
            let reg = enc.registry();
            let (delayed, ()) = tokio::join!(reg.schema_by_id(".dst", 11), async {
                gate.started().await;
                let reply = reg.schema_by_id(".dst", 11).await.unwrap();
                assert_eq!(reply.schema, first);
                assert_eq!(reply.guid.as_deref(), (!enrich).then_some(GUID));
                check_numeric_parents(&enc, &parent, first == ROOTED).await;
                gate.release();
            });
            assert_eq!(delayed.unwrap().schema, late);
            let cached = reg.schema_by_id(".dst", 11).await.unwrap();
            assert_eq!(cached.guid.as_deref(), Some(GUID));
            assert_eq!(cached.schema, if enrich { late } else { first });
            check_numeric_parents(&enc, &parent, first == ROOTED || late == ROOTED).await;
            enc.encode(&root, &json!("ok")).unwrap();
            assert_eq!(server.recorded.count("GET", MID_ID), 3);
        }
    }
}

const ALIAS_LOOKUP: &str = "/subjects/:.dst:alias";
const ALIAS_REGISTER: &str = "/subjects/:.dst:alias/versions";
const OTHER_TITLE: &str = r#"{"$ref":"leaf.json","title":"Caller"}"#;

// Drop the POST plan without certifying the reply through an encoder. The
// existing parent depends on mid@5, not the alias or a versionless receipt.
async fn live_numeric_post(
    path: &'static str,
    submitted: &str,
    disclosed: Option<&str>,
    id_first: bool,
) {
    let (subject, version) = if path == REGISTER {
        (Subject::in_context("mid", "dst"), None)
    } else {
        (Subject::in_context("alias", "dst"), Some(5))
    };
    let mut reply = disclosed.map_or_else(|| json!({}), numeric_document);
    reply["id"] = json!(11);
    if let Some(number) = version {
        reply["subject"] = json!(subject.qualified());
        reply["version"] = json!(number);
    }
    let alias_first = !id_first && path == REGISTER && disclosed.is_some();
    let (server, enc) = numeric_server(Some(RELATIVE), move |method, target| {
        if alias_first && (method, target) == ("POST", ALIAS_REGISTER) {
            let mut first = numeric_document(RELATIVE);
            first["id"] = json!(11);
            return Some(first);
        }
        ((method, target) == ("POST", path)).then(|| reply.clone())
    })
    .await;
    let reg = enc.registry();
    let selector = SchemaSelector::parse(":.dst:mid@5", None).unwrap();
    let root = if id_first {
        let root = enc.resolve("t", &selector, false, None).await.unwrap();
        enc.encode(&root, &json!("ok")).unwrap();
        assert_eq!(reg.schema_by_id(".dst", 11).await.unwrap().schema, RELATIVE);
        Some(root)
    } else {
        let denied = reg.schema_by_id(".dst", 11).await.unwrap_err();
        assert_eq!(denied.status(), Some(403));
        None
    };
    let parent = enc
        .resolve("t", &SchemaSelector::Id(12), false, None)
        .await
        .unwrap();
    enc.encode(&parent, &json!(42)).unwrap();
    if alias_first {
        // A first agreeing, versionless POST must not hide a second one
        // that changes the import base before the ID can be read.
        let alias = Subject::in_context("alias", "dst");
        let first = reg.register(&alias, &mid(), false).await.unwrap();
        assert_eq!((first.id, first.version), (11, None));
        check_numeric_parents(&enc, &parent, false).await;
    }

    let mut file = mid();
    file.schema = submitted.into();
    let result = if path == ALIAS_LOOKUP {
        reg.lookup(&subject, &file, false)
            .await
            .map(|r| (r.id, Some(r.version)))
    } else {
        reg.register(&subject, &file, false)
            .await
            .map(|r| (r.id, r.version))
    };
    assert_eq!(server.recorded.count("POST", path), 1);
    if submitted == OTHER_TITLE {
        let pin = version.map_or_else(|| subject.qualified(), |v| format!("{subject}@{v}"));
        assert!(
            matches!(result, Err(RegistryError::WriterConflict(ref name)) if *name == pin),
            "{result:?}"
        );
    } else {
        assert_eq!(result.unwrap(), (11, version));
    }
    let restricted = disclosed == Some(ROOTED);
    check_numeric_parents(&enc, &parent, restricted).await;
    assert_eq!(
        server.recorded.count("GET", MID_ID),
        1 + usize::from(id_first)
    );
    assert_eq!(reg.schema_by_id(".dst", 11).await.unwrap().schema, RELATIVE);
    if let Some(root) = root {
        enc.encode(&root, &json!("ok")).unwrap();
    }
    let fresh = enc.resolve("t", &selector, false, None).await.unwrap();
    enc.encode(&fresh, &json!("ok")).unwrap();
    check_numeric_parents(&enc, &parent, restricted).await;
    assert_eq!(server.recorded.count("GET", MID_ID), 2);
    assert_eq!(server.recorded.count("GET", NUMBERED), 1);
}

#[tokio::test]
async fn numeric_disclosure_live_post_after_id() {
    for path in [REGISTER, ALIAS_REGISTER] {
        for disclosed in [FORMATTED, ROOTED] {
            live_numeric_post(path, RELATIVE, Some(disclosed), true).await;
        }
    }
}

#[tokio::test]
async fn numeric_disclosure_live_post_before_id() {
    for path in [REGISTER, ALIAS_REGISTER] {
        for disclosed in [FORMATTED, ROOTED] {
            live_numeric_post(path, RELATIVE, Some(disclosed), false).await;
        }
    }
}

#[tokio::test]
async fn numeric_disclosure_live_post_rejected_submission() {
    for path in [REGISTER, ALIAS_REGISTER] {
        for id_first in [true, false] {
            for disclosed in [FORMATTED, ROOTED] {
                live_numeric_post(path, OTHER_TITLE, Some(disclosed), id_first).await;
            }
        }
    }
}

#[tokio::test]
async fn numeric_disclosure_live_post_lookup() {
    for id_first in [true, false] {
        for submitted in [RELATIVE, OTHER_TITLE] {
            for disclosed in [FORMATTED, ROOTED] {
                live_numeric_post(ALIAS_LOOKUP, submitted, Some(disclosed), id_first).await;
            }
        }
    }
}

#[tokio::test]
async fn numeric_disclosure_live_post_ignores_caller_only_rewrites() {
    for id_first in [true, false] {
        live_numeric_post(REGISTER, ROOTED, None, id_first).await;
        live_numeric_post(ALIAS_REGISTER, ROOTED, None, id_first).await;
        live_numeric_post(ALIAS_LOOKUP, ROOTED, Some(FORMATTED), id_first).await;
    }
}

async fn numeric_disclosure_early_aliases(posts: Vec<(NewSchema, Value, bool)>) {
    let (files, replies): (Vec<_>, Vec<_>) = posts
        .into_iter()
        .map(|(file, mut reply, restricts)| {
            reply["id"] = json!(11);
            ((file, restricts), reply)
        })
        .unzip();
    let replies = std::sync::Mutex::new(replies.into_iter());
    let (server, enc) = numeric_server(Some(RELATIVE), move |method, path| {
        if (method, path) == ("POST", ALIAS_REGISTER) {
            replies.lock().unwrap().next()
        } else {
            None
        }
    })
    .await;
    let reg = enc.registry();
    let parent = enc
        .resolve("t", &SchemaSelector::Id(12), false, None)
        .await
        .unwrap();
    check_numeric_parents(&enc, &parent, false).await;
    let alias = Subject::in_context("alias", "dst");
    let mut restricted = false;
    for (file, restricts) in &files {
        let registered = reg.register(&alias, file, false).await.unwrap();
        assert_eq!((registered.id, registered.version), (11, None));
        restricted |= restricts;
        check_numeric_parents(&enc, &parent, restricted).await;
    }
    assert_eq!(server.recorded.count("POST", ALIAS_REGISTER), files.len());
    assert_eq!(server.recorded.count("GET", MID_ID), 0);
    assert_eq!(
        reg.schema_by_id(".dst", 11).await.unwrap_err().status(),
        Some(403)
    );
    assert_eq!(reg.schema_by_id(".dst", 11).await.unwrap().schema, RELATIVE);
    let selector = SchemaSelector::parse(":.dst:mid@5", None).unwrap();
    let root = enc.resolve("t", &selector, false, None).await.unwrap();
    enc.encode(&root, &json!("ok")).unwrap();
    check_numeric_parents(&enc, &parent, restricted).await;
    assert_eq!(server.recorded.count("GET", MID_ID), 2);
    assert_eq!(server.recorded.count("GET", NUMBERED), 1);
}

#[tokio::test]
async fn numeric_disclosure_partial_post_before_id_without_kind() {
    for text in [FORMATTED, ROOTED] {
        let mut reply = numeric_document(text);
        reply.as_object_mut().unwrap().remove("schemaType");
        numeric_disclosure_early_aliases(vec![(mid(), reply, text == ROOTED)]).await;
    }
}

#[tokio::test]
async fn numeric_disclosure_partial_post_before_id_distinguishes_bindings() {
    for (text, omit) in [(FORMATTED, true), (ROOTED, false), (ROOTED, true)] {
        let mut file = mid();
        // Both bindings still resolve the standalone writer. The submitted
        // import binding differs from mid@5 and is not registry evidence.
        file.references[0].name = "/else/leaf.json".into();
        let mut reply = numeric_document(text);
        if omit {
            reply.as_object_mut().unwrap().remove("references");
        } else {
            reply["references"] = json!(file.references);
        }
        numeric_disclosure_early_aliases(vec![(file, reply, omit && text == ROOTED)]).await;
    }
}

#[tokio::test]
async fn numeric_disclosure_unrelated_post_does_not_hide_later_aliases() {
    for text in [FORMATTED, ROOTED] {
        let mut unrelated = mid();
        unrelated.schema = OTHER_TITLE.into();
        numeric_disclosure_early_aliases(vec![
            (unrelated, numeric_document(OTHER_TITLE), false),
            (mid(), numeric_document(RELATIVE), false),
            (mid(), numeric_document(text), text == ROOTED),
        ])
        .await;
    }
}

#[tokio::test]
async fn numeric_disclosure_empty_post_bindings_are_not_a_wildcard() {
    for omitted in [false, true] {
        let mut reply = numeric_document(ROOTED);
        reply["id"] = json!(11);
        if omitted {
            reply.as_object_mut().unwrap().remove("references");
        } else {
            reply["references"] = json!([]);
        }
        let (server, enc) = numeric_server(None, move |method, path| {
            ((method, path) == ("POST", ALIAS_REGISTER)).then(|| reply.clone())
        })
        .await;
        let parent = enc
            .resolve("t", &SchemaSelector::Id(12), false, None)
            .await
            .unwrap();
        check_numeric_parents(&enc, &parent, false).await;
        let alias = Subject::in_context("alias", "dst");
        let registration = enc.registry().register(&alias, &mid(), false).await;
        if omitted {
            assert_eq!(registration.unwrap().id, 11);
        } else {
            // The empty response disagrees with the submission. It is still
            // a real spelling, but for a different set of bindings.
            assert!(matches!(
                registration,
                Err(RegistryError::WriterConflict(_))
            ));
        }
        check_numeric_parents(&enc, &parent, omitted).await;
        assert_eq!(server.recorded.count("POST", ALIAS_REGISTER), 1);
        assert_eq!(server.recorded.count("GET", MID_ID), 0);
    }
}

#[tokio::test]
async fn numeric_disclosure_final_agreeing_post_does_not_restore_imports() {
    for first in [FORMATTED, ROOTED] {
        let replies = std::sync::Mutex::new([first, RELATIVE].into_iter());
        let (server, enc) = numeric_server(None, move |method, path| {
            if (method, path) != ("POST", ALIAS_REGISTER) {
                return None;
            }
            let mut reply = numeric_document(replies.lock().unwrap().next()?);
            reply["id"] = json!(11);
            Some(reply)
        })
        .await;
        let alias = Subject::in_context("alias", "dst");
        for _ in 0..2 {
            let result = enc
                .registry()
                .register(&alias, &mid(), false)
                .await
                .unwrap();
            assert_eq!((result.id, result.version), (11, None));
        }
        // This import has no earlier rejection of its own to remember.
        let result = enc.resolve("t", &SchemaSelector::Id(12), false, None).await;
        if first == ROOTED {
            numeric_conflict(result.unwrap_err());
        } else {
            enc.encode(&result.unwrap(), &json!(42)).unwrap();
        }
        assert_eq!(server.recorded.count("POST", ALIAS_REGISTER), 2);
        assert_eq!(server.recorded.count("GET", MID_ID), 0);
        let selector = SchemaSelector::parse(":.dst:mid@5", None).unwrap();
        let root = enc.resolve("t", &selector, false, None).await.unwrap();
        enc.encode(&root, &json!("ok")).unwrap();
        assert_eq!(server.recorded.count("GET", MID_ID), 1);
    }
}

// The only nonportable spelling comes from another subject. ID reads
// stay denied, and a later agreeing selector cannot erase the disclosure.
async fn denied_id_selectors(file_first: bool) {
    const ALIAS: &str = "/subjects/:.dst:alias/versions/5";
    for late in [ROOTED, FORMATTED] {
        let (server, enc) = numeric_server(None, move |method, path| {
            ((method, path) == ("GET", ALIAS)).then(|| {
                let mut doc = stored(late);
                doc["subject"] = json!(":.dst:alias");
                doc
            })
        })
        .await;
        let selector = SchemaSelector::parse(":.dst:mid@5", None).unwrap();
        let root = if file_first {
            register_file(&enc, Subject::in_context("mid", "dst"), &mid()).await
        } else {
            enc.resolve("t", &selector, false, None).await.unwrap()
        };
        let parent = enc
            .resolve("t", &SchemaSelector::Id(12), false, None)
            .await
            .unwrap();
        enc.encode(&parent, &json!(42)).unwrap();
        let alias = SchemaSelector::parse(":.dst:alias@5", None).unwrap();
        let second = enc.resolve("t", &alias, false, None).await.unwrap();
        check_numeric_parents(&enc, &parent, late == ROOTED).await;
        let again = enc.resolve("t", &selector, false, None).await.unwrap();
        check_numeric_parents(&enc, &parent, late == ROOTED).await;
        // The latest selector agrees with the file. A fresh registration
        // must still observe the earlier nonportable spelling before POST.
        let registered = enc
            .registry()
            .register(&Subject::new("parent"), &parent_file(), false)
            .await;
        if late == ROOTED {
            numeric_conflict(registered.unwrap_err());
        } else {
            assert_eq!(registered.unwrap().id, 12);
        }
        assert_eq!(
            server.recorded.count("POST", PARENT_REGISTER),
            usize::from(late != ROOTED)
        );
        for writer in [root, second, again] {
            enc.encode(&writer, &json!("ok")).unwrap();
        }
        assert_eq!(server.recorded.count("GET", ALIAS), 1);
        assert_eq!(server.recorded.count("GET", MID_ID), 3);
    }
}

#[tokio::test]
async fn numeric_disclosure_first_selector_after_file_certification() {
    denied_id_selectors(true).await;
}

#[tokio::test]
async fn numeric_disclosure_second_selector_for_the_same_denied_id() {
    denied_id_selectors(false).await;
}

const GUID: &str = "6e505ab6-b6f3-6e9d-c1ad-4114614a3806";
const PARENT: &str = r#"{"$ref":"dir/mid.json"}"#;

fn guided(text: &str) -> Value {
    let mut doc = stored(text);
    doc["guid"] = GUID.into();
    doc
}

/// ID 11 uses RELATIVE. The numbered writer and the global GET can spell
/// that writer differently. Both parents import the writer as dir/mid.json.
async fn guid_world(version: &str, global: &str, deny_first: bool) -> Mock {
    let deny = std::sync::atomic::AtomicBool::new(deny_first);
    let path = format!("/schemas/guids/{GUID}");
    let mut doc = numeric_document(global);
    doc["guid"] = GUID.into();
    guid_server(version, RELATIVE, move |m, p| {
        (m == "GET" && p == path && !deny.swap(false, std::sync::atomic::Ordering::Relaxed))
            .then(|| doc.clone())
    })
    .await
}

async fn guid_server(
    version: &str,
    numeric: &str,
    reply: impl Fn(&str, &str) -> Option<Value> + Send + Sync + 'static,
) -> Mock {
    let numbered = guided(version);
    let mut other = numbered.clone();
    other["subject"] = json!(":.other:mid");
    other["references"] = json!(mid().references);
    let mut id = numeric_document(numeric);
    id["guid"] = GUID.into();
    serve_with(move |method, path, _, _| {
        let ok = |v: Value| (200, v.to_string(), vec![]);
        if let Some(doc) = reply(method, path) {
            return ok(doc);
        }
        match (method, path) {
            ("GET", NUMBERED | LATEST) => ok(numbered.clone()),
            ("GET", "/subjects/:.other:mid/versions/5") => ok(other.clone()),
            ("GET", "/contexts/.dst/schemas/ids/13") => {
                ok(json!({"schemaType":"JSON","schema":PARENT,
                    "references":[reference("dir/mid.json", ":.other:mid", 5)]}))
            }
            ("GET", MID_ID) => ok(id.clone()),
            ("GET", p) if p.ends_with("/schemas/ids/12") => {
                ok(json!({"schemaType":"JSON","schema":PARENT,
                    "references":[reference("dir/mid.json", ":.dst:mid", 5)]}))
            }
            ("GET", p) if p.ends_with("/schemas/ids/11/versions") => {
                ok(json!([{"subject":"mid","version":5}]))
            }
            ("GET", p) if p.ends_with("/schemas/ids/12/versions") => {
                ok(json!([{"subject":"parent","version":1}]))
            }
            ("GET", p)
                if p == format!("/schemas/guids/{GUID}")
                    || p == "/contexts/.dst/schemas/ids/14" =>
            {
                (
                    403,
                    r#"{"error_code":40301,"message":"denied"}"#.into(),
                    vec![],
                )
            }
            ("GET", "/subjects/:.dst:integer/versions/1") => ok(
                json!({"subject":":.dst:integer","version":1,"id":2,"schemaType":"JSON",
                    "schema":r#"{"type":"integer"}"#}),
            ),
            ("GET", "/subjects/:.dst:string/versions/1") => ok(
                json!({"subject":":.dst:string","version":1,"id":3,"schemaType":"JSON",
                    "schema":r#"{"type":"string"}"#}),
            ),
            _ => (
                404,
                r#"{"error_code":40401,"message":"none"}"#.into(),
                vec![],
            ),
        }
    })
    .await
}

/// Reading a standalone writer's numeric ID or GUID certifies it only for
/// standalone use. When the registry also discloses it with a rooted
/// spelling, the import under dir/ differs in meaning, however the reads are
/// ordered and whether the parent was prepared before or after them; a
/// formatting-only disclosure changes nothing.
#[tokio::test]
async fn a_rooted_disclosure_of_a_standalone_writer_rejects_its_import() {
    // The reads that certify the standalone writer, in order.
    let orders: [&[&str]; 3] = [
        &["id:11"],
        &["guid:6e505ab6-b6f3-6e9d-c1ad-4114614a3806", "id:11"],
        &["id:11", "guid:6e505ab6-b6f3-6e9d-c1ad-4114614a3806"],
    ];
    for (version, global, changes_meaning) in [
        (RELATIVE, ROOTED, true),
        (RELATIVE, FORMATTED, false),
        (FORMATTED, ROOTED, true),
        (FORMATTED, RELATIVE, false),
    ] {
        for reads in orders {
            for parent_first in [false, true] {
                let server = guid_world(version, global, false).await;
                let mut config = RegistryConfig::new(&server.url);
                config.context = ".dst".into();
                let reg = Arc::new(RegistryClient::new(config).unwrap());
                let enc = Encoder::new(
                    reg.clone(),
                    EncoderOptions {
                        validate: true,
                        ..Default::default()
                    },
                );
                let case = format!("{version} {global} {reads:?} parent_first={parent_first}");
                let parent_selector = SchemaSelector::Id(12);
                let held = if parent_first {
                    Some(
                        enc.resolve("t", &parent_selector, false, None)
                            .await
                            .unwrap(),
                    )
                } else {
                    None
                };
                let guid_enc = Encoder::new(
                    reg.clone(),
                    EncoderOptions {
                        placement: IdPlacement::PrefixGuid,
                        validate: true,
                        ..Default::default()
                    },
                );
                for read in reads {
                    let selector = SchemaSelector::parse(read, None).unwrap();
                    guid_enc
                        .resolve("t", &selector, false, None)
                        .await
                        .unwrap_or_else(|e| panic!("{case}: {read}: {e}"));
                }
                let fresh = enc.resolve("t", &parent_selector, false, None).await;
                let mut results: Vec<String> = Vec::new();
                for (what, parent) in [("held", held.map(Ok)), ("fresh", Some(fresh))]
                    .into_iter()
                    .filter_map(|(what, p)| p.map(|p| (what, p)))
                {
                    match parent.and_then(|p| enc.encode(&p, &json!(42))) {
                        Ok(_) => assert!(!changes_meaning, "{case}: {what} accepted the import"),
                        Err(err) => {
                            assert!(changes_meaning, "{case}: {what}: {err}");
                            assert!(
                                matches!(err.registry(), Some(RegistryError::WriterConflict(pin)) if pin == "schema GUID"),
                                "{case}: {what}: {err}"
                            );
                            results.push(what.into());
                        }
                    }
                }
                if changes_meaning {
                    assert!(!results.is_empty(), "{case}");
                }
                // The standalone writer itself stays usable.
                let root = SchemaSelector::parse(":.dst:mid@5", None).unwrap();
                let root = enc.resolve("t", &root, false, None).await.unwrap();
                enc.encode(&root, &json!("ok")).unwrap();
            }
        }
    }
}

/// The global writer was certified in .dst while its GET was denied. Its
/// unqualified references still point into .dst when .other:mid explicitly
/// imports those same leaves. A late GET must agree under that binding.
#[tokio::test]
async fn a_late_guid_disclosure_checks_the_import_in_the_certified_context() {
    for (version, global) in [
        (RELATIVE, RELATIVE),
        (RELATIVE, FORMATTED),
        (FORMATTED, RELATIVE),
        (FORMATTED, ROOTED),
    ] {
        let server = guid_world(version, global, true).await;
        let enc = guid_encoder(&server);
        let root = enc
            .resolve("t", &SchemaSelector::Id(11), false, None)
            .await
            .unwrap();
        check_guid_disclosure(&enc, version, global == ROOTED, async {
            let path = format!("/schemas/guids/{GUID}");
            assert_eq!(server.recorded.count("GET", &path), 1);
            let reply = enc
                .registry()
                .schema_by_guid(GUID.parse().unwrap())
                .await
                .unwrap();
            assert_eq!(reply.schema, global);
            assert_eq!(server.recorded.count("GET", &path), 2);
        })
        .await;
        enc.encode(&root, &json!("ok")).unwrap();
    }
}

fn guid_encoder(server: &Mock) -> Encoder {
    let mut config = RegistryConfig::new(&server.url);
    config.context = ".dst".into();
    Encoder::new(
        Arc::new(RegistryClient::new(config).unwrap()),
        EncoderOptions {
            validate: true,
            ..Default::default()
        },
    )
}

// Import through another context. Its local ID has no spelling evidence:
// only the shared GUID can invalidate this already memoized comparison.
async fn check_guid_disclosure(
    enc: &Encoder,
    first: &str,
    conflict: bool,
    disclose: impl Future<Output = ()>,
) {
    let selector = SchemaSelector::Id(13);
    let held = enc.resolve("t", &selector, false, None).await.unwrap();
    let value = if first == ROOTED {
        json!("ok")
    } else {
        json!(42)
    };
    let frame = enc.encode(&held, &value).unwrap();
    disclose.await;
    let after = enc.encode(&held, &value);
    let fresh = enc.resolve("t", &selector, false, None).await;
    if conflict {
        for err in [after.unwrap_err(), fresh.unwrap_err()] {
            assert!(
                matches!(err.registry(), Some(RegistryError::WriterConflict(pin)) if pin == "schema GUID"),
                "{err}"
            );
        }
    } else {
        assert_eq!(after.unwrap(), frame);
        assert_eq!(enc.encode(&fresh.unwrap(), &value).unwrap(), frame);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guid_disclosure_overlapping_gets_keep_both_spellings() {
    for (first, late) in [
        (RELATIVE, ROOTED),
        (ROOTED, RELATIVE),
        (RELATIVE, FORMATTED),
    ] {
        for denied in [false, true] {
            let (gate, hold) = response_gate();
            let deny = std::sync::atomic::AtomicBool::new(denied);
            let server = guid_server(first, first, move |method, path| {
                if method != "GET"
                    || path != format!("/schemas/guids/{GUID}")
                    || deny.swap(false, std::sync::atomic::Ordering::Relaxed)
                {
                    return None;
                }
                Some(numeric_document(if hold() { late } else { first }))
            })
            .await;
            let enc = guid_encoder(&server);
            let reg = enc.registry();
            let guid = GUID.parse().unwrap();
            let select = || enc.resolve("t", &SchemaSelector::Id(11), false, None);
            // Certify either before the two misses or via the winning reply.
            let prior = if denied {
                Some(select().await.unwrap())
            } else {
                None
            };
            let slow = reg.clone();
            let pending = tokio::spawn(async move { slow.schema_by_guid(guid).await });
            gate.started().await;
            let root = match prior {
                Some(root) => {
                    assert_eq!(reg.schema_by_guid(guid).await.unwrap().schema, first);
                    root
                }
                None => select().await.unwrap(),
            };
            check_guid_disclosure(&enc, first, late != FORMATTED, async {
                gate.release();
                // The late GET is accepted, but cannot replace the cache.
                assert_eq!(pending.await.unwrap().unwrap().schema, first);
            })
            .await;
            enc.encode(&root, &json!("ok")).unwrap();
            assert_eq!(reg.schema_by_guid(guid).await.unwrap().schema, first);
            assert_eq!(
                server
                    .recorded
                    .count("GET", &format!("/schemas/guids/{GUID}")),
                2 + usize::from(denied)
            );
        }
    }
}

#[tokio::test]
async fn guid_disclosure_second_certification_under_another_id() {
    for (first, numbered, numeric) in [
        (RELATIVE, ROOTED, ROOTED),
        (ROOTED, RELATIVE, RELATIVE),
        (RELATIVE, FORMATTED, FORMATTED),
        // Only the GUID-less ID replies reveal this rewrite.
        (RELATIVE, RELATIVE, ROOTED),
        (ROOTED, ROOTED, RELATIVE),
        (RELATIVE, RELATIVE, FORMATTED),
    ] {
        let server = guid_server(first, first, move |method, path| {
            // Only the selector names G. The ID GET alone cannot reveal it.
            match (method, path) {
                ("GET", "/contexts/.dst/schemas/ids/14") => Some(numeric_document(numeric)),
                ("GET", "/subjects/:.dst:alias/versions/5") => {
                    let mut doc = guided(numbered);
                    doc["subject"] = json!(":.dst:alias");
                    doc["id"] = json!(14);
                    Some(doc)
                }
                _ => None,
            }
        })
        .await;
        let enc = guid_encoder(&server);
        let root = enc
            .resolve("t", &SchemaSelector::Id(11), false, None)
            .await
            .unwrap();
        check_guid_disclosure(&enc, first, numeric != FORMATTED, async {
            let selector = SchemaSelector::parse(":.dst:alias@5", None).unwrap();
            let alias = enc.resolve("t", &selector, false, None).await.unwrap();
            enc.encode(&alias, &json!("ok")).unwrap();
        })
        .await;
        enc.encode(&root, &json!("ok")).unwrap();
        assert_eq!(
            server
                .recorded
                .count("GET", &format!("/schemas/guids/{GUID}")),
            2
        );
    }
}

const GUID_ALIAS_ID: &str = "/contexts/.dst/schemas/ids/14";
const GUID_ALIAS_VERSION: &str = "/subjects/:.dst:alias/versions/5";

fn guid_alias_version(text: &str) -> Value {
    let mut doc = stored(text);
    doc["subject"] = json!(":.dst:alias");
    doc["id"] = json!(14);
    doc
}

#[tokio::test]
async fn guid_disclosure_inspection_of_another_id_uses_the_verified_guid() {
    for (spelling, unrelated) in [(ROOTED, false), (FORMATTED, false), (ROOTED, true)] {
        for (inspect_first, repeat) in [(false, false), (true, false), (true, true)] {
            let server = guid_server(RELATIVE, RELATIVE, move |method, path| {
                ((method, path) == ("GET", GUID_ALIAS_ID)).then(|| {
                    let mut doc = numeric_document(spelling);
                    doc["guid"] = GUID.into();
                    if unrelated {
                        doc["references"][0]["subject"] = json!("integer");
                    }
                    doc
                })
            })
            .await;
            let enc = guid_encoder(&server);
            let inspect = || enc.registry().schema_by_id(".dst", 14);
            let certify = || enc.resolve("t", &SchemaSelector::Id(11), false, None);
            let mut root = if inspect_first {
                None
            } else {
                Some(certify().await.unwrap())
            };
            check_guid_disclosure(&enc, RELATIVE, spelling == ROOTED && !unrelated, async {
                let first = if inspect_first {
                    let doc = inspect().await.unwrap();
                    assert_eq!(doc.schema, spelling);
                    assert_eq!(doc.guid.as_deref(), Some(GUID));
                    root = Some(certify().await.unwrap());
                    Some(doc)
                } else {
                    None
                };
                if !inspect_first || repeat {
                    let reply = inspect().await;
                    if unrelated {
                        assert!(reply.is_err(), "incompatible bindings passed inspection");
                    } else {
                        let doc = reply.unwrap();
                        assert_eq!(doc.schema, spelling);
                        if let Some(first) = &first {
                            assert!(Arc::ptr_eq(first, &doc));
                        }
                    }
                }
            })
            .await;
            enc.encode(&root.unwrap(), &json!("ok")).unwrap();
            assert_eq!(server.recorded.count("GET", GUID_ALIAS_ID), 1);
            assert_eq!(
                server
                    .recorded
                    .count("GET", &format!("/schemas/guids/{GUID}")),
                1
            );
        }
    }
}

// No earlier codec, even an uncertified import, has created a GUID watch.
#[tokio::test]
async fn guid_disclosure_first_inspection_creates_spelling_history() {
    for spelling in [ROOTED, FORMATTED] {
        let server = guid_server(RELATIVE, RELATIVE, move |method, path| {
            ((method, path) == ("GET", GUID_ALIAS_ID)).then(|| {
                let mut doc = numeric_document(spelling);
                doc["guid"] = GUID.into();
                doc
            })
        })
        .await;
        let enc = guid_encoder(&server);
        let inspect = || enc.registry().schema_by_id(".dst", 14);
        let first = inspect().await.unwrap();
        assert_eq!(first.guid.as_deref(), Some(GUID));
        assert_eq!(first.schema, spelling);
        assert_eq!(server.recorded.requests.lock().unwrap().len(), 1);

        let root = enc
            .resolve("t", &SchemaSelector::Id(11), false, None)
            .await
            .unwrap();
        enc.encode(&root, &json!("ok")).unwrap();
        // Check the import before a repeat inspection can replay the evidence.
        let parent = enc.resolve("t", &SchemaSelector::Id(13), false, None).await;
        if spelling == ROOTED {
            let err = parent.unwrap_err();
            assert!(
                matches!(err.registry(), Some(RegistryError::WriterConflict(pin)) if pin == "schema GUID"),
                "{err}"
            );
        } else {
            enc.encode(&parent.unwrap(), &json!(42)).unwrap();
        }
        assert!(Arc::ptr_eq(&first, &inspect().await.unwrap()));
        assert_eq!(server.recorded.count("GET", GUID_ALIAS_ID), 1);
        assert_eq!(
            server
                .recorded
                .count("GET", &format!("/schemas/guids/{GUID}")),
            1
        );
    }
}

// The POST names ID 14 without a GUID. Only the ID GET links its spelling
// to the GUID already certified on ID 11 and used by the other-context import.
#[tokio::test]
async fn guid_disclosure_first_guided_get_carries_an_earlier_guidless_post() {
    for spelling in [ROOTED, FORMATTED] {
        let server = guid_server(RELATIVE, RELATIVE, move |method, path| {
            match (method, path) {
                ("POST", ALIAS_REGISTER) => {
                    let mut doc = numeric_document(spelling);
                    doc["id"] = json!(14);
                    Some(doc)
                }
                ("GET", GUID_ALIAS_ID) => {
                    let mut doc = numeric_document(RELATIVE);
                    doc["guid"] = GUID.into();
                    Some(doc)
                }
                _ => None,
            }
        })
        .await;
        let enc = guid_encoder(&server);
        let reg = enc.registry();
        let root = enc
            .resolve("t", &SchemaSelector::Id(11), false, None)
            .await
            .unwrap();
        let mut file = mid();
        file.schema = spelling.into();
        let post = reg
            .register(&Subject::in_context("alias", "dst"), &file, false)
            .await
            .unwrap();
        assert_eq!((post.id, post.guid), (14, None));
        assert_eq!(server.recorded.count("GET", GUID_ALIAS_ID), 0);
        check_guid_disclosure(&enc, RELATIVE, spelling == ROOTED, async {
            let doc = reg.schema_by_id(".dst", 14).await.unwrap();
            assert_eq!(doc.schema, RELATIVE);
            assert_eq!(doc.guid.as_deref(), Some(GUID));
        })
        .await;
        enc.encode(&root, &json!("ok")).unwrap();
        assert_eq!(server.recorded.count("GET", GUID_ALIAS_ID), 1);
    }
}

// The first successful GET is delayed. Only the winning reply discloses
// the GUID; a GUID-less selector supplied the typed writer for ID 14.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guid_disclosure_guidless_loser_uses_the_winning_numeric_guid() {
    use std::sync::atomic::{AtomicBool, Ordering};

    for spelling in [ROOTED, FORMATTED] {
        let (gate, hold) = response_gate();
        let deny = AtomicBool::new(true);
        let server = guid_server(RELATIVE, RELATIVE, move |method, path| {
            match (method, path) {
                ("GET", GUID_ALIAS_VERSION) => Some(guid_alias_version(RELATIVE)),
                ("GET", GUID_ALIAS_ID) if !deny.swap(false, Ordering::Relaxed) => {
                    if hold() {
                        Some(numeric_document(spelling))
                    } else {
                        let mut doc = numeric_document(RELATIVE);
                        doc["guid"] = GUID.into();
                        Some(doc)
                    }
                }
                _ => None,
            }
        })
        .await;
        let enc = guid_encoder(&server);
        let reg = enc.registry();
        let root = enc
            .resolve("t", &SchemaSelector::Id(11), false, None)
            .await
            .unwrap();
        let alias = SchemaSelector::parse(":.dst:alias@5", None).unwrap();
        let alias = enc.resolve("t", &alias, false, None).await.unwrap();
        assert_eq!(alias.info.guid, None);
        assert_eq!(server.recorded.count("GET", GUID_ALIAS_ID), 1);
        let slow = reg.clone();
        let pending = tokio::spawn(async move { slow.schema_by_id(".dst", 14).await });
        gate.started().await;
        let winner = reg.schema_by_id(".dst", 14).await.unwrap();
        assert_eq!(winner.schema, RELATIVE);
        assert_eq!(winner.guid.as_deref(), Some(GUID));
        check_guid_disclosure(&enc, RELATIVE, spelling == ROOTED, async {
            gate.release();
            let late = pending.await.unwrap().unwrap();
            assert_eq!(late.schema, spelling);
            assert_eq!(late.guid, None);
        })
        .await;
        assert!(Arc::ptr_eq(
            &winner,
            &reg.schema_by_id(".dst", 14).await.unwrap()
        ));
        enc.encode(&root, &json!("ok")).unwrap();
        assert_eq!(server.recorded.count("GET", GUID_ALIAS_ID), 3);
    }
}

// The selector certified both the writer and its GUID while the ID
// endpoint was unavailable. The ID's first document omits that GUID.
#[tokio::test]
async fn guid_disclosure_late_guidless_id_after_certification() {
    const ID: &str = "/contexts/.dst/schemas/ids/14";
    for numeric in [ROOTED, FORMATTED] {
        let first = std::sync::atomic::AtomicBool::new(true);
        let server = guid_server(RELATIVE, RELATIVE, move |method, path| {
            match (method, path) {
                ("GET", ID) if !first.swap(false, std::sync::atomic::Ordering::Relaxed) => {
                    Some(numeric_document(numeric))
                }
                ("GET", "/subjects/:.dst:alias/versions/5") => {
                    let mut doc = guided(RELATIVE);
                    doc["subject"] = json!(":.dst:alias");
                    doc["id"] = json!(14);
                    Some(doc)
                }
                _ => None,
            }
        })
        .await;
        let enc = guid_encoder(&server);
        let selector = SchemaSelector::parse(":.dst:alias@5", None).unwrap();
        let root = enc.resolve("t", &selector, false, None).await.unwrap();
        assert_eq!(root.info.guid.as_deref(), Some(GUID));
        assert_eq!(server.recorded.count("GET", ID), 1);
        check_guid_disclosure(&enc, RELATIVE, numeric == ROOTED, async {
            let reply = enc.registry().schema_by_id(".dst", 14).await.unwrap();
            assert_eq!(reply.guid, None);
            assert_eq!(reply.schema, numeric);
        })
        .await;
        enc.encode(&root, &json!("ok")).unwrap();
        assert_eq!(server.recorded.count("GET", ID), 2);
        assert_eq!(
            server
                .recorded
                .count("GET", &format!("/schemas/guids/{GUID}")),
            1
        );
    }
}

// Only the GUID links the two POSTs and the import. An unrelated first
// POST must neither restrict this writer nor hide its later disclosures.
#[tokio::test]
async fn guid_disclosure_live_post_before_or_after_certification() {
    const PRIOR: &str = "/subjects/:.dst:prior/versions";
    for (path, late, submitted) in [
        (ALIAS_REGISTER, ROOTED, RELATIVE),
        (ALIAS_LOOKUP, ROOTED, OTHER_TITLE),
        (ALIAS_REGISTER, FORMATTED, ROOTED),
        (ALIAS_LOOKUP, FORMATTED, RELATIVE),
        (ALIAS_REGISTER, OTHER_TITLE, RELATIVE),
    ] {
        for (certified, earlier_post, version, defer_certification) in [
            (true, None, RELATIVE, false),
            (false, Some(RELATIVE), RELATIVE, false),
            (false, Some(OTHER_TITLE), RELATIVE, false),
            (false, Some(OTHER_TITLE), RELATIVE, true),
            (false, None, RELATIVE, false),
            // Unverified aliases cannot restrict an unrelated writer.
            (false, Some(RELATIVE), OTHER_TITLE, false),
        ] {
            let server = guid_server(version, version, move |m, p| {
                if (m, p) == ("POST", PRIOR)
                    && let Some(spelling) = earlier_post
                {
                    let mut doc = numeric_document(spelling);
                    doc["id"] = json!(15);
                    doc["guid"] = GUID.into();
                    return Some(doc);
                }
                ((m, p) == ("POST", path)).then(|| {
                    let mut doc = guided(late);
                    doc["subject"] = json!(":.dst:alias");
                    doc["id"] = json!(14);
                    doc
                })
            })
            .await;
            let enc = guid_encoder(&server);
            let reg = enc.registry();
            let select = || enc.resolve("t", &SchemaSelector::Id(11), false, None);
            let root = if certified {
                Some(select().await.unwrap())
            } else {
                if let Some(spelling) = earlier_post {
                    let prior = Subject::in_context("prior", "dst");
                    let mut file = mid();
                    file.schema = spelling.into();
                    assert_eq!(reg.register(&prior, &file, false).await.unwrap().id, 15);
                }
                None
            };
            let conflict = late == ROOTED && version == RELATIVE;
            check_guid_disclosure(&enc, version, conflict, async {
                let alias = Subject::in_context("alias", "dst");
                let mut file = mid();
                file.schema = submitted.into();
                let result = if path == ALIAS_REGISTER {
                    reg.register(&alias, &file, false).await.map(|r| r.id)
                } else {
                    reg.lookup(&alias, &file, false).await.map(|r| r.id)
                };
                if late == OTHER_TITLE || submitted == OTHER_TITLE {
                    assert!(
                        matches!(result, Err(RegistryError::WriterConflict(_))),
                        "{result:?}"
                    );
                } else {
                    assert_eq!(result.unwrap(), 14);
                }
                if !certified && !defer_certification {
                    enc.encode(&select().await.unwrap(), &json!("ok")).unwrap();
                }
            })
            .await;
            if let Some(root) = root {
                enc.encode(&root, &json!("ok")).unwrap();
            }
            if defer_certification {
                assert_eq!(server.recorded.count("GET", MID_ID), 0);
                enc.encode(&select().await.unwrap(), &json!("ok")).unwrap();
            }
            assert_eq!(server.recorded.count("POST", path), 1);
            assert_eq!(
                server
                    .recorded
                    .count("GET", &format!("/schemas/guids/{GUID}")),
                1
            );
        }
    }
}

/// A registration abandoned by its caller completes later with a rooted
/// spelling of the relative writer. Equal as standalone documents, they
/// differ under a parent: the held parent and the numeric proof expire, a
/// fresh standalone retry works. A formatting-only spelling is the control.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abandoned_registration_that_returns_a_rooted_spelling_expires_the_parents() {
    for (late, expired) in [(ROOTED, true), (FORMATTED, false)] {
        let (gate, hold) = response_gate();
        let refs = stored(RELATIVE)["references"].clone();
        // What the registry stores; it becomes the late spelling once the
        // abandoned registration is answered.
        let current = Arc::new(std::sync::Mutex::new(RELATIVE));
        let stored_text = current.clone();
        let server = serve_with(move |method, path, _, _| {
            let ok = |v: Value| (200, v.to_string(), vec![]);
            let text = *stored_text.lock().unwrap();
            match (method, path) {
                ("POST", REGISTER) => {
                    hold();
                    ok(
                        json!({"id":11,"version":5,"schemaType":"JSON","schema":late,
                        "references":refs}),
                    )
                }
                ("GET", NUMBERED | LATEST) => ok(stored(text)),
                ("GET", "/contexts/.dst/schemas/ids/11") => {
                    ok(json!({"schemaType":"JSON","schema":text,"references":refs}))
                }
                ("GET", p) if p.ends_with("/schemas/ids/12") => {
                    ok(json!({"schemaType":"JSON","schema":PARENT,
                        "references":[reference("dir/mid.json", ":.dst:mid", 5)]}))
                }
                ("GET", p) if p.ends_with("/schemas/ids/55") => ok(json!({"schema":"\"int\""})),
                ("GET", p) if p.ends_with("/schemas/ids/55/versions") => {
                    ok(json!([{"subject":"marker-value","version":1}]))
                }
                ("GET", "/subjects/:.dst:integer/versions/1") => ok(
                    json!({"subject":":.dst:integer","version":1,"id":2,"schemaType":"JSON",
                        "schema":r#"{"type":"integer"}"#}),
                ),
                ("GET", "/subjects/:.dst:string/versions/1") => ok(
                    json!({"subject":":.dst:string","version":1,"id":3,"schemaType":"JSON",
                        "schema":r#"{"type":"string"}"#}),
                ),
                _ => (
                    404,
                    r#"{"error_code":40401,"message":"none"}"#.into(),
                    vec![],
                ),
            }
        })
        .await;
        let mut config = RegistryConfig::new(&server.url);
        config.context = ".dst".into();
        let reg = Arc::new(RegistryClient::new(config).unwrap());
        let enc = Encoder::new(
            reg.clone(),
            EncoderOptions {
                validate: true,
                ..Default::default()
            },
        );
        let parent = enc
            .resolve("t", &SchemaSelector::Id(12), false, None)
            .await
            .unwrap();
        let frame = enc.encode(&parent, &json!(42)).unwrap();
        let root_selector = SchemaSelector::parse(":.dst:mid@5", None).unwrap();
        let root = enc.resolve("t", &root_selector, false, None).await.unwrap();
        let at_root = enc.encode(&root, &json!("ok")).unwrap();
        let numeric = enc
            .resolve("t", &SchemaSelector::Id(11), false, None)
            .await
            .unwrap();
        assert_eq!(enc.encode(&numeric, &json!("ok")).unwrap(), at_root);
        let id_path = "/contexts/.dst/schemas/ids/11";
        assert_eq!(server.recorded.count("GET", id_path), 1);

        let subject = Subject::in_context("mid", "dst");
        let file = mid();
        tokio::select! {
            result = reg.register(&subject, &file, false) => panic!("expected a held POST: {result:?}"),
            () = gate.started() => (),
        }
        // An unrelated owner cached after the cancellation signals the end of
        // the detached attempt.
        let decoder = Decoder::new(Some(reg.clone()), DecoderOptions::default()).unwrap();
        let marker = [0, 0, 0, 0, 55, 2];
        decoder.prepare::<&str, &[u8]>(&[], &marker, false).await;
        let owner = || {
            decoder
                .decode_prepared::<&str, &[u8]>("marker", &[], &marker, false)
                .unwrap()
                .unwrap()
                .schema
                .unwrap()
                .subject
        };
        assert!(owner().is_some());
        *current.lock().unwrap() = late;
        gate.release();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while owner().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("detached registration did not finish");

        let case = format!("late {late}");
        assert_eq!(enc.encode(&parent, &json!(42)).is_err(), expired, "{case}");
        if expired {
            let err = enc.encode(&parent, &json!(42)).unwrap_err();
            assert!(
                matches!(err.registry(), Some(RegistryError::InvalidResponse { url, message })
                    if url.ends_with(NUMBERED) && message.contains("conflicting writers")),
                "{case}: {err}"
            );
            let err = enc.encode(&numeric, &json!("ok")).unwrap_err();
            assert!(
                matches!(err.registry(), Some(RegistryError::InvalidResponse { url, message })
                    if url.ends_with("/schemas/ids/11") && message.contains("conflicting writers")),
                "{case}: {err}"
            );
        } else {
            assert_eq!(enc.encode(&parent, &json!(42)).unwrap(), frame, "{case}");
            assert_eq!(
                enc.encode(&numeric, &json!("ok")).unwrap(),
                at_root,
                "{case}"
            );
        }
        // A fresh standalone retry resolves the writer and frames it as before.
        let fresh = enc.resolve("t", &root_selector, false, None).await.unwrap();
        assert_eq!(enc.encode(&fresh, &json!("ok")).unwrap(), at_root, "{case}");
        assert_eq!(
            server.recorded.count("GET", id_path),
            1 + usize::from(expired)
        );
    }
}

#[track_caller]
fn receipt_id_conflict(err: RegistryError) {
    assert!(
        matches!(&err, RegistryError::WriterReference(source)
        if matches!(&**source, RegistryError::WriterConflict(name) if name == "schema ID 11")),
        "{err:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_portable_numbered_receipt_checks_the_new_id_document_not_the_file_digest() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let subject = Subject::in_context("mid", "dst");
    let file = mid();
    for (late, portable, overlap) in [
        (ROOTED, true, false),
        (ROOTED, false, false),
        (FORMATTED, true, false),
        (RELATIVE, true, false),
        (ROOTED, true, true),
        (ROOTED, false, true),
        (FORMATTED, true, true),
    ] {
        let (gate, hold) = response_gate();
        let registered = AtomicBool::new(false);
        let (server, enc) = numeric_server(Some(late), move |method, path| {
            if overlap && (method, path) == ("GET", MID_ID) && !hold() {
                return Some(numeric_document(RELATIVE));
            }
            // File registration gets just the ID. The next POST reports version 5.
            (method == "POST" && path == REGISTER && registered.swap(true, Ordering::Relaxed))
                .then(|| stored(RELATIVE))
        })
        .await;
        let reg = enc.registry();
        // The ID endpoint is denied, so the first fingerprint is the file's.
        let standalone = register_file(&enc, subject.clone(), &file).await;
        let frame = enc.encode(&standalone, &json!("ok")).unwrap();
        let mut plan = reg.writer_checks();
        if portable {
            plan.require_portable(&subject);
        }
        let receipt = plan.register(&subject, &file, false).await.unwrap();
        assert_eq!((receipt.id, receipt.version), (11, Some(5)));
        assert_eq!(server.recorded.count("GET", MID_ID), 1);
        if overlap {
            // The late spelling loses the cache race but still restricts imports.
            let (delayed, ()) = tokio::join!(reg.schema_by_id(".dst", 11), async {
                gate.started().await;
                let winner = reg.schema_by_id(".dst", 11).await.unwrap();
                assert_eq!(winner.schema, RELATIVE);
                gate.release();
            });
            assert_eq!(delayed.unwrap().schema, late);
        }
        let cached = reg.schema_by_id(".dst", 11).await.unwrap();
        assert_eq!(cached.schema, if overlap { RELATIVE } else { late });
        let result = plan
            .registration_version(&subject, &file, false, &receipt)
            .await;
        if portable && late == ROOTED {
            receipt_id_conflict(result.unwrap_err());
        } else {
            assert_eq!(result.unwrap(), 5);
        }
        assert_eq!(enc.encode(&standalone, &json!("ok")).unwrap(), frame);
        assert_eq!(server.recorded.count("POST", REGISTER), 2);
        assert_eq!(
            server.recorded.count("GET", MID_ID),
            2 + usize::from(overlap)
        );
        assert_eq!(server.recorded.count("POST", "/subjects/:.dst:mid"), 0);
    }
}

// Neither an ID GET nor an encoder supplies a spelling. The receipt may
// rely on a version read-back or on the registration's own document.
#[tokio::test]
async fn a_portable_numbered_receipt_checks_a_later_post_without_a_numeric_read() {
    let subject = Subject::in_context("mid", "dst");
    let alias = Subject::in_context("alias", "dst");
    let file = mid();
    for disclosed in [false, true] {
        for (late, portable) in [(ROOTED, true), (ROOTED, false), (FORMATTED, true)] {
            let (mock, enc) = numeric_server(None, move |method, path| match (method, path) {
                ("POST", REGISTER) if disclosed => Some(stored(RELATIVE)),
                ("POST", REGISTER) => Some(json!({"id":11,"version":5})),
                ("POST", ALIAS_LOOKUP) => {
                    let mut doc = stored(late);
                    doc["subject"] = json!(":.dst:alias");
                    Some(doc)
                }
                _ => None,
            })
            .await;
            let reg = enc.registry();
            let mut plan = reg.writer_checks();
            if portable {
                plan.require_portable(&subject);
            }
            let receipt = plan.register(&subject, &file, false).await.unwrap();
            assert_eq!(receipt.version, Some(5));
            assert_eq!(reg.lookup(&alias, &file, false).await.unwrap().id, 11);
            let result = reg
                .registration_version(&subject, &file, false, &receipt)
                .await;
            if portable && late == ROOTED {
                receipt_id_conflict(result.unwrap_err());
            } else {
                assert_eq!(result.unwrap(), Some(5));
            }
            assert_eq!(mock.recorded.count("GET", MID_ID), 0);
            assert_eq!(
                mock.recorded.count("GET", NUMBERED),
                usize::from(portable && !disclosed)
            );
            assert_eq!(
                mock.recorded.requests.lock().unwrap().len(),
                2 + usize::from(portable && !disclosed)
            );
        }
    }
}

#[tokio::test]
async fn a_numbered_receipt_must_prove_its_stored_spelling_on_a_stricter_plan() {
    let subject = Subject::in_context("mid", "dst");
    let file = mid();
    for disclosed in [false, true] {
        for text in [ROOTED, FORMATTED, RELATIVE] {
            let post = if disclosed {
                stored(text)
            } else {
                json!({"id":11,"version":5})
            };
            let (mock, reg) = registry_with_posts(text, text, post).await;
            let receipt = reg.register(&subject, &file, false).await.unwrap();
            assert_eq!(receipt.version, Some(5));
            assert_eq!(mock.recorded.count("GET", NUMBERED), 0);
            let mut other = reg.writer_checks();
            other.require_portable(&subject);
            let result = other
                .registration_version(&subject, &file, false, &receipt)
                .await;
            if text == ROOTED {
                conflict(result.unwrap_err());
            } else {
                assert_eq!(result.unwrap(), 5);
            }
            // A standalone plan may still use the same receipt. A verified
            // document need not be fetched again, even after a failed upgrade.
            assert_eq!(
                reg.registration_version(&subject, &file, false, &receipt)
                    .await
                    .unwrap(),
                Some(5)
            );
            assert_eq!(
                mock.recorded.count("GET", NUMBERED),
                usize::from(!disclosed)
            );
            assert_eq!(
                mock.recorded.requests.lock().unwrap().len(),
                1 + usize::from(!disclosed)
            );
        }
    }
}

#[tokio::test]
async fn a_promoted_receipt_rechecks_the_global_spelling_as_an_import() {
    let subject = Subject::in_context("mid", "dst");
    let file = mid();
    let global = format!("/schemas/guids/{GUID}");
    let guid = GUID.parse().unwrap();
    for text in [ROOTED, FORMATTED] {
        let path = global.clone();
        let (mock, enc) = numeric_server(None, move |method, target| match (method, target) {
            ("POST", REGISTER) => Some(guided(RELATIVE)),
            ("GET", target) if target == path => Some(numeric_document(text)),
            _ => None,
        })
        .await;
        let reg = enc.registry();
        let receipt = reg.register(&subject, &file, false).await.unwrap();
        assert_eq!((receipt.id, receipt.version), (11, Some(5)));
        assert_eq!(reg.schema_by_guid(guid).await.unwrap().schema, text);
        let mut plan = reg.writer_checks();
        plan.require_portable(&subject);
        let result = plan
            .registration_version(&subject, &file, false, &receipt)
            .await;
        if text == ROOTED {
            let err = result.unwrap_err();
            assert!(
                matches!(&err, RegistryError::WriterReference(source)
                    if matches!(&**source, RegistryError::WriterConflict(name) if name == "schema GUID")),
                "{err:?}"
            );
        } else {
            assert_eq!(result.unwrap(), 5);
        }
        assert_eq!(
            reg.registration_version(&subject, &file, false, &receipt)
                .await
                .unwrap(),
            Some(5)
        );
        assert_eq!(mock.recorded.count("GET", &global), 1);
        assert_eq!(mock.recorded.requests.lock().unwrap().len(), 2);
    }
}

#[tokio::test]
async fn a_promoted_receipt_checks_earlier_and_later_plan_rows() {
    const OTHER: &str = "/subjects/:.dst:other/versions";
    let subject = Subject::in_context("mid", "dst");
    let other = Subject::in_context("other", "dst");
    let file = mid();
    let unrelated = NewSchema::new(SchemaType::Json, r#"{"type":"integer"}"#);
    for (id, earlier) in [(11, true), (11, false), (12, true), (12, false)] {
        let (mock, enc) = numeric_server(None, move |method, path| match (method, path) {
            ("POST", REGISTER) => Some(stored(RELATIVE)),
            ("POST", OTHER) => Some(json!({"id":id})),
            _ => None,
        })
        .await;
        let reg = enc.registry();
        let receipt = reg.register(&subject, &file, false).await.unwrap();
        let mut plan = reg.writer_checks();
        plan.require_portable(&subject);
        if earlier {
            assert_eq!(
                plan.register(&other, &unrelated, false).await.unwrap().id,
                id
            );
        }
        let result = plan
            .registration_version(&subject, &file, false, &receipt)
            .await;
        if earlier && id == receipt.id {
            conflict(result.unwrap_err());
        } else {
            assert_eq!(result.unwrap(), 5);
        }
        if !earlier {
            let later = plan.register(&other, &unrelated, false).await;
            if id == receipt.id {
                let err = later.unwrap_err();
                assert!(
                    matches!(&err, RegistryError::WriterConflict(name) if name == ":.dst:other"),
                    "{err:?}"
                );
            } else {
                assert_eq!(later.unwrap().id, id);
            }
        }
        assert_eq!(mock.recorded.count("POST", REGISTER), 1);
        assert_eq!(mock.recorded.count("POST", OTHER), 1);
        assert_eq!(mock.recorded.requests.lock().unwrap().len(), 2);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_numbered_receipt_rechecks_the_id_during_portable_readback() {
    let subject = Subject::in_context("mid", "dst");
    let file = mid();
    for late in [ROOTED, FORMATTED] {
        let (gate, hold) = response_gate();
        let (mock, enc) = numeric_server(Some(late), move |method, path| match (method, path) {
            ("POST", REGISTER) => Some(json!({"id":11,"version":5})),
            ("GET", NUMBERED) => {
                hold();
                Some(stored(RELATIVE))
            }
            _ => None,
        })
        .await;
        let reg = enc.registry();
        let receipt = reg.register(&subject, &file, false).await.unwrap();
        let mut plan = reg.writer_checks();
        plan.require_portable(&subject);
        let mut rewritten = mid();
        rewritten.schema = ROOTED.into();
        // A caller-only alias must not become the portable submission.
        conflict(
            plan.registration_version(&subject, &rewritten, false, &receipt)
                .await
                .unwrap_err(),
        );
        assert_eq!(mock.recorded.count("GET", NUMBERED), 0);
        let (result, ()) = tokio::join!(
            plan.registration_version(&subject, &file, false, &receipt),
            async {
                gate.started().await;
                assert!(reg.schema_by_id(".dst", 11).await.is_err());
                assert_eq!(reg.schema_by_id(".dst", 11).await.unwrap().schema, late);
                gate.release();
            }
        );
        if late == ROOTED {
            receipt_id_conflict(result.unwrap_err());
        } else {
            assert_eq!(result.unwrap(), 5);
        }
        assert_eq!(
            reg.registration_version(&subject, &file, false, &receipt)
                .await
                .unwrap(),
            Some(5)
        );
        assert_eq!(mock.recorded.count("GET", NUMBERED), 1);
        assert_eq!(mock.recorded.requests.lock().unwrap().len(), 4);
    }
}

#[tokio::test]
async fn a_direct_parent_cannot_use_an_unverified_submitted_reference() {
    let subject = Subject::in_context("mid", "dst");
    for text in [ROOTED, FORMATTED] {
        let (mock, enc) = numeric_server(None, move |method, path| match (method, path) {
            ("POST", REGISTER) => Some(json!({"id":11,"version":5})),
            ("GET", NUMBERED) => Some(guided(text)),
            _ => None,
        })
        .await;
        let reg = enc.registry();
        let receipt = reg.register(&subject, &mid(), false).await.unwrap();
        let result = reg
            .register(&Subject::new("parent"), &parent_file(), false)
            .await;
        if text == ROOTED {
            conflict(result.unwrap_err());
        } else {
            assert_eq!(result.unwrap().id, 12);
        }
        assert_eq!(
            reg.registration_version(&subject, &mid(), false, &receipt)
                .await
                .unwrap(),
            Some(5)
        );
        assert_eq!(mock.recorded.count("GET", NUMBERED), 1);
        assert_eq!(
            mock.recorded.count("POST", PARENT_REGISTER),
            usize::from(text != ROOTED)
        );
    }
}

#[tokio::test]
async fn a_json_dependency_with_an_explicit_base_still_needs_its_stored_document() {
    let subject = Subject::in_context("mid", "dst");
    let at_base =
        |text: &str| text.replacen('{', r#"{"$id":"https://example.test/dir/mid.json","#, 1);
    let mut file = mid();
    file.schema = at_base(RELATIVE);
    for text in [ROOTED, FORMATTED] {
        let (mock, enc) = numeric_server(None, move |m, p| match (m, p) {
            ("POST", REGISTER) => Some(json!({"id":11,"version":5})),
            ("GET", NUMBERED) => Some(stored(&at_base(text))),
            _ => None,
        })
        .await;
        let reg = enc.registry();
        reg.register(&subject, &file, false).await.unwrap();
        let result = reg
            .register(&Subject::new("parent"), &parent_file(), false)
            .await;
        if text == ROOTED {
            conflict(result.unwrap_err());
        } else {
            assert_eq!(result.unwrap().id, 12);
        }
        assert_eq!(mock.recorded.count("GET", NUMBERED), 1);
        assert_eq!(
            mock.recorded.count("POST", PARENT_REGISTER),
            usize::from(text != ROOTED)
        );
    }
}

#[tokio::test]
async fn an_id_only_receipt_cannot_change_the_submitted_reference_during_promotion() {
    let subject = Subject::in_context("mid", "dst");
    for text in [ROOTED, FORMATTED] {
        let (mock, reg) = registry_with_posts(text, text, json!({"id":11})).await;
        let receipt = reg.register(&subject, &mid(), false).await.unwrap();
        let mut plan = reg.writer_checks();
        plan.require_portable(&subject);
        let mut changed = mid();
        changed.schema = text.into();
        let result = plan
            .registration_version(&subject, &changed, false, &receipt)
            .await;
        if text == ROOTED {
            assert!(
                matches!(result, Err(RegistryError::WriterConflict(ref name)) if name == ":.dst:mid"),
                "{result:?}"
            );
        } else {
            assert_eq!(result.unwrap(), 5);
        }
        assert_eq!(
            mock.recorded.count("POST", "/subjects/:.dst:mid"),
            usize::from(text != ROOTED)
        );
        assert_eq!(mock.recorded.count("GET", NUMBERED), 0);
    }
}

#[tokio::test]
async fn an_id_only_receipt_keeps_the_stricter_import_scope_on_a_fresh_plan() {
    let subject = Subject::in_context("mid", "dst");
    let file = mid();
    for (submit, recover) in [(true, false), (false, true), (true, true), (false, false)] {
        for lookup in [ROOTED, FORMATTED, RELATIVE] {
            let (mock, reg) = registry_with_posts(ROOTED, lookup, json!({"id":11})).await;
            let mut plan = reg.writer_checks();
            if submit {
                plan.require_portable(&subject);
            }
            let receipt = plan.register(&subject, &file, false).await.unwrap();
            assert_eq!((receipt.id, receipt.version), (11, None));
            drop(plan);
            let copy = receipt.clone();
            drop(receipt);
            let result = if recover {
                let mut other = reg.writer_checks();
                other.require_portable(&subject);
                other
                    .registration_version(&subject, &file, false, &copy)
                    .await
                    .map(Some)
            } else {
                reg.registration_version(&subject, &file, false, &copy)
                    .await
            };
            assert_eq!(mock.recorded.count("POST", REGISTER), 1);
            assert_eq!(mock.recorded.count("POST", "/subjects/:.dst:mid"), 1);
            assert_eq!(mock.recorded.requests.lock().unwrap().len(), 2);
            let portable = submit || recover;
            if portable && lookup == ROOTED {
                conflict(result.unwrap_err());
                continue;
            }
            assert_eq!(result.unwrap(), Some(5));
            // A successful lookup must publish the same constraint for later GETs.
            let read = reg.version(&subject, Version::Number(5), false).await;
            if portable {
                conflict(read.unwrap_err());
            } else {
                assert_eq!(read.unwrap().schema, ROOTED);
            }
            assert_eq!(mock.recorded.count("GET", NUMBERED), 1);
        }
    }
}

#[tokio::test]
async fn a_denied_stored_writer_read_is_redacted_and_can_be_retried() {
    const CANARY: &str = "private-stored-writer-contract";
    let subject = Subject::in_context("mid", "dst");
    let parent = Subject::new("parent");
    let file = mid();
    for direct_parent in [false, true] {
        let mut readback = route(
            "GET",
            NUMBERED,
            403,
            &json!({"error_code":40301,"message":format!("Not authorized: {CANARY}")}).to_string(),
        );
        readback
            .responses
            .push_back((200, stored(FORMATTED).to_string(), vec![]));
        let mock = serve(vec![
            route("POST", REGISTER, 200, r#"{"id":11,"version":5}"#),
            route("POST", PARENT_REGISTER, 200, r#"{"id":12,"version":1}"#),
            readback,
        ])
        .await;
        let reg = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
        let receipt = reg.register(&subject, &file, false).await.unwrap();
        let attempt = || async {
            let mut plan = reg.writer_checks();
            if direct_parent {
                plan.register(&parent, &parent_file(), false)
                    .await
                    .map(|r| r.id)
            } else {
                plan.require_portable(&subject);
                plan.registration_version(&subject, &file, false, &receipt)
                    .await
            }
        };
        let error = attempt().await.unwrap_err();
        assert!(
            matches!(&error, RegistryError::WriterReference(source)
                if matches!(&**source, RegistryError::Api { status: 403, code: Some(40301), url, .. }
                    if url.ends_with(NUMBERED))),
            "{error:?}"
        );
        assert!(error.is_auth());
        assert!(!format!("{error} {error:?}").contains(CANARY));
        assert_eq!(mock.recorded.count("POST", PARENT_REGISTER), 0);
        assert_eq!(mock.recorded.count("GET", NUMBERED), 1);
        assert_eq!(mock.recorded.requests.lock().unwrap().len(), 2);

        assert_eq!(attempt().await.unwrap(), if direct_parent { 12 } else { 5 });
        assert_eq!(mock.recorded.count("POST", REGISTER), 1);
        assert_eq!(mock.recorded.count("GET", NUMBERED), 2);
        assert_eq!(
            mock.recorded.count("POST", PARENT_REGISTER),
            usize::from(direct_parent)
        );
        assert_eq!(
            mock.recorded.requests.lock().unwrap().len(),
            3 + usize::from(direct_parent)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_numbered_receipt_keeps_its_original_leaf_during_portable_readback() {
    const LEAF: &str = "/subjects/:.dst:integer/versions/1";
    let subject = Subject::in_context("mid", "dst");
    let leaf = Subject::in_context("integer", "dst");
    let pin = Version::Number(1);
    let file = mid();
    for replace in [false, true] {
        let (gate, hold) = response_gate();
        let (mock, enc) = numeric_server(None, move |method, path| match (method, path) {
            ("POST", REGISTER) => Some(json!({"id":11,"version":5})),
            ("GET", NUMBERED) => {
                hold();
                Some(stored(FORMATTED))
            }
            ("DELETE", LEAF) => Some(json!(1)),
            _ => None,
        })
        .await;
        let reg = enc.registry();
        let original = reg.version(&leaf, pin, false).await.unwrap();
        let receipt = reg.register(&subject, &file, false).await.unwrap();
        assert_eq!(mock.recorded.count("GET", NUMBERED), 0);
        let mut plan = reg.writer_checks();
        plan.require_portable(&subject);
        let (result, ()) = tokio::join!(
            plan.registration_version(&subject, &file, false, &receipt),
            async {
                gate.started().await;
                if replace {
                    reg.delete_version(&leaf, pin, false).await.unwrap();
                    let replacement = reg.version(&leaf, pin, false).await.unwrap();
                    assert_eq!(
                        (replacement.id, &replacement.schema),
                        (original.id, &original.schema)
                    );
                }
                gate.release();
            }
        );
        if replace {
            let err = result.unwrap_err();
            assert!(
                matches!(&err, RegistryError::WriterReference(source)
                    if matches!(&**source, RegistryError::InvalidResponse { url, .. }
                        if url.ends_with(LEAF))),
                "{err:?}"
            );
            assert!(reg.version(&leaf, pin, false).await.is_ok());
            assert!(
                reg.registration_version(&subject, &file, false, &receipt)
                    .await
                    .is_err()
            );
        } else {
            assert_eq!(result.unwrap(), 5);
        }
        assert_eq!(mock.recorded.count("GET", NUMBERED), 1);
        assert_eq!(mock.recorded.count("GET", LEAF), 1 + usize::from(replace));
        assert_eq!(
            mock.recorded.requests.lock().unwrap().len(),
            if replace { 5 } else { 3 }
        );
    }
}
