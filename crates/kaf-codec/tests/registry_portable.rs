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
    let numbered = guided(version);
    let mut other = numbered.clone();
    other["subject"] = json!(":.other:mid");
    other["references"] = json!(mid().references);
    let global = json!({"schemaType":"JSON","schema":global,"guid":GUID,
        "references":stored(RELATIVE)["references"]});
    serve_with(move |method, path, _, _| {
        let ok = |v: Value| (200, v.to_string(), vec![]);
        match (method, path) {
            ("GET", NUMBERED | LATEST) => ok(numbered.clone()),
            ("GET", "/subjects/:.other:mid/versions/5") => ok(other.clone()),
            ("GET", "/contexts/.dst/schemas/ids/13") => {
                ok(json!({"schemaType":"JSON","schema":PARENT,
                    "references":[reference("dir/mid.json", ":.other:mid", 5)]}))
            }
            ("GET", "/contexts/.dst/schemas/ids/11") => {
                ok(json!({"schemaType":"JSON","schema":RELATIVE,"guid":GUID,
                    "references":numbered["references"]}))
            }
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
            ("GET", p) if p == format!("/schemas/guids/{GUID}") => {
                if deny.swap(false, std::sync::atomic::Ordering::Relaxed) {
                    (
                        403,
                        r#"{"error_code":40301,"message":"denied"}"#.into(),
                        vec![],
                    )
                } else {
                    ok(global.clone())
                }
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
        let mut config = RegistryConfig::new(&server.url);
        config.context = ".dst".into();
        let enc = Encoder::new(
            Arc::new(RegistryClient::new(config).unwrap()),
            EncoderOptions {
                validate: true,
                ..Default::default()
            },
        );
        let root = enc
            .resolve("t", &SchemaSelector::Id(11), false, None)
            .await
            .unwrap();
        let selector = SchemaSelector::Id(13);
        let held = enc.resolve("t", &selector, false, None).await.unwrap();
        let frame = enc.encode(&held, &json!(42)).unwrap();
        let path = format!("/schemas/guids/{GUID}");
        assert_eq!(server.recorded.count("GET", &path), 1);
        let reply = enc
            .registry()
            .schema_by_guid(GUID.parse().unwrap())
            .await
            .unwrap();
        assert_eq!(reply.schema, global);
        assert_eq!(server.recorded.count("GET", &path), 2);

        let after = enc.encode(&held, &json!(42));
        let fresh = enc.resolve("t", &selector, false, None).await;
        if global == ROOTED {
            for err in [after.unwrap_err(), fresh.unwrap_err()] {
                assert!(
                    matches!(err.registry(), Some(RegistryError::WriterConflict(pin)) if pin == "schema GUID"),
                    "{err}"
                );
            }
        } else {
            assert_eq!(after.unwrap(), frame);
            assert_eq!(enc.encode(&fresh.unwrap(), &json!(42)).unwrap(), frame);
        }
        enc.encode(&root, &json!("ok")).unwrap();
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

#[tokio::test]
async fn a_portable_numbered_receipt_checks_the_new_id_document_not_the_file_digest() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let subject = Subject::in_context("mid", "dst");
    let file = mid();
    for (late, portable) in [
        (ROOTED, true),
        (ROOTED, false),
        (FORMATTED, true),
        (RELATIVE, true),
    ] {
        let registered = AtomicBool::new(false);
        let (server, enc) = numeric_server(Some(late), move |method, path| {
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
        assert_eq!(reg.schema_by_id(".dst", 11).await.unwrap().schema, late);
        let result = plan
            .registration_version(&subject, &file, false, &receipt)
            .await;
        if portable && late == ROOTED {
            let err = result.unwrap_err();
            assert!(
                matches!(&err, RegistryError::WriterReference(source)
                if matches!(&**source, RegistryError::WriterConflict(name) if name == "schema ID 11")),
                "{err:?}"
            );
        } else {
            assert_eq!(result.unwrap(), 5);
        }
        assert_eq!(enc.encode(&standalone, &json!("ok")).unwrap(), frame);
        assert_eq!(server.recorded.count("POST", REGISTER), 2);
        assert_eq!(server.recorded.count("GET", MID_ID), 2);
        assert_eq!(server.recorded.count("POST", "/subjects/:.dst:mid"), 0);
    }
}
