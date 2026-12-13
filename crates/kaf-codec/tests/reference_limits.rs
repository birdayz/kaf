//! Bound registry work before any format-specific parser sees dependencies.
use kaf_codec::registry::{Reference, RegistryClient, RegistryConfig, RegistryError};
use kaf_testkit::registry::{route, serve};
use serde_json::json;

const LIMIT: usize = 8 * 1024 * 1024;

fn dep(subject: &str) -> Reference {
    Reference {
        name: subject.into(),
        subject: subject.into(),
        version: 1,
    }
}

fn client(url: &str) -> RegistryClient {
    RegistryClient::new(RegistryConfig::new(url)).unwrap()
}

#[tokio::test]
async fn json_lookup_counts_root_relative_rewrites_not_just_distinct_bindings() {
    use kaf_codec::{SchemaType, Subject, registry::NewSchema};
    for count in [1024, 1025] {
        let schema = |name| json!({"allOf":vec![json!({"$ref":name}); count]}).to_string();
        let mut writer = NewSchema::new(SchemaType::Json, schema("leaf.json"));
        writer.references.push(dep("leaf.json"));
        let found = json!({
            "subject":"root", "version":1, "id":7, "schemaType":"JSON",
            "schema":schema("/leaf.json"), "references":writer.references,
        });
        let m = serve(vec![route(
            "POST",
            "/subjects/root",
            200,
            &found.to_string(),
        )])
        .await;
        let result = client(&m.url)
            .lookup(&Subject::new("root"), &writer, false)
            .await;
        if count == 1024 {
            assert_eq!(result.unwrap().id, 7);
        } else {
            assert!(matches!(result, Err(RegistryError::WriterConflict(_))));
        }
        assert_eq!(m.recorded.requests.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn graph_limits_count_nested_edges_and_binding_names_before_fetching() {
    let leaf = json!({"subject":"leaf","version":1,"id":1,"schema":"\"int\""}).to_string();
    let parent = json!({"subject":"parent","version":1,"id":2,"schema":"\"long\"","references":[dep("leaf")]}).to_string();
    let m = serve(vec![
        route("GET", "/subjects/leaf/versions/1", 200, &leaf),
        route("GET", "/subjects/parent/versions/1", 200, &parent),
    ])
    .await;
    let reg = client(&m.url);
    // One top-level reference plus its child. Identical edges coalesce
    // in the result, but not in the work needed to traverse the input.
    let mut refs = vec![dep("parent"); 1023];
    assert_eq!(reg.resolve_references(&refs, ".").await.unwrap().len(), 2);
    refs.push(dep("sentinel"));
    assert!(matches!(
        reg.resolve_references(&refs, ".").await,
        Err(RegistryError::ReferenceLimit)
    ));
    let mut r = dep("leaf");
    r.name = "n".repeat(LIMIT - r.subject.len() - 1 - leaf.len());
    assert_eq!(
        reg.resolve_references(std::slice::from_ref(&r), ".")
            .await
            .unwrap()
            .len(),
        1
    );
    r.name.push('n');
    assert!(matches!(
        reg.resolve_references(&[r], ".").await,
        Err(RegistryError::ReferenceLimit)
    ));
    let huge = Reference {
        name: "n".repeat(LIMIT),
        ..dep("sentinel")
    };
    assert!(matches!(
        reg.resolve_references(&[huge], ".").await,
        Err(RegistryError::ReferenceLimit)
    ));
    assert_eq!(m.recorded.requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn each_extra_alias_charges_its_expanded_schema_not_another_fetch() {
    let text = json!({"description":"x".repeat(512*1024)}).to_string();
    let leaf = json!({"subject":"leaf","version":1,"id":1,"schemaType":"JSON","schema":text});
    let m = serve(vec![route(
        "GET",
        "/subjects/leaf/versions/1",
        200,
        &leaf.to_string(),
    )])
    .await;
    let reg = client(&m.url);
    let mut refs: Vec<_> = (0..16)
        .map(|n| Reference {
            name: n.to_string(),
            ..dep("leaf")
        })
        .collect();
    assert_eq!(
        reg.resolve_references(&refs[..15], ".")
            .await
            .unwrap()
            .len(),
        15
    );
    refs.push(dep("sentinel"));
    assert!(matches!(
        reg.resolve_references(&refs, ".").await,
        Err(RegistryError::ReferenceLimit)
    ));
    assert_eq!(m.recorded.requests.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn oversized_chunked_and_truncated_dependencies_are_never_cached() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    use tokio::net::TcpListener;

    // Leave 128 bytes after charging the binding. Neither individual chunk
    // exceeds that. Deliberately omit the terminating chunk: a client waiting
    // for the complete response rather than bounding the stream gets EOF.
    let mut child = dep("child");
    child.name = "x".repeat(LIMIT - 128 - child.subject.len() - 1);
    let refs = [child];
    let chunk = " ".repeat(80);
    for first in [
        format!("Transfer-Encoding: chunked\r\n\r\n50\r\n{chunk}\r\n50\r\n{chunk}\r\n"),
        "Content-Length: 129\r\n\r\n{".to_owned(),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let reg = client(&format!("http://{}", listener.local_addr().unwrap()));
        let server = tokio::spawn(async move {
            let small =
                json!({"subject":"child","version":1,"id":1,"schema":"\"int\""}).to_string();
            for body in [
                first,
                format!("Content-Length: {}\r\n\r\n{small}", small.len()),
            ] {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut lines = BufReader::new(&mut socket).lines();
                assert!(
                    lines
                        .next_line()
                        .await
                        .unwrap()
                        .unwrap()
                        .starts_with("GET /subjects/child/versions/1 ")
                );
                while !lines.next_line().await.unwrap().unwrap().is_empty() {}
                let response = format!(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Type: application/vnd.schemaregistry.v1+json\r\n{body}"
                );
                socket.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let err = reg.resolve_references(&refs, ".").await.unwrap_err();
        assert!(matches!(err, RegistryError::ReferenceLimit), "{err}");
        let docs = reg.resolve_references(&refs, ".").await.unwrap();
        assert_eq!(docs[0].info.schema, "\"int\"");
        server.await.unwrap();
    }
}

fn stored_json(subject: &str, id: i32, bytes: usize) -> String {
    stored_json_text(subject, id, "{}", bytes)
}

fn stored_json_text(subject: &str, id: i32, text: &str, bytes: usize) -> String {
    pad_json(
        json!({"subject":subject,"version":1,"id":id,"schemaType":"JSON","schema":text}),
        bytes,
    )
}

fn pad_json(mut value: serde_json::Value, bytes: usize) -> String {
    value["metadata"] = json!({"properties":{"note":""}});
    value["metadata"]["properties"]["note"] = "x".repeat(bytes - value.to_string().len()).into();
    value.to_string()
}

fn assert_writer_limit(error: RegistryError) {
    assert!(
        matches!(&error, RegistryError::WriterReference(inner) if matches!(**inner, RegistryError::ReferenceLimit)),
        "{error:?}"
    );
}

#[tokio::test]
async fn json_readback_bounds_the_document_before_caching_for_registration_and_promotion() {
    use kaf_codec::{SchemaType, Subject, registry::NewSchema};
    let subject = Subject::new("a");
    let file = NewSchema::new(SchemaType::Json, "{}");
    let path = "/subjects/a/versions/1";
    for promote in [true, false] {
        let mut read = route("GET", path, 200, &stored_json("a", 1, LIMIT + 1));
        read.responses
            .push_back((200, stored_json("a", 1, 200), vec![]));
        let server = serve(vec![
            route(
                "POST",
                "/subjects/a/versions",
                200,
                r#"{"id":1,"version":1}"#,
            ),
            read,
        ])
        .await;
        let reg = client(&server.url);
        let mut plan = reg.writer_checks();
        plan.require_portable(&subject);
        let err = if promote {
            let receipt = reg.register(&subject, &file, false).await.unwrap();
            plan.registration_version(&subject, &file, false, &receipt)
                .await
                .unwrap_err()
        } else {
            plan.register(&subject, &file, false).await.unwrap_err()
        };
        assert_writer_limit(err);
        reg.version(&subject, kaf_codec::Version::Number(1), false)
            .await
            .unwrap();
        assert_eq!(server.recorded.count("GET", path), 2);
    }
}

#[tokio::test]
async fn a_cached_browse_cannot_bypass_the_json_readback_limit() {
    use kaf_codec::{SchemaType, Subject, Version, registry::NewSchema};
    let subject = Subject::new("a");
    let file = NewSchema::new(SchemaType::Json, "{}");
    let path = "/subjects/a/versions/1";
    for promote in [true, false] {
        let server = serve(vec![
            route(
                "POST",
                "/subjects/a/versions",
                200,
                r#"{"id":1,"version":1}"#,
            ),
            route("GET", path, 200, &stored_json("a", 1, LIMIT + 1)),
        ])
        .await;
        let reg = client(&server.url);
        reg.version(&subject, Version::Number(1), false)
            .await
            .unwrap();
        let mut plan = reg.writer_checks();
        plan.require_portable(&subject);
        let err = if promote {
            let receipt = reg.register(&subject, &file, false).await.unwrap();
            plan.registration_version(&subject, &file, false, &receipt)
                .await
                .unwrap_err()
        } else {
            plan.register(&subject, &file, false).await.unwrap_err()
        };
        assert_writer_limit(err);
        assert_eq!(server.recorded.count("GET", path), 1);
    }
}

#[tokio::test]
async fn a_direct_parent_charges_full_stored_json_responses_once_including_cache_hits() {
    use kaf_codec::{SchemaType, Subject, registry::NewSchema};
    let leaf = NewSchema::new(SchemaType::Json, "{}");
    let mut parent = NewSchema::new(SchemaType::Json, r#"{"allOf":[{"$ref":"a"},{"$ref":"b"}]}"#);
    parent.references = vec![dep("a"), dep("b")];
    // Each binding adds the name, subject and context (three bytes).
    for extra in [0, 1] {
        let mut routes = vec![route(
            "POST",
            "/subjects/parent/versions",
            200,
            r#"{"id":3,"version":1}"#,
        )];
        for (name, id) in [("a", 1), ("b", 2)] {
            let path = format!("/subjects/{name}/versions");
            routes.push(route(
                "POST",
                &path,
                200,
                &json!({"id":id,"version":1}).to_string(),
            ));
            let bytes = LIMIT / 2 - 3 + if id == 2 { extra } else { 0 };
            routes.push(route(
                "GET",
                &format!("{path}/1"),
                200,
                &stored_json(name, id, bytes),
            ));
        }
        let server = serve(routes).await;
        let reg = client(&server.url);
        for name in ["a", "b"] {
            reg.register(&Subject::new(name), &leaf, false)
                .await
                .unwrap();
        }
        // Retry on a fresh plan. Both readers must charge the first cached GET.
        for _ in 0..2 {
            let result = reg.register(&Subject::new("parent"), &parent, false).await;
            if extra == 0 {
                assert_eq!(result.unwrap().id, 3);
            } else {
                assert_writer_limit(result.unwrap_err());
            }
        }
        assert_eq!(server.recorded.count("GET", "/subjects/a/versions/1"), 1);
        assert_eq!(
            server.recorded.count("GET", "/subjects/b/versions/1"),
            1 + extra
        );
        assert_eq!(
            server.recorded.count("POST", "/subjects/parent/versions"),
            if extra == 0 { 2 } else { 0 }
        );
    }
}

#[tokio::test]
async fn writer_aliases_charge_the_stored_text_on_reused_and_fresh_plans() {
    use kaf_codec::{SchemaType, Subject, registry::NewSchema};
    let leaf = Subject::new("a");
    let parent = Subject::new("parent");
    let mut schema = NewSchema::new(SchemaType::Json, r#"{"allOf":[{"$ref":"a"},{"$ref":"b"}]}"#);
    schema.references = vec![
        dep("a"),
        Reference {
            name: "b".into(),
            ..dep("a")
        },
    ];
    // A longer submission would exceed the separate compiler budget if it
    // were charged twice instead of the smaller document used by the compiler.
    for (extra, read_id, padding, synthesized) in [
        (0, true, 0, false),
        (1, true, 0, false),
        (1, false, 0, false),
        (0, false, LIMIT / 2, false),
        (0, false, 0, true),
        (1, false, 0, true),
    ] {
        let submitted = NewSchema::new(SchemaType::Json, format!("{{}}{}", " ".repeat(padding)));
        // Two three-byte bindings, one complete GET and an extra copy of its schema.
        let text = format!("{{}}{}", " ".repeat(1024 * 1024));
        let stored = stored_json_text("a", 1, &text, LIMIT + extra - 6 - text.len());
        let reply = if synthesized {
            r#"{"id":1,"version":1,"schemaType":"JSON","schema":"{}","references":[]}"#
        } else {
            r#"{"id":1,"version":1}"#
        };
        let server = serve(vec![
            route("POST", "/subjects/a/versions", 200, reply),
            route("GET", "/subjects/a/versions/1", 200, &stored),
            route(
                "GET",
                "/schemas/ids/1",
                200,
                r#"{"schemaType":"JSON","schema":"{}"}"#,
            ),
            route(
                "POST",
                "/subjects/parent/versions",
                200,
                r#"{"id":2,"version":1}"#,
            ),
        ])
        .await;
        let reg = client(&server.url);
        let mut plan = reg.writer_checks();
        plan.require_portable(&leaf);
        plan.register(&leaf, &submitted, false).await.unwrap();
        if synthesized {
            // Prepare compiler input from a complete POST before the first GET.
            plan.register(&parent, &schema, false).await.unwrap();
            assert_eq!(server.recorded.count("GET", "/subjects/a/versions/1"), 0);
            reg.version(&leaf, kaf_codec::Version::Number(1), false)
                .await
                .unwrap();
        }
        if read_id {
            reg.schema_by_id(".", 1).await.unwrap();
        }
        for mut checks in [plan, reg.writer_checks()] {
            let result = checks.register(&parent, &schema, false).await;
            if extra == 0 {
                assert_eq!(result.unwrap().id, 2);
            } else {
                assert_writer_limit(result.unwrap_err());
            }
        }
        assert_eq!(server.recorded.count("GET", "/subjects/a/versions/1"), 1);
        assert_eq!(
            server.recorded.count("POST", "/subjects/parent/versions"),
            usize::from(synthesized) + if extra == 0 { 2 } else { 0 }
        );
    }
}

// Compare the reused plan with one that only knows the provider evidence.
async fn assert_parent_budget(
    reg: &RegistryClient,
    plan: kaf_codec::registry::WriterChecks<'_>,
    parent: &kaf_codec::registry::NewSchema,
    extra: usize,
) {
    let subject = kaf_codec::Subject::new("parent");
    for (reused, mut plan) in [(false, reg.writer_checks()), (true, plan)] {
        let result = plan.register(&subject, parent, false).await;
        if extra == 0 {
            assert_eq!(
                result
                    .unwrap_or_else(|e| panic!("reused={reused}: {e:?}"))
                    .id,
                3
            );
        } else {
            assert_writer_limit(result.expect_err(if reused {
                "reused plan exceeded the reference budget"
            } else {
                "fresh plan exceeded the reference budget"
            }));
        }
    }
}

#[tokio::test]
async fn parent_budget_counts_stored_nested_binding_spellings() {
    use kaf_codec::{SchemaType, Subject, registry::NewSchema};
    for (submitted, stored) in [("a", ":.:a"), (":.:a", "a")] {
        for extra in [0, 1] {
            let mut middle = NewSchema::new(SchemaType::Json, r#"{"$ref":"a"}"#);
            let nested = |subject: &str| Reference {
                subject: subject.into(),
                ..dep("a")
            };
            middle.references.push(nested(submitted));
            // Three bytes for parent -> b, and two plus the literal subject
            // length for the stored b -> a binding. The child itself is cold.
            let bytes = LIMIT - 3 - (2 + stored.len()) + extra;
            let doc = pad_json(
                json!({"subject":"b","version":1,"id":2,"schemaType":"JSON",
                "schema":middle.schema,"references":[nested(stored)]}),
                bytes,
            );
            let server = serve(vec![
                route(
                    "POST",
                    "/subjects/b/versions",
                    200,
                    r#"{"id":2,"version":1}"#,
                ),
                route("GET", "/subjects/b/versions/1", 200, &doc),
                route(
                    "POST",
                    "/subjects/parent/versions",
                    200,
                    r#"{"id":3,"version":1}"#,
                ),
            ])
            .await;
            let reg = client(&server.url);
            let mut plan = reg.writer_checks();
            let subject = Subject::new("b");
            plan.require_portable(&subject);
            plan.register(&subject, &middle, false).await.unwrap();
            let mut parent = NewSchema::new(SchemaType::Json, r#"{"$ref":"b"}"#);
            parent.references.push(dep("b"));
            assert_parent_budget(&reg, plan, &parent, extra).await;
            assert_eq!(server.recorded.count("GET", "/subjects/b/versions/1"), 1);
            assert_eq!(server.recorded.count("GET", "/subjects/a/versions/1"), 0);
            assert_eq!(
                server.recorded.count("POST", "/subjects/parent/versions"),
                if extra == 0 { 2 } else { 0 }
            );
        }
    }
}

#[tokio::test]
async fn parent_budget_counts_the_disclosed_post_text_for_every_alias() {
    use kaf_codec::{SchemaType, Subject, registry::NewSchema};
    let leaf = Subject::new("a");
    let file = NewSchema::new(SchemaType::Json, "{}");
    // Two three-byte bindings and two copies of the disclosed schema text.
    let doc = json!({"subject":"a","version":1,"id":1,"schemaType":"JSON",
        "schema":format!("{{}}{}", " ".repeat((LIMIT - 6) / 2 - 2)),"references":[]})
    .to_string();
    for lookup in [true, false] {
        for (alias, extra) in [("b", 0), ("bb", 1)] {
            let path = if lookup {
                "/subjects/a"
            } else {
                "/subjects/a/versions"
            };
            let server = serve(vec![
                route("POST", path, 200, &doc),
                route(
                    "POST",
                    "/subjects/parent/versions",
                    200,
                    r#"{"id":3,"version":1}"#,
                ),
            ])
            .await;
            let reg = client(&server.url);
            let mut plan = reg.writer_checks();
            plan.require_portable(&leaf);
            if lookup {
                assert_eq!(plan.lookup(&leaf, &file, false).await.unwrap().id, 1);
            } else {
                assert_eq!(plan.register(&leaf, &file, false).await.unwrap().id, 1);
            }
            let mut parent = NewSchema::new(
                SchemaType::Json,
                json!({"allOf":[{"$ref":"a"},{"$ref":alias}]}).to_string(),
            );
            parent.references = vec![
                dep("a"),
                Reference {
                    name: alias.into(),
                    ..dep("a")
                },
            ];
            assert_parent_budget(&reg, plan, &parent, extra).await;
            let posts = if extra == 0 { 2 } else { 0 };
            assert_eq!(
                server.recorded.count("POST", "/subjects/parent/versions"),
                posts
            );
            assert_eq!(server.recorded.requests.lock().unwrap().len(), posts + 1);
        }
    }
}

#[tokio::test]
async fn parent_compiler_uses_the_smaller_refreshed_json_document() {
    use kaf_codec::{SchemaType, Subject, Version, registry::NewSchema};
    let leaf = Subject::new("a");
    let parent = Subject::new("parent");
    let file = NewSchema::new(SchemaType::Json, "{}");
    // One copy plus two three-byte bindings fits exactly; two copies do not.
    let document = |padding| {
        json!({"subject":"a","version":1,"id":1,"schemaType":"JSON",
        "schema":format!("{{}}{}", " ".repeat(padding)),"references":[]})
        .to_string()
    };
    let large = document(LIMIT - 8);
    let small = document(0);
    for refresh_by_get in [true, false] {
        let mut post = route("POST", "/subjects/a/versions", 200, &large);
        post.responses.push_back((200, small.clone(), vec![]));
        let server = serve(vec![
            post,
            route("GET", "/subjects/a/versions/1", 200, &small),
            route(
                "POST",
                "/subjects/primer/versions",
                200,
                r#"{"id":2,"version":1}"#,
            ),
            route(
                "POST",
                "/subjects/parent/versions",
                200,
                r#"{"id":3,"version":1}"#,
            ),
        ])
        .await;
        let reg = client(&server.url);
        let mut plan = reg.writer_checks();
        plan.require_portable(&leaf);
        plan.register(&leaf, &file, false).await.unwrap();
        // Prime the retained compiler document. Duplicate names count as
        // edges, but they must not charge a second copy of the large schema.
        let mut schema = NewSchema::new(SchemaType::Json, r#"{"$ref":"a"}"#);
        schema.references = vec![dep("a"); 2];
        plan.register(&Subject::new("primer"), &schema, false)
            .await
            .unwrap();
        assert_eq!(server.recorded.count("GET", "/subjects/a/versions/1"), 0);
        schema.schema = r#"{"allOf":[{"$ref":"a"},{"$ref":"b"}]}"#.into();
        schema.references[1].name = "b".into();
        assert_writer_limit(plan.register(&parent, &schema, false).await.unwrap_err());

        // Use another plan to refresh the slot without replacing the reused pin.
        if refresh_by_get {
            let reply = reg.version(&leaf, Version::Number(1), false).await.unwrap();
            assert_eq!(reply.schema, "{}");
        } else {
            reg.register(&leaf, &file, false).await.unwrap();
        }
        assert_parent_budget(&reg, plan, &schema, 0).await;
        assert_eq!(
            server.recorded.count("GET", "/subjects/a/versions/1"),
            usize::from(refresh_by_get)
        );
        assert_eq!(
            server.recorded.count("POST", "/subjects/a/versions"),
            2 - usize::from(refresh_by_get)
        );
        assert_eq!(
            server.recorded.count("POST", "/subjects/parent/versions"),
            2
        );
    }
}

#[tokio::test]
async fn parent_compiler_uses_the_disclosed_nested_edge_count() {
    use kaf_codec::{SchemaType, Subject, registry::NewSchema};
    let subject = Subject::new("b");
    let mut parent = NewSchema::new(SchemaType::Json, r#"{"$ref":"b"}"#);
    parent.references.push(dep("b"));
    for readback in [false, true] {
        for (submitted, stored) in [(1024, 1), (1, 1024)] {
            let mut middle = NewSchema::new(SchemaType::Json, r#"{"$ref":"a"}"#);
            middle.references = vec![dep("a"); submitted];
            let doc = json!({"subject":"b","version":1,"id":2,"schemaType":"JSON",
                "schema":middle.schema,"references":vec![dep("a");stored]})
            .to_string();
            let reply = if readback {
                r#"{"id":2,"version":1}"#
            } else {
                &doc
            };
            let server = serve(vec![
                route("POST", "/subjects/b/versions", 200, reply),
                route("GET", "/subjects/b/versions/1", 200, &doc),
                route(
                    "POST",
                    "/subjects/parent/versions",
                    200,
                    r#"{"id":3,"version":1}"#,
                ),
            ])
            .await;
            let reg = client(&server.url);
            let mut plan = reg.writer_checks();
            plan.require_portable(&subject);
            plan.register(&subject, &middle, false).await.unwrap();
            // Every stored edge counts, even when all names are identical.
            assert_parent_budget(&reg, plan, &parent, usize::from(stored > 1)).await;
            assert_eq!(
                server.recorded.count("GET", "/subjects/b/versions/1"),
                usize::from(readback)
            );
            assert_eq!(server.recorded.count("GET", "/subjects/a/versions/1"), 0);
            assert_eq!(
                server.recorded.count("POST", "/subjects/parent/versions"),
                if stored == 1 { 2 } else { 0 }
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parent_pays_for_the_browse_that_won_the_readback_race() {
    use kaf_codec::{SchemaType, Subject, Version, registry::NewSchema};
    use kaf_testkit::registry::{response_gate, serve_with};
    let leaf = Subject::new("a");
    let parent = Subject::new("parent");
    let mut schema = NewSchema::new(SchemaType::Json, r#"{"$ref":"a"}"#);
    schema.references.push(dep("a"));
    for extra in [0, 1] {
        let (gate, hold) = response_gate();
        let server = serve_with(move |method, path, _, _| {
            let body = match (method, path) {
                ("POST", "/subjects/a/versions") => r#"{"id":1,"version":1}"#.into(),
                ("GET", "/subjects/a/versions/1") if hold() => stored_json("a", 1, 200),
                // The binding already cost three bytes. Only the winning response
                // should count, not the small one as well.
                ("GET", "/subjects/a/versions/1") => stored_json("a", 1, LIMIT - 3 + extra),
                ("POST", "/subjects/parent/versions") => r#"{"id":2,"version":1}"#.into(),
                _ => panic!("unexpected {method} {path}"),
            };
            (200, body, vec![])
        })
        .await;
        let reg = client(&server.url);
        reg.register(&leaf, &NewSchema::new(SchemaType::Json, "{}"), false)
            .await
            .unwrap();
        let (first, ()) = tokio::join!(reg.register(&parent, &schema, false), async {
            gate.started().await;
            reg.version(&leaf, Version::Number(1), false).await.unwrap();
            gate.release();
        });
        for result in [first, reg.register(&parent, &schema, false).await] {
            if extra == 0 {
                assert_eq!(result.unwrap().id, 2);
            } else {
                assert_writer_limit(result.unwrap_err());
            }
        }
        assert_eq!(server.recorded.count("GET", "/subjects/a/versions/1"), 2);
        assert_eq!(
            server.recorded.count("POST", "/subjects/parent/versions"),
            if extra == 0 { 2 } else { 0 }
        );
    }
}

#[tokio::test]
async fn metadata_and_parent_bodies_are_charged_before_caching_or_descending() {
    let parent = json!({"subject":"parent","version":1,"id":2,"schema":"\"long\"",
        "metadata":{"properties":{"note":"x".repeat(4*1024*1024)}}, "references":[dep("child")]});
    let child = json!({"subject":"child","version":1,"id":1,"schema":"x".repeat(4*1024*1024),
        "references":[dep("sentinel")]});
    let mut next = route("GET", "/subjects/child/versions/1", 200, &child.to_string());
    next.responses.push_back((
        200,
        json!({"subject":"child","version":1,"id":1,"schema":"\"int\""}).to_string(),
        vec![],
    ));
    let m = serve(vec![
        route(
            "GET",
            "/subjects/parent/versions/1",
            200,
            &parent.to_string(),
        ),
        next,
    ])
    .await;
    let reg = client(&m.url);
    let refs = [dep("parent")];
    assert!(matches!(
        reg.resolve_references(&refs, ".").await,
        Err(RegistryError::ReferenceLimit)
    ));
    assert_eq!(m.recorded.requests.lock().unwrap().len(), 2);
    let docs = reg.resolve_references(&refs, ".").await.unwrap();
    assert_eq!(docs[0].info.schema, "\"int\"");
    let requests = m.recorded.requests.lock().unwrap();
    assert_eq!(requests.len(), 3);
    assert!(requests[2].starts_with("GET /subjects/child/versions/1 "));
}
