//! Different destination subjects and versions can still claim the same
//! context-local ID or global GUID. Exercise the whole import, not just pins.

use std::fs;
use std::sync::atomic::{AtomicUsize, Ordering};

use kaf_codec::registry::{NewSchema, Reference};
use kaf_codec::{RegistryClient, RegistryConfig, RegistryError, SchemaType};
use kaf_core::schema_transfer::{Imported, TransferError, import};
use kaf_testkit::registry::{Mock, serve_with};
use serde_json::{Value, json};

#[path = "schema_import_bindings/json.rs"]
mod json;
#[path = "schema_import_bindings/limits.rs"]
mod limits;
#[path = "schema_import_bindings/races.rs"]
mod races;

const GUID: &str = "face0000-0000-0000-0000-000000000001";
const SAME_GUID: &str = "FACE0000000000000000000000000001";
const OTHER_GUID: &str = "face0000-0000-0000-0000-000000000002";
const LEAF: &str =
    r#"{"type":"record","name":"shop.Leaf","fields":[{"name":"city","type":"string"}]}"#;
const NORMAL_LEAF: &str = r#"{"type":"record","namespace":"shop","name":"Leaf","fields":[{"name":"city","type":"string"}]}"#;

fn avro(text: &str) -> Value {
    json!({"schema":text})
}

fn refs(name: &str, subject: &str, version: i32) -> Value {
    json!([{"name":name, "subject":subject, "version":version}])
}

fn found(subject: &str, version: i32, id: i32, writer: &Value) -> Value {
    let mut reply = writer.clone();
    reply["subject"] = json!(subject);
    reply["id"] = json!(id);
    reply["version"] = json!(version);
    reply
}

struct Call {
    method: &'static str,
    path: String,
    body: Option<Value>,
    status: u16,
    reply: Value,
}

fn post(target: &str, body: &Value, reply: Value) -> Call {
    Call {
        method: "POST",
        path: format!("/subjects/{target}"),
        body: Some(body.clone()),
        status: 200,
        reply,
    }
}

fn miss(subject: &str, body: &Value) -> Call {
    Call {
        status: 404,
        ..post(
            subject,
            body,
            json!({"error_code":40403,"message":"Schema not found"}),
        )
    }
}

fn get(target: &str, reply: Value) -> Call {
    Call {
        method: "GET",
        path: format!("/subjects/{target}"),
        body: None,
        status: 200,
        reply,
    }
}

// Use bare child subjects: a known edge is relative to its immediate owner.
fn writer(kind: SchemaType, name: &str, child: Option<&str>) -> NewSchema {
    let text = match (kind, child) {
        (SchemaType::Avro, None) => format!(r#"{{"type":"record","name":"{name}","fields":[]}}"#),
        (SchemaType::Avro, Some(c)) => format!(
            r#"{{"type":"record","name":"{name}","fields":[{{"name":"value","type":"{c}"}}]}}"#
        ),
        (SchemaType::Json, None) => json!({"type":"object", "title":name}).to_string(),
        (SchemaType::Json, Some(c)) => json!({"$ref":format!("urn:shop:{c}")}).to_string(),
        (SchemaType::Protobuf, None) => format!(r#"syntax="proto3"; message {name} {{}}"#),
        (SchemaType::Protobuf, Some(c)) => {
            format!(r#"syntax="proto3"; import "{c}.proto"; message {name} {{ {c} value=1; }}"#)
        }
    };
    let mut schema = NewSchema::new(kind, text);
    if let Some(c) = child {
        schema.references.push(Reference {
            name: match kind {
                SchemaType::Avro => c.to_owned(),
                SchemaType::Json => format!("urn:shop:{c}"),
                SchemaType::Protobuf => format!("{c}.proto"),
            },
            subject: c.to_owned(),
            version: 1,
        });
    }
    schema
}

fn body(schema: &NewSchema) -> Value {
    let mut value = avro(&schema.schema);
    if schema.schema_type != SchemaType::Avro {
        value["schemaType"] = json!(schema.schema_type.registry_name());
    }
    if !schema.references.is_empty() {
        value["references"] = json!(schema.references);
    }
    value
}

fn matching_post(subject: &str, schema: &NewSchema, id: i32, register: bool) -> Call {
    let writer = body(schema);
    let path = if register {
        format!("{subject}/versions")
    } else {
        subject.to_owned()
    };
    post(&path, &writer, found(subject, 1, id, &writer))
}

fn backup(rows: &[(&str, &Value)]) -> tempfile::TempDir {
    let tmp = tempfile::tempdir().unwrap();
    for (i, (name, body)) in rows.iter().copied().enumerate() {
        let row = json!({
            "subject":name, "version":1, "id":100+i, "schema":body["schema"],
            "schema_type":body["schemaType"].as_str().unwrap_or("AVRO"),
            "references":body.get("references").cloned().unwrap_or_else(|| json!([]))
        });
        let dir = tmp.path().join(i.to_string());
        fs::create_dir(&dir).unwrap();
        fs::write(dir.join("v1.json"), row.to_string()).unwrap();
    }
    tmp
}

async fn scripted(calls: &[Call], before_reply: impl Fn(usize) + Send + Sync + 'static) -> Mock {
    let replies: Vec<_> = calls
        .iter()
        .map(|c| (c.status, c.reply.to_string(), vec![]))
        .collect();
    let next = AtomicUsize::new(0);
    serve_with(move |_, _, _, _| {
        let index = next.fetch_add(1, Ordering::Relaxed);
        before_reply(index);
        replies
            .get(index)
            .cloned()
            .unwrap_or_else(|| (400, "{}".into(), vec![]))
    })
    .await
}

// Check every request, including the exact writer and remapped bindings.
fn assert_requests(server: &Mock, calls: &[Call]) {
    let requests = server.recorded.requests.lock().unwrap();
    assert_eq!(requests.len(), calls.len(), "{requests:?}");
    for (request, call) in requests.iter().zip(calls) {
        let (head, body) = request.split_once("\r\n\r\n").unwrap();
        assert_eq!(
            head.split_once(" HTTP/").unwrap().0,
            format!("{} {}", call.method, call.path)
        );
        if let Some(expected) = &call.body {
            assert_eq!(
                &serde_json::from_str::<Value>(body).unwrap(),
                expected,
                "{}",
                call.path
            );
        } else {
            assert!(body.is_empty());
        }
    }
}

// For independent rows append a sentinel after the disputed pair. Only a
// successful import may reach its POST.
async fn run(
    rows: &[(&str, &Value)],
    context: Option<&str>,
    dry_run: bool,
    mut calls: Vec<Call>,
    conflict: Option<&str>,
) -> Vec<Imported> {
    let last = avro(r#""boolean""#);
    let mut rows = rows.to_vec();
    rows.push(("z", &last));
    if conflict.is_none() {
        let subject = context.map_or_else(|| "z".into(), |ctx| format!(":{ctx}:z"));
        calls.push(post(&subject, &last, found(&subject, 1, 42, &last)));
    }
    let imported = run_rows(&rows, context, dry_run, calls, conflict).await;
    if conflict.is_none() {
        assert_eq!(imported.last().unwrap().id, Some(42));
    }
    imported
}

async fn run_rows(
    rows: &[(&str, &Value)],
    context: Option<&str>,
    dry_run: bool,
    calls: Vec<Call>,
    conflict: Option<&str>,
) -> Vec<Imported> {
    let tmp = backup(rows);
    let server = scripted(&calls, |_| {}).await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let result = import(&reg, context, tmp.path(), dry_run).await;
    assert_requests(&server, &calls);
    if let Some(expected) = conflict {
        let err = result.unwrap_err();
        assert!(
            matches!(&err, TransferError::Registry {
            source: RegistryError::WriterConflict(pin), ..
        } if pin == expected),
            "expected conflict at {expected}, got {err:?}"
        );
        return vec![];
    }
    let imported = result.unwrap();
    assert_eq!(imported.len(), rows.len());
    imported
}

#[tokio::test]
async fn import_checks_a_warm_external_dependency_type_before_the_parent_lookup() {
    use kaf_codec::{Subject, Version};

    const DEP: &str = ":.dst:dep";
    const PARENT: &str = ":.dst:parent";
    let formats = [SchemaType::Avro, SchemaType::Json];
    for kind in formats {
        // Only the parent is present in the backup. The destination client
        // knows the external pin from a GET made before the import plan.
        let mut parent = writer(kind, "parent", Some("dep"));
        let tmp = backup(&[("parent", &body(&parent))]);
        parent.references[0].subject = DEP.into();
        for actual in formats {
            let dep = body(&writer(actual, "dep", None));
            for (dry_run, expected) in [(true, "would-register"), (false, "registered")] {
                let mut calls = vec![get(":.dst:dep/versions/1", found(DEP, 1, 7, &dep))];
                if actual == kind {
                    calls.push(miss(PARENT, &body(&parent)));
                    if !dry_run {
                        calls.push(matching_post(PARENT, &parent, 8, true));
                    }
                }
                let server = scripted(&calls, |_| {}).await;
                let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
                reg.version(&Subject::parse(DEP, None), Version::Number(1), false)
                    .await
                    .unwrap();
                let result = import(&reg, Some("dst"), tmp.path(), dry_run).await;
                assert_requests(&server, &calls);
                if actual == kind {
                    let rows = result.unwrap();
                    assert_eq!(rows.len(), 1);
                    assert_eq!(rows[0].status, expected);
                } else {
                    let err = result.unwrap_err();
                    assert!(
                        matches!(&err, TransferError::Registry {
                            source: RegistryError::WriterConflict(pin), ..
                        } if pin == ":.dst:dep@1"),
                        "{kind} parent, {actual} dependency: {err}"
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn plan_rejects_reused_local_ids_in_lookups_and_registrations() {
    let a = avro(r#""int""#);
    let b = avro(r#""string""#);
    let rows = [("a", &a), ("b", &b)];
    let first = || post(":.dst:a", &a, found(":.dst:a", 5, 7, &a));
    let second = || post(":.dst:b", &b, found(":.dst:b", 6, 7, &b));
    // Each lookup matches its own request and the two pins are different.
    for dry_run in [true, false] {
        run(
            &rows,
            Some(".dst"),
            dry_run,
            vec![first(), second()],
            Some(":.dst:b@6"),
        )
        .await;
    }
    // Identical text can also be valid under two different formats, whose
    // bytes are not interchangeable under a single ID.
    let string = avro(r#"{"type":"string"}"#);
    let mut json = string.clone();
    json["schemaType"] = json!("JSON");
    let calls = vec![
        post(":.dst:a", &string, found(":.dst:a", 5, 7, &string)),
        post(":.dst:b", &json, found(":.dst:b", 6, 7, &json)),
    ];
    run(
        &[("a", &string), ("b", &json)],
        Some(".dst"),
        true,
        calls,
        Some(":.dst:b@6"),
    )
    .await;
    for (response, target) in [
        (found(":.dst:b", 6, 7, &b), ":.dst:b@6"),
        (json!({"id":7}), ":.dst:b"),
    ] {
        // A contradictory ID-only registration must stop even before a
        // follow-up version lookup, not just before the unrelated row.
        let calls = vec![
            first(),
            miss(":.dst:b", &b),
            post(":.dst:b/versions", &b, response),
        ];
        run(&rows, Some(".dst"), false, calls, Some(target)).await;
    }
    // In reverse, the versionless registration is the only evidence for 7.
    // A denied optional lookup must not discard that binding.
    for (writer, conflict) in [(&b, Some(":.dst:b@6")), (&a, None)] {
        let calls = vec![
            miss(":.dst:a", &a),
            post(":.dst:a/versions", &a, json!({"id":7})),
            Call {
                status: 403,
                ..post(
                    ":.dst:a",
                    &a,
                    json!({"error_code":40301,"message":"Access denied"}),
                )
            },
            post(":.dst:b", writer, found(":.dst:b", 6, 7, writer)),
        ];
        let imported = run(
            &[("a", &a), ("b", writer)],
            Some(".dst"),
            false,
            calls,
            conflict,
        )
        .await;
        if conflict.is_none() {
            assert_eq!(imported[0].status, "registered");
            assert_eq!((imported[0].id, imported[0].version), (Some(7), None));
            assert_eq!((imported[1].id, imported[1].version), (Some(7), Some(6)));
        }
    }
}

#[tokio::test]
async fn plan_guids_are_global_but_ids_are_local() {
    let a = avro(LEAF);
    for (subject, id, guid, text, conflict) in [
        (":.west:b", 7, OTHER_GUID, r#""int""#, None),
        (":.west:b", 8, SAME_GUID, r#""int""#, Some(":.west:b@6")),
        (":.west:b", 8, SAME_GUID, NORMAL_LEAF, None),
        (":.east:b", 7, SAME_GUID, NORMAL_LEAF, None),
        (":.east:b", 7, OTHER_GUID, LEAF, Some(":.east:b@6")),
    ] {
        let b = avro(text);
        let mut first = found(":.east:a", 5, 7, &a);
        first["guid"] = json!(GUID);
        let mut second = found(subject, 6, id, &b);
        second["guid"] = json!(guid);
        for dry_run in [true, false] {
            let calls = vec![
                post(":.east:a", &a, first.clone()),
                post(subject, &b, second.clone()),
            ];
            let imported = run(
                &[(":.east:a", &a), (subject, &b)],
                None,
                dry_run,
                calls,
                conflict,
            )
            .await;
            if conflict.is_none() {
                assert_eq!((imported[0].id, imported[1].id), (Some(7), Some(id)));
                assert_eq!(
                    (imported[0].version, imported[1].version),
                    (Some(5), Some(6))
                );
            }
        }
        // A provider can supply a GUID but no version or schema on registration.
        // Reject a conflict on that response, before attempting version recovery.
        let mut calls = vec![
            post(":.east:a", &a, first),
            miss(subject, &b),
            post(
                &format!("{subject}/versions"),
                &b,
                json!({"id":id,"guid":guid}),
            ),
        ];
        if conflict.is_none() {
            calls.push(post(subject, &b, second));
        }
        let imported = run(
            &[(":.east:a", &a), (subject, &b)],
            None,
            false,
            calls,
            conflict.map(|_| subject),
        )
        .await;
        if conflict.is_none() {
            assert_eq!(imported[1].status, "registered");
            assert_eq!((imported[1].id, imported[1].version), (Some(id), Some(6)));
        }
    }
}

#[tokio::test]
async fn plan_normalized_dependency_reads_bind_transitive_writers_before_and_after_posts() {
    // CP can return a namespace and short names instead of dotted names.
    // This forces a verification walk: root -> mid -> leaf. No dependency
    // is part of the backup, so no earlier subject/version pin can help.
    let root = json!({
        "schema": r#"{"type":"record","name":"shop.Root","fields":[{"name":"order","type":"shop.Mid"}]}"#,
        "references":refs("shop.Mid", ":.dst:mid", 4)
    });
    let normalized = json!({
        "schema": r#"{"type":"record","namespace":"shop","name":"Root","fields":[{"name":"order","type":"Mid"}]}"#,
        "references":refs("shop.Mid", "mid", 4)
    });
    let mid = json!({
        "schema": r#"{"type":"record","name":"shop.Mid","fields":[{"name":"address","type":"shop.Leaf"}]}"#,
        "references":refs("shop.Leaf", "leaf", 3)
    });
    let owner = ":.dst:b";
    let walk = |root_id, mid_reply, leaf_reply| {
        vec![
            post(owner, &root, found(owner, 5, root_id, &normalized)),
            get(":.dst:mid/versions/4", mid_reply),
            get(":.dst:leaf/versions/3", leaf_reply),
        ]
    };
    let middle = || found(":.dst:mid", 4, 9, &mid);
    let external = || found(":.dst:leaf", 3, 7, &avro(LEAF));
    // The leaf can be the first evidence against the root itself. A plan
    // check performed only before the dependency walk would miss this.
    run(
        &[(owner, &root)],
        None,
        true,
        walk(7, middle(), external()),
        Some(":.dst:b@5"),
    )
    .await;
    for (alias, id) in [
        (":.dst:a", 7),
        (":.dst:c", 7),
        (":.alpha:a", 8),
        (":.west:c", 8),
    ] {
        for (text, agrees) in [(NORMAL_LEAF, true), (r#""string""#, false)] {
            let writer = avro(text);
            let mut other = found(alias, 6, id, &writer);
            let mut leaf = external();
            if id != 7 {
                // No local ID collision; only the global GUID links the rows.
                leaf["guid"] = json!(GUID);
                other["guid"] = json!(SAME_GUID);
            }
            let mut calls = walk(10, middle(), leaf);
            let conflict = if alias < owner {
                calls.insert(0, post(alias, &writer, other));
                ":.dst:leaf@3".to_owned()
            } else {
                calls.push(post(alias, &writer, other));
                format!("{alias}@6")
            };
            run(
                &[(owner, &root), (alias, &writer)],
                None,
                false,
                calls,
                (!agrees).then_some(conflict.as_str()),
            )
            .await;
        }
    }
    // The GET of :.dst:mid used bare "leaf". Its GUID must carry that
    // reference's original context into a later comparison under .west.
    for (target, conflict) in [(":.dst:leaf", None), (":.west:leaf", Some(":.west:c@6"))] {
        let mut read = middle();
        read["guid"] = json!(GUID);
        let mut calls = walk(10, read, external());
        let mut writer = mid.clone();
        writer["references"] = refs("shop.Leaf", target, 3);
        let mut reply = found(":.west:c", 6, 8, &writer);
        reply["guid"] = json!(SAME_GUID);
        calls.push(post(":.west:c", &writer, reply));
        run(
            &[(owner, &root), (":.west:c", &writer)],
            None,
            false,
            calls,
            conflict,
        )
        .await;
    }
}

#[tokio::test]
async fn plan_protobuf_preflight_checks_an_external_id_before_posting_the_parent() {
    let proto = |tag| {
        json!({
            "schemaType":"PROTOBUF",
            "schema":format!(r#"syntax="proto3"; message Leaf {{ string city={tag}; }}"#)
        })
    };
    let a = proto(1);
    let parent = json!({
        "schemaType":"PROTOBUF",
        "schema":r#"syntax="proto3"; import "leaf.proto"; message Parent { Leaf address=1; }"#,
        "references":refs("leaf.proto", ":.dst:external", 3)
    });
    for tag in [1, 2] {
        let mut calls = vec![
            post(":.dst:a", &a, found(":.dst:a", 5, 7, &a)),
            get(
                ":.dst:external/versions/3",
                found(":.dst:external", 3, 7, &proto(tag)),
            ),
        ];
        if tag == 1 {
            calls.push(post(":.dst:b", &parent, found(":.dst:b", 6, 8, &parent)));
        }
        run(
            &[("a", &a), ("b", &parent)],
            Some(".dst"),
            false,
            calls,
            (tag != 1).then_some(":.dst:external@3"),
        )
        .await;
    }
}

#[tokio::test]
async fn warm_avro_aliases_resolve_imports_only_when_preflight_needs_to_compare_spellings() {
    use kaf_codec::{Subject, Version};

    let mut alias = writer(SchemaType::Avro, "shop.Mid", Some("shop.Leaf"));
    alias.references[0].subject = ":.dst:leaf".into();
    let mut parent = writer(SchemaType::Avro, "shop.Root", Some("shop.Mid"));
    parent.references[0].subject = "external".into();
    let normalized = r#"{"type":"record","name":"Mid","namespace":"shop",
        "fields":[{"name":"value","type":"shop.Leaf"}]}"#;
    let changed = normalized.replace("value", "other");
    for (subject, id) in [("alias", 7), (":.src:alias", 8)] {
        for (text, accepts) in [
            (alias.schema.as_str(), true),
            (normalized, true),
            (&changed, false),
        ] {
            let mut first = matching_post(subject, &alias, 7, false);
            let mut external = found("external", 1, id, &body(&alias));
            external["schema"] = json!(text);
            if id != 7 {
                // Only the GUID links these two writers.
                first.reply["guid"] = json!(GUID);
                external["guid"] = json!(SAME_GUID);
            }
            let mut calls = vec![first, get("external/versions/1", external)];
            if text != alias.schema {
                calls.push(get(
                    ":.dst:leaf/versions/1",
                    found(":.dst:leaf", 1, 9, &avro(LEAF)),
                ));
            }
            if accepts {
                calls.push(matching_post("root", &parent, 10, true));
            }
            let server = scripted(&calls, |_| {}).await;
            let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
            let mut plan = reg.writer_checks();
            plan.lookup(&Subject::parse(subject, None), &alias, false)
                .await
                .unwrap();
            // Warm only the external root, outside the plan. Its child is
            // still cold when the plan discovers the ID/GUID collision.
            reg.version(&Subject::new("external"), Version::Number(1), false)
                .await
                .unwrap();
            let result = plan.register(&Subject::new("root"), &parent, false).await;
            assert_requests(&server, &calls);
            if accepts {
                assert_eq!(result.unwrap().id, 10);
            } else {
                assert!(
                    matches!(result, Err(RegistryError::WriterConflict(ref name)) if name == "external@1"),
                    "{result:?}"
                );
            }
        }
    }
}

#[tokio::test]
async fn plan_protobuf_preflight_reopens_known_children_for_a_normalized_external_alias() {
    let leaf = json!({
        "schemaType":"PROTOBUF",
        "schema":r#"syntax="proto3"; message Leaf { string city=1; }"#,
    });
    let parent = |tag: &str, version| {
        json!({
            "schemaType":"PROTOBUF",
            "schema": format!(r#"syntax="proto3"; import "leaf.proto"; message Parent {{ Leaf address{tag}; }}"#),
            "references":refs("leaf.proto", ":.dst:leaf", version),
        })
    };
    let submitted = parent("=1", 1);
    let bound = parent("=1", 5);
    // Both rows depend on leaf@1. The alias is processed first, so preflight
    // knows its destination ID and the leaf's remapped version without a GET.
    for (external, id) in [(":.dst:external", 8), (":.west:external", 11)] {
        let root = |version| {
            json!({
                "schemaType":"PROTOBUF",
                "schema":r#"syntax="proto3"; import "leaf.proto"; import "parent.proto"; message Root { Leaf leaf=1; Parent parent=2; }"#,
                "references":[
                    {"name":"leaf.proto", "subject":":.dst:leaf", "version":version},
                    {"name":"parent.proto", "subject":external, "version":3}
                ]
            })
        };
        for (tag, agrees) in [("=1", true), (" = 1", true), (" = 2", false)] {
            let mut alias = found(":.dst:alias", 6, 8, &bound);
            let mut read = found(external, 3, id, &parent(tag, 5));
            if id != 8 {
                // A GUID, not a local ID, connects these two subjects.
                alias["guid"] = json!(GUID);
                read["guid"] = json!(SAME_GUID);
            }
            let first = found(":.dst:leaf", 5, 7, &leaf);
            let mut calls = vec![
                post(":.dst:leaf", &leaf, first.clone()),
                post(":.dst:alias", &bound, alias),
                get(&format!("{external}/versions/3"), read),
            ];
            if tag != "=1" {
                // The first pass can skip leaf. To compare changed spellings
                // it must reopen that subtree, reusing the external GET.
                calls.push(get(":.dst:leaf/versions/5", first));
            }
            if agrees {
                calls.push(post(
                    ":.dst:root",
                    &root(5),
                    found(":.dst:root", 7, 9, &root(5)),
                ));
            }
            let conflict = format!("{external}@3");
            run_rows(
                &[
                    (":.dst:leaf", &leaf),
                    (":.dst:alias", &submitted),
                    (":.dst:root", &root(1)),
                ],
                None,
                false,
                calls,
                (!agrees).then_some(conflict.as_str()),
            )
            .await;
        }
    }
}

#[tokio::test]
async fn plan_shared_reference_bindings_are_owner_relative() {
    let schema = |target, version| {
        json!({
            "schemaType":"JSON", "schema":r#"{"$ref":"urn:dep"}"#,
            "references":refs("urn:dep", target, version)
        })
    };
    let a = schema(":.east:dep", 3);
    for (subject, id, target, version, agrees) in [
        (":.east:b", 7, ":.east:dep", 3, true),
        (":.east:b", 7, ":.east:dep", 4, false),
        (":.west:b", 8, ":.east:dep", 3, true),
        (":.west:b", 8, ":.west:dep", 3, false),
    ] {
        let b = schema(target, version);
        let mut first = found(":.east:a", 5, 7, &schema("dep", 3));
        let mut second = found(subject, 6, id, &b);
        if id != 7 {
            first["guid"] = json!(GUID);
            second["guid"] = json!(SAME_GUID);
        }
        if target == ":.west:dep" {
            // Identical bare names in both replies still resolve to different contexts.
            second["references"] = refs("urn:dep", "dep", version);
        }
        let target = format!("{subject}@6");
        let calls = vec![post(":.east:a", &a, first), post(subject, &b, second)];
        run(
            &[(":.east:a", &a), (subject, &b)],
            None,
            true,
            calls,
            (!agrees).then_some(target.as_str()),
        )
        .await;
    }
}
