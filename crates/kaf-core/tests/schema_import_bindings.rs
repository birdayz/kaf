//! Different destination subjects and versions can still claim the same
//! context-local ID or global GUID. Exercise the whole import, not just pins.

use std::collections::HashMap;
use std::fs;

use kaf_codec::{RegistryClient, RegistryConfig, RegistryError};
use kaf_core::schema_transfer::{Imported, TransferError, import};
use kaf_testkit::registry::{Route, serve};
use serde_json::{Value, json};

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

// Always append an independent row ordered after the disputed pair. Only a
// successful import may reach its POST. Check every request, including the
// exact writer and remapped bindings submitted on lookup and registration.
async fn run(
    rows: &[(&str, &Value)],
    context: Option<&str>,
    dry_run: bool,
    mut calls: Vec<Call>,
    conflict: Option<&str>,
) -> Vec<Imported> {
    let tmp = tempfile::tempdir().unwrap();
    let last = avro(r#""boolean""#);
    for (i, (name, body)) in rows.iter().copied().chain([("z", &last)]).enumerate() {
        let row = json!({
            "subject":name, "version":1, "id":100+i, "schema":body["schema"],
            "schema_type":body["schemaType"].as_str().unwrap_or("AVRO"),
            "references":body.get("references").cloned().unwrap_or_else(|| json!([]))
        });
        let dir = tmp.path().join(i.to_string());
        fs::create_dir(&dir).unwrap();
        fs::write(dir.join("v1.json"), row.to_string()).unwrap();
    }
    if conflict.is_none() {
        let subject = context.map_or_else(|| "z".into(), |ctx| format!(":{ctx}:z"));
        calls.push(post(&subject, &last, found(&subject, 1, 42, &last)));
    }
    let mut routes = HashMap::new();
    for call in &calls {
        let route = routes
            .entry((call.method, &call.path))
            .or_insert_with(|| Route {
                method: call.method,
                path: call.path.clone(),
                responses: Default::default(),
            });
        route
            .responses
            .push_back((call.status, call.reply.to_string(), vec![]));
    }
    let server = serve(routes.into_values().collect()).await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let result = import(&reg, context, tmp.path(), dry_run).await;
    let requests = server.recorded.requests.lock().unwrap();
    assert_eq!(requests.len(), calls.len(), "{result:?}: {requests:?}");
    for (request, call) in requests.iter().zip(calls) {
        let (head, body) = request.split_once("\r\n\r\n").unwrap();
        assert_eq!(
            head.split_once(" HTTP/").unwrap().0,
            format!("{} {}", call.method, call.path)
        );
        if let Some(expected) = call.body {
            assert_eq!(
                serde_json::from_str::<Value>(body).unwrap(),
                expected,
                "{}",
                call.path
            );
        } else {
            assert!(body.is_empty());
        }
    }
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
    assert_eq!(imported.len(), rows.len() + 1);
    assert_eq!(imported.last().unwrap().id, Some(42));
    imported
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
