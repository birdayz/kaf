//! Import verifies normalized writers across the whole destination graph.

use std::collections::HashMap;
use std::error::Error;
use std::fs;

use kaf_codec::{RegistryClient, RegistryConfig, RegistryError};
use kaf_core::schema_transfer::{Imported, TransferError, import};
use kaf_testkit::registry::{Route, serve};
use serde_json::{Value, json};

const DEP: &str = r#"{"type":"record","name":"shop.Dep","fields":[{"name":"n","type":"int"}]}"#;
const ROOT: &str =
    r#"{"type":"record","name":"shop.Root","fields":[{"name":"to","type":"shop.Dep"}]}"#;
const NORMAL: &str =
    r#"{"type":"record","name":"Root","namespace":"shop","fields":[{"name":"to","type":"Dep"}]}"#;

fn binding(name: &str, subject: &str, version: i32) -> Value {
    json!({"name": name, "subject": subject, "version": version})
}

// Each destination subject has a single active pin, at version 5.
fn pin(subject: &str, id: i32, kind: &str, schema: &str, refs: Value) -> Value {
    json!({"subject": format!(":.dst:{subject}"), "version": 5, "id": id,
           "schemaType": kind, "schema": schema, "references": refs})
}

// Assert the entire HTTP sequence, including the absence of a dependent POST
// on failure. Keep the submitted documents for checking writer and pin rewrites.
async fn run(
    kind: &str,
    rows: &[(&str, i32, &str, Value)],
    calls: &[(&'static str, u16, Value)],
) -> (Result<Vec<Imported>, TransferError>, Vec<Value>) {
    let tmp = tempfile::tempdir().unwrap();
    for (i, (subject, version, text, refs)) in rows.iter().enumerate() {
        let dir = tmp.path().join(subject);
        fs::create_dir_all(&dir).unwrap();
        let row = json!({"subject": subject, "version": version, "id": 100 + i,
                         "schema_type": kind, "schema": text, "references": refs});
        fs::write(dir.join(format!("v{version}.json")), row.to_string()).unwrap();
    }
    let mut routes = HashMap::new();
    for &(call, status, ref response) in calls {
        let (method, path) = call.split_once(' ').unwrap();
        let route = routes.entry(call).or_insert_with(|| Route {
            method,
            path: path.into(),
            responses: Default::default(),
        });
        route
            .responses
            .push_back((status, response.to_string(), vec![]));
    }
    let server = serve(routes.into_values().collect()).await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let result = import(&reg, Some("dst"), tmp.path(), false).await;
    let requests = server.recorded.requests.lock().unwrap();
    assert_eq!(requests.len(), calls.len(), "{result:?}: {requests:?}");
    let mut posts = Vec::new();
    for (request, (call, _, _)) in requests.iter().zip(calls) {
        assert_eq!(request.split_once(" HTTP/").unwrap().0, *call, "{result:?}");
        let body = request.split_once("\r\n\r\n").unwrap().1;
        if call.starts_with("POST ") {
            let post: Value = serde_json::from_str(body).unwrap();
            // Avro is the default in Confluent's lookup and registration API.
            assert_eq!(post["schemaType"].as_str().unwrap_or("AVRO"), kind);
            posts.push(post);
        } else {
            assert!(body.is_empty());
        }
    }
    (result, posts)
}

fn cause(error: &TransferError) -> &RegistryError {
    let TransferError::Registry { source, .. } = error else {
        panic!("expected a registry error, got {error:?}");
    };
    source
}

fn conflict(error: TransferError, expected: &str) {
    assert!(
        matches!(cause(&error), RegistryError::WriterConflict(pin) if pin == expected),
        "{error:?}"
    );
}

#[tokio::test]
async fn two_matching_post_replies_still_have_to_agree_on_the_compiled_pin() {
    for (kind, first, normalized, changed, parent, name) in [
        (
            "AVRO",
            r#"{"type":"record","name":"shop.Dep","fields":[{"name":"cost","type":{"type":"bytes","logicalType":"decimal","precision":6,"scale":2}}]}"#,
            r#"{"type":"record","name":"Dep","namespace":"shop","fields":[{"name":"cost","type":{"type":"bytes","logicalType":"decimal","precision":6,"scale":2}}]}"#,
            r#"{"type":"record","name":"Dep","namespace":"shop","fields":[{"name":"cost","type":{"type":"bytes","logicalType":"decimal","precision":6,"scale":3}}]}"#,
            r#"{"type":"record","name":"Parent","fields":[{"name":"dep","type":"shop.Dep"}]}"#,
            "shop.Dep",
        ),
        (
            "PROTOBUF",
            r#"syntax="proto3"; message Dep { int32 n=1; }"#,
            r#"syntax = "proto3"; message Dep { int32 n = 1; }"#,
            r#"syntax = "proto3"; message Dep { int32 n = 2; }"#,
            r#"syntax="proto3"; import "dep.proto"; message Root { Dep to=1; }"#,
            "dep.proto",
        ),
    ] {
        for second in [normalized, changed] {
            let rows = [
                ("dep", 1, first, json!([])),
                ("dep", 2, second, json!([])),
                ("parent", 1, parent, json!([binding(name, "dep", 2)])),
            ];
            // Neither lookup contradicts its own request. Only the earlier
            // submission distinguishes normalization from a new scale/tag.
            let mut calls = vec![];
            for schema in [first, second] {
                calls.push((
                    "POST /subjects/:.dst:dep",
                    200,
                    pin("dep", 7, kind, schema, json!([])),
                ));
            }
            let remapped = json!([binding(name, ":.dst:dep", 5)]);
            if second == normalized {
                calls.push((
                    "POST /subjects/:.dst:parent",
                    200,
                    pin("parent", 8, kind, parent, remapped.clone()),
                ));
            }
            let (result, posts) = run(kind, &rows, &calls).await;
            assert_eq!(posts[0]["schema"], first);
            assert_eq!(posts[1]["schema"], second);
            if second == normalized {
                let imported = result.unwrap();
                assert!(
                    imported[..2]
                        .iter()
                        .all(|v| v.id == Some(7) && v.version == Some(5))
                );
                assert_eq!(posts[2]["references"], remapped);
            } else {
                conflict(result.unwrap_err(), ":.dst:dep@5");
            }
        }
    }
}

#[tokio::test]
async fn normalization_get_binds_an_external_version_before_a_later_post() {
    // branch runs before dep@1. Its external dep@5 is the very version the
    // later lookup assigns to dep@1, not a row from the backup.
    let refs = json!([binding("shop.Dep", "dep", 5)]);
    let rows = [
        ("branch", 1, ROOT, refs.clone()),
        ("dep", 1, DEP, json!([])),
    ];
    for (id, schema) in [
        (7, DEP),
        (8, DEP),
        (
            7,
            r#"{"type":"record","name":"shop.Dep","fields":[{"name":"n","type":"long"}]}"#,
        ),
    ] {
        let calls = [
            (
                "POST /subjects/:.dst:branch",
                200,
                pin("branch", 9, "AVRO", NORMAL, refs.clone()),
            ),
            (
                "GET /subjects/:.dst:dep/versions/5",
                200,
                pin("dep", 7, "AVRO", schema, json!([])),
            ),
            (
                "POST /subjects/:.dst:dep",
                200,
                pin("dep", id, "AVRO", DEP, json!([])),
            ),
        ];
        let (result, posts) = run("AVRO", &rows, &calls).await;
        assert_eq!(
            posts[0]["references"],
            json!([binding("shop.Dep", ":.dst:dep", 5)])
        );
        assert_eq!(posts[1]["schema"], DEP);
        if id == 7 && schema == DEP {
            assert_eq!(result.unwrap()[1].version, Some(5));
        } else {
            conflict(result.unwrap_err(), ":.dst:dep@5");
        }
    }
}

#[tokio::test]
async fn a_normalized_root_cannot_be_its_own_acyclic_dependency() {
    let refs = json!([binding("shop.Dep", "branch", 5)]);
    let rows = [("branch", 1, ROOT, refs.clone())];
    let calls = [
        (
            "POST /subjects/:.dst:branch",
            200,
            pin("branch", 7, "AVRO", NORMAL, refs),
        ),
        // Same pin and ID, but the GET supplies a different, compilable leaf.
        (
            "GET /subjects/:.dst:branch/versions/5",
            200,
            pin("branch", 7, "AVRO", DEP, json!([])),
        ),
    ];
    let (result, _) = run("AVRO", &rows, &calls).await;
    conflict(result.unwrap_err(), ":.dst:branch@5");
}

#[tokio::test]
async fn normalized_avro_dependency_cannot_borrow_a_sibling_type() {
    let leaf = r#"{"type":"record","name":"shop.Leaf","fields":[{"name":"n","type":"int"}]}"#;
    let dep = r#"{"type":"record","name":"shop.Dep","fields":[{"name":"a","type":"shop.Leaf"}]}"#;
    let dep_normal = r#"{"type":"record","name":"Dep","namespace":"shop","fields":[{"name":"a","type":"Leaf"}]}"#;
    let parent = r#"{"type":"record","name":"shop.Parent","fields":[{"name":"a","type":"shop.Leaf"},{"name":"b","type":"shop.Dep"}]}"#;
    let parent_normal = r#"{"type":"record","name":"Parent","namespace":"shop","fields":[{"name":"a","type":"Leaf"},{"name":"b","type":"Dep"}]}"#;
    let leaf_ref = binding("shop.Leaf", "leaf", 5);
    for bound in [false, true] {
        let dep_refs = if bound { json!([leaf_ref]) } else { json!([]) };
        let rows = [
            ("dep", 1, dep, dep_refs.clone()),
            (
                "parent",
                1,
                parent,
                json!([leaf_ref, binding("shop.Dep", "dep", 1)]),
            ),
        ];
        let calls = [
            (
                "POST /subjects/:.dst:dep",
                200,
                pin("dep", 7, "AVRO", dep, dep_refs.clone()),
            ),
            (
                "POST /subjects/:.dst:parent",
                200,
                pin(
                    "parent",
                    8,
                    "AVRO",
                    parent_normal,
                    json!([leaf_ref, binding("shop.Dep", "dep", 5)]),
                ),
            ),
            (
                "GET /subjects/:.dst:leaf/versions/5",
                200,
                pin("leaf", 9, "AVRO", leaf, json!([])),
            ),
            (
                "GET /subjects/:.dst:dep/versions/5",
                200,
                pin("dep", 7, "AVRO", dep_normal, dep_refs),
            ),
        ];
        let (result, _) = run("AVRO", &rows, &calls).await;
        if bound {
            assert_eq!(result.unwrap()[1].status, "exists");
        } else {
            let error = result.unwrap_err();
            assert!(
                matches!(cause(&error), RegistryError::WriterCompilation(pin) if pin == ":.dst:dep@5"),
                "{error:?}"
            );
        }
    }
}

#[tokio::test]
async fn writer_reference_cycle_redacts_the_provider_subject_through_the_source_chain() {
    const PRIVATE: &str = "private-cycle-subject";
    let refs = json!([binding("shop.Dep", "dep", 5)]);
    let rows = [("root", 1, ROOT, refs.clone())];
    // Only the provider knows this name. The backup points to ordinary dep@5.
    let cycle = json!([binding("shop.Loop", PRIVATE, 5)]);
    let dep = r#"{"type":"record","name":"shop.Dep","fields":[{"name":"a","type":"shop.Loop"}]}"#;
    let loop_schema = r#"{"type":"record","name":"shop.Loop","fields":[{"name":"next","type":["null","shop.Loop"]}]}"#;
    let calls = [
        (
            "POST /subjects/:.dst:root",
            200,
            pin("root", 9, "AVRO", NORMAL, refs),
        ),
        (
            "GET /subjects/:.dst:dep/versions/5",
            200,
            pin("dep", 7, "AVRO", dep, cycle.clone()),
        ),
        (
            "GET /subjects/:.dst:private-cycle-subject/versions/5",
            200,
            pin(PRIVATE, 8, "AVRO", loop_schema, cycle),
        ),
    ];
    let error = run("AVRO", &rows, &calls).await.0.unwrap_err();
    let RegistryError::WriterReference(source) = cause(&error) else {
        panic!("{error:?}");
    };
    assert!(matches!(source.as_ref(), RegistryError::ReferenceDepth(_)));
    let mut cause: Option<&dyn Error> = Some(&error);
    let mut depth = 0;
    while let Some(e) = cause {
        assert!(!e.to_string().contains(PRIVATE));
        assert!(!format!("{e:?}").contains(PRIVATE));
        cause = e.source();
        depth += 1;
    }
    assert_eq!(depth, 3);
}

#[tokio::test]
async fn standalone_id_only_registration_cannot_ignore_failed_writer_verification() {
    let refs = json!([binding("shop.Dep", "dep", 5)]);
    let rows = [("root", 1, ROOT, refs.clone())];
    let changed = ROOT.replace("to", "dest");
    let redirected = json!([binding("shop.Dep", ":.::.private-ctx:private-dep", 5)]);
    for (recovered, bindings) in [
        (changed.as_str(), &refs),
        (NORMAL, &refs),
        ("not-json", &refs),
        (ROOT, &redirected),
    ] {
        let mut calls = vec![
            (
                "POST /subjects/:.dst:root",
                404,
                json!({"error_code":40401}),
            ),
            ("POST /subjects/:.dst:root/versions", 200, json!({"id":9})),
            (
                "POST /subjects/:.dst:root",
                200,
                pin("root", 9, "AVRO", recovered, bindings.clone()),
            ),
        ];
        // Invalid text or a redirected binding fails before dependency resolution.
        let dep = "GET /subjects/:.dst:dep/versions/5";
        match recovered {
            "not-json" | ROOT => {}
            NORMAL => calls.push((dep, 404, json!({"error_code":40401}))),
            _ => calls.push((dep, 200, pin("dep", 7, "AVRO", DEP, json!([])))),
        }
        let (result, posts) = run("AVRO", &rows, &calls).await;
        assert_eq!(posts[0]["schema"], ROOT);
        assert_eq!(
            posts[0]["references"],
            json!([binding("shop.Dep", ":.dst:dep", 5)])
        );
        assert_eq!(posts[0], posts[1]);
        assert_eq!(posts[1], posts[2]);
        let error = result.unwrap_err();
        match recovered {
            ROOT => {
                assert!(matches!(cause(&error), RegistryError::WriterConflict(_)));
                assert!(error.to_string().contains(":.dst:root@5"));
                assert!(!format!("{error} {error:?}").contains("private-"));
            }
            "not-json" => assert!(
                matches!(cause(&error), RegistryError::WriterCompilation(pin) if pin == ":.dst:root@5"),
                "{error:?}"
            ),
            NORMAL => assert!(
                matches!(cause(&error), RegistryError::WriterReference(source) if source.is_subject_not_found()),
                "{error:?}"
            ),
            _ => conflict(error, ":.dst:root@5"),
        }
    }
}
