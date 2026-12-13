//! Race the destination POST itself, not a later encoder's ID check.
use super::*;
use kaf_codec::registry::{NewSchema, Reference};
use kaf_codec::{SchemaType, Subject, Version};

#[path = "../../../kaf-codec/tests/common/response_gate.rs"]
mod response_gate;
use response_gate::response_gate;

const A: &str = ":.dst:a";
const B: &str = ":.dst:b";
const P: &str = ":.dst:p";
const INT: &str = r#""int""#;
const STRING: &str = r#""string""#;

fn delete(target: &str, reply: Value) -> Call {
    Call {
        method: "DELETE",
        ..get(target, reply)
    }
}

fn replacement(subject: &str, writer: &Value) -> [Call; 3] {
    [
        delete(subject, json!([1])),
        delete(&format!("{subject}?permanent=true"), json!([1])),
        post(
            &format!("{subject}/versions"),
            writer,
            found(subject, 1, 21, writer),
        ),
    ]
}

async fn recreate(reg: &RegistryClient, name: &str, schema: &NewSchema) {
    let subject = Subject::parse(name, None);
    for permanent in [false, true] {
        assert_eq!(reg.delete_subject(&subject, permanent).await.unwrap(), [1]);
    }
    let registered = reg.register(&subject, schema, false).await.unwrap();
    assert_eq!((registered.version, registered.id), (Some(1), 21));
}

fn stale_child(error: &RegistryError) {
    assert!(
        matches!(error, RegistryError::WriterReference(inner)
        if matches!(inner.as_ref(), RegistryError::InvalidResponse { url, message }
            if url.ends_with("/subjects/:.dst:a/versions/1") && message.contains("conflicting writers"))),
        "expected stale {A}@1, got {error:?}"
    );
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

#[tokio::test]
async fn preflight_checks_only_the_parents_direct_and_transitive_publications() {
    for kind in [SchemaType::Avro, SchemaType::Json, SchemaType::Protobuf] {
        let a = writer(kind, "a", None);
        let new = writer(kind, "replacement", None);
        for (middle, depends_on, replaced) in [
            (None, "a", A),        // P -> A
            (Some(false), "a", A), // P -> A after unrelated B
            (Some(true), "b", A),  // P -> B -> A
            (Some(false), "a", B), // unrelated B deleted: A remains usable
        ] {
            let b = middle.map(|linked| writer(kind, "b", linked.then_some("a")));
            let p = writer(kind, "p", Some(depends_on));
            for register in [false, true] {
                let mut calls = vec![matching_post(A, &a, 7, true)];
                if let Some(b) = &b {
                    calls.push(matching_post(B, b, 8, true));
                }
                calls.extend(replacement(replaced, &body(&new)));
                if replaced == B {
                    calls.push(matching_post(P, &p, 9, register));
                }
                let server = scripted(&calls, |_| {}).await;
                let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
                let mut plan = reg.writer_checks();
                let first = Subject::parse(A, None);
                let second = Subject::parse(B, None);
                plan.require_portable(&first);
                plan.require_portable(&second);
                plan.register(&first, &a, false).await.unwrap();
                if let Some(b) = &b {
                    plan.register(&second, b, false).await.unwrap();
                }
                recreate(&reg, replaced, &new).await;
                let parent = Subject::parse(P, None);
                let result = if register {
                    plan.register(&parent, &p, false).await.map(|r| r.id)
                } else {
                    plan.lookup(&parent, &p, false).await.map(|r| r.id)
                };
                assert_requests(&server, &calls);
                if replaced == A {
                    stale_child(&result.unwrap_err());
                } else {
                    assert_eq!(result.unwrap(), 9);
                }
            }
        }
    }
}

#[tokio::test]
async fn reusing_a_detached_destination_requires_a_fresh_plan_even_for_the_same_writer() {
    let a = NewSchema::new(SchemaType::Avro, INT);
    let b = NewSchema::new(SchemaType::Avro, STRING);
    for register in [false, true] {
        let calls = [
            matching_post(A, &a, 7, true),
            matching_post(B, &b, 8, true),
            delete(A, json!([1])),
            delete(":.dst:a?permanent=true", json!([1])),
            matching_post(A, &a, 7, register),
            matching_post(A, &a, 7, false),
        ];
        let server = scripted(&calls, |_| {}).await;
        let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
        let mut plan = reg.writer_checks();
        let first = Subject::parse(A, None);
        plan.register(&first, &a, false).await.unwrap();
        plan.register(&Subject::parse(B, None), &b, false)
            .await
            .unwrap();
        for permanent in [false, true] {
            reg.delete_subject(&first, permanent).await.unwrap();
        }
        // No references to preflight. The reply itself reuses the old pin.
        let err = if register {
            plan.register(&first, &a, false).await.unwrap_err()
        } else {
            plan.lookup(&first, &a, false).await.unwrap_err()
        };
        stale_child(&err);
        let fresh = reg.lookup(&first, &a, false).await.unwrap();
        assert_eq!((fresh.version, fresh.id), (1, 7));
        assert_requests(&server, &calls);
    }
}

enum Change {
    DeleteSubject,
    DeleteVersion,
    DisputeVersion,
    ReplaceChild,
    OtherContext,
}

// Hold the final scripted POST while another operation on the same client
// changes its own publication or a dependency. No follow-up POST is allowed.
async fn gated_import(
    rows: &[(&str, &Value)],
    mut calls: Vec<Call>,
    change: Change,
) -> Result<Vec<Imported>, TransferError> {
    let tmp = backup(rows);
    if matches!(change, Change::DisputeVersion) {
        calls.insert(0, get(":.dst:a/versions/1", found(A, 1, 7, &avro(INT))));
    }
    let pending = calls.len() - 1;
    assert_eq!(calls[pending].method, "POST");
    match change {
        Change::DeleteSubject => calls.push(delete(A, json!([1]))),
        Change::DeleteVersion => calls.push(delete(":.dst:a/versions/1", json!(1))),
        Change::DisputeVersion => calls.push(get(
            ":.dst:a/versions/latest",
            found(A, 1, 7, &avro(STRING)),
        )),
        Change::ReplaceChild => calls.extend(replacement(A, &avro(STRING))),
        Change::OtherContext => calls.push(delete(":.other:a", json!([1]))),
    }
    let (gate, hold) = response_gate();
    let server = scripted(&calls, move |index| {
        if index == pending {
            hold();
        }
    })
    .await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let a = Subject::parse(A, None);
    if matches!(change, Change::DisputeVersion) {
        let warm = reg.version(&a, Version::Number(1), false).await.unwrap();
        assert_eq!(warm.schema, INT);
    }
    let (result, ()) = tokio::join!(import(&reg, Some(".dst"), tmp.path(), false), async {
        gate.started().await;
        match change {
            Change::DeleteSubject => assert_eq!(reg.delete_subject(&a, false).await.unwrap(), [1]),
            Change::DeleteVersion => assert_eq!(
                reg.delete_version(&a, Version::Number(1), false)
                    .await
                    .unwrap(),
                1
            ),
            Change::DisputeVersion => {
                // No replacement slot is installed. Comparing the reply to
                // today's (empty) cache would let the old POST repopulate it.
                let err = reg.version(&a, Version::Latest, false).await.unwrap_err();
                assert!(
                    matches!(err, RegistryError::InvalidResponse { ref message, .. }
                    if message.contains("conflicting writers")),
                    "{err:?}"
                );
            }
            Change::ReplaceChild => {
                recreate(&reg, A, &NewSchema::new(SchemaType::Avro, STRING)).await
            }
            Change::OtherContext => {
                let other = Subject::parse(":.other:a", None);
                assert_eq!(reg.delete_subject(&other, false).await.unwrap(), [1]);
            }
        }
        gate.release();
    });
    assert_requests(&server, &calls);
    result
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn final_post_cannot_report_a_detached_or_disputed_destination() {
    let a = avro(INT);
    let rows = [("a", &a)];
    for register in [false, true] {
        let calls = || {
            if register {
                vec![
                    miss(A, &a),
                    post(":.dst:a/versions", &a, json!({"id":7,"version":1})),
                ]
            } else {
                vec![post(A, &a, found(A, 1, 7, &a))]
            }
        };
        for (change, pin) in [
            (Change::DeleteSubject, A),
            (Change::DeleteVersion, ":.dst:a@1"),
            (Change::DisputeVersion, ":.dst:a@1"),
        ] {
            let err = gated_import(&rows, calls(), change).await.unwrap_err();
            assert!(
                matches!(&err, TransferError::Registry {
                source: RegistryError::WriterConflict(target), ..
            } if target == pin),
                "expected conflict at {pin}, got {err:?}"
            );
        }
        let imported = gated_import(&rows, calls(), Change::OtherContext)
            .await
            .unwrap();
        assert_eq!(
            imported[0].status,
            if register { "registered" } else { "exists" }
        );
        assert_eq!((imported[0].id, imported[0].version), (Some(7), Some(1)));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn parent_posts_recheck_the_first_of_two_remapped_children_even_on_lookup_miss() {
    let a = avro(LEAF);
    let b = avro(r#"{"type":"record","name":"shop.B","fields":[]}"#);
    let parent = |first, second, version| {
        json!({
            "schema":r#"{"type":"record","name":"shop.Parent","fields":[{"name":"a","type":"shop.Leaf"},{"name":"b","type":"shop.B"}]}"#,
            "references":[
                {"name":"shop.Leaf", "subject":first, "version":1},
                {"name":"shop.B", "subject":second, "version":version}
            ]
        })
    };
    let source = parent("a", "b", 1);
    let rows = [("a", &a), ("b", &b), ("p", &source)];
    let p = parent(A, B, 6);
    for last in [
        vec![miss(P, &p)],
        vec![post(P, &p, found(P, 7, 9, &p))],
        vec![
            miss(P, &p),
            post(":.dst:p/versions", &p, json!({"id":9,"version":7})),
        ],
    ] {
        let mut calls = vec![
            post(A, &a, found(A, 1, 7, &a)),
            post(B, &b, found(B, 6, 8, &b)),
        ];
        calls.extend(last);
        let err = gated_import(&rows, calls, Change::ReplaceChild)
            .await
            .unwrap_err();
        let TransferError::Registry { source, .. } = err else {
            panic!("{err:?}")
        };
        stale_child(&source);
    }
}
