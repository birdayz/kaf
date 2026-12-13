//! Race the destination POST itself, not a later encoder's ID check.
use super::*;
use kaf_codec::{Subject, Version};

use kaf_testkit::registry::{ResponseGate, response_gate};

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

fn stale_child(error: &RegistryError, subject: &str) {
    assert!(
        matches!(error, RegistryError::WriterReference(inner)
        if matches!(inner.as_ref(), RegistryError::InvalidResponse { url, message }
            if url.ends_with(&format!("/subjects/{subject}/versions/1")) && message.contains("conflicting writers"))),
        "expected stale {subject}@1, got {error:?}"
    );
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
                    stale_child(&result.unwrap_err(), A);
                } else {
                    assert_eq!(result.unwrap(), 9);
                }
            }
        }
    }
}

#[tokio::test]
async fn normalized_gets_pin_a_bare_grandchild_in_the_middle_owners_context() {
    let east = ":.east:a";
    let middle = ":.east:b";
    let seed = ":.east:seed";
    let west = ":.west:p";
    let a = writer(SchemaType::Avro, "shop.a", None);
    let mut b = writer(SchemaType::Avro, "shop.b", Some("shop.a"));
    b.references[0].subject = "a".into();
    let mut submitted = writer(SchemaType::Avro, "shop.Seed", Some("shop.b"));
    submitted.references[0].subject = "b".into();
    let mut normalized = body(&submitted);
    normalized["schema"] = json!(
        r#"{"type":"record","namespace":"shop","name":"Seed","fields":[{"name":"value","type":"b"}]}"#
    );
    let mut parent = writer(SchemaType::Avro, "shop.Parent", Some("shop.b"));
    parent.references[0].subject = middle.into();
    let new = NewSchema::new(SchemaType::Avro, STRING);
    for replaced in [east, ":.west:a"] {
        // Only normalization of the earlier lookup can teach this plan
        // either binding. The later parent has no changed spelling to walk.
        let mut calls = vec![
            post(seed, &body(&submitted), found(seed, 1, 9, &normalized)),
            get(":.east:b/versions/1", found(middle, 1, 8, &body(&b))),
            get(":.east:a/versions/1", found(east, 1, 7, &body(&a))),
        ];
        calls.extend(replacement(replaced, &body(&new)));
        if replaced != east {
            calls.push(matching_post(west, &parent, 10, true));
        }
        let server = scripted(&calls, |_| {}).await;
        let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
        let mut plan = reg.writer_checks();
        plan.lookup(&Subject::parse(seed, None), &submitted, false)
            .await
            .unwrap();
        recreate(&reg, replaced, &new).await;
        let result = plan
            .register(&Subject::parse(west, None), &parent, false)
            .await;
        assert_requests(&server, &calls);
        if replaced == east {
            stale_child(&result.unwrap_err(), east);
        } else {
            assert_eq!(result.unwrap().id, 10);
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
        stale_child(&err, A);
        let fresh = reg.lookup(&first, &a, false).await.unwrap();
        assert_eq!((fresh.version, fresh.id), (1, 7));
        assert_requests(&server, &calls);
    }
}

async fn gated_server(calls: &[Call], pending: usize) -> (Mock, ResponseGate) {
    let (gate, hold) = response_gate();
    let server = scripted(calls, move |index| {
        if index == pending {
            hold();
        }
    })
    .await;
    (server, gate)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn protobuf_destination_must_still_be_attached_after_the_external_get() {
    let root = Subject::parse(P, None);
    let parent = writer(SchemaType::Protobuf, "p", Some("a"));
    let leaf = writer(SchemaType::Protobuf, "a", None);
    for register in [false, true] {
        for deleted in [P, ":.other:p"] {
            let mut calls = vec![
                get(":.dst:a/versions/1", found(A, 1, 7, &body(&leaf))),
                delete(deleted, json!([1])),
            ];
            if deleted != P {
                calls.push(matching_post(P, &parent, 8, register));
            }
            // Pause the preflight GET, before either root POST can begin.
            let (server, gate) = gated_server(&calls, 0).await;
            let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
            let (result, ()) = tokio::join!(
                async {
                    if register {
                        reg.register(&root, &parent, false).await.map(|r| r.id)
                    } else {
                        reg.lookup(&root, &parent, false).await.map(|r| r.id)
                    }
                },
                async {
                    gate.started().await;
                    let other = Subject::parse(deleted, None);
                    assert_eq!(reg.delete_subject(&other, false).await.unwrap(), [1]);
                    gate.release();
                }
            );
            assert_requests(&server, &calls);
            if deleted == P {
                assert!(
                    matches!(&result, Err(RegistryError::WriterConflict(pin)) if pin == P),
                    "{result:?}"
                );
            } else {
                assert_eq!(result.unwrap(), 8);
            }
        }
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
    let (server, gate) = gated_server(&calls, pending).await;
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
async fn id_only_registration_and_recovery_cannot_hide_a_concurrent_destination_deletion() {
    let a = avro(INT);
    let rows = [("a", &a)];
    let registration = || vec![miss(A, &a), post(":.dst:a/versions", &a, json!({"id":7}))];
    let recovery = || {
        let mut calls = registration();
        calls.push(miss(A, &a));
        calls
    };
    for (calls, expected) in [
        (registration(), "cannot register a@1 as :.dst:a"),
        (recovery(), "cannot verify registered writer for :.dst:a"),
    ] {
        // If the deletion happened during the registration itself, not even
        // the optional lookup may use the detached owner.
        let err = gated_import(&rows, calls, Change::DeleteVersion)
            .await
            .unwrap_err();
        assert!(
            matches!(&err, TransferError::Registry {
            action, source: RegistryError::WriterConflict(pin)
        } if action == expected && pin == A),
            "{err:?}"
        );
    }
    let imported = gated_import(&rows, recovery(), Change::OtherContext)
        .await
        .unwrap();
    assert_eq!(imported[0].status, "registered");
    assert_eq!((imported[0].id, imported[0].version), (Some(7), None));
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
    let children = || {
        vec![
            post(A, &a, found(A, 1, 7, &a)),
            post(B, &b, found(B, 6, 8, &b)),
        ]
    };
    let recovery = || {
        vec![
            miss(P, &p),
            post(":.dst:p/versions", &p, json!({"id":9})),
            miss(P, &p),
        ]
    };
    let busy = |target, status| Call {
        status,
        ..post(target, &p, json!({"message":"busy"}))
    };
    let lookup = "cannot look up p@1 as :.dst:p";
    for (last, expected) in [
        (vec![miss(P, &p)], lookup),
        (vec![post(P, &p, found(P, 7, 9, &p))], lookup),
        (
            vec![
                miss(P, &p),
                post(":.dst:p/versions", &p, json!({"id":9,"version":7})),
            ],
            "cannot register p@1 as :.dst:p",
        ),
        (recovery(), "cannot verify registered writer for :.dst:p"),
        // Retryable responses: assert_requests in gated_import must see no
        // *second* POST with a binding to the recreated child at version 1.
        (vec![busy(P, 503)], lookup),
        (
            vec![miss(P, &p), busy(":.dst:p/versions", 429)],
            "cannot register p@1 as :.dst:p",
        ),
        (
            vec![
                miss(P, &p),
                post(":.dst:p/versions", &p, json!({"id":9})),
                busy(P, 429),
            ],
            "cannot verify registered writer for :.dst:p",
        ),
    ] {
        let mut calls = children();
        calls.extend(last);
        let err = gated_import(&rows, calls, Change::ReplaceChild)
            .await
            .unwrap_err();
        let TransferError::Registry { action, source } = err else {
            panic!("{err:?}")
        };
        // A later registration preflight can report the same stale pin
        // without any extra requests. The lookup must fail on its own.
        assert_eq!(action, expected);
        stale_child(&source, A);
    }
    // Without a detached pin, optional recovery may legitimately miss.
    let mut calls = children();
    calls.extend(recovery());
    let imported = gated_import(&rows, calls, Change::OtherContext)
        .await
        .unwrap();
    assert_eq!(imported[2].status, "registered");
    assert_eq!((imported[2].id, imported[2].version), (Some(9), None));

    // A rate-limited registration with valid pins must still retry.
    let mut calls = children();
    calls.extend([
        miss(P, &p),
        busy(":.dst:p/versions", 429),
        post(":.dst:p/versions", &p, json!({"id":9,"version":7})),
    ]);
    let tmp = backup(&rows);
    let server = scripted(&calls, |_| {}).await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let imported = import(&reg, Some(".dst"), tmp.path(), false).await.unwrap();
    assert_requests(&server, &calls);
    assert_eq!((imported[2].id, imported[2].version), (Some(9), Some(7)));
}

// ---- An external dependency deleted while a rate-limited POST is held ----

const DEP: &str = ":.dst:dep";
const GRAND: &str = ":.dst:grand";

#[derive(Clone, Copy, Debug)]
enum Op {
    Subject(&'static str),
    Version(&'static str, i32),
}

// What the same client learns about the cold dependency while the POST is held.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Learn {
    Nothing,
    /// A GET of dep@1, which reveals its child.
    Read,
    /// A POST registering dep@1 with its child.
    Registered,
    /// A GET of dep@1 whose format differs from the parent's.
    OtherFormat,
    /// A GET of another version of dep, which the parent does not use.
    OtherVersion,
    /// A GET of an unrelated subject.
    OtherSubject,
}

// Import one Avro or JSON row whose reference is not part of the backup. Its
// first POST answers 429, held until the same client has learned `learn` and
// run `op`. Without a detached dependency the retry succeeds; with one,
// nothing is sent again.
async fn held_retry(
    kind: SchemaType,
    register: bool,
    warm: Option<bool>,
    learn: Learn,
    op: Op,
) -> Result<Vec<Imported>, TransferError> {
    // The one place that decides whether dep has a child: it builds the graph
    // below and derives which deletions the retry must notice.
    let has_grandchild = warm == Some(true) || matches!(learn, Learn::Read | Learn::Registered);
    let leaf = writer(kind, "grand", None);
    let mut dep = writer(kind, "dep", has_grandchild.then_some("grand"));
    for r in &mut dep.references {
        r.subject = GRAND.into();
    }
    let mut parent = writer(kind, "p", Some("dep"));
    parent.references[0].subject = DEP.into();
    let parent = body(&parent);
    let busy = |target: &str| Call {
        status: 429,
        ..post(target, &parent, json!({"message":"busy"}))
    };
    let mut calls = Vec::new();
    if warm.is_some() {
        // The client has read the dependency (and its child) before.
        calls.push(get(
            &format!("{DEP}/versions/1"),
            found(DEP, 1, 5, &body(&dep)),
        ));
        if warm == Some(true) {
            calls.push(get(
                &format!("{GRAND}/versions/1"),
                found(GRAND, 1, 4, &body(&leaf)),
            ));
        }
    }
    if register {
        calls.push(miss(P, &parent));
        calls.push(busy(&format!("{P}/versions")));
    } else {
        calls.push(busy(P));
    }
    let pending = calls.len() - 1;
    let other = writer(SchemaType::Protobuf, "dep", None);
    let other_text = writer(kind, "dep", None);
    match learn {
        Learn::Nothing => {}
        Learn::Read => calls.push(get(
            &format!("{DEP}/versions/1"),
            found(DEP, 1, 5, &body(&dep)),
        )),
        Learn::Registered => calls.push(post(
            &format!("{DEP}/versions"),
            &body(&dep),
            json!({"id":5,"version":1}),
        )),
        Learn::OtherFormat => calls.push(get(
            &format!("{DEP}/versions/1"),
            found(DEP, 1, 5, &body(&other)),
        )),
        Learn::OtherVersion => calls.push(get(
            &format!("{DEP}/versions/2"),
            found(DEP, 2, 6, &body(&other_text)),
        )),
        Learn::OtherSubject => calls.push(get(
            ":.dst:other/versions/1",
            found(":.dst:other", 1, 7, &body(&other_text)),
        )),
    }
    // The first read or registration of dep@1 while the POST is held expands
    // a graph the pending attempt never checked: refused whatever happens next.
    let detached = matches!(learn, Learn::Read | Learn::Registered | Learn::OtherFormat)
        || match op {
            Op::Subject(s) => s == DEP || (s == GRAND && has_grandchild),
            Op::Version(s, n) => n == 1 && (s == DEP || (s == GRAND && has_grandchild)),
        };
    calls.push(match op {
        Op::Subject(s) => delete(s, json!([1])),
        Op::Version(s, n) => delete(&format!("{s}/versions/{n}"), json!(n)),
    });
    if !detached {
        calls.push(if register {
            post(
                &format!("{P}/versions"),
                &parent,
                json!({"id":9,"version":1}),
            )
        } else {
            post(P, &parent, found(P, 1, 9, &parent))
        });
    }
    let (server, gate) = gated_server(&calls, pending).await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    if warm.is_some() {
        reg.version(&Subject::parse(DEP, None), Version::Number(1), false)
            .await
            .unwrap();
        if warm == Some(true) {
            reg.version(&Subject::parse(GRAND, None), Version::Number(1), false)
                .await
                .unwrap();
        }
    }
    let tmp = backup(&[(P, &parent)]);
    let (result, ()) = tokio::join!(import(&reg, None, tmp.path(), false), async {
        gate.started().await;
        let dep_subject = Subject::parse(DEP, None);
        match learn {
            Learn::Nothing => {}
            Learn::Read | Learn::OtherFormat => {
                reg.version(&dep_subject, Version::Number(1), false)
                    .await
                    .unwrap();
            }
            Learn::OtherVersion => {
                reg.version(&dep_subject, Version::Number(2), false)
                    .await
                    .unwrap();
            }
            Learn::OtherSubject => {
                reg.version(
                    &Subject::parse(":.dst:other", None),
                    Version::Number(1),
                    false,
                )
                .await
                .unwrap();
            }
            Learn::Registered => {
                let mut schema = writer(kind, "dep", Some("grand"));
                schema.references[0].subject = GRAND.into();
                let r = reg.register(&dep_subject, &schema, false).await.unwrap();
                assert_eq!((r.id, r.version), (5, Some(1)));
            }
        }
        match op {
            Op::Subject(s) => {
                reg.delete_subject(&Subject::parse(s, None), false)
                    .await
                    .unwrap();
            }
            Op::Version(s, n) => {
                reg.delete_version(&Subject::parse(s, None), Version::Number(n), false)
                    .await
                    .unwrap();
            }
        }
        gate.release();
    });
    assert_requests(&server, &calls);
    result
}

fn detached_dependency(err: &TransferError, subject: &str) {
    let TransferError::Registry { source, .. } = err else {
        panic!("{err:?}")
    };
    assert!(
        matches!(source, RegistryError::WriterReference(inner)
            if matches!(inner.as_ref(), RegistryError::InvalidResponse { url, .. }
                if url.ends_with(&format!("/subjects/{subject}/versions/1")))),
        "expected a detached {subject}@1, got {source:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_429_retry_stops_when_the_same_client_deletes_an_external_dependency() {
    // (observed before, with a known child): cold clients never read the
    // dependency, warm ones did, the last also read its child.
    for kind in [SchemaType::Avro, SchemaType::Json] {
        for register in [false, true] {
            for warm in [None, Some(false), Some(true)] {
                let mut cases = vec![
                    (Op::Subject(DEP), Some(DEP)),
                    (Op::Version(DEP, 1), Some(DEP)),
                    // Positive controls: another version, another context.
                    (Op::Version(DEP, 2), None),
                    (Op::Subject(":.other:dep"), None),
                ];
                if warm == Some(true) {
                    cases.extend([
                        (Op::Subject(GRAND), Some(GRAND)),
                        (Op::Version(GRAND, 1), Some(GRAND)),
                        (Op::Version(GRAND, 2), None),
                    ]);
                }
                for (op, stale) in cases {
                    let why = format!("{kind:?} register={register} warm={warm:?} {op:?}");
                    let result = held_retry(kind, register, warm, Learn::Nothing, op).await;
                    match stale {
                        Some(subject) => detached_dependency(&result.unwrap_err(), subject),
                        None => {
                            let imported = result.unwrap_or_else(|e| panic!("{why}: {e:?}"));
                            assert_eq!(imported.len(), 1, "{why}");
                            assert_eq!(imported[0].id, Some(9), "{why}");
                            assert_eq!(imported[0].version, Some(1), "{why}");
                        }
                    }
                }
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cold_dependency_that_becomes_known_during_a_held_429_is_refused_before_the_retry() {
    for kind in [SchemaType::Avro, SchemaType::Json] {
        for register in [false, true] {
            // The first read or registration of dep@1 reveals a child (or a
            // format) the pending attempt never checked: refused at dep@1,
            // whether or not anything is deleted afterwards.
            for learn in [Learn::Read, Learn::Registered, Learn::OtherFormat] {
                for op in [
                    Op::Subject(GRAND),
                    Op::Version(GRAND, 1),
                    Op::Version(GRAND, 2),
                    Op::Subject(":.other:grand"),
                ] {
                    let why = format!("{kind:?} register={register} {learn:?} {op:?}");
                    let result = held_retry(kind, register, None, learn, op).await;
                    let err = result.expect_err(&why);
                    if learn == Learn::OtherFormat {
                        assert!(format!("{err:?}").contains("dep"), "{why}: {err:?}");
                    } else {
                        detached_dependency(&err, DEP);
                    }
                }
            }
            // Controls: publications the parent does not depend on, even
            // while a child of something else is deleted, change nothing.
            for learn in [Learn::OtherVersion, Learn::OtherSubject] {
                for op in [Op::Version(GRAND, 1), Op::Subject(":.other:grand")] {
                    let why = format!("{kind:?} register={register} {learn:?} {op:?}");
                    let imported = held_retry(kind, register, None, learn, op)
                        .await
                        .unwrap_or_else(|e| panic!("{why}: {e:?}"));
                    assert_eq!(imported[0].id, Some(9), "{why}");
                }
            }
        }
    }
}

#[tokio::test]
async fn an_owner_cannot_reuse_the_id_or_guid_of_a_dependency_the_client_has_read() {
    for kind in [SchemaType::Avro, SchemaType::Json] {
        let dep = writer(kind, "dep", None);
        let mut parent = writer(kind, "p", Some("dep"));
        parent.references[0].subject = DEP.into();
        let parent = body(&parent);
        let mut read = found(DEP, 1, 5, &body(&dep));
        read["guid"] = json!(GUID);
        // (reply id, reply guid, accepted)
        for (id, guid, accepted) in [
            (9, None, true),
            (9, Some(OTHER_GUID), true),
            (5, None, false),
            (9, Some(GUID), false),
            (9, Some(SAME_GUID), false),
        ] {
            for register in [false, true] {
                let why = format!("{kind:?} id={id} guid={guid:?} register={register}");
                let mut reply = found(P, 1, id, &parent);
                if let Some(guid) = guid {
                    reply["guid"] = json!(guid);
                }
                let mut calls = vec![get(&format!("{DEP}/versions/1"), read.clone())];
                if register {
                    let mut registered = json!({"id":id,"version":1});
                    if let Some(guid) = guid {
                        registered["guid"] = json!(guid);
                    }
                    calls.push(miss(P, &parent));
                    calls.push(post(&format!("{P}/versions"), &parent, registered));
                } else {
                    calls.push(post(P, &parent, reply));
                }
                let server = scripted(&calls, |_| {}).await;
                let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
                reg.version(&Subject::parse(DEP, None), Version::Number(1), false)
                    .await
                    .unwrap();
                let tmp = backup(&[(P, &parent)]);
                let result = import(&reg, None, tmp.path(), false).await;
                assert_requests(&server, &calls);
                if accepted {
                    let imported = result.unwrap_or_else(|e| panic!("{why}: {e:?}"));
                    assert_eq!((imported[0].id, imported[0].version), (Some(id), Some(1)));
                } else {
                    let err = result.expect_err(&why);
                    assert!(
                        matches!(&err, TransferError::Registry {
                            source: RegistryError::WriterConflict(pin), ..
                        } if pin == &format!("{P}@1")),
                        "{why}: {err:?}"
                    );
                }
            }
        }
    }
}
