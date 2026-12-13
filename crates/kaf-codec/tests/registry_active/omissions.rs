//! An authoritative active list or a missing-version reply that omits a version
//! this client depends on revokes that version, and only that one: a pending
//! retry, a cached read or a held encoder must not keep using it. Siblings and
//! versions published after the read began stay valid.
use super::*;

const DEP_1: &str = "/subjects/dep/versions/1";
const DEP_2: &str = "/subjects/dep/versions/2";
const DEPS: &str = "/subjects/dep/versions";
const PARENT: &str = "/subjects/p/versions";

fn missing(code: u32) -> (u16, String, Vec<(String, String)>) {
    (
        404,
        json!({"error_code":code, "message":"not found"}).to_string(),
        vec![],
    )
}

fn doc(kind: SchemaType, subject: &str, version: i32, id: i32) -> Value {
    let (name, schema) = match kind {
        SchemaType::Avro => (
            "AVRO",
            json!({"type":"record", "name":subject, "fields":[]}).to_string(),
        ),
        _ => ("JSON", json!({"title":subject}).to_string()),
    };
    json!({"subject":subject, "version":version, "id":id, "schemaType":name, "schema":schema})
}

fn dependency(kind: SchemaType, subject: &str) -> NewSchema {
    NewSchema::new(kind, doc(kind, subject, 1, 0)["schema"].as_str().unwrap())
}

// A parent of Avro or JSON type that uses version 1 of each of `deps`.
fn parent(kind: SchemaType, deps: &[&str]) -> NewSchema {
    let text = match kind {
        SchemaType::Avro => {
            let fields: Vec<_> = (0..deps.len())
                .map(|i| json!({"name":format!("f{i}"), "type":deps[i]}))
                .collect();
            json!({"type":"record", "name":"p", "fields":fields}).to_string()
        }
        _ => {
            let all: Vec<_> = deps
                .iter()
                .map(|d| json!({"$ref":format!("urn:{d}")}))
                .collect();
            json!({"allOf":all}).to_string()
        }
    };
    let mut schema = NewSchema::new(kind, text);
    for d in deps {
        schema.references.push(Reference {
            name: match kind {
                SchemaType::Avro => (*d).to_string(),
                _ => format!("urn:{d}"),
            },
            subject: (*d).to_string(),
            version: 1,
        });
    }
    schema
}

fn refused_at(result: &Result<kaf_codec::registry::Registered, RegistryError>, subject: &str) {
    assert!(
        matches!(result, Err(RegistryError::WriterReference(inner))
            if matches!(inner.as_ref(), RegistryError::InvalidResponse { url, .. }
                if url.ends_with(&format!("/subjects/{subject}/versions/1")))),
        "expected a stale {subject}@1, got {result:?}"
    );
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Warm {
    Cold,
    /// dep@1 and dep@2 (and sib@1) were read by number.
    Number,
    /// dep@1 was learned only as the head; reading it by number now misses.
    Latest,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Seen {
    List(&'static [i32]),
    NoSubject,
    Missing(i32),
}

// `dep` has versions 1 and 2 until the test says otherwise: dep@1 answers
// `readable` numbered GETs and misses afterwards, as after an external delete.
async fn registry(
    kind: SchemaType,
    seen: Seen,
    readable: usize,
    hold: impl Fn() -> bool + Send + Sync + 'static,
) -> kaf_testkit::registry::Mock {
    let remaining = std::sync::atomic::AtomicUsize::new(readable);
    serve_with(move |method, path, _, _| {
        let ok = |v: Value| (200, v.to_string(), vec![]);
        match (method, path) {
            ("GET", DEP_1) => {
                let left = remaining.load(std::sync::atomic::Ordering::SeqCst);
                if left > 0 && seen != Seen::Missing(1) {
                    remaining.store(left - 1, std::sync::atomic::Ordering::SeqCst);
                    ok(doc(kind, "dep", 1, 5))
                } else {
                    missing(40402)
                }
            }
            ("GET", DEP_2) if seen == Seen::Missing(2) => missing(40402),
            ("GET", DEP_2) => ok(doc(kind, "dep", 2, 6)),
            ("GET", "/subjects/dep/versions/latest") => ok(doc(kind, "dep", 1, 5)),
            ("GET", "/subjects/sib/versions/1") => ok(doc(kind, "sib", 1, 7)),
            ("GET", DEPS) => match seen {
                Seen::List(v) => ok(json!(v)),
                _ => missing(40401),
            },
            ("POST", PARENT) if hold() => {
                (429, "{}".into(), vec![("Retry-After".into(), "0".into())])
            }
            ("POST", PARENT) => ok(json!({"id":9, "version":1})),
            _ => (400, "{}".into(), vec![]),
        }
    })
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_observed_removal_stops_a_held_retry_that_depends_on_the_removed_version() {
    use Seen::*;
    use Warm::*;
    let cases = [
        // A non-head omission and a vanished subject revoke warm and cold pins.
        (Number, &["dep"][..], List(&[2]), true),
        (Number, &["dep"], NoSubject, true),
        (Cold, &["dep"], List(&[2]), true),
        (Cold, &["dep"], NoSubject, true),
        // A direct 40402 revokes a number first learned as the head.
        (Latest, &["dep"], Missing(1), true),
        // Controls: the list still has the version, the miss is for a number
        // nobody depends on, or the parent uses a sibling subject instead.
        (Number, &["dep"], List(&[1, 2]), false),
        (Cold, &["dep"], List(&[1, 2]), false),
        (Latest, &["dep"], Missing(2), false),
        (Number, &["sib"], List(&[2]), false),
    ];
    for kind in [SchemaType::Avro, SchemaType::Json] {
        for (warm, deps, seen, refused) in cases {
            let why = format!("{kind:?} {warm:?} {deps:?} {seen:?}");
            let (gate, hold) = response_gate();
            let readable = if warm == Latest { 0 } else { 1 };
            let server = registry(kind, seen, readable, hold).await;
            let reg = client(&server.url);
            let dep = Subject::new("dep");
            match warm {
                Cold => {}
                Number => {
                    reg.version(&dep, Version::Number(1), false).await.unwrap();
                    reg.version(&dep, Version::Number(2), false).await.unwrap();
                    reg.version(&Subject::new("sib"), Version::Number(1), false)
                        .await
                        .unwrap();
                }
                Latest => {
                    assert_eq!(
                        reg.version(&dep, Version::Latest, false)
                            .await
                            .unwrap()
                            .version,
                        1
                    );
                }
            }
            let schema = parent(kind, deps);
            let owner = Subject::new("p");
            let (result, ()) = tokio::join!(reg.register(&owner, &schema, false), async {
                gate.started().await;
                match seen {
                    List(v) => assert_eq!(reg.versions(&dep, false).await.unwrap(), v),
                    NoSubject => assert!(
                        reg.versions(&dep, false)
                            .await
                            .unwrap_err()
                            .is_subject_not_found()
                    ),
                    Missing(n) => {
                        let e = reg
                            .version(&dep, Version::Number(n), false)
                            .await
                            .unwrap_err();
                        assert_eq!(e.error_code(), Some(40402));
                    }
                }
                gate.release();
            });
            let posts = server.recorded.count("POST", PARENT);
            if refused {
                refused_at(&result, "dep");
                assert_eq!(posts, 1, "{why}: retried");
            } else {
                assert_eq!(
                    result.unwrap_or_else(|e| panic!("{why}: {e:?}")).id,
                    9,
                    "{why}"
                );
                assert_eq!(posts, 2, "{why}");
            }
            if warm == Number && seen == List(&[2]) && refused {
                // Only dep@1 is revoked: dep@2 is still served from memory,
                // dep@1 is read again (and is gone).
                assert_eq!(
                    reg.version(&dep, Version::Number(2), false)
                        .await
                        .unwrap()
                        .version,
                    2
                );
                assert_eq!(server.recorded.count("GET", DEP_2), 1, "{why}");
                let gone = reg
                    .version(&dep, Version::Number(1), false)
                    .await
                    .unwrap_err();
                assert_eq!(gone.error_code(), Some(40402), "{why}");
                assert_eq!(server.recorded.count("GET", DEP_1), 2, "{why}");
            }
        }
    }
}

/// A list whose request began before a version was deleted and published again
/// must not revoke the new publication when its reply finally arrives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_old_list_does_not_revoke_a_newer_publication() {
    for kind in [SchemaType::Avro, SchemaType::Json] {
        let (gate, hold) = response_gate();
        let hold = std::sync::Mutex::new(Some(hold));
        let server = serve_with(move |method, path, _, _| {
            let ok = |v: Value| (200, v.to_string(), vec![]);
            match (method, path) {
                ("GET", DEP_1) => ok(doc(kind, "dep", 1, 5)),
                ("GET", DEPS) => {
                    if let Some(hold) = hold.lock().unwrap().take() {
                        hold();
                    }
                    ok(json!([2]))
                }
                ("DELETE", DEP_1) => ok(json!(1)),
                ("POST", DEPS) => ok(json!({"id":8, "version":1})),
                ("POST", PARENT) => ok(json!({"id":9, "version":1})),
                _ => (400, "{}".into(), vec![]),
            }
        })
        .await;
        let reg = client(&server.url);
        let dep = Subject::new("dep");
        reg.version(&dep, Version::Number(1), false).await.unwrap();
        let (old, ()) = tokio::join!(reg.versions(&dep, false), async {
            gate.started().await;
            reg.delete_version(&dep, Version::Number(1), false)
                .await
                .unwrap();
            let again = reg.register(&dep, &dependency(kind, "dep"), false).await;
            assert_eq!(again.unwrap().version, Some(1));
            gate.release();
        });
        assert_eq!(old.unwrap(), [2]);
        let registered = reg
            .register(&Subject::new("p"), &parent(kind, &["dep"]), false)
            .await;
        assert_eq!(registered.unwrap().id, 9, "{kind:?}");
        assert_eq!(server.recorded.count("POST", PARENT), 1);
    }
}

/// A numbered read still in flight when the list proves its version gone may
/// show its snapshot, but must not leave that version cached.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_numbered_read_pending_during_an_omission_is_not_cached() {
    for kind in [SchemaType::Avro, SchemaType::Json] {
        let (gate, hold) = response_gate();
        let hold = std::sync::Mutex::new(Some(hold));
        let reads = std::sync::atomic::AtomicUsize::new(0);
        let server = serve_with(move |method, path, _, _| {
            let ok = |v: Value| (200, v.to_string(), vec![]);
            match (method, path) {
                ("GET", DEP_1) => {
                    if reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst) > 0 {
                        return missing(40402);
                    }
                    if let Some(hold) = hold.lock().unwrap().take() {
                        hold();
                    }
                    ok(doc(kind, "dep", 1, 5))
                }
                ("GET", DEPS) => ok(json!([2])),
                _ => (400, "{}".into(), vec![]),
            }
        })
        .await;
        let reg = client(&server.url);
        let dep = Subject::new("dep");
        let (read, ()) = tokio::join!(reg.version(&dep, Version::Number(1), false), async {
            gate.started().await;
            assert_eq!(reg.versions(&dep, false).await.unwrap(), [2]);
            gate.release();
        });
        // The stale read may show its snapshot, but must not be cached: the
        // next read goes to the registry and finds the version gone.
        let _ = read;
        let again = reg.version(&dep, Version::Number(1), false).await;
        assert_eq!(again.unwrap_err().error_code(), Some(40402), "{kind:?}");
    }
}

/// The same without any local delete: the registry's list, asked before dep@1
/// was published again, names neither the old nor the new version. The new
/// registration keeps its identity proof: its version is still verifiable
/// afterwards and a parent can use it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_delayed_old_list_does_not_revoke_a_publication_made_without_a_delete() {
    for kind in [SchemaType::Avro, SchemaType::Json] {
        for list in [&[][..], &[2][..]] {
            let (gate, hold) = response_gate();
            let hold = std::sync::Mutex::new(Some(hold));
            let server = serve_with(move |method, path, _, _| {
                let ok = |v: Value| (200, v.to_string(), vec![]);
                match (method, path) {
                    ("GET", DEPS) => {
                        if let Some(hold) = hold.lock().unwrap().take() {
                            hold();
                        }
                        ok(json!(list))
                    }
                    // An ID-only registration, then the lookup that names it.
                    ("POST", DEPS) => ok(json!({"id":8})),
                    ("POST", "/subjects/dep") => ok(doc(kind, "dep", 1, 8)),
                    ("POST", PARENT) => ok(json!({"id":9, "version":1})),
                    _ => (400, "{}".into(), vec![]),
                }
            })
            .await;
            let reg = client(&server.url);
            let dep = Subject::new("dep");
            let schema = dependency(kind, "dep");
            let (old, registered) = tokio::join!(reg.versions(&dep, false), async {
                gate.started().await;
                let r = reg.register(&dep, &schema, false).await.unwrap();
                gate.release();
                r
            });
            assert_eq!(old.unwrap(), list);
            let why = format!("{kind:?} {list:?}");
            let version = reg
                .registration_version(&dep, &schema, false, &registered)
                .await;
            assert_eq!(
                version.unwrap_or_else(|e| panic!("{why}: {e:?}")),
                Some(1),
                "{why}"
            );
            let parent = reg
                .register(&Subject::new("p"), &parent(kind, &["dep"]), false)
                .await;
            assert_eq!(
                parent.unwrap_or_else(|e| panic!("{why}: {e:?}")).id,
                9,
                "{why}"
            );
        }
    }
}

/// A head read still in flight when the list omits its version describes a
/// version that is gone. It must not be pinned: a replacement dep@1 with
/// another ID and writer is accepted by the next numbered read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_head_read_pending_during_an_omission_does_not_pin_the_old_version() {
    for kind in [SchemaType::Avro, SchemaType::Json] {
        let (gate, hold) = response_gate();
        let hold = std::sync::Mutex::new(Some(hold));
        let server = serve_with(move |method, path, _, _| {
            let ok = |v: Value| (200, v.to_string(), vec![]);
            match (method, path) {
                ("GET", "/subjects/dep/versions/latest") => {
                    if let Some(hold) = hold.lock().unwrap().take() {
                        hold();
                    }
                    ok(doc(kind, "dep", 1, 5))
                }
                ("GET", DEPS) => ok(json!([2])),
                ("GET", DEP_1) => {
                    let mut replacement = doc(kind, "dep", 1, 6);
                    replacement["schema"] = json!(match kind {
                        SchemaType::Avro => r#""string""#,
                        _ => r#"{"type":"string"}"#,
                    });
                    ok(replacement)
                }
                _ => (400, "{}".into(), vec![]),
            }
        })
        .await;
        let reg = client(&server.url);
        let dep = Subject::new("dep");
        let (head, ()) = tokio::join!(reg.version(&dep, Version::Latest, false), async {
            gate.started().await;
            assert_eq!(reg.versions(&dep, false).await.unwrap(), [2]);
            gate.release();
        });
        // The pending read may show its snapshot of the old head.
        let _ = head;
        let replacement = reg.version(&dep, Version::Number(1), false).await;
        let replacement = replacement.unwrap_or_else(|e| panic!("{kind:?}: {e:?}"));
        assert_eq!(replacement.id, 6, "{kind:?}");
    }
}
