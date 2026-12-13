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
    use std::sync::atomic::{AtomicI32, Ordering};

    for kind in [SchemaType::Avro, SchemaType::Json] {
        let current = AtomicI32::new(5);
        let (gate, hold) = response_gate();
        let hold = std::sync::Mutex::new(Some(hold));
        let server = serve_with(move |method, path, _, _| {
            let ok = |v: Value| (200, v.to_string(), vec![]);
            match (method, path) {
                ("GET", DEP_1) => ok(doc(kind, "dep", 1, current.load(Ordering::SeqCst))),
                ("GET", DEPS) => {
                    if let Some(hold) = hold.lock().unwrap().take() {
                        hold();
                    }
                    ok(json!([2]))
                }
                ("DELETE", DEP_1) => ok(json!(1)),
                ("POST", DEPS) => {
                    current.store(8, Ordering::SeqCst);
                    ok(json!({"id":8, "version":1}))
                }
                ("POST", PARENT) => ok(json!({"id":9, "version":1})),
                _ => (400, "{}".into(), vec![]),
            }
        })
        .await;
        let reg = client(&server.url);
        let dep = Subject::new("dep");
        reg.version(&dep, Version::Number(1), false).await.unwrap();
        let (old, receipt) = tokio::join!(reg.versions(&dep, false), async {
            gate.started().await;
            reg.delete_version(&dep, Version::Number(1), false)
                .await
                .unwrap();
            let again = reg
                .register(&dep, &dependency(kind, "dep"), false)
                .await
                .unwrap();
            assert_eq!(again.version, Some(1));
            gate.release();
            again
        });
        assert_eq!(old.unwrap(), [2]);
        // The numbered receipt itself is still good: reporting its version
        // needs neither a lookup nor any other request.
        let sent = server.recorded.requests.lock().unwrap().len();
        let version = reg
            .registration_version(&dep, &dependency(kind, "dep"), false, &receipt)
            .await;
        assert_eq!(version.unwrap(), Some(1), "{kind:?}");
        assert_eq!(server.recorded.requests.lock().unwrap().len(), sent);
        let registered = reg
            .register(&Subject::new("p"), &parent(kind, &["dep"]), false)
            .await;
        assert_eq!(registered.unwrap().id, 9, "{kind:?}");
        // Only a JSON parent must read the new stored spelling.
        assert_eq!(
            server.recorded.count("GET", DEP_1),
            1 + usize::from(kind == SchemaType::Json)
        );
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

// ---- Reads whose version is not known when they start ----

#[derive(Clone, Copy, Debug)]
enum Op {
    Lookup,
    Latest,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Evidence {
    /// A numbered read of s@n answers 40402.
    Miss(i32),
    List(&'static [i32]),
    NoSubject,
    /// The head moves to at least s@2 while the list is in flight.
    SiblingDuringList(&'static [i32]),
    /// A read of the sibling only.
    Sibling,
    /// The list omits s@1, then a later one has it again.
    ListThenRestored,
    /// A miss for s@n and a list, in this order (`true`) or the reverse.
    Sequence(i32, &'static [i32], bool),
}

impl Evidence {
    fn omits_s1(self) -> bool {
        matches!(
            self,
            Self::Miss(1)
                | Self::List(&[2])
                | Self::NoSubject
                | Self::SiblingDuringList(&[2])
                | Self::ListThenRestored
        ) || matches!(self, Self::Sequence(miss, list, _) if miss == 1 || !list.contains(&1))
    }

    fn misses(self, n: i32) -> bool {
        matches!(self, Self::Miss(m) | Self::Sequence(m, ..) if m == n)
    }
}

// Shows the registry's change of mind to `reg`, as one client reading it.
async fn observe(
    reg: &RegistryClient,
    subject: &str,
    ev: Evidence,
    list_gate: kaf_testkit::registry::ResponseGate,
    why: &str,
) {
    use Evidence::*;
    let s = Subject::new(subject);
    let miss = |n: i32| async move {
        let e = reg
            .version(&Subject::new(subject), Version::Number(n), false)
            .await;
        assert!(
            e.is_err_and(|e| e.error_code() == Some(40402)),
            "{why}: s@{n} should be missing"
        );
    };
    let list = |v: &'static [i32]| async move {
        assert_eq!(
            reg.versions(&Subject::new(subject), false).await.unwrap(),
            v,
            "{why}"
        );
    };
    match ev {
        Miss(n) => miss(n).await,
        List(v) => list(v).await,
        SiblingDuringList(v) => {
            let (l, ()) = tokio::join!(reg.versions(&s, false), async {
                list_gate.started().await;
                reg.version(&s, Version::Number(2), false).await.unwrap();
                list_gate.release();
            });
            assert_eq!(l.unwrap(), v, "{why}");
        }
        NoSubject => assert!(
            reg.versions(&s, false)
                .await
                .unwrap_err()
                .is_subject_not_found(),
            "{why}"
        ),
        ListThenRestored => {
            list(&[2]).await;
            list(&[1]).await;
        }
        Sequence(n, v, true) => {
            miss(n).await;
            list(v).await;
        }
        Sequence(n, v, false) => {
            list(v).await;
            miss(n).await;
        }
        Sibling => {
            reg.version(&s, Version::Number(2), false).await.unwrap();
        }
    }
}

// `s` has versions 1 and 2. The one lookup or head read that is held answers
// s@1 (ID 5); once s@1 is gone a numbered read finds a replacement (ID 6).
async fn cold_registry(
    kind: SchemaType,
    evidence: Evidence,
    hold: impl Fn() -> bool + Send + Sync + 'static,
    hold_list: impl Fn() -> bool + Send + Sync + 'static,
) -> kaf_testkit::registry::Mock {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let numbered = AtomicUsize::new(0);
    let lists = AtomicUsize::new(0);
    serve_with(move |method, path, _, _| {
        let ok = |v: Value| (200, v.to_string(), vec![]);
        match (method, path) {
            ("POST", "/subjects/s") | ("GET", "/subjects/s/versions/latest") => {
                hold();
                ok(doc(kind, "s", 1, 5))
            }
            ("GET", "/subjects/s/versions/1") => {
                if numbered.fetch_add(1, Ordering::SeqCst) == 0 && evidence.misses(1) {
                    return missing(40402);
                }
                let mut replacement = doc(kind, "s", 1, 6);
                replacement["schema"] = json!(match kind {
                    SchemaType::Avro => r#""string""#,
                    _ => r#"{"type":"string"}"#,
                });
                ok(replacement)
            }
            ("GET", "/subjects/s/versions/2") if evidence.misses(2) => missing(40402),
            ("GET", "/schemas/ids/5") => ok(json!({
                "schemaType": doc(kind, "s", 1, 5)["schemaType"],
                "schema": doc(kind, "s", 1, 5)["schema"],
            })),
            ("GET", "/subjects/s/versions/2") => ok(doc(kind, "s", 2, 7)),
            ("GET", "/subjects/s/versions") => match evidence {
                Evidence::NoSubject => missing(40401),
                Evidence::ListThenRestored if lists.fetch_add(1, Ordering::SeqCst) > 0 => {
                    ok(json!([1]))
                }
                Evidence::ListThenRestored => ok(json!([2])),
                Evidence::List(v) | Evidence::Sequence(_, v, _) => ok(json!(v)),
                Evidence::SiblingDuringList(v) => {
                    hold_list();
                    ok(json!(v))
                }
                _ => ok(json!([1, 2])),
            },
            _ => (400, "{}".into(), vec![]),
        }
    })
    .await
}

/// A lookup or head read for a version nobody has seen yet, held while the
/// same client learns it is gone, must neither be taken as proof that it
/// exists nor leave it cached, whichever way the client learns it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cold_lookup_or_head_read_does_not_republish_a_version_observed_missing() {
    use Evidence::*;
    let evidence = [
        Miss(1),
        List(&[2]),
        NoSubject,
        SiblingDuringList(&[2]),
        ListThenRestored,
        // Controls: nothing contradicts s@1.
        List(&[1, 2]),
        SiblingDuringList(&[1, 2]),
        Sibling,
        Miss(2),
        // An omission restored by a list, or a list narrowed by a miss: the
        // pending reply is not revived. Unrelated numbers change nothing.
        Sequence(1, &[1], true),
        Sequence(1, &[1], false),
        Sequence(2, &[1], true),
        Sequence(2, &[1], false),
    ];
    for kind in [SchemaType::Avro, SchemaType::Json] {
        for op in [Op::Lookup, Op::Latest] {
            for ev in evidence {
                let why = format!("{kind:?} {op:?} {ev:?}");
                let (gate, hold) = response_gate();
                let (list_gate, hold_list) = response_gate();
                let server = cold_registry(kind, ev, hold, hold_list).await;
                let reg = client(&server.url);
                let s = Subject::new("s");
                let schema = dependency(kind, "s");
                let held = async {
                    match op {
                        Op::Lookup => reg.lookup(&s, &schema, false).await.map(|f| f.version),
                        Op::Latest => reg
                            .version(&s, Version::Latest, false)
                            .await
                            .map(|f| f.version),
                    }
                };
                let (result, ()) = tokio::join!(held, async {
                    gate.started().await;
                    observe(&reg, "s", ev, list_gate, &why).await;
                    gate.release();
                });
                if !ev.omits_s1() {
                    assert_eq!(
                        result.unwrap_or_else(|e| panic!("{why}: {e:?}")),
                        1,
                        "{why}"
                    );
                    continue;
                }
                match op {
                    // The positive reply is a stale writer, not a hit.
                    Op::Lookup => assert!(
                        matches!(&result, Err(RegistryError::WriterConflict(pin)) if pin == &format!("{s}@1")),
                        "{why}: {result:?}"
                    ),
                    // A browse may show its old snapshot, but never reseeds.
                    Op::Latest => {}
                }
                let again = reg.version(&s, Version::Number(1), false).await;
                assert_eq!(
                    again.unwrap_or_else(|e| panic!("{why}: {e:?}")).id,
                    6,
                    "{why}"
                );
            }
        }
    }
}

// ---- A same-head refresh while an older negative reply is held ----

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_older_negative_reply_cannot_discard_a_same_writer_refresh_of_the_head() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    for kind in [SchemaType::Avro, SchemaType::Json] {
        for (negative, refresh) in [
            ("list", true),
            ("list", false),
            ("miss", true),
            ("miss", false),
        ] {
            let why = format!("{kind:?} {negative} refresh={refresh}");
            let (gate, hold) = response_gate();
            let (check_gate, hold_check) = response_gate();
            let hold = std::sync::Mutex::new(Some(hold));
            let hold_check = std::sync::Mutex::new(Some(hold_check));
            let heads = AtomicUsize::new(0);
            let server = serve_with(move |method, path, _, _| {
                let ok = |v: Value| (200, v.to_string(), vec![]);
                let held = || {
                    if let Some(hold) = hold.lock().unwrap().take() {
                        hold();
                    }
                };
                match (method, path) {
                    ("GET", DEP_1) => ok(doc(kind, "dep", 1, 5)),
                    ("GET", "/subjects/dep/versions/latest") => {
                        heads.fetch_add(1, Ordering::SeqCst);
                        ok(doc(kind, "dep", 1, 5))
                    }
                    ("GET", DEPS) => {
                        held();
                        ok(json!([2]))
                    }
                    ("POST", "/subjects/dep") => {
                        held();
                        (
                            404,
                            json!({"error_code":40403, "message":"Schema not found"}).to_string(),
                            vec![],
                        )
                    }
                    ("POST", p) if p.starts_with("/compatibility/") => {
                        if let Some(hold) = hold_check.lock().unwrap().take() {
                            hold();
                        }
                        ok(json!({"is_compatible":true}))
                    }
                    _ => (400, "{}".into(), vec![]),
                }
            })
            .await;
            let reg = client(&server.url);
            let dep = Subject::new("dep");
            let schema = dependency(kind, "dep");
            // Warm: dep@1 by number and as the head.
            reg.version(&dep, Version::Number(1), false).await.unwrap();
            assert_eq!(
                reg.version(&dep, Version::Latest, false)
                    .await
                    .unwrap()
                    .version,
                1
            );
            if negative == "list" {
                // A compatibility check on the head starts after the refresh
                // and spans the old list's completion: it stays valid only
                // when the refresh made that list older than the head.
                let (done, finished) = tokio::sync::oneshot::channel();
                let old_list = async {
                    let list = reg.versions(&dep, false).await;
                    let _ = done.send(());
                    list
                };
                let driver = async {
                    gate.started().await;
                    if refresh {
                        assert_eq!(
                            reg.version(&dep, Version::Latest, false).await.unwrap().id,
                            5
                        );
                    }
                    let check = reg.check_compatibility(&dep, Version::Latest, &schema, false);
                    let (verdict, ()) = tokio::join!(check, async {
                        check_gate.started().await;
                        gate.release();
                        finished.await.unwrap();
                        check_gate.release();
                    });
                    verdict
                };
                let (list, verdict) = tokio::join!(old_list, driver);
                assert_eq!(list.unwrap(), [2], "{why}");
                if refresh {
                    assert!(verdict.unwrap().is_compatible, "{why}");
                } else {
                    let err = verdict.unwrap_err();
                    assert!(
                        matches!(err, RegistryError::WriterConflict(_)),
                        "{why}: {err:?}"
                    );
                }
                // With the refresh, dep@1 is still usable; without it the old
                // omission is the newest evidence and revokes dep@1.
                reg.version(&dep, Version::Number(1), false).await.unwrap();
                assert_eq!(
                    server.recorded.count("GET", DEP_1),
                    if refresh { 1 } else { 2 },
                    "{why}"
                );
            } else {
                // The registry answered "no such schema" before the refresh
                // showed this very writer as the head: that miss is stale.
                let refreshed = async {
                    gate.started().await;
                    if refresh {
                        // Same writer, same head: only the publication moves.
                        assert_eq!(
                            reg.version(&dep, Version::Latest, false).await.unwrap().id,
                            5
                        );
                    }
                    gate.release();
                };
                let (result, ()) = tokio::join!(reg.lookup(&dep, &schema, false), refreshed);
                let err = result.unwrap_err();
                if refresh {
                    assert!(
                        matches!(&err, RegistryError::WriterConflict(pin) if pin.starts_with("dep")),
                        "{why}: {err:?}"
                    );
                } else {
                    assert!(err.is_lookup_miss(), "{why}: {err:?}");
                }
            }
        }
    }
}

/// A history read of `latest` that misses says nothing about the active head
/// (40402/40406 are alias misses), so a compatibility check following the head
/// stays valid; only a missing subject (40401) retires it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_missing_history_latest_alias_does_not_retire_a_head_compatibility_check() {
    for kind in [SchemaType::Avro, SchemaType::Json] {
        for (code, retires) in [(40402, false), (40406, false), (40401, true)] {
            let why = format!("{kind:?} {code}");
            let (gate, hold) = response_gate();
            let hold = std::sync::Mutex::new(Some(hold));
            let server = serve_with(move |method, path, _, _| {
                let ok = |v: Value| (200, v.to_string(), vec![]);
                match (method, path) {
                    ("GET", DEP_1 | "/subjects/dep/versions/latest") => ok(doc(kind, "dep", 1, 5)),
                    ("GET", "/subjects/dep/versions/latest?deleted=true") => missing(code),
                    ("POST", p) if p.starts_with("/compatibility/") => {
                        if let Some(hold) = hold.lock().unwrap().take() {
                            hold();
                        }
                        ok(json!({"is_compatible":true}))
                    }
                    _ => (400, "{}".into(), vec![]),
                }
            })
            .await;
            let reg = client(&server.url);
            let dep = Subject::new("dep");
            let schema = dependency(kind, "dep");
            assert_eq!(
                reg.version(&dep, Version::Latest, false).await.unwrap().id,
                5
            );
            let check = reg.check_compatibility(&dep, Version::Latest, &schema, false);
            let (verdict, ()) = tokio::join!(check, async {
                gate.started().await;
                let miss = reg.version(&dep, Version::Latest, true).await.unwrap_err();
                assert_eq!(miss.error_code(), Some(i64::from(code)), "{why}");
                gate.release();
            });
            if retires {
                let err = verdict.unwrap_err();
                assert!(
                    matches!(err, RegistryError::WriterConflict(_)),
                    "{why}: {err:?}"
                );
            } else {
                assert!(verdict.unwrap().is_compatible, "{why}");
            }
        }
    }
}

/// A producer resolving the head must not certify a latest reply that a list
/// read meanwhile showed to be superseded, even though its version is still
/// active. A browse may show such a snapshot; a producer would send its ID.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_producer_cannot_resolve_a_head_the_list_shows_is_superseded() {
    use Evidence::*;
    for kind in [SchemaType::Avro, SchemaType::Json] {
        // (evidence, the held head read is still the head)
        for (ev, current) in [
            (List(&[1, 2]), false),
            (SiblingDuringList(&[1, 2]), false),
            (List(&[1]), true),
        ] {
            let why = format!("{kind:?} {ev:?}");
            let (gate, hold) = response_gate();
            let (list_gate, hold_list) = response_gate();
            let server = cold_registry(kind, ev, hold, hold_list).await;
            let reg = client(&server.url);
            let enc = Encoder::new(reg.clone(), EncoderOptions::default());
            let selector = SchemaSelector::parse("s", None).unwrap();
            let (resolved, ()) = tokio::join!(enc.resolve("t", &selector, false, None), async {
                gate.started().await;
                observe(&reg, "s", ev, list_gate, &why).await;
                gate.release();
            });
            if current {
                resolved.unwrap_or_else(|e| panic!("{why}: {e:?}"));
            } else {
                let err = resolved.err().unwrap_or_else(|| panic!("{why}: resolved"));
                assert!(
                    err.to_string().contains("conflicting writers"),
                    "{why}: {err}"
                );
            }
        }
        // Control: the still-active version is a valid answer to a lookup.
        let (gate, hold) = response_gate();
        let (list_gate, hold_list) = response_gate();
        let ev = List(&[1, 2]);
        let server = cold_registry(kind, ev, hold, hold_list).await;
        let reg = client(&server.url);
        let s = Subject::new("s");
        let schema = dependency(kind, "s");
        let (found, ()) = tokio::join!(reg.lookup(&s, &schema, false), async {
            gate.started().await;
            observe(&reg, "s", ev, list_gate, "lookup").await;
            gate.release();
        });
        assert_eq!(found.unwrap().version, 1, "{kind:?}");
    }
}

/// A pending owner list is not revived by any order of a miss and a list.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_misses_and_lists_cannot_restore_a_pending_owner() {
    use std::sync::atomic::{AtomicBool, Ordering};
    const OWNERS: &str = "/schemas/ids/7/versions";
    for ev in [
        Evidence::Sequence(1, &[1], true),
        Evidence::Sequence(1, &[1], false),
        // Controls: a miss for another number leaves the owner alone.
        Evidence::Sequence(2, &[1], true),
        Evidence::Sequence(2, &[1], false),
    ] {
        let removed = ev.omits_s1();
        let why = format!("{ev:?}");
        let (gate, hold) = response_gate();
        let (list_gate, _) = response_gate();
        let changed = AtomicBool::new(false);
        let server = serve_with(move |method, path, _, _| {
            let ok = |v: Value| (200, v.to_string(), vec![]);
            match (method, path) {
                ("GET", "/schemas/ids/7") => ok(json!({"schema":r#""int""#})),
                ("GET", OWNERS) => {
                    let mut owners = vec![json!({"subject":"backup", "version":3})];
                    if !changed.load(Ordering::Acquire) {
                        owners.push(json!({"subject":"orders-value", "version":1}));
                    }
                    hold();
                    ok(json!(owners))
                }
                ("GET", "/subjects/orders-value/versions/1") => {
                    changed.store(true, Ordering::Release);
                    missing(40402)
                }
                ("GET", "/subjects/orders-value/versions/2") => missing(40402),
                ("GET", "/subjects/orders-value/versions") => {
                    if let Evidence::Sequence(_, list, _) = ev
                        && !list.contains(&1)
                    {
                        changed.store(true, Ordering::Release);
                    }
                    match ev {
                        Evidence::Sequence(_, list, _) => ok(json!(list)),
                        _ => (400, "{}".into(), vec![]),
                    }
                }
                _ => (400, "{}".into(), vec![]),
            }
        })
        .await;
        let reg = client(&server.url);
        let decoder = Decoder::new(Some(reg.clone()), DecoderOptions::default()).unwrap();
        let frame = &[0, 0, 0, 0, 7, 2];
        let headers: &[(&str, Option<&[u8]>)] = &[];
        let prepare = || decoder.prepare(headers, frame, false);
        let owner = || {
            let row = decoder
                .decode_prepared("orders", headers, frame, false)
                .unwrap()
                .unwrap();
            let schema = row.schema.unwrap();
            schema.subject.zip(schema.version)
        };
        tokio::join!(prepare(), async {
            gate.started().await;
            observe(&reg, "orders-value", ev, list_gate, &why).await;
            gate.release();
        });
        assert_eq!(
            owner(),
            if removed {
                None
            } else {
                Some(("orders-value".to_owned(), 1))
            },
            "{why}"
        );
        prepare().await;
        assert_eq!(
            owner(),
            if removed {
                Some(("backup".into(), 3))
            } else {
                Some(("orders-value".into(), 1))
            },
            "{why}"
        );
        assert_eq!(
            server.recorded.count("GET", OWNERS),
            1 + usize::from(removed),
            "{why}"
        );
    }
}
