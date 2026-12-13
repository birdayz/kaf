//! A registration held on a 429 must not be retried once another call through
//! the same MCP session has deleted a schema it refers to, directly or through
//! a dependency. The registry is the session's one shared client, so the delete
//! is visible to the retry.
use std::collections::{BTreeSet, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use kaf_mcp::{Selection, Tier};
use kaf_testkit::registry::{Mock, response_gate, serve_with};
use serde_json::{Value, json};

use super::{Client, call, connect, text};

const SIMPLE: &str = r#"{"type":"record","name":"dep","fields":[]}"#;
const DEP: &str = r#"{"type":"record","name":"dep","fields":[{"name":"g","type":"grand"}]}"#;
const PARENT: &str = r#"{"type":"record","name":"p","fields":[{"name":"value","type":"dep"}]}"#;

fn missing(code: u32) -> (u16, String, Vec<(String, String)>) {
    (
        404,
        json!({"error_code":code,"message":"not found"}).to_string(),
        vec![],
    )
}

// A registry where `dep` and `grand` have versions 1 and 2. The parent's first
// registration answers 429 once the test lets it; the returned counter counts
// the parent's registration POSTs. Registering `dep` itself is answered with
// an ID and a version only, as a registry that does not echo the writer does.
async fn registry(hold: impl Fn() -> bool + Send + Sync + 'static) -> (Mock, Arc<AtomicUsize>) {
    let posts = Arc::new(AtomicUsize::new(0));
    let counter = posts.clone();
    let active = Mutex::new(HashMap::from([
        ("dep".to_string(), BTreeSet::from([1, 2])),
        ("grand".to_string(), BTreeSet::from([1, 2])),
    ]));
    let server = serve_with(move |method, target, _, _| {
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        let ok = |body: Value| (200, body.to_string(), vec![]);
        let parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();
        let mut subjects = active.lock().unwrap();
        match (method, parts.as_slice()) {
            ("GET", ["subjects", name, "versions"]) if query.contains("deleted=true") => subjects
                .get(*name)
                .map_or_else(|| missing(40401), |_| ok(json!([1, 2]))),
            ("GET", ["subjects", name, "versions"]) => match subjects.get(*name) {
                Some(v) if !v.is_empty() => ok(json!(v.iter().collect::<Vec<_>>())),
                _ => missing(40401),
            },
            ("GET", ["subjects", name, "versions", n]) => {
                let n: i32 = n.parse().unwrap();
                if subjects.get(*name).is_some_and(|v| v.contains(&n)) {
                    ok(json!({"subject":name,"version":n,"id":n+4,"schema":SIMPLE}))
                } else {
                    missing(40402)
                }
            }
            ("DELETE", ["subjects", name]) => {
                let all = subjects
                    .get_mut(*name)
                    .map(std::mem::take)
                    .unwrap_or_default();
                ok(json!(all.into_iter().collect::<Vec<_>>()))
            }
            ("DELETE", ["subjects", name, "versions", n]) => {
                let n: i32 = n.parse().unwrap();
                if let Some(v) = subjects.get_mut(*name) {
                    v.remove(&n);
                }
                ok(json!(n))
            }
            ("POST", ["subjects", _]) => missing(40403),
            ("POST", ["subjects", "dep", "versions"]) => ok(json!({"id":5,"version":1})),
            ("POST", ["subjects", "p", "versions"]) => {
                drop(subjects);
                if counter.fetch_add(1, Ordering::SeqCst) == 0 && hold() {
                    (429, json!({"message":"busy"}).to_string(), vec![])
                } else {
                    ok(json!({"id":9,"version":1}))
                }
            }
            _ => (400, "{}".into(), vec![]),
        }
    })
    .await;
    (server, posts)
}

/// How the session learned about the dependency before the held registration.
#[derive(Clone, Copy, Debug)]
enum Known {
    /// Never read or written: only the retry's own references mention it.
    Cold,
    /// Read with get_schema.
    Read,
    /// Registered through this session, whose reply carried no writer; its
    /// own dependency `grand` is known only from that registration.
    Registered,
}

async fn prepare(c: &Client, known: Known, why: &str) {
    let step = match known {
        Known::Cold => return,
        Known::Read => call(c, "get_schema", json!({"subject":"dep","version":"1"})).await,
        Known::Registered => {
            call(
                c,
                "register_schema",
                json!({
                    "subject":"dep", "schema":DEP, "dry_run":false,
                    "references":[{"name":"grand","subject":"grand","version":1}]
                }),
            )
            .await
        }
    };
    assert_ne!(step.is_error, Some(true), "{why}: {}", text(&step));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_429_registration_is_not_retried_after_its_dependency_was_deleted() {
    let dep = [
        (json!({"subject":"dep"}), true),
        (json!({"subject":"dep","version":"1"}), true),
        // Controls: another version of the dependency stays usable.
        (json!({"subject":"dep","version":"2"}), false),
    ];
    let grand = [
        (json!({"subject":"grand"}), true),
        (json!({"subject":"grand","version":"1"}), true),
        (json!({"subject":"grand","version":"2"}), false),
    ];
    let cases = [
        (Known::Cold, &dep),
        (Known::Read, &dep),
        (Known::Registered, &dep),
        (Known::Registered, &grand),
    ];
    for (known, deletes) in cases {
        for (delete, detached) in deletes {
            let (gate, hold) = response_gate();
            let (server, posts) = registry(hold).await;
            let selection = Selection {
                brokers: Some(vec!["127.0.0.1:1".into()]),
                schema_registry: Some(server.url.clone()),
                ..Default::default()
            };
            let c = connect("", selection, Tier::Admin).await;
            let why = format!("{known:?} {delete}");
            prepare(&c, known, &why).await;
            let register = json!({
                "subject":"p", "schema":PARENT, "dry_run":false,
                "references":[{"name":"dep","subject":"dep","version":1}]
            });
            let mut args = delete.clone();
            args["dry_run"] = json!(false);
            let (registered, ()) = tokio::join!(call(&c, "register_schema", register), async {
                gate.started().await;
                let done = call(&c, "delete_schema", args).await;
                assert_ne!(done.is_error, Some(true), "{why}: {}", text(&done));
                gate.release();
            });
            let message = text(&registered);
            if *detached {
                assert_eq!(registered.is_error, Some(true), "{why}: {message}");
                let gone = delete["subject"].as_str().unwrap();
                assert!(message.contains(gone), "{why}: {message}");
                assert_eq!(posts.load(Ordering::SeqCst), 1, "{why}: retried");
            } else {
                assert_ne!(registered.is_error, Some(true), "{why}: {message}");
                let out = registered.structured_content.clone().unwrap_or(Value::Null);
                assert_eq!(out["registered"], true, "{why}: {out}");
                assert_eq!(out["id"], 9, "{why}: {out}");
                assert_eq!(posts.load(Ordering::SeqCst), 2, "{why}");
            }
        }
    }
}
