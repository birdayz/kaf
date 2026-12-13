//! A registration held on a 429 must not be retried once another call through
//! the same MCP session has deleted a schema it refers to, directly or through
//! a dependency. The registry is the session's one shared client, so the delete
//! is visible to the retry.
use std::collections::{BTreeSet, HashMap};
use std::sync::Mutex;

use kaf_mcp::{Selection, Tier};
use kaf_testkit::registry::{Mock, response_gate, serve_with};
use serde_json::{Value, json};

use super::{Client, call, connect, text};

const GUID: &str = "face0000-0000-0000-0000-000000000001";
const OTHER_GUID: &str = "face0000-0000-0000-0000-000000000002";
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

// A registry where `dep` (ID 5, GUID `GUID` for version 1) and `grand` have
// versions 1 and 2. `hold` is true for the one parent registration that is
// answered with a 429; any other gets `reply`. Registering `dep` is answered
// with an ID and a version only, as a registry that does not echo the writer
// does. Count parent registrations with `recorded.count("POST", ...)`.
async fn registry(hold: impl Fn() -> bool + Send + Sync + 'static, reply: Value) -> Mock {
    let active = Mutex::new(HashMap::from([
        ("dep".to_string(), BTreeSet::from([1, 2])),
        ("grand".to_string(), BTreeSet::from([1, 2])),
    ]));
    serve_with(move |method, target, _, _| {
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
                    ok(json!({"subject":name,"version":n,"id":n+4,"guid":GUID,"schema":SIMPLE}))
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
                if hold() {
                    (429, json!({"message":"busy"}).to_string(), vec![])
                } else {
                    ok(reply.clone())
                }
            }
            _ => (400, "{}".into(), vec![]),
        }
    })
    .await
}

async fn session(server: &Mock) -> Client {
    let selection = Selection {
        brokers: Some(vec!["127.0.0.1:1".into()]),
        schema_registry: Some(server.url.clone()),
        ..Default::default()
    };
    connect("", selection, Tier::Admin).await
}

fn parent() -> Value {
    json!({
        "subject":"p", "schema":PARENT, "dry_run":false,
        "references":[{"name":"dep","subject":"dep","version":1}]
    })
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
    /// Another version of the dependency, which the parent does not use.
    OtherVersion,
}

async fn prepare(c: &Client, known: Known, why: &str) {
    let step = match known {
        Known::Cold => return,
        Known::Read => call(c, "get_schema", json!({"subject":"dep","version":"1"})).await,
        Known::OtherVersion => call(c, "get_schema", json!({"subject":"dep","version":"2"})).await,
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

// (arguments of delete_schema, the subject the retry must name when it is
// refused, `None` when the retry goes ahead).
type Deletes<'a> = &'a [(Value, Option<&'a str>)];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_429_registration_is_not_retried_after_its_dependency_was_deleted() {
    let dep = [
        (json!({"subject":"dep"}), Some("dep")),
        (json!({"subject":"dep","version":"1"}), Some("dep")),
        // Controls: another version of the dependency stays usable.
        (json!({"subject":"dep","version":"2"}), None),
    ];
    let grand = [
        (json!({"subject":"grand"}), Some("grand")),
        (json!({"subject":"grand","version":"1"}), Some("grand")),
        (json!({"subject":"grand","version":"2"}), None),
    ];
    // A dependency first read or registered while the parent waits has an
    // expanded graph the pending attempt never checked: it is refused,
    // whatever happens to its child. Learning another version changes nothing.
    let learned = [
        (json!({"subject":"grand"}), Some("dep")),
        (json!({"subject":"grand","version":"1"}), Some("dep")),
        (json!({"subject":"grand","version":"2"}), Some("dep")),
    ];
    let unrelated = [
        (json!({"subject":"grand"}), None),
        (json!({"subject":"grand","version":"1"}), None),
    ];
    // (known before the registration, learned while it is held, deletions)
    let cases: [(Known, Known, Deletes<'_>); 7] = [
        (Known::Cold, Known::Cold, &dep),
        (Known::Read, Known::Cold, &dep),
        (Known::Registered, Known::Cold, &dep),
        (Known::Registered, Known::Cold, &grand),
        (Known::Cold, Known::Read, &learned),
        (Known::Cold, Known::Registered, &learned),
        (Known::Cold, Known::OtherVersion, &unrelated),
    ];
    for (before, during, deletes) in cases {
        for (delete, refused) in deletes {
            let (gate, hold) = response_gate();
            let server = registry(hold, json!({"id":9,"version":1})).await;
            let c = session(&server).await;
            let why = format!("{before:?}/{during:?} {delete}");
            prepare(&c, before, &why).await;
            let mut args = delete.clone();
            args["dry_run"] = json!(false);
            let (registered, ()) = tokio::join!(call(&c, "register_schema", parent()), async {
                gate.started().await;
                prepare(&c, during, &why).await;
                let done = call(&c, "delete_schema", args).await;
                assert_ne!(done.is_error, Some(true), "{why}: {}", text(&done));
                gate.release();
            });
            let message = text(&registered);
            let posts = server.recorded.count("POST", "/subjects/p/versions");
            if let Some(gone) = refused {
                assert_eq!(registered.is_error, Some(true), "{why}: {message}");
                assert!(message.contains(gone), "{why}: {message}");
                assert_eq!(posts, 1, "{why}: retried");
            } else {
                assert_ne!(registered.is_error, Some(true), "{why}: {message}");
                let out = registered.structured_content.clone().unwrap_or(Value::Null);
                assert_eq!(out["registered"], true, "{why}: {out}");
                assert_eq!(out["id"], 9, "{why}: {out}");
                assert_eq!(posts, 2, "{why}");
            }
        }
    }
}

/// The parent's own ID and GUID must differ from those of a dependency the
/// session has read, whichever the registry reports.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_parent_cannot_reuse_the_id_or_guid_of_a_dependency_read_in_the_session() {
    for (reply, accepted) in [
        (json!({"id":9,"version":1}), true),
        (json!({"id":9,"version":1,"guid":OTHER_GUID}), true),
        (json!({"id":5,"version":1}), false),
        (json!({"id":9,"version":1,"guid":GUID}), false),
    ] {
        let server = registry(|| false, reply.clone()).await;
        let c = session(&server).await;
        prepare(&c, Known::Read, "read").await;
        let registered = call(&c, "register_schema", parent()).await;
        let message = text(&registered);
        if accepted {
            let out = registered.structured_content.clone().unwrap_or(Value::Null);
            assert_eq!(out["registered"], true, "{reply}: {message}");
            assert_eq!(out["id"], 9, "{reply}: {out}");
        } else {
            assert_eq!(registered.is_error, Some(true), "{reply}: {message}");
            assert!(
                message.contains("conflicting writers"),
                "{reply}: {message}"
            );
        }
        assert_eq!(
            server.recorded.count("POST", "/subjects/p/versions"),
            1,
            "{reply}"
        );
    }
}
