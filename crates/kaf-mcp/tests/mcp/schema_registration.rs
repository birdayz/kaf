//! A registration that returns only an ID is complete: the version is a
//! follow-up lookup. An unavailable or slow lookup leaves the version null,
//! while a reply that contradicts the registration still fails the call.
use std::time::{Duration, Instant};

use kaf_testkit::registry::{Mock, response_gate, serve_with};
use serde_json::{Value, json};

use super::{call, ok, registry_session, text};

const SCHEMA: &str = r#"{"type":"record","name":"r","fields":[]}"#;

const OTHER: &str = r#"{"type":"record","name":"other","fields":[]}"#;

/// What the follow-up lookup of the registered schema answers.
enum Followup {
    /// Waits until the test releases it (the first such lookup only), then
    /// answers with this status (200 is the registered writer).
    Stalled(Box<dyn Fn() -> bool + Send + Sync>, u16),
    Status(u16),
    /// The registered writer: the same ID, version 2.
    Found,
    /// The registered ID, but a different writer.
    Contradiction,
}

const GUID_A: &str = "0a0a0a0a-0a0a-0a0a-0a0a-0a0a0a0a0a0a";
const GUID_B: &str = "0b0b0b0b-0b0b-0b0b-0b0b-0b0b0b0b0b0b";
const DEP: &str = r#"{"type":"record","name":"dep","fields":[]}"#;
const PARENT: &str = r#"{"type":"record","name":"p","fields":[{"name":"d","type":"dep"}]}"#;

fn miss() -> (u16, String, Vec<(String, String)>) {
    (
        404,
        json!({"error_code":40403,"message":"no schema"}).to_string(),
        vec![],
    )
}

/// Registration answers with an ID only. Subject `s` (ID 12) and `p`
/// (ID 13, importing `dep`) are the ones whose follow-up lookup `followup`
/// decides; their first lookup misses, later ones are the follow-up. `t` also
/// registers as ID 12, but reports another GUID. `dep` and `other` exist.
async fn registry(followup: Followup) -> Mock {
    registry_with(followup, None, (SCHEMA, Some(GUID_A))).await
}

/// `post_hold` holds the registration POST of `s` itself; `id12` is what
/// reading ID 12 returns (writer text and GUID).
async fn registry_with(
    followup: Followup,
    post_hold: Option<Box<dyn Fn() -> bool + Send + Sync>>,
    id12: (&'static str, Option<&'static str>),
) -> Mock {
    let lookups = std::sync::Mutex::new(std::collections::HashMap::<String, usize>::new());
    serve_with(move |method, target, _, _| {
        let path = target.split('?').next().unwrap_or_default();
        let parts: Vec<&str> = path.trim_start_matches('/').split('/').collect();
        let reply = |v: Value| (200, v.to_string(), vec![]);
        let found = |name: &str, id: i32, schema: &str| {
            reply(json!({"subject":name,"version":2,"id":id,"schema":schema}))
        };
        match (method, parts.as_slice()) {
            ("POST", ["subjects", name @ ("s" | "p")]) => {
                let n = {
                    let mut seen = lookups.lock().unwrap();
                    let n = seen.entry(name.to_string()).or_default();
                    *n += 1;
                    *n
                };
                if n == 1 {
                    return miss();
                }
                let (id, schema) = if *name == "s" {
                    (12, SCHEMA)
                } else {
                    (13, PARENT)
                };
                match &followup {
                    Followup::Stalled(hold, status) => {
                        hold();
                        if *status == 200 {
                            found(name, id, schema)
                        } else {
                            (
                                *status,
                                json!({"error_code":*status as u32 * 100,"message":"no"})
                                    .to_string(),
                                vec![],
                            )
                        }
                    }
                    Followup::Status(status) => (
                        *status,
                        json!({"error_code":*status as u32 * 100,"message":"no"}).to_string(),
                        vec![],
                    ),
                    Followup::Found => found(name, id, schema),
                    Followup::Contradiction => found(name, id, OTHER),
                }
            }
            ("POST", ["subjects", "t"]) => miss(),
            // `e` is already registered: its lookup is a hit on ID 12.
            ("POST", ["subjects", "e"]) => found("e", 12, SCHEMA),
            ("POST", ["subjects", name, "versions"]) => match *name {
                "s" => {
                    if let Some(hold) = &post_hold {
                        hold();
                    }
                    reply(json!({"id":12}))
                }
                "p" => reply(json!({"id":13})),
                "t" => reply(json!({"id":12,"guid":GUID_B})),
                _ => reply(json!({"id":14})),
            },
            ("GET", ["schemas", "ids", "12"]) => {
                let mut body = json!({"schema":id12.0});
                if let Some(guid) = id12.1 {
                    body["guid"] = json!(guid);
                }
                reply(body)
            }
            // What reading and deleting the existing subjects goes through.
            ("GET", ["subjects", "s", "versions"]) => reply(json!([2])),
            ("GET", ["subjects", "s", "versions", "2"]) => found("s", 12, SCHEMA),
            ("GET", ["subjects", "dep", "versions"]) => reply(json!([1])),
            ("GET", ["subjects", "dep", "versions", "1" | "latest"]) => {
                reply(json!({"subject":"dep","version":1,"id":5,"schema":DEP}))
            }
            ("GET", ["subjects", "other", "versions"]) => reply(json!([1])),
            ("DELETE", ["subjects", "s" | "dep" | "other"]) => reply(json!([1])),
            _ => (400, "{}".into(), vec![]),
        }
    })
    .await
}

async fn register(server: &Mock) -> rmcp::model::CallToolResult {
    let c = registry_session(server).await;
    call(
        &c,
        "register_schema",
        json!({"subject":"s","schema":SCHEMA,"dry_run":false}),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_version_is_reported_when_the_follow_up_finds_it() {
    let server = registry(Followup::Found).await;
    let o = ok(&register(&server).await);
    assert_eq!(
        (
            o["registered"].clone(),
            o["id"].clone(),
            o["version"].clone()
        ),
        (json!(true), json!(12), json!(2))
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stalled_follow_up_still_returns_the_accepted_id() {
    let (gate, hold) = response_gate();
    let server = registry(Followup::Stalled(Box::new(hold), 200)).await;
    let started = Instant::now();
    let reply = register(&server).await;
    let o = ok(&reply);
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(o["registered"], true, "{o}");
    assert_eq!(o["id"], 12, "{o}");
    assert!(o["version"].is_null(), "{o}");
    gate.release();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unavailable_follow_up_leaves_the_version_null() {
    let server = registry(Followup::Status(403)).await;
    let o = ok(&register(&server).await);
    assert_eq!(
        (o["registered"].clone(), o["id"].clone()),
        (json!(true), json!(12))
    );
    assert!(o["version"].is_null(), "{o}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_contradicting_follow_up_fails_the_call() {
    let server = registry(Followup::Contradiction).await;
    let reply = register(&server).await;
    assert_eq!(reply.is_error, Some(true), "{}", text(&reply));
    assert!(reply.structured_content.is_none());
}

/// What happens through the same session while the follow-up is held.
#[derive(Clone, Copy)]
enum Disturbance {
    /// The registered subject is deleted.
    RetireRegistration,
    /// A subject the registration imports is deleted.
    RetireImport,
    /// An unrelated subject is deleted: nothing to do with the registration.
    Unrelated,
    /// Another subject reports the registered ID with a different GUID.
    DisputeId,
    /// The registered ID is read, without any GUID, as a different writer.
    ReadsOtherWriter,
    /// Control: the registered ID is read, without any GUID, as the writer.
    ReadsSameWriter,
}

impl Disturbance {
    /// What reading ID 12 returns while this happens.
    fn id12(&self) -> (&'static str, Option<&'static str>) {
        match self {
            Self::ReadsOtherWriter => (OTHER, None),
            Self::ReadsSameWriter => (SCHEMA, None),
            _ => (SCHEMA, Some(GUID_A)),
        }
    }
}

/// Registers (subject `s`, or `p` importing `dep`) with the follow-up held,
/// disturbs the session meanwhile and, if `timeout`, keeps the follow-up held
/// until the call has returned (its budget ran out); otherwise the follow-up is
/// answered with `status` right after the disturbance.
async fn held(disturbance: Disturbance, timeout: bool, status: u16) -> rmcp::model::CallToolResult {
    let (gate, hold) = response_gate();
    let server = registry_with(
        Followup::Stalled(Box::new(hold), status),
        None,
        disturbance.id12(),
    )
    .await;
    let c = registry_session(&server).await;
    let imports = matches!(disturbance, Disturbance::RetireImport);
    let args = if imports {
        json!({"subject":"p","schema":PARENT,"dry_run":false,
            "references":[{"name":"d","subject":"dep","version":1}]})
    } else {
        json!({"subject":"s","schema":SCHEMA,"dry_run":false})
    };
    if imports {
        // Read the import first, as a session that already uses it would.
        let read = call(&c, "get_schema", json!({"subject":"dep","version":"1"})).await;
        assert_ne!(read.is_error, Some(true), "{}", text(&read));
    }
    if matches!(disturbance, Disturbance::DisputeId) {
        // The session knows ID 12 under GUID A.
        let read = call(&c, "get_schema", json!({"id":12})).await;
        assert_ne!(read.is_error, Some(true), "{}", text(&read));
    }
    let (registered, gate) = tokio::join!(call(&c, "register_schema", args), async {
        gate.started().await;
        let done = match disturbance {
            Disturbance::RetireRegistration => {
                call(&c, "delete_schema", json!({"subject":"s","dry_run":false})).await
            }
            Disturbance::RetireImport => {
                call(
                    &c,
                    "delete_schema",
                    json!({"subject":"dep","dry_run":false}),
                )
                .await
            }
            Disturbance::Unrelated => {
                call(
                    &c,
                    "delete_schema",
                    json!({"subject":"other","dry_run":false}),
                )
                .await
            }
            Disturbance::DisputeId => {
                let args = json!({"subject":"t","schema":SCHEMA,"dry_run":false});
                call(&c, "register_schema", args).await
            }
            Disturbance::ReadsOtherWriter | Disturbance::ReadsSameWriter => {
                call(&c, "get_schema", json!({"id":12})).await
            }
        };
        // Registering the disputing subject is itself refused; it still
        // leaves the session's knowledge of ID 12 contradicted.
        let disputing = matches!(disturbance, Disturbance::DisputeId);
        assert_eq!(done.is_error == Some(true), disputing, "{}", text(&done));
        if timeout {
            // Held until register_schema has returned, so only its own
            // budget can end the wait.
            return Some(gate);
        }
        gate.release();
        None
    });
    if let Some(gate) = gate {
        gate.release();
    }
    registered
}

/// The call must fail naming what was retired, not just fail.
fn assert_stale(reply: &rmcp::model::CallToolResult, what: &str) {
    assert_eq!(reply.is_error, Some(true), "{}", text(reply));
    assert!(reply.structured_content.is_none());
    let message = text(reply);
    assert!(
        message.contains("conflicting writers") && message.contains(what),
        "{message}"
    );
}

fn assert_accepted(reply: &rmcp::model::CallToolResult, id: i64, version: Option<i64>) {
    let o = ok(reply);
    assert_eq!(
        (
            o["registered"].clone(),
            o["id"].clone(),
            o["version"].clone()
        ),
        (json!(true), json!(id), json!(version)),
        "{o}"
    );
}

/// How the held follow-up ends: (kept until the call returned, i.e. a real
/// timeout, reply status). A late 200 is the successful lookup of the
/// registered writer arriving after the disturbance.
const OUTCOMES: [(bool, u16); 3] = [(true, 200), (false, 403), (false, 200)];

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retired_registration_is_an_error_whatever_the_lookup_does() {
    for (timeout, status) in OUTCOMES {
        let reply = held(Disturbance::RetireRegistration, timeout, status).await;
        assert_stale(&reply, "destination s");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retired_import_is_an_error_whatever_the_lookup_does() {
    for (timeout, status) in OUTCOMES {
        let reply = held(Disturbance::RetireImport, timeout, status).await;
        assert_stale(&reply, "/subjects/dep/versions/1"); // via the reference it was read through
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_id_disputed_by_another_subject_is_an_error_even_for_a_leaf() {
    for (timeout, status) in OUTCOMES {
        let reply = held(Disturbance::DisputeId, timeout, status).await;
        assert_stale(&reply, "schema ID 12");
    }
}

/// A later read of the accepted ID as another writer contradicts the receipt
/// even though that receipt carried no document and the read no GUID.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_later_read_of_another_writer_contradicts_an_id_only_receipt() {
    for (timeout, status) in OUTCOMES {
        let reply = held(Disturbance::ReadsOtherWriter, timeout, status).await;
        assert_stale(&reply, "schema ID 12");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unrelated_changes_and_matching_reads_leave_the_accepted_id_standing() {
    for disturbance in [Disturbance::Unrelated, Disturbance::ReadsSameWriter] {
        for (timeout, status) in OUTCOMES {
            let reply = held(disturbance, timeout, status).await;
            // A late 200 is the lookup of the very writer, so it finds the
            // version; otherwise the version stays unknown.
            assert_accepted(&reply, 12, (!timeout && status == 200).then_some(2));
        }
    }
}

/// The dispute arrives while the registration POST itself is held, before any
/// receipt or lease exists: the ID can no longer be reported as accepted.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_id_disputed_before_the_registration_reply_is_an_error() {
    for (timeout, status) in [(true, 200), (false, 403)] {
        let (post, hold_post) = response_gate();
        let (follow, hold_follow) = response_gate();
        let server = registry_with(
            Followup::Stalled(Box::new(hold_follow), status),
            Some(Box::new(hold_post)),
            (SCHEMA, Some(GUID_A)),
        )
        .await;
        let c = registry_session(&server).await;
        let read = call(&c, "get_schema", json!({"id":12})).await;
        assert_ne!(read.is_error, Some(true), "{}", text(&read));
        let register = json!({"subject":"s","schema":SCHEMA,"dry_run":false});
        let (registered, follow) = tokio::join!(call(&c, "register_schema", register), async {
            post.started().await;
            let args = json!({"subject":"t","schema":SCHEMA,"dry_run":false});
            let disputing = call(&c, "register_schema", args).await;
            assert_eq!(disputing.is_error, Some(true), "{}", text(&disputing));
            post.release();
            // The lookup may never happen (the dispute is already known), so
            // do not wait for it: if it does, it stays held until the call
            // has returned.
            timeout.then_some(follow)
        });
        if let Some(follow) = follow {
            follow.release();
        }
        assert_stale(&registered, "schema ID 12");
    }
}

/// Finding the schema already registered must not report an ID that another
/// subject's contradictory registration has disputed, until the ID has been
/// read afresh. Neither a dry run nor a real call registers anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_existing_schema_on_a_disputed_id_is_reported_only_after_a_fresh_read() {
    let server = registry(Followup::Found).await;
    let c = registry_session(&server).await;
    let existing = |dry_run: bool| json!({"subject":"e","schema":SCHEMA,"dry_run":dry_run});
    // Control: before any dispute the lookup hit is reported.
    let o = ok(&call(&c, "register_schema", existing(false)).await);
    assert_eq!(
        (
            o["already_registered"].clone(),
            o["id"].clone(),
            o["version"].clone()
        ),
        (json!(true), json!(12), json!(2)),
        "{o}"
    );
    // The session knows ID 12 under GUID A; subject t then reports it under GUID B.
    let read = call(&c, "get_schema", json!({"id":12})).await;
    assert_ne!(read.is_error, Some(true), "{}", text(&read));
    let args = json!({"subject":"t","schema":SCHEMA,"dry_run":false});
    let disputing = call(&c, "register_schema", args).await;
    assert_eq!(disputing.is_error, Some(true), "{}", text(&disputing));
    for dry_run in [true, false] {
        let reply = call(&c, "register_schema", existing(dry_run)).await;
        assert_stale(&reply, "schema ID 12");
    }
    assert_eq!(server.recorded.count("POST", "/subjects/e/versions"), 0);
    // A fresh read of the ID agrees with the registry again: the hit stands.
    let read = call(&c, "get_schema", json!({"id":12})).await;
    assert_ne!(read.is_error, Some(true), "{}", text(&read));
    for dry_run in [true, false] {
        let o = ok(&call(&c, "register_schema", existing(dry_run)).await);
        assert_eq!(
            (
                o["already_registered"].clone(),
                o["id"].clone(),
                o["version"].clone()
            ),
            (json!(true), json!(12), json!(2)),
            "{o}"
        );
    }
    assert_eq!(server.recorded.count("POST", "/subjects/e/versions"), 0);
}
