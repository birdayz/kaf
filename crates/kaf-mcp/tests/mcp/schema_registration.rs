//! A registration that returns only an ID is complete: the version is a
//! follow-up lookup. An unavailable or slow lookup leaves the version null,
//! while a reply that contradicts the registration still fails the call.
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use kaf_testkit::registry::{Mock, response_gate, serve_with};
use serde_json::{Value, json};

use super::{call, ok, registry_session, text};

const SCHEMA: &str = r#"{"type":"record","name":"r","fields":[]}"#;

const OTHER: &str = r#"{"type":"record","name":"other","fields":[]}"#;

/// What the follow-up lookup of the registered schema answers.
enum Followup {
    /// Waits until the test releases it (the first such lookup only).
    Stalled(Box<dyn Fn() -> bool + Send + Sync>),
    Status(u16),
    /// The registered writer: the same ID, version 2.
    Found,
    /// The registered ID, but a different writer.
    Contradiction,
}

/// The first lookup misses (nothing registered yet), registration answers
/// with an ID only, and every later lookup is the follow-up.
async fn registry(followup: Followup) -> Mock {
    let lookups = AtomicUsize::new(0);
    serve_with(move |method, path, _, _| {
        let reply = |v: Value| (200, v.to_string(), vec![]);
        match (method, path) {
            ("POST", "/subjects/s") => {
                if lookups.fetch_add(1, Ordering::SeqCst) == 0 {
                    return (
                        404,
                        json!({"error_code":40403,"message":"no schema"}).to_string(),
                        vec![],
                    );
                }
                let found = |schema: &str| {
                    reply(json!({"subject":"s","version":2,"id":12,"schema":schema}))
                };
                match &followup {
                    Followup::Stalled(hold) => {
                        hold();
                        found(SCHEMA)
                    }
                    Followup::Status(status) => (
                        *status,
                        json!({"error_code":*status as u32 * 100,"message":"no"}).to_string(),
                        vec![],
                    ),
                    Followup::Found => found(SCHEMA),
                    Followup::Contradiction => found(OTHER),
                }
            }
            ("POST", "/subjects/s/versions") => reply(json!({"id":12})),
            // What deleting the registered subject through the session reads.
            ("GET", "/subjects/s/versions" | "/subjects/s/versions?deleted=true") => {
                reply(json!([2]))
            }
            ("GET", "/subjects/s/versions/2") => {
                reply(json!({"subject":"s","version":2,"id":12,"schema":SCHEMA}))
            }
            ("DELETE", "/subjects/s") => reply(json!([2])),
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
    let server = registry(Followup::Stalled(Box::new(hold))).await;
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

/// While the version lookup is held, another call through the same session
/// retires what was just registered. The slow lookup may not turn that into a
/// successful registration.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_registration_retired_during_a_stalled_follow_up_is_an_error() {
    let (gate, hold) = response_gate();
    let server = registry(Followup::Stalled(Box::new(hold))).await;
    let c = registry_session(&server).await;
    let register = json!({"subject":"s","schema":SCHEMA,"dry_run":false});
    let (registered, ()) = tokio::join!(call(&c, "register_schema", register), async {
        gate.started().await;
        let deleted = call(&c, "delete_schema", json!({"subject":"s","dry_run":false})).await;
        assert_ne!(deleted.is_error, Some(true), "{}", text(&deleted));
        gate.release();
    });
    assert_eq!(registered.is_error, Some(true), "{}", text(&registered));
    assert!(registered.structured_content.is_none());
}
