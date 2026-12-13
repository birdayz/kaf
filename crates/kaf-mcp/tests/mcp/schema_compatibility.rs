//! check_compatibility compares against the subject's latest version, so its
//! verdict must be the last registry call: waiting on the optional level
//! first means another call through the same session cannot make it stale.
//! The level is only informational and has a small budget of its own.
use std::sync::Mutex;
use std::time::{Duration, Instant};

use kaf_testkit::registry::{Mock, response_gate, serve_with};
use serde_json::{Value, json};

use super::{call, ok, registry_session, text};

const V2: &str = r#"{"type":"record","name":"r","fields":[{"name":"a","type":"string"},{"name":"b","type":"int"}]}"#;

/// How the registry answers the compatibility level.
#[derive(Clone, Copy)]
enum Level {
    /// 200 with the level. The gate may hold the read.
    Configured,
    /// An error status and registry error code.
    Unreadable(u16, u32),
}

fn body(status: u16, v: Value) -> (u16, String, Vec<(String, String)>) {
    (status, v.to_string(), vec![])
}

/// Subject `s` is never read as a whole: the fake models only whether the
/// session has registered a new head, serves the routes the tools use, and
/// answers any other request with a 400 the tests would notice.
async fn registry(level: Level, hold: impl Fn() -> bool + Send + Sync + 'static) -> Mock {
    let registered = Mutex::new(false);
    serve_with(move |method, target, _, _| {
        let path = target.split('?').next().unwrap_or_default();
        let mut registered = registered.lock().unwrap();
        match (method, path) {
            ("GET", "/config/s" | "/config") => {
                drop(registered);
                match level {
                    Level::Configured => {
                        hold();
                        body(200, json!({"compatibilityLevel":"BACKWARD"}))
                    }
                    Level::Unreadable(status, code) => {
                        body(status, json!({"error_code":code,"message":"no level"}))
                    }
                }
            }
            ("POST", "/subjects/s") => body(404, json!({"error_code":40403,"message":"no schema"})),
            ("POST", "/subjects/s/versions") => {
                *registered = true;
                body(200, json!({"id":12,"version":2}))
            }
            // V2 is compatible with the original head, not with itself.
            ("POST", "/compatibility/subjects/s/versions/latest") => {
                if *registered {
                    body(
                        200,
                        json!({"is_compatible":false,"messages":["head is version 2"]}),
                    )
                } else {
                    body(200, json!({"is_compatible":true}))
                }
            }
            ("POST", p) if p.starts_with("/compatibility/") => body(
                404,
                json!({"error_code":40401,"message":"Subject not found"}),
            ),
            _ => (400, "{}".into(), vec![]),
        }
    })
    .await
}

fn only_expected_requests(server: &Mock) {
    let seen = server.recorded.requests.lock().unwrap();
    assert!(
        !seen.iter().any(|r| r.starts_with("GET /subjects")),
        "unexpected subject reads: {seen:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_level_read_cannot_leave_a_stale_latest_verdict() {
    let (gate, hold) = response_gate();
    let server = registry(Level::Configured, hold).await;
    let c = registry_session(&server).await;
    let check = json!({"subject":"s","schema":V2});
    let (checked, ()) = tokio::join!(call(&c, "check_compatibility", check), async {
        gate.started().await;
        // Another call through the same session replaces latest meanwhile.
        let done = call(
            &c,
            "register_schema",
            json!({"subject":"s","schema":V2,"dry_run":false}),
        )
        .await;
        assert_ne!(done.is_error, Some(true), "{}", text(&done));
        gate.release();
    });
    let o = ok(&checked);
    // The verdict is about the head after the held read, not as it was when
    // the call started.
    assert_eq!(o["compatible"], false, "{o}");
    assert_eq!(o["level"], "BACKWARD", "{o}");
    assert!(o["messages"].to_string().contains("version 2"), "{o}");
    only_expected_requests(&server);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stalled_level_read_costs_only_its_budget_not_the_verdict() {
    // The level read never answers within the tool's budget; the verdict
    // endpoint is responsive.
    let (gate, hold) = response_gate();
    let server = registry(Level::Configured, hold).await;
    let c = registry_session(&server).await;
    let started = Instant::now();
    let r = call(
        &c,
        "check_compatibility",
        json!({"subject":"s","schema":V2}),
    )
    .await;
    let o = ok(&r);
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(o["compatible"], true, "{o}");
    assert!(o["level"].is_null(), "{o}");
    gate.release();
    only_expected_requests(&server);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_verdict_is_still_given_without_a_readable_level() {
    for (status, code) in [(404, 40408), (403, 40301), (500, 50001)] {
        let server = registry(Level::Unreadable(status, code), || false).await;
        let c = registry_session(&server).await;
        let r = call(
            &c,
            "check_compatibility",
            json!({"subject":"s","schema":V2}),
        )
        .await;
        let o = ok(&r);
        assert_eq!(o["compatible"], true, "{status}: {o}");
        assert!(o["level"].is_null(), "{status}: {o}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subject_without_versions_still_explains_itself() {
    let server = registry(Level::Configured, || false).await;
    let c = registry_session(&server).await;
    let r = call(
        &c,
        "check_compatibility",
        json!({"subject":"nothing","schema":V2}),
    )
    .await;
    assert_eq!(r.is_error, Some(true), "{}", text(&r));
    assert!(text(&r).contains("register_schema"), "{}", text(&r));
}
