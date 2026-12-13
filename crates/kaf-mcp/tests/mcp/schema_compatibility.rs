//! check_compatibility compares against the subject's latest version, so its
//! verdict must be the last registry call: waiting on the optional level
//! first means another call through the same session cannot make it stale.
use std::sync::Mutex;

use kaf_mcp::{Selection, Tier};
use kaf_testkit::registry::{Mock, response_gate, serve_with};
use serde_json::{Value, json};

use super::{Client, call, connect, text};

const V1: &str = r#"{"type":"record","name":"r","fields":[{"name":"a","type":"string"}]}"#;
const V2: &str = r#"{"type":"record","name":"r","fields":[{"name":"a","type":"string"},{"name":"b","type":"int"}]}"#;

/// How the registry answers the compatibility level.
#[derive(Clone, Copy)]
enum Level {
    /// Configured: 200 with the level (held by the gate on the first read).
    Configured,
    /// No override anywhere (40408) or no permission (403): unreadable.
    Unreadable(u16, u32),
}

fn body(status: u16, v: Value) -> (u16, String, Vec<(String, String)>) {
    (status, v.to_string(), vec![])
}

/// Subject `s` starts with version 1. Registering adds version 2. The
/// compatibility verdict against latest depends on the current head: the
/// candidate (V2) is compatible with version 1 but not with itself.
async fn registry(level: Level, hold: impl Fn() -> bool + Send + Sync + 'static) -> Mock {
    let versions = Mutex::new(vec![1]);
    serve_with(move |method, target, _, _| {
        let path = target.split('?').next().unwrap_or_default();
        let mut v = versions.lock().unwrap();
        let head = *v.last().unwrap();
        let schema = |n: i32| if n == 1 { V1 } else { V2 };
        match (method, path) {
            ("GET", "/config/s") | ("GET", "/config") => {
                drop(v);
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
            ("GET", "/subjects/s/versions") => body(200, json!(v.clone())),
            ("GET", "/subjects/s/versions/latest") => body(
                200,
                json!({"subject":"s","version":head,"id":head+10,"schema":schema(head)}),
            ),
            ("GET", p) if p.starts_with("/subjects/s/versions/") => {
                let n: i32 = p.rsplit('/').next().unwrap().parse().unwrap_or(0);
                if v.contains(&n) {
                    body(
                        200,
                        json!({"subject":"s","version":n,"id":n+10,"schema":schema(n)}),
                    )
                } else {
                    body(404, json!({"error_code":40402,"message":"no version"}))
                }
            }
            ("POST", "/subjects/s") => body(404, json!({"error_code":40403,"message":"no schema"})),
            ("POST", "/subjects/s/versions") => {
                v.push(2);
                body(200, json!({"id":12,"version":2}))
            }
            ("POST", p) if p.starts_with("/compatibility/subjects/s/versions/") => {
                // Compatible only while the head is still version 1.
                if head == 1 {
                    body(200, json!({"is_compatible":true}))
                } else {
                    body(
                        200,
                        json!({"is_compatible":false,"messages":["head is version 2"]}),
                    )
                }
            }
            ("POST", p) if p.starts_with("/compatibility/") => body(
                404,
                json!({"error_code":40401,"message":"Subject not found"}),
            ),
            _ => body(
                404,
                json!({"error_code":404,"message":"HTTP 404 Not Found"}),
            ),
        }
    })
    .await
}

async fn session(server: &Mock) -> Client {
    connect(
        "",
        Selection {
            brokers: Some(vec!["127.0.0.1:1".into()]),
            schema_registry: Some(server.url.clone()),
            ..Default::default()
        },
        Tier::Admin,
    )
    .await
}

fn out(r: &rmcp::model::CallToolResult) -> Value {
    r.structured_content.clone().unwrap_or(Value::Null)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_level_read_cannot_leave_a_stale_latest_verdict() {
    let (gate, hold) = response_gate();
    let server = registry(Level::Configured, hold).await;
    let c = session(&server).await;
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
    assert_ne!(checked.is_error, Some(true), "{}", text(&checked));
    let o = out(&checked);
    // The verdict is about version 2, the head after the held read, not
    // about version 1 as it was when the call started.
    assert_eq!(o["compatible"], false, "{o}");
    assert_eq!(o["level"], "BACKWARD", "{o}");
    assert!(o["messages"].to_string().contains("version 2"), "{o}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_verdict_is_still_given_without_a_readable_level() {
    // Positive control first: with no concurrent change latest is version 1.
    for (status, code) in [(404, 40408), (403, 40301), (500, 50001)] {
        let server = registry(Level::Unreadable(status, code), || false).await;
        let c = session(&server).await;
        let r = call(
            &c,
            "check_compatibility",
            json!({"subject":"s","schema":V2}),
        )
        .await;
        assert_ne!(r.is_error, Some(true), "{status}: {}", text(&r));
        let o = out(&r);
        assert_eq!(o["compatible"], true, "{status}: {o}");
        assert!(o["level"].is_null(), "{status}: {o}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_subject_without_versions_still_explains_itself() {
    let server = registry(Level::Configured, || false).await;
    let c = session(&server).await;
    let r = call(
        &c,
        "check_compatibility",
        json!({"subject":"nothing","schema":V2}),
    )
    .await;
    assert_eq!(r.is_error, Some(true), "{}", text(&r));
    assert!(text(&r).contains("register_schema"), "{}", text(&r));
}
