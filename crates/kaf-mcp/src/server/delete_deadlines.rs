//! delete_schema under deadlines, through a real client over a duplex pipe.
//! Deadlines run at a tenth of their length (the reserves stay in proportion):
//! the call ends its own steps before the tool deadline, keeps the receipt of a
//! completed soft delete, and tells a DELETE never sent from one that may have
//! been applied.
use std::collections::BTreeSet;
use std::sync::Mutex;

use kaf_core::config::Config;
use kaf_testkit::registry::{
    Mock, Response, response_gate, serve_with, stall_reply, stalled_body_reply,
};
use rmcp::model::{CallToolRequestParams, CallToolResult};
use rmcp::service::RunningService;
use rmcp::{RoleClient, ServiceExt};
use serde_json::{Value, json};

use super::KafServer;
use crate::Options;
use crate::access::Tier;
use crate::scope::Selection;

type Client = RunningService<RoleClient, ()>;

async fn session(m: &Mock) -> Client {
    let cfg = format!(
        "current-cluster: dev\nclusters:\n  - name: dev\n    brokers: ['127.0.0.1:1']\n    schema-registry-url: '{}'\n",
        m.url
    );
    let server = KafServer::new(
        &Config::parse(&cfg).unwrap(),
        &Selection::default(),
        Options {
            tier: Some(Tier::Admin),
            audit_log: None,
        },
    )
    .unwrap()
    .with_time_scale(10);
    let (server_io, client_io) = tokio::io::duplex(1 << 16);
    tokio::spawn(async move {
        if let Ok(running) = server.serve(server_io).await {
            let _ = running.waiting().await;
        }
    });
    ().serve(client_io).await.unwrap()
}

async fn delete(c: &Client, args: Value) -> CallToolResult {
    let Value::Object(args) = args else {
        panic!("object")
    };
    c.call_tool(CallToolRequestParams::new("delete_schema").with_arguments(args))
        .await
        .unwrap()
}

fn text(r: &CallToolResult) -> String {
    r.content
        .iter()
        .filter_map(|c| c.as_text().map(|t| t.text.clone()))
        .collect()
}

/// Request lines (method, target, version) in arrival order.
fn trace(m: &Mock) -> Vec<String> {
    m.recorded
        .requests
        .lock()
        .unwrap()
        .iter()
        .map(|r| r.lines().next().unwrap_or_default().to_string())
        .collect()
}

const HISTORY: &str = "GET /subjects/orders/versions?deleted=true HTTP/1.1";
const ACTIVE: &str = "GET /subjects/orders/versions HTTP/1.1";
const SOFT_2: &str = "DELETE /subjects/orders/versions/2 HTTP/1.1";
const PURGE_2: &str = "DELETE /subjects/orders/versions/2?permanent=true HTTP/1.1";

/// Versions 1 and 2 active. A soft DELETE of 2 succeeds; `purge` answers the
/// permanent one.
async fn registry(purge: impl Fn() -> Response + Send + Sync + 'static) -> Mock {
    serve_with(move |method, target, _, _| match (method, target) {
        ("GET", _) => (200, "[1,2]".into(), vec![]),
        ("DELETE", t) if t.contains("permanent=true") => purge(),
        _ => (200, "2".into(), vec![]),
    })
    .await
}

fn purge_latest() -> Value {
    json!({"subject": ":.:orders", "version": "latest", "permanent": true, "dry_run": false})
}

/// The soft delete is confirmed and the purge is still pending when the
/// call's budget ends: the error has the receipt and the recovery preview, not
/// the generic outer timeout.
#[tokio::test]
async fn a_pending_purge_keeps_the_soft_receipt() {
    let m = registry(stall_reply).await;
    let t = text(&delete(&session(&m).await, purge_latest()).await);
    assert!(
        t.contains("versions 2 was confirmed earlier in this call"),
        "{t}"
    );
    assert!(t.contains("dry_run=true"), "{t}");
    assert!(!t.contains("did not finish within"), "{t}");
    assert_eq!(trace(&m), [HISTORY, ACTIVE, SOFT_2, PURGE_2]);
}

/// A refusal of the purge (headers arrived, body stalls) is still a refusal
/// and keeps the receipt of the soft step.
#[tokio::test]
async fn a_refused_purge_with_a_stalled_body_keeps_the_receipt() {
    let m =
        registry(|| stalled_body_reply(403, r#"{"error_code":40301,"message":"denied"}"#)).await;
    let t = text(&delete(&session(&m).await, purge_latest()).await);
    assert!(t.contains("403"), "{t}");
    assert!(
        t.contains("versions 2 was confirmed earlier in this call"),
        "{t}"
    );
    assert!(
        !t.contains("may have been applied") && !t.contains("ran out of time"),
        "{t}"
    );
    assert!(!t.contains("retry"), "{t}");
    assert_eq!(trace(&m), [HISTORY, ACTIVE, SOFT_2, PURGE_2]);
}

/// A DELETE queued behind another one of the same subject is never sent when
/// the budget ends: nothing changed, and the caller is told so.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_queued_delete_that_times_out_was_not_sent() {
    let (held, hold) = response_gate();
    let m = serve_with(move |method, _, _, _| match method {
        "GET" => (200, "[1,2]".into(), vec![]),
        _ => {
            hold();
            (200, "2".into(), vec![])
        }
    })
    .await;
    let c = session(&m).await;
    let args = json!({"subject": ":.:orders", "version": "latest", "dry_run": false});
    let (_, second) = tokio::join!(delete(&c, args.clone()), async {
        held.started().await;
        let second = delete(&c, args.clone()).await;
        held.release();
        second
    });
    let t = text(&second);
    assert_eq!(second.is_error, Some(true), "{t}");
    assert!(t.contains("before sending the DELETE"), "{t}");
    assert!(!t.contains("may have been applied"), "{t}");
    let deletes: Vec<String> = trace(&m)
        .into_iter()
        .filter(|l| l.starts_with("DELETE"))
        .collect();
    assert_eq!(deletes, [SOFT_2]);
}

/// After a purge that never completed, the recommended preview (permanent,
/// dry run, no version) lists the soft-deleted version; the active-only
/// preview does not. Only the two reads each, no DELETE.
#[tokio::test]
async fn the_recovery_preview_lists_what_a_partial_purge_left() {
    let active = Mutex::new(BTreeSet::from([1, 2]));
    let soft = Mutex::new(BTreeSet::new());
    let m = serve_with(move |method, target, _, _| {
        let mut active = active.lock().unwrap();
        let mut soft = soft.lock().unwrap();
        match (method, target) {
            ("GET", t) if t.contains("deleted=true") => {
                let all: BTreeSet<i32> = active.union(&soft).copied().collect();
                (200, json!(all).to_string(), vec![])
            }
            ("GET", _) => (200, json!(*active).to_string(), vec![]),
            ("DELETE", t) if t.contains("permanent=true") => stall_reply(),
            _ => {
                active.remove(&2);
                soft.insert(2);
                (200, "2".into(), vec![])
            }
        }
    })
    .await;
    let c = session(&m).await;
    let failed = delete(&c, purge_latest()).await;
    assert_eq!(failed.is_error, Some(true), "{}", text(&failed));
    let mark = trace(&m).len();

    let all = delete(&c, json!({"subject": ":.:orders", "permanent": true})).await;
    assert_eq!(
        all.structured_content.as_ref().unwrap()["versions"],
        json!([1, 2])
    );
    assert_eq!(all.structured_content.as_ref().unwrap()["deleted"], false);
    let only_active = delete(&c, json!({"subject": ":.:orders"})).await;
    assert_eq!(
        only_active.structured_content.as_ref().unwrap()["versions"],
        json!([1])
    );
    assert_eq!(trace(&m)[mark..], [HISTORY, ACTIVE, HISTORY, ACTIVE]);
}

/// A purge target that does not exist is looked up in the inclusive preview,
/// which still works when every remaining version is soft-deleted.
#[tokio::test]
async fn a_missing_purge_target_points_to_the_inclusive_preview() {
    let m = serve_with(|method, target, _, _| match (method, target) {
        ("GET", t) if t.contains("deleted=true") => (200, "[1,2]".into(), vec![]),
        ("GET", _) => (
            404,
            r#"{"error_code":40401,"message":"Subject not found"}"#.into(),
            vec![],
        ),
        _ => (500, "no DELETE expected".into(), vec![]),
    })
    .await;
    let reply = delete(
        &session(&m).await,
        json!({"subject": ":.:orders", "version": "9", "permanent": true, "dry_run": false}),
    )
    .await;
    let t = text(&reply);
    assert_eq!(reply.is_error, Some(true), "{t}");
    assert!(t.contains("has no version 9"), "{t}");
    assert!(t.contains("permanent=true, dry_run=true"), "{t}");
    assert!(!t.contains("get_schema"), "{t}");
    assert_eq!(trace(&m), [HISTORY, ACTIVE]);
}
