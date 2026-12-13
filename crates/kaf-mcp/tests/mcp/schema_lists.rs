//! A missing list is not an empty list. A malformed one is never a set of
//! deletion targets, even in a dry run.
use super::*;
use kaf_testkit::registry::{route, serve, serve_with};

const OWNERS: &str = "/schemas/ids/7/versions";
const VERSIONS: &str = "/subjects/orders/versions";
const SCHEMA: &str = r#"{"subject":"orders","id":7,"version":1,"schema":"\"int\""}"#;

fn assert_invalid(reply: &CallToolResult) {
    assert_eq!(reply.is_error, Some(true), "{}", text(reply));
    assert!(
        text(reply).contains("positive subject version"),
        "{}",
        text(reply)
    );
    assert!(reply.structured_content.is_none());
}

#[tokio::test]
async fn mixed_lists_fail_in_both_lookup_directions() {
    for number in [0, -1] {
        let owners =
            json!([{"subject":"orders","version":1}, {"subject":"other","version":number}]);
        let server = serve(vec![
            route("GET", "/schemas/ids/7", 200, SCHEMA),
            route("GET", OWNERS, 200, &owners.to_string()),
            route("GET", "/subjects/orders/versions/latest", 200, SCHEMA),
            route("GET", VERSIONS, 200, &json!([1, number]).to_string()),
        ])
        .await;
        let c = registry_session(&server).await;
        for query in [json!({"id":7}), json!({"subject":"orders"})] {
            assert_invalid(&call(&c, "get_schema", query).await);
        }
        assert_eq!(server.recorded.count("GET", OWNERS), 1);
        assert_eq!(server.recorded.count("GET", VERSIONS), 1);
    }
}

#[tokio::test]
async fn an_unavailable_list_does_not_hide_the_writer_or_claim_zero_results() {
    // Owners may be empty; the version list of a subject just read has it.
    let denied = r#"{"error_code":40301}"#;
    for (status, owners, versions) in [(403, denied, denied), (200, "[]", "[1]")] {
        let server = serve(vec![
            route("GET", "/schemas/ids/7", 200, SCHEMA),
            route("GET", OWNERS, status, owners),
            route("GET", "/subjects/orders/versions/latest", 200, SCHEMA),
            route("GET", VERSIONS, status, versions),
        ])
        .await;
        let c = registry_session(&server).await;
        for (query, field) in [
            (json!({"id":7}), "used_by"),
            (json!({"subject":"orders"}), "versions"),
        ] {
            let reply = call(&c, "get_schema", query).await;
            let data = ok(&reply);
            assert_eq!(data["schema"], r#""int""#);
            // The list that was not asked for is present and null, never [].
            let other = if field == "used_by" {
                "versions"
            } else {
                "used_by"
            };
            assert_eq!(data.get(other), Some(&Value::Null), "{other}: {data}");
            assert_eq!(
                data.get(field),
                Some(&if status == 403 {
                    Value::Null
                } else if field == "versions" {
                    json!([1])
                } else {
                    json!([])
                })
            );
            assert_eq!(
                text(&reply).contains("list unavailable"),
                status == 403,
                "{}",
                text(&reply)
            );
        }
    }
}

#[tokio::test]
async fn owner_token_refresh_failure_preserves_the_writer() {
    let mut tokens = route(
        "POST",
        "/token",
        200,
        r#"{"access_token":"test-token","token_type":"Bearer","expires_in":3600}"#,
    );
    tokens
        .responses
        .push_back((400, r#"{"error":"invalid_client"}"#.into(), vec![]));
    let idp = serve(vec![tokens]).await;
    let server = serve(vec![
        route("GET", "/schemas/ids/7", 200, SCHEMA),
        route(
            "GET",
            OWNERS,
            401,
            r#"{"error_code":40101,"message":"expired"}"#,
        ),
    ])
    .await;
    let config = json!({
        "current-cluster": "dev",
        "clusters": [{
            "name": "dev", "brokers": ["127.0.0.1:1"], "schema-registry-url": server.url,
            "schema-registry": {"auth":"oauth", "client-id":"test", "client-secret":"fixture",
                                "token-url": format!("{}/token", idp.url)}
        }]
    });
    let c = connect(&config.to_string(), Selection::default(), Tier::Read).await;
    let reply = call(&c, "get_schema", json!({"id":7})).await;
    let data = ok(&reply);
    assert_eq!(data["schema"], r#""int""#);
    for field in ["versions", "used_by"] {
        assert_eq!(data.get(field), Some(&Value::Null), "{data}");
    }
    assert!(
        text(&reply).contains("list unavailable"),
        "{}",
        text(&reply)
    );
    assert_eq!(idp.recorded.count("POST", "/token"), 2);
    assert_eq!(
        first_lines(&server),
        [
            "GET /schemas/ids/7 HTTP/1.1",
            "GET /schemas/ids/7/versions HTTP/1.1"
        ]
    );
}

/// A list that stalls costs its small budget, not the schema that was read.
#[tokio::test]
async fn a_stalled_list_leaves_the_writer_with_a_null_list() {
    let server = serve_with(|method, path, _, _| match (method, path) {
        ("GET", "/schemas/ids/7" | "/subjects/orders/versions/latest") => {
            (200, SCHEMA.into(), vec![])
        }
        ("GET", OWNERS | VERSIONS) => kaf_testkit::registry::stall_reply(),
        _ => (400, "{}".into(), vec![]),
    })
    .await;
    let c = registry_session(&server).await;
    let started = std::time::Instant::now();
    let (by_id, by_subject) = tokio::join!(
        call(&c, "get_schema", json!({"id":7})),
        call(&c, "get_schema", json!({"subject":"orders"}))
    );
    for reply in [by_id, by_subject] {
        let data = ok(&reply);
        assert_eq!(data["schema"], r#""int""#);
        for field in ["versions", "used_by"] {
            assert_eq!(data.get(field), Some(&Value::Null), "{data}");
        }
        assert!(
            text(&reply).contains("list unavailable"),
            "{}",
            text(&reply)
        );
    }
    for path in [OWNERS, VERSIONS] {
        assert_eq!(server.recorded.count("GET", path), 1);
    }
    assert!(started.elapsed() < std::time::Duration::from_secs(20));
}

/// Let the first owner read exhaust its own budget after a deletion in the
/// same session. A fresh lookup can already see the change while it waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_timed_out_owner_list_still_checks_the_context_revision() {
    use kaf_testkit::registry::response_gate;
    use std::sync::atomic::{AtomicBool, Ordering};

    async fn during_delete(subject: &'static str) -> CallToolResult {
        let (gate, hold) = response_gate();
        let versions = format!("/subjects/{subject}/versions");
        let gone = AtomicBool::new(false);
        let server = serve_with(move |method, path, _, _| match (method, path) {
            ("GET", "/schemas/ids/7") => (200, SCHEMA.into(), vec![]),
            ("GET", OWNERS) => {
                let owners = if gone.load(Ordering::Acquire) {
                    "[]"
                } else {
                    r#"[{"subject":"orders","version":1}]"#
                };
                hold();
                (200, owners.into(), vec![])
            }
            ("GET", p) if p == versions || p == format!("{versions}?deleted=true") => {
                (200, "[1]".into(), vec![])
            }
            ("DELETE", p) if p == format!("{versions}/1") => {
                gone.store(subject == "orders", Ordering::Release);
                (200, "1".into(), vec![])
            }
            _ => (400, "{}".into(), vec![]),
        })
        .await;
        let c = registry_session(&server).await;
        let (pending, (deleted, fresh)) =
            tokio::join!(call(&c, "get_schema", json!({"id":7})), async {
                gate.started().await;
                let args = json!({"subject":subject, "version":"1", "dry_run":false});
                let deleted = call(&c, "delete_schema", args).await;
                let fresh = call(&c, "get_schema", json!({"id":7})).await;
                (deleted, fresh)
            });
        gate.release();
        assert_eq!(ok(&deleted)["deleted"], true);
        let owners = if subject == "orders" {
            json!([])
        } else {
            json!([{"subject":"orders","version":1}])
        };
        assert_eq!(ok(&fresh)["used_by"], owners);
        assert_eq!(server.recorded.count("GET", OWNERS), 2);
        pending
    }

    let (stale, unaffected) =
        tokio::join!(during_delete("orders"), during_delete(":.other:orders"));
    assert_eq!(stale.is_error, Some(true), "{}", text(&stale));
    assert!(
        text(&stale).contains("subjects may have changed"),
        "{}",
        text(&stale)
    );
    assert!(stale.structured_content.is_none());
    let data = ok(&unaffected);
    assert_eq!(data["schema"], r#""int""#);
    assert_eq!(data.get("used_by"), Some(&Value::Null));
}

/// The writer and the version list are read together. The old latest can
/// have disappeared or still be active behind a newer head.
#[tokio::test]
async fn a_version_list_that_disagrees_with_the_writer_fails_closed() {
    for (selector, changed) in [
        ("latest", "[2,3]"),
        ("latest", "[1,2]"),
        ("latest", "[2,1]"),
        ("1", "[2,3]"),
    ] {
        let mut list = route("GET", VERSIONS, 200, "[1]");
        list.responses.push_back((200, changed.into(), vec![]));
        let path = format!("{VERSIONS}/{selector}");
        let server = serve(vec![route("GET", &path, 200, SCHEMA), list]).await;
        let c = registry_session(&server).await;
        let mut query = json!({"subject":"orders"});
        if selector != "latest" {
            query["version"] = json!(selector);
        }
        ok(&call(&c, "get_schema", query.clone()).await);
        let reply = call(&c, "get_schema", query).await;
        assert_eq!(reply.is_error, Some(true), "{}", text(&reply));
        assert!(text(&reply).contains("changed while"), "{}", text(&reply));
        assert!(reply.structured_content.is_none());
    }
}

#[tokio::test]
async fn a_missing_subject_is_not_an_unavailable_version_list() {
    let head = r#"{"subject":"orders","id":8,"version":2,"schema":"\"long\""}"#;
    for (selector, writer, number) in [("1", SCHEMA, 1), ("latest", head, 2)] {
        // Both the active older pin and the maximum of an unsorted list are
        // valid. A generic 404 cannot contradict either, but 40401 can.
        let mut list = route("GET", VERSIONS, 200, "[2,1]");
        list.responses.push_back((404, "{}".into(), vec![]));
        list.responses
            .push_back((404, r#"{"error_code":40401}"#.into(), vec![]));
        let path = format!("{VERSIONS}/{selector}");
        let server = serve(vec![route("GET", &path, 200, writer), list]).await;
        let c = registry_session(&server).await;
        let args = json!({"subject":"orders", "version":selector});
        let warm = ok(&call(&c, "get_schema", args.clone()).await);
        assert_eq!(warm["version"], number);
        assert_eq!(warm["versions"], json!([2, 1]));
        let unavailable = ok(&call(&c, "get_schema", args.clone()).await);
        assert_eq!(unavailable["version"], number);
        assert_eq!(unavailable.get("versions"), Some(&Value::Null));
        let missing = call(&c, "get_schema", args).await;
        assert_eq!(missing.is_error, Some(true), "{}", text(&missing));
        assert!(
            text(&missing).contains("no such subject"),
            "{}",
            text(&missing)
        );
        assert!(missing.structured_content.is_none());
        assert_eq!(server.recorded.count("GET", VERSIONS), 3);
        // The numbered writer was cached; the list alone proved it missing.
        assert_eq!(
            server.recorded.count("GET", &path),
            if selector == "1" { 1 } else { 3 }
        );
    }
}

/// A list that arrives but cannot be parsed is not "unavailable": it is
/// rejected, not turned into an answer without it.
#[tokio::test]
async fn a_truncated_list_body_is_rejected_not_hidden() {
    let server = serve(vec![
        route("GET", "/schemas/ids/7", 200, SCHEMA),
        route("GET", OWNERS, 200, r#"[{"subject":"orders","vers"#),
        route("GET", "/subjects/orders/versions/latest", 200, SCHEMA),
        route("GET", VERSIONS, 200, "[1,"),
    ])
    .await;
    let c = registry_session(&server).await;
    for query in [json!({"id":7}), json!({"subject":"orders"})] {
        let reply = call(&c, "get_schema", query).await;
        assert_eq!(reply.is_error, Some(true), "{}", text(&reply));
        assert!(reply.structured_content.is_none());
    }
}

#[tokio::test]
async fn malformed_owner_names_are_errors_but_foreign_owners_are_out_of_scope() {
    let local = json!({"subject":"orders","version":1});
    let foreign = json!({"subject":":.other:orders","version":1});
    let invalid = json!({"subject":"","version":1});
    for (owners, expected) in [
        (json!([invalid]), None),
        (json!([local, invalid]), None),
        (json!([foreign]), Some(json!([]))),
        (json!([local, foreign]), Some(json!([local]))),
    ] {
        let server = serve(vec![
            route("GET", "/schemas/ids/7", 200, SCHEMA),
            route("GET", OWNERS, 200, &owners.to_string()),
        ])
        .await;
        let c = registry_session(&server).await;
        let reply = call(&c, "get_schema", json!({"id":7})).await;
        if let Some(expected) = expected {
            assert_eq!(ok(&reply).get("used_by"), Some(&expected));
        } else {
            assert_eq!(reply.is_error, Some(true), "{}", text(&reply));
            assert!(
                text(&reply).contains("invalid subject name"),
                "{}",
                text(&reply)
            );
            assert!(reply.structured_content.is_none());
        }
        assert_eq!(server.recorded.count("GET", OWNERS), 1);
    }
}

#[tokio::test]
async fn invalid_active_or_deleted_history_blocks_preview_and_delete() {
    const HISTORY: &str = "/subjects/orders/versions?deleted=true";
    for invalid in [HISTORY, VERSIONS] {
        let server = serve_with(move |method, path, _, _| match (method, path) {
            ("GET", p) if p == invalid => (200, "[1,0]".into(), vec![]),
            ("GET", VERSIONS | HISTORY) => (200, "[1]".into(), vec![]),
            _ => (400, "{}".into(), vec![]),
        })
        .await;
        let c = registry_session(&server).await;
        for preview in [true, false] {
            let args = json!({"subject":"orders", "dry_run":preview});
            assert_invalid(&call(&c, "delete_schema", args).await);
        }
        assert_eq!(server.recorded.count("GET", HISTORY), 2);
        assert_eq!(
            server.recorded.count("GET", VERSIONS),
            if invalid == HISTORY { 0 } else { 2 }
        );
        assert!(first_lines(&server).iter().all(|l| l.starts_with("GET ")));
    }
}
