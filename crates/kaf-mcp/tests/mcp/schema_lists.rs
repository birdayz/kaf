//! A missing list is not an empty list. A malformed one is never a set of
//! deletion targets, even in a dry run.
use super::*;
use kaf_testkit::registry::{Mock, route, serve, serve_with};

const OWNERS: &str = "/schemas/ids/7/versions";
const VERSIONS: &str = "/subjects/orders/versions";
const SCHEMA: &str = r#"{"subject":"orders","id":7,"version":1,"schema":"\"int\""}"#;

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
        let c = session(&server).await;
        for query in [json!({"id":7}), json!({"subject":"orders"})] {
            assert_invalid(&call(&c, "get_schema", query).await);
        }
        assert_eq!(server.recorded.count("GET", OWNERS), 1);
        assert_eq!(server.recorded.count("GET", VERSIONS), 1);
    }
}

#[tokio::test]
async fn an_unavailable_list_does_not_hide_the_writer_or_claim_zero_results() {
    for (status, body) in [(403, r#"{"error_code":40301}"#), (200, "[]")] {
        let server = serve(vec![
            route("GET", "/schemas/ids/7", 200, SCHEMA),
            route("GET", OWNERS, status, body),
            route("GET", "/subjects/orders/versions/latest", 200, SCHEMA),
            route("GET", VERSIONS, status, body),
        ])
        .await;
        let c = session(&server).await;
        for (query, field) in [
            (json!({"id":7}), "used_by"),
            (json!({"subject":"orders"}), "versions"),
        ] {
            let reply = call(&c, "get_schema", query).await;
            let data = ok(&reply);
            assert_eq!(data["schema"], r#""int""#);
            assert_eq!(
                data.get(field),
                Some(&if status == 403 {
                    Value::Null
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
async fn invalid_active_or_deleted_history_blocks_preview_and_delete() {
    const HISTORY: &str = "/subjects/orders/versions?deleted=true";
    for invalid in [HISTORY, VERSIONS] {
        let server = serve_with(move |method, path, _, _| match (method, path) {
            ("GET", p) if p == invalid => (200, "[1,0]".into(), vec![]),
            ("GET", VERSIONS | HISTORY) => (200, "[1]".into(), vec![]),
            _ => (400, "{}".into(), vec![]),
        })
        .await;
        let c = session(&server).await;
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
