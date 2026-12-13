//! RFC 0005: a successful standalone registration can have a known ID but
//! no verified subject-local version. These replies model ID-only providers.
use std::process::Command;

use kaf_testkit::registry::{route, serve};
use serde_json::{Value, json};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn register_preserves_the_id_without_guessing_an_unconfirmed_version() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    std::fs::write(dir.join("config"), "clusters: []\n").unwrap();
    let schema = r#"syntax = "proto3"; package shop; message Order { string number = 1; }"#;
    std::fs::write(dir.join("order.proto"), schema).unwrap();
    let subject = ":.shop:orders";
    let found = |id| {
        json!({
            "subject":subject,"version":7,"id":id,"schemaType":"PROTOBUF","schema":schema
        })
    };
    for (status, reply, version) in [
        (
            403,
            json!({"error_code":40301,"message":"private-value"}),
            None,
        ),
        (200, found(41), None),
        (200, found(42), Some(7)),
    ] {
        let mut lookup = route(
            "POST",
            "/subjects/:.shop:orders",
            404,
            r#"{"error_code":40401,"message":"Subject ':.shop:orders' not found."}"#,
        );
        lookup
            .responses
            .push_back((status, reply.to_string(), vec![]));
        let server = serve(vec![
            lookup,
            route(
                "POST",
                "/subjects/:.shop:orders/versions",
                200,
                r#"{"id":42}"#,
            ),
        ])
        .await;
        let output = Command::new(env!("CARGO_BIN_EXE_kaf"))
            .current_dir(dir)
            .env_clear()
            .env("HOME", dir)
            .env("KAF_CONFIG", dir.join("config"))
            .env("XDG_CACHE_HOME", dir.join("cache"))
            .args([
                "--schema-registry",
                &server.url,
                "schema",
                "register",
                "orders",
                "--context",
                "shop",
                "-f",
                "order.proto",
                "--normalize",
                "-o",
                "json",
            ])
            .output()
            .unwrap();
        let diagnostic = String::from_utf8_lossy(&output.stderr);
        assert!(!diagnostic.contains("private-value"));
        assert!(output.status.success(), "{diagnostic}");
        assert!(diagnostic.is_empty(), "{diagnostic}");
        let row: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(
            row,
            json!({
                "subject":subject,"id":42,"version":version,"schema_type":"protobuf",
                "existing":false,"dry_run":false
            })
        );
        let requests = server.recorded.requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        for (request, suffix) in requests.iter().zip(["", "/versions", ""]) {
            assert!(
                request.starts_with(&format!("POST /subjects/{subject}{suffix}?normalize=true "))
            );
            let (_, body) = request.split_once("\r\n\r\n").unwrap();
            let sent: Value = serde_json::from_str(body).unwrap();
            assert_eq!(sent, json!({"schemaType":"PROTOBUF","schema":schema}));
        }
    }
}
