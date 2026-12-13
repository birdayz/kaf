//! CLI-level behavior around Schema Registry failures, schema export on
//! case-insensitive file systems and completion after `config use-cluster`.
//!
//! Registry behavior runs against a tiny in-process HTTP server, so these tests
//! need no broker or registry and never touch the real config or cache.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::process::{Command, Output};
use std::sync::Arc;

use serde_json::Value;

/// A scripted Schema Registry: `handler(method, path, query) -> (status, body)`.
struct Mock {
    url: String,
}

fn serve(handler: impl Fn(&str, &str, &str) -> (u16, String) + Send + Sync + 'static) -> Mock {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let handler = Arc::new(handler);
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(mut sock) = conn else { return };
            let handler = handler.clone();
            std::thread::spawn(move || {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    match sock.read(&mut chunk) {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&chunk[..n]),
                    }
                }
                let head = String::from_utf8_lossy(&buf).into_owned();
                let mut parts = head.lines().next().unwrap_or_default().split(' ');
                let method = parts.next().unwrap_or_default().to_owned();
                let target = parts.next().unwrap_or_default().to_owned();
                let (path, query) = target.split_once('?').unwrap_or((&target, ""));
                let (status, body) = handler(&method, path, query);
                let resp = format!(
                    "HTTP/1.1 {status} X\r\nContent-Type: application/vnd.schemaregistry.v1+json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes());
            });
        }
    });
    Mock { url }
}

fn version_info(subject: &str, version: i32) -> String {
    serde_json::json!({
        "subject": subject, "version": version, "id": 100 + version,
        "schemaType": "AVRO", "schema": "\"string\"",
    })
    .to_string()
}

fn kaf(dir: &Path) -> Command {
    sandbox_command(dir, env!("CARGO_BIN_EXE_kaf"))
}

fn sandbox_command(dir: &Path, program: &str) -> Command {
    let mut c = Command::new(program);
    c.env("KAF_CONFIG", dir.join("config"))
        .env("XDG_CACHE_HOME", dir.join("cache"))
        .env("HOME", dir)
        .env("NO_COLOR", "1")
        .env("NO_PROXY", "127.0.0.1")
        .env_remove("HTTP_PROXY")
        .env_remove("http_proxy")
        .env_remove("KAF_CLUSTER")
        .env_remove("KAF_BROKERS")
        .env_remove("KAF_SCHEMA_REGISTRY");
    c
}

fn sandbox() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("config"), "clusters: []\n").unwrap();
    dir
}

fn run(dir: &Path, registry: &str, args: &[&str]) -> Output {
    kaf(dir)
        .args(["--schema-registry", registry])
        .args(args)
        .output()
        .unwrap()
}

fn stderr(o: &Output) -> String {
    String::from_utf8_lossy(&o.stderr).into_owned()
}

/// The post-save connection check reports a nested secret error without
/// printing the embedded cause a second time.
#[test]
fn config_add_reports_missing_secret_once() {
    let dir = sandbox();
    let out = kaf(dir.path())
        .env_remove("KAF_DIAG_MISSING")
        .args([
            "config",
            "add",
            "generic",
            "demo",
            "--bootstrap",
            "127.0.0.1:1",
            "--no-sr-probe",
            "--security-protocol",
            "SASL_PLAINTEXT",
            "--sasl-mechanism",
            "PLAIN",
            "--username",
            "test",
            "--password",
            "env:KAF_DIAG_MISSING",
        ])
        .output()
        .unwrap();
    let err = stderr(&out);
    assert!(out.status.success(), "{err}");
    assert!(err.contains(r#"Could not connect to "demo""#), "{err}");
    assert_eq!(
        err.matches("environment variable KAF_DIAG_MISSING is not set")
            .count(),
        1,
        "{err}"
    );
}

#[test]
fn schema_sampling_warns_once_and_falls_back_to_subject_names() {
    let dir = sandbox();
    let registry = serve(|_, path, _| match path {
        "/subjects" => (200, r#"["events-value"]"#.into()),
        "/subjects/events-value/versions/latest" => (200, version_info("events-value", 1)),
        _ => (
            404,
            r#"{"error_code":404,"message":"unexpected path"}"#.into(),
        ),
    });
    std::fs::write(
        dir.path().join("config"),
        r#"current-cluster: demo
clusters:
  - name: demo
    brokers: ["127.0.0.1:1"]
    SASL: {mechanism: PLAIN, username: test, password: "env:KAF_DIAG_MISSING"}
"#,
    )
    .unwrap();
    let out = kaf(dir.path())
        .env_remove("KAF_DIAG_MISSING")
        .args([
            "--schema-registry",
            &registry.url,
            "schema",
            "for-topic",
            "events",
            "--sample",
            "1",
            "-o",
            "json",
        ])
        .output()
        .unwrap();
    let err = stderr(&out);
    assert!(out.status.success(), "{err}");
    assert!(err.contains("cannot sample records of events"), "{err}");
    assert_eq!(
        err.matches("environment variable KAF_DIAG_MISSING is not set")
            .count(),
        1,
        "{err}"
    );
    let rows: Vec<Value> = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["subject"], "events-value");
    assert_eq!(rows[0]["found_by"], "name");
}

#[test]
fn import_warns_once_about_a_skipped_profile() {
    let dir = sandbox();
    let file = dir.path().join("rpk.yaml");
    std::fs::write(
        &file,
        r#"profiles:
  - name: incomplete
    kafka_api:
      brokers: ["{{ BOOTSTRAP }}"]
"#,
    )
    .unwrap();
    let out = kaf(dir.path())
        .args([
            "config",
            "import",
            "rpk",
            "--no-sr-probe",
            "--no-check",
            "--file",
        ])
        .arg(file)
        .output()
        .unwrap();
    let err = stderr(&out);
    assert!(!out.status.success(), "{err}");
    assert!(err.contains(r#"skipped "incomplete""#), "{err}");
    assert_eq!(err.matches("{{ BOOTSTRAP }}").count(), 1, "{err}");
    assert!(err.contains("nothing imported"), "{err}");
}

#[test]
fn plugin_keeps_registry_context_after_cache_option() {
    let dir = sandbox();
    let registry = serve(|_, path, _| match path {
        "/contexts/.billing/subjects" => (200, r#"["invoices"]"#.into()),
        // A scoped list can return local names. Enrich the selected subject,
        // never the same name in the default context (even if it exists).
        "/subjects/:.billing:invoices/versions/latest" => {
            (200, version_info(":.billing:invoices", 1))
        }
        "/subjects/invoices/versions/latest" => (403, r#"{"error_code":403}"#.into()),
        "/subjects" => (200, "[]".into()),
        _ => (
            404,
            r#"{"error_code":404,"message":"unexpected path"}"#.into(),
        ),
    });
    let out = kaf(dir.path())
        .env("KAF_KUBECTL_PLUGIN", "1")
        .args(["-b", "127.0.0.1:1", "--schema-registry", &registry.url])
        .args([
            "--cache",
            "off",
            "schema",
            "ls",
            "--context",
            ".billing",
            "-o",
            "name",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    assert_eq!(
        String::from_utf8_lossy(&out.stdout).trim(),
        ":.billing:invoices"
    );
}

/// Subject `s` with versions 1 (live) and 2 (soft-deleted); the list of
/// active versions answers with `active`.
fn versions_registry(active: (u16, &'static str)) -> Mock {
    serve(move |method, path, query| match (method, path, query) {
        ("GET", "/subjects", _) => (200, r#"["s"]"#.into()),
        ("GET", "/subjects/s/versions", "deleted=true") => (200, "[1,2]".into()),
        ("GET", "/subjects/s/versions", "") => (active.0, active.1.into()),
        ("GET", "/subjects/s/versions/1", _) => (200, version_info("s", 1)),
        ("GET", "/subjects/s/versions/2", _) => (200, version_info("s", 2)),
        _ => (
            404,
            r#"{"error_code":404,"message":"HTTP 404 Not Found"}"#.into(),
        ),
    })
}

const UNAVAILABLE: (u16, &str) = (503, r#"{"error_code":50301,"message":"unavailable"}"#);

/// A failing active-versions lookup must not turn every live version into a
/// deleted one: the command fails instead of printing wrong data.
#[test]
fn versions_deleted_fails_when_the_active_lookup_fails() {
    let dir = sandbox();
    let down = versions_registry(UNAVAILABLE);
    let out = run(
        dir.path(),
        &down.url,
        &["schema", "versions", "s", "--deleted", "-o", "json"],
    );
    assert!(!out.status.success());
    assert!(
        out.stdout.is_empty(),
        "{}",
        String::from_utf8_lossy(&out.stdout)
    );
    assert!(stderr(&out).contains("active versions"), "{}", stderr(&out));

    // With a healthy registry only the version missing from the active list is deleted.
    let up = versions_registry((200, "[1]"));
    let out = run(
        dir.path(),
        &up.url,
        &["schema", "versions", "s", "--deleted", "-o", "json"],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let rows: Vec<Value> = serde_json::from_slice(&out.stdout).unwrap();
    let flags: Vec<(i64, bool)> = rows
        .iter()
        .map(|r| {
            (
                r["version"].as_i64().unwrap(),
                r["deleted"].as_bool().unwrap(),
            )
        })
        .collect();
    assert_eq!(flags, [(1, false), (2, true)]);

    // A subject that has no active versions at all (404) is genuinely all deleted.
    let gone = serve(|method, path, query| match (method, path, query) {
        ("GET", "/subjects/s/versions", "deleted=true") => (200, "[1]".into()),
        ("GET", "/subjects/s/versions", "") => (
            404,
            r#"{"error_code":40401,"message":"Subject 's' not found."}"#.into(),
        ),
        ("GET", "/subjects/s/versions/1", "deleted=true") => (200, version_info("s", 1)),
        _ => (404, "{}".into()),
    });
    let out = run(
        dir.path(),
        &gone.url,
        &["schema", "versions", "s", "--deleted", "-o", "json"],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let rows: Vec<Value> = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(rows[0]["deleted"], true);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_lists_skip_only_a_vanished_subject() {
    use kaf_testkit::registry::{route, serve};
    let dir = sandbox();
    for (reply, vanished) in [
        (
            r#"{"error_code":40401,"message":"Subject 's' not found."}"#,
            true,
        ),
        (
            r#"{"error_code":40402,"message":"Version not found."}"#,
            false,
        ),
        (
            r#"{"error_code":40408,"message":"Subject config not found."}"#,
            false,
        ),
        ("Not Found", false),
    ] {
        let server = serve(vec![
            route("GET", "/subjects", 200, r#"["s","other"]"#),
            route(
                "GET",
                "/subjects/other/versions/latest",
                200,
                &version_info("other", 1),
            ),
            route("GET", "/subjects/s/versions/latest", 404, reply),
        ])
        .await;
        for args in [
            &["schemas", "-o", "name"][..],
            &["schema", "ls", "-o", "name"],
        ] {
            let out = run(dir.path(), &server.url, args);
            if vanished {
                assert!(out.status.success(), "{out:?}");
                assert_eq!(out.stdout, b"other\n");
            } else {
                assert_eq!(out.status.code(), Some(3), "{reply}: {out:?}");
                assert!(out.stdout.is_empty(), "{out:?}");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_describe_inherits_only_missing_overrides() {
    use kaf_testkit::registry::{route, serve};
    let dir = sandbox();
    for status in [404, 403] {
        let server = serve(vec![
            route(
                "GET",
                "/subjects/s/versions/latest",
                200,
                &version_info("s", 1),
            ),
            route("GET", "/subjects/s/versions", 200, "[1]"),
            route("GET", "/subjects/s/versions/1/referencedby", 200, "[]"),
            route("GET", "/config/s", status, r#"{"error_code":40408}"#),
            route("GET", "/mode/s", status, r#"{"error_code":40409}"#),
            route("GET", "/config", 200, r#"{"compatibilityLevel":"FULL"}"#),
            route("GET", "/mode", 200, r#"{"mode":"READONLY"}"#),
        ])
        .await;
        let out = run(
            dir.path(),
            &server.url,
            &["schema", "describe", "s", "-o", "json"],
        );
        assert!(out.status.success(), "{out:?}");
        let info: Value = serde_json::from_slice(&out.stdout).unwrap();
        let requests = server.recorded.requests.lock().unwrap();
        for (endpoint, field, global) in [
            ("config", "compatibility", "FULL"),
            ("mode", "mode", "READONLY"),
        ] {
            let calls = |target: &str| {
                requests
                    .iter()
                    .filter(|r| r.starts_with(&format!("GET /{target} ")))
                    .count()
            };
            assert_eq!(
                calls(&format!("{endpoint}/s?defaultToGlobal=true")),
                1,
                "{requests:?}"
            );
            assert_eq!(calls(endpoint), usize::from(status == 404), "{requests:?}");
            assert_eq!(
                info.get(field),
                Some(&serde_json::json!((status == 404).then_some(global)))
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_get_suggests_context_only_for_a_missing_id_and_rejects_bad_guids() {
    use kaf_testkit::registry::{route, serve};
    let dir = sandbox();
    for (status, reply, hint) in [
        (
            404,
            r#"{"error_code":40403,"message":"Schema 7 not found."}"#,
            true,
        ),
        (
            404,
            r#"{"error_code":40401,"message":"Subject not found."}"#,
            false,
        ),
        (404, "Not Found", false),
        (200, r#"{"schema":"\"int\"","guid":"bad-guid"}"#, false),
    ] {
        let server = serve(vec![route("GET", "/schemas/ids/7", status, reply)]).await;
        let out = run(
            dir.path(),
            &server.url,
            &["schema", "get", "id:7", "-o", "json"],
        );
        assert!(out.stdout.is_empty(), "{out:?}");
        if status == 404 {
            assert_eq!(out.status.code(), Some(3), "{out:?}");
        } else {
            assert!(
                !out.status.success() && stderr(&out).contains("GUID"),
                "{out:?}"
            );
        }
        assert_eq!(stderr(&out).contains("--context"), hint, "{reply}: {out:?}");
        let requests = server.recorded.requests.lock().unwrap();
        assert_eq!(requests.len(), 1, "{requests:?}");
        assert!(requests[0].starts_with("GET /schemas/ids/7 "));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn version_not_found_cannot_authorize_purge_or_mark_a_live_writer_deleted() {
    let dir = sandbox();
    for args in [
        &["schema", "versions", "s", "--deleted", "-o", "json"][..],
        &["schema", "delete", "s@1", "--permanent", "-y"],
    ] {
        let server = kaf_testkit::registry::serve_with(|method, target, _, _| {
            let (status, body) = match (method, target) {
                ("GET", "/subjects/s/versions?deleted=true") => (200, "[1]".to_string()),
                ("GET", "/subjects/s/versions") => (
                    404,
                    r#"{"error_code":40402,"message":"Version not found."}"#.into(),
                ),
                ("GET", "/subjects/s/versions/1?deleted=true") => (200, version_info("s", 1)),
                ("DELETE", "/subjects/s/versions/1?permanent=true") => (200, "1".into()),
                _ => panic!("unexpected request {method} {target}"),
            };
            (status, body, vec![])
        })
        .await;
        let out = run(dir.path(), &server.url, args);
        assert!(!out.status.success() && out.stdout.is_empty(), "{out:?}");
        assert!(stderr(&out).contains("40402"), "{out:?}");
        let requests = server.recorded.requests.lock().unwrap();
        assert_eq!(requests.len(), 2, "{requests:?}");
        assert!(
            requests
                .iter()
                .all(|r| r.starts_with("GET /subjects/s/versions"))
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inspection_and_export_status_never_print_private_contract_properties() {
    use kaf_testkit::registry::{route, serve};
    let dir = sandbox();
    let backup = dir.path().join("backup");
    let contract = serde_json::json!({"subject":"sales", "version":1, "id":7, "schema":"\"string\"",
        "metadata":{"properties":{"owner":"shop","key":"private-value"},"sensitive":["key"]},
        "ruleSet":{"domainRules":[{"type":"ENCRYPT","params":{"key":"private-param"}}]}});
    let data = contract.to_string();
    let registry = serve(vec![
        route("GET", "/subjects", 200, r#"["sales"]"#),
        route("GET", "/subjects/sales/versions", 200, "[1]"),
        route("GET", "/subjects/sales/versions/1", 200, &data),
        route("GET", "/schemas/ids/7", 200, &data),
        route(
            "GET",
            "/schemas/ids/7/versions",
            200,
            r#"[{"subject":"sales","version":1}]"#,
        ),
    ])
    .await;
    for (verb, arg) in [
        ("describe", "sales@1"),
        ("get", "id:7"),
        ("export", backup.to_str().unwrap()),
    ] {
        let out = run(
            dir.path(),
            &registry.url,
            &["schema", verb, arg, "-o", "json"],
        );
        assert!(out.status.success(), "{}", stderr(&out));
        assert!(!stderr(&out).contains("private-"));
        let row: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert!(!row.to_string().contains("private-"));
        let v = if verb == "export" { &row[0] } else { &row };
        assert_eq!(v["metadata"]["properties"]["owner"], "shop");
        assert_eq!(v["metadata"]["properties"]["key"], "<redacted>");
        assert_eq!(v["rule_set"]["domainRules"][0]["type"], "ENCRYPT");
    }
    // The Metadata and Rules rows are terminal-only. In a pipe, schema get
    // deliberately returns just the schema text (RFC 0009).
    #[cfg(target_os = "linux")]
    {
        let output = sandbox_command(dir.path(), "script")
            .env("SHELL", "/bin/sh")
            .env("BIN", env!("CARGO_BIN_EXE_kaf"))
            .env("REG", &registry.url)
            .args([
                "-qec",
                r#"exec "$BIN" --schema-registry "$REG" --color never schema get id:7"#,
                "/dev/null",
            ])
            .output()
            .unwrap();
        let text = String::from_utf8_lossy(&output.stdout);
        assert!(output.status.success(), "{text} {}", stderr(&output));
        for expected in [
            "Metadata",
            "owner",
            "shop",
            "<redacted>",
            "Rules",
            "ENCRYPT",
            "not executed by kaf",
        ] {
            assert!(text.contains(expected), "{text}");
        }
        assert!(!text.contains("private-") && !stderr(&output).contains("private-"));
    }
    let original: Value =
        serde_json::from_slice(&std::fs::read(backup.join("sales/v1.json")).unwrap()).unwrap();
    assert_eq!(original["metadata"], contract["metadata"]);
    assert_eq!(original["rule_set"], contract["ruleSet"]);
}

/// A relative reference belongs to its source context, even when the import
/// remaps the whole chain to a different context.
fn import_fixture(root: &Path, subject: &str, dependency: Option<(&str, i32)>) {
    use serde_json::json;
    let mut entry = json!({
        "subject":format!(":.src:{subject}"), "version":1, "id":1,
        "schema_type":"json", "schema":r#"{"type":"string"}"#
    });
    if let Some((name, version)) = dependency {
        entry["references"] = json!([{"name":"dep.json", "subject":name, "version":version}]);
        entry["schema"] = json!(r#"{"$ref":"dep.json"}"#);
    }
    let sub = root.join(subject);
    std::fs::create_dir_all(&sub).unwrap();
    std::fs::write(sub.join("v1.json"), entry.to_string()).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn import_plans_transitive_dependencies_but_checks_external_references() {
    use kaf_testkit::registry::{route, serve};
    let dir = sandbox();
    let root = dir.path().join("export");
    import_fixture(&root, "top", Some(("middle", 1)));
    import_fixture(&root, "middle", Some(("leaf", 1)));
    // leaf@2 is not part of this backup. Its lookup must still reach the server.
    import_fixture(&root, "leaf", Some((":.:leaf", 2)));
    let registry = serve(vec![route(
        "POST",
        "/subjects/:.src:leaf",
        404,
        r#"{"error_code":40401,"message":"Subject not found"}"#,
    )])
    .await;
    let out = run(
        dir.path(),
        &registry.url,
        &[
            "schema",
            "import",
            root.to_str().unwrap(),
            "--dry-run",
            "-o",
            "json",
        ],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let rows: Vec<Value> = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(rows.len(), 3);
    for (row, name) in rows.iter().zip(["leaf", "middle", "top"]) {
        assert_eq!(row["subject"], format!(":.src:{name}"));
        assert_eq!(row["status"], "would-register");
        assert!(row["version"].is_null());
    }
    let requests = registry.recorded.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    let (_, body) = requests[0].split_once("\r\n\r\n").unwrap();
    let schema: Value = serde_json::from_str(body).unwrap();
    assert_eq!(schema["references"][0]["subject"], ":.:leaf");
    assert_eq!(schema["references"][0]["version"], 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn import_retains_authorization_exit_code_during_preflight_and_normalization() {
    use kaf_testkit::registry::{route, serve};
    use serde_json::json;
    let dir = sandbox();
    let root = dir.path().join("export");
    std::fs::create_dir_all(root.join("order")).unwrap();
    for (kind, name, text, normalized) in [
        (
            "AVRO",
            "shop.Dep",
            r#"{"type":"record","name":"shop.Order","fields":[{"name":"to","type":"shop.Dep"}]}"#,
            r#"{"type":"record","name":"Order","namespace":"shop","fields":[{"name":"to","type":"shop.Dep"}]}"#,
        ),
        (
            "PROTOBUF",
            "dep.proto",
            r#"syntax="proto3"; import "dep.proto"; message Order { Dep to=1; }"#,
            r#"syntax="proto3"; import "dep.proto"; message Order { Dep to = 1; }"#,
        ),
    ] {
        let refs = json!([{"name":name, "subject":"dep", "version":3}]);
        let entry = json!({"subject":"order", "id":10, "version":1, "schema_type":kind.to_lowercase(), "schema":text,"references":refs});
        std::fs::write(root.join("order/v1.json"), entry.to_string()).unwrap();
        let found = json!({"subject":"order", "id":7, "version":2, "schemaType":kind, "schema":normalized, "references":refs});
        let registry = serve(vec![
            route("POST", "/subjects/order", 200, &found.to_string()),
            route(
                "GET",
                "/subjects/dep/versions/3",
                403,
                r#"{"error_code":40301,"message":"private-value"}"#,
            ),
        ])
        .await;
        let out = run(
            dir.path(),
            &registry.url,
            &["schema", "import", root.to_str().unwrap()],
        );
        let err = stderr(&out);
        assert_eq!(out.status.code(), Some(4), "{err}");
        assert!(
            err.contains("HTTP 403, error 40301") && err.contains("resolve a reference"),
            "{err}"
        );
        assert!(
            out.stdout.is_empty()
                && !err.contains("private-")
                && !err.contains("conflicting writers")
        );
        let requests = registry.recorded.requests.lock().unwrap();
        // Protobuf must disambiguate import names before even the lookup.
        if kind == "PROTOBUF" {
            assert_eq!(requests.len(), 1);
        } else {
            assert_eq!(requests.len(), 2);
            assert!(requests[0].starts_with("POST /subjects/order "));
        }
        assert!(
            requests
                .last()
                .unwrap()
                .starts_with("GET /subjects/dep/versions/3 ")
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn register_rejects_mismatched_writers_and_disputed_recovered_guids() {
    use kaf_testkit::registry::{route, serve};
    use serde_json::json;
    let dir = sandbox();
    let file = dir.path().join("orders.avsc");
    std::fs::write(&file, r#""string""#).unwrap();
    let guid = "01010101-0101-0101-0101-010101010101";
    for (stage, schema) in [
        ("lookup", "int"),
        ("register", "int"),
        ("recovery", "int"),
        ("guid", "string"),
    ] {
        let reply = json!({"subject":"orders", "id":7,"version":5,"schema":format!("\"{schema}\""), "guid":guid});
        let mut lookup = route("POST", "/subjects/orders", 404, r#"{"error_code":40403}"#);
        let mut registered = json!({"id":7});
        let n = match stage {
            "lookup" => {
                lookup = route("POST", "/subjects/orders", 200, &reply.to_string());
                1
            }
            "register" => {
                registered = reply;
                2
            }
            _ => {
                lookup.responses.push_back((200, reply.to_string(), vec![]));
                if stage == "guid" {
                    registered["guid"] = json!("02020202-0202-0202-0202-020202020202");
                }
                3
            }
        };
        let server = serve(vec![
            lookup,
            route(
                "POST",
                "/subjects/orders/versions",
                200,
                &registered.to_string(),
            ),
        ])
        .await;
        let out = run(
            dir.path(),
            &server.url,
            &[
                "schema",
                "register",
                "orders",
                "-f",
                file.to_str().unwrap(),
                "-o",
                "json",
            ],
        );
        assert!(
            !out.status.success() && out.stdout.is_empty(),
            "{stage}: {out:?}"
        );
        assert!(
            stderr(&out).contains("conflicting writers for destination orders@5"),
            "{out:?}"
        );
        let reqs = server.recorded.requests.lock().unwrap();
        assert_eq!(reqs.len(), n);
        for (req, suffix) in reqs.iter().zip(["", "/versions", ""]) {
            assert!(req.starts_with(&format!("POST /subjects/orders{suffix} ")));
            assert!(req.ends_with(r#"{"schema":"\"string\""}"#));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn import_never_guesses_a_dependency_version_after_id_only_registration() {
    use kaf_testkit::registry::{route, serve};
    let dir = sandbox();
    let root = dir.path().join("export");
    import_fixture(&root, "child", Some(("parent", 1)));
    import_fixture(&root, "parent", None);
    let version = |subject: &str, id: i32, version: i32| {
        serde_json::json!({
        "subject":subject, "id":id, "version":version, "schemaType":"JSON", "schema":r#"{"type":"string"}"#
    }).to_string()
    };
    for (code, response, confirmed) in [
        (
            403,
            r#"{"error_code":40301,"message":"Access denied"}"#.to_owned(),
            false,
        ),
        (200, version(":.dst:parent", 41, 7), false),
        (200, version(":.src:parent", 42, 7), false),
        (200, version(":.dst:parent", 42, 0), false),
        (200, version(":.dst:parent", 42, 7), true),
    ] {
        let mut lookup = route(
            "POST",
            "/subjects/:.dst:parent",
            404,
            r#"{"error_code":40401,"message":"Subject not found"}"#,
        );
        lookup.responses.push_back((code, response, vec![]));
        let registry = serve(vec![
            lookup,
            route(
                "POST",
                "/subjects/:.dst:parent/versions",
                200,
                r#"{"id":42}"#,
            ),
            route(
                "POST",
                "/subjects/:.dst:child",
                404,
                r#"{"error_code":40401,"message":"Subject not found"}"#,
            ),
            route(
                "POST",
                "/subjects/:.dst:child/versions",
                200,
                r#"{"id":43,"version":1}"#,
            ),
        ])
        .await;
        let out = run(
            dir.path(),
            &registry.url,
            &[
                "schema",
                "import",
                root.to_str().unwrap(),
                "--context",
                "dst",
            ],
        );
        let requests = registry.recorded.requests.lock().unwrap();
        if confirmed {
            assert!(out.status.success(), "{}", stderr(&out));
            assert_eq!(requests.len(), 5);
            for request in &requests[3..] {
                let (_, body) = request.split_once("\r\n\r\n").unwrap();
                let schema: Value = serde_json::from_str(body).unwrap();
                assert_eq!(schema["references"][0]["subject"], ":.dst:parent");
                assert_eq!(schema["references"][0]["version"], 7);
            }
            continue;
        }
        assert!(!out.status.success());
        assert!(
            stderr(&out).contains("destination version of :.src:parent@1 is unknown"),
            "{}",
            stderr(&out)
        );
        let paths: Vec<_> = requests
            .iter()
            .map(|req| req.split_whitespace().nth(1).unwrap())
            .collect();
        assert_eq!(
            paths,
            [
                "/subjects/:.dst:parent",
                "/subjects/:.dst:parent/versions",
                "/subjects/:.dst:parent"
            ]
        );
    }
}

/// An export is a backup: a failed lookup aborts it before anything is
/// written, instead of recording live versions as deleted.
#[test]
fn export_fails_instead_of_marking_versions_deleted() {
    let dir = sandbox();
    let out_dir = dir.path().join("backup");
    let down = versions_registry(UNAVAILABLE);
    let out = run(
        dir.path(),
        &down.url,
        &["schema", "export", out_dir.to_str().unwrap()],
    );
    assert!(!out.status.success());
    assert!(stderr(&out).contains("active versions"), "{}", stderr(&out));
    let written = std::fs::read_dir(&out_dir).map(|d| d.count()).unwrap_or(0);
    assert_eq!(written, 0, "nothing is exported from a failed lookup");

    let up = versions_registry((200, "[1,2]"));
    let out = run(
        dir.path(),
        &up.url,
        &["schema", "export", out_dir.to_str().unwrap()],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    for v in [1, 2] {
        let file = out_dir.join("s").join(format!("v{v}.json"));
        let e: Value = serde_json::from_str(&std::fs::read_to_string(file).unwrap()).unwrap();
        assert_eq!(e["deleted"], false, "v{v}");
    }
}

/// Subjects that differ only in case get directories that stay different on
/// case-insensitive file systems (macOS, Windows), so neither overwrites the other.
#[test]
fn export_keeps_subjects_that_differ_only_in_case_apart() {
    let dir = sandbox();
    let out_dir = dir.path().join("backup");
    let reg = serve(|method, path, _| match (method, path) {
        ("GET", "/subjects") => (200, r#"["Orders-value","orders-value"]"#.into()),
        ("GET", "/subjects/Orders-value/versions") => (200, "[1]".into()),
        ("GET", "/subjects/orders-value/versions") => (200, "[1]".into()),
        ("GET", "/subjects/Orders-value/versions/1") => (200, version_info("Orders-value", 1)),
        ("GET", "/subjects/orders-value/versions/1") => (200, version_info("orders-value", 1)),
        _ => (404, "{}".into()),
    });
    let out = run(
        dir.path(),
        &reg.url,
        &["schema", "export", out_dir.to_str().unwrap()],
    );
    assert!(out.status.success(), "{}", stderr(&out));
    let dirs: Vec<String> = std::fs::read_dir(&out_dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(dirs.len(), 2, "{dirs:?}");
    let folded: std::collections::HashSet<String> = dirs.iter().map(|d| d.to_lowercase()).collect();
    assert_eq!(
        folded.len(),
        2,
        "names collide when case is ignored: {dirs:?}"
    );
    let mut subjects: Vec<String> = dirs
        .iter()
        .map(|d| {
            let text = std::fs::read_to_string(out_dir.join(d).join("v1.json")).unwrap();
            serde_json::from_str::<Value>(&text).unwrap()["subject"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect();
    subjects.sort();
    assert_eq!(subjects, ["Orders-value", "orders-value"]);
}

// dirs::cache_dir uses HOME on macOS and XDG_CACHE_HOME on other Unix
// platforms. The Windows known folder cannot be sandboxed by setting HOME.
#[cfg(unix)]
fn cache_files(dir: &Path) -> Vec<String> {
    let cache = if cfg!(target_os = "macos") {
        dir.join("Library/Caches")
    } else {
        dir.join("cache")
    };
    let mut names: Vec<String> = std::fs::read_dir(cache.join("kaf/complete"))
        .expect("completion must create its cache under the sandbox")
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    names.sort();
    names
}

/// `config use-cluster` changes which cluster TAB completion asks, so the next
/// completion must not be served from the previous cluster's cache entry.
#[cfg(unix)]
#[test]
fn completion_cache_follows_use_cluster() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("config"),
        "current-cluster: dev\nclusters:\n  - name: dev\n    brokers: ['127.0.0.1:1']\n  - name: prod\n    brokers: ['127.0.0.1:2']\n",
    )
    .unwrap();
    let complete = || {
        let out = kaf(dir.path())
            .env("COMPLETE", "fish")
            .args(["--", "kaf", "topic", "describe", ""])
            .output()
            .unwrap();
        assert!(out.status.success(), "{}", stderr(&out));
        assert!(out.stderr.is_empty(), "{}", stderr(&out));
    };
    let use_cluster = |name: &str| {
        let out = kaf(dir.path())
            .args(["config", "use-cluster", name])
            .output()
            .unwrap();
        assert!(out.status.success(), "{}", stderr(&out));
    };

    complete();
    let dev = cache_files(dir.path());
    assert_eq!(dev.len(), 1, "{dev:?}");
    complete();
    assert_eq!(
        cache_files(dir.path()),
        dev,
        "the same cluster reuses its entry"
    );

    use_cluster("prod");
    complete();
    let both = cache_files(dir.path());
    assert_eq!(both.len(), 2, "prod has its own entry: {both:?}");

    use_cluster("dev");
    complete();
    assert_eq!(
        cache_files(dir.path()),
        both,
        "switching back reuses dev's entry"
    );
}
