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
    let mut c = Command::new(env!("CARGO_BIN_EXE_kaf"));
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
        "/subjects/invoices/versions/latest" => (200, version_info("invoices", 1)),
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
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "invoices");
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
