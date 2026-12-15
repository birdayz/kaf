//! Live: the redpanda-cloud provider with your rpk login, through the kaf
//! binary. Skipped unless `KAF_TEST_REDPANDA_CLOUD_RPK=1`. Read-only: nothing is
//! created, in Redpanda Cloud or on a cluster.
//!
//! - rpk.yaml is read, never written; log in with `rpk cloud login` first.
//! - `KAF_TEST_REDPANDA_CLOUD_ORG`: org ID or name [default: rpk's current login].
//! - `KAF_TEST_REDPANDA_CLOUD_SERVERLESS_CLUSTER`: name, path or ID [default: the
//!   first ready serverless cluster].
//! - `KAF_TEST_KAF_BIN`: the kaf binary to run [default: this build's].
//! - `KAF_RPK`, `KAF_REDPANDA_API_URL`, `KAF_REDPANDA_AUDIENCE` pass through.
//!
//! Steps: provider add, status, discover, import into a throwaway config, Kafka
//! Metadata (`kaf nodes`) and the registry's subjects (`kaf schema ls`). Private
//! brokers that don't answer are reported and skipped.

use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;

fn kaf_bin() -> PathBuf {
    std::env::var_os("KAF_TEST_KAF_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_kaf")))
}

struct Live {
    dir: tempfile::TempDir,
}

struct Run {
    ok: bool,
    out: String,
    err: String,
}

impl Live {
    fn run(&self, args: &[&str], timeout: Duration) -> Run {
        let mut child = Command::new(kaf_bin())
            .args(args)
            .env("KAF_CONFIG", self.dir.path().join("config"))
            .env("KAF_SECRET_STORE", "inline")
            .env("NO_COLOR", "1")
            .env_remove("KAF_BROKERS")
            .env_remove("KAF_CLUSTER")
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("run kaf");
        let start = Instant::now();
        while child.try_wait().expect("wait").is_none() {
            if start.elapsed() > timeout {
                let _ = child.kill();
                break;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        let out = child.wait_with_output().expect("output");
        Run {
            ok: out.status.success(),
            out: String::from_utf8_lossy(&out.stdout).into_owned(),
            err: String::from_utf8_lossy(&out.stderr).into_owned(),
        }
    }

    fn ok(&self, args: &[&str]) -> Run {
        let r = self.run(args, Duration::from_secs(60));
        assert!(r.ok, "kaf {args:?}: {}", r.err);
        r
    }

    fn json(&self, args: &[&str]) -> Value {
        let r = self.ok(args);
        serde_json::from_str(&r.out)
            .unwrap_or_else(|e| panic!("kaf {args:?}: not JSON ({e}): {}", r.out))
    }
}

/// The serverless cluster named by `KAF_TEST_REDPANDA_CLOUD_SERVERLESS_CLUSTER`,
/// else the first ready one.
fn pick(rows: &[Value]) -> Option<&Value> {
    let env = "KAF_TEST_REDPANDA_CLOUD_SERVERLESS_CLUSTER";
    let want = std::env::var(env).ok().filter(|s| !s.is_empty());
    let found = rows.iter().find(|r| {
        let path = r["path"].as_str().unwrap_or_default();
        match &want {
            Some(w) => {
                r["id"].as_str() == Some(w)
                    || path == w
                    || path.rsplit('/').next() == Some(w.as_str())
            }
            None => r["state"] == "ready",
        }
    });
    if found.is_none() && want.is_some() {
        panic!("{env}={want:?}: no serverless cluster with that name, path or ID");
    }
    found
}

/// Reads broker metadata (Kafka Metadata only); `false` when private brokers
/// are out of reach from here.
fn connect(live: &Live, entry: &str, network: &str) -> bool {
    let r = live.run(
        &["-c", entry, "nodes", "-o", "json"],
        Duration::from_secs(30),
    );
    if r.ok {
        let nodes: Value = serde_json::from_str(&r.out).expect("nodes JSON");
        let n = nodes.as_array().map_or(0, Vec::len);
        assert!(n > 0, "{entry}: no brokers in {nodes}");
        eprintln!("{entry}: {n} brokers");
        return true;
    }
    if network.contains("private") {
        eprintln!(
            "{entry}: SKIPPED connect, its private brokers are out of reach from here: {}",
            r.err.trim()
        );
        return false;
    }
    panic!("{entry}: cannot read metadata: {}", r.err);
}

#[test]
fn live_rpk_login_discover_import_and_connect() {
    if std::env::var("KAF_TEST_REDPANDA_CLOUD_RPK").as_deref() != Ok("1") {
        eprintln!("skipped: set KAF_TEST_REDPANDA_CLOUD_RPK=1 (uses your rpk login)");
        return;
    }
    let live = Live {
        dir: tempfile::tempdir().expect("tempdir"),
    };
    std::fs::write(live.dir.path().join("config"), "clusters: []\n").unwrap();
    let config = || std::fs::read_to_string(live.dir.path().join("config")).unwrap();

    let org = std::env::var("KAF_TEST_REDPANDA_CLOUD_ORG")
        .ok()
        .filter(|s| !s.is_empty());
    let mut add = vec!["provider", "add", "redpanda-cloud", "live"];
    if let Some(o) = &org {
        add.extend(["--org", o.as_str()]);
    }
    live.ok(&add);
    assert!(
        config().contains("login: rpk") && !config().contains("eyJ"),
        "{}",
        config()
    );

    let status = live.json(&["provider", "status", "live", "-o", "json"]);
    let status = status
        .as_array()
        .and_then(|a| a.first())
        .cloned()
        .unwrap_or(status);
    eprintln!("status: {} {}", status["identity"], status["login"]);
    assert_eq!(status["login"], "logged-in", "{status}");

    let found = live.json(&["clusters", "discover", "live", "-o", "json"]);
    let rows = found.as_array().expect("rows").clone();
    eprintln!("discovered {} serverless clusters", rows.len());
    for r in &rows {
        assert_eq!(r["kind"], "serverless", "{r}");
        eprintln!("  {} {} {}", r["path"], r["state"], r["network"]);
    }

    let Some(s) = pick(&rows) else {
        eprintln!("SKIPPED import: no ready serverless cluster");
        return;
    };
    let path = s["path"].as_str().unwrap();
    live.ok(&[
        "clusters",
        "import",
        "live",
        path,
        "--name",
        "live-serverless",
    ]);
    assert!(config().contains("token: provider:live"), "{}", config());
    if !connect(
        &live,
        "live-serverless",
        s["network"].as_str().unwrap_or_default(),
    ) {
        return;
    }
    if config().contains("schema-registry-url: http") {
        let r = live.run(
            &["-c", "live-serverless", "schema", "ls", "-o", "name"],
            Duration::from_secs(30),
        );
        assert!(r.ok, "schema ls: {}", r.err);
        eprintln!("live-serverless: {} subjects", r.out.lines().count());
    }
}
