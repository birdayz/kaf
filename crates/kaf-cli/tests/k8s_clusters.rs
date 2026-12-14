//! `kaf provider` / `kaf clusters` against the k3d cluster of
//! `crates/kaf-k8s/tests/k3d/setup.sh` (RFC 0011): discover, import (also
//! without a configured provider), sync.
//!
//! ```sh
//! KUBECONFIG=$PWD/target/kaf-test.kubeconfig KAF_TEST_K8S_CONTEXT=k3d-kaf-test \
//!     KAF_TEST_K8S_NAMESPACE=k8s-kafka cargo test -p kaf --test k8s_clusters
//! ```
//!
//! Skipped when the variables are unset. Update the count in `scripts/ci/k8s.sh` when adding tests.

use std::path::PathBuf;
use std::process::{Command, Stdio};

use serde_json::Value;

struct Sandbox {
    dir: tempfile::TempDir,
}

struct Run {
    code: Option<i32>,
    out: String,
    err: String,
}

impl Sandbox {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config");
        std::fs::write(&path, "clusters: []\n").expect("config");
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).expect("chmod");
        }
        Self { dir }
    }

    fn config_path(&self) -> PathBuf {
        self.dir.path().join("config")
    }

    fn run(&self, args: &[&str]) -> Run {
        let out = Command::new(env!("CARGO_BIN_EXE_kaf"))
            .args(args)
            .env("HOME", self.dir.path())
            .env("XDG_CONFIG_HOME", self.dir.path())
            .env("KAF_CONFIG", self.config_path())
            .env("NO_COLOR", "1")
            .env("KAF_SECRET_STORE", "inline")
            .env_remove("KAF_BROKERS")
            .env_remove("KAF_CLUSTER")
            .stdin(Stdio::null())
            .output()
            .expect("run kaf");
        Run {
            code: out.status.code(),
            out: String::from_utf8_lossy(&out.stdout).into_owned(),
            err: String::from_utf8_lossy(&out.stderr).into_owned(),
        }
    }

    fn ok(&self, args: &[&str]) -> Run {
        let r = self.run(args);
        assert!(
            r.code == Some(0),
            "kaf {args:?} failed ({:?}): {}",
            r.code,
            r.err
        );
        r
    }

    fn json(&self, args: &[&str]) -> Value {
        let r = self.ok(args);
        serde_json::from_str(&r.out).unwrap_or_else(|e| panic!("not JSON ({e}): {}", r.out))
    }

    fn config(&self) -> String {
        std::fs::read_to_string(self.config_path()).expect("config")
    }
}

fn env() -> Option<(String, String)> {
    match (
        std::env::var("KAF_TEST_K8S_CONTEXT"),
        std::env::var("KAF_TEST_K8S_NAMESPACE"),
    ) {
        (Ok(c), Ok(n)) => Some((c, n)),
        _ => {
            eprintln!("skipped: set KAF_TEST_K8S_CONTEXT and KAF_TEST_K8S_NAMESPACE");
            None
        }
    }
}

fn row<'a>(rows: &'a Value, path: &str) -> &'a Value {
    rows.as_array()
        .expect("array")
        .iter()
        .find(|r| r["path"] == path)
        .unwrap_or_else(|| panic!("no {path} in {rows}"))
}

#[test]
fn discover_import_and_sync_through_the_cli() {
    let Some((context, ns)) = env() else { return };
    let path = format!("{ns}/my-cluster");
    let entry = format!("k8s/{ns}/my-cluster");

    // `config add k8s` links the entry to the kube context's provider.
    let added = Sandbox::new();
    let r = added.ok(&[
        "config",
        "add",
        "k8s",
        &path,
        "--listener",
        "tls",
        "--no-check",
    ]);
    assert!(r.out.is_empty(), "{}", r.out);
    assert_eq!(
        r.err,
        format!(
            "Using strimzi cluster {path}, listener tls ({}), via k8s://{context}/{ns}.\nAdded cluster {entry:?} and made it current.\n",
            added
                .config()
                .lines()
                .find(|l| l.contains(":19095"))
                .map(|l| l.trim().trim_start_matches("- ").to_string())
                .unwrap_or_default()
        )
    );
    let c = added.config();
    assert!(
        c.contains(&format!(
            "source:\n    provider: {context}\n    id: {path}\n    kind: strimzi\n"
        )),
        "{c}"
    );
    let rows = added.json(&["clusters", "discover", &context, "-o", "json"]);
    assert_eq!(row(&rows, &path)["added"], entry.as_str());
    let synced = added.json(&["clusters", "sync", "-o", "json"]);
    assert_eq!(synced[0]["result"], "unchanged", "{synced}");
    let ls = added.json(&["provider", "ls", "-o", "json"]);
    assert_eq!(ls[0]["name"], context.as_str());
    assert_eq!(ls[0]["clusters"], 1);

    // With a k8s provider of the context, the entry belongs to it.
    let owned = Sandbox::new();
    owned.ok(&[
        "provider",
        "add",
        "k8s",
        "mine",
        "--context",
        &context,
        "-n",
        &ns,
    ]);
    owned.ok(&[
        "config",
        "add",
        "k8s",
        &path,
        "--listener",
        "tls",
        "--no-check",
    ]);
    assert!(
        owned
            .config()
            .contains(&format!("source:\n    provider: mine\n    id: {path}\n")),
        "{}",
        owned.config()
    );
    let rows = owned.json(&["clusters", "discover", "mine", "-o", "json"]);
    assert_eq!(row(&rows, &path)["added"], entry.as_str());
    let synced = owned.json(&["clusters", "sync", "--provider", "mine", "-o", "json"]);
    assert_eq!(synced[0]["result"], "unchanged", "{synced}");

    // A provider without --context follows the current context.
    let floating = Sandbox::new();
    floating.ok(&["provider", "add", "k8s", "floating", "-n", &ns]);
    floating.ok(&["provider", "edit", "floating", "--unset", "context"]);
    floating.ok(&[
        "--kube-context",
        &context,
        "config",
        "add",
        "k8s",
        &path,
        "--listener",
        "tls",
        "--no-check",
    ]);
    assert!(
        floating
            .config()
            .contains("source:\n    provider: floating\n"),
        "{}",
        floating.config()
    );
    let synced = floating.json(&["clusters", "sync", "--provider", "floating", "-o", "json"]);
    assert_eq!(synced[0]["result"], "unchanged", "{synced}");

    // Without a configured provider: the kube context is one.
    let implicit = Sandbox::new();
    let rows = implicit.json(&[
        "clusters", "discover", &context, "--kind", "strimzi", "-o", "json",
    ]);
    assert_eq!(row(&rows, &path)["added"], Value::Null);
    let r = implicit.ok(&["clusters", "import", &context, &path, "--listener", "tls"]);
    assert!(
        r.err.contains(&format!("Added cluster {entry:?}")),
        "{}",
        r.err
    );
    assert!(
        r.err.contains("Connected in"),
        "the check goes through the tunnel: {}",
        r.err
    );
    let c = implicit.config();
    assert!(
        c.contains(&format!(
            "source:\n    provider: {context}\n    id: {path}\n    kind: strimzi\n"
        )),
        "{c}"
    );
    assert!(c.contains(&format!("via: k8s://{context}/{ns}")), "{c}");

    // A configured provider.
    let sb = Sandbox::new();
    sb.ok(&[
        "provider",
        "add",
        "k8s",
        "k3d",
        "--context",
        &context,
        "-n",
        &ns,
    ]);
    let st = sb.json(&["provider", "status", "k3d", "-o", "json"]);
    assert_eq!(st[0]["reachable"], true, "{st}");
    let rows = sb.json(&["clusters", "discover", "k3d", "-o", "json"]);
    assert_eq!(row(&rows, &path)["kind"], "strimzi");
    sb.ok(&[
        "clusters",
        "import",
        "k3d",
        "my-cluster",
        "--listener",
        "tls",
        "--no-check",
    ]);
    let rows = sb.json(&["clusters", "discover", "-o", "json"]);
    assert_eq!(row(&rows, &path)["added"], entry.as_str());
    // Importing again replaces the entry from the same source (audit S7).
    let r = sb.ok(&[
        "clusters",
        "import",
        "k3d",
        &path,
        "--listener",
        "tls",
        "--no-check",
    ]);
    assert!(
        r.err.contains(&format!("Updated cluster {entry:?}")),
        "{}",
        r.err
    );
    // The same name from another source is not replaced without --force.
    let r = implicit.ok(&[
        "clusters",
        "import",
        &context,
        &path,
        "--listener",
        "tls",
        "--no-check",
    ]);
    assert!(r.err.contains("Updated cluster"), "{}", r.err);
    let other = Sandbox::new();
    std::fs::write(
        other.config_path(),
        format!("clusters:\n- {{name: {entry}, brokers: ['x:1']}}\n"),
    )
    .unwrap();
    let r = other.run(&[
        "clusters",
        "import",
        &context,
        &path,
        "--listener",
        "tls",
        "--no-check",
    ]);
    assert!(
        r.code != Some(0) && r.err.contains("a different cluster with that name exists"),
        "{}",
        r.err
    );
    let ls = sb.json(&["provider", "ls", "-o", "json"]);
    assert_eq!(ls[0]["clusters"], 1);

    let synced = sb.json(&["clusters", "sync", "-o", "json"]);
    assert_eq!(synced[0]["result"], "unchanged", "{synced}");

    // A stale broker list is reported, saved only without --dry-run.
    let fresh = sb.config();
    let stale = fresh.replacen(
        &format!("- kafka-bootstrap.{ns}.svc:"),
        "- stale.invalid:",
        1,
    );
    assert_ne!(stale, fresh, "{fresh}");
    std::fs::write(sb.config_path(), &stale).unwrap();
    let synced = sb.json(&["clusters", "sync", &entry, "--dry-run", "-o", "json"]);
    assert_eq!(synced[0]["result"], "changed");
    assert_eq!(synced[0]["changes"][0]["field"], "brokers");
    assert_eq!(synced[0]["saved"], false);
    assert_eq!(sb.config(), stale);
    let synced = sb.json(&["clusters", "sync", "--provider", "k3d", "-o", "json"]);
    assert_eq!(synced[0]["saved"], true);
    assert_eq!(sb.config(), fresh);

    // A cluster gone from its source is reported and kept, nothing is saved.
    let gone = fresh.replace(&format!("id: {path}"), &format!("id: {ns}/no-such-cluster"));
    std::fs::write(sb.config_path(), &gone).unwrap();
    let r = sb.ok(&["clusters", "sync", "-o", "json"]);
    let synced: Value = serde_json::from_str(&r.out).unwrap();
    assert_eq!(synced[0]["result"], "gone", "{synced}");
    assert_eq!(synced[0]["saved"], false);
    assert!(
        r.err
            .contains(&format!("{entry:?} no longer exists in provider \"k3d\"")),
        "{}",
        r.err
    );
    assert_eq!(sb.config(), gone);
    std::fs::write(sb.config_path(), &fresh).unwrap();

    // Import flags: --name and --use; --user alone names a user resource,
    // with --password it is a SASL user (which a mutual TLS listener refuses).
    let r = sb.run(&["clusters", "import", "k3d", "--all", &path]);
    assert!(r.code != Some(0) && r.err.contains("not both"), "{}", r.err);
    let r = sb.run(&[
        "clusters",
        "import",
        "k3d",
        &path,
        "--listener",
        "tls",
        "--user",
        "nope",
        "--no-check",
    ]);
    assert!(
        r.code != Some(0) && r.err.contains("has no user \"nope\""),
        "{}",
        r.err
    );
    let r = sb.run(&[
        "clusters",
        "import",
        "k3d",
        &path,
        "--listener",
        "tls",
        "--user",
        "app",
        "--password",
        "p",
        "--no-check",
    ]);
    assert!(
        r.code != Some(0) && r.err.contains("instead of a password"),
        "{}",
        r.err
    );
    sb.ok(&[
        "clusters",
        "import",
        "k3d",
        &path,
        "--listener",
        "plain",
        "--name",
        "explicit",
        "--use",
        "--no-check",
    ]);
    let c = sb.config();
    assert!(c.starts_with("current-cluster: explicit\n"), "{c}");
    let v: serde_yaml_ng::Value = serde_yaml_ng::from_str(&c).unwrap();
    let e = v["clusters"]
        .as_sequence()
        .unwrap()
        .iter()
        .find(|c| c["name"] == "explicit")
        .unwrap();
    assert_eq!(e["source"]["id"], path.as_str());
    assert_eq!(e["security-protocol"], "PLAINTEXT");

    let r = sb.ok(&["provider", "remove", "k3d", "-y"]);
    assert_eq!(
        r.err,
        format!(
            "Removed provider \"k3d\".\nKept clusters without a source: link: {entry}, explicit.\n"
        )
    );
    assert!(!sb.config().contains("source:"));
}
