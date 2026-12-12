//! `kaf apply -f` / `kaf delete -f` and the ACL commands against a real
//! broker (RFC 0011). Skipped unless `KAF_TEST_BROKERS` is set.

use std::io::Write;
use std::process::{Command, Output, Stdio};

fn kaf_bin() -> String {
    std::env::var("KAF_TEST_BIN").unwrap_or_else(|_| env!("CARGO_BIN_EXE_kaf").to_string())
}

struct Env {
    brokers: String,
    config: tempfile::TempDir,
    cleanup: kaf_testkit::Cleanup,
}

impl Env {
    fn new(brokers: String) -> Self {
        let config = tempfile::tempdir().unwrap();
        std::fs::write(config.path().join("config"), "clusters: []\n").unwrap();
        Self {
            cleanup: kaf_testkit::Cleanup::new(&brokers),
            brokers,
            config,
        }
    }

    fn kaf(&self, args: &[&str], input: &[u8]) -> (String, String, bool) {
        let mut child = Command::new(kaf_bin())
            .args(["-b", &self.brokers, "--color", "never"])
            .args(args)
            .env("KAF_CONFIG", self.config.path().join("config"))
            .env("NO_COLOR", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        let input = input.to_vec();
        let writer = std::thread::spawn(move || {
            let _ = stdin.write_all(&input);
        });
        let out = child.wait_with_output().unwrap();
        writer.join().unwrap();
        (
            String::from_utf8_lossy(&out.stdout).into_owned(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
            out.status.success(),
        )
    }

    fn ok(&self, args: &[&str], input: &[u8]) -> String {
        let (out, err, ok) = self.kaf(args, input);
        assert!(ok, "kaf {args:?} failed: {err}");
        out
    }

    fn run_output(&self, args: &[&str]) -> Output {
        Command::new(kaf_bin())
            .args(["-b", &self.brokers, "--color", "never"])
            .args(args)
            .env("KAF_CONFIG", self.config.path().join("config"))
            .env("NO_COLOR", "1")
            .output()
            .unwrap()
    }
}

fn actions(out: &str) -> Vec<String> {
    let v: serde_json::Value = serde_json::from_str(out)
        .unwrap_or_else(|e| panic!("apply -o json is not JSON ({e}): {out}"));
    v.as_array()
        .unwrap()
        .iter()
        .map(|r| r["action"].as_str().unwrap().to_string())
        .collect()
}

#[test]
fn apply_describe_round_trip_and_delete() {
    let Some(brokers) = std::env::var("KAF_TEST_BROKERS")
        .ok()
        .filter(|b| !b.is_empty())
    else {
        eprintln!("KAF_TEST_BROKERS not set; skipping");
        return;
    };
    let env = Env::new(brokers);
    let topic = env.cleanup.topic(kaf_testkit::unique("manifest-it-topic"));
    let group = env.cleanup.group(kaf_testkit::unique("manifest-it-group"));
    let principal = format!("User:{}", kaf_testkit::unique("manifest-it-user"));

    let dir = tempfile::tempdir().unwrap();
    let manifest = dir.path().join("manifest.yaml");
    std::fs::write(
        &manifest,
        format!(
            "apiVersion: kaf/v1\n\
             kind: Topic\n\
             metadata:\n  name: {topic}\n\
             spec:\n  partitions: 2\n  replicationFactor: 1\n  configs:\n    retention.ms: \"100000\"\n\
             ---\n\
             kind: Acl\n\
             spec:\n  resourceType: topic\n  resourceName: {topic}\n  principal: {principal}\n  operation: read\n\
             ---\n\
             kind: ConsumerGroup\n\
             metadata:\n  name: {group}\n\
             spec:\n  offsets:\n    - topic: {topic}\n      partition: 0\n      offset: 0\n"
        ),
    )
    .unwrap();
    let file = manifest.to_str().unwrap();

    // Dry run creates nothing (group would be configured by its offsets).
    let out = env.ok(&["apply", "-f", file, "--dry-run", "-y", "-o", "json"], b"");
    assert_eq!(
        actions(&out),
        ["would create", "would create", "would configure"]
    );

    let out = env.ok(&["apply", "-f", file, "-y", "-o", "json"], b"");
    assert_eq!(actions(&out), ["created", "created", "configured"], "{out}");
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!(v[0]["partitions"], 2, "{out}");

    // Idempotent: a second apply changes nothing.
    let out = env.ok(&["apply", "-f", file, "-y", "-o", "json"], b"");
    assert_eq!(
        actions(&out),
        ["unchanged", "unchanged", "unchanged"],
        "{out}"
    );

    // The ACL commands see the same binding, in machine formats.
    let out = env.ok(&["acls", "--topic", &topic, "-o", "json"], b"");
    let v: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert!(
        v.as_array()
            .unwrap()
            .iter()
            .any(|b| b["principal"] == principal && b["operation"] == "read"),
        "{out}"
    );

    // describe output feeds back into apply unchanged.
    let described = env.ok(&["topic", "describe", &topic, "-o", "yaml"], b"");
    let out = env.ok(
        &["apply", "-f", "-", "--dry-run", "-y", "-o", "json"],
        described.as_bytes(),
    );
    assert_eq!(actions(&out), ["unchanged"], "{out}");

    // Delete by manifest, then everything is gone (and re-deleting is fine).
    let out = env.ok(&["delete", "-f", file, "-y", "-o", "json"], b"");
    assert_eq!(actions(&out), ["deleted", "deleted", "deleted"], "{out}");
    let out = env.ok(&["delete", "-f", file, "-y", "-o", "json"], b"");
    assert_eq!(actions(&out), ["absent", "absent", "absent"], "{out}");

    let topics = env.ok(&["topics", "-o", "name"], b"");
    assert!(!topics.lines().any(|t| t == topic), "{topics}");
    let out = env.run_output(&["group", "describe", &group]);
    assert!(!out.status.success(), "group should be gone");
}

#[test]
fn invalid_manifest_is_rejected_without_a_cluster() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("config"), "clusters: []\n").unwrap();
    let mut child = Command::new(kaf_bin())
        .args(["apply", "-f", "-"])
        .env("KAF_CONFIG", dir.path().join("config"))
        .env("NO_COLOR", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"kind: Widget\nmetadata:\n  name: x\n")
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(!out.status.success());
    let err = String::from_utf8_lossy(&out.stderr);
    assert!(err.contains("unknown kind"), "{err}");
    assert!(err.contains("<stdin>"), "{err}");
}
