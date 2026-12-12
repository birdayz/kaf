//! Cross-client tests: records written by Confluent's own serializers
//! (confluent-kafka for Python, via uv) are decoded by kaf, and records written
//! by kaf are read back by Confluent's deserializers.
//!
//! Needs KAF_TEST_BROKERS, KAF_TEST_SCHEMA_REGISTRY and `uv` (the first run
//! downloads confluent-kafka, ~15 MB; later runs use uv's cache). Skipped
//! otherwise.

use std::io::Write;
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::Value;

struct Env {
    brokers: String,
    registry: String,
    dir: tempfile::TempDir,
    script: PathBuf,
    /// Deletes topics and subjects when the test ends, also on failure.
    cleanup: kaf_testkit::Cleanup,
}

fn env() -> Option<Env> {
    let get = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
    let (Some(brokers), Some(registry)) =
        (get("KAF_TEST_BROKERS"), get("KAF_TEST_SCHEMA_REGISTRY"))
    else {
        eprintln!("KAF_TEST_BROKERS or KAF_TEST_SCHEMA_REGISTRY not set; skipping");
        return None;
    };
    let script =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/confluent_client.py");
    let check = Command::new("uv")
        .args(["run", "--script"])
        .arg(&script)
        .arg("check")
        .output();
    match check {
        Ok(o) if o.status.success() => {}
        Ok(o) => {
            eprintln!(
                "confluent-kafka is not available through uv; skipping: {}",
                String::from_utf8_lossy(&o.stderr)
                    .lines()
                    .last()
                    .unwrap_or_default()
            );
            return None;
        }
        Err(e) => {
            eprintln!("uv not found ({e}); skipping");
            return None;
        }
    }
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("config"), "clusters: []\n").unwrap();
    let cleanup = kaf_testkit::Cleanup::new(&brokers).with_registry(&registry);
    Some(Env {
        brokers,
        registry,
        dir,
        script,
        cleanup,
    })
}

/// Redpanda 23.1 and 23.3 (the weekly matrix rows) reject JSON Schema with
/// HTTP 422; every other row is held to the full feature set.
fn old_registry() -> bool {
    matches!(
        std::env::var("KAF_TEST_BROKER_ROW").as_deref(),
        Ok("redpanda-23.1" | "redpanda-23.3")
    )
}

impl Env {
    fn kaf(&self, args: &[&str], input: &[u8]) -> (String, String, bool) {
        let mut child = Command::new(env!("CARGO_BIN_EXE_kaf"))
            .args([
                "-b",
                &self.brokers,
                "--schema-registry",
                &self.registry,
                "--color",
                "never",
            ])
            .args(args)
            .env("KAF_CONFIG", self.dir.path().join("config"))
            .env("NO_COLOR", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut stdin = child.stdin.take().unwrap();
        let input = input.to_vec();
        let w = std::thread::spawn(move || {
            let _ = stdin.write_all(&input);
        });
        let out = child.wait_with_output().unwrap();
        w.join().unwrap();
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

    fn confluent(&self, args: &[&str]) -> String {
        let out = Command::new("uv")
            .args(["run", "--script"])
            .arg(&self.script)
            .arg(args[0])
            .arg(&self.brokers)
            .arg(&self.registry)
            .args(&args[1..])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "confluent client {args:?}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).into_owned()
    }

    fn jsonl(&self, topic: &str) -> Vec<Value> {
        self.ok(&["consume", topic, "-o", "jsonl"], b"")
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }
}

#[test]
fn confluent_serializers_to_kaf_and_back() {
    let Some(e) = env() else { return };
    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let base = format!("schema-xc-{n}");
    let old = old_registry();
    let formats: &[&str] = if old {
        &["avro", "proto"]
    } else {
        &["avro", "json", "proto"]
    };
    let topics: Vec<String> = formats.iter().map(|s| format!("{base}-{s}")).collect();
    let topic = |fmt: &str| &topics[formats.iter().position(|f| *f == fmt).unwrap()];
    for t in &topics {
        e.cleanup.topic(t.as_str());
        e.ok(&["topic", "create", t, "-p", "1", "-y"], b"");
    }
    if old {
        // The client asserts the registry answers 422 to the JSON Schema.
        e.confluent(&["produce", &base, "--expect-json-422"]);
    } else {
        e.confluent(&["produce", &base]);
    }

    // Confluent -> kaf.
    let avro = e.jsonl(topic("avro"));
    assert_eq!(avro.len(), 2);
    assert_eq!(
        avro[0]["value"],
        serde_json::json!({"id": 1, "customer": "ada", "amount": "12.50", "created": "2024-01-01T00:00:00.000Z", "tags": ["a"]})
    );
    assert_eq!(avro[1]["value"]["customer"], Value::Null);
    assert_eq!(avro[1]["value"]["amount"], "-0.01");
    assert_eq!(
        avro[0]["value_schema"]["subject"],
        format!("{}-value", topic("avro")).as_str()
    );
    assert_eq!(avro[0]["value_schema"]["source"], "prefix-v0");

    if !old {
        let json = e.jsonl(topic("json"));
        assert_eq!(
            json[0]["value"],
            serde_json::json!({"name": "ada", "age": 36})
        );
        assert_eq!(json[0]["value_schema"]["format"], "json");
    }

    // Message indexes: Payment is the first message, Refund the second.
    let proto = e.jsonl(topic("proto"));
    assert_eq!(
        proto[0]["value"],
        serde_json::json!({"id": "p1", "cents": "250"})
    );
    assert_eq!(proto[0]["value_schema"]["message_type"], "x.pay.Payment");
    assert_eq!(proto[1]["value"], serde_json::json!({"paymentId": "p1"}));
    assert_eq!(proto[1]["value_schema"]["message_type"], "x.pay.Refund");

    // kaf -> Confluent: re-produce what kaf read into fresh topics, with the
    // same registered schemas, and let Confluent's deserializers read them.
    let copies: Vec<String> = topics.iter().map(|t| format!("{t}-copy")).collect();
    for (src, dst) in topics.iter().zip(&copies) {
        e.cleanup.topic(dst.as_str());
        e.ok(&["topic", "create", dst, "-p", "1", "-y"], b"");
        let lines = e.ok(&["consume", src, "-o", "jsonl"], b"");
        e.ok(&["produce", dst, "--input", "jsonl"], lines.as_bytes());
    }
    let hex = |t: &str| e.ok(&["consume", t, "-o", "hex"], b"");
    for (src, dst) in topics.iter().zip(&copies) {
        assert_eq!(hex(src), hex(dst), "kaf re-encodes {src} byte for byte");
    }
    let read = |fmt: &str, topic: &str| -> Vec<Value> {
        e.confluent(&["consume", topic, fmt])
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    };
    let copy = |fmt: &str| &copies[formats.iter().position(|f| *f == fmt).unwrap()];
    let a = read("avro", copy("avro"));
    assert_eq!(a[0]["customer"], "ada");
    assert_eq!(a[1]["customer"], Value::Null);
    if !old {
        assert_eq!(
            read("json", copy("json")),
            [serde_json::json!({"name": "ada", "age": 36})]
        );
    }
    // The Confluent deserializer is told the Payment class; the first record is one.
    assert_eq!(
        read("proto", copy("proto"))[0],
        serde_json::json!({"id": "p1", "cents": "250"})
    );

    // Fresh records written by kaf from JSON with the subject's schema.
    let fresh = format!("{base}-fresh");
    e.cleanup.topic(fresh.as_str());
    e.ok(&["topic", "create", &fresh, "-p", "1", "-y"], b"");
    e.ok(
        &["produce", &fresh, "--value-schema", &format!("{}-value", topic("avro"))],
        b"{\"id\":9,\"customer\":\"kaf\",\"amount\":\"3.10\",\"created\":\"2025-05-05T05:05:05.005Z\"}\n",
    );
    let f = e.confluent(&["consume", &fresh, "avro"]);
    let v: Value = serde_json::from_str(f.trim()).unwrap();
    assert_eq!(
        (v["id"].as_i64(), v["customer"].as_str()),
        (Some(9), Some("kaf"))
    );
    assert_eq!(v["amount"], "3.10");
}
