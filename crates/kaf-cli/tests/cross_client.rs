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

use serde_json::{Value, json};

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

/// The regular cross-client test also runs on older Redpanda registries.
/// Run this one against the stock Confluent registry (including its GUID API).
#[test]
#[ignore = "needs Confluent Schema Registry 8.1.1+; run by the integration job"]
fn confluent_registry_codec_matrix() {
    let Some(e) = env() else { return };
    let base = kaf_testkit::unique("schema-xc");
    let formats = ["avro", "bytes", "json", "protobuf"];
    for fmt in formats {
        let t = e.cleanup.topic(format!("{base}-{fmt}"));
        e.ok(&["topic", "create", &t, "-p", "1", "-y"], b"");
    }
    e.confluent(&["matrix", &base]);
    for fmt in formats {
        let topic = format!("{base}-{fmt}");
        let copy = e.cleanup.topic(format!("{topic}-copy"));
        e.ok(&["topic", "create", &copy, "-p", "1", "-y"], b"");
        let expected = if fmt == "protobuf" {
            json!({"key":{"id":"key-123","cents":"250"},"value":{"paymentId":"val-456"}})
        } else if fmt == "bytes" {
            json!({"key":"key-123ÿ","value":"val-456ÿ"})
        } else {
            json!({"key":{"name":"key-123"},"value":{"name":"val-456"}})
        };
        let lines = e.ok(&["consume", &topic, "--validate", "-o", "jsonl"], b"");
        let rows: Vec<Value> = lines
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(rows.len(), 3, "{fmt}: {lines}");
        for (row, source) in rows.iter().zip(["prefix-v0", "prefix-v1", "header"]) {
            for side in ["key", "value"] {
                assert_eq!(row[side], expected[side], "{fmt} {source}: {row}");
                let info = &row[format!("{side}_schema")];
                let format = if fmt == "bytes" { "avro" } else { fmt };
                assert_eq!(info["format"], format, "{row}");
                assert_eq!(info["source"], source, "{row}");
                if source == "prefix-v0" {
                    assert!(info["id"].as_i64().is_some_and(|id| id > 0));
                } else {
                    uuid::Uuid::parse_str(info["guid"].as_str().unwrap()).unwrap();
                }
            }
            if fmt == "protobuf" {
                assert_eq!(row["key_schema"]["message_type"], "x.pay.Payment");
                assert_eq!(row["value_schema"]["message_type"], "x.pay.Refund");
            }
        }
        e.ok(
            &["produce", &copy, "--validate", "--input", "jsonl"],
            lines.as_bytes(),
        );
        // Compare both sides and the complete header list, not just decoded JSON.
        let wire = |t: &str| -> Vec<Value> {
            e.ok(&["consume", t, "--exact", "-o", "jsonl"], b"")
                .lines()
                .map(|l| {
                    let row: Value = serde_json::from_str(l).unwrap();
                    assert!(row.get("key_schema").is_none() && row.get("value_schema").is_none());
                    json!([
                        row["key"],
                        row["key_encoding"],
                        row["value"],
                        row["value_encoding"],
                        row["headers"]
                    ])
                })
                .collect()
        };
        let original = wire(&topic);
        assert_eq!(original.len(), 3);
        assert_eq!(wire(&copy), original, "{fmt} wire bytes");
        if fmt == "json" {
            assert_ne!(
                rows[2]["key_schema"]["guid"],
                rows[2]["value_schema"]["guid"]
            );
            // No headers or schema metadata in the input: kaf must generate
            // both GUID headers, not just pass through the original record.
            e.ok(
                &[
                    "produce",
                    &copy,
                    "--input",
                    "jsonl",
                    "--validate",
                    "--key-schema",
                    &format!("{topic}-key"),
                    "--value-schema",
                    &format!("{topic}-value"),
                    "--schema-id-in",
                    "header",
                ],
                expected.to_string().as_bytes(),
            );
            let records = wire(&copy);
            assert_eq!(records.len(), 4);
            assert_eq!(records[3], original[2], "fresh JSON Schema headers");
        }
        let result = e.confluent(&["consume", &copy, fmt, "--both"]);
        let actual: Vec<Value> = result
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        let count = if fmt == "json" { 4 } else { 3 };
        assert_eq!(actual, vec![expected; count], "{fmt}");
        if fmt == "json" {
            // Only a GUID-capable registry can catch -H changing numeric
            // headers into GUIDs: both identifiers are present in JSONL.
            let mut row = rows[0].clone();
            let mut headers = Vec::new();
            let mut expected = Vec::new();
            for side in ["key", "value"] {
                let info = &mut row[format!("{side}_schema")];
                uuid::Uuid::parse_str(info["guid"].as_str().unwrap()).unwrap();
                let id = i32::try_from(info["id"].as_i64().unwrap()).unwrap();
                let bytes = [&[0][..], &id.to_be_bytes()].concat();
                let name = format!("__{side}_schema_id");
                info["source"] = json!("header");
                headers.push(json!({"key":name,"value_encoding":"base64","value":kaf_core::record::b64_encode(&bytes)}));
                expected.push((name, bytes));
            }
            row["headers"] = json!(headers);
            e.ok(
                &["produce", &copy, "--input", "jsonl", "-H", "trace:new"],
                row.to_string().as_bytes(),
            );
            let exact = e.ok(&["consume", &copy, "--exact", "-o", "jsonl"], b"");
            assert_eq!(exact.lines().count(), count + 1);
            let last = kaf_core::record::input::parse_record_object(
                exact.lines().last().unwrap().as_bytes(),
                1,
            )
            .unwrap()
            .record;
            assert_eq!(last.headers.len(), 3);
            assert_eq!(last.headers[0].key, "trace");
            assert_eq!(last.headers[0].value.as_deref(), Some(b"new".as_slice()));
            for (h, (name, bytes)) in last.headers[1..].iter().zip(expected) {
                assert_eq!(h.key, name);
                assert_eq!(h.value.as_deref(), Some(bytes.as_slice()));
            }
        }
    }
}

#[test]
fn confluent_serializers_to_kaf_and_back() {
    let Some(e) = env() else { return };
    let base = kaf_testkit::unique("schema-xc");
    let old = kaf_testkit::redpanda_23();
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
        // Clean up even if the registry unexpectedly accepts JSON Schema.
        e.cleanup.subject(format!("{base}-json-value"));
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
    assert_eq!(a.len(), 2);
    assert_eq!(a[0]["customer"], "ada");
    assert_eq!(a[1]["customer"], Value::Null);
    if !old {
        assert_eq!(
            read("json", copy("json")),
            [serde_json::json!({"name": "ada", "age": 36})]
        );
    }
    // The Confluent deserializer is told the Payment class; the first record is one.
    let p = read("proto", copy("proto"));
    assert_eq!(p.len(), 2);
    assert_eq!(p[0], serde_json::json!({"id": "p1", "cents": "250"}));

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
