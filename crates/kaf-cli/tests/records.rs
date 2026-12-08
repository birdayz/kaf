//! End-to-end tests of consume/produce/query against a real broker. Skipped
//! unless KAF_TEST_BROKERS is set (e.g. `localhost:9092`).

use std::io::Write;
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::Value;

fn brokers() -> Option<String> {
    match std::env::var("KAF_TEST_BROKERS") {
        Ok(b) if !b.is_empty() => Some(b),
        _ => {
            eprintln!("KAF_TEST_BROKERS not set; skipping broker test");
            None
        }
    }
}

fn unique(name: &str) -> String {
    let n = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("records-cli-{name}-{n}")
}

struct Env {
    brokers: String,
    config: tempfile::TempDir,
}

impl Env {
    fn new(brokers: String) -> Self {
        let config = tempfile::tempdir().unwrap();
        std::fs::write(config.path().join("config"), "clusters: []\n").unwrap();
        Self { brokers, config }
    }

    /// Runs `kaf` with `input` on stdin; returns (stdout, stderr, success).
    fn kaf(&self, args: &[&str], input: &[u8]) -> (String, String, bool) {
        let mut child = Command::new(env!("CARGO_BIN_EXE_kaf"))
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

    async fn topic(&self, name: &str, partitions: i32) -> String {
        use krafka::admin::{CreateTopicsOptions, NewTopic};
        let topic = unique(name);
        let kafka = krafka::Kafka::builder(self.brokers.as_str())
            .connect()
            .await
            .unwrap();
        for (_, r) in kafka
            .admin()
            .create_topics(
                [NewTopic::new(topic.clone(), partitions, -1).unwrap()],
                CreateTopicsOptions::default(),
            )
            .await
            .unwrap()
        {
            r.unwrap();
        }
        // Wait until the topic is readable (leaders elected).
        for _ in 0..50 {
            if self.kaf(&["consume", &topic], b"").2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        topic
    }
}

fn jsonl(out: &str) -> Vec<Value> {
    out.lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

fn sorted(mut v: Vec<Value>) -> Vec<Value> {
    v.sort_by_key(|r| (r["partition"].as_i64(), r["offset"].as_i64()));
    v
}

/// Everything that must survive a copy.
fn essence(r: &Value) -> Value {
    serde_json::json!({
        "partition": r["partition"], "timestamp": r["timestamp"], "headers": r["headers"],
        "key": r["key"], "key_encoding": r["key_encoding"],
        "value": r["value"], "value_encoding": r["value_encoding"],
    })
}

const INPUT: &str = r#"{"partition":0,"timestamp":1700000000123,"key":"k0","value":{"a":1,"n":12345678901234567890.5},"headers":[{"key":"h","value":"v"},{"key":"nul","value":null},{"key":"bin","value":"/w==","value_encoding":"base64"}]}
{"partition":1,"timestamp":"2023-11-14T22:13:21.456Z","key":null,"value":"plain text"}
{"partition":2,"key":"","value":""}
{"partition":1,"key":"/+4=","key_encoding":"base64","value":"3q2+7w==","value_encoding":"base64"}
{"partition":2,"key":"gone","value":null}
"#;

#[tokio::test]
async fn jsonl_round_trip_preserves_everything() {
    let Some(b) = brokers() else { return };
    let env = Env::new(b);
    let src = env.topic("rt-src", 3).await;
    let dst = env.topic("rt-dst", 3).await;
    env.ok(&["produce", &src, "--input", "jsonl"], INPUT.as_bytes());
    let first = env.ok(&["consume", &src, "-o", "jsonl"], b"");
    let records = sorted(jsonl(&first));
    assert_eq!(records.len(), 5);

    env.ok(&["produce", &dst, "--input", "jsonl"], first.as_bytes());
    let second = sorted(jsonl(&env.ok(&["consume", &dst, "-o", "jsonl"], b"")));
    assert_eq!(
        records.iter().map(essence).collect::<Vec<_>>(),
        second.iter().map(essence).collect::<Vec<_>>()
    );

    let by = |k: &str| records.iter().find(|r| r["key"] == k).unwrap().clone();
    // null vs empty keys and values, tombstones, binary, headers, timestamps.
    assert!(
        records
            .iter()
            .any(|r| r["key"].is_null() && r["value"] == "plain text")
    );
    assert_eq!(by("")["value"], "");
    assert!(by("gone")["value"].is_null());
    assert_eq!(by("k0")["value"]["a"], 1);
    assert_eq!(by("k0")["headers"][1]["value"], Value::Null);
    assert_eq!(by("k0")["headers"][2]["value_encoding"], "base64");
    assert_eq!(by("k0")["timestamp"], "2023-11-14T22:13:20.123Z");
    assert_eq!(by("k0")["partition"], 0);
    let bin = records
        .iter()
        .find(|r| r["key_encoding"] == "base64")
        .unwrap();
    assert_eq!(bin["key"], "/+4=");
    assert_eq!(bin["value"], "3q2+7w==");
    assert_eq!(bin["partition"], 1);

    // --exact copies are byte-exact too.
    let exact = env.ok(&["consume", &src, "-o", "jsonl", "--exact"], b"");
    let dst2 = env.topic("rt-exact", 3).await;
    env.ok(&["produce", &dst2, "--input", "jsonl"], exact.as_bytes());
    let again = env.ok(&["consume", &dst2, "-o", "jsonl", "--exact"], b"");
    assert_eq!(
        sorted(jsonl(&exact))
            .iter()
            .map(essence)
            .collect::<Vec<_>>(),
        sorted(jsonl(&again))
            .iter()
            .map(essence)
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn json_each_row_kaf_02_compatibility() {
    let Some(b) = brokers() else { return };
    let env = Env::new(b);
    let t = env.topic("each-row", 1).await;
    // The RFC 0002 example, as written by kaf 0.2.
    let line = r#"{"topic":"t","partition":0,"offset":0,"timestamp":"2025-07-04T12:53:46.841+02:00","headers":[{"key":"h1","value":"hv1"}],"key":"1","payload":"{\"data\":1}"}"#;
    env.ok(
        &["produce", &t, "--input", "json-each-row"],
        line.as_bytes(),
    );
    let out = env.ok(&["consume", &t, "-o", "json-each-row"], b"");
    let v: Value = serde_json::from_str(out.trim()).unwrap();
    assert_eq!(v["topic"], t.as_str());
    assert_eq!(v["key"], "1");
    assert_eq!(v["payload"], "{\"data\":1}");
    assert_eq!(
        v["headers"],
        serde_json::json!([{"key": "h1", "value": "hv1"}])
    );
    // Same instant as the input (audit P4: timestamp is honored).
    let jsonl = jsonl(&env.ok(&["consume", &t, "-o", "jsonl"], b""));
    assert_eq!(jsonl[0]["timestamp"], "2025-07-04T10:53:46.841Z");
    // Field set and order is the 0.2 schema.
    let order: Vec<usize> = [
        "topic",
        "partition",
        "offset",
        "timestamp",
        "headers",
        "key",
        "payload",
    ]
    .iter()
    .map(|k| out.find(&format!("\"{k}\":")).unwrap())
    .collect();
    assert!(order.is_sorted(), "{out}");
}

#[tokio::test]
async fn keyless_spreads_and_keyed_matches_partition_for() {
    let Some(b) = brokers() else { return };
    let env = Env::new(b);
    let t = env.topic("spread", 4).await;
    // audit P1: no -k is a null key and spreads over partitions.
    let lines: String = (0..400).map(|i| format!("v{i}\n")).collect();
    env.ok(
        &["produce", &t, "--partitioner", "round-robin"],
        lines.as_bytes(),
    );
    let recs = jsonl(&env.ok(&["consume", &t, "-o", "jsonl"], b""));
    assert_eq!(recs.len(), 400);
    assert!(recs.iter().all(|r| r["key"].is_null()));
    let mut counts = [0; 4];
    for r in &recs {
        counts[r["partition"].as_u64().unwrap() as usize] += 1;
    }
    assert!(counts.iter().all(|&c| c == 100), "{counts:?}");
    let t2 = env.topic("spread-default", 4).await;
    env.ok(&["produce", &t2], lines.as_bytes());
    let recs = jsonl(&env.ok(&["consume", &t2, "-o", "jsonl"], b""));
    let used: std::collections::BTreeSet<_> = recs
        .iter()
        .map(|r| r["partition"].as_u64().unwrap())
        .collect();
    assert!(!used.is_empty());

    // Keyed records land where `topic partition-for` says, for every partitioner.
    let keyed = env.topic("keyed", 7).await;
    for p in ["java", "librdkafka", "sarama"] {
        for key in ["customer-42", "a", "zzz-9"] {
            env.ok(
                &["produce", &keyed, "-k", key, "--partitioner", p],
                p.as_bytes(),
            );
            let pf = jsonl(&env.ok(
                &[
                    "topic",
                    "partition-for",
                    &keyed,
                    key,
                    "--partitioner",
                    p,
                    "-o",
                    "jsonl",
                ],
                b"",
            ));
            let want = pf[0]["partition"].as_i64().unwrap();
            let got = jsonl(&env.ok(
                &[
                    "consume",
                    &keyed,
                    "-o",
                    "jsonl",
                    "--key",
                    key,
                    "--all-partitions",
                ],
                b"",
            ));
            let mine: Vec<_> = got.iter().filter(|r| r["value"] == p).collect();
            assert_eq!(mine.len(), 1, "{p} {key}");
            assert_eq!(mine[0]["partition"].as_i64().unwrap(), want, "{p} {key}");
        }
    }
    // Key-routed query reads only the key's partition and terminates (audit C2).
    let q = jsonl(&env.ok(&["query", &keyed, "-k", "customer-42", "-o", "jsonl"], b""));
    assert_eq!(q.len(), 1); // only the java-partitioned one is in the key's java partition
    assert_eq!(q[0]["value"], "java");
    let all = jsonl(&env.ok(
        &[
            "query",
            &keyed,
            "-k",
            "customer-42",
            "--all-partitions",
            "-o",
            "jsonl",
        ],
        b"",
    ));
    assert_eq!(all.len(), 3);
}

#[tokio::test]
async fn produce_flags_and_errors() {
    let Some(b) = brokers() else { return };
    let env = Env::new(b);
    let t = env.topic("flags", 2).await;
    // Invalid timestamp and hex are hard errors and send nothing (P6, P7).
    let (_, err, ok) = env.kaf(&["produce", &t, "--timestamp", "yesterday"], b"x\n");
    assert!(!ok && err.contains("invalid time"), "{err}");
    let (_, err, ok) = env.kaf(&["produce", &t, "--input", "hex"], b"zz\n");
    assert!(!ok && err.contains("line 1"), "{err}");
    let (_, _, ok) = env.kaf(&["produce", &t, "-p", "9"], b"x\n");
    assert!(!ok);
    assert!(env.ok(&["consume", &t, "-o", "jsonl"], b"").is_empty());

    // Tombstone, key separator, headers, repeat, template, per-record results.
    env.ok(
        &["produce", &t, "-k", "dead", "--tombstone", "-p", "0"],
        b"",
    );
    env.ok(
        &[
            "produce", &t, "-K", ":", "-H", "a:b", "-H", "c:d", "-p", "1",
        ],
        b"k:v:w\n",
    );
    let res = jsonl(&env.ok(
        &[
            "produce",
            &t,
            "-n",
            "3",
            "--template",
            "-p",
            "0",
            "-o",
            "jsonl",
        ],
        b"n={{ i }}\n",
    ));
    assert_eq!(
        res.iter()
            .map(|r| r["offset"].as_i64().unwrap())
            .collect::<Vec<_>>(),
        [1, 2, 3]
    );
    let recs = sorted(jsonl(&env.ok(&["consume", &t, "-o", "jsonl"], b"")));
    assert!(recs[0]["value"].is_null() && recs[0]["key"] == "dead");
    assert_eq!(recs[1]["value"], "n=0");
    assert_eq!(recs[3]["value"], "n=2");
    let kv = recs.last().unwrap();
    assert_eq!(
        (kv["key"].as_str(), kv["value"].as_str()),
        (Some("k"), Some("v:w"))
    );
    assert_eq!(kv["headers"].as_array().unwrap().len(), 2);

    // Header filter (audit C4): extra headers don't hide a record.
    let f = env.ok(&["consume", &t, "--header", "a:b", "-o", "value"], b"");
    assert_eq!(f, "v:w\n");
    let g = env.ok(&["consume", &t, "--grep", "^n=1$", "-o", "value"], b"");
    assert_eq!(g, "n=1\n");
    // Limits.
    let l = env.ok(&["consume", &t, "-p", "0", "-l", "2", "-o", "value"], b"");
    assert_eq!(l.lines().count(), 2);
    let m = env.ok(&["consume", &t, "--max-messages", "3", "-o", "value"], b"");
    assert_eq!(m.lines().count(), 3);
    let n = env.ok(&["consume", &t, "-n", "1", "-o", "value"], b"");
    assert_eq!(n.lines().count(), 2); // last offset of each partition
}
