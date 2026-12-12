//! End-to-end tests of consume/produce/query. Broker tests are skipped
//! unless KAF_TEST_BROKERS is set (e.g. `localhost:9092`).

use std::io::Write;
use std::process::{Command, Stdio};

use serde_json::Value;

/// The binary under test. `KAF_TEST_BIN` overrides it: worktrees share one
/// target dir, so `target/debug/kaf` may belong to another build.
fn kaf_bin() -> String {
    std::env::var("KAF_TEST_BIN").unwrap_or_else(|_| env!("CARGO_BIN_EXE_kaf").to_string())
}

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
    kaf_testkit::unique(&format!("records-cli-{name}"))
}

struct Env {
    brokers: String,
    config: tempfile::TempDir,
    /// Deletes the topics and groups of the test when it ends, also on failure.
    cleanup: kaf_testkit::Cleanup,
}

impl Env {
    fn new(brokers: String) -> Self {
        let config = tempfile::tempdir().unwrap();
        std::fs::write(config.path().join("config"), "clusters: []\n").unwrap();
        let cleanup = kaf_testkit::Cleanup::new(&brokers);
        Self {
            brokers,
            config,
            cleanup,
        }
    }

    /// Runs `kaf` with `input` on stdin; returns (stdout, stderr, success).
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

    async fn topic(&self, name: &str, partitions: i32) -> String {
        use krafka::admin::{CreateTopicsOptions, NewTopic};
        let topic = self.cleanup.topic(unique(name));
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
async fn produce_continue_reports_each_cause_once_and_sends_the_next_line() {
    let Some(b) = brokers() else { return };
    let env = Env::new(b);
    let topic = env.topic("continue", 1).await;
    let (out, err, ok) = env.kaf(
        &[
            "produce",
            &topic,
            "--template",
            "--continue-on-error",
            "-o",
            "jsonl",
        ],
        b"{{ rand_int(2, 1) }}\nvalid\n",
    );
    assert!(!ok, "a partial failure must fail the command");
    let rows = jsonl(&out);
    assert_eq!(rows.len(), 2, "{out}");
    assert_eq!(rows[0]["line"], 1);
    let message = rows[0]["error"].as_str().unwrap();
    let cause = "first argument must not exceed the second";
    assert_eq!(message.matches(cause).count(), 1, "{message}");
    assert_eq!(err.matches(cause).count(), 1, "{err}");
    assert!(err.contains(&format!("error: line 1: {message}")), "{err}");
    assert_eq!(rows[1]["line"], 2);
    assert_eq!(rows[1]["offset"], 0);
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

/// EndTxn can succeed before all partition leaders have applied the markers.
/// A non-following consume snapshots the LSO at startup, so first wait until it
/// covers the observed high watermarks. Do not retry the consume assertions.
async fn wait_for_transaction_markers(client: &kaf_core::client::Client, topic: &str) {
    use std::time::{Duration, Instant};
    let end = client.partition_offsets(topic, None, false).await.unwrap();
    assert!(end.iter().any(|p| p.high > 0));
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let stable = client.partition_offsets(topic, None, true).await.unwrap();
        if stable.len() == end.len()
            && stable
                .iter()
                .zip(&end)
                .all(|(s, h)| s.partition == h.partition && s.high >= h.high)
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "LSO {stable:?} did not reach {end:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test]
async fn transactional_produce_is_all_or_nothing() {
    let Some(b) = brokers() else { return };
    let env = Env::new(b);
    let t = env.topic("txn", 2).await;
    let id = unique("txid");
    let client = kaf_core::client::Client::connect(&kaf_core::client::ConnectSpec {
        bootstrap: env.brokers.split(',').map(String::from).collect(),
        client_id: "kaf-test".into(),
        security_protocol: kaf_core::client::SecurityProtocol::Plaintext,
        tls: None,
        sasl: None,
        timeout: std::time::Duration::from_secs(15),
        proxy: None,
    })
    .await
    .unwrap();

    // Success: all records appear, per-record results come after the commit.
    let res = jsonl(&env.ok(
        &["produce", &t, "--transactional-id", &id, "-o", "jsonl"],
        b"a\nb\nc\n",
    ));
    assert_eq!(res.len(), 3);
    wait_for_transaction_markers(&client, &t).await;
    let seen = env.ok(&["consume", &t, "--read-committed", "-o", "value"], b"");
    let mut lines: Vec<&str> = seen.lines().collect();
    lines.sort();
    assert_eq!(lines, ["a", "b", "c"]);

    // A bad line (invalid hex) aborts the whole transaction: nothing of this
    // input is visible to read_committed readers, and nothing is reported.
    let (out, err, ok) = env.kaf(
        &[
            "produce",
            &t,
            "--transactional-id",
            &id,
            "--input",
            "hex",
            "-o",
            "jsonl",
        ],
        b"6161\n6262\nnot-hex\n6363\n",
    );
    assert!(!ok, "{err}");
    assert!(err.contains("line 3"), "{err}");
    assert!(
        out.is_empty(),
        "no results for an aborted transaction: {out}"
    );
    wait_for_transaction_markers(&client, &t).await;
    let seen = env.ok(&["consume", &t, "--read-committed", "-o", "value"], b"");
    let mut lines: Vec<&str> = seen.lines().collect();
    lines.sort();
    assert_eq!(
        lines,
        ["a", "b", "c"],
        "aborted records must stay invisible"
    );

    // Incompatible flags are rejected up front.
    let (_, err, ok) = env.kaf(
        &[
            "produce",
            &t,
            "--transactional-id",
            &id,
            "--continue-on-error",
        ],
        b"x\n",
    );
    assert!(!ok && err.contains("cannot be used"), "{err}");
    let (_, err, ok) = env.kaf(
        &["produce", &t, "--transactional-id", &id, "--acks", "1"],
        b"x\n",
    );
    assert!(!ok && err.contains("acks=all"), "{err}");
}

#[tokio::test]
async fn partition_check_identifies_the_writer() {
    let Some(b) = brokers() else { return };
    let env = Env::new(b);
    let t = env.topic("pcheck", 6).await;
    let input: String = (0..120).map(|i| format!("customer-{i}:v{i}\n")).collect();
    env.ok(
        &["produce", &t, "-K", ":", "--partitioner", "librdkafka"],
        input.as_bytes(),
    );
    env.ok(
        &["produce", &t, "--partitioner", "round-robin"],
        b"u1\nu2\nu3\n",
    );
    let out = env.ok(
        &[
            "topic",
            "partition-check",
            &t,
            "--sample",
            "50",
            "-o",
            "json",
        ],
        b"",
    );
    let v: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(
        v["explained_by"],
        serde_json::json!(["librdkafka"]),
        "{out}"
    );
    assert_eq!(v["keyed"], 120);
    assert_eq!(v["unkeyed"], 3);
    assert_eq!(v["partitioners"][0]["partitioner"], "librdkafka");
    assert_eq!(v["partitioners"][0]["percent"], 100.0);

    let t2 = env.topic("pcheck-java", 5).await;
    env.ok(&["produce", &t2, "-K", ":"], input.as_bytes());
    let v: Value =
        serde_json::from_str(&env.ok(&["topic", "partition-check", &t2, "-o", "json"], b""))
            .unwrap();
    assert_eq!(
        v["explained_by"],
        serde_json::json!(["java", "librdkafka-murmur2"])
    );

    let t3 = env.topic("pcheck-rr", 6).await;
    let all: String = (0..120).map(|i| format!("k{i}:v\n")).collect();
    env.ok(
        &["produce", &t3, "-K", ":", "--partitioner", "round-robin"],
        all.as_bytes(),
    );
    let v: Value =
        serde_json::from_str(&env.ok(&["topic", "partition-check", &t3, "-o", "json"], b""))
            .unwrap();
    assert_eq!(v["explained_by"], serde_json::json!([]), "{v}");
}

/// Event Hubs AMQP header values are decoded only for provider: eventhubs
/// (audit C9), and malformed values never crash.
#[tokio::test]
async fn event_hubs_headers_only_for_that_provider() {
    let Some(b) = brokers() else { return };
    let env = Env::new(b.clone());
    let t = env.topic("amqp", 1).await;
    let line = |hdr_b64: &str| {
        format!(
            r#"{{"headers":[{{"key":"h","value":"{hdr_b64}","value_encoding":"base64"}}],"value":"v"}}"#
        )
    };
    // 0xA1 0x02 "hi" (AMQP str8), a bare 0x83 (truncated timestamp: kaf 0.2 panicked), plain text.
    let input = [line("oQJoaQ=="), line("gw=="), line("cGxhaW4=")].join("\n");
    env.ok(&["produce", &t, "--input", "jsonl"], input.as_bytes());

    let plain = jsonl(&env.ok(&["consume", &t, "-o", "jsonl"], b""));
    assert_eq!(
        plain[0]["headers"][0]["value"], "oQJoaQ==",
        "generic clusters keep raw bytes"
    );

    // Same broker, but the cluster is declared as Event Hubs.
    std::fs::write(
        env.config.path().join("config"),
        format!(
            "current-cluster: eh\nclusters:\n- name: eh\n  provider: eventhubs\n  brokers: [{b}]\n"
        ),
    )
    .unwrap();
    let eh = jsonl(&env.ok(&["consume", &t, "-o", "jsonl"], b""));
    assert_eq!(eh[0]["headers"][0]["value"], "hi");
    assert_eq!(eh[1]["headers"][0]["value"], "gw==");
    assert_eq!(eh[1]["headers"][0]["value_encoding"], "base64");
    assert_eq!(eh[2]["headers"][0]["value"], "plain");
    // --exact leaves the wire bytes alone.
    let exact = jsonl(&env.ok(&["consume", &t, "-o", "jsonl", "--exact"], b""));
    assert_eq!(exact[0]["headers"][0]["value"], "oQJoaQ==");
}

async fn group_members(brokers: &str, group: &str) -> usize {
    let kafka = krafka::Kafka::builder(brokers).connect().await.unwrap();
    let mut d = kafka
        .admin()
        .describe_consumer_groups(
            [group],
            krafka::admin::DescribeConsumerGroupsOptions::default(),
        )
        .await
        .unwrap();
    d.remove(group)
        .and_then(Result::ok)
        .map_or(0, |g| g.members.len())
}

#[tokio::test]
async fn consume_as_group_commits_only_on_request() {
    let Some(b) = brokers() else { return };
    let env = Env::new(b.clone());
    let t = env.topic("grp", 2).await;
    let lines: String = (0..6).map(|i| format!("v{i}\n")).collect();
    env.ok(
        &["produce", &t, "--partitioner", "round-robin"],
        lines.as_bytes(),
    );
    let count = |out: String| out.lines().count();

    // Without --commit the group's offsets never move: reading twice gives
    // the same records.
    let g1 = env.cleanup.group(unique("g-nocommit"));
    assert_eq!(
        count(env.ok(&["consume", &t, "-g", &g1, "-o", "value"], b"")),
        6
    );
    assert_eq!(
        count(env.ok(&["consume", &t, "-g", &g1, "-o", "value"], b"")),
        6
    );

    // With --commit the next member of the group continues where this one stopped.
    let g2 = env.cleanup.group(unique("g-commit"));
    assert_eq!(
        count(env.ok(&["consume", &t, "-g", &g2, "--commit", "-o", "value"], b"")),
        6
    );
    assert_eq!(
        count(env.ok(&["consume", &t, "-g", &g2, "-o", "value"], b"")),
        0
    );
    env.ok(
        &["produce", &t, "--partitioner", "round-robin"],
        b"w0\nw1\nw2\n",
    );
    let more = env.ok(&["consume", &t, "-g", &g2, "--commit", "-o", "value"], b"");
    let mut got: Vec<&str> = more.lines().collect();
    got.sort();
    assert_eq!(got, ["w0", "w1", "w2"]);
    // The group left again: no lingering members.
    assert_eq!(group_members(&b, &g2).await, 0);

    // --offset other than oldest/newest is explained, not ignored.
    let (_, err, ok) = env.kaf(&["consume", &t, "-g", &g2, "--offset", "3"], b"");
    assert!(!ok && err.contains("committed offsets"), "{err}");
    // -p conflicts with -g.
    let (_, err, ok) = env.kaf(&["consume", &t, "-g", &g2, "-p", "0"], b"");
    assert!(!ok && err.contains("-p cannot be combined"), "{err}");
}

#[tokio::test]
async fn consume_max_messages_zero_prints_nothing() {
    let Some(b) = brokers() else { return };
    let env = Env::new(b);
    let t = env.topic("maxzero", 1).await;
    env.ok(&["produce", &t], b"a\nb\nc\n");
    let out = env.ok(&["consume", &t, "--max-messages", "0", "-o", "value"], b"");
    assert!(out.trim().is_empty(), "{out:?}");
    let out = env.ok(&["consume", &t, "--max-messages", "1", "-o", "value"], b"");
    assert_eq!(out.lines().count(), 1, "{out:?}");

    // Even --follow ends at once (an empty topic would otherwise wait for
    // records forever): bounded, and it succeeds.
    let empty = env.topic("maxzero-empty", 1).await;
    let (out, err, status) =
        kaf_bounded(&env, &["consume", &empty, "-f", "--max-messages", "0"], 20);
    assert_eq!(
        status,
        Some(true),
        "-f --max-messages 0 must exit 0 quickly: {err}"
    );
    assert!(out.is_empty());
}

/// A group can look empty after a transient join and exit. Check the
/// socket as well: there must be no connection, let alone a JoinGroup.
#[test]
fn consume_max_messages_zero_never_connects() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let env = Env::new(listener.local_addr().unwrap().to_string());
    for follow in [false, true] {
        let mut args = vec![
            "consume",
            "topic",
            "-g",
            "group",
            "--commit",
            "--max-messages",
            "0",
        ];
        if follow {
            args.push("-f");
        }
        let (out, err, status) = kaf_bounded(&env, &args, 10);
        assert_eq!(status, Some(true), "follow={follow}: {err}");
        assert!(out.is_empty());
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
}

#[tokio::test]
async fn consume_max_messages_zero_leaves_group_offsets_untouched() {
    let Some(b) = brokers() else { return };
    let env = Env::new(b.clone());
    let t = env.topic("maxzero-grp", 1).await;
    env.ok(&["produce", &t], b"a\nb\nc\n");
    let group = env.cleanup.group(unique("g-maxzero"));
    for follow in [false, true] {
        let mut args = vec![
            "consume",
            &t,
            "-g",
            &group,
            "--commit",
            "--max-messages",
            "0",
        ];
        if follow {
            args.push("-f");
        }
        let (out, err, status) = kaf_bounded(&env, &args, 20);
        assert_eq!(status, Some(true), "follow={follow}: {err}");
        assert!(out.is_empty());
        assert_eq!(group_members(&b, &group).await, 0);
    }
    // Nothing was committed: the group still starts at the beginning.
    let all = env.ok(&["consume", &t, "-g", &group, "-o", "value"], b"");
    assert_eq!(all.lines().count(), 3, "{all:?}");
}

/// `-l 0` is "no limit" as in kaf 0.2, where 0 was the flag's default; it is
/// not an early exit. Covers plain, follow and group consumption.
#[tokio::test]
async fn consume_limit_zero_means_unlimited() {
    let Some(b) = brokers() else { return };
    let env = Env::new(b);
    let t = env.topic("limitzero", 2).await;
    env.ok(
        &["produce", &t, "--partitioner", "round-robin"],
        b"a\nb\nc\nd\n",
    );

    let out = env.ok(&["consume", &t, "-l", "0", "-o", "value"], b"");
    assert_eq!(out.lines().count(), 4, "{out:?}");
    // The positive limit is still per partition.
    let out = env.ok(&["consume", &t, "-l", "1", "-o", "value"], b"");
    assert_eq!(out.lines().count(), 2, "{out:?}");

    // --follow with -l 0 keeps following; --max-messages ends it after all
    // four records (bounded, so a regression to "exit at once" or "hang"
    // both fail).
    let (out, err, status) = kaf_bounded(
        &env,
        &[
            "consume",
            &t,
            "-f",
            "-l",
            "0",
            "--max-messages",
            "4",
            "-o",
            "value",
        ],
        30,
    );
    assert_eq!(status, Some(true), "{err}");
    assert_eq!(out.lines().count(), 4, "{out:?}");

    // As a group member (no live members, so no confirmation is needed).
    let group = env.cleanup.group(unique("g-limitzero"));
    let out = env.ok(
        &[
            "consume", &t, "-g", &group, "-l", "0", "--commit", "-o", "value",
        ],
        b"",
    );
    assert_eq!(out.lines().count(), 4, "{out:?}");
}

/// Runs `kaf` without a terminal (stdin closed, stdout piped) and kills it
/// after `secs`. Returns (stdout, stderr, Some(success)), or `None` for the
/// status when it had to be killed.
fn kaf_bounded(env: &Env, args: &[&str], secs: u64) -> (String, String, Option<bool>) {
    use std::io::Read;
    let mut child = Command::new(kaf_bin())
        .args(["-b", &env.brokers, "--color", "never"])
        .args(args)
        .env("KAF_CONFIG", env.config.path().join("config"))
        .env("NO_COLOR", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stdout = child.stdout.take().unwrap();
    let mut stderr = child.stderr.take().unwrap();
    let out = std::thread::spawn(move || {
        let mut s = String::new();
        let _ = stdout.read_to_string(&mut s);
        s
    });
    let err = std::thread::spawn(move || {
        let mut s = String::new();
        let _ = stderr.read_to_string(&mut s);
        s
    });
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(secs);
    let status = loop {
        if let Some(s) = child.try_wait().unwrap() {
            break Some(s.success());
        }
        if std::time::Instant::now() >= deadline {
            // SIGINT first so a group member leaves the group.
            let _ = Command::new("kill")
                .args(["-INT", &child.id().to_string()])
                .status();
            std::thread::sleep(std::time::Duration::from_secs(2));
            let _ = child.kill();
            let _ = child.wait();
            break None;
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    };
    (out.join().unwrap(), err.join().unwrap(), status)
}

/// Stops the child on drop, so a failed assertion cannot leak a group member.
struct KillOnDrop(std::process::Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        let _ = Command::new("kill")
            .args(["-INT", &self.0.id().to_string()])
            .status();
        for _ in 0..50 {
            if self.0.try_wait().ok().flatten().is_some() {
                return;
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
        }
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[tokio::test]
async fn consume_refuses_to_join_a_live_group_without_yes() {
    let Some(b) = brokers() else { return };
    let env = Env::new(b.clone());
    let t = env.topic("live", 1).await;
    env.ok(&["produce", &t], b"x\ny\n");
    let group = env.cleanup.group(unique("g-live"));

    // A long-running member of the group.
    let follower = KillOnDrop(
        Command::new(kaf_bin())
            .args(["-b", &b, "consume", &t, "-g", &group, "-f", "-o", "value"])
            .env("KAF_CONFIG", env.config.path().join("config"))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    );
    let mut live = false;
    for _ in 0..100 {
        if group_members(&b, &group).await > 0 {
            live = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    assert!(live, "the follower never joined the group");

    // stdin is not a terminal here, so there is nobody to ask: refuse.
    let (_, err, ok) = env.kaf(&["consume", &t, "-g", &group, "-o", "value"], b"");
    assert!(!ok, "must not join a live group unasked");
    assert!(err.contains("active member") && err.contains("-y"), "{err}");

    // With -y it joins (and, as a second member with nothing to read or after
    // the rebalance, finishes).
    let (_, err, ok) = tokio::time::timeout(
        std::time::Duration::from_secs(60),
        tokio::task::spawn_blocking({
            let (b, config) = (b.clone(), env.config.path().join("config"));
            let (t, group) = (t.clone(), group.clone());
            move || {
                let out = Command::new(kaf_bin())
                    .args(["-b", &b, "-y", "consume", &t, "-g", &group, "-o", "value"])
                    .env("KAF_CONFIG", config)
                    .stdin(Stdio::null())
                    .output()
                    .unwrap();
                (
                    String::new(),
                    String::from_utf8_lossy(&out.stderr).into_owned(),
                    out.status.success(),
                )
            }
        }),
    )
    .await
    .expect("consume -y -g did not terminate")
    .unwrap();
    assert!(ok, "{err}");

    // Interrupt like a user would (the guard sends SIGINT and waits): the
    // consumer leaves the group, so it can be deleted right away (SIGKILL leaves
    // a member until its session ends).
    drop(follower);
}
