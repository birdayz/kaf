//! `kaf schema` and Schema Registry consume/produce end to end. Skipped unless
//! both KAF_TEST_BROKERS (any broker) and KAF_TEST_SCHEMA_REGISTRY (e.g.
//! `http://localhost:18081`, Redpanda's registry) are set.

use std::io::Write;
use std::process::{Command, Stdio};

use kaf_core::record::{b64_decode, b64_encode, input::parse_record_object};
use serde_json::{Value, json};

struct Env {
    brokers: String,
    registry: String,
    dir: tempfile::TempDir,
    /// Deletes topics and subjects when the test ends, also on failure.
    cleanup: kaf_testkit::Cleanup,
}

fn env() -> Option<Env> {
    let get = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
    match (get("KAF_TEST_BROKERS"), get("KAF_TEST_SCHEMA_REGISTRY")) {
        (Some(brokers), Some(registry)) => {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join("config"), "clusters: []\n").unwrap();
            let cleanup = kaf_testkit::Cleanup::new(&brokers).with_registry(&registry);
            Some(Env {
                brokers,
                registry,
                dir,
                cleanup,
            })
        }
        _ => {
            eprintln!("KAF_TEST_BROKERS or KAF_TEST_SCHEMA_REGISTRY not set; skipping");
            None
        }
    }
}

fn unique(name: &str) -> String {
    kaf_testkit::unique(&format!("schema-cli-{name}"))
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

    fn file(&self, name: &str, text: &str) -> String {
        let p = self.dir.path().join(name);
        std::fs::write(&p, text).unwrap();
        p.display().to_string()
    }

    fn topic(&self, name: &str) -> String {
        let t = self.cleanup.topic(unique(name));
        self.ok(&["topic", "create", &t, "-p", "1", "-y"], b"");
        t
    }

    fn jsonl(&self, topic: &str) -> Vec<Value> {
        self.ok(&["consume", topic, "-o", "jsonl"], b"")
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }
}

/// Three contexts assign ID 2 to three different writers. Export each
/// reference graph to a fourth context and exercise both sets of GUIDs on
/// the same topic. No numeric ID or context hint is supplied to consume.
#[test]
#[ignore = "requires Confluent Schema Registry with contexts and GUIDs; run in CI"]
fn confluent_context_migration_and_header_replay() {
    let Some(e) = env() else { return };
    let topic = e.topic("ctx");
    let copy = e.topic("ctx-copy");
    let target = format!(".{topic}-target");
    let run = |args: &[&str]| -> Value {
        let mut cmd = vec!["schema"];
        cmd.extend_from_slice(args);
        cmd.extend(["-o", "json"]);
        serde_json::from_str(&e.ok(&cmd, b"")).unwrap()
    };
    let mut expected = Vec::new();
    let input = br#"{"to":{"city":"Berlin"}}"#;
    for (ext, fmt, name, dep, main, bytes) in [
        (
            "avsc",
            "avro",
            "shop.Address",
            r#"{"type":"record","name":"Address","namespace":"shop","fields":[{"name":"city","type":"string"}]}"#,
            r#"{"type":"record","name":"Payment","namespace":"shop","fields":[{"name":"to","type":"shop.Address"}]}"#,
            &b"\x0cBerlin"[..],
        ),
        (
            "proto",
            "protobuf",
            "address.proto",
            r#"syntax="proto3"; package shop; message Address { string city=1; }"#,
            r#"syntax="proto3"; package shop; import "address.proto"; message Payment { Address to=1; }"#,
            &b"\x0a\x08\x0a\x06Berlin"[..],
        ),
        (
            "json",
            "json",
            "address.json",
            r#"{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}"#,
            r#"{"type":"object","properties":{"to":{"$ref":"address.json"}},"required":["to"]}"#,
            &input[..],
        ),
    ] {
        let src = format!(".{topic}-{ext}");
        let writer = format!("writer-{ext}");
        let address = format!("dep-{ext}");
        for ctx in [&src, &target] {
            e.cleanup.subject(format!(":{ctx}:{writer}"));
            e.cleanup.subject(format!(":{ctx}:{address}"));
        }
        let dep_file = e.file(&format!("dep.{ext}"), dep);
        let main_file = e.file(&format!("writer.{ext}"), main);
        let registered = run(&["register", &address, "-f", &dep_file, "--context", &src]);
        assert_eq!(registered["id"], 1);
        let binding = format!("{name}={address}@1");
        let original = run(&[
            "register",
            &writer,
            "-f",
            &main_file,
            "--ref",
            &binding,
            "--context",
            &src,
        ]);
        assert_eq!(original["id"], 2);
        let id = run(&["get", "id:2", "--context", &src]);
        assert_eq!(id["guid"], original["guid"]);
        assert_eq!(id["schema_type"], fmt);
        assert_eq!(
            id["used_by"],
            json!([{"subject":format!(":{src}:{writer}"),"version":1}])
        );
        let dir = e.dir.path().join(ext).display().to_string();
        let backup = run(&["export", &dir, "--context", &src]);
        assert_eq!(backup.as_array().unwrap().len(), 2);
        assert_eq!(backup[1]["guid"], original["guid"]);
        assert_eq!(
            backup[1]["references"][0]["subject"],
            format!(":{src}:{address}")
        );
        // Force a real reference-version rewrite rather than a 1 -> 1 copy.
        let mapped = if ext == "avsc" {
            let prior = e.file("prior.avsc",r#"{"type":"record","name":"Address","namespace":"shop","fields":[{"name":"city","type":"string"},{"name":"country","type":"string","default":""}]}"#);
            run(&["register", &address, "-f", &prior, "--context", &target]);
            2
        } else {
            1
        };
        let plan = run(&["import", &dir, "--context", &target, "--dry-run"]);
        assert_eq!(plan.as_array().unwrap().len(), 2);
        assert!(
            plan.as_array()
                .unwrap()
                .iter()
                .all(|r| r["status"] == "would-register")
        );
        for (status, dry_run) in [("registered", false), ("exists", true), ("exists", false)] {
            let mut args = vec!["import", &dir, "--context", &target];
            if dry_run {
                args.push("--dry-run");
            }
            let rows = run(&args);
            assert_eq!(rows.as_array().unwrap().len(), 2);
            assert_eq!(rows[0]["version"], mapped);
            assert_eq!(rows[1]["version"], 1);
            assert_eq!(rows[0]["subject"], format!(":{target}:{address}"));
            assert_eq!(rows[1]["subject"], format!(":{target}:{writer}"));
            assert!(
                rows.as_array()
                    .unwrap()
                    .iter()
                    .all(|r| r["status"] == status)
            );
        }
        if mapped == 2 {
            let diff = run(&["diff", &format!("{address}@1"), "2", "--context", &target]);
            assert_eq!(diff["identical"], false);
            assert!(diff["unified"].as_str().unwrap().contains("country"));
        }
        let dest = run(&["describe", &writer, "--context", &target]);
        assert_eq!(
            dest["references"],
            json!([{"name":name,"subject":format!(":{target}:{address}"),"version":mapped}])
        );
        assert_ne!(dest["guid"], original["guid"]);
        for version in [original, dest] {
            let subject = version["subject"].as_str().unwrap();
            let guid = uuid::Uuid::parse_str(version["guid"].as_str().unwrap()).unwrap();
            let mut header = [&[1][..], guid.as_bytes()].concat();
            if ext == "proto" {
                header.push(0);
            }
            expected.push((fmt, guid, bytes, header));
            e.ok(
                &[
                    "produce",
                    &topic,
                    "--value-schema",
                    subject,
                    "--schema-id-in",
                    "header",
                    "--validate",
                ],
                input,
            );
        }
    }
    let data = e.ok(&["consume", &topic, "--validate", "-o", "jsonl"], b"");
    e.ok(
        &["produce", &copy, "--input", "jsonl", "--validate"],
        data.as_bytes(),
    );
    for t in [&topic, &copy] {
        let rows = e.jsonl(t);
        let exact = e.ok(&["consume", t, "--exact", "-o", "jsonl"], b"");
        assert_eq!(rows.len(), 6);
        assert_eq!(exact.lines().count(), 6);
        for ((decoded, line), (fmt, guid, bytes, header)) in
            rows.iter().zip(exact.lines()).zip(&expected)
        {
            let raw = parse_record_object(line.as_bytes(), 1).unwrap().record;
            assert_eq!(raw.value.as_deref(), Some(*bytes));
            assert_eq!(raw.headers.len(), 1);
            assert_eq!(raw.headers[0].key, "__value_schema_id");
            assert_eq!(raw.headers[0].value.as_deref(), Some(header.as_slice()));
            assert_eq!(decoded["value"], json!({"to":{"city":"Berlin"}}));
            let info = &decoded["value_schema"];
            assert_eq!(info["source"], "header");
            assert_eq!(info["format"], *fmt);
            assert_eq!(info["guid"], guid.to_string());
            assert!(info["id"].is_null());
        }
    }
}

#[test]
fn avro_with_references_round_trips_through_jsonl() {
    let Some(e) = env() else { return };
    let address = e.cleanup.subject(unique("address"));
    let orders = e.topic("orders");
    let copy = e.topic("orders-copy");
    let subject = format!("{orders}-value");
    let a = e.file(
        "address.avsc",
        r#"{"type":"record","name":"Address","namespace":"shop","fields":[{"name":"city","type":"string"}]}"#,
    );
    let o = e.file(
        "order.avsc",
        r#"{"type":"record","name":"Order","namespace":"shop","fields":[{"name":"id","type":"long"},
            {"name":"to","type":"shop.Address"},
            {"name":"amount","type":{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}},
            {"name":"note","type":["null","string"],"default":null}]}"#,
    );
    e.ok(&["schema", "register", &address, "-f", &a], b"");
    let reg: Value = serde_json::from_str(&e.ok(
        &[
            "schema",
            "register",
            &subject,
            "-f",
            &o,
            "--ref",
            &format!("shop.Address={address}@1"),
            "-o",
            "json",
        ],
        b"",
    ))
    .unwrap();
    let id = reg["id"].as_i64().unwrap();
    assert_eq!(reg["version"], 1);
    assert_eq!(reg["existing"], false);
    let again: Value = serde_json::from_str(&e.ok(
        &[
            "schema",
            "register",
            &subject,
            "-f",
            &o,
            "--ref",
            &format!("shop.Address={address}"),
            "-o",
            "json",
        ],
        b"",
    ))
    .unwrap();
    assert_eq!(again["existing"], true);

    let input = b"{\"id\":1,\"to\":{\"city\":\"Berlin\"},\"amount\":\"12.50\",\"note\":\"x\"}\n{\"id\":2,\"to\":{\"city\":\"Paris\"},\"amount\":\"-0.01\"}\n";
    e.ok(&["produce", &orders, "--value-schema", "auto"], input);
    e.ok(&["produce", &orders], b"not avro\n");

    let recs = e.jsonl(&orders);
    assert_eq!(recs.len(), 3);
    assert_eq!(recs[0]["value"]["to"]["city"], "Berlin");
    assert_eq!(recs[1]["value"]["amount"], "-0.01");
    assert_eq!(recs[1]["value"]["note"], Value::Null);
    let schema = &recs[0]["value_schema"];
    assert_eq!(schema["format"], "avro");
    assert_eq!(schema["id"], id);
    assert_eq!(schema["subject"], subject.as_str());
    assert_eq!(schema["source"], "prefix-v0");
    assert_eq!(recs[2]["value"], "not avro");
    assert!(recs[2].get("value_schema").is_none());

    // consume -o jsonl | produce --input jsonl re-encodes with the same schema,
    // byte for byte.
    let lines = e.ok(&["consume", &orders, "-o", "jsonl"], b"");
    e.ok(&["produce", &copy, "--input", "jsonl"], lines.as_bytes());
    let hex = |t: &str| e.ok(&["consume", t, "-o", "hex"], b"");
    assert_eq!(hex(&orders), hex(&copy));
    assert!(hex(&copy).starts_with(&format!("00{id:08x}")));

    // Pipes get the schema text only; describe -o json has the details.
    let text = e.ok(&["schema", "describe", &subject], b"");
    assert!(text.contains("\"Order\""));
    let d: Value =
        serde_json::from_str(&e.ok(&["schema", "describe", &subject, "-o", "json"], b"")).unwrap();
    assert_eq!(d["references"][0]["subject"], address.as_str());
    assert_eq!(d["versions"], serde_json::json!([1]));

    // An incompatible change fails check with exit 1.
    let bad = e.file("bad.avsc", r#"{"type":"record","name":"Order","namespace":"shop","fields":[{"name":"id","type":"string"}]}"#);
    let (out, _, ok) = e.kaf(
        &["schema", "check", &subject, "-f", &bad, "-o", "json"],
        b"",
    );
    assert!(!ok);
    assert_eq!(
        serde_json::from_str::<Value>(&out).unwrap()["is_compatible"],
        false
    );

    // Delete refuses without a terminal, works with -y.
    let (_, err, ok) = e.kaf(&["schema", "delete", &subject], b"");
    assert!(!ok && err.contains("-y"), "{err}");
    e.ok(&["schema", "delete", &subject, "--permanent", "-y"], b"");
    e.ok(&["schema", "delete", &address, "--permanent", "-y"], b"");
    let (_, err, ok) = e.kaf(&["schema", "versions", &subject], b"");
    assert!(!ok && err.contains("not found"), "{err}");
}

#[test]
fn framed_null_and_raw_bytes_survive_jsonl_replay() {
    let Some(e) = env() else { return };
    let src = e.topic("nullable");
    let dst = e.topic("nullable-copy");
    let bytes = e.file("key.avsc", r#""bytes""#);
    // Redpanda 23 predates JSON Schema. An Avro null branch has the same
    // JSON representation and must not become a Kafka tombstone either.
    let (schema, format) = if kaf_testkit::redpanda_23() {
        (e.file("nullable.avsc", r#"["null","string"]"#), "avro")
    } else {
        (e.file("nullable.json", r#"{"title":"Nullable","type":["null","string"],"$schema":"http://json-schema.org/draft-07/schema#"}"#), "json")
    };
    e.ok(
        &[
            "produce",
            &src,
            "--register",
            "--key-schema-file",
            &bytes,
            "--value-schema-file",
            &schema,
            "--validate",
            "-K",
            ":",
        ],
        br#""\u0002\u00ff":null
"#,
    );
    e.ok(&["produce", &src, "--tombstone", "-k", "deleted"], b"");
    let lines = e.ok(&["consume", &src, "--validate", "-o", "jsonl"], b"");
    e.ok(
        &["produce", &dst, "--input", "jsonl", "--validate"],
        lines.as_bytes(),
    );
    let rows = e.jsonl(&dst);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0]["key"], "\u{2}ÿ");
    assert_eq!(rows[0]["key_schema"]["format"], "avro");
    let id = i32::try_from(rows[0]["key_schema"]["id"].as_i64().unwrap()).unwrap();
    let expected = [&[0][..], &id.to_be_bytes(), &[2, 0xff]].concat();
    for t in [&src, &dst] {
        let exact = e.ok(&["consume", t, "--exact", "-o", "jsonl"], b"");
        let row: Value = serde_json::from_str(exact.lines().next().unwrap()).unwrap();
        assert_eq!(row["key_encoding"], "base64");
        assert_eq!(b64_decode(row["key"].as_str().unwrap()).unwrap(), expected);
    }
    assert!(rows[0]["value"].is_null());
    assert_eq!(rows[0]["value_encoding"], "json");
    assert_eq!(rows[0]["value_schema"]["format"], format);
    if format == "json" {
        let physical = e.ok(&["consume", &src, "--avro-json", "-o", "jsonl"], b"");
        let row: Value = serde_json::from_str(physical.lines().next().unwrap()).unwrap();
        assert_eq!(row["key_schema"]["avro_json"], true);
        assert_eq!(row["value_schema"]["format"], "json");
        assert!(row["value_schema"].get("avro_json").is_none());
    }
    assert!(rows[1]["value"].is_null());
    assert!(rows[1].get("value_encoding").is_none());
    assert!(rows[1].get("value_schema").is_none());
}

#[test]
fn decimal_jsonl_replay_distinguishes_digits_from_code_points() {
    let Some(e) = env() else { return };
    let src = e.topic("decimal");
    let dst = e.topic("decimal-copy");
    let schema = e.file(
        "decimal.avsc",
        r#"{"type":"bytes","logicalType":"decimal","precision":9,"scale":2}"#,
    );
    e.ok(
        &[
            "produce",
            &src,
            "--register",
            "--key-schema-file",
            &schema,
            "--value-schema-file",
            &schema,
            "-K",
            ":",
        ],
        b"0.49:125.94\n",
    );
    let plain = e.ok(&["consume", &src, "-o", "jsonl"], b"");
    let physical = e.ok(&["consume", &src, "--avro-json", "-o", "jsonl"], b"");
    let row: Value = serde_json::from_str(&physical).unwrap();
    assert_eq!(row["key"], "1");
    assert_eq!(row["value"], "12");
    assert_eq!(row["key_schema"]["avro_json"], true);
    assert_eq!(row["value_schema"]["avro_json"], true);
    // Same cached schemas, different styles across rows and within one row.
    let mut mixed: Value = serde_json::from_str(&plain).unwrap();
    mixed["key"] = row["key"].clone();
    mixed["key_schema"] = row["key_schema"].clone();
    e.ok(
        &["produce", &dst, "--input", "jsonl"],
        format!("{plain}{physical}{mixed}").as_bytes(),
    );
    e.ok(
        &[
            "produce",
            &dst,
            "--input",
            "jsonl",
            "--key-schema",
            &format!("{src}-key"),
            "--value-schema",
            &format!("{src}-value"),
        ],
        format!("{physical}{mixed}").as_bytes(),
    );
    let rows = e.jsonl(&dst);
    assert_eq!(rows.len(), 5);
    for row in rows {
        assert_eq!(row["key"], "0.49");
        assert_eq!(row["value"], "125.94");
        assert!(row["value_schema"].get("avro_json").is_none());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn protected_input_stays_out_of_produce_jsonl_and_stderr() {
    use kaf_testkit::registry::{route, serve};
    let Some(mut e) = env() else { return };
    let topic = e.topic("protected");
    let schema = json!({"type":"object", "properties":{
        "ssn":{"type":"string","confluent:tags":["PII"], "minLength":16}
    }});
    let version = json!({"schemaType":"JSON", "schema":schema.to_string(), "id":7, "subject":"s", "version":1});
    let body = json!({"schemaType":"JSON", "schema":schema.to_string(),
        "ruleSet":{"domainRules":[{"type":"ENCRYPT","tags":["PII"]}]}})
    .to_string();
    let m = serve(vec![
        route("GET", "/schemas/ids/7", 200, &body),
        route(
            "GET",
            "/subjects/s/versions/latest",
            200,
            &version.to_string(),
        ),
    ])
    .await;
    e.registry = m.url;
    for selectors in [
        &["--value-schema", "id:7"][..],
        &["--key-schema", "s"],
        &["--key-schema", "id:7", "--value-schema", "s"],
    ] {
        let input = json!({"key":{"ssn": if selectors.len() == 4 {"a-valid-public-key"} else {"private-123"}},"value":{"ssn":"private-123"}});
        let mut args = vec![
            "produce",
            &topic,
            "--input",
            "jsonl",
            "--validate",
            "-o",
            "jsonl",
        ];
        args.extend_from_slice(selectors);
        let (out, err, ok) = e.kaf(&args, input.to_string().as_bytes());
        assert!(!ok);
        let row: Value = serde_json::from_str(&out).unwrap();
        assert!(
            row["error"].as_str().unwrap().contains("protected input"),
            "{out}"
        );
        assert!(err.contains("protected input"), "{err}");
        assert!(!out.contains("private-123") && !err.contains("private-123"));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn guid_inspection_only_uses_subjects_of_a_verified_context_id() {
    use kaf_testkit::registry::{route, serve};
    let Some(mut e) = env() else { return };
    let topic = e.topic("inspect-guid");
    let guid = "01010101-0101-0101-0101-010101010101";
    let selector = format!("guid:{guid}");
    let proto = r#"syntax = "proto3"; message Count { int32 n = 1; }"#;
    let header = [&[1; 17][..], &[0]].concat();
    let row = json!({"value":b64_encode(&[8,42]),"value_encoding":"base64",
        "headers":[{"key":"__value_schema_id","value":b64_encode(&header),"value_encoding":"base64"}]});
    e.ok(
        &["produce", &topic, "--input", "jsonl"],
        row.to_string().as_bytes(),
    );
    // Stock 8.4.1 omits the ID. Also exercise providers that return one.
    for (id, matches, empty) in [
        (None, true, false),
        (Some(7), false, false),
        (Some(7), true, true),
        (Some(7), true, false),
    ] {
        let global = json!({"schemaType":"PROTOBUF","schema":proto,"guid":guid,"id":id});
        let local = json!({"schemaType":"PROTOBUF","schema":proto,"guid":if matches {guid} else {"02020202-0202-0202-0202-020202020202"}});
        let versions = if empty {
            json!([])
        } else {
            json!([{"subject":":.billing:Count","version":3}])
        };
        let m = serve(vec![
            route(
                "GET",
                &format!("/schemas/guids/{guid}"),
                200,
                &global.to_string(),
            ),
            route(
                "GET",
                "/contexts/.billing/schemas/ids/7",
                200,
                &local.to_string(),
            ),
            route(
                "GET",
                "/contexts/.billing/schemas/ids/7/versions",
                200,
                &versions.to_string(),
            ),
            route("GET", "/contexts/.billing/subjects", 200, "[]"),
            route(
                "GET",
                "/schemas/ids/7/versions",
                200,
                r#"[{"subject":"Wrong","version":4}]"#,
            ),
        ])
        .await;
        e.registry = m.url;
        let inspect = |cmd, arg| {
            let (out, err, ok) = e.kaf(
                &["schema", cmd, arg, "--context", "billing", "-o", "json"],
                b"",
            );
            assert!(ok, "{err}");
            (serde_json::from_str::<Value>(&out).unwrap(), err)
        };
        let (got, err) = inspect("get", &selector);
        let (rows, sample_err) = inspect("for-topic", &topic);
        let verified = matches && id.is_some();
        assert_eq!(got["context"], ".billing");
        assert_eq!(got["id"], json!(verified.then_some(7)));
        assert_eq!(err.contains("no verified numeric ID"), !verified, "{err}");
        assert_eq!(
            sample_err.contains("no verified numeric ID"),
            !verified,
            "{sample_err}"
        );
        assert_eq!(
            sample_err.contains("no subject has it"),
            empty,
            "{sample_err}"
        );
        if verified && !empty {
            assert_eq!(got["used_by"], versions);
            assert_eq!(rows[0]["subject"], ":.billing:Count");
            assert_eq!(rows[0]["id"], 7);
            assert_eq!(rows[0]["version"], 3);
            assert_eq!(rows[0]["found_by"], "sample");
        } else {
            assert_eq!(got["used_by"], json!([]));
            assert_eq!(rows, json!([]));
        }
        let reqs = m.recorded.requests.lock().unwrap();
        assert!(
            !reqs
                .iter()
                .any(|r| r.starts_with("GET /schemas/ids/7/versions"))
        );
        assert_eq!(
            reqs.iter()
                .filter(|r| r.contains("/contexts/.billing/schemas/ids/7/versions"))
                .count(),
            if verified { 2 } else { 0 }
        );
    }
}

/// One numeric frame and one GUID frame on the same side whose writers
/// contradict each other: ID 7 reports GUID G with writer A, but G resolves to
/// ID 7 with writer B. The disputed ID must not be inspected: no subjects are
/// requested for it and no stale row is reported, while an unrelated, consistent
/// ID on the same topic still reports.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn for_topic_rejects_ids_whose_numeric_and_guid_writers_disagree() {
    use kaf_testkit::registry::{route, serve};
    let Some(mut e) = env() else { return };
    let topic = e.topic("inspect-dispute");
    let guid = "01010101-0101-0101-0101-010101010101";
    let other_guid = "03030303-0303-0303-0303-030303030303";
    let writer_a = r#"syntax = "proto3"; message Count { int32 n = 1; }"#;
    let writer_b = r#"syntax = "proto3"; message Count { int32 n = 1; int32 m = 2; }"#;
    let other = r#"syntax = "proto3"; message Other { int32 n = 1; }"#;
    let header = [&[1; 17][..], &[0]].concat();
    let rows_in = [
        json!({"value":b64_encode(&[0,0,0,0,7,0,8,42]),"value_encoding":"base64"}),
        json!({"value":b64_encode(&[8,42]),"value_encoding":"base64",
            "headers":[{"key":"__value_schema_id","value":b64_encode(&header),"value_encoding":"base64"}]}),
        json!({"value":b64_encode(&[0,0,0,0,9,0,8,42]),"value_encoding":"base64"}),
    ]
    .map(|r| r.to_string())
    .join("\n");
    e.ok(&["produce", &topic, "--input", "jsonl"], rows_in.as_bytes());

    let m = serve(vec![
        route(
            "GET",
            "/contexts/.billing/schemas/ids/7",
            200,
            &json!({"schemaType":"PROTOBUF","schema":writer_a,"guid":guid}).to_string(),
        ),
        route(
            "GET",
            &format!("/schemas/guids/{guid}"),
            200,
            &json!({"schemaType":"PROTOBUF","schema":writer_b,"guid":guid,"id":7}).to_string(),
        ),
        route(
            "GET",
            "/contexts/.billing/schemas/ids/7/versions",
            200,
            r#"[{"subject":":.billing:Stale","version":5}]"#,
        ),
        route(
            "GET",
            "/schemas/ids/7/versions",
            200,
            r#"[{"subject":"Wrong","version":4}]"#,
        ),
        route(
            "GET",
            "/contexts/.billing/schemas/ids/9",
            200,
            &json!({"schemaType":"PROTOBUF","schema":other,"guid":other_guid}).to_string(),
        ),
        route(
            "GET",
            &format!("/schemas/guids/{other_guid}"),
            200,
            &json!({"schemaType":"PROTOBUF","schema":other,"guid":other_guid,"id":9}).to_string(),
        ),
        route(
            "GET",
            "/contexts/.billing/schemas/ids/9/versions",
            200,
            r#"[{"subject":":.billing:Other","version":2}]"#,
        ),
        route("GET", "/contexts/.billing/subjects", 200, "[]"),
    ])
    .await;
    e.registry = m.url;
    let (out, err, ok) = e.kaf(
        &[
            "schema",
            "for-topic",
            &topic,
            "--context",
            "billing",
            "-o",
            "json",
        ],
        b"",
    );
    assert!(ok, "{err}");
    let rows: Value = serde_json::from_str(&out).unwrap();
    let rows = rows.as_array().unwrap();
    // Positive control: the consistent ID is reported with its own subject.
    assert_eq!(
        rows.len(),
        1,
        "only the unrelated ID may report: {rows:?}\n{err}"
    );
    assert_eq!(rows[0]["subject"], ":.billing:Other");
    assert_eq!(rows[0]["id"], 9);
    assert_eq!(rows[0]["version"], 2);
    // Negative control: the disputed writer never leaks into a row...
    assert!(
        !out.contains("Stale") && !out.contains("Wrong") && !out.contains("\"id\":7"),
        "{out}"
    );
    // ...and its subjects are never even requested.
    let reqs = m.recorded.requests.lock().unwrap();
    assert!(
        !reqs.iter().any(|r| r.contains("/ids/7/versions")),
        "subjects requested for a disputed ID: {reqs:?}"
    );
    assert!(
        reqs.iter().any(|r| r.contains("/ids/9/versions")),
        "{reqs:?}"
    );
}

/// A dispute followed by a legitimate replacement for the same side and ID:
/// the numeric sample is rejected by the first GUID, the registry then serves
/// a corrected writer for ID 7 that a later GUID agrees with. Records counted
/// under the rejected writer must not be attributed to the replacement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn for_topic_does_not_attribute_a_disputed_sample_to_its_replacement() {
    use kaf_testkit::registry::{route, serve};
    let Some(mut e) = env() else { return };
    let topic = e.topic("inspect-replace");
    // The first GUID sorts before the second: it disputes, the second agrees.
    let (g1, g2) = (
        "01010101-0101-0101-0101-010101010101",
        "02020202-0202-0202-0202-020202020202",
    );
    let writer_a = r#"syntax = "proto3"; message Count { int32 n = 1; }"#;
    let writer_b = r#"syntax = "proto3"; message Count { int32 n = 1; int32 m = 2; }"#;
    // Keys sort before values. Two numeric keys precede the dispute and
    // a third, GUID-framed key belongs to the replacement. Its GUID on the
    // value side is a separate, entirely valid group in this same invocation.
    let guid = |byte: u8| b64_encode(&[&[1][..], &[byte; 16], &[0, 8, 42]].concat());
    let numeric =
        json!({"key":b64_encode(&[0,0,0,0,7,0,8,42]),"key_encoding":"base64","value":null});
    let rows_in = [
        numeric.clone(),
        numeric,
        json!({"key":guid(1),"key_encoding":"base64","value":null}),
        json!({"key":guid(2),"key_encoding":"base64","value":guid(2),"value_encoding":"base64"}),
    ]
    .map(|r| r.to_string())
    .join("\n");
    e.ok(&["produce", &topic, "--input", "jsonl"], rows_in.as_bytes());

    let body = |schema: &str, guid: &str| {
        json!({"schemaType":"PROTOBUF","schema":schema,"guid":guid}).to_string()
    };
    let global = |schema: &str, guid: &str| {
        json!({"schemaType":"PROTOBUF","schema":schema,"guid":guid,"id":7}).to_string()
    };
    let mut ids = route(
        "GET",
        "/contexts/.billing/schemas/ids/7",
        200,
        &body(writer_a, g1),
    );
    // Queued: the first read is the writer the first GUID disputes, every later
    // read is the corrected one.
    ids.responses.push_back((200, body(writer_b, g2), vec![]));
    let m = serve(vec![
        ids,
        route(
            "GET",
            &format!("/schemas/guids/{g1}"),
            200,
            &global(writer_b, g1),
        ),
        route(
            "GET",
            &format!("/schemas/guids/{g2}"),
            200,
            &global(writer_b, g2),
        ),
        route(
            "GET",
            "/contexts/.billing/schemas/ids/7/versions",
            200,
            r#"[{"subject":":.billing:Count","version":3}]"#,
        ),
        route("GET", "/contexts/.billing/subjects", 200, "[]"),
    ])
    .await;
    e.registry = m.url;
    let (out, err, ok) = e.kaf(
        &[
            "schema",
            "for-topic",
            &topic,
            "--context",
            "billing",
            "-o",
            "json",
        ],
        b"",
    );
    assert!(ok, "{err}");
    let count = |target: &str| m.recorded.count("GET", target);
    for guid in [g1, g2] {
        assert_eq!(count(&format!("/schemas/guids/{guid}")), 1, "{err}");
    }
    assert_eq!(count("/contexts/.billing/schemas/ids/7"), 2, "{err}");
    assert!(err.contains("cannot resolve schema id 7"), "{err}");
    let rows: Vec<Value> = serde_json::from_str(&out).unwrap();
    // The value proves the replacement was verified. The disputed key
    // group cannot claim its count or even ask for its subject list.
    assert_eq!(rows.len(), 1, "{out}\n{err}");
    assert_eq!(rows[0]["role"], "value");
    assert_eq!(rows[0]["subject"], ":.billing:Count");
    assert_eq!(rows[0]["version"], 3);
    assert_eq!(rows[0]["id"], 7);
    assert_eq!(rows[0]["records"], 1);
    assert_eq!(count("/contexts/.billing/schemas/ids/7/versions"), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn numeric_samples_respect_context_and_count_mixed_placements_once() {
    use kaf_testkit::registry::{route, serve};
    let Some(mut e) = env() else { return };
    let topic = e.topic("inspect-id");
    let numeric = json!({"value":b64_encode(&[0,0,0,0,7,0,8,42]),"value_encoding":"base64"});
    e.ok(
        &["produce", &topic, "--input", "jsonl"],
        numeric.to_string().as_bytes(),
    );
    let guid = "01010101-0101-0101-0101-010101010101";
    let proto = r#"syntax = "proto3"; message Count { int32 n = 1; }"#;
    let local = json!({"schemaType":"PROTOBUF","schema":proto,"guid":guid});
    let global = json!({"schemaType":"PROTOBUF","schema":proto,"guid":guid,"id":7});
    let denied = r#"{"error_code":403,"message":"denied"}"#;
    let missing = r#"{"error_code":40403,"message":"Schema 7 not found"}"#;
    for case in [
        "local",
        "empty",
        "denied versions",
        "denied ID",
        "missing ID",
        "mixed",
    ] {
        let (status, body) = match case {
            "denied ID" => (403, denied.to_owned()),
            "missing ID" => (404, missing.to_owned()),
            _ => (200, local.to_string()),
        };
        let (versions, subjects) = match case {
            "denied versions" => (403, denied),
            "empty" => (200, "[]"),
            _ => (200, r#"[{"subject":":.billing:Count","version":3}]"#),
        };
        let m = serve(vec![
            route(
                "GET",
                &format!("/schemas/guids/{guid}"),
                200,
                &global.to_string(),
            ),
            route("GET", "/contexts/.billing/schemas/ids/7", status, &body),
            route(
                "GET",
                "/contexts/.billing/schemas/ids/7/versions",
                versions,
                subjects,
            ),
            route("GET", "/contexts/.billing/subjects", 200, "[]"),
            route(
                "GET",
                "/schemas/ids/7",
                200,
                r#"{"schemaType":"JSON","schema":"{}"}"#,
            ),
            route(
                "GET",
                "/schemas/ids/7/versions",
                200,
                r#"[{"subject":"Default","version":4}]"#,
            ),
        ])
        .await;
        e.registry = m.url;
        if case == "mixed" {
            let header = [&[1; 17][..], &[0]].concat();
            let row = json!({"value":b64_encode(&[8,42]),"value_encoding":"base64",
                "headers":[{"key":"__value_schema_id","value":b64_encode(&header),"value_encoding":"base64"}]});
            e.ok(
                &["produce", &topic, "--input", "jsonl"],
                format!("{row}\n{row}").as_bytes(),
            );
        }
        let inspect = |cmd, arg| {
            let (out, err, ok) = e.kaf(
                &["schema", cmd, arg, "--context", "billing", "-o", "json"],
                b"",
            );
            assert!(ok, "{err}");
            (serde_json::from_str::<Value>(&out).unwrap(), err)
        };
        let (rows, err) = inspect("for-topic", &topic);
        assert_eq!(
            err.contains("cannot list subjects for schema id 7 in .billing"),
            case == "denied versions",
            "{err}"
        );
        assert_eq!(
            err.contains("cannot resolve schema id 7"),
            case == "denied ID",
            "{err}"
        );
        assert_eq!(err.contains("no subject has it"), case == "empty", "{err}");
        match case {
            "local" | "mixed" | "missing ID" => {
                let fallback = case == "missing ID";
                assert_eq!(rows.as_array().unwrap().len(), 1, "{rows}");
                let row = &rows[0];
                assert_eq!(
                    row["subject"],
                    if fallback {
                        "Default"
                    } else {
                        ":.billing:Count"
                    }
                );
                assert_eq!(
                    row["schema_type"],
                    if fallback { "json" } else { "protobuf" }
                );
                assert_eq!(row["version"], if fallback { 4 } else { 3 });
                assert_eq!(row["records"], if case == "mixed" { 3 } else { 1 });
                assert_eq!(row["role"], "value");
            }
            "denied versions" => {
                assert_eq!(rows, json!([]));
                let (got, err) = inspect("get", "id:7");
                assert_eq!(got["used_by"], json!([]));
                assert!(
                    err.contains("cannot list subjects for schema ID 7 in .billing"),
                    "{err}"
                );
                assert!(!err.contains("no subject has it"), "{err}");
            }
            _ => assert_eq!(rows, json!([])),
        }
        let reqs = m.recorded.requests.lock().unwrap();
        for path in ["GET /schemas/ids/7 ", "GET /schemas/ids/7/versions "] {
            assert_eq!(
                reqs.iter().filter(|r| r.starts_with(path)).count(),
                usize::from(case == "missing ID"),
                "{case}: {reqs:?}"
            );
        }
        assert_eq!(
            reqs.iter()
                .filter(|r| r.starts_with("GET /contexts/.billing/schemas/ids/7/versions "))
                .count(),
            match case {
                "denied ID" | "missing ID" => 0,
                "denied versions" => 2,
                _ => 1,
            }
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn verified_sample_counts_keep_roles_and_writers_separate() {
    use kaf_testkit::registry::{route, serve};
    let Some(mut e) = env() else { return };
    let topic = e.topic("sample-roles");
    let prefix = |n| b64_encode(&[0, 0, 0, 0, n, b'1']);
    let guid = b64_encode(&[&[1; 17][..], b"1"].concat());
    let rows = [
        json!({"key":prefix(7),"key_encoding":"base64","value":guid,"value_encoding":"base64"}),
        json!({"key":guid,"key_encoding":"base64","value":prefix(7),"value_encoding":"base64"}),
        json!({"value":guid,"value_encoding":"base64"}),
        json!({"value":prefix(8),"value_encoding":"base64"}),
    ];
    let input = rows
        .iter()
        .map(Value::to_string)
        .collect::<Vec<_>>()
        .join("\n");
    e.ok(&["produce", &topic, "--input", "jsonl"], input.as_bytes());
    let guid = "01010101-0101-0101-0101-010101010101";
    let schema = json!({"schemaType":"JSON","schema":"{}","id":7,"guid":guid}).to_string();
    let m = serve(vec![
        route("GET", "/schemas/ids/7", 200, &schema),
        route("GET", &format!("/schemas/guids/{guid}"), 200, &schema),
        route(
            "GET",
            "/schemas/ids/8",
            200,
            r#"{"schemaType":"JSON","schema":"true"}"#,
        ),
        route(
            "GET",
            "/schemas/ids/7/versions",
            200,
            r#"[{"subject":"A","version":1}]"#,
        ),
        route(
            "GET",
            "/schemas/ids/8/versions",
            200,
            r#"[{"subject":"B","version":1}]"#,
        ),
        route("GET", "/subjects", 200, "[]"),
    ])
    .await;
    e.registry = m.url;
    let rows: Vec<Value> =
        serde_json::from_str(&e.ok(&["schema", "for-topic", &topic, "-o", "json"], b"")).unwrap();
    let groups: Vec<_> = rows
        .iter()
        .map(|r| json!([r["role"], r["id"], r["records"]]))
        .collect();
    assert_eq!(
        groups,
        json!([["key", 7, 2], ["value", 7, 3], ["value", 8, 1]])
            .as_array()
            .unwrap()
            .as_slice()
    );
}

// util-linux provides a real terminal for both stdout and stderr. Keep
// broker addresses and generated names out of the shell command itself.
#[cfg(target_os = "linux")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn terminal_distinguishes_unresolvable_frames_from_unframed_samples() {
    use kaf_testkit::registry::{route, serve};
    let Some(e) = env() else { return };
    let m = serve(vec![
        route(
            "GET",
            "/schemas/ids/7",
            403,
            r#"{"error_code":403,"message":"denied"}"#,
        ),
        route("GET", "/subjects", 200, "[]"),
    ])
    .await;
    for (name, data, framed) in [
        ("denied", &[0, 0, 0, 0, 7, b'1'][..], true),
        ("plain", &b"plain"[..], false),
    ] {
        let t = e.topic(name);
        e.ok(&["produce", &t, "--input-mode", "full"], data);
        let out = Command::new("script").args(["-qec",r#"exec "$BIN" -b "$BROKERS" --schema-registry "$REG" --color never schema for-topic "$TOPIC""#,"/dev/null"])
            .env("BIN",env!("CARGO_BIN_EXE_kaf")).env("KAF_CONFIG",e.dir.path().join("config"))
            .env("BROKERS",&e.brokers).env("REG",&m.url).env("TOPIC",&t).output().unwrap();
        let text = String::from_utf8(out.stdout).unwrap();
        assert!(
            out.status.success() && text.contains("1 record sampled"),
            "{text}"
        );
        assert_eq!(
            text.contains("cannot resolve schema id 7"),
            framed,
            "{text}"
        );
        assert_eq!(text.contains("none registry-framed"), !framed, "{text}");
    }
}

#[test]
fn numeric_protobuf_header_replays_unless_placement_is_overridden() {
    let Some(e) = env() else { return };
    let src = e.topic("numeric-header");
    let dst = e.topic("numeric-header-copy");
    let proto = e.file(
        "n.proto",
        r#"syntax = "proto3"; message Count { int32 n = 1; }"#,
    );
    let reg: Value = serde_json::from_str(&e.ok(
        &[
            "schema",
            "register",
            &format!("{src}-value"),
            "-f",
            &proto,
            "-o",
            "json",
        ],
        b"",
    ))
    .unwrap();
    let id = i32::try_from(reg["id"].as_i64().unwrap()).unwrap();
    let header = [&[0][..], &id.to_be_bytes(), &[0]].concat();
    let input = json!({"value": b64_encode(&[8,42]), "value_encoding":"base64",
        "headers":[{"key":"__value_schema_id", "value":b64_encode(&header), "value_encoding":"base64"}]});
    e.ok(
        &["produce", &src, "--input", "jsonl"],
        input.to_string().as_bytes(),
    );
    let line = e.ok(&["consume", &src, "-o", "jsonl"], b"");
    let row: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(row["value"], json!({"n":42}));
    assert_eq!(row["value_schema"]["id"], id);
    assert_eq!(row["value_schema"]["source"], "header");
    // The default Protobuf value has no message bytes when indexes are in the header.
    let mut empty = input.clone();
    empty["value"] = json!("");
    e.ok(
        &["produce", &src, "--input", "jsonl"],
        empty.to_string().as_bytes(),
    );
    let pretty = e.ok(&["consume", &src, "-o", "pretty"], b"");
    assert!(
        pretty.contains(r#""n": 0"#) && !pretty.contains("(empty)"),
        "{pretty}"
    );
    e.ok(&["produce", &dst, "--input", "jsonl"], line.as_bytes());
    e.ok(
        &["produce", &dst, "--input", "jsonl", "-H", "trace:new"],
        line.as_bytes(),
    );
    e.ok(
        &[
            "produce",
            &dst,
            "--input",
            "jsonl",
            "--schema-id-in",
            "prefix",
        ],
        line.as_bytes(),
    );
    let exact = e.ok(&["consume", &dst, "--exact", "-o", "jsonl"], b"");
    let rows: Vec<_> = exact
        .lines()
        .map(|l| parse_record_object(l.as_bytes(), 1).unwrap().record)
        .collect();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].value.as_deref(), Some(&[8, 42][..]));
    assert_eq!(rows[0].headers.len(), 1);
    assert_eq!(rows[0].headers[0].key, "__value_schema_id");
    assert_eq!(rows[0].headers[0].value.as_deref(), Some(header.as_slice()));
    assert_eq!(rows[1].value, rows[0].value);
    assert_eq!(rows[1].headers.len(), 2);
    assert_eq!(rows[1].headers[0].key, "trace");
    assert_eq!(rows[1].headers[0].value.as_deref(), Some(b"new".as_slice()));
    assert_eq!(rows[1].headers[1], rows[0].headers[0]);
    assert!(rows[2].headers.is_empty());
    assert_eq!(
        rows[2].value.as_deref().unwrap(),
        [header.as_slice(), &[8, 42]].concat()
    );
}

#[test]
fn replacing_a_key_removes_only_the_inherited_key_schema_headers() {
    let Some(e) = env() else { return };
    let t = e.topic("replace-key");
    let schema = json!({"key":"__key_schema_id", "value":b64_encode(&[0,0,0,0,7,0]), "value_encoding":"base64"});
    let other = json!({"key":"trace","value":"t"});
    let id = json!({"key":"__value_schema_id", "value":b64_encode(&[0,0,0,0,9,0]), "value_encoding":"base64"});
    let input =
        json!({"key":{"n":1}, "key_schema":{"format":"protobuf", "source":"header", "id":7},
        "value":"payload", "headers":[schema,other,id,schema]})
        .to_string();
    for flags in [
        &["-k", "@*"][..],
        &["-k", "QCo=", "--raw-key"],
        &["--null-key"],
        &["-k", "@*", "-H", "__key_schema_id:explicit"],
    ] {
        let mut args = vec!["produce", &t, "--input", "jsonl"];
        args.extend_from_slice(flags);
        e.ok(&args, input.as_bytes());
    }
    let exact = e.ok(&["consume", &t, "--exact", "-o", "jsonl"], b"");
    let rows: Vec<_> = exact
        .lines()
        .map(|l| parse_record_object(l.as_bytes(), 1).unwrap().record)
        .collect();
    assert_eq!(rows.len(), 4);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row.key.as_deref(), (i != 2).then_some(b"@*".as_slice()));
        if i == 3 {
            assert_eq!(row.headers.len(), 1);
            assert_eq!(row.headers[0].key, "__key_schema_id");
            assert_eq!(
                row.headers[0].value.as_deref(),
                Some(b"explicit".as_slice())
            );
        } else {
            assert_eq!(row.headers.len(), 2);
            assert_eq!(row.headers[0].key, "trace");
            assert_eq!(row.headers[0].value.as_deref(), Some(b"t".as_slice()));
            assert_eq!(row.headers[1].key, "__value_schema_id");
            assert_eq!(
                row.headers[1].value.as_deref(),
                Some(&[0, 0, 0, 0, 9, 0][..])
            );
        }
    }
}

#[test]
fn protobuf_message_types_and_local_protos() {
    let Some(e) = env() else { return };
    let topic = e.topic("pay");
    let subject = format!("{topic}-value");
    let proto = "syntax = \"proto3\";\npackage pay;\nmessage Payment { string id = 1; int64 cents = 2; }\nmessage Refund { string payment_id = 1; }\n";
    let f = e.file("pay.proto", proto);
    e.ok(&["schema", "register", &subject, "-f", &f], b"");
    e.ok(
        &["produce", &topic, "--value-schema", &subject],
        b"{\"id\":\"p1\",\"cents\":\"250\"}\n",
    );
    e.ok(
        &[
            "produce",
            &topic,
            "--value-schema",
            &subject,
            "--proto-type",
            "pay.Refund",
        ],
        b"{\"paymentId\":\"p1\"}\n",
    );
    let protos = e.dir.path().join("protos");
    std::fs::create_dir_all(&protos).unwrap();
    std::fs::write(protos.join("pay.proto"), proto).unwrap();
    let inc = protos.display().to_string();
    // kaf 0.2 style: unframed, local .proto files.
    e.ok(
        &[
            "produce",
            &topic,
            "--proto-include",
            &inc,
            "--proto-type",
            "pay.Refund",
        ],
        b"{\"paymentId\":\"p2\"}\n",
    );

    let recs = e.jsonl(&topic);
    assert_eq!(recs[0]["value"]["cents"], "250");
    assert_eq!(recs[0]["value_schema"]["message_type"], "pay.Payment");
    assert_eq!(recs[1]["value"]["paymentId"], "p1");
    assert_eq!(recs[1]["value_schema"]["message_type"], "pay.Refund");
    let local: Vec<Value> = e
        .ok(
            &[
                "consume",
                &topic,
                "--offset",
                "2",
                "-o",
                "jsonl",
                "--proto-include",
                &inc,
                "--proto-type",
                "pay.Refund",
            ],
            b"",
        )
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(local[0]["value"]["paymentId"], "p2");
    assert_eq!(local[0]["value_schema"]["source"], "local");

    // Round trip keeps the message type (message indexes).
    let copy = e.topic("pay-copy");
    let lines = e.ok(&["consume", &topic, "-o", "jsonl", "-l", "2"], b"");
    e.ok(&["produce", &copy, "--input", "jsonl"], lines.as_bytes());
    let back = e.jsonl(&copy);
    assert_eq!(back[1]["value_schema"]["message_type"], "pay.Refund");

    // Explicit formats are strict: a non-framed value is reported.
    let (_, err, _) = e.kaf(
        &[
            "consume",
            &topic,
            "--value-format",
            "protobuf",
            "--offset",
            "2",
        ],
        b"",
    );
    assert!(err.contains("not Schema Registry framed"), "{err}");
    e.ok(&["schema", "delete", &subject, "--permanent", "-y"], b"");
}

#[test]
fn msgpack_and_listing() {
    let Some(e) = env() else { return };
    let topic = e.topic("mp");
    // {"a":1} as MessagePack, produced as hex.
    e.ok(&["produce", &topic, "--input", "hex"], b"81a16101\n");
    let v: Value = serde_json::from_str(
        e.ok(&["consume", &topic, "--decode-msgpack", "-o", "jsonl"], b"")
            .trim(),
    )
    .unwrap();
    assert_eq!(v["value"], serde_json::json!({"a": 1}));
    assert_eq!(v["value_schema"]["format"], "msgpack");

    let ctx = unique("ctx");
    let subject = unique("listed");
    if kaf_testkit::redpanda_23() {
        // No contexts: listing a context is a 404. Flat subjects still list and delete.
        let (_, err, ok) = e.kaf(&["schemas", "--context", &ctx, "-o", "name"], b"");
        assert!(!ok && err.contains("HTTP 404"), "{err}");
        e.cleanup.subject(subject.as_str());
        let f = e.file("s.avsc", r#"{"type":"record","name":"R","fields":[]}"#);
        e.ok(&["schema", "register", &subject, "-f", &f], b"");
        let names = e.ok(&["schemas", &subject, "-o", "name"], b"");
        assert_eq!(names.trim(), subject);
        e.ok(&["schema", "delete", &subject, "--permanent", "-y"], b"");
        assert_eq!(e.ok(&["schemas", &subject, "-o", "name"], b"").trim(), "");
        return;
    }
    // The subject lives in the context: register it qualified so a failing
    // test still cleans it up.
    e.cleanup.subject(format!(":.{ctx}:{subject}"));
    let f = e.file("s.avsc", r#"{"type":"record","name":"R","fields":[]}"#);
    e.ok(
        &["schema", "register", &subject, "-f", &f, "--context", &ctx],
        b"",
    );
    let names = e.ok(&["schemas", "--context", &ctx, "-o", "name"], b"");
    assert_eq!(names.trim(), format!(":.{ctx}:{subject}"));
    let contexts = e.ok(&["schema", "contexts", "-o", "name"], b"");
    assert!(
        contexts.lines().any(|c| c == format!(".{ctx}")),
        "{contexts}"
    );
    e.ok(
        &[
            "schema",
            "delete",
            &subject,
            "--context",
            &ctx,
            "--permanent",
            "-y",
        ],
        b"",
    );
}

#[test]
fn for_topic_finds_record_strategy_subjects_by_sampling() {
    let Some(e) = env() else { return };
    let topic = e.topic("fortopic");
    let record_subject = e.cleanup.subject(unique("shop.Event"));
    // A unique schema, so no subject of another run shares its ID.
    let rec = format!("Event{}", unique("r").replace('-', ""));
    let f = e.file(
        "ev.avsc",
        &format!(r#"{{"type":"record","name":"{rec}","namespace":"shop","fields":[{{"name":"n","type":"int"}}]}}"#),
    );
    e.ok(&["schema", "register", &record_subject, "-f", &f], b"");
    e.ok(
        &["produce", &topic, "--value-schema", &record_subject],
        b"{\"n\":1}\n{\"n\":2}\n",
    );
    // Not named after the topic: only sampling finds it.
    let by_name = e.ok(
        &["schema", "for-topic", &topic, "--sample", "0", "-o", "json"],
        b"",
    );
    assert_eq!(by_name.trim(), "[]");
    let rows: Vec<Value> =
        serde_json::from_str(&e.ok(&["schema", "for-topic", &topic, "-o", "json"], b"")).unwrap();
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0]["subject"], record_subject.as_str());
    assert_eq!(rows[0]["role"], "value");
    assert_eq!(rows[0]["strategy"], "record");
    assert_eq!(rows[0]["records"], 2);
    assert_eq!(rows[0]["found_by"], "sample");
    e.ok(
        &["schema", "delete", &record_subject, "--permanent", "-y"],
        b"",
    );
}
