//! Regression tests added by the 2026-12 review (docs/review-2026-12.md): audit
//! findings that had no test, exit codes (RFC 0001), `--columns`/`--sort`
//! (RFC 0009), `node describe`. Broker tests are skipped unless
//! `KAF_TEST_BROKERS` is set (SASL: `KAF_TEST_SASL_BROKERS`, registry:
//! `KAF_TEST_SCHEMA_REGISTRY`).

use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use serde_json::Value;

struct Run {
    stdout: String,
    stderr: String,
    code: i32,
}

struct Env {
    dir: tempfile::TempDir,
}

impl Env {
    fn new(config: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("config"), config).unwrap();
        Self { dir }
    }

    fn kaf(&self, args: &[&str], input: &[u8]) -> Run {
        let mut child = Command::new(env!("CARGO_BIN_EXE_kaf"))
            .args(["--color", "never"])
            .args(args)
            .env("KAF_CONFIG", self.dir.path().join("config"))
            .env("NO_COLOR", "1")
            .env_remove("KAF_BROKERS")
            .env_remove("KAF_CLUSTER")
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
        Run {
            stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
            code: out.status.code().unwrap_or(-1),
        }
    }
}

fn brokers() -> Option<String> {
    let b = std::env::var("KAF_TEST_BROKERS")
        .ok()
        .filter(|b| !b.is_empty());
    if b.is_none() {
        eprintln!("KAF_TEST_BROKERS not set; skipping broker test");
    }
    b
}

fn unique(name: &str) -> String {
    kaf_testkit::unique(&format!("review-{name}"))
}

const TWO_CLUSTERS: &str = "current-cluster: beta
clusters:
- name: beta
  brokers: [b:9092]
- name: alpha
  brokers: [a:9092, a2:9092]
";

/// RFC 0009: `--columns` selects and orders, `--sort` sorts (`-` descends),
/// unknown columns are errors that list the valid ones.
#[test]
fn columns_and_sort_apply_to_tables() {
    let env = Env::new(TWO_CLUSTERS);
    let all = env.kaf(&["config", "get-clusters", "-o", "tsv"], b"");
    assert_eq!(all.code, 0, "{}", all.stderr);
    let header = all.stdout.lines().next().unwrap().to_string();
    assert!(header.contains("NAME"), "{header}");

    let r = env.kaf(
        &[
            "config",
            "get-clusters",
            "-o",
            "tsv",
            "--columns",
            "name",
            "--sort",
            "name",
        ],
        b"",
    );
    assert_eq!(r.stdout, "NAME\nalpha\nbeta\n", "{}", r.stderr);
    let r = env.kaf(
        &[
            "config",
            "get-clusters",
            "-o",
            "tsv",
            "--columns",
            "NAME",
            "--sort",
            "-name",
        ],
        b"",
    );
    assert_eq!(r.stdout, "NAME\nbeta\nalpha\n");

    let r = env.kaf(&["config", "get-clusters", "--columns", "bogus"], b"");
    assert_ne!(r.code, 0);
    assert!(
        r.stderr.contains("unknown column \"bogus\""),
        "{}",
        r.stderr
    );
    assert!(
        r.stderr.contains("valid columns: current, name"),
        "{}",
        r.stderr
    );
}

/// Audit G4: `group delete` without a group is a usage error (exit 2), never
/// "delete the group named ''".
#[test]
fn group_delete_requires_a_group() {
    let env = Env::new("clusters: []\n");
    let r = env.kaf(&["-b", "localhost:1", "group", "delete", "-y"], b"");
    assert_eq!(r.code, 2, "{}", r.stderr);
    assert!(r.stderr.to_lowercase().contains("required"), "{}", r.stderr);
}

/// Audit X1: no library code exits the process or panics out of unwrap on the
/// error path; only kaf-cli's `main.rs` decides the exit code.
#[test]
fn only_the_cli_main_exits_the_process() {
    fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
        for e in std::fs::read_dir(dir).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                if p.file_name().is_some_and(|n| n == "target" || n == "tests") {
                    continue;
                }
                walk(&p, out);
            } else if p.extension().is_some_and(|x| x == "rs") {
                out.push(p);
            }
        }
    }
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut files = Vec::new();
    walk(crates, &mut files);
    assert!(files.len() > 50, "found only {} sources", files.len());
    let mut offenders = Vec::new();
    for f in files {
        let text = std::fs::read_to_string(&f).unwrap();
        // Production code only: stop at the unit-test module.
        let code = text.split("#[cfg(test)]").next().unwrap_or_default();
        let is_main = f.ends_with("kaf-cli/src/main.rs");
        for (i, line) in code.lines().enumerate() {
            let l = line.trim_start();
            if l.starts_with("//") {
                continue;
            }
            // The one reviewed `unsafe`: the mmap wrapper (RFC 0010).
            let is_mmap = f.ends_with("kaf-cache/src/mmap.rs");
            if (l.contains("process::exit(") && !is_main)
                || (l.contains("unsafe {") && !is_main && !is_mmap)
            {
                offenders.push(format!("{}:{}", f.display(), i + 1));
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "process::exit / unsafe in {offenders:?}"
    );
}

/// Audit X4: printing the completion script never contacts a cluster (the
/// broker below is unreachable) and a reader that closes the pipe early
/// (`| head -1`) does not make kaf panic.
#[test]
fn completion_survives_a_closed_pipe() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_kaf"))
        .args(["-b", "localhost:1", "completion", "bash"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut first = String::new();
    BufReader::new(child.stdout.take().unwrap())
        .read_line(&mut first)
        .unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success());
    assert!(
        !String::from_utf8_lossy(&out.stderr).contains("panicked"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
}

/// RFC 0001 exit codes: usage 2, not found 3 (also with a hint added to the
/// message), connection errors 1 (audit X2: 0.2 always exited 1).
#[test]
fn exit_codes_distinguish_usage_not_found_and_errors() {
    let usage = Env::new("clusters: []\n").kaf(&["topics", "--nope"], b"");
    assert_eq!(usage.code, 2);

    let down = Env::new("clusters: []\n").kaf(&["-b", "localhost:1", "topics"], b"");
    assert_eq!(down.code, 1);
    assert!(down.stderr.contains("kaf doctor"), "{}", down.stderr);
    assert!(down.stdout.is_empty(), "errors go to stderr (audit X2)");

    let Some(b) = brokers() else { return };
    let env = Env::new("clusters: []\n");
    let t = unique("missing");
    let r = env.kaf(&["-b", &b, "topic", "describe", &t], b"");
    assert_eq!(r.code, 3, "{}", r.stderr);
    assert!(r.stderr.contains("hint:"), "{}", r.stderr);
    let r = env.kaf(&["-b", &b, "group", "describe", &t], b"");
    assert_eq!(r.code, 3, "{}", r.stderr);
    let r = env.kaf(&["-b", &b, "produce", &t], b"x\n");
    assert_eq!(r.code, 3, "{}", r.stderr);
}

/// RFC 0001: authentication failures exit 4.
#[test]
fn wrong_sasl_password_exits_4() {
    let Some(b) = std::env::var("KAF_TEST_SASL_BROKERS")
        .ok()
        .filter(|b| !b.is_empty())
    else {
        eprintln!("KAF_TEST_SASL_BROKERS not set; skipping");
        return;
    };
    let env = Env::new(&format!(
        "current-cluster: s\nclusters:\n- name: s\n  brokers: [{b}]\n  security-protocol: SASL_PLAINTEXT\n  SASL: {{mechanism: PLAIN, username: kaf, password: wrong-password}}\n"
    ));
    let r = env.kaf(&["topics"], b"");
    assert_eq!(r.code, 4, "{}", r.stderr);
    assert!(
        !r.stderr.contains("wrong-password"),
        "secret leaked: {}",
        r.stderr
    );
}

/// Audit X3: admin commands print machine-readable output.
#[test]
fn admin_commands_have_json_output() {
    let Some(b) = brokers() else { return };
    let env = Env::new("clusters: []\n");
    let guard = kaf_testkit::Cleanup::new(&b);
    let t = guard.topic(unique("json"));
    let r = env.kaf(&["-b", &b, "topic", "create", &t, "-p", "2", "-y"], b"");
    assert_eq!(r.code, 0, "{}", r.stderr);
    for args in [
        vec!["topics", "-o", "json"],
        vec!["topics", "-o", "jsonl"],
        vec!["nodes", "-o", "json"],
        vec!["groups", "-o", "json"],
        vec!["topic", "describe", &t, "-o", "json"],
        vec!["topic", "describe", &t, "-o", "yaml"],
    ] {
        let mut full = vec!["-b", b.as_str()];
        full.extend(args.iter().copied());
        let r = env.kaf(&full, b"");
        assert_eq!(r.code, 0, "{args:?}: {}", r.stderr);
        if args.contains(&"jsonl") {
            for line in r.stdout.lines() {
                serde_json::from_str::<Value>(line).unwrap();
            }
        } else if args.contains(&"yaml") {
            assert!(r.stdout.contains("name:"), "{}", r.stdout);
        } else {
            serde_json::from_str::<Value>(&r.stdout)
                .unwrap_or_else(|e| panic!("{args:?}: {e}: {}", r.stdout));
        }
    }
    // --columns/--sort on a real list.
    let r = env.kaf(
        &[
            "-b",
            &b,
            "topics",
            "-o",
            "tsv",
            "--columns",
            "partitions,name",
            "--sort",
            "-partitions",
        ],
        b"",
    );
    assert_eq!(r.stdout.lines().next(), Some("PARTITIONS\tNAME"));
    let counts: Vec<i64> = r
        .stdout
        .lines()
        .skip(1)
        .map(|l| l.split('\t').next().unwrap().parse().unwrap())
        .collect();
    assert!(counts.windows(2).all(|w| w[0] >= w[1]), "{counts:?}");
    env.kaf(&["-b", &b, "topic", "delete", &t, "-y"], b"");
}

/// RFC 0002 `node describe ID`: broker configs; unknown IDs list the valid ones.
#[test]
fn node_describe_shows_broker_configs() {
    let Some(b) = brokers() else { return };
    let env = Env::new("clusters: []\n");
    let nodes = env.kaf(&["-b", &b, "nodes", "-o", "json"], b"");
    let id = serde_json::from_str::<Value>(&nodes.stdout).unwrap()[0]["id"]
        .as_i64()
        .unwrap()
        .to_string();
    let r = env.kaf(
        &[
            "-b",
            &b,
            "node",
            "describe",
            &id,
            "--all-configs",
            "-o",
            "json",
        ],
        b"",
    );
    assert_eq!(r.code, 0, "{}", r.stderr);
    let v: Value = serde_json::from_str(&r.stdout).unwrap();
    assert_eq!(v["id"].as_i64().unwrap().to_string(), id);
    assert!(
        v["configs"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["name"] == "log.dirs" || c["name"] == "listeners"),
        "{v}"
    );
    let r = env.kaf(&["-b", &b, "node", "describe", "99999"], b"");
    assert_ne!(r.code, 0);
    assert!(
        r.stderr.contains("not found") && r.stderr.contains(&id),
        "{}",
        r.stderr
    );
}

/// Audit P5: the Schema Registry encoding runs on the *rendered* template,
/// not on the raw input line.
#[test]
fn avro_schema_id_encodes_the_template_output() {
    let (Some(b), Some(reg)) = (
        brokers(),
        std::env::var("KAF_TEST_SCHEMA_REGISTRY")
            .ok()
            .filter(|v| !v.is_empty()),
    ) else {
        eprintln!("KAF_TEST_SCHEMA_REGISTRY not set; skipping");
        return;
    };
    let env = Env::new("clusters: []\n");
    let base = ["-b", b.as_str(), "--schema-registry", reg.as_str()];
    let run = |args: &[&str], input: &[u8]| {
        let mut full: Vec<&str> = base.to_vec();
        full.extend_from_slice(args);
        env.kaf(&full, input)
    };
    let guard = kaf_testkit::Cleanup::new(&b).with_registry(&reg);
    let topic = guard.topic(unique("p5"));
    let subject = guard.subject(format!("{topic}-value"));
    assert_eq!(
        run(&["topic", "create", &topic, "-p", "1", "-y"], b"").code,
        0
    );
    let schema = env.dir.path().join("r.avsc");
    std::fs::write(
        &schema,
        r#"{"type":"record","name":"R","namespace":"review","fields":[{"name":"id","type":"long"}]}"#,
    )
    .unwrap();
    let r = run(
        &[
            "schema",
            "register",
            &subject,
            "-f",
            schema.to_str().unwrap(),
            "-o",
            "json",
        ],
        b"",
    );
    assert_eq!(r.code, 0, "{}", r.stderr);
    let id = serde_json::from_str::<Value>(&r.stdout).unwrap()["id"]
        .as_i64()
        .unwrap()
        .to_string();
    let r = run(
        &[
            "produce",
            &topic,
            "-n",
            "2",
            "--template",
            "--avro-schema-id",
            &id,
        ],
        b"{\"id\": {{ i }}}\n",
    );
    assert_eq!(r.code, 0, "{}", r.stderr);
    let r = run(&["consume", &topic, "-o", "jsonl"], b"");
    assert_eq!(r.code, 0, "{}", r.stderr);
    let values: Vec<Value> = r
        .stdout
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap()["value"].clone())
        .collect();
    assert_eq!(
        values,
        [serde_json::json!({"id": 0}), serde_json::json!({"id": 1})]
    );
    run(&["topic", "delete", &topic, "-y"], b"");
    run(&["schema", "delete", &subject, "--permanent", "-y"], b"");
}
