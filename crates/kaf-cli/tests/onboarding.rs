//! Golden output of the commands that add clusters (RFC 0002 "Onboarding",
//! RFC 0011 "TUI and desktop" step 1): the exact stderr lines for add,
//! replace, warnings, registry detection, save failures and the connectivity
//! check, and what lands in the config file.
//!
//! Runs without a broker except the connected check, which needs
//! KAF_TEST_BROKERS and is skipped when it's unset.

use std::io::{Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Command;

struct Sandbox {
    dir: tempfile::TempDir,
}

struct Run {
    code: i32,
    out: String,
    err: String,
}

impl Sandbox {
    fn new(config: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        if !config.is_empty() {
            std::fs::write(dir.path().join("config"), config).unwrap();
        }
        Self { dir }
    }

    fn path(&self) -> &Path {
        self.dir.path()
    }

    fn config(&self) -> PathBuf {
        self.path().join("config")
    }

    fn config_text(&self) -> String {
        std::fs::read_to_string(self.config()).unwrap()
    }

    fn cmd(&self, args: &[&str]) -> Command {
        let mut c = Command::new(env!("CARGO_BIN_EXE_kaf"));
        c.args(args)
            .env("KAF_CONFIG", self.config())
            .env("HOME", self.path())
            .env("XDG_CACHE_HOME", self.path().join("cache"))
            .env("NO_COLOR", "1")
            .env("NO_PROXY", "127.0.0.1")
            .env_remove("HTTP_PROXY")
            .env_remove("http_proxy")
            .env_remove("KAF_CLUSTER")
            .env_remove("KAF_BROKERS")
            .env_remove("KAF_SCHEMA_REGISTRY")
            .env_remove("KAF_SECRET_STORE")
            .env_remove("KAF_SR_PROBE_PORTS");
        c
    }

    fn run(&self, args: &[&str]) -> Run {
        run(&mut self.cmd(args))
    }
}

fn run(c: &mut Command) -> Run {
    let o = c.output().unwrap();
    Run {
        code: o.status.code().unwrap_or(-1),
        out: String::from_utf8_lossy(&o.stdout).into_owned(),
        err: String::from_utf8_lossy(&o.stderr).into_owned(),
    }
}

#[track_caller]
fn golden(r: &Run, code: i32, err: &str) {
    assert_eq!((r.code, r.err.as_str()), (code, err), "stdout: {}", r.out);
    assert_eq!(r.out, "");
}

const NO_NET: [&str; 2] = ["--no-check", "--no-sr-probe"];

fn add_cluster(name: &str, extra: &[&str]) -> Vec<String> {
    let mut v: Vec<String> = ["config", "add-cluster", name, "-b", "127.0.0.1:1"]
        .map(String::from)
        .into();
    v.extend(NO_NET.map(String::from));
    v.extend(extra.iter().map(|s| s.to_string()));
    v
}

fn refs(v: &[String]) -> Vec<&str> {
    v.iter().map(String::as_str).collect()
}

#[test]
fn add_then_replace() {
    let sb = Sandbox::new("");
    golden(
        &sb.run(&refs(&add_cluster("one", &[]))),
        0,
        "Added cluster \"one\" and made it current.\n",
    );
    golden(
        &sb.run(&refs(&add_cluster("two", &[]))),
        0,
        "Added cluster \"two\".\n",
    );
    golden(
        &sb.run(&refs(&add_cluster("two", &[]))),
        1,
        "error: cluster \"two\" already exists; use --force to replace it, or `kaf config remove-cluster two`\n",
    );
    golden(
        &sb.run(&refs(&add_cluster("two", &["--force"]))),
        0,
        "Replaced cluster \"two\".\n",
    );
    golden(
        &sb.run(&refs(&add_cluster("two", &["--force", "--use-it"]))),
        0,
        "Replaced cluster \"two\" and made it current.\n",
    );
    golden(
        &sb.run(&[
            "config",
            "add-cluster",
            "one",
            "-b",
            "127.0.0.1:2",
            "--no-check",
            "--no-sr-probe",
            "--force",
        ]),
        0,
        "Replaced cluster \"one\".\n",
    );
    assert_eq!(
        sb.config_text(),
        "current-cluster: two\nclusters:\n- name: one\n  brokers:\n  - 127.0.0.1:2\n- name: two\n  brokers:\n  - 127.0.0.1:1\n"
    );
}

#[test]
fn add_eventhub_is_not_made_current() {
    let sb = Sandbox::new("");
    let eh = [
        "config",
        "add-eventhub",
        "eh",
        "--no-check",
        "--secret-store",
        "inline",
        "--eh-connstring",
        "Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKeyName=k;SharedAccessKey=v",
    ];
    golden(
        &sb.run(&eh),
        0,
        "Added cluster \"eh\" and made it current.\n",
    );
    golden(
        &sb.run(&refs(&add_cluster("one", &[]))),
        0,
        "Added cluster \"one\".\n",
    );
    let mut eh2 = eh;
    eh2[2] = "eh2";
    golden(&sb.run(&eh2), 0, "Added cluster \"eh2\".\n");
}

#[test]
fn warnings_come_before_the_result() {
    let sb = Sandbox::new("");
    golden(
        &sb.run(&[
            "config",
            "add",
            "msk",
            "m",
            "--bootstrap",
            "b-1.x.abc.c2.kafka.eu-west-1.amazonaws.com:9092",
            "--no-check",
        ]),
        0,
        "warning: MSK iam authentication uses port 9098 (9198 with public access), but b-1.x.abc.c2.kafka.eu-west-1.amazonaws.com:9092 uses another port; get the right endpoint with `aws kafka get-bootstrap-brokers --cluster-arn ARN`\nAdded cluster \"m\" and made it current.\n",
    );
    let props = sb.path().join("j.properties");
    std::fs::write(
        &props,
        "bootstrap.servers=127.0.0.1:1\nsecurity.protocol=SSL\nssl.truststore.location=/t.jks\n",
    )
    .unwrap();
    golden(
        &sb.run(&[
            "config",
            "import",
            "properties",
            props.to_str().unwrap(),
            "--no-check",
            "--no-sr-probe",
        ]),
        0,
        "warning: ssl.truststore.location /t.jks is a JKS/PKCS12 store, which kaf cannot read; export the CA as PEM and set TLS.cafile\nAdded cluster \"j\" and made it current.\n",
    );
}

#[test]
fn invalid_entries_change_nothing() {
    let sb = Sandbox::new("clusters: []\n");
    golden(
        &sb.run(&refs(&add_cluster(
            "bad",
            &[
                "--sasl-mechanism",
                "FOO",
                "--username",
                "u",
                "--password",
                "p",
            ],
        ))),
        1,
        "error: cluster \"bad\": unsupported SASL mechanism \"FOO\"; expected PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, OAUTHBEARER or AWS_MSK_IAM\n",
    );
    let props = sb.path().join("ph.properties");
    std::fs::write(
        &props,
        "bootstrap.servers=127.0.0.1:1\nsecurity.protocol=SASL_SSL\nsasl.mechanism=PLAIN\nsasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username=\"{{ CLUSTER_API_KEY }}\" password=\"x\";\n",
    )
    .unwrap();
    golden(
        &sb.run(&[
            "config",
            "import",
            "properties",
            props.to_str().unwrap(),
            "--no-check",
        ]),
        1,
        "error: SASL username still contains the placeholder {{ CLUSTER_API_KEY }}; fill in the real value\n",
    );
    assert_eq!(sb.config_text(), "clusters: []\n");
}

#[test]
fn config_keeps_unknown_keys_and_stays_private() {
    let sb = Sandbox::new(
        "clusteroverride: \"\"\ncurrent-cluster: old\nclusters:\n- name: old\n  brokers: [127.0.0.1:3]\n  some-future-key: {nested: 1}\n",
    );
    golden(
        &sb.run(&refs(&add_cluster(
            "new",
            &[
                "--username",
                "u",
                "--password",
                "p",
                "--secret-store",
                "inline",
            ],
        ))),
        0,
        "Added cluster \"new\".\n",
    );
    assert_eq!(
        sb.config_text(),
        "current-cluster: old\nclusters:\n- name: old\n  brokers:\n  - 127.0.0.1:3\n  some-future-key:\n    nested: 1\n- name: new\n  brokers:\n  - 127.0.0.1:1\n  SASL:\n    mechanism: PLAIN\n    username: u\n    password: p\n  security-protocol: SASL_PLAINTEXT\nclusteroverride: ''\n"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(sb.config()).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    let leftovers: Vec<_> = std::fs::read_dir(sb.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .filter(|n| n.starts_with(".config"))
        .collect();
    assert!(leftovers.is_empty(), "{leftovers:?}");
}

/// Messages printed before the save stay, the result line doesn't appear.
#[cfg(unix)]
#[test]
fn failed_save_reports_what_happened_before() {
    use std::os::unix::fs::PermissionsExt;
    let sb = Sandbox::new("");
    let dir = sb.path().join("ro");
    std::fs::create_dir(&dir).unwrap();
    std::fs::write(dir.join("config"), "clusters: []\n").unwrap();
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o500)).unwrap();
    if std::fs::write(dir.join("probe"), "").is_ok() {
        eprintln!("skipped: running with permissions that ignore a read-only directory");
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
        return;
    }
    let r = run(sb
        .cmd(&[
            "config",
            "add",
            "msk",
            "m",
            "--bootstrap",
            "b-1.x.abc.c2.kafka.eu-west-1.amazonaws.com:9092",
        ])
        .env("KAF_CONFIG", dir.join("config")));
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    golden(
        &r,
        1,
        &format!(
            "warning: MSK iam authentication uses port 9098 (9198 with public access), but b-1.x.abc.c2.kafka.eu-west-1.amazonaws.com:9092 uses another port; get the right endpoint with `aws kafka get-bootstrap-brokers --cluster-arn ARN`\nerror: cannot write {}: Permission denied (os error 13)\n",
            dir.join("config").display()
        ),
    );
    assert_eq!(
        std::fs::read_to_string(dir.join("config")).unwrap(),
        "clusters: []\n"
    );
}

/// A scripted Schema Registry answering every request with `status` and `body`.
fn registry(status: u16, body: &'static str) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    std::thread::spawn(move || {
        for conn in listener.incoming() {
            let Ok(mut sock) = conn else { return };
            std::thread::spawn(move || {
                let mut buf = Vec::new();
                let mut chunk = [0u8; 4096];
                while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
                    match sock.read(&mut chunk) {
                        Ok(0) | Err(_) => return,
                        Ok(n) => buf.extend_from_slice(&chunk[..n]),
                    }
                }
                let resp = format!(
                    "HTTP/1.1 {status} X\r\nContent-Type: application/vnd.schemaregistry.v1+json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes());
            });
        }
    });
    port
}

fn add_with_probe(sb: &Sandbox, name: &str, port: u16) -> Run {
    run(sb
        .cmd(&[
            "config",
            "add-cluster",
            name,
            "-b",
            "127.0.0.1:1",
            "--no-check",
        ])
        .env("KAF_SR_PROBE_PORTS", port.to_string()))
}

#[test]
fn detected_registry_is_reported_and_saved() {
    let sb = Sandbox::new("");
    let port = registry(200, r#"{"mode":"READWRITE"}"#);
    golden(
        &add_with_probe(&sb, "sr", port),
        0,
        &format!(
            "✓ Detected Schema Registry at http://127.0.0.1:{port} (--no-sr-probe skips this check).\nAdded cluster \"sr\" and made it current.\n"
        ),
    );
    assert!(
        sb.config_text()
            .contains(&format!("schema-registry-url: http://127.0.0.1:{port}\n")),
        "{}",
        sb.config_text()
    );
}

#[test]
fn registry_that_needs_credentials_is_a_warning() {
    let sb = Sandbox::new("");
    let port = registry(401, r#"{"error_code":40101,"message":"Unauthorized"}"#);
    golden(
        &add_with_probe(&sb, "sr", port),
        0,
        &format!(
            "warning: Detected Schema Registry at http://127.0.0.1:{port}, but it requires credentials kaf doesn't have; set schema-registry-credentials with `kaf config edit`.\nAdded cluster \"sr\" and made it current.\n"
        ),
    );
}

#[test]
fn failed_check_keeps_the_entry() {
    let sb = Sandbox::new("");
    let r = sb.run(&[
        "config",
        "add",
        "generic",
        "g",
        "--bootstrap",
        "127.0.0.1:1",
        "--no-sr-probe",
    ]);
    assert_eq!(r.code, 0, "{}", r.err);
    assert_eq!(r.out, "");
    let head = "Added cluster \"g\" and made it current.\n✗ Could not connect to \"g\": cannot connect to g (127.0.0.1:1): network error: could not connect to any of [127.0.0.1:1]; last error: ";
    let tail = "\nhint: run `kaf doctor -c g` to find the failing step\n  The cluster was saved. Run `kaf doctor -c g` for a step-by-step diagnosis, or `kaf config edit` to fix the settings.\n";
    assert!(
        r.err.starts_with(head) && r.err.ends_with(tail) && r.err.lines().count() == 4,
        "{}",
        r.err
    );
    assert!(sb.config_text().contains("- name: g\n"));
}

#[test]
fn successful_check_counts_brokers_and_topics() {
    let Ok(brokers) = std::env::var("KAF_TEST_BROKERS") else {
        eprintln!("KAF_TEST_BROKERS not set; skipping broker test");
        return;
    };
    let sb = Sandbox::new("");
    let r = sb.run(&[
        "config",
        "add-cluster",
        "live",
        "-b",
        &brokers,
        "--no-sr-probe",
    ]);
    assert_eq!(r.code, 0, "{}", r.err);
    assert_eq!(r.out, "");
    let (first, check) = r.err.split_once('\n').unwrap();
    assert_eq!(first, "Added cluster \"live\" and made it current.");
    let rest = check
        .strip_prefix("✓ Connected in ")
        .unwrap_or_else(|| panic!("{}", r.err));
    let (secs, counts) = rest.split_once("s: ").unwrap();
    let (whole, tenths) = secs.split_once('.').unwrap();
    assert!(
        whole.chars().all(|c| c.is_ascii_digit()) && tenths.len() == 1,
        "{}",
        r.err
    );
    let (b, t) = counts.split_once(", ").unwrap();
    let plural = |s: &str, noun: &str| {
        let (n, word) = s.split_once(' ').unwrap();
        let n: usize = n.parse().unwrap();
        assert_eq!(
            word,
            if n == 1 {
                noun.to_string()
            } else {
                format!("{noun}s")
            }
        );
    };
    plural(b, "broker");
    plural(t.strip_suffix('\n').unwrap(), "topic");
}

fn import_rpk(sb: &Sandbox, file: &Path, extra: &[&str]) -> Run {
    let mut args = vec!["config", "import", "rpk", "--file", file.to_str().unwrap()];
    args.extend_from_slice(extra);
    sb.run(&args)
}

const RPK_YAML: &str = "current_profile: good\nprofiles:\n- name: bad\n  kafka_api:\n    brokers: [127.0.0.1:1]\n    sasl: {user: u, password: p, mechanism: FOO}\n- name: good\n  kafka_api:\n    brokers: [127.0.0.1:1]\n- name: other\n  kafka_api:\n    brokers: [127.0.0.1:1]\n";

#[test]
fn rpk_import_adds_updates_and_skips() {
    let sb = Sandbox::new("");
    golden(
        &sb.run(&refs(&add_cluster("other", &[]))),
        0,
        "Added cluster \"other\" and made it current.\n",
    );
    let file = sb.path().join("rpk.yaml");
    std::fs::write(&file, RPK_YAML).unwrap();
    let head = format!("Importing rpk profiles from {}\n", file.display());
    let bad = "warning: skipped \"bad\": cluster \"bad\": unsupported SASL mechanism \"FOO\"; expected PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, OAUTHBEARER or AWS_MSK_IAM\n";
    let other = "warning: skipped \"other\": a different cluster with that name exists; use --force to replace it, or --name\n";
    golden(
        &import_rpk(&sb, &file, &NO_NET),
        0,
        &format!("{head}Added cluster \"good\".\n{bad}{other}"),
    );
    golden(
        &import_rpk(&sb, &file, &NO_NET),
        0,
        &format!("{head}Updated cluster \"good\".\n{bad}{other}"),
    );
    golden(
        &import_rpk(&sb, &file, &["--no-check", "--no-sr-probe", "--force"]),
        0,
        &format!("{head}Updated cluster \"good\".\n{bad}Updated cluster \"other\".\n"),
    );
    golden(
        &import_rpk(&sb, &file, &["bad", "--no-check", "--no-sr-probe"]),
        1,
        &format!("{head}{bad}error: nothing imported\n"),
    );
    assert_eq!(
        sb.config_text(),
        "current-cluster: other\nclusters:\n- name: other\n  brokers:\n  - 127.0.0.1:1\n  security-protocol: PLAINTEXT\n  provider: redpanda\n- name: good\n  brokers:\n  - 127.0.0.1:1\n  security-protocol: PLAINTEXT\n  provider: redpanda\n"
    );
}

#[test]
fn rpk_import_of_a_serverless_profile_without_a_provider_uses_the_rpk_login() {
    let sb = Sandbox::new("");
    let file = sb.path().join("rpk.yaml");
    std::fs::write(
        &file,
        "current_cloud_auth_org_id: org-a
cloud_auth:
- name: sso
  organization: Acme
  org_id: org-a
  auth_token: cloud-token-must-not-leak
profiles:
- name: sls
  from_cloud: true
  cloud_cluster: {auth_org_id: org-a, cluster_type: TYPE_SERVERLESS}
  kafka_api:
    brokers: [127.0.0.1:1]
    tls: {}
    sasl: {mechanism: CLOUD-OIDC}
  schema_registry:
    addresses: [127.0.0.1:2]
    tls: {}
",
    )
    .unwrap();
    let r = import_rpk(&sb, &file, &NO_NET);
    assert_eq!((r.code, r.out.as_str()), (0, ""), "{}", r.err);
    assert!(r.err.contains("Added cluster \"sls\"."), "{}", r.err);
    assert!(
        r.err
            .contains("uses OAUTHBEARER with rpk's current Cloud login token"),
        "{}",
        r.err
    );
    let cfg = sb.config_text();
    assert_eq!(
        cfg.matches("cmd:rpk cloud auth token").count(),
        2,
        "Kafka and the registry: {cfg}"
    );
    assert!(cfg.contains("https://127.0.0.1:2"), "{cfg}");
    assert!(cfg.contains("bearer"), "{cfg}");
    for s in [&cfg, &r.err] {
        assert!(!s.contains("cloud-token-must-not-leak"), "{s}");
    }
}

#[test]
fn rpk_import_into_an_empty_config_detects_and_checks() {
    let sb = Sandbox::new("");
    let file = sb.path().join("rpk.yaml");
    std::fs::write(
        &file,
        "profiles:\n- name: good\n  kafka_api:\n    brokers: [127.0.0.1:1]\n",
    )
    .unwrap();
    let port = registry(200, r#"{"mode":"READWRITE"}"#);
    let r = run(sb
        .cmd(&["config", "import", "rpk", "--file", file.to_str().unwrap()])
        .env("KAF_SR_PROBE_PORTS", port.to_string()));
    assert_eq!(r.code, 0, "{}", r.err);
    assert_eq!(r.out, "");
    let head = format!(
        "Importing rpk profiles from {}\n✓ Detected Schema Registry at http://127.0.0.1:{port} (--no-sr-probe skips this check).\nAdded cluster \"good\".\n✗ Could not connect to \"good\": cannot connect to good (127.0.0.1:1): ",
        file.display()
    );
    assert!(r.err.starts_with(&head), "{}", r.err);
    assert!(
        r.err
            .ends_with("or `kaf config edit` to fix the settings.\n"),
        "{}",
        r.err
    );
    assert!(sb.config_text().starts_with("current-cluster: good\n"));
}

#[test]
fn ccloud_import() {
    let sb = Sandbox::new("");
    std::fs::create_dir(sb.path().join(".ccloud")).unwrap();
    let file = sb.path().join(".ccloud/config");
    std::fs::write(
        &file,
        "bootstrap.servers=pkc-1.us-west-2.aws.confluent.cloud:9092\nsasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username=\"K\" password=\"S\";\n",
    )
    .unwrap();
    let args = [
        "config",
        "import",
        "ccloud",
        "--no-check",
        "--secret-store",
        "inline",
    ];
    let head = format!("Importing Confluent Cloud config {}\n", file.display());
    golden(
        &sb.run(&args),
        0,
        &format!("{head}Added cluster \"ccloud\".\n"),
    );
    golden(
        &sb.run(&args),
        0,
        &format!("{head}Updated cluster \"ccloud\".\n"),
    );
    assert_eq!(
        sb.config_text(),
        "current-cluster: ccloud\nclusters:\n- name: ccloud\n  brokers:\n  - pkc-1.us-west-2.aws.confluent.cloud:9092\n  SASL:\n    mechanism: PLAIN\n    username: K\n    password: S\n  security-protocol: SASL_SSL\n  provider: confluent\n"
    );
}

#[test]
fn confluent_from_properties_with_overrides() {
    let sb = Sandbox::new("");
    let file = sb.path().join("client.properties");
    std::fs::write(
        &file,
        "bootstrap.servers=pkc-1.eu-central-1.aws.confluent.cloud:9092\nsecurity.protocol=SASL_SSL\nsasl.mechanism=PLAIN\nsasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username='{{ CLUSTER_API_KEY }}' password='{{ CLUSTER_API_SECRET }}';\nschema.registry.url=https://psrc-1.eu-central-1.aws.confluent.cloud\nbasic.auth.user.info={{ SR_API_KEY }}:{{ SR_API_SECRET }}\n",
    )
    .unwrap();
    let from = [
        "config",
        "add",
        "confluent",
        "prod",
        "--from",
        file.to_str().unwrap(),
        "--no-check",
        "--secret-store",
        "inline",
    ];
    golden(
        &sb.run(&from),
        1,
        "error: SASL username still contains the placeholder {{ CLUSTER_API_KEY }}; fill in the real value\n",
    );
    let mut args = from.to_vec();
    args.extend([
        "--api-key",
        "K",
        "--api-secret",
        "S",
        "--sr-api-key",
        "SK",
        "--sr-api-secret",
        "SS",
    ]);
    golden(
        &sb.run(&args),
        0,
        "Added cluster \"prod\" and made it current.\n",
    );
    assert_eq!(
        sb.config_text(),
        "current-cluster: prod\nclusters:\n- name: prod\n  brokers:\n  - pkc-1.eu-central-1.aws.confluent.cloud:9092\n  SASL:\n    mechanism: PLAIN\n    username: K\n    password: S\n  security-protocol: SASL_SSL\n  schema-registry-url: https://psrc-1.eu-central-1.aws.confluent.cloud\n  schema-registry-credentials:\n    username: SK\n    password: SS\n  provider: confluent\n"
    );
}
