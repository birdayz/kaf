//! The redpanda-cloud provider end to end against a loopback Redpanda Cloud
//! (the REST API, GET only) and a fake rpk: provider add, status, discover,
//! import, sync, doctor and a registry call with the provider's token. kaf is
//! read-only against Redpanda Cloud: the mock fails the test on any other
//! request. Live: `redpanda_cloud_live.rs`.
#![cfg(unix)]

use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use kaf_testkit::registry::{Mock, serve_with};
use serde_json::{Value, json};

const ORG: &str = "org-acme";
const AUD: &str = "test-audience";

/// The Cloud API calls kaf may make.
const ALLOWED: [&str; 3] = [
    "/v1/organizations/current",
    "/v1/resource-groups",
    "/v1/serverless/clusters",
];

fn jwt_with(claims: Value) -> String {
    let enc = |v: &[u8]| URL_SAFE_NO_PAD.encode(v);
    format!(
        "{}.{}.{}",
        enc(br#"{"alg":"RS256"}"#),
        enc(claims.to_string().as_bytes()),
        enc(b"sig")
    )
}

fn jwt(sub: &str) -> String {
    let enc = |v: &[u8]| URL_SAFE_NO_PAD.encode(v);
    format!(
        "{}.{}.{}",
        enc(br#"{"alg":"RS256"}"#),
        enc(json!({"exp": 4_000_000_000i64, "aud": [AUD], "sub": sub})
            .to_string()
            .as_bytes()),
        enc(b"sig")
    )
}

/// Method, path, query and bearer of one request.
type Call = (String, String, String, Option<String>);

#[derive(Default)]
struct Cloud {
    calls: Mutex<Vec<Call>>,
    /// Requests kaf must never make.
    refused: Mutex<Vec<String>>,
    clusters: Mutex<Vec<Value>>,
}

impl Cloud {
    fn to(&self, path: &str) -> Vec<Option<String>> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|c| c.1 == path)
            .map(|c| c.3.clone())
            .collect()
    }
}

/// A loopback Redpanda Cloud in the REST gateway's shapes, plus a schema
/// registry under `/subjects`.
async fn cloud() -> (Mock, Arc<Cloud>) {
    let state = Arc::new(Cloud::default());
    let s = state.clone();
    let url: Arc<Mutex<String>> = Arc::default();
    let u = url.clone();
    let mock = serve_with(move |method, target, head, _| {
        let bearer = head.lines().find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("authorization")
                .then(|| v.trim().strip_prefix("Bearer ").map(String::from))?
        });
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        s.calls
            .lock()
            .unwrap()
            .push((method.into(), path.into(), query.into(), bearer));
        let by_id = path.strip_prefix("/v1/serverless/clusters/");
        let allowed = method == "GET"
            && (ALLOWED.contains(&path) || path == "/subjects" || by_id.is_some_and(|id| !id.contains('/')));
        if !allowed {
            s.refused.lock().unwrap().push(format!("{method} {target}"));
            return (405, json!({"code": "METHOD_NOT_ALLOWED"}).to_string(), vec![]);
        }
        let me = u.lock().unwrap().clone();
        let clusters: Vec<Value> = s
            .clusters
            .lock()
            .unwrap()
            .iter()
            .map(|c| {
                let mut c = c.clone();
                c["schema_registry"] = json!({"url": me, "private_url": ""});
                c
            })
            .collect();
        let reply = match (path, by_id) {
            ("/v1/organizations/current", _) => {
                json!({"organization": {"id": ORG, "name": "Acme", "default_resource_group_id": "rg1"}})
            }
            ("/v1/resource-groups", _) => json!({
                "resource_groups": [{"id": "rg1", "name": "default"}, {"id": "rg2", "name": "prod"}],
                "next_page_token": ""
            }),
            ("/v1/serverless/clusters", _) => {
                json!({"serverless_clusters": clusters, "next_page_token": ""})
            }
            ("/subjects", _) => json!([]),
            (_, Some(id)) => match clusters.iter().find(|c| c["id"] == id) {
                Some(c) => json!({"serverless_cluster": c}),
                None => {
                    return (
                        404,
                        json!({"code": "NOT_FOUND", "message": "not found", "details": []}).to_string(),
                        vec![],
                    );
                }
            },
            _ => unreachable!(),
        };
        (200, reply.to_string(), vec![])
    })
    .await;
    *url.lock().unwrap() = mock.url.clone();
    *state.clusters.lock().unwrap() = vec![
        json!({"id": "s1", "name": "sandbox", "resource_group_id": "rg1", "state": "STATE_READY",
            "serverless_region": "pro-eu-central-1",
            "kafka_api": {"seed_brokers": ["s1.serverless.example:9092"], "private_seed_brokers": []},
            "console_url": "https://console-s1.example",
            "networking_config": {"public": "STATE_ENABLED", "private": "STATE_DISABLED"}}),
        json!({"id": "s2", "name": "vault", "resource_group_id": "rg2", "state": "STATE_READY",
            "kafka_api": {"seed_brokers": [], "private_seed_brokers": ["s2.private.example:9092"]},
            "networking_config": {"public": "STATE_DISABLED", "private": "STATE_ENABLED"}}),
    ];
    (mock, state)
}

/// rpk's config dir as kaf finds it (`dirs::config_dir()`) for a kaf run with
/// `HOME` and `XDG_CONFIG_HOME` set to `home`: macOS ignores
/// `XDG_CONFIG_HOME` and uses `~/Library/Application Support`.
fn rpk_dir(home: &std::path::Path) -> PathBuf {
    if cfg!(target_os = "macos") {
        home.join("Library").join("Application Support").join("rpk")
    } else {
        home.join("rpk")
    }
}

struct Sandbox {
    dir: tempfile::TempDir,
    cloud: String,
}

struct Run {
    code: Option<i32>,
    out: String,
    err: String,
}

impl Sandbox {
    /// A config dir with rpk.yaml (logins for Acme and Globex, `current` the
    /// current one) and a fake rpk whose current token is `token`.
    fn new(cloud: &str, current: &str, token: &str) -> Self {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config");
        std::fs::write(&path, "clusters: []\n").expect("config");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).expect("chmod");
        let rpk = rpk_dir(dir.path());
        std::fs::create_dir_all(&rpk).unwrap();
        let auth = |org: &str, name: &str| {
            format!(
                "  - name: {org}-sso\n    organization: {name}\n    org_id: {org}\n    kind: sso\n    auth_token: {token}\n"
            )
        };
        std::fs::write(
            rpk.join("rpk.yaml"),
            format!(
                "version: 7\ncurrent_cloud_auth_org_id: {current}\ncloud_auth:\n{}{}",
                auth(ORG, "Acme"),
                auth("org-globex", "Globex")
            ),
        )
        .unwrap();
        let fake = dir.path().join("fake-rpk");
        std::fs::write(&fake, format!("#!/bin/sh\nprintf '%s\\n' '{token}'\n")).unwrap();
        std::fs::set_permissions(&fake, std::fs::Permissions::from_mode(0o755)).unwrap();
        Self {
            dir,
            cloud: cloud.into(),
        }
    }

    /// rpk's token, in rpk.yaml and from the fake rpk.
    fn set_token(&self, old: &str, token: &str) {
        let y = self.rpk_yaml();
        let text = std::fs::read_to_string(&y).unwrap().replace(old, token);
        std::fs::write(&y, text).unwrap();
        let fake = self.dir.path().join("fake-rpk");
        std::fs::write(&fake, format!("#!/bin/sh\nprintf '%s\\n' '{token}'\n")).unwrap();
    }

    fn rpk_yaml(&self) -> PathBuf {
        rpk_dir(self.dir.path()).join("rpk.yaml")
    }

    fn config_path(&self) -> PathBuf {
        self.dir.path().join("config")
    }

    fn config(&self) -> String {
        std::fs::read_to_string(self.config_path()).expect("config")
    }

    fn yaml(&self) -> serde_yaml_ng::Value {
        serde_yaml_ng::from_str(&self.config()).unwrap()
    }

    fn run(&self, args: &[&str]) -> Run {
        let out = Command::new(env!("CARGO_BIN_EXE_kaf"))
            .args(args)
            .env("HOME", self.dir.path())
            .env("XDG_CONFIG_HOME", self.dir.path())
            .env("KAF_CONFIG", self.config_path())
            .env("KUBECONFIG", self.dir.path().join("no-kubeconfig"))
            .env("NO_COLOR", "1")
            .env("KAF_REDPANDA_API_URL", &self.cloud)
            .env("KAF_REDPANDA_AUDIENCE", AUD)
            .env("KAF_RPK", self.dir.path().join("fake-rpk"))
            .env_remove("KAF_BROKERS")
            .env_remove("KAF_CLUSTER")
            .env_remove("KAF_KUBE_CONTEXT")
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
        assert_eq!(r.code, Some(0), "kaf {args:?}: {}", r.err);
        r
    }

    fn fails(&self, args: &[&str], fragment: &str) -> Run {
        let r = self.run(args);
        assert_ne!(r.code, Some(0), "kaf {args:?} succeeded: {}", r.out);
        assert!(r.err.contains(fragment), "kaf {args:?}: {}", r.err);
        r
    }

    fn json(&self, args: &[&str]) -> Value {
        let r = self.ok(args);
        serde_json::from_str(&r.out).unwrap_or_else(|e| panic!("{e}: {}", r.out))
    }
}

fn entry<'a>(y: &'a serde_yaml_ng::Value, name: &str) -> &'a serde_yaml_ng::Value {
    y["clusters"]
        .as_sequence()
        .unwrap()
        .iter()
        .find(|c| c["name"].as_str() == Some(name))
        .unwrap_or_else(|| panic!("no entry {name}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rpk_login_discover_import_sync_and_connect_read_only() {
    let (m, cloud) = cloud().await;
    let token = jwt("acme");
    let sb = Sandbox::new(&m.url, ORG, &token);

    sb.ok(&["provider", "add", "redpanda-cloud"]);
    let cfg = sb.config();
    assert!(
        cfg.contains("name: acme") && cfg.contains("org-id: org-acme"),
        "{cfg}"
    );
    assert!(cfg.contains("login: rpk") && !cfg.contains(&token), "{cfg}");
    let before = sb.config();
    sb.fails(
        &["provider", "add", "redpanda-cloud"],
        "provider \"acme\" already exists",
    );
    assert_eq!(sb.config(), before, "nothing is written");

    let ls = sb.json(&["provider", "status", "acme", "-o", "json"]);
    assert_eq!(ls[0]["identity"], "org Acme (org-acme), login rpk");
    assert_eq!(ls[0]["login"], "logged-in");

    let d = sb.run(&["clusters", "discover", "acme", "-o", "json"]);
    assert_eq!(d.code, Some(0), "{}", d.err);
    assert!(
        d.err.contains("kaf config add redpanda NAME --bootstrap"),
        "{}",
        d.err
    );
    let rows: Value = serde_json::from_str(&d.out).unwrap();
    let rows: Vec<(&str, &str, &str, &str)> = rows
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            (
                r["path"].as_str().unwrap(),
                r["kind"].as_str().unwrap(),
                r["network"].as_str().unwrap(),
                r["auth"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        rows,
        [
            ("default/sandbox", "serverless", "public", "cloud-login"),
            ("prod/vault", "serverless", "private", "cloud-login")
        ]
    );

    sb.fails(
        &[
            "clusters",
            "import",
            "acme",
            "default/sandbox",
            "--user",
            "bob",
            "--password",
            "x",
        ],
        "not a user",
    );
    sb.ok(&["clusters", "import", "acme", "--all"]);
    let y = sb.yaml();
    let s = entry(&y, "acme/default/sandbox");
    assert_eq!(s["security-protocol"], "SASL_SSL");
    assert_eq!(s["SASL"]["mechanism"], "OAUTHBEARER");
    assert_eq!(s["SASL"]["token"], "provider:acme");
    assert_eq!(s["schema-registry"]["auth"], "bearer");
    assert_eq!(s["schema-registry"]["token"], "provider:acme");
    assert_eq!(s["provider"], "redpanda");
    assert_eq!(s["source"]["id"], "s1");
    let v = entry(&y, "acme/prod/vault");
    assert_eq!(v["brokers"][0], "s2.private.example:9092");
    assert_eq!(v["source"]["network"], "private");

    // The registry gets rpk's current token, asked for this connection (audit S4).
    sb.ok(&["-c", "acme/default/sandbox", "schema", "ls", "-o", "name"]);
    assert_eq!(cloud.to("/subjects"), [Some(token.clone())]);

    sb.ok(&["clusters", "sync", "--dry-run"]);
    cloud.clusters.lock().unwrap()[0]["kafka_api"]["seed_brokers"] =
        json!(["s1-new.serverless.example:9092"]);
    sb.ok(&["clusters", "sync"]);
    assert_eq!(
        entry(&sb.yaml(), "acme/default/sandbox")["brokers"][0],
        "s1-new.serverless.example:9092"
    );

    // A cluster on both networks: public by default, --network private picks
    // the other, and sync keeps the choice.
    cloud.clusters.lock().unwrap().push(json!({"id": "s3", "name": "events", "resource_group_id": "rg2",
        "state": "STATE_READY",
        "kafka_api": {"seed_brokers": ["s3.public.example:9092"], "private_seed_brokers": ["s3.private.example:9092"]},
        "networking_config": {"public": "STATE_ENABLED", "private": "STATE_ENABLED"}}));
    let both = sb.ok(&[
        "clusters",
        "import",
        "acme",
        "prod/events",
        "--network",
        "private",
    ]);
    assert!(!both.err.contains("several networks"), "{}", both.err);
    let e = entry(&sb.yaml(), "acme/prod/events").clone();
    assert_eq!(e["brokers"][0], "s3.private.example:9092");
    assert_eq!(e["source"]["network"], "private");
    sb.fails(
        &[
            "clusters",
            "import",
            "acme",
            "prod/vault",
            "--network",
            "public",
            "--name",
            "x",
        ],
        "has no public Kafka endpoint",
    );
    sb.fails(
        &[
            "clusters",
            "import",
            "acme",
            "prod/events",
            "--network",
            "lan",
        ],
        "lan",
    );
    sb.ok(&["clusters", "sync"]);
    assert_eq!(
        entry(&sb.yaml(), "acme/prod/events")["brokers"][0],
        "s3.private.example:9092"
    );

    // doctor checks the provider before Kafka: login, and the cluster by ID.
    let doctor = |sb: &Sandbox| {
        let d = sb.run(&[
            "doctor",
            "-c",
            "acme/default/sandbox",
            "--no-registry",
            "--step-timeout",
            "2s",
            "-o",
            "json",
        ]);
        serde_json::from_str::<Value>(&d.out).unwrap_or_else(|e| panic!("{e}: {} {}", d.out, d.err))
    };
    let report = doctor(&sb);
    let p = &report["steps"][1];
    assert_eq!(p["check"], "provider", "{report}");
    assert_eq!(p["status"], "ok", "{p}");
    assert!(
        p["summary"]
            .as_str()
            .unwrap()
            .starts_with("org Acme (org-acme), login rpk, token valid for"),
        "{p}"
    );
    assert_eq!(
        p["details"][0],
        "cluster acme/default/sandbox (serverless): ready, network public"
    );
    let vault = sb.run(&[
        "doctor",
        "-c",
        "acme/prod/vault",
        "--no-registry",
        "--step-timeout",
        "2s",
        "-o",
        "json",
    ]);
    let vault: Value = serde_json::from_str(&vault.out).unwrap();
    let p = &vault["steps"][1];
    assert_eq!(p["status"], "warn", "{p}");
    assert!(p["hint"].as_str().unwrap().contains("--via"), "{p}");

    // An expired rpk login fails the provider step with the way out.
    let expired = {
        let enc = |v: &[u8]| URL_SAFE_NO_PAD.encode(v);
        format!(
            "{}.{}.{}",
            enc(br#"{"alg":"RS256"}"#),
            enc(json!({"exp": 1_000, "aud": [AUD]}).to_string().as_bytes()),
            enc(b"sig")
        )
    };
    sb.set_token(&token, &expired);
    let p = &doctor(&sb)["steps"][1];
    assert_eq!(p["status"], "fail", "{p}");
    assert!(
        p["summary"].as_str().unwrap().contains("login expired"),
        "{p}"
    );
    assert!(
        p["hint"].as_str().unwrap().contains("rpk cloud login"),
        "{p}"
    );
    sb.set_token(&expired, &token);

    cloud.clusters.lock().unwrap().remove(0);
    let p = &doctor(&sb)["steps"][1];
    assert_eq!(p["status"], "fail", "{p}");
    assert!(
        p["details"][0]
            .as_str()
            .unwrap()
            .contains("s1 no longer exists in acme"),
        "{p}"
    );

    // `config import rpk`: a serverless profile of the org gets the provider's token.
    let rpk = sb.rpk_yaml();
    let mut y = std::fs::read_to_string(&rpk).unwrap();
    y.push_str("profiles:\n  - name: sandbox-rpk\n    from_cloud: true\n    cloud_cluster: {cluster_id: s2, auth_org_id: org-acme, cluster_type: TYPE_SERVERLESS}\n    kafka_api:\n      brokers: [s2.private.example:9092]\n      tls: {}\n      sasl: {mechanism: CLOUD-OIDC}\n");
    std::fs::write(&rpk, y).unwrap();
    sb.ok(&["config", "import", "rpk", "sandbox-rpk"]);
    let imported = sb.yaml();
    let i = entry(&imported, "sandbox-rpk");
    assert_eq!(i["SASL"]["token"], "provider:acme");
    assert_eq!(i["source"]["provider"], "acme");

    let shown = sb.ok(&["config", "view"]);
    assert!(!shown.out.contains(&token), "{}", shown.out);
    let refused = cloud.refused.lock().unwrap().clone();
    assert!(
        refused.is_empty(),
        "kaf is read-only against Redpanda Cloud: {refused:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn org_choice_and_login_errors() {
    let (m, cloud) = cloud().await;
    let token = jwt("acme");
    let sb = Sandbox::new(&m.url, "org-globex", &token);
    sb.ok(&["provider", "add", "redpanda-cloud", "--org", "acme"]);
    assert!(sb.config().contains("org-id: org-acme"), "--org by name");
    sb.fails(
        &["provider", "add", "redpanda-cloud", "x", "--org", "initech"],
        "rpk cloud login",
    );
    // rpk's current login (Globex) answers as Acme: the org check refuses it.
    let sb = Sandbox::new(&m.url, "org-globex", &token);
    sb.fails(
        &["provider", "add", "redpanda-cloud"],
        "logged in to org Acme (org-acme)",
    );
    sb.fails(
        &["provider", "add", "redpanda-cloud", "--sso"],
        "SSO login is not supported yet",
    );
    let r = sb.run(&["provider", "add", "redpanda-cloud", "--client-id", "x"]);
    assert_ne!(r.code, Some(0), "client credentials are gone");
    // Without rpk (a desktop app from a launcher lacks the user's PATH),
    // rpk.yaml's saved login for the org is used.
    std::fs::remove_file(sb.dir.path().join("fake-rpk")).unwrap();
    sb.ok(&["provider", "add", "redpanda-cloud", "--org", "acme"]);
    assert!(sb.config().contains("org-id: org-acme"));
    let rpk = sb.rpk_yaml();
    let expired = jwt_with(json!({"exp": 1_000, "aud": [AUD]}));
    let y = std::fs::read_to_string(&rpk)
        .unwrap()
        .replace(&token, &expired);
    std::fs::write(&rpk, y).unwrap();
    let r = sb.fails(
        &[
            "provider",
            "add",
            "redpanda-cloud",
            "again",
            "--org",
            "acme",
        ],
        "KAF_RPK",
    );
    assert!(
        r.err.contains("rpk cloud login") && !r.err.contains("eyJ"),
        "{}",
        r.err
    );
    assert!(
        !sb.config().contains("name: again"),
        "a failed add writes nothing"
    );
    assert!(cloud.refused.lock().unwrap().is_empty());
}
