//! `kaf provider` and `kaf clusters` (RFC 0011 "CLI") without a cluster: a
//! kubeconfig whose API server refuses connections, so every command runs
//! offline and deterministically. The k3d flow is in `k8s_clusters.rs`.

use std::path::PathBuf;
use std::process::{Command, Stdio};

use serde_json::Value;

const KUBECONFIG: &str = "apiVersion: v1
kind: Config
clusters:
- name: dead
  cluster: {server: 'https://127.0.0.1:1'}
users:
- name: u
  user: {token: x}
contexts:
- name: ctx-a
  context: {cluster: dead, user: u}
- name: ctx-b
  context: {cluster: dead, user: u}
current-context: ctx-a
";

struct Sandbox {
    dir: tempfile::TempDir,
}

struct Run {
    code: Option<i32>,
    out: String,
    err: String,
}

impl Run {
    fn ok(&self) -> bool {
        self.code == Some(0)
    }

    fn json(&self) -> Value {
        serde_json::from_str(&self.out).unwrap_or_else(|e| panic!("not JSON ({e}): {}", self.out))
    }
}

impl Sandbox {
    fn new(config: &str) -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config");
        std::fs::write(&path, config).expect("config");
        // Like a config kaf wrote (audit S5); no permission warning on stderr.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).expect("chmod");
        }
        std::fs::write(dir.path().join("kubeconfig"), KUBECONFIG).expect("kubeconfig");
        Self { dir }
    }

    fn config_path(&self) -> PathBuf {
        self.dir.path().join("config")
    }

    fn config(&self) -> String {
        std::fs::read_to_string(self.config_path()).expect("config")
    }

    fn run(&self, args: &[&str]) -> Run {
        let out = Command::new(env!("CARGO_BIN_EXE_kaf"))
            .args(args)
            .env("HOME", self.dir.path())
            .env("XDG_CONFIG_HOME", self.dir.path())
            .env("KAF_CONFIG", self.config_path())
            .env("KUBECONFIG", self.dir.path().join("kubeconfig"))
            .env("NO_COLOR", "1")
            .env("KAF_SECRET_STORE", "inline")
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
        assert!(r.ok(), "kaf {args:?} failed ({:?}): {}", r.code, r.err);
        r
    }

    fn fails(&self, args: &[&str], fragment: &str) -> Run {
        let r = self.run(args);
        assert!(!r.ok(), "kaf {args:?} succeeded: {}", r.out);
        assert!(r.err.contains(fragment), "kaf {args:?}: {}", r.err);
        r
    }
}

fn names(v: &Value) -> Vec<String> {
    v.as_array()
        .expect("array")
        .iter()
        .map(|r| r["name"].as_str().unwrap_or_default().to_string())
        .collect()
}

#[test]
fn the_current_kube_context_is_listed_until_a_k8s_provider_is_added() {
    let sb = Sandbox::new("clusters: []\n");
    let ls = sb.ok(&["provider", "ls", "-o", "json"]).json();
    assert_eq!(names(&ls), ["ctx-a"]);
    assert_eq!(ls[0]["implicit"], true);
    assert_eq!(ls[0]["type"], "k8s");
    assert_eq!(ls[0]["login"], "delegated");
    assert_eq!(ls[0]["identity"], "context ctx-a, all namespaces");
    assert!(
        ls[0].get("reachable").is_none() && ls[0].get("expires_at").is_none(),
        "{ls}"
    );
    assert_eq!(
        ls[0]["caps"],
        serde_json::json!(["login", "discover", "refresh", "route"])
    );

    let r = sb.ok(&[
        "provider",
        "add",
        "k8s",
        "eu",
        "--context",
        "ctx-b",
        "-n",
        "kafka",
        "--kind",
        "strimzi",
    ]);
    assert_eq!(r.err, "Added provider \"eu\" (k8s).\n");
    assert!(r.out.is_empty());
    assert!(sb.config().contains("providers:\n- name: eu\n  type: k8s\n  context: ctx-b\n  namespaces:\n  - kafka\n  kinds:\n  - strimzi\n"), "{}", sb.config());
    let ls = sb.ok(&["provider", "ls", "-o", "json"]).json();
    assert_eq!(names(&ls), ["eu"]);
    assert_eq!(ls[0]["implicit"], false);
    assert_eq!(ls[0]["identity"], "context ctx-b, namespaces kafka");
    assert_eq!(sb.ok(&["provider", "ls", "-o", "name"]).out, "eu\n");

    let st = sb.ok(&["provider", "status", "eu", "-o", "json"]).json();
    assert_eq!(st[0]["provider"], "eu");
    assert_eq!(st[0]["reachable"], false);
    assert!(
        st[0]["notes"][0]
            .as_str()
            .unwrap()
            .contains("cannot reach the Kubernetes API server"),
        "{st}"
    );

    let before = sb.config();
    sb.fails(
        &["provider", "add", "k8s", "eu", "--context", "ctx-a"],
        "provider \"eu\" already exists",
    );
    let r = sb.fails(
        &["provider", "add", "k8s", "--context", "nope"],
        "kube context \"nope\" not found; available: ctx-a, ctx-b",
    );
    assert!(
        r.err.starts_with("error: provider \"nope\": kube context"),
        "{}",
        r.err
    );
    sb.fails(
        &["provider", "add", "k8s", "x", "--kind", "zookeeper"],
        "unknown kind \"zookeeper\"",
    );
    sb.fails(
        &["provider", "add", "k8s", "x", "-n", "a", "-A"],
        "cannot be used with",
    );
    sb.fails(
        &["provider", "status", "zz"],
        "provider \"zz\" is not configured and is no kube context",
    );
    assert_eq!(sb.config(), before);
}

const IMPORTED: &str = "current-cluster: a
providers:
- {name: eu, type: k8s, context: ctx-b}
clusters:
- {name: a, brokers: ['a:9092'], via: 'k8s://ctx-b/kafka', source: {provider: eu, id: kafka/a, kind: strimzi}}
- {name: b, brokers: ['b:9092'], via: 'k8s://ctx-a/kafka', source: {provider: ctx-a, id: kafka/b, kind: redpanda}}
- {name: hand, brokers: ['h:9092'], SASL: {mechanism: PLAIN, username: u, password: p}, security-protocol: SASL_SSL}
";

#[test]
fn edit_renames_sources_and_remove_confirms() {
    let sb = Sandbox::new(IMPORTED);
    let r = sb.ok(&[
        "provider",
        "edit",
        "eu",
        "--rename",
        "europe",
        "--set",
        "namespaces=[kafka, redpanda]",
    ]);
    assert_eq!(
        r.err,
        "Renamed provider \"eu\" to \"europe\"; 1 cluster follows.\n"
    );
    let c = sb.config();
    assert!(
        c.contains("source:\n    provider: europe\n    id: kafka/a"),
        "{c}"
    );
    assert!(c.contains("namespaces:\n  - kafka\n  - redpanda"), "{c}");
    sb.ok(&["provider", "edit", "europe", "--unset", "namespaces"]);
    assert!(!sb.config().contains("namespaces"));
    sb.fails(&["provider", "edit", "europe"], "nothing to change");
    sb.fails(
        &["provider", "edit", "europe", "--set", "type=msk"],
        "--rename",
    );
    sb.fails(
        &["provider", "edit", "europe", "--set", "kinds=[kafka]"],
        "unknown kind",
    );
    sb.fails(
        &["provider", "edit", "ctx-a", "--rename", "x"],
        "implicit provider of a kube context",
    );
    sb.fails(
        &["provider", "remove", "ctx-a", "-y"],
        "implicit provider of a kube context",
    );

    let before = sb.config();
    let r = sb.fails(
        &["provider", "remove", "europe"],
        "refusing to continue without confirmation",
    );
    assert!(r.err.contains("-y/--yes"), "{}", r.err);
    assert_eq!(sb.config(), before);
    let r = sb.ok(&["provider", "rm", "europe", "-y"]);
    assert_eq!(
        r.err,
        "Removed provider \"europe\".\nKept cluster without a source: link: a.\n"
    );
    let c = sb.config();
    assert!(
        !c.contains("providers:") && !c.contains("provider: europe"),
        "{c}"
    );
    assert!(c.contains("name: a\n  brokers:\n  - a:9092"), "{c}");

    let sb = Sandbox::new(IMPORTED);
    let r = sb.ok(&["provider", "remove", "eu", "--with-clusters", "--noconfirm"]);
    assert_eq!(r.err, "Removed provider \"eu\".\nRemoved cluster \"a\".\n");
    let c = sb.config();
    assert!(
        !c.contains("name: a\n") && c.contains("name: b\n") && !c.contains("current-cluster"),
        "{c}"
    );
}

#[test]
fn clusters_are_grouped_by_provider() {
    let sb = Sandbox::new(&IMPORTED.replace(
        "- {name: a,",
        "- {name: hand2, brokers: ['x:1']}\n- {name: a,",
    ));
    let ls = sb.ok(&["clusters", "-o", "json"]).json();
    assert_eq!(names(&ls), ["a", "b", "hand2", "hand"]);
    assert_eq!(ls[0]["provider"], "eu");
    assert_eq!(ls[0]["kind"], "strimzi");
    assert_eq!(ls[0]["current"], true);
    assert_eq!(ls[1]["provider"], "ctx-a");
    assert_eq!(ls[3]["provider"], Value::Null);
    assert_eq!(ls[3]["auth"], "SASL_SSL PLAIN");
    let table = sb.ok(&["clusters", "ls"]).out;
    let lines: Vec<&str> = table.lines().collect();
    assert!(
        lines[0].starts_with("PROVIDER") && lines[0].contains("NAME"),
        "{table}"
    );
    assert!(
        lines[1].starts_with("eu ") && lines[1].contains(" * "),
        "{table}"
    );
    assert!(
        lines[4].starts_with("- ") && lines[4].contains("hand"),
        "{table}"
    );
    assert_eq!(
        sb.ok(&["clusters", "list", "-o", "name"]).out,
        "a\nb\nhand2\nhand\n"
    );
    assert!(!sb.ok(&["clusters", "-o", "yaml"]).out.contains("password"));
}

#[test]
fn rename_and_edit() {
    let sb = Sandbox::new(IMPORTED);
    let r = sb.ok(&["clusters", "rename", "a", "alpha"]);
    assert_eq!(r.err, "Renamed cluster \"a\" to \"alpha\".\n");
    assert!(sb.config().starts_with("current-cluster: alpha\n"));
    sb.fails(&["clusters", "rename", "alpha", "b"], "already exists");
    sb.fails(&["clusters", "rename", "nope", "x"], "not found");
    sb.fails(&["clusters", "edit", "alpha"], "needs a terminal");
    sb.fails(&["clusters", "edit", "nope"], "not found");

    // Secrets kaf keeps in the keychain under the old name move with it; when
    // they can't (no keychain, or no such secret here), nothing changes.
    let sb = Sandbox::new(&IMPORTED.replace("password: p}", "password: 'keyring:kaf/hand/sasl'}"));
    let before = sb.config();
    let r = sb.fails(
        &["clusters", "rename", "hand", "h2"],
        "cannot move the keychain secrets of \"hand\"",
    );
    assert!(r.err.contains("kaf/hand/sasl"), "{}", r.err);
    assert_eq!(sb.config(), before);
    // References kaf doesn't own stay as they are.
    let sb = Sandbox::new(&IMPORTED.replace("password: p}", "password: 'keyring:kaf/other/sasl'}"));
    sb.ok(&["clusters", "rename", "hand", "h2"]);
    assert!(sb.config().contains("password: keyring:kaf/other/sasl"));
}

#[test]
fn discover_import_and_sync_report_unreachable_providers() {
    let sb = Sandbox::new(IMPORTED);
    sb.fails(
        &["clusters", "discover", "eu"],
        "provider \"eu\": cannot list services",
    );
    let r = sb.fails(&["clusters", "discover"], "no provider could be asked");
    assert!(r.err.contains("warning: provider \"eu\""), "{}", r.err);
    sb.fails(
        &["clusters", "discover", "zz"],
        "provider \"zz\" is not configured and is no kube context",
    );
    sb.fails(
        &["clusters", "import", "zz", "x"],
        "provider \"zz\" is not configured",
    );
    sb.fails(&["clusters", "import", "eu", "x"], "cannot list services");
    sb.fails(
        &["clusters", "import", "eu", "x", "--password", "p"],
        "--user",
    );

    let before = sb.config();
    let r = sb.fails(
        &["clusters", "sync", "-o", "json"],
        "2 clusters could not be refreshed",
    );
    let rows = r.json();
    assert_eq!(names(&rows), ["a", "b"]);
    assert_eq!(rows[0]["result"], "failed");
    assert_eq!(rows[0]["provider"], "eu");
    assert_eq!(rows[0]["saved"], false);
    assert!(
        rows[1]["error"].as_str().unwrap().contains("cannot reach"),
        "{rows}"
    );
    assert_eq!(sb.config(), before);
    sb.fails(&["clusters", "sync", "hand"], "has no source: block");
    sb.fails(
        &["clusters", "sync", "--provider", "zz"],
        "provider \"zz\" is not configured",
    );
    sb.fails(
        &["clusters", "sync", "a", "--provider", "eu"],
        "cannot be used with",
    );

    let empty = Sandbox::new("clusters: [{name: x, brokers: ['x:1']}]\n");
    let r = empty.ok(&["clusters", "sync"]);
    assert_eq!(
        r.err,
        "Nothing to sync: no cluster was imported from a provider.\n"
    );
}

#[test]
fn an_explicit_missing_config_is_created_by_provider_add() {
    let sb = Sandbox::new("");
    std::fs::remove_file(sb.config_path()).unwrap();
    sb.fails(&["provider", "ls"], "does not exist");
    sb.ok(&["provider", "add", "k8s"]);
    assert!(
        sb.config()
            .contains("name: ctx-a\n  type: k8s\n  context: ctx-a\n"),
        "{}",
        sb.config()
    );
}

#[test]
fn clusters_add_creates_an_explicit_missing_config() {
    let sb = Sandbox::new("");
    std::fs::remove_file(sb.config_path()).unwrap();
    sb.ok(&["clusters", "add", "x", "-b", "x:1", "--no-check"]);
    assert!(sb.config().contains("name: x\n"), "{}", sb.config());
}

#[test]
fn singular_and_plural_spellings() {
    let sb = Sandbox::new(IMPORTED);
    assert_eq!(
        sb.ok(&["cluster", "-o", "name"]).out,
        sb.ok(&["clusters", "-o", "name"]).out
    );
    assert_eq!(sb.ok(&["providers", "ls", "-o", "name"]).out, "eu\n");
}

#[test]
fn import_flags_and_a_missing_config() {
    let sb = Sandbox::new(IMPORTED);
    // --username is an alias of --user; both reach the provider.
    sb.fails(
        &[
            "clusters",
            "import",
            "eu",
            "x",
            "--username",
            "u",
            "--password",
            "p",
        ],
        "cannot list services",
    );
    let sb = Sandbox::new("");
    std::fs::remove_file(sb.config_path()).unwrap();
    let r = sb.fails(
        &["clusters", "import", "ctx-a", "x"],
        "cannot list services",
    );
    assert!(!r.err.contains("does not exist"), "{}", r.err);
}

/// `provider ls` is offline (kaf: fast); `provider status` asks the platform.
#[test]
fn provider_ls_never_connects() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    let sb = Sandbox::new("providers:\n- {name: eu, type: k8s, context: ctx-a}\n");
    std::fs::write(
        sb.dir.path().join("kubeconfig"),
        KUBECONFIG.replace("https://127.0.0.1:1", &format!("https://127.0.0.1:{port}")),
    )
    .unwrap();
    let ls = sb.ok(&["provider", "ls", "-o", "json"]).json();
    assert_eq!(names(&ls), ["eu"]);
    let table = sb.ok(&["provider", "ls"]).out;
    assert!(
        table.starts_with("NAME") && table.contains("delegated"),
        "{table}"
    );
    assert!(
        matches!(listener.accept(), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock),
        "provider ls opened a connection to the API server"
    );
}

#[test]
fn provider_ls_lists_providers_it_cannot_open() {
    let sb = Sandbox::new(
        "providers:\n- {name: eu, type: k8s, context: ctx-a}\n- {name: future, type: msk, profile: prod}\n",
    );
    let ls = sb.ok(&["provider", "ls", "-o", "json"]).json();
    assert_eq!(names(&ls), ["eu", "future"]);
    assert_eq!(ls[1]["identity"], "-");
    assert_eq!(ls[1]["login"], Value::Null);
    assert_eq!(ls[1]["caps"], serde_json::json!([]));
    let table = sb.ok(&["provider", "ls"]).out;
    let row = table.lines().find(|l| l.starts_with("future")).unwrap();
    assert!(
        row.split_whitespace().collect::<Vec<_>>() == ["future", "msk", "-", "-", "-", "0"],
        "{table}"
    );
}
