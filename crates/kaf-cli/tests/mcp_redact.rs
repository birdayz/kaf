//! Regression: `kaf mcp install` must never print or write credentials from
//! `--via` / `--schema-registry` (flags or env), `--help` must not show env
//! values, and `config view` redacts proxy passwords. No broker needed.

use std::process::{Command, Output};

const PW: &str = "hunter2-s3cret";

fn kaf(dir: &tempfile::TempDir, args: &[&str], env: &[(&str, &str)]) -> Output {
    let mut c = Command::new(env!("CARGO_BIN_EXE_kaf"));
    c.args(["--color", "never"])
        .args(args)
        .env("KAF_CONFIG", dir.path().join("config"))
        .env("NO_COLOR", "1")
        .env_remove("KAF_BROKERS")
        .env_remove("KAF_CLUSTER")
        .env_remove("KAF_VIA")
        .env_remove("KAF_SCHEMA_REGISTRY");
    for (k, v) in env {
        c.env(k, v);
    }
    c.output().unwrap()
}

fn text(o: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    )
}

fn dir() -> tempfile::TempDir {
    let d = tempfile::tempdir().unwrap();
    std::fs::write(
        d.path().join("config"),
        "clusters:\n  - name: a\n    brokers: [localhost:9092]\n",
    )
    .unwrap();
    d
}

#[test]
fn install_rejects_inline_credentials_in_flags() {
    let d = dir();
    let file = d.path().join("mcp.json");
    let file = file.to_str().unwrap();
    for (flag, val) in [
        ("--via", format!("socks5://bob:{PW}@proxy:1080")),
        ("--via", format!("socks5://bob:/{PW}@proxy:1080")),
        (
            "--schema-registry",
            format!("http://local,https://u:{PW}@sr:8081"),
        ),
        ("--schema-registry", format!("https://u:{PW}@sr:8081")),
        ("--schema-registry", format!("https://sr:8081/?token={PW}")),
    ] {
        for extra in [vec!["--print"], vec!["--file", file]] {
            let mut args = vec![flag, val.as_str(), "mcp", "install", "cursor"];
            args.extend(extra);
            let o = kaf(&d, &args, &[]);
            let all = text(&o);
            assert!(!o.status.success(), "{flag}: {all}");
            assert!(!all.contains(PW), "{flag} leaked: {all}");
            assert!(all.contains("inline credentials"), "{all}");
        }
    }
    assert!(!std::path::Path::new(file).exists());
}

#[test]
fn install_rejects_inline_credentials_in_env() {
    let d = dir();
    for (var, val) in [
        ("KAF_VIA", format!("socks5://bob:{PW}@proxy:1080")),
        ("KAF_SCHEMA_REGISTRY", format!("https://u:{PW}@sr:8081")),
    ] {
        let o = kaf(&d, &["mcp", "install", "cursor", "--print"], &[(var, &val)]);
        let all = text(&o);
        assert!(!o.status.success(), "{var}: {all}");
        assert!(!all.contains(PW), "{var} leaked: {all}");
    }
}

#[test]
fn install_print_keeps_clean_values() {
    let d = dir();
    let o = kaf(
        &d,
        &[
            "--via",
            "socks5://proxy:1080",
            "mcp",
            "install",
            "cursor",
            "--print",
        ],
        &[],
    );
    assert!(o.status.success(), "{}", text(&o));
    assert!(String::from_utf8_lossy(&o.stdout).contains("socks5://proxy:1080"));
}

#[test]
fn help_hides_env_values() {
    let d = dir();
    let env = [
        ("KAF_VIA", format!("socks5://bob:{PW}@proxy:1080")),
        ("KAF_SCHEMA_REGISTRY", format!("https://u:{PW}@sr:8081")),
        ("KAF_BROKERS", format!("{PW}:9092")),
    ];
    let env: Vec<(&str, &str)> = env.iter().map(|(k, v)| (*k, v.as_str())).collect();
    for args in [
        vec!["--help"],
        vec!["mcp", "install", "--help"],
        vec!["topic", "ls", "--help"],
    ] {
        let o = kaf(&d, &args, &env);
        let all = text(&o);
        assert!(o.status.success(), "{args:?}: {all}");
        assert!(!all.contains(PW), "{args:?} leaked: {all}");
    }
}

#[test]
fn config_view_redacts_proxy_registry_and_oauth_urls() {
    let d = tempfile::tempdir().unwrap();
    std::fs::write(
        d.path().join("config"),
        format!(
            "clusters:\n  - name: a\n    brokers: [localhost:9092]\n    via: socks5://bob:{PW}@proxy:1080\n    schema-registry-url: 'https://u:{PW}@sr1:8081,https://sr2?token={PW}'\n    SASL: {{tokenURL: 'https://idp/oauth?auth={PW}'}}\n    schema-registry: {{token-url: 'https://client:{PW}@idp/token'}}\n"
        ),
    )
    .unwrap();
    let o = kaf(&d, &["config", "view"], &[]);
    let all = text(&o);
    assert!(o.status.success(), "{all}");
    assert!(!all.contains(PW), "{all}");
    for expected in ["bob", "sr1:8081", "sr2", "idp/oauth", "idp/token"] {
        assert!(all.contains(expected), "{all}");
    }
}
