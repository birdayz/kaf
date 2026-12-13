//! Run the real CLI against a fake companion. No graphics, Kafka or user config.
#![cfg(unix)]

use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::Command;

fn install() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    let cli = env!("CARGO_BIN_EXE_kaf");
    let path = dir.path().join("kaf");
    if fs::hard_link(cli, &path).is_err() {
        fs::copy(cli, path).unwrap();
    }
    fs::create_dir(dir.path().join("cwd")).unwrap();
    dir
}

fn kaf(dir: &Path) -> Command {
    let mut cmd = Command::new(dir.join("kaf"));
    let cwd = dir.join("cwd");
    cmd.current_dir(&cwd)
        .env_clear()
        .env("HOME", dir)
        .env("PATH", &cwd)
        .env("KAF_CONFIG", dir.join("missing")); // audit S6: the app, not kaf, reads this
    cmd
}

fn fake(path: &Path) {
    fs::write(
        path,
        r#"#!/bin/sh
printf '%s\n' "${0##*/}" "$@"
printf '%s\n' "${APPIMAGE_EXTRACT_AND_RUN:-unset}" >&2
exit 42
"#,
    )
    .unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o755)).unwrap();
}

#[test]
fn forwards_options_and_exit_status_without_loading_config() {
    let dir = install();
    let dir = dir.path();
    fake(&dir.join("kaf-app-gpui"));
    fake(&dir.join("kaf-desktop"));
    let out = kaf(dir)
        .args([
            "-c",
            "staging",
            "desktop",
            "--config",
            "not here",
            "--synthetic",
            "--open",
            "$(exit 1) * ; $HOME",
            "--light",
        ])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(42), "{out:?}");
    assert_eq!(out.stdout, b"kaf-desktop\n--config=not here\n--cluster=staging\n--synthetic\n--open\n$(exit 1) * ; $HOME\n--light\n");
    #[cfg(target_os = "linux")]
    assert_eq!(out.stderr, b"1\n"); // installer fallback without fusermount

    let out = kaf(dir)
        .env("APPIMAGE_EXTRACT_AND_RUN", "custom")
        .args([
            "--config",
            "other",
            "desktop",
            "--cluster",
            "prod",
            "--via",
            "direct",
            "--help",
        ])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(42), "{out:?}");
    assert_eq!(
        out.stdout,
        b"kaf-desktop\n--config=other\n--cluster=prod\n--via=direct\n--help\n"
    );
    assert_eq!(out.stderr, b"custom\n");
}

#[test]
fn cargo_build_gets_help_and_other_args_but_not_env_secrets_in_argv() {
    let dir = install();
    let dir = dir.path();
    fake(&dir.join("kaf-app-gpui"));
    for arg in ["--help", "-h", "--version", "--synthetic"] {
        let out = kaf(dir)
            .env("KAF_VIA", "socks5://user:secret@host:1000")
            .args(["desktop", arg])
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(42), "{out:?}");
        assert_eq!(out.stdout, format!("kaf-app-gpui\n{arg}\n").as_bytes());
        assert_eq!(out.stderr, b"unset\n");
    }
}

#[test]
fn unsupported_cluster_overrides_never_launch_the_app() {
    let dir = install();
    let dir = dir.path();
    fake(&dir.join("kaf-desktop"));
    for (name, value) in [
        ("KAF_BROKERS", "secret"),
        ("KAF_SCHEMA_REGISTRY", "secret"),
        ("KAF_KUBE_CONTEXT", "secret"),
        ("KAF_KUBE_NAMESPACE", "secret"),
        ("KAF_KUBECTL_PLUGIN", "1"),
    ] {
        let out = kaf(dir).env(name, value).arg("desktop").output().unwrap();
        assert_eq!(out.status.code(), Some(1), "{out:?}");
        assert!(out.stdout.is_empty());
        assert!(!String::from_utf8_lossy(&out.stderr).contains("secret"));
    }
    let out = kaf(dir)
        .args(["-b", "prod:9092", "desktop"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&out.stderr).contains("--brokers"));
}

#[test]
fn broken_installation_does_not_fall_back_to_another_build() {
    let dir = install();
    let dir = dir.path();
    fs::write(dir.join("kaf-desktop"), "not executable").unwrap();
    fake(&dir.join("kaf-app-gpui"));
    let out = kaf(dir).arg("desktop").output().unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert!(String::from_utf8_lossy(&out.stderr).contains("cannot start"));
}

// A real /Applications/Kaf.app might exist on the Mac running this test.
#[cfg(not(target_os = "macos"))]
#[test]
fn missing_installation_never_uses_cwd_or_path() {
    let dir = install();
    let dir = dir.path();
    fake(&dir.join("cwd/kaf-desktop"));
    fake(&dir.join("cwd/kaf-app-gpui"));
    let out = kaf(dir).arg("desktop").output().unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert!(String::from_utf8_lossy(&out.stderr).contains("--desktop"));
}
