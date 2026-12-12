//! Release-facing behavior: help, man pages, shell completion (audit X4).
//! The completion test against a broker needs KAF_TEST_BROKERS and is skipped
//! without it.

use std::process::{Command, Output};
use std::time::{Duration, Instant};

fn kaf(dir: &std::path::Path) -> Command {
    let mut c = Command::new(env!("CARGO_BIN_EXE_kaf"));
    c.env("KAF_CONFIG", dir.join("config"))
        .env("XDG_CACHE_HOME", dir.join("cache"))
        .env("HOME", dir)
        .env("NO_COLOR", "1")
        .env_remove("KAF_CLUSTER")
        .env_remove("KAF_BROKERS");
    c
}

fn sandbox() -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(
        dir.path().join("config"),
        "current-cluster: dev\nclusters:\n  - name: dev\n    brokers: [localhost:9092]\n  - name: prod-eu\n    brokers: [b1:9093, b2:9093]\n",
    )
    .unwrap();
    dir
}

fn text(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

/// Runs the completion protocol of the fish shell: `COMPLETE=fish kaf -- kaf WORDS...`.
fn complete(dir: &std::path::Path, words: &[&str], extra: &[&str]) -> Vec<String> {
    let out = kaf(dir)
        .env("COMPLETE", "fish")
        .args(extra)
        .arg("--")
        .arg("kaf")
        .args(words)
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(
        out.stderr.is_empty(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    text(&out)
        .lines()
        .map(|l| l.split('\t').next().unwrap_or_default().to_owned())
        .collect()
}

#[test]
fn main_help_has_examples_and_hides_internals() {
    let dir = sandbox();
    let out = kaf(dir.path()).arg("--help").output().unwrap();
    let help = text(&out);
    assert!(help.contains("Examples:"), "{help}");
    assert!(help.contains("kaf config add"), "{help}");
    assert!(!help.contains("generate"), "hidden command listed: {help}");
    for cmd in [
        "consume",
        "produce",
        "topic create",
        "group commit",
        "config add",
    ] {
        let mut args: Vec<&str> = cmd.split(' ').collect();
        args.push("--help");
        let out = kaf(dir.path()).args(&args).output().unwrap();
        assert!(text(&out).contains("Examples:"), "no examples for {cmd}");
    }
}

#[test]
fn completion_script_registers_the_dynamic_completer() {
    let dir = sandbox();
    for (shell, needle) in [
        ("bash", "COMPLETE"),
        ("zsh", "COMPLETE"),
        ("fish", "COMPLETE"),
        ("powershell", "COMPLETE"),
        ("elvish", "COMPLETE"),
    ] {
        let out = kaf(dir.path())
            .args(["completion", shell])
            .output()
            .unwrap();
        assert!(out.status.success(), "{shell}");
        assert!(text(&out).contains(needle), "{shell}: {}", text(&out));
    }
    let out = kaf(dir.path())
        .args(["completion", "tcsh"])
        .output()
        .unwrap();
    assert!(!out.status.success());
}

#[test]
fn generate_writes_man_pages_and_completions() {
    let dir = sandbox();
    let out_dir = dir.path().join("assets");
    for what in ["man", "completions"] {
        let status = kaf(dir.path())
            .args(["generate", what])
            .arg(out_dir.join(what))
            .status()
            .unwrap();
        assert!(status.success(), "{what}");
    }
    let man = std::fs::read_to_string(out_dir.join("man/kaf.1")).unwrap();
    assert!(man.contains("Kafka CLI inspired by kubectl"), "{man}");
    assert!(out_dir.join("man/kaf-topic-create.1").exists());
    assert!(out_dir.join("man/kaf-config-add-confluent.1").exists());
    assert!(
        !out_dir.join("man/kaf-generate.1").exists(),
        "hidden command documented"
    );
    for f in ["kaf.bash", "_kaf", "kaf.fish", "_kaf.ps1", "kaf.elv"] {
        let s = std::fs::read_to_string(out_dir.join("completions").join(f)).unwrap();
        assert!(s.contains("COMPLETE"), "{f}");
    }
}

#[test]
fn completes_subcommands_flags_and_cluster_names_without_network() {
    let dir = sandbox();
    let subs = complete(dir.path(), &["con"], &[]);
    assert!(
        subs.contains(&"config".to_owned()) && subs.contains(&"consume".to_owned()),
        "{subs:?}"
    );
    let clusters = complete(dir.path(), &["config", "use-cluster", ""], &[]);
    assert!(
        clusters.starts_with(&["dev".to_owned(), "prod-eu".to_owned()]),
        "{clusters:?}"
    );
    let clusters = complete(dir.path(), &["config", "remove-cluster", "pr"], &[]);
    assert_eq!(clusters, ["prod-eu"], "{clusters:?}");
    let clusters = complete(dir.path(), &["-c", "pr"], &[]);
    assert!(
        clusters.is_empty() || clusters.iter().all(|c| c.starts_with("pr")),
        "{clusters:?}"
    );
    let by_flag = complete(dir.path(), &["--cluster", "pro"], &[]);
    assert_eq!(by_flag, ["prod-eu"], "{by_flag:?}");
}

/// X4: a dead cluster must neither hang the shell nor print errors, and the
/// second TAB must not pay the timeout again.
#[test]
fn unreachable_cluster_completes_silently_and_fast() {
    let dir = sandbox();
    let start = Instant::now();
    let names = complete(
        dir.path(),
        &["-b", "127.0.0.1:1", "topic", "describe", "or"],
        &[],
    );
    assert!(names.is_empty(), "{names:?}");
    assert!(
        start.elapsed() < Duration::from_secs(3),
        "{:?}",
        start.elapsed()
    );
    let start = Instant::now();
    complete(
        dir.path(),
        &["-b", "127.0.0.1:1", "topic", "describe", "or"],
        &[],
    );
    assert!(
        start.elapsed() < Duration::from_millis(500),
        "{:?}",
        start.elapsed()
    );
}

#[test]
fn completes_topics_and_groups_of_the_cluster() {
    let Some(brokers) = std::env::var("KAF_TEST_BROKERS")
        .ok()
        .filter(|b| !b.is_empty())
    else {
        eprintln!("KAF_TEST_BROKERS not set; skipping");
        return;
    };
    let dir = sandbox();
    // Swept prefix (kaf_testkit::TEST_PREFIXES) and a guard that deletes the
    // topic even when an assertion below fails.
    let cleanup = kaf_testkit::Cleanup::new(&brokers);
    let topic = cleanup.topic(kaf_testkit::unique("review-compl"));
    let ok = kaf(dir.path())
        .args(["-b", &brokers, "topic", "create", &topic, "-p", "1"])
        .status()
        .unwrap();
    assert!(ok.success());

    let names = complete(
        dir.path(),
        &["-b", &brokers, "topic", "describe", "review-compl-"],
        &[],
    );
    assert!(names.contains(&topic), "{names:?}");
    // Served from the cache: it still works after the topic is gone.
    let _ = kaf(dir.path())
        .args(["-b", &brokers, "-y", "topic", "delete", &topic])
        .status();
    let names = complete(
        dir.path(),
        &["-b", &brokers, "consume", "review-compl-"],
        &[],
    );
    assert!(names.contains(&topic), "cache: {names:?}");

    // Group names: the command must run and stay quiet (the broker may have none).
    complete(
        dir.path(),
        &["-b", &brokers, "group", "describe", "release-"],
        &[],
    );
}
