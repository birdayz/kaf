//! `kubectl kaf`: kaf as a kubectl plugin (RFC 0007).
//!
//! Invoked as `kubectl-kaf` (Krew installs a symlink with that name; kubectl
//! runs it for `kubectl kaf ...`), kaf defaults to the *current kube context
//! and namespace*: without `-c`/`-b` it discovers Kafka clusters there and, if
//! exactly one exists, connects to it through the tunnel, so `kubectl kaf
//! topics` works with no config. Entries saved in the kaf config still work
//! (`-c NAME`), and `-c NAME` or `-c NAMESPACE/NAME` also selects a discovered
//! cluster. Nothing discovered is written to the config.

use std::collections::HashSet;
use std::ffi::{OsStr, OsString};
use std::io::IsTerminal;
use std::path::Path;

use anyhow::{anyhow, bail};
use kaf_core::k8s::{Credentials, cluster_entry, select_listener};
use kaf_k8s::{DiscoveredCluster, KubeContext, Scope};

use crate::Ctx;

/// Name kubectl plugins must have for `kubectl kaf`.
const PLUGIN_NAME: &str = "kubectl-kaf";

/// Whether this process was started as the kubectl plugin: `argv[0]` is
/// `kubectl-kaf` (also `kubectl-kaf.exe`), or `KAF_KUBECTL_PLUGIN=1`.
pub fn invoked_as_plugin() -> bool {
    let env = std::env::var_os("KAF_KUBECTL_PLUGIN").is_some_and(|v| v == "1");
    env || std::env::args_os()
        .next()
        .is_some_and(|a| is_plugin_name(&a))
}

fn is_plugin_name(argv0: &OsStr) -> bool {
    Path::new(argv0)
        .file_stem()
        .is_some_and(|s| s == PLUGIN_NAME)
}

/// The global options that take a value, derived from kaf's own clap command so
/// the set cannot drift when a global option is added or renamed (long names,
/// long aliases, short names and short aliases).
struct ValueOptions {
    long: HashSet<String>,
    short: HashSet<char>,
}

impl ValueOptions {
    fn from_command(cmd: &clap::Command) -> Self {
        let mut long = HashSet::new();
        let mut short = HashSet::new();
        for arg in cmd
            .get_arguments()
            .filter(|a| a.is_global_set() && a.get_action().takes_values())
        {
            long.extend(arg.get_long().map(str::to_string));
            long.extend(
                arg.get_all_aliases()
                    .into_iter()
                    .flatten()
                    .map(str::to_string),
            );
            short.extend(arg.get_short());
            short.extend(arg.get_all_short_aliases().into_iter().flatten());
        }
        // The kubectl spellings are rewritten into globals below and take a value too.
        long.extend(["context".to_string(), "namespace".to_string()]);
        Self { long, short }
    }

    /// Whether the option argument `s` (starting with `-`) takes its value from
    /// the *next* argument. A value attached to the same word (`--cache=off`,
    /// `-cNAME`, `-vvcNAME`) needs no further argument. In a bundle of short
    /// flags (`-vc NAME`, `-yc NAME`) the first value-taking flag consumes the
    /// rest of the word, as clap does.
    fn needs_next_argument(&self, s: &str) -> bool {
        if let Some(long) = s.strip_prefix("--") {
            return !long.contains('=') && self.long.contains(long);
        }
        let Some(shorts) = s.strip_prefix('-') else {
            return false;
        };
        for (i, c) in shorts.char_indices() {
            if self.short.contains(&c) {
                return shorts[i + c.len_utf8()..].is_empty();
            }
        }
        false
    }
}

/// kubectl users expect its own spelling of the kube flags: `--context X` and
/// `--namespace X` (also `=` forms) become kaf's global `--kube-context` and
/// `--kube-namespace`. (`-n` already means other things in kaf, e.g. `--tail`.)
///
/// Arguments after a `schema`/`schemas` *subcommand* are left alone: those
/// commands have their own `--context` (Schema Registry context), so there
/// `--kube-context` must be used. The subcommand is the first argument that is
/// neither an option nor the value of a global option, so a topic or cluster
/// named `schema` (`consume schema --context prod`) is still translated.
/// Everything after `--` is left alone too.
///
/// Use the same command that will parse the rewritten arguments.
pub fn rewrite_args(
    cmd: &clap::Command,
    args: impl IntoIterator<Item = OsString>,
) -> Vec<OsString> {
    let values = ValueOptions::from_command(cmd);
    let mut verbatim = false;
    let mut is_first = true;
    let mut expects_value = false;
    let mut seen_subcommand = false;
    args.into_iter()
        .map(|a| {
            // argv[0] is the program name.
            if std::mem::take(&mut is_first) {
                return a;
            }
            // A --config path can be non-UTF-8; it still consumes its slot.
            if verbatim || std::mem::take(&mut expects_value) {
                return a;
            }
            let Some(s) = a.to_str() else { return a };
            if s == "--" {
                verbatim = true;
                return a;
            }
            if !s.starts_with('-') {
                if !seen_subcommand {
                    seen_subcommand = true;
                    verbatim = matches!(s, "schema" | "schemas");
                }
                return a;
            }
            expects_value = !seen_subcommand && values.needs_next_argument(s);
            for (from, to) in [
                ("--context", "--kube-context"),
                ("--namespace", "--kube-namespace"),
            ] {
                if s == from {
                    return to.into();
                }
                if let Some(v) = s.strip_prefix(from).and_then(|r| r.strip_prefix('=')) {
                    return format!("{to}={v}").into();
                }
            }
            a
        })
        .collect()
}

/// Picks the cluster `name` (`NAME`, `NAMESPACE/NAME` or the config name
/// `k8s/NAMESPACE/NAME`) among `found`, or the only one when `name` is `None`.
pub fn choose<'a>(
    found: &'a [DiscoveredCluster],
    name: Option<&str>,
    place: &str,
) -> anyhow::Result<&'a DiscoveredCluster> {
    let matching: Vec<&DiscoveredCluster> = found
        .iter()
        .filter(|c| match name {
            None => true,
            Some(n) => {
                let n = n.trim_start_matches("k8s/");
                n == c.name || n == format!("{}/{}", c.namespace, c.name)
            }
        })
        .collect();
    let all = || {
        found
            .iter()
            .map(|c| format!("{}/{}", c.namespace, c.name))
            .collect::<Vec<_>>()
            .join(", ")
    };
    match (matching.as_slice(), name) {
        ([one], _) => Ok(one),
        ([], Some(n)) => bail!(
            "no Kafka cluster {n:?} in the config or in {}; discovered here: {}",
            place,
            if found.is_empty() {
                "none".into()
            } else {
                all()
            }
        ),
        ([], None) => bail!(
            "no Kafka clusters found in {}; try `kubectl kaf k8s ls -A`, switch namespace with --namespace, or add one with `kubectl kaf config add`",
            place
        ),
        (many, _) => bail!(
            "several Kafka clusters in {}: {}; pick one with -c NAMESPACE/NAME",
            place,
            many.iter()
                .map(|c| format!("{}/{}", c.namespace, c.name))
                .collect::<Vec<_>>()
                .join(", ")
        ),
    }
}

/// Makes the selected cluster the discovered one, unless the user named a
/// cluster of the config or gave brokers. Adds an in-memory config entry and
/// selects it, so every command works unchanged.
pub async fn use_discovered(
    ctx: &mut Ctx,
    kube_context: Option<&str>,
    kube_namespace: Option<&str>,
) -> anyhow::Result<()> {
    if ctx.overrides.brokers.is_some() {
        return Ok(());
    }
    let name = ctx.overrides.cluster.clone();
    if let Some(n) = &name
        && ctx.config.cluster(n).is_some()
    {
        return Ok(());
    }
    // NAMESPACE/NAME names the namespace to look in.
    let ns_from_name = name
        .as_deref()
        .map(|n| n.trim_start_matches("k8s/"))
        .and_then(|n| n.split_once('/'))
        .map(|(ns, _)| ns.to_string());
    let kube =
        KubeContext::connect(kube_context, ns_from_name.as_deref().or(kube_namespace)).await?;
    let found = kaf_core::provider::k8s::discover_in(
        &kube,
        &[Scope::Namespace(kube.namespace().to_string())],
    )
    .await?;
    let mut warnings = found.warnings.clone();
    warnings.dedup();
    for w in &warnings {
        eprintln!("warning: {w}");
    }
    let cluster = choose(&found.clusters, name.as_deref(), &kube.describe())?;
    let listener = select_listener(cluster, None)?;
    let context = kube
        .context()
        .ok_or_else(|| anyhow!("in-cluster configuration has no kube context name"))?;
    let entry = cluster_entry(cluster, listener, context, None, &Credentials::Auto).map_err(|e| {
        anyhow!(
            "{e}\nhint: save an entry with the right user: `kubectl kaf config add k8s {}/{} --user NAME`, then use -c {}",
            cluster.namespace,
            cluster.name,
            cluster.config_name()
        )
    })?;
    if std::io::stderr().is_terminal() {
        eprintln!(
            "kubectl kaf: {}/{} ({} listener {}) in {}",
            cluster.namespace,
            cluster.name,
            cluster.source.as_str(),
            listener.name,
            kube.describe()
        );
    }
    for note in &entry.notes {
        eprintln!("note: {note}");
    }
    let entry_name = entry.cluster.name.clone();
    ctx.config.upsert_cluster(entry.cluster);
    ctx.overrides.cluster = Some(entry_name);
    Ok(())
}

#[cfg(test)]
mod tests {
    fn rewrite_args(args: impl IntoIterator<Item = OsString>) -> Vec<OsString> {
        super::rewrite_args(&crate::command(), args)
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_config_path_does_not_hide_the_schema_subcommand() {
        use std::os::unix::ffi::OsStringExt;
        let mut args = words(&["kaf", "--config", "", "schema", "ls", "--context", ".a"]);
        args[2] = OsString::from_vec(b"/tmp/\xff".to_vec());
        assert_eq!(rewrite_args(args.clone()), args);
    }

    #[test]
    fn schema_context_is_not_a_kube_context() {
        let args = |v: &[&str]| -> Vec<OsString> { v.iter().map(OsString::from).collect() };
        assert_eq!(
            rewrite_args(args(&[
                "kaf",
                "--context",
                "k",
                "schema",
                "ls",
                "--context",
                ".billing"
            ])),
            args(&[
                "kaf",
                "--kube-context",
                "k",
                "schema",
                "ls",
                "--context",
                ".billing"
            ])
        );
        assert_eq!(
            rewrite_args(args(&[
                "kaf",
                "schemas",
                "--context=.x",
                "--kube-context",
                "k"
            ])),
            args(&["kaf", "schemas", "--context=.x", "--kube-context", "k"])
        );
        assert_eq!(
            rewrite_args(args(&["kaf", "consume", "t", "--", "--context"])),
            args(&["kaf", "consume", "t", "--", "--context"])
        );
    }

    fn words(v: &[&str]) -> Vec<OsString> {
        v.iter().map(OsString::from).collect()
    }

    #[test]
    fn value_options_come_from_the_clap_command() {
        let v = ValueOptions::from_command(&crate::command());
        for long in [
            "cluster",
            "brokers",
            "config",
            "schema-registry",
            "output",
            "columns",
            "sort",
            "color",
            "via",
            "cache",
            "kube-context",
            "kube-namespace",
            "context",
            "namespace",
        ] {
            assert!(v.long.contains(long), "--{long}");
        }
        for short in ['c', 'b', 'o'] {
            assert!(v.short.contains(&short), "-{short}");
        }
        // Flags without values must not swallow the next word.
        for flag in ["no-headers", "yes", "noconfirm", "verbose"] {
            assert!(!v.long.contains(flag), "--{flag}");
        }
        assert!(!v.short.contains(&'y') && !v.short.contains(&'v'));
        // Every global option of the command is accounted for one way or the other.
        let cmd = crate::command();
        for arg in cmd.get_arguments().filter(|a| a.is_global_set()) {
            let long = arg.get_long().unwrap_or_default();
            assert_eq!(
                v.long.contains(long),
                arg.get_action().takes_values() && arg.get_long().is_some(),
                "--{long}"
            );
        }
    }

    #[test]
    fn schema_command_is_found_behind_every_form_of_global_options() {
        let kept = |extra: &[&str]| {
            let mut input = vec!["kaf"];
            input.extend_from_slice(extra);
            input.extend_from_slice(&["schema", "ls", "--context", ".a"]);
            let out = rewrite_args(words(&input));
            assert_eq!(
                out,
                words(&input),
                "schema's own --context is kept: {extra:?}"
            );
        };
        kept(&[]);
        kept(&["--cache", "off"]);
        kept(&["--cache=off"]);
        kept(&["-c", "k"]);
        kept(&["-ck"]);
        kept(&["-vc", "NAME"]);
        kept(&["-yc", "NAME"]);
        kept(&["-vvcfoo"]);
        kept(&["-vvc", "schema"]);
        kept(&["--cluster", "x", "--cache", "on", "-v"]);
        kept(&["--output", "json", "-b", "a:9092", "--via", "k8s://x/y"]);
        // kubectl-spelled options before it are still translated.
        assert_eq!(
            rewrite_args(words(&[
                "kaf",
                "--cache",
                "off",
                "--namespace",
                "kafka",
                "schema",
                "ls",
                "--context",
                ".a"
            ])),
            words(&[
                "kaf",
                "--cache",
                "off",
                "--kube-namespace",
                "kafka",
                "schema",
                "ls",
                "--context",
                ".a"
            ])
        );
        // The `schemas` command behaves the same.
        assert_eq!(
            rewrite_args(words(&["kaf", "-vc", "NAME", "schemas", "--context=.a"])),
            words(&["kaf", "-vc", "NAME", "schemas", "--context=.a"])
        );
    }

    #[test]
    fn values_named_schema_are_not_the_subcommand() {
        // The value of a value-taking option, in any spelling, then a real command.
        for prefix in [
            &["--cache", "schema"][..],
            &["-c", "schema"],
            &["-cschema"],
            &["-vcschema"],
            &["-vc", "schema"],
            &["-yc", "schemas"],
            &["--cluster=schema"],
            &["--context", "schema"],
            &["--namespace", "schemas"],
        ] {
            let mut input = vec!["kaf"];
            input.extend_from_slice(prefix);
            input.extend_from_slice(&["topics", "--context", "prod"]);
            let out = rewrite_args(words(&input));
            assert_eq!(
                out.last().and_then(|s| s.to_str()),
                Some("prod"),
                "{prefix:?}: {out:?}"
            );
            assert_eq!(
                out[out.len() - 2].to_str(),
                Some("--kube-context"),
                "{prefix:?}: {out:?}"
            );
        }
        // The end marker stops all rewriting, also after bundled flags.
        assert_eq!(
            rewrite_args(words(&[
                "kaf",
                "-vc",
                "NAME",
                "consume",
                "t",
                "--",
                "--context",
                "x"
            ])),
            words(&["kaf", "-vc", "NAME", "consume", "t", "--", "--context", "x"])
        );
        // `--` as the value of an option is a value, not the end marker.
        assert_eq!(
            rewrite_args(words(&["kaf", "-c", "--", "topics", "--context", "p"])),
            words(&["kaf", "-c", "--", "topics", "--kube-context", "p"])
        );
    }

    #[test]
    fn a_topic_or_cluster_named_schema_is_not_the_schema_command() {
        let args = |v: &[&str]| -> Vec<OsString> { v.iter().map(OsString::from).collect() };
        // `schema` as an argument of another command: kubectl spellings still apply.
        assert_eq!(
            rewrite_args(args(&[
                "kaf",
                "consume",
                "schema",
                "--context",
                "prod",
                "--namespace=kafka"
            ])),
            args(&[
                "kaf",
                "consume",
                "schema",
                "--kube-context",
                "prod",
                "--kube-namespace=kafka"
            ])
        );
        assert_eq!(
            rewrite_args(args(&[
                "kaf",
                "topic",
                "describe",
                "schemas",
                "--namespace",
                "kafka"
            ])),
            args(&[
                "kaf",
                "topic",
                "describe",
                "schemas",
                "--kube-namespace",
                "kafka"
            ])
        );
        // The value of a global option is not the subcommand.
        assert_eq!(
            rewrite_args(args(&[
                "kaf",
                "-c",
                "schema",
                "topics",
                "--context",
                "prod"
            ])),
            args(&["kaf", "-c", "schema", "topics", "--kube-context", "prod"])
        );
        // kubectl-spelled options before the schema command are translated; the
        // schema command's own options are not.
        assert_eq!(
            rewrite_args(args(&[
                "kaf",
                "--namespace",
                "kafka",
                "schema",
                "ls",
                "--context",
                ".a"
            ])),
            args(&[
                "kaf",
                "--kube-namespace",
                "kafka",
                "schema",
                "ls",
                "--context",
                ".a"
            ])
        );
    }

    use super::*;

    #[test]
    fn recognizes_the_plugin_name() {
        for yes in [
            "kubectl-kaf",
            "/home/me/.krew/bin/kubectl-kaf",
            "kubectl-kaf.exe",
            "C:\\krew\\bin\\kubectl-kaf.exe",
        ] {
            // Windows-style paths only split on the host's separator.
            if yes.contains('\\') && !cfg!(windows) {
                continue;
            }
            assert!(is_plugin_name(OsStr::new(yes)), "{yes}");
        }
        for no in ["kaf", "kubectl", "kubectl-kafka", "/usr/bin/kaf"] {
            assert!(!is_plugin_name(OsStr::new(no)), "{no}");
        }
    }

    fn discovered(ns: &str, name: &str) -> DiscoveredCluster {
        DiscoveredCluster {
            namespace: ns.into(),
            name: name.into(),
            source: kaf_k8s::Source::Strimzi,
            ready: Some(true),
            listeners: vec![],
            schema_registry: None,
            schema_registry_ca: None,
            users: vec![],
        }
    }

    #[test]
    fn picks_the_single_cluster_or_explains() {
        let place = "context dev, namespace kafka";
        let one = [discovered("kafka", "a")];
        assert_eq!(choose(&one, None, place).unwrap().name, "a");
        assert_eq!(choose(&one, Some("kafka/a"), place).unwrap().name, "a");
        assert_eq!(choose(&one, Some("k8s/kafka/a"), place).unwrap().name, "a");
        let err = choose(&one, Some("zzz"), place).unwrap_err().to_string();
        assert!(err.contains("discovered here: kafka/a"), "{err}");

        let none: [DiscoveredCluster; 0] = [];
        let err = choose(&none, None, place).unwrap_err().to_string();
        assert!(
            err.contains("no Kafka clusters found in context dev"),
            "{err}"
        );
        assert!(err.contains("kubectl kaf k8s ls -A"), "{err}");

        let two = [discovered("kafka", "a"), discovered("kafka", "b")];
        let err = choose(&two, None, place).unwrap_err().to_string();
        assert!(
            err.contains("kafka/a, kafka/b") && err.contains("-c NAMESPACE/NAME"),
            "{err}"
        );
        assert_eq!(choose(&two, Some("b"), place).unwrap().name, "b");
    }

    #[test]
    fn maps_kubectl_flag_spellings() {
        let args = [
            "kubectl-kaf",
            "--context",
            "prod",
            "--namespace=kafka",
            "topics",
            "-n",
            "5",
        ];
        let out: Vec<String> = rewrite_args(args.map(OsString::from))
            .into_iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect();
        assert_eq!(
            out,
            [
                "kubectl-kaf",
                "--kube-context",
                "prod",
                "--kube-namespace=kafka",
                "topics",
                "-n",
                "5"
            ]
        );
    }
}
