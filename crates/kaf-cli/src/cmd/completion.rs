//! Shell completion (RFC 0002, audit X4).
//!
//! `kaf completion SHELL` prints a small registration script; on every TAB
//! the shell runs `COMPLETE=SHELL kaf -- kaf ...` and clap_complete's dynamic
//! engine answers with subcommands, flags and values, including the names of
//! clusters, topics and consumer groups.
//!
//! kaf 0.2 contacted the cluster on every TAB with no timeout and exited with
//! an error message into the user's prompt when it failed (audit X4). Here:
//!
//! - cluster names come from the config file, never from the network;
//! - topic and group names are fetched with a hard deadline ([`TIMEOUT`]);
//! - any failure (no cluster, auth, timeout, unreadable config) yields no
//!   candidates and prints nothing;
//! - results are cached for [`TTL_OK`] and failures for [`TTL_FAIL`], so a
//!   second TAB, or TAB on a dead cluster, is instant.

use std::collections::hash_map::DefaultHasher;
use std::ffi::{OsStr, OsString};
use std::hash::{Hash, Hasher};
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail};
use clap_complete::CompleteEnv;
use clap_complete::engine::CompletionCandidate;
use clap_complete::env::Shells;
use kaf_core::config::{Config, ConfigError, ConfigPath};
use kaf_core::profile::Overrides;

use crate::Ctx;
use crate::output::{ColorChoice, Out};

/// Hard deadline for everything a completion does on the network.
const TIMEOUT: Duration = Duration::from_millis(1500);
const TTL_OK: Duration = Duration::from_secs(30);
const TTL_FAIL: Duration = Duration::from_secs(10);

/// Answers a completion request (`COMPLETE=SHELL kaf -- ...`) and exits;
/// returns immediately when kaf was started normally.
pub fn handle_env(factory: fn() -> clap::Command) {
    CompleteEnv::with_factory(factory)
        .completer("kaf")
        .complete();
}

/// The registration script of `shell` (`kaf completion SHELL`).
pub fn registration(shell: &str) -> anyhow::Result<Vec<u8>> {
    let shells = Shells::builtins();
    let Some(completer) = shells.completer(shell) else {
        bail!("unknown shell {shell:?}; use bash, zsh, fish, powershell or elvish");
    };
    let mut buf = Vec::new();
    completer
        .write_registration("COMPLETE", "kaf", "kaf", "kaf", &mut buf)
        .context("cannot write the completion script")?;
    Ok(buf)
}

// ---------------------------------------------------------------------------
// Completers (attached to arguments in help.rs)
// ---------------------------------------------------------------------------

/// Cluster names of the config file, with their brokers as description.
pub fn clusters(current: &OsStr) -> Vec<CompletionCandidate> {
    let scan = Scan::from_process();
    let Some(config) = scan.config() else {
        return Vec::new();
    };
    let current = current.to_string_lossy();
    config
        .clusters
        .iter()
        .filter(|c| c.name.starts_with(current.as_ref()))
        .map(|c| CompletionCandidate::new(&c.name).help(Some(c.brokers.join(",").into())))
        .collect()
}

pub fn topics(current: &OsStr) -> Vec<CompletionCandidate> {
    names(Kind::Topics, current)
}

pub fn groups(current: &OsStr) -> Vec<CompletionCandidate> {
    names(Kind::Groups, current)
}

#[derive(Clone, Copy)]
enum Kind {
    Topics,
    Groups,
}

impl Kind {
    fn as_str(self) -> &'static str {
        match self {
            Kind::Topics => "topics",
            Kind::Groups => "groups",
        }
    }
}

fn names(kind: Kind, current: &OsStr) -> Vec<CompletionCandidate> {
    let current = current.to_string_lossy();
    let scan = Scan::from_process();
    let all = cached(&scan, kind).unwrap_or_default();
    all.into_iter()
        .filter(|n| n.starts_with(current.as_ref()))
        .map(CompletionCandidate::new)
        .collect()
}

/// The names from the cache, or from the cluster (and then cached).
fn cached(scan: &Scan, kind: Kind) -> Option<Vec<String>> {
    let file = cache_file(scan, kind);
    if let Some(entry) = file.as_deref().and_then(read_cache) {
        return entry;
    }
    let fetched = fetch(scan, kind).ok();
    if let Some(f) = &file {
        write_cache(f, fetched.as_deref());
    }
    fetched
}

fn fetch(scan: &Scan, kind: Kind) -> anyhow::Result<Vec<String>> {
    let config = scan.config().context("no config")?;
    let ctx = Ctx {
        config_path: scan.config_path()?,
        config,
        overrides: scan.overrides(),
        out: Out::new(None, true, ColorChoice::Never),
        yes: true,
        cache_mode: kaf_core::cache::CacheMode::Off,
        kube_context: None,
        kube_namespace: None,
        routes: Default::default(),
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let result = rt.block_on(async {
        tokio::time::timeout(TIMEOUT, async {
            let client = ctx.connect().await?;
            let mut names: Vec<String> = match kind {
                Kind::Topics => client
                    .list_topics(false)
                    .await?
                    .into_iter()
                    .map(|t| t.name)
                    .collect(),
                Kind::Groups => client
                    .list_groups()
                    .await?
                    .groups
                    .into_iter()
                    .map(|g| g.name)
                    .collect(),
            };
            names.sort();
            names.dedup();
            anyhow::Ok(names)
        })
        .await
    });
    // A connection attempt may still be running; do not wait for it.
    rt.shutdown_background();
    result.context("timed out")?
}

// ---------------------------------------------------------------------------
// Cache: `<unix seconds> ok|fail` on the first line, one name per line after.
// ---------------------------------------------------------------------------

fn cache_file(scan: &Scan, kind: Kind) -> Option<PathBuf> {
    let path = scan.config_path().ok()?.path;
    // Without -c/KAF_CLUSTER the cluster queried is the config's current one,
    // so `config use-cluster` must not serve the previous cluster's names
    // (or its failure entry) from the cache.
    let current = match scan.cluster {
        Some(_) => None,
        None => scan.config().map(|c| c.current_cluster),
    };
    let key = cache_key(scan, &path, current.as_deref());
    let dir = dirs::cache_dir()?.join("kaf").join("complete");
    Some(dir.join(format!("{key:016x}-{}", kind.as_str())))
}

/// Hash of everything that decides which cluster is asked. `current` is the
/// config's current cluster, only relevant when no cluster was given.
fn cache_key(scan: &Scan, config_path: &std::path::Path, current: Option<&str>) -> u64 {
    let mut h = DefaultHasher::new();
    config_path.hash(&mut h);
    scan.cluster.hash(&mut h);
    scan.brokers.hash(&mut h);
    scan.via.hash(&mut h);
    current.hash(&mut h);
    h.finish()
}

/// `Some(entry)` when there is a fresh cache entry (`None` inside: the last
/// attempt failed), `None` when the cluster must be asked.
fn read_cache(path: &std::path::Path) -> Option<Option<Vec<String>>> {
    parse_cache(&std::fs::read_to_string(path).ok()?, now())
}

fn parse_cache(text: &str, now: u64) -> Option<Option<Vec<String>>> {
    let mut lines = text.lines();
    let mut head = lines.next()?.split(' ');
    let at: u64 = head.next()?.parse().ok()?;
    let ok = head.next()? == "ok";
    let ttl = if ok { TTL_OK } else { TTL_FAIL };
    if now.saturating_sub(at) >= ttl.as_secs() {
        return None;
    }
    Some(ok.then(|| lines.map(str::to_owned).collect()))
}

fn write_cache(path: &std::path::Path, names: Option<&[String]>) {
    let mut text = match names {
        Some(_) => format!("{} ok\n", now()),
        None => format!("{} fail\n", now()),
    };
    for n in names.unwrap_or_default() {
        text.push_str(n);
        text.push('\n');
    }
    if let Some(dir) = path.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    // Topic names can be sensitive: owner only, like the config.
    #[cfg(unix)]
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let file = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(path);
        if let Ok(mut f) = file {
            let _ = f.write_all(text.as_bytes());
        }
    }
    #[cfg(not(unix))]
    let _ = std::fs::write(path, text);
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

// ---------------------------------------------------------------------------
// The global flags already typed on the command line.
// ---------------------------------------------------------------------------

/// Global flags found in the words being completed, falling back to the
/// environment variables clap would read.
#[derive(Debug, Default, PartialEq)]
struct Scan {
    config: Option<PathBuf>,
    cluster: Option<String>,
    brokers: Option<Vec<String>>,
    via: Option<String>,
}

impl Scan {
    /// The words after `--` in `COMPLETE=SHELL kaf -- kaf topic describe ...`.
    fn from_process() -> Self {
        let words: Vec<OsString> = std::env::args_os()
            .skip_while(|a| a != "--")
            .skip(1)
            .collect();
        Self::from_words(&words, |k| std::env::var(k).ok())
    }

    fn from_words(words: &[OsString], env: impl Fn(&str) -> Option<String>) -> Self {
        let mut scan = Scan::default();
        let words: Vec<String> = words
            .iter()
            .map(|w| w.to_string_lossy().into_owned())
            .collect();
        let mut i = 0;
        while i < words.len() {
            let w = &words[i];
            let (flag, inline) = match w.split_once('=') {
                Some((f, v)) if f.starts_with("--") => (f, Some(v.to_owned())),
                _ => (w.as_str(), None),
            };
            let target = match flag {
                "-c" | "--cluster" => Some(0),
                "-b" | "--brokers" => Some(1),
                "--config" => Some(2),
                "--via" => Some(3),
                _ => None,
            };
            if let Some(t) = target {
                let value = match inline {
                    Some(v) => Some(v),
                    None => {
                        i += 1;
                        words.get(i).cloned()
                    }
                };
                if let Some(v) = value {
                    match t {
                        0 => scan.cluster = Some(v),
                        1 => scan.brokers = Some(v.split(',').map(str::to_owned).collect()),
                        2 => scan.config = Some(v.into()),
                        _ => scan.via = Some(v),
                    }
                }
            }
            i += 1;
        }
        scan.config = scan.config.or_else(|| env("KAF_CONFIG").map(Into::into));
        scan.cluster = scan.cluster.or_else(|| env("KAF_CLUSTER"));
        scan.brokers = scan
            .brokers
            .or_else(|| env("KAF_BROKERS").map(|b| b.split(',').map(str::to_owned).collect()));
        scan.via = scan.via.or_else(|| env("KAF_VIA"));
        scan
    }

    fn config_path(&self) -> anyhow::Result<ConfigPath> {
        Ok(ConfigPath::resolve(self.config.clone())?)
    }

    /// The config; empty when there is none yet (zero-config start).
    fn config(&self) -> Option<Config> {
        let path = self.config_path().ok()?;
        match Config::load(&path) {
            Ok(c) => Some(c),
            Err(ConfigError::NotFound { .. }) => Some(Config::default()),
            Err(_) => None,
        }
    }

    fn overrides(&self) -> Overrides {
        Overrides {
            cluster: self.cluster.clone(),
            brokers: self.brokers.clone(),
            via: self.via.clone(),
            schema_registry: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(s: &str) -> Vec<OsString> {
        s.split_whitespace().map(OsString::from).collect()
    }

    #[test]
    fn cache_key_follows_the_current_cluster() {
        let path = std::path::Path::new("/tmp/kaf-config");
        let scan = Scan::from_words(&words("kaf topics"), |_| None);
        // `config use-cluster` changes the key, so TAB never shows the old
        // cluster's names (audit X4 cache must not cross clusters).
        assert_ne!(
            cache_key(&scan, path, Some("dev")),
            cache_key(&scan, path, Some("prod"))
        );
        assert_eq!(
            cache_key(&scan, path, Some("dev")),
            cache_key(&scan, path, Some("dev"))
        );
        // An explicit -c decides the cluster; current is not part of the key.
        let flagged = Scan::from_words(&words("kaf -c prod topics"), |_| None);
        assert_eq!(
            cache_key(&flagged, path, None),
            cache_key(&flagged, path, None)
        );
        assert_ne!(
            cache_key(&flagged, path, None),
            cache_key(&scan, path, None)
        );
    }

    #[test]
    fn scan_reads_global_flags() {
        let s = Scan::from_words(
            &words("kaf -c prod --brokers=a:9092,b:9092 --config /tmp/c topic describe "),
            |_| None,
        );
        assert_eq!(s.cluster.as_deref(), Some("prod"));
        assert_eq!(s.brokers, Some(vec!["a:9092".into(), "b:9092".into()]));
        assert_eq!(s.config, Some("/tmp/c".into()));
        assert_eq!(s.via, None);
    }

    #[test]
    fn scan_falls_back_to_the_environment() {
        let s = Scan::from_words(&words("kaf topics"), |k| {
            (k == "KAF_CLUSTER").then(|| "dev".to_owned())
        });
        assert_eq!(s.cluster.as_deref(), Some("dev"));
        let s = Scan::from_words(&words("kaf --cluster flag topics"), |_| Some("env".into()));
        assert_eq!(s.cluster.as_deref(), Some("flag"));
    }

    #[test]
    fn scan_survives_a_dangling_flag() {
        let s = Scan::from_words(&words("kaf -c"), |_| None);
        assert_eq!(s.cluster, None);
    }

    #[test]
    fn cache_entries_expire() {
        assert_eq!(
            parse_cache("100 ok\na\nb\n", 110),
            Some(Some(vec!["a".into(), "b".into()]))
        );
        assert_eq!(parse_cache("100 ok\na\n", 100 + TTL_OK.as_secs()), None);
        assert_eq!(parse_cache("100 fail\n", 105), Some(None));
        assert_eq!(parse_cache("100 fail\n", 100 + TTL_FAIL.as_secs()), None);
        assert_eq!(parse_cache("garbage", 0), None);
        assert_eq!(parse_cache("", 0), None);
    }

    #[test]
    fn registration_for_every_shell() {
        for shell in ["bash", "zsh", "fish", "powershell", "elvish"] {
            let script = registration(shell).expect(shell);
            let text = String::from_utf8(script).expect("utf8");
            assert!(text.contains("COMPLETE"), "{shell}: {text}");
        }
        assert!(registration("tcsh").is_err());
    }

    #[test]
    fn unreachable_cluster_yields_nothing_quickly() {
        let scan = Scan {
            brokers: Some(vec!["127.0.0.1:1".into()]),
            config: Some("/nonexistent/kaf-test-config".into()),
            ..Scan::default()
        };
        // Explicit missing config: no completion, no panic.
        assert!(fetch(&scan, Kind::Topics).is_err());
        let dir = tempfile::tempdir().expect("tempdir");
        let empty = dir.path().join("config");
        std::fs::write(&empty, "clusters: []\n").expect("write");
        let scan = Scan {
            brokers: Some(vec!["127.0.0.1:1".into()]),
            config: Some(empty),
            ..Scan::default()
        };
        let start = std::time::Instant::now();
        assert!(fetch(&scan, Kind::Groups).is_err());
        assert!(start.elapsed() < TIMEOUT + Duration::from_millis(500));
    }
}
