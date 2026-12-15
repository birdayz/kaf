//! Adding a cluster entry to the config: validate, detect a Schema Registry,
//! store secrets, upsert, select, save (RFC 0011 "TUI and desktop" step 1),
//! and the connectivity check after it. Front ends render the reports.

use std::future::Future;
use std::time::{Duration, Instant};

use crate::client::Client;
use crate::config::{Cluster, Config, ConfigError, ConfigPath};
use crate::profile::{Profile, ProfileError};
use crate::sr_probe::{self, Detected, ProbeOptions};

use super::{Imported, OnboardingError, SecretStore, Stored, check_placeholders, store_secrets};

/// How long the post-add connectivity check may take.
pub const CHECK_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Clone, Default)]
pub struct AddOptions {
    /// Replace an existing entry with the same name.
    pub force: bool,
    /// Make the entry the current cluster. The first entry always becomes current.
    pub select: bool,
    pub secret_store: SecretStore,
    /// Look for a Schema Registry next to the brokers when the entry has
    /// none; `None` skips the probe.
    pub probe: Option<ProbeOptions>,
}

/// What [`add`] did, in order. On failure, as far as it got.
#[derive(Debug, Default)]
pub struct AddReport {
    /// The builder's warnings, passed through once the entry is valid.
    pub warnings: Vec<String>,
    /// The registry the probe found; its URL is in the entry.
    pub detected: Option<Detected>,
    pub stored: Option<Stored>,
    pub saved: Option<Saved>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Saved {
    /// An entry with the same name was replaced.
    pub replaced: bool,
    /// The entry is the current cluster.
    pub current: bool,
}

#[derive(Debug)]
pub struct Added {
    /// The entry as saved: secrets the keychain took are references now.
    pub cluster: Cluster,
    pub report: AddReport,
}

#[derive(Debug, thiserror::Error)]
pub enum AddError {
    #[error("cluster {0:?} already exists")]
    Exists(String),
    #[error(transparent)]
    Onboarding(#[from] OnboardingError),
    #[error(transparent)]
    Invalid(#[from] ProfileError),
    #[error(transparent)]
    Config(#[from] ConfigError),
    #[error("nothing imported")]
    NothingImported,
}

#[derive(Debug)]
pub struct AddFailure {
    /// What happened before the error.
    pub report: AddReport,
    pub error: AddError,
}

/// Validates `cluster`, completes it and saves it to `config` at `at`.
/// `warnings` come from the builder (e.g. [`super::msk_port_hint`]) and
/// are reported only when the entry is valid. `config` changes only when
/// the save succeeds.
pub async fn add(
    config: &mut Config,
    at: &ConfigPath,
    mut cluster: Cluster,
    warnings: Vec<String>,
    opts: &AddOptions,
) -> Result<Added, Box<AddFailure>> {
    let mut report = AddReport::default();
    let fail = |report, error: AddError| Box::new(AddFailure { report, error });
    let name = cluster.name.clone();
    if config.cluster(&name).is_some() && !opts.force {
        return Err(fail(report, AddError::Exists(name)));
    }
    if let Err(e) = validate(&cluster) {
        return Err(fail(report, e));
    }
    report.warnings = warnings;
    report.detected = detect_registry(&mut cluster, opts.probe.as_ref()).await;
    match store_secrets(&mut cluster, opts.secret_store) {
        Ok(s) => report.stored = Some(s),
        Err(e) => return Err(fail(report, e.into())),
    }
    let mut next = config.clone();
    let saved = match apply(&mut next, &cluster, opts.select) {
        Ok(saved) => saved,
        Err(e) => return Err(fail(report, e.into())),
    };
    if let Err(e) = next.save(at) {
        return Err(fail(report, e.into()));
    }
    *config = next;
    report.saved = Some(saved);
    Ok(Added { cluster, report })
}

fn apply(config: &mut Config, cluster: &Cluster, select: bool) -> Result<Saved, ConfigError> {
    let replaced = config.upsert_cluster(cluster.clone());
    if select || config.current_cluster.is_empty() {
        config.use_cluster(&cluster.name)?;
    }
    Ok(Saved {
        replaced,
        current: config.current_cluster == cluster.name,
    })
}

/// Why [`import`] left an entry out.
#[derive(Debug)]
pub enum Skip {
    /// An entry with that name exists and didn't come from the same source.
    Exists,
    Invalid(AddError),
}

#[derive(Debug)]
pub struct ImportEntry {
    pub name: String,
    pub skipped: Option<Skip>,
    /// Warnings, detected registry and stored secrets; `saved` stays unset.
    pub report: AddReport,
    /// How the entry went into the config. The file is written once, after
    /// the last entry; on failure nothing is.
    pub applied: Option<Saved>,
}

#[derive(Debug, Default)]
pub struct ImportReport {
    /// One per imported entry, in order; on failure, up to the failing one.
    pub entries: Vec<ImportEntry>,
    /// The entries put into the config, for the connectivity check; saved
    /// only when [`import`] returns `Ok`.
    pub added: Vec<Cluster>,
}

#[derive(Debug)]
pub struct ImportFailure {
    pub report: ImportReport,
    pub error: AddError,
}

/// Adds several imported entries and saves once. Imports are idempotent: an
/// entry of the same name is replaced when `same_source` says it came from
/// the same import (audit S7); others are skipped unless `opts.force`.
/// Invalid entries are skipped. `config` changes only when the save succeeds.
pub async fn import(
    config: &mut Config,
    at: &ConfigPath,
    imported: Vec<Imported>,
    same_source: impl Fn(&Cluster) -> bool,
    opts: &AddOptions,
) -> Result<ImportReport, Box<ImportFailure>> {
    let mut next = config.clone();
    let mut report = ImportReport::default();
    let fail = |report, error: AddError| Box::new(ImportFailure { report, error });
    for Imported {
        mut cluster,
        warnings,
    } in imported
    {
        let mut entry = ImportEntry {
            name: cluster.name.clone(),
            skipped: None,
            report: AddReport::default(),
            applied: None,
        };
        if let Some(existing) = next.cluster(&entry.name)
            && !same_source(existing)
            && !opts.force
        {
            entry.skipped = Some(Skip::Exists);
            report.entries.push(entry);
            continue;
        }
        if let Err(e) = validate(&cluster) {
            entry.skipped = Some(Skip::Invalid(e));
            report.entries.push(entry);
            continue;
        }
        entry.report.warnings = warnings;
        entry.report.detected = detect_registry(&mut cluster, opts.probe.as_ref()).await;
        match store_secrets(&mut cluster, opts.secret_store) {
            Ok(s) => entry.report.stored = Some(s),
            Err(e) => {
                report.entries.push(entry);
                return Err(fail(report, e.into()));
            }
        }
        match apply(&mut next, &cluster, opts.select) {
            Ok(applied) => entry.applied = Some(applied),
            Err(e) => {
                report.entries.push(entry);
                return Err(fail(report, e.into()));
            }
        }
        report.entries.push(entry);
        report.added.push(cluster);
    }
    if report.added.is_empty() {
        return Err(fail(report, AddError::NothingImported));
    }
    if let Err(e) = next.save(at) {
        return Err(fail(report, e.into()));
    }
    *config = next;
    Ok(report)
}

/// The checks `add` runs before changing anything: no template placeholders
/// left, and the entry builds a valid connection.
pub fn validate(cluster: &Cluster) -> Result<(), AddError> {
    check_placeholders(cluster, "")?;
    Profile {
        name: Some(cluster.name.clone()),
        cluster: cluster.clone(),
    }
    .validate()?;
    Ok(())
}

/// Probes for a Schema Registry when the entry has none (RFC 0005) and writes
/// what it finds into the entry. Never fails.
pub async fn detect_registry(
    cluster: &mut Cluster,
    probe: Option<&ProbeOptions>,
) -> Option<Detected> {
    let opts = probe?;
    if sr_probe::skip_reason(cluster).is_some() {
        return None;
    }
    let found = sr_probe::detect(cluster, opts).await?;
    found.apply(cluster);
    Some(found)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Connected {
    pub brokers: usize,
    pub topics: usize,
}

#[derive(Debug)]
pub enum CheckError<E> {
    /// The front end's connect failed (its error keeps its context).
    Connect(E),
    /// Connected, but reading metadata failed.
    Kafka(crate::client::Error),
    TimedOut(Duration),
}

impl<E: std::fmt::Display> std::fmt::Display for CheckError<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Connect(e) => e.fmt(f),
            Self::Kafka(e) => e.fmt(f),
            Self::TimedOut(d) => write!(f, "timed out after {}s", d.as_secs()),
        }
    }
}

#[derive(Debug)]
pub struct Checked<E> {
    pub elapsed: Duration,
    pub result: Result<Connected, CheckError<E>>,
}

/// Connects with `connect` (which owns routing, e.g. the cluster's `via`
/// tunnel) and reads brokers and topics within `timeout`. A failure is a
/// result, not an error: the entry stays saved.
pub async fn check<E, F, Fut>(cluster: &Cluster, timeout: Duration, connect: F) -> Checked<E>
where
    F: FnOnce(Profile) -> Fut,
    Fut: Future<Output = Result<Client, E>>,
{
    let start = Instant::now();
    let result = tokio::time::timeout(timeout, async {
        let profile = Profile {
            name: Some(cluster.name.clone()),
            cluster: cluster.clone(),
        };
        let client = connect(profile).await.map_err(CheckError::Connect)?;
        let info = client.describe_cluster().await.map_err(CheckError::Kafka)?;
        let topics = client.list_topics(false).await.map_err(CheckError::Kafka)?;
        Ok(Connected {
            brokers: info.brokers.len(),
            topics: topics.len(),
        })
    })
    .await
    .unwrap_or(Err(CheckError::TimedOut(timeout)));
    Checked {
        elapsed: start.elapsed(),
        result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Sasl;

    fn entry(name: &str) -> Cluster {
        Cluster {
            name: name.into(),
            brokers: vec!["127.0.0.1:1".into()],
            ..Default::default()
        }
    }

    fn sandbox() -> (tempfile::TempDir, ConfigPath) {
        let dir = tempfile::tempdir().unwrap();
        let at = ConfigPath {
            path: dir.path().join("config"),
            explicit: true,
        };
        (dir, at)
    }

    fn opts() -> AddOptions {
        AddOptions {
            secret_store: SecretStore::Inline,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn first_entry_becomes_current_later_ones_on_request() {
        let (_dir, at) = sandbox();
        let mut config = Config::default();
        let a = add(&mut config, &at, entry("a"), vec!["w".into()], &opts())
            .await
            .unwrap();
        assert_eq!(a.report.warnings, ["w"]);
        assert_eq!(a.report.stored, Some(Stored::Nothing));
        assert!(a.report.detected.is_none());
        assert_eq!(
            a.report.saved,
            Some(Saved {
                replaced: false,
                current: true
            })
        );
        let b = add(&mut config, &at, entry("b"), vec![], &opts())
            .await
            .unwrap();
        assert_eq!(
            b.report.saved,
            Some(Saved {
                replaced: false,
                current: false
            })
        );
        let select = AddOptions {
            select: true,
            force: true,
            ..opts()
        };
        let b = add(&mut config, &at, entry("b"), vec![], &select)
            .await
            .unwrap();
        assert_eq!(
            b.report.saved,
            Some(Saved {
                replaced: true,
                current: true
            })
        );
        let saved = Config::load(&at).unwrap();
        assert_eq!(saved.current_cluster, "b");
        assert_eq!(saved.clusters.len(), 2);
    }

    #[tokio::test]
    async fn existing_or_invalid_entries_change_nothing() {
        let (_dir, at) = sandbox();
        let mut config = Config::default();
        add(&mut config, &at, entry("a"), vec![], &opts())
            .await
            .unwrap();
        let before = std::fs::read_to_string(&at.path).unwrap();
        let f = add(&mut config, &at, entry("a"), vec!["w".into()], &opts())
            .await
            .unwrap_err();
        assert!(
            matches!(&f.error, AddError::Exists(n) if n == "a"),
            "{:?}",
            f.error
        );
        assert!(f.report.warnings.is_empty());
        let mut bad = entry("bad");
        bad.sasl = Some(Sasl {
            mechanism: "FOO".into(),
            ..Default::default()
        });
        let f = add(&mut config, &at, bad, vec!["w".into()], &opts())
            .await
            .unwrap_err();
        assert!(matches!(f.error, AddError::Invalid(_)), "{:?}", f.error);
        assert!(f.report.warnings.is_empty() && f.report.saved.is_none());
        let mut placeholder = entry("p");
        placeholder.brokers = vec!["{{ BOOTSTRAP }}:9092".into()];
        let f = add(&mut config, &at, placeholder, vec![], &opts())
            .await
            .unwrap_err();
        assert!(matches!(f.error, AddError::Onboarding(_)), "{:?}", f.error);
        assert_eq!(std::fs::read_to_string(&at.path).unwrap(), before);
    }

    #[tokio::test]
    async fn failed_save_reports_the_steps_before_it() {
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("config");
        std::fs::create_dir(&target).unwrap();
        let at = ConfigPath {
            path: target,
            explicit: true,
        };
        let mut c = entry("a");
        c.sasl = Some(Sasl {
            mechanism: "PLAIN".into(),
            username: "u".into(),
            password: "p".into(),
            ..Default::default()
        });
        let mut config = Config::default();
        config.add_cluster(entry("old")).unwrap();
        config.use_cluster("old").unwrap();
        let select = AddOptions {
            select: true,
            ..opts()
        };
        let f = add(&mut config, &at, c, vec!["w".into()], &select)
            .await
            .unwrap_err();
        assert!(matches!(f.error, AddError::Config(_)), "{:?}", f.error);
        assert_eq!(f.report.warnings, ["w"]);
        assert_eq!(f.report.stored, Some(Stored::Inline));
        assert!(f.report.saved.is_none());
        assert_eq!(config.current_cluster, "old");
        assert!(config.cluster("a").is_none());
        let f = import(
            &mut config,
            &at,
            vec![Imported {
                cluster: entry("i"),
                warnings: vec![],
            }],
            |_| true,
            &opts(),
        )
        .await
        .unwrap_err();
        assert!(matches!(f.error, AddError::Config(_)), "{:?}", f.error);
        assert!(f.report.entries[0].applied.is_some());
        assert!(config.cluster("i").is_none());
    }

    fn imported(name: &str, provider: &str) -> Imported {
        let mut cluster = entry(name);
        cluster.provider = Some(provider.into());
        Imported {
            cluster,
            warnings: vec![format!("w-{name}")],
        }
    }

    #[tokio::test]
    async fn import_skips_foreign_and_invalid_entries_and_saves_once() {
        let (_dir, at) = sandbox();
        let mut config = Config::default();
        add(&mut config, &at, entry("foreign"), vec![], &opts())
            .await
            .unwrap();
        let bad = || {
            let mut bad = imported("bad", "redpanda");
            bad.cluster.sasl = Some(Sasl {
                mechanism: "FOO".into(),
                ..Default::default()
            });
            bad
        };
        let batch = || {
            vec![
                imported("good", "redpanda"),
                bad(),
                imported("foreign", "redpanda"),
            ]
        };
        let same = |c: &Cluster| c.provider.as_deref() == Some("redpanda");
        let r = import(&mut config, &at, batch(), same, &opts())
            .await
            .unwrap();
        let names: Vec<_> = r.added.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["good"]);
        let e = &r.entries;
        assert_eq!(e[0].report.warnings, ["w-good"]);
        assert_eq!(
            e[0].applied,
            Some(Saved {
                replaced: false,
                current: false
            })
        );
        assert!(matches!(
            e[1].skipped,
            Some(Skip::Invalid(AddError::Invalid(_)))
        ));
        assert!(e[1].report.warnings.is_empty());
        assert!(matches!(e[2].skipped, Some(Skip::Exists)));
        let r = import(&mut config, &at, batch(), same, &opts())
            .await
            .unwrap();
        assert!(r.entries[0].applied.unwrap().replaced);
        assert_eq!(Config::load(&at).unwrap().clusters.len(), 2);
        let f = import(&mut config, &at, vec![bad()], same, &opts())
            .await
            .unwrap_err();
        assert!(matches!(f.error, AddError::NothingImported));
    }

    #[tokio::test]
    async fn check_reports_connect_failures_and_timeouts() {
        let c = entry("a");
        let failed: Checked<&str> = check(&c, CHECK_TIMEOUT, |p| async move {
            assert_eq!(p.name.as_deref(), Some("a"));
            Err("refused")
        })
        .await;
        assert!(matches!(failed.result, Err(CheckError::Connect("refused"))));
        let hung: Checked<&str> = check(&c, Duration::ZERO, |_| std::future::pending()).await;
        let e = hung.result.unwrap_err();
        assert!(matches!(e, CheckError::TimedOut(_)));
        assert_eq!(e.to_string(), "timed out after 0s");
    }
}
