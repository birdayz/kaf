//! Changing provider instances and the entries imported from them (RFC 0011
//! "CLI"): add, update and remove providers, pick discovered clusters to
//! import, and sync imported entries. Nothing here prints or saves; front
//! ends save the config and report.

use serde::Serialize;

use super::{Change, Discovered, Error, ProviderConfig, Refresh, Registry, Result, find};
use crate::config::{Cluster, ClusterSource, Config};
use crate::secret::{KEYRING_SERVICE, KeyringRef};

/// Adds a provider instance after checking its name and settings.
pub fn add(config: &mut Config, registry: &Registry, cfg: ProviderConfig) -> Result<()> {
    if cfg.name.trim().is_empty() {
        return Err(Error::Unnamed(cfg.type_id));
    }
    if config.provider(&cfg.name).is_some() {
        return Err(Error::Exists(cfg.name));
    }
    registry.open(&cfg)?;
    config.providers.push(cfg);
    Ok(())
}

/// Changes the configured provider `name` with `change` and checks the result.
/// A new name is written to the `source.provider` of its entries; returns
/// how many were rewritten.
pub fn update(
    config: &mut Config,
    registry: &Registry,
    name: &str,
    change: impl FnOnce(&mut ProviderConfig),
) -> Result<usize> {
    let i = position(config, name)?;
    let mut next = config.providers[i].clone();
    change(&mut next);
    if next.name.trim().is_empty() {
        return Err(Error::Unnamed(next.type_id));
    }
    if next.type_id != config.providers[i].type_id {
        return Err(Error::Settings {
            provider: name.to_string(),
            message: "the type of a provider can't change; add a new provider instead".into(),
        });
    }
    if next.name != name && config.provider(&next.name).is_some() {
        return Err(Error::Exists(next.name));
    }
    registry.open(&next)?;
    let mut rewritten = 0;
    if next.name != name {
        for s in config.clusters.iter_mut().filter_map(|c| c.source.as_mut()) {
            if s.provider == name {
                s.provider = next.name.clone();
                rewritten += 1;
            }
        }
    }
    config.providers[i] = next;
    Ok(rewritten)
}

/// What [`remove`] took out of the config.
#[derive(Debug)]
pub struct Removed {
    pub provider: ProviderConfig,
    /// Entries removed with `with_clusters`.
    pub clusters: Vec<Cluster>,
    /// Entries kept, without their `source:` block.
    pub detached: Vec<String>,
}

impl Removed {
    /// Keychain entries kaf stored for the provider (`keyring:kaf/provider/...`).
    pub fn keyring_refs(&self) -> Vec<KeyringRef> {
        self.provider
            .settings
            .values()
            .filter_map(|v| v.as_str().and_then(KeyringRef::from_value))
            .filter(|r| r.service == KEYRING_SERVICE && r.account.starts_with("provider/"))
            .collect()
    }
}

/// Removes the configured provider `name`. Its entries stay and lose their
/// `source:` (RFC 0011 open question 2), or go with it (`with_clusters`).
pub fn remove(config: &mut Config, name: &str, with_clusters: bool) -> Result<Removed> {
    let i = position(config, name)?;
    let provider = config.providers.remove(i);
    let mut removed = Removed {
        provider,
        clusters: Vec::new(),
        detached: Vec::new(),
    };
    let ours = |c: &Cluster| c.source.as_ref().is_some_and(|s| s.provider == name);
    if with_clusters {
        let (gone, kept): (Vec<Cluster>, Vec<Cluster>) = std::mem::take(&mut config.clusters)
            .into_iter()
            .partition(ours);
        config.clusters = kept;
        if gone.iter().any(|c| c.name == config.current_cluster) {
            config.current_cluster.clear();
        }
        removed.clusters = gone;
    } else {
        for c in config.clusters.iter_mut().filter(|c| ours(c)) {
            c.source = None;
            removed.detached.push(c.name.clone());
        }
    }
    Ok(removed)
}

fn position(config: &Config, name: &str) -> Result<usize> {
    config
        .providers
        .iter()
        .position(|p| p.name == name)
        .ok_or_else(|| Error::NotConfigured(name.to_string()))
}

/// The entries imported from provider `name`.
pub fn imported<'a>(config: &'a Config, name: &'a str) -> impl Iterator<Item = &'a Cluster> + 'a {
    config
        .clusters
        .iter()
        .filter(move |c| c.source.as_ref().is_some_and(|s| s.provider == name))
}

/// True if `s` links an entry to the discovered cluster `d`.
pub fn is_source_of(s: &ClusterSource, d: &Discovered) -> bool {
    s.provider == d.provider && s.id == d.id && (s.kind.is_empty() || s.kind == d.kind)
}

/// The first entry name that two of `entries` share: clusters of different
/// kinds at one path get the same default name, and saving both would keep
/// only the last.
pub fn duplicate_name(entries: &[Cluster]) -> Option<&str> {
    entries
        .iter()
        .enumerate()
        .find(|(i, c)| entries[..*i].iter().any(|o| o.name == c.name))
        .map(|(_, c)| c.name.as_str())
}

/// True if `existing` and `new` were imported from the same cluster
/// (provider, ID and kind): importing it again replaces the entry (audit S7).
pub fn same_import(existing: &Cluster, new: &Cluster) -> bool {
    match (&existing.source, &new.source) {
        (Some(a), Some(b)) => {
            a.provider == b.provider
                && a.id == b.id
                && (a.kind.is_empty() || b.kind.is_empty() || a.kind == b.kind)
        }
        _ => false,
    }
}

/// The entry imported from `d`, if any (the `ADDED` column).
pub fn added<'a>(config: &'a Config, d: &Discovered) -> Option<&'a Cluster> {
    config
        .clusters
        .iter()
        .find(|c| c.source.as_ref().is_some_and(|s| is_source_of(s, d)))
}

/// The clusters of `found` that `wanted` names, by path (`kafka/my-cluster`),
/// default entry name (`k8s/kafka/my-cluster`) or a unique last path segment
/// (`my-cluster`); every one with `all`; the only one when nothing is named.
/// `kind` narrows the choice first.
pub fn select<'a>(
    provider: &str,
    found: &'a [Discovered],
    wanted: &[String],
    all: bool,
    kind: Option<&str>,
) -> Result<Vec<&'a Discovered>> {
    let pool: Vec<&Discovered> = found
        .iter()
        .filter(|d| kind.is_none_or(|k| d.kind == k))
        .collect();
    let listing = || {
        if pool.is_empty() {
            "none".to_string()
        } else {
            pool.iter()
                .map(|d| d.path.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        }
    };
    let entry = |m: String| Err(Error::Entry(m));
    if all {
        if !wanted.is_empty() {
            return entry("name clusters or pass --all, not both".into());
        }
        if pool.is_empty() {
            return entry(format!("provider {provider:?} found no clusters"));
        }
        return Ok(pool);
    }
    if wanted.is_empty() {
        return match pool.as_slice() {
            [one] => Ok(vec![*one]),
            [] => entry(format!("provider {provider:?} found no clusters")),
            _ => entry(format!(
                "provider {provider:?} found {} clusters; name one ({}) or pass --all",
                pool.len(),
                listing()
            )),
        };
    }
    let mut picked: Vec<&Discovered> = Vec::new();
    for w in wanted {
        let last = |d: &Discovered| d.path.rsplit('/').next() == Some(w.as_str());
        let exact: Vec<&Discovered> = pool
            .iter()
            .copied()
            .filter(|d| d.path == *w || d.id == *w || d.name == *w)
            .collect();
        let matches = if exact.is_empty() {
            pool.iter().copied().filter(|d| last(d)).collect()
        } else {
            exact
        };
        match matches.as_slice() {
            [] => {
                return entry(format!(
                    "provider {provider:?} has no cluster {w:?}; found: {}",
                    listing()
                ));
            }
            [one] => {
                if !picked.iter().any(|p| std::ptr::eq(*p, *one)) {
                    picked.push(one);
                }
            }
            many => {
                let what: Vec<String> = many
                    .iter()
                    .map(|d| format!("{} ({})", d.path, d.kind))
                    .collect();
                return entry(format!(
                    "{w:?} matches several clusters: {}; name it by path or pass --kind",
                    what.join(", ")
                ));
            }
        }
    }
    Ok(picked)
}

/// What [`sync`] found for one entry.
#[derive(Debug, Serialize)]
#[serde(tag = "result", rename_all = "kebab-case")]
pub enum Outcome {
    Unchanged,
    Changed {
        changes: Vec<Change>,
        #[serde(skip)]
        cluster: Box<Cluster>,
    },
    /// The cluster no longer exists in its source; the entry is kept.
    Gone,
    Failed {
        error: String,
    },
}

#[derive(Debug, Serialize)]
pub struct Synced {
    pub name: String,
    pub provider: String,
    #[serde(flatten)]
    pub outcome: Outcome,
}

/// Which entries [`sync`] refreshes.
#[derive(Debug, Clone, Default)]
pub enum SyncScope {
    /// Every entry with a `source:`.
    #[default]
    All,
    /// These entries; each must exist and have a `source:`.
    Clusters(Vec<String>),
    /// The entries imported from this provider.
    Provider(String),
}

/// Refreshes entries from their providers. Changes nothing; [`apply`] puts
/// the changed entries into the config.
pub async fn sync(config: &Config, registry: &Registry, scope: &SyncScope) -> Result<Vec<Synced>> {
    let targets: Vec<&Cluster> = match scope {
        SyncScope::All => config
            .clusters
            .iter()
            .filter(|c| c.source.is_some())
            .collect(),
        SyncScope::Clusters(names) => names
            .iter()
            .map(|n| {
                let c = config
                    .cluster(n)
                    .ok_or_else(|| Error::Entry(format!("cluster {n:?} not found in config")))?;
                if c.source.is_none() {
                    return Err(Error::Entry(format!(
                        "cluster {n:?} has no source: block; only imported clusters can be synced"
                    )));
                }
                Ok(c)
            })
            .collect::<Result<_>>()?,
        SyncScope::Provider(p) => {
            if find(config, p).is_none() {
                return Err(Error::NotConfigured(p.clone()));
            }
            imported(config, p).collect()
        }
    };
    let mut out = Vec::with_capacity(targets.len());
    for c in targets {
        let provider = c
            .source
            .as_ref()
            .map(|s| s.provider.clone())
            .unwrap_or_default();
        let outcome = match refresh(config, registry, &provider, c).await {
            Ok(Refresh::Unchanged) => Outcome::Unchanged,
            Ok(Refresh::Changed { cluster, changes }) => Outcome::Changed { changes, cluster },
            Ok(Refresh::Gone) => Outcome::Gone,
            Err(e) => Outcome::Failed {
                error: e.to_string(),
            },
        };
        out.push(Synced {
            name: c.name.clone(),
            provider,
            outcome,
        });
    }
    Ok(out)
}

async fn refresh(
    config: &Config,
    registry: &Registry,
    provider: &str,
    c: &Cluster,
) -> Result<Refresh> {
    let cfg = find(config, provider).ok_or_else(|| Error::NotConfigured(provider.to_string()))?;
    registry.open(&cfg)?.refresh(c).await
}

/// Replaces the entries [`sync`] found changed; returns how many.
pub fn apply(config: &mut Config, synced: &[Synced]) -> usize {
    let mut n = 0;
    for s in synced {
        if let Outcome::Changed { cluster, .. } = &s.outcome
            && let Some(c) = config.clusters.iter_mut().find(|c| c.name == s.name)
        {
            *c = (**cluster).clone();
            n += 1;
        }
    }
    n
}

#[cfg(test)]
mod tests;
