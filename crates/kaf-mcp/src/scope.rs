//! Which clusters the server exposes (RFC 0004 "Cluster scope").

use kaf_core::config::Config;
use kaf_core::profile::{Overrides, Profile, ProfileError};

use crate::access::{self, AccessError, Tier};
use crate::error::{ErrorKind, ToolError};

/// Cluster selection from the command line.
#[derive(Debug, Clone, Default)]
pub struct Selection {
    /// `-c NAME`: the cluster (or, with a multi-cluster scope, the default one).
    pub cluster: Option<String>,
    /// `-b HOST:PORT,...`: replaces the brokers of the (single) cluster.
    pub brokers: Option<Vec<String>>,
    /// `--clusters a,b`.
    pub clusters: Vec<String>,
    /// `--all-clusters`.
    pub all_clusters: bool,
    /// `--via URL`: replaces the tunnel of every cluster in scope (RFC 0007).
    pub via: Option<String>,
    /// `--schema-registry URL`: replaces the registry of the (single) cluster.
    pub schema_registry: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum ScopeError {
    #[error(transparent)]
    Profile(#[from] ProfileError),
    #[error(transparent)]
    Access(#[from] AccessError),
    #[error("--all-clusters: the config has no clusters; add one with `kaf config add-cluster`")]
    NoClusters,
    #[error("--clusters names no cluster (only blank entries); list at least one cluster name")]
    EmptyClusters,
    #[error("default cluster {0:?} (-c) is not in --clusters")]
    DefaultNotInScope(String),
    #[error(
        "--brokers and --schema-registry only work with a single cluster, not with --clusters/--all-clusters"
    )]
    BrokersWithMany,
}

/// A cluster in scope.
#[derive(Debug, Clone)]
pub struct ScopedCluster {
    /// Config name, or `local` for the built-in `localhost:9092` default.
    pub name: String,
    pub profile: Profile,
    /// Effective tier: min(server flag, cluster config).
    pub tier: Tier,
    /// The config's `current-cluster`.
    pub current: bool,
}

#[derive(Debug, Clone)]
pub struct Scope {
    clusters: Vec<ScopedCluster>,
    default: usize,
    /// The config's `cache:` section (RFC 0010), honoring `--config`.
    cache: kaf_core::config::CacheConfig,
}

/// Name of the built-in default cluster when the config has none.
pub const LOCAL: &str = "local";

impl Scope {
    /// Cache settings from the config this scope was built from.
    pub fn cache_config(&self) -> &kaf_core::config::CacheConfig {
        &self.cache
    }

    pub fn build(config: &Config, sel: &Selection, server: Tier) -> Result<Self, ScopeError> {
        let many = sel.all_clusters || !sel.clusters.is_empty();
        if many && (sel.brokers.is_some() || sel.schema_registry.is_some()) {
            return Err(ScopeError::BrokersWithMany);
        }
        let scoped = |profile: Profile| -> Result<ScopedCluster, ScopeError> {
            let tier = if profile.name.is_some() {
                access::effective(server, &profile.cluster)?
            } else {
                server
            };
            Ok(ScopedCluster {
                name: profile.name.clone().unwrap_or_else(|| LOCAL.to_string()),
                current: profile
                    .name
                    .as_deref()
                    .is_some_and(|n| n == config.current_cluster),
                profile,
                tier,
            })
        };
        let select = |name: &str| {
            Profile::select(
                config,
                &Overrides {
                    cluster: Some(name.to_string()),
                    via: sel.via.clone(),
                    ..Default::default()
                },
            )
        };

        if !many {
            let profile = Profile::select(
                config,
                &Overrides {
                    cluster: sel.cluster.clone(),
                    brokers: sel.brokers.clone(),
                    via: sel.via.clone(),
                    schema_registry: sel.schema_registry.clone(),
                },
            )?;
            return Ok(Self {
                clusters: vec![scoped(profile)?],
                default: 0,
                cache: config.cache.clone(),
            });
        }

        let names: Vec<String> = if sel.all_clusters {
            if config.clusters.is_empty() {
                return Err(ScopeError::NoClusters);
            }
            config.clusters.iter().map(|c| c.name.clone()).collect()
        } else {
            let mut names = Vec::new();
            for n in &sel.clusters {
                let n = n.trim();
                if !n.is_empty() && !names.iter().any(|x: &String| x == n) {
                    names.push(n.to_string());
                }
            }
            if names.is_empty() {
                return Err(ScopeError::EmptyClusters);
            }
            names
        };
        let clusters = names
            .iter()
            .map(|n| scoped(select(n)?))
            .collect::<Result<Vec<_>, _>>()?;
        let default = match &sel.cluster {
            Some(c) => clusters
                .iter()
                .position(|x| &x.name == c)
                .ok_or_else(|| ScopeError::DefaultNotInScope(c.clone()))?,
            None => clusters.iter().position(|x| x.current).unwrap_or(0),
        };
        Ok(Self {
            clusters,
            default,
            cache: config.cache.clone(),
        })
    }

    pub fn clusters(&self) -> &[ScopedCluster] {
        &self.clusters
    }

    pub fn default_cluster(&self) -> &ScopedCluster {
        &self.clusters[self.default]
    }

    pub fn is_multi(&self) -> bool {
        self.clusters.len() > 1
    }

    pub fn names(&self) -> Vec<&str> {
        self.clusters.iter().map(|c| c.name.as_str()).collect()
    }

    /// Highest tier of any cluster in scope: decides which tools are listed.
    pub fn max_tier(&self) -> Tier {
        self.clusters
            .iter()
            .map(|c| c.tier)
            .max()
            .unwrap_or(Tier::Read)
    }

    /// Resolves a tool's `cluster` argument (absent = default cluster) and
    /// checks that the cluster allows `needed`.
    pub fn resolve(&self, cluster: Option<&str>, needed: Tier) -> Result<usize, ToolError> {
        let idx = match cluster {
            None => self.default,
            Some(name) => self
                .clusters
                .iter()
                .position(|c| c.name == name)
                .ok_or_else(|| {
                    ToolError::new(
                        ErrorKind::NotFound,
                        format!("cluster {name:?} is not available to this server"),
                    )
                    .hint(format!(
                        "use one of: {} (call list_clusters)",
                        self.names().join(", ")
                    ))
                })?,
        };
        let c = &self.clusters[idx];
        if c.tier < needed {
            let why = if c.profile.cluster.read_only {
                format!("cluster {} is marked read-only in the kaf config", c.name)
            } else {
                format!("cluster {} allows only the {} tier", c.name, c.tier)
            };
            return Err(ToolError::new(
                ErrorKind::Forbidden,
                format!("this tool needs the {needed} tier; {why}"),
            )
            .hint("don't retry; ask the user to change the cluster's mcp.access setting if this is intended"));
        }
        Ok(idx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CFG: &str = "current-cluster: dev
clusters:
  - {name: dev, brokers: [dev:9092]}
  - {name: staging, brokers: [stg:9092], mcp: {access: write}}
  - {name: prod, brokers: [prod:9092], read-only: true}
";

    fn cfg() -> Config {
        Config::parse(CFG).unwrap()
    }

    fn sel() -> Selection {
        Selection::default()
    }

    #[test]
    fn blank_clusters_list_is_an_error_not_a_panic() {
        for list in [vec![","], vec![" "], vec!["", " "]] {
            let clusters = list
                .iter()
                .flat_map(|s| s.split(','))
                .map(String::from)
                .collect();
            let err =
                Scope::build(&cfg(), &Selection { clusters, ..sel() }, Tier::Admin).unwrap_err();
            assert!(matches!(err, ScopeError::EmptyClusters), "{err}");
        }
    }

    #[test]
    fn default_is_current_cluster_only() {
        let s = Scope::build(&cfg(), &sel(), Tier::Admin).unwrap();
        assert_eq!(s.names(), ["dev"]);
        assert!(!s.is_multi());
        assert_eq!(s.max_tier(), Tier::Admin);
    }

    #[test]
    fn via_and_registry_overrides_apply() {
        let via = "socks5://127.0.0.1:1080";
        let s = Scope::build(
            &cfg(),
            &Selection {
                via: Some(via.into()),
                schema_registry: Some("http://sr:8081".into()),
                ..sel()
            },
            Tier::Read,
        )
        .unwrap();
        let p = &s.default_cluster().profile;
        assert_eq!(p.via().unwrap().unwrap().to_string(), via);
        assert_eq!(p.cluster.schema_registry_url, "http://sr:8081");

        let s = Scope::build(
            &cfg(),
            &Selection {
                all_clusters: true,
                via: Some(via.into()),
                ..sel()
            },
            Tier::Read,
        )
        .unwrap();
        assert!(
            s.clusters()
                .iter()
                .all(|c| c.profile.via().unwrap().is_some())
        );
        let e = Scope::build(
            &cfg(),
            &Selection {
                all_clusters: true,
                schema_registry: Some("http://sr".into()),
                ..sel()
            },
            Tier::Read,
        );
        assert!(matches!(e, Err(ScopeError::BrokersWithMany)));
        let bad = Scope::build(
            &cfg(),
            &Selection {
                via: Some("carrier-pigeon://x".into()),
                ..sel()
            },
            Tier::Read,
        )
        .unwrap();
        assert!(bad.default_cluster().profile.via().is_err());
    }

    #[test]
    fn zero_config_is_local() {
        let s = Scope::build(&Config::default(), &sel(), Tier::Read).unwrap();
        assert_eq!(s.names(), [LOCAL]);
        assert_eq!(
            s.default_cluster().profile.cluster.brokers,
            ["localhost:9092"]
        );
    }

    #[test]
    fn dash_c_and_brokers() {
        let s = Scope::build(
            &cfg(),
            &Selection {
                cluster: Some("prod".into()),
                brokers: Some(vec!["other:1".into()]),
                ..sel()
            },
            Tier::Admin,
        )
        .unwrap();
        assert_eq!(s.names(), ["prod"]);
        assert_eq!(s.max_tier(), Tier::Read, "read-only cluster");
        assert_eq!(s.default_cluster().profile.cluster.brokers, ["other:1"]);
    }

    #[test]
    fn unknown_cluster_is_an_error() {
        let e = Scope::build(
            &cfg(),
            &Selection {
                clusters: vec!["dev".into(), "nope".into()],
                ..sel()
            },
            Tier::Read,
        );
        assert!(matches!(e, Err(ScopeError::Profile(_))));
    }

    #[test]
    fn several_clusters_with_per_cluster_tiers() {
        let s = Scope::build(
            &cfg(),
            &Selection {
                clusters: vec!["prod".into(), "staging".into(), "prod".into()],
                ..sel()
            },
            Tier::Admin,
        )
        .unwrap();
        assert_eq!(s.names(), ["prod", "staging"]);
        assert_eq!(
            s.default_cluster().name,
            "prod",
            "first when current not in set"
        );
        assert_eq!(s.max_tier(), Tier::Write);
        assert!(s.resolve(Some("staging"), Tier::Write).is_ok());
        let e = s.resolve(None, Tier::Write).unwrap_err();
        assert_eq!(e.kind, ErrorKind::Forbidden);
        assert!(e.message.contains("read-only"), "{e}");
        let e = s.resolve(Some("dev"), Tier::Read).unwrap_err();
        assert_eq!(e.kind, ErrorKind::NotFound);
        assert!(e.hint.unwrap().contains("prod, staging"));
    }

    #[test]
    fn all_clusters_defaults_to_current_or_dash_c() {
        let all = Selection {
            all_clusters: true,
            ..sel()
        };
        let s = Scope::build(&cfg(), &all, Tier::Read).unwrap();
        assert_eq!(s.names(), ["dev", "staging", "prod"]);
        assert_eq!(s.default_cluster().name, "dev");
        let s = Scope::build(
            &cfg(),
            &Selection {
                cluster: Some("staging".into()),
                ..all.clone()
            },
            Tier::Read,
        )
        .unwrap();
        assert_eq!(s.default_cluster().name, "staging");
        assert!(matches!(
            Scope::build(
                &cfg(),
                &Selection {
                    brokers: Some(vec!["x:1".into()]),
                    ..all.clone()
                },
                Tier::Read
            ),
            Err(ScopeError::BrokersWithMany)
        ));
        assert!(matches!(
            Scope::build(&Config::default(), &all, Tier::Read),
            Err(ScopeError::NoClusters)
        ));
    }
}
