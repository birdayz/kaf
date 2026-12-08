//! Access tiers (RFC 0004 "Access control").

use std::fmt;
use std::str::FromStr;

use kaf_core::config::Cluster;
use schemars::JsonSchema;
use serde::Serialize;

/// What an agent may do. Ordered: `Read < Write < Admin`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum Tier {
    /// Inspection and consume tools.
    Read,
    /// + produce, create topic, alter topic config, reset group offsets.
    Write,
    /// + deletions.
    Admin,
}

impl Tier {
    /// The tier requested with `--allow-write` / `--allow-admin`.
    pub fn from_flags(allow_write: bool, allow_admin: bool) -> Self {
        if allow_admin {
            Self::Admin
        } else if allow_write {
            Self::Write
        } else {
            Self::Read
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
            Self::Admin => "admin",
        }
    }

    /// The `kaf mcp` flag that enables this tier.
    pub fn flag(self) -> &'static str {
        match self {
            Self::Read => "(default)",
            Self::Write => "--allow-write",
            Self::Admin => "--allow-admin",
        }
    }
}

impl fmt::Display for Tier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum AccessError {
    #[error("invalid MCP access tier {0:?}; use read, write or admin")]
    InvalidTier(String),
    #[error("cluster {cluster:?}: mcp.access must be a string (read, write or admin)")]
    NotAString { cluster: String },
}

impl FromStr for Tier {
    type Err = AccessError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "read" | "read-only" | "readonly" => Ok(Self::Read),
            "write" => Ok(Self::Write),
            "admin" => Ok(Self::Admin),
            _ => Err(AccessError::InvalidTier(s.to_string())),
        }
    }
}

/// The highest tier a cluster's config allows: `read-only: true` means
/// `read`; otherwise `mcp.access` (RFC 0002) if set; otherwise no limit.
pub fn cluster_limit(c: &Cluster) -> Result<Tier, AccessError> {
    if c.read_only {
        return Ok(Tier::Read);
    }
    // `mcp:` is not a typed config field yet; it is preserved in `extra`.
    let access = c.extra.get("mcp").and_then(|m| m.get("access"));
    match access {
        None => Ok(Tier::Admin),
        Some(v) => match v.as_str() {
            Some(s) => s.parse().map_err(|e| match e {
                AccessError::InvalidTier(t) => {
                    AccessError::InvalidTier(format!("{t}\" in cluster \"{}\" (mcp.access", c.name))
                }
                other => other,
            }),
            None => Err(AccessError::NotAString {
                cluster: c.name.clone(),
            }),
        },
    }
}

/// Effective tier of a cluster: the minimum of the server flag and the
/// cluster's limit.
pub fn effective(server: Tier, c: &Cluster) -> Result<Tier, AccessError> {
    Ok(server.min(cluster_limit(c)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use kaf_core::config::Config;

    fn cluster(yaml: &str) -> Cluster {
        Config::parse(yaml).unwrap().clusters.remove(0)
    }

    #[test]
    fn flags() {
        assert_eq!(Tier::from_flags(false, false), Tier::Read);
        assert_eq!(Tier::from_flags(true, false), Tier::Write);
        assert_eq!(Tier::from_flags(false, true), Tier::Admin);
        assert_eq!(Tier::from_flags(true, true), Tier::Admin);
        assert!(Tier::Read < Tier::Write && Tier::Write < Tier::Admin);
    }

    #[test]
    fn effective_is_the_minimum() {
        let unlimited = cluster("clusters: [{name: a, brokers: [x]}]");
        assert_eq!(effective(Tier::Admin, &unlimited).unwrap(), Tier::Admin);
        assert_eq!(effective(Tier::Read, &unlimited).unwrap(), Tier::Read);

        let write = cluster("clusters: [{name: a, brokers: [x], mcp: {access: write}}]");
        assert_eq!(effective(Tier::Admin, &write).unwrap(), Tier::Write);
        assert_eq!(effective(Tier::Read, &write).unwrap(), Tier::Read);

        let read = cluster("clusters: [{name: a, brokers: [x], mcp: {access: read}}]");
        assert_eq!(effective(Tier::Admin, &read).unwrap(), Tier::Read);
    }

    #[test]
    fn read_only_cluster_is_always_read() {
        let c =
            cluster("clusters: [{name: a, brokers: [x], read-only: true, mcp: {access: admin}}]");
        assert_eq!(effective(Tier::Admin, &c).unwrap(), Tier::Read);
    }

    #[test]
    fn invalid_access_is_an_error_not_a_silent_default() {
        let c = cluster("clusters: [{name: prod, brokers: [x], mcp: {access: everything}}]");
        let err = effective(Tier::Read, &c).unwrap_err().to_string();
        assert!(err.contains("everything") && err.contains("prod"), "{err}");
        let c = cluster("clusters: [{name: prod, brokers: [x], mcp: {access: 3}}]");
        assert!(effective(Tier::Read, &c).is_err());
    }
}
