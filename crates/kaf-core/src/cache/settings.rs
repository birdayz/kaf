//! Where the record cache lives, how big it may get and whether it is used
//! (RFC 0010 "Size budget and eviction", "Security").

use std::collections::HashMap;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::{Mutex, OnceLock};

use kaf_cache::{DEFAULT_BUDGET, RecordCache};

use crate::config::{Cluster, Config, SizeSpec};

/// `--cache auto|on|off`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CacheMode {
    /// On for interactive sessions and bounded reads (`query`, `group peek`,
    /// `consume` to an end snapshot); off for unbounded `-f` pipelines.
    #[default]
    Auto,
    On,
    Off,
}

impl FromStr for CacheMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        match s.to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "on" | "true" | "yes" | "1" => Ok(Self::On),
            "off" | "false" | "no" | "0" => Ok(Self::Off),
            other => Err(format!("unknown cache mode {other:?}; use auto, on or off")),
        }
    }
}

/// Resolved cache settings for one cluster.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CacheSettings {
    pub dir: PathBuf,
    /// Budget in bytes (`u64::MAX` for unlimited, written `0` or `unlimited`).
    pub max_size: u64,
    /// `false` when the cluster has `cache: false`: nothing is written.
    pub cluster_enabled: bool,
}

impl CacheSettings {
    /// Config file values, overridden by `KAF_CACHE_DIR` and `KAF_CACHE_MAX`.
    pub fn resolve(config: &Config, cluster: &Cluster) -> Result<Self, String> {
        Self::resolve_with(config, cluster, |k| std::env::var(k).ok())
    }

    pub fn resolve_with(
        config: &Config,
        cluster: &Cluster,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<Self, String> {
        let max_size = match (env("KAF_CACHE_MAX"), &config.cache.max_size) {
            (Some(v), _) => parse_size(&v).map_err(|e| format!("KAF_CACHE_MAX: {e}"))?,
            (None, Some(SizeSpec::Bytes(b))) => unlimited_if_zero(*b),
            (None, Some(SizeSpec::Text(t))) => {
                parse_size(t).map_err(|e| format!("cache.max-size: {e}"))?
            }
            (None, None) => DEFAULT_BUDGET,
        };
        let dir = env("KAF_CACHE_DIR")
            .or_else(|| config.cache.dir.clone())
            .map(PathBuf::from)
            .or_else(default_dir)
            .ok_or("cannot determine the cache directory; set KAF_CACHE_DIR or cache.dir")?;
        Ok(Self {
            dir,
            max_size,
            cluster_enabled: cluster.cache.unwrap_or(true),
        })
    }

    /// Whether to use the cache for a request: the cluster must not opt out,
    /// `Off` never, `On` always, `Auto` when `auto_default` (the caller's
    /// judgment for this kind of read).
    pub fn enabled(&self, mode: CacheMode, auto_default: bool) -> bool {
        self.cluster_enabled
            && match mode {
                CacheMode::Off => false,
                CacheMode::On => true,
                CacheMode::Auto => auto_default,
            }
    }

    /// The process-wide cache handle for these settings; `None` when the
    /// directory cannot be created (the cache then silently stays off).
    pub fn open(&self) -> Option<RecordCache> {
        static OPEN: OnceLock<Mutex<HashMap<PathBuf, RecordCache>>> = OnceLock::new();
        let mut map = OPEN.get_or_init(Default::default).lock().ok()?;
        if let Some(c) = map.get(&self.dir) {
            c.set_budget(self.max_size);
            return Some(c.clone());
        }
        let cache = RecordCache::open(&self.dir, self.max_size).ok()?;
        map.insert(self.dir.clone(), cache.clone());
        Some(cache)
    }
}

/// The cache for a long-running front end that has no `--cache` flag (the MCP
/// server): on unless `KAF_CACHE=off` or the cluster has `cache: false`.
/// Reads the default config (or `KAF_CONFIG`) for `cache.max-size`.
pub fn cache_for_cluster(cluster: &Cluster) -> Option<RecordCache> {
    let mode = std::env::var("KAF_CACHE")
        .ok()
        .and_then(|v| v.parse::<CacheMode>().ok())
        .unwrap_or_default();
    let config =
        crate::config::ConfigPath::resolve(std::env::var_os("KAF_CONFIG").map(PathBuf::from))
            .ok()
            .and_then(|p| Config::load(&p).ok())
            .unwrap_or_default();
    let settings = CacheSettings::resolve(&config, cluster).ok()?;
    settings
        .enabled(mode, true)
        .then(|| settings.open())
        .flatten()
}

fn unlimited_if_zero(b: u64) -> u64 {
    if b == 0 { u64::MAX } else { b }
}

/// `$XDG_CACHE_HOME/kaf/records` (macOS `~/Library/Caches/kaf/records`,
/// Windows `%LOCALAPPDATA%\kaf\records`).
pub fn default_dir() -> Option<PathBuf> {
    dirs::cache_dir().map(|d| d.join("kaf").join("records"))
}

/// Parses `2GiB`, `500MB`, `1.5g`, `4096`; `0` and `unlimited` mean no limit.
pub fn parse_size(s: &str) -> Result<u64, String> {
    let t = s.trim();
    if t.eq_ignore_ascii_case("unlimited") {
        return Ok(u64::MAX);
    }
    let split = t
        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
        .unwrap_or(t.len());
    let (num, unit) = t.split_at(split);
    let n: f64 = num
        .parse()
        .map_err(|_| format!("{s:?} is not a size; try 2GiB, 500MB or a byte count"))?;
    let mult: f64 = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 1.0,
        "k" | "kb" => 1e3,
        "m" | "mb" => 1e6,
        "g" | "gb" => 1e9,
        "t" | "tb" => 1e12,
        "ki" | "kib" => 1024.0,
        "mi" | "mib" => 1024.0 * 1024.0,
        "gi" | "gib" => 1024.0 * 1024.0 * 1024.0,
        "ti" | "tib" => 1024.0_f64.powi(4),
        other => return Err(format!("unknown size unit {other:?} in {s:?}")),
    };
    let bytes = (n * mult).round();
    if !(0.0..1.8e19).contains(&bytes) {
        return Err(format!("{s:?} is out of range"));
    }
    Ok(unlimited_if_zero(bytes as u64))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn sizes() {
        assert_eq!(parse_size("2GiB").unwrap(), 2 << 30);
        assert_eq!(parse_size("500MB").unwrap(), 500_000_000);
        assert_eq!(parse_size("1.5g").unwrap(), 1_500_000_000);
        assert_eq!(parse_size("4096").unwrap(), 4096);
        assert_eq!(parse_size("0").unwrap(), u64::MAX);
        assert_eq!(parse_size("unlimited").unwrap(), u64::MAX);
        assert!(parse_size("lots").is_err());
        assert!(parse_size("1XB").is_err());
    }

    #[test]
    fn env_beats_config_and_cluster_can_opt_out() {
        let mut cfg = Config::default();
        cfg.cache.max_size = Some(SizeSpec::Text("1GiB".into()));
        let mut cluster = Cluster::default();
        let s = CacheSettings::resolve_with(&cfg, &cluster, |_| None).unwrap();
        assert_eq!(s.max_size, 1 << 30);
        assert!(s.enabled(CacheMode::Auto, true));
        assert!(!s.enabled(CacheMode::Auto, false));
        assert!(s.enabled(CacheMode::On, false));
        assert!(!s.enabled(CacheMode::Off, true));
        let s = CacheSettings::resolve_with(&cfg, &cluster, |k| {
            (k == "KAF_CACHE_MAX").then(|| "10MB".to_string())
        })
        .unwrap();
        assert_eq!(s.max_size, 10_000_000);
        cluster.cache = Some(false);
        let s = CacheSettings::resolve_with(&cfg, &cluster, |_| None).unwrap();
        assert!(
            !s.enabled(CacheMode::On, true),
            "cache: false never touches disk"
        );
    }

    #[test]
    fn config_roundtrip_keeps_the_section() {
        let yaml = "cache:\n  max-size: 3GiB\nclusters:\n- name: a\n  cache: false\n";
        let cfg: Config = serde_yaml_ng::from_str(yaml).unwrap();
        assert_eq!(cfg.clusters[0].cache, Some(false));
        let out = serde_yaml_ng::to_string(&cfg).unwrap();
        assert!(
            out.contains("max-size: 3GiB") && out.contains("cache: false"),
            "{out}"
        );
    }
}
