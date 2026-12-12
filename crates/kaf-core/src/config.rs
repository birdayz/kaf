//! The kaf config file (`~/.kaf/config`).
//!
//! Reads every kaf 0.2 config unchanged. Unknown keys are preserved on write, so
//! files stay readable by kaf 0.2 as long as no new-only features are used.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_yaml_ng::Mapping;

#[derive(Debug, thiserror::Error)]
pub enum ConfigError {
    #[error("cannot determine the home directory; use --config or KAF_CONFIG")]
    NoHome,
    #[error("config file {path} does not exist")]
    NotFound { path: PathBuf },
    #[error("cannot read {path}: {source}")]
    Read {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("invalid config {path}: {source}")]
    Parse {
        path: PathBuf,
        source: serde_yaml_ng::Error,
    },
    #[error("cannot write {path}: {source}")]
    Write {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("cluster {0:?} not found in config")]
    UnknownCluster(String),
    #[error("cluster {0:?} already exists")]
    DuplicateCluster(String),
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct Config {
    #[serde(
        rename = "current-cluster",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub current_cluster: String,
    #[serde(default)]
    pub clusters: Vec<Cluster>,
    /// Record cache settings (RFC 0010).
    #[serde(default, skip_serializing_if = "CacheConfig::is_default")]
    pub cache: CacheConfig,
    /// Unknown keys, preserved on write (e.g. kaf 0.2's `clusteroverride`).
    #[serde(flatten)]
    pub extra: Mapping,
}

/// `cache:` section of the config (RFC 0010 "Size budget and eviction").
#[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
pub struct CacheConfig {
    /// Global size budget: bytes, or a size such as `2GiB` / `500MB`.
    /// Default 2 GiB; `KAF_CACHE_MAX` overrides.
    #[serde(rename = "max-size", default, skip_serializing_if = "Option::is_none")]
    pub max_size: Option<SizeSpec>,
    /// Cache directory (default: the platform cache dir, `kaf/records`);
    /// `KAF_CACHE_DIR` overrides.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dir: Option<String>,
}

impl CacheConfig {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// A byte count written as a number or a string (`2GiB`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SizeSpec {
    Bytes(u64),
    Text(String),
}

#[derive(Default, Clone, Serialize, Deserialize)]
pub struct Cluster {
    pub name: String,
    /// kaf 0.2 broker version pin. Ignored: versions are negotiated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default)]
    pub brokers: Vec<String>,
    #[serde(rename = "SASL", default, skip_serializing_if = "Option::is_none")]
    pub sasl: Option<Sasl>,
    #[serde(rename = "TLS", default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<Tls>,
    #[serde(
        rename = "security-protocol",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub security_protocol: String,
    #[serde(
        rename = "schema-registry-url",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub schema_registry_url: String,
    #[serde(
        rename = "schema-registry-credentials",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub schema_registry_credentials: Option<Credentials>,

    // New in kaf 2 (all optional).
    /// confluent | redpanda | msk | eventhubs | generic
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    /// Refuse mutating operations against this cluster.
    #[serde(
        rename = "read-only",
        default,
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub read_only: bool,
    /// `false` opts this cluster out of the record cache: its records never
    /// touch the disk (RFC 0010 "Security").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache: Option<bool>,
    /// Default partitioner for produce and key lookups (RFC 0006).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub partitioner: Option<String>,
    /// Tunnel for broker connections (RFC 0007).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub via: Option<String>,
    /// AWS settings for `AWS_MSK_IAM`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aws: Option<Aws>,
    /// Schema Registry settings beyond the kaf 0.2 URL/credentials (RFC 0005).
    #[serde(
        rename = "schema-registry",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub schema_registry: Option<SchemaRegistry>,

    #[serde(flatten)]
    pub extra: Mapping,
}

/// AWS credentials and region for MSK IAM. Both optional: the default
/// credential chain and the region from the broker hostname are used otherwise.
#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct Aws {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    #[serde(flatten)]
    pub extra: Mapping,
}

#[derive(Default, Clone, Serialize, Deserialize)]
pub struct Sasl {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub mechanism: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub username: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub password: String,
    #[serde(rename = "clientID", default, skip_serializing_if = "String::is_empty")]
    pub client_id: String,
    #[serde(
        rename = "clientSecret",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub client_secret: String,
    #[serde(rename = "tokenURL", default, skip_serializing_if = "String::is_empty")]
    pub token_url: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scopes: Vec<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub token: String,
    /// OAUTHBEARER SASL extensions (e.g. Confluent Cloud's `logicalCluster`
    /// and `identityPoolId`). New in kaf 2.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub extensions: std::collections::BTreeMap<String, String>,
    /// SASL handshake version of kaf 0.2. Ignored: negotiated.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<i16>,
    #[serde(flatten)]
    pub extra: Mapping,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
pub struct Tls {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cafile: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub clientfile: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub clientkeyfile: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub insecure: bool,
    #[serde(flatten)]
    pub extra: Mapping,
}

/// The optional `schema-registry:` block of a cluster (RFC 0005). URL and basic
/// credentials stay in the kaf 0.2 keys `schema-registry-url` and
/// `schema-registry-credentials`.
#[derive(Default, Clone, Serialize, Deserialize)]
pub struct SchemaRegistry {
    /// Schema context for ID lookups and unqualified subjects (e.g. `.billing`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<String>,
    /// `basic` (default with credentials) | `bearer` | `oauth`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth: Option<String>,
    /// Static bearer token for `auth: bearer` (secret reference allowed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub token: Option<String>,
    /// OAuth client credentials (`auth: oauth`): client ID, secret (secret
    /// reference allowed), token endpoint and optional scope.
    #[serde(rename = "client-id", default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    #[serde(
        rename = "client-secret",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub client_secret: Option<String>,
    #[serde(rename = "token-url", default, skip_serializing_if = "Option::is_none")]
    pub token_url: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    /// Confluent Cloud logical cluster (`target-sr-cluster` header).
    #[serde(
        rename = "logical-cluster",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub logical_cluster: Option<String>,
    /// Confluent Cloud identity pool (`Confluent-Identity-Pool-Id` header).
    #[serde(
        rename = "identity-pool",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub identity_pool: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<Tls>,
    /// Subject naming strategy for produce: topic | record | topic-record.
    #[serde(
        rename = "subject-strategy",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub subject_strategy: Option<String>,
    #[serde(flatten)]
    pub extra: Mapping,
}

#[derive(Default, Clone, Serialize, Deserialize)]
pub struct Credentials {
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
}

pub use kaf_codec::registry::{redact_url_list, redact_url_text};

/// Hand-written: the URL fields may carry user info, query secrets or proxy passwords.
impl std::fmt::Debug for Cluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Cluster")
            .field("name", &self.name)
            .field("version", &self.version)
            .field("brokers", &self.brokers)
            .field("sasl", &self.sasl)
            .field("tls", &self.tls)
            .field("security_protocol", &self.security_protocol)
            .field(
                "schema_registry_url",
                &redact_url_list(&self.schema_registry_url),
            )
            .field(
                "schema_registry_credentials",
                &self.schema_registry_credentials,
            )
            .field("provider", &self.provider)
            .field("read_only", &self.read_only)
            .field("cache", &self.cache)
            .field("partitioner", &self.partitioner)
            .field("via", &self.via.as_deref().map(crate::via::redact_via))
            .field("aws", &self.aws)
            .field("schema_registry", &self.schema_registry)
            .field("extra", &self.extra)
            .finish()
    }
}

/// Debug output shows that a secret is set, never the secret itself.
fn redacted(secret: &str) -> &'static str {
    if secret.is_empty() { "" } else { "<redacted>" }
}

fn redacted_opt(secret: &Option<String>) -> Option<&'static str> {
    secret.as_deref().map(redacted)
}

impl std::fmt::Debug for Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Credentials")
            .field("username", &self.username)
            .field("password", &redacted(&self.password))
            .finish()
    }
}

impl std::fmt::Debug for Sasl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sasl")
            .field("mechanism", &self.mechanism)
            .field("username", &self.username)
            .field("password", &redacted(&self.password))
            .field("client_id", &self.client_id)
            .field("client_secret", &redacted(&self.client_secret))
            .field("token_url", &redact_url_text(&self.token_url))
            .field("scopes", &self.scopes)
            .field("token", &redacted(&self.token))
            .field("extensions", &self.extensions.keys().collect::<Vec<_>>())
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for SchemaRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SchemaRegistry")
            .field("context", &self.context)
            .field("auth", &self.auth)
            .field("token", &redacted_opt(&self.token))
            .field("client_id", &self.client_id)
            .field("client_secret", &redacted_opt(&self.client_secret))
            .field("token_url", &self.token_url.as_deref().map(redact_url_text))
            .field("scope", &self.scope)
            .field("logical_cluster", &self.logical_cluster)
            .field("identity_pool", &self.identity_pool)
            .field("tls", &self.tls)
            .field("subject_strategy", &self.subject_strategy)
            .finish_non_exhaustive()
    }
}

/// Where the config lives and whether it must already exist.
#[derive(Debug, Clone)]
pub struct ConfigPath {
    pub path: PathBuf,
    /// True when given explicitly (--config / KAF_CONFIG): a missing file is an
    /// error instead of an empty config (kaf 0.2 audit S6).
    pub explicit: bool,
}

impl ConfigPath {
    pub fn resolve(explicit: Option<PathBuf>) -> Result<Self, ConfigError> {
        match explicit {
            Some(path) => Ok(Self {
                path,
                explicit: true,
            }),
            None => {
                let home = dirs::home_dir().ok_or(ConfigError::NoHome)?;
                Ok(Self {
                    path: home.join(".kaf").join("config"),
                    explicit: false,
                })
            }
        }
    }
}

impl ConfigPath {
    /// The permission bits of the config file when other users can read it
    /// (Unix; audit S5: kaf 0.2 wrote passwords to a `0644` file).
    pub fn loose_permissions(&self) -> Option<u32> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&self.path).ok()?.permissions().mode() & 0o777;
            (mode & 0o077 != 0).then_some(mode)
        }
        #[cfg(not(unix))]
        None
    }
}

impl Config {
    /// True when any secret is stored inline instead of as an `env:`, `cmd:`,
    /// `keyring:` or `k8s-secret:` reference.
    pub fn has_inline_secrets(&self) -> bool {
        let inline = |s: &str| !s.is_empty() && !crate::secret::is_reference(s);
        self.clusters.iter().any(|c| {
            c.sasl.as_ref().is_some_and(|s| {
                inline(&s.password) || inline(&s.client_secret) || inline(&s.token)
            }) || c
                .schema_registry_credentials
                .as_ref()
                .is_some_and(|s| inline(&s.password))
                || c.schema_registry.as_ref().is_some_and(|s| {
                    s.token.as_deref().is_some_and(inline)
                        || s.client_secret.as_deref().is_some_and(inline)
                })
        })
    }

    /// Loads the config. A missing default config yields an empty config.
    pub fn load(at: &ConfigPath) -> Result<Self, ConfigError> {
        let path = &at.path;
        let text = match fs::read_to_string(path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && !at.explicit => {
                return Ok(Self::default());
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(ConfigError::NotFound { path: path.clone() });
            }
            Err(source) => {
                return Err(ConfigError::Read {
                    path: path.clone(),
                    source,
                });
            }
        };
        Self::parse(&text).map_err(|source| ConfigError::Parse {
            path: path.clone(),
            source,
        })
    }

    pub fn parse(text: &str) -> Result<Self, serde_yaml_ng::Error> {
        if text.trim().is_empty() {
            return Ok(Self::default());
        }
        serde_yaml_ng::from_str(text)
    }

    /// Writes the config atomically to the same path it was loaded from, with
    /// owner-only permissions (kaf 0.2 audit S5, S6).
    pub fn save(&self, at: &ConfigPath) -> Result<(), ConfigError> {
        let path = &at.path;
        let err = |source| ConfigError::Write {
            path: path.clone(),
            source,
        };
        let dir = path.parent().unwrap_or(Path::new("."));
        if !dir.exists() {
            create_private_dir(dir).map_err(err)?;
        }
        let text = serde_yaml_ng::to_string(self).map_err(|e| err(std::io::Error::other(e)))?;
        let (tmp_path, mut file) = tempfile_in(dir).map_err(err)?;
        // The temporary file holds the whole config, secrets included: it is
        // removed on every failure path (audit F57).
        let guard = TempGuard(tmp_path);
        file.write_all(text.as_bytes()).map_err(err)?;
        file.sync_all().map_err(err)?;
        // Close before renaming: Windows cannot rename or delete an open file.
        drop(file);
        fs::rename(&guard.0, path).map_err(err)?;
        guard.keep();
        Ok(())
    }

    pub fn cluster(&self, name: &str) -> Option<&Cluster> {
        self.clusters.iter().find(|c| c.name == name)
    }

    pub fn add_cluster(&mut self, cluster: Cluster) -> Result<(), ConfigError> {
        if self.cluster(&cluster.name).is_some() {
            return Err(ConfigError::DuplicateCluster(cluster.name));
        }
        self.clusters.push(cluster);
        Ok(())
    }

    /// Adds the cluster or replaces the one with the same name, keeping its
    /// position. Returns true if an entry was replaced (imports are idempotent,
    /// audit S7).
    pub fn upsert_cluster(&mut self, cluster: Cluster) -> bool {
        match self.clusters.iter_mut().find(|c| c.name == cluster.name) {
            Some(existing) => {
                *existing = cluster;
                true
            }
            None => {
                self.clusters.push(cluster);
                false
            }
        }
    }

    pub fn remove_cluster(&mut self, name: &str) -> Result<Cluster, ConfigError> {
        let pos = self
            .clusters
            .iter()
            .position(|c| c.name == name)
            .ok_or_else(|| ConfigError::UnknownCluster(name.to_string()))?;
        if self.current_cluster == name {
            self.current_cluster.clear();
        }
        Ok(self.clusters.remove(pos))
    }

    pub fn use_cluster(&mut self, name: &str) -> Result<(), ConfigError> {
        if self.cluster(name).is_none() {
            return Err(ConfigError::UnknownCluster(name.to_string()));
        }
        self.current_cluster = name.to_string();
        Ok(())
    }
}

#[cfg(unix)]
fn create_private_dir(dir: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
}

#[cfg(not(unix))]
fn create_private_dir(dir: &Path) -> std::io::Result<()> {
    fs::create_dir_all(dir)
}

/// Deletes the temporary config file unless [`TempGuard::keep`] is called.
struct TempGuard(PathBuf);

impl TempGuard {
    /// The file was renamed into place; nothing left to clean up.
    fn keep(self) {
        std::mem::forget(self);
    }
}

impl Drop for TempGuard {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn tempfile_in(dir: &Path) -> std::io::Result<(PathBuf, fs::File)> {
    let mut opts = fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    for i in 0..100u32 {
        let p = dir.join(format!(".config.tmp.{}.{i}", std::process::id()));
        match opts.open(&p) {
            Ok(f) => return Ok((p, f)),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
    Err(std::io::Error::other("could not create temporary file"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn examples() -> Vec<(String, String)> {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples");
        let mut v: Vec<_> = fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| p.extension().is_some_and(|e| e == "yaml"))
            .map(|p| (p.display().to_string(), fs::read_to_string(&p).unwrap()))
            .collect();
        v.sort();
        v
    }

    #[test]
    fn parses_all_kaf_0_2_examples() {
        let ex = examples();
        assert!(ex.len() >= 10, "examples missing");
        for (path, text) in ex {
            let c = Config::parse(&text).unwrap_or_else(|e| panic!("{path}: {e}"));
            assert!(!c.clusters.is_empty(), "{path}");
            assert!(!c.clusters[0].brokers.is_empty(), "{path}");
        }
    }

    #[test]
    fn round_trip_preserves_fields_and_unknown_keys() {
        let text = r#"
current-cluster: prod
clusteroverride: ""
clusters:
- name: prod
  version: "1.0.0"
  brokers: [a:9092, b:9092]
  SASL:
    mechanism: SCRAM-SHA-512
    username: u
    password: p
    clientID: cid
    tokenURL: https://t
    scopes: [s1]
    version: 1
  TLS:
    cafile: /ca.pem
    insecure: true
  security-protocol: SASL_SSL
  schema-registry-url: https://sr
  schema-registry-credentials:
    username: su
    password: sp
  schema-registry:
    context: .billing
    auth: bearer
    token: env:SR_TOKEN
    logical-cluster: lsrc-abc
    tls: {cafile: /sr-ca.pem}
    subject-strategy: topic-record
    future-sr-key: 1
  some-future-key: {nested: 1}
"#;
        let c = Config::parse(text).unwrap();
        let again = Config::parse(&serde_yaml_ng::to_string(&c).unwrap()).unwrap();
        let p = again.cluster("prod").unwrap();
        assert_eq!(again.current_cluster, "prod");
        assert!(again.extra.contains_key("clusteroverride"));
        assert!(p.extra.contains_key("some-future-key"));
        let sasl = p.sasl.as_ref().unwrap();
        assert_eq!(
            (
                sasl.mechanism.as_str(),
                sasl.client_id.as_str(),
                sasl.version
            ),
            ("SCRAM-SHA-512", "cid", Some(1))
        );
        assert_eq!(p.tls.as_ref().unwrap().cafile, "/ca.pem");
        assert_eq!(
            p.schema_registry_credentials.as_ref().unwrap().username,
            "su"
        );
        let sr = p.schema_registry.as_ref().unwrap();
        assert_eq!(sr.context.as_deref(), Some(".billing"));
        assert_eq!(sr.logical_cluster.as_deref(), Some("lsrc-abc"));
        assert_eq!(sr.tls.as_ref().unwrap().cafile, "/sr-ca.pem");
        assert_eq!(sr.subject_strategy.as_deref(), Some("topic-record"));
        assert!(sr.extra.contains_key("future-sr-key"));
    }

    #[test]
    fn explicit_missing_config_is_an_error_default_is_empty() {
        let dir = tempfile::tempdir().unwrap();
        let missing = dir.path().join("nope");
        let explicit = ConfigPath {
            path: missing.clone(),
            explicit: true,
        };
        assert!(matches!(
            Config::load(&explicit),
            Err(ConfigError::NotFound { .. })
        ));
        let default = ConfigPath {
            path: missing,
            explicit: false,
        };
        assert!(Config::load(&default).unwrap().clusters.is_empty());
    }

    #[test]
    fn failed_save_leaves_no_temporary_file() {
        // A directory at the target makes the final rename fail (on Unix and
        // Windows) after the temporary file was written (audit F57).
        let dir = tempfile::tempdir().unwrap();
        let target = dir.path().join("config");
        fs::create_dir(&target).unwrap();
        let at = ConfigPath {
            path: target,
            explicit: true,
        };
        let mut c = Config::default();
        c.add_cluster(Cluster {
            name: "a".into(),
            brokers: vec!["h:1".into()],
            ..Default::default()
        })
        .unwrap();
        assert!(matches!(c.save(&at), Err(ConfigError::Write { .. })));
        let leftovers: Vec<_> = fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        assert_eq!(leftovers, ["config"], "{leftovers:?}");
    }

    #[test]
    fn successful_save_leaves_only_the_config() {
        let dir = tempfile::tempdir().unwrap();
        let at = ConfigPath {
            path: dir.path().join("config"),
            explicit: true,
        };
        Config::default().save(&at).unwrap();
        Config::default().save(&at).unwrap();
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn save_writes_to_given_path_with_private_permissions() {
        let dir = tempfile::tempdir().unwrap();
        let at = ConfigPath {
            path: dir.path().join("sub/config"),
            explicit: true,
        };
        let mut c = Config::default();
        c.add_cluster(Cluster {
            name: "local".into(),
            brokers: vec!["localhost:9092".into()],
            ..Default::default()
        })
        .unwrap();
        c.use_cluster("local").unwrap();
        c.save(&at).unwrap();
        let back = Config::load(&at).unwrap();
        assert_eq!(back.current_cluster, "local");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = fs::metadata(&at.path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600);
            let dmode = fs::metadata(at.path.parent().unwrap())
                .unwrap()
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(dmode, 0o700);
        }
    }

    #[test]
    fn cluster_management() {
        let mut c = Config::default();
        c.add_cluster(Cluster {
            name: "a".into(),
            ..Default::default()
        })
        .unwrap();
        assert!(matches!(
            c.add_cluster(Cluster {
                name: "a".into(),
                ..Default::default()
            }),
            Err(ConfigError::DuplicateCluster(_))
        ));
        assert!(c.use_cluster("b").is_err());
        c.use_cluster("a").unwrap();
        c.remove_cluster("a").unwrap();
        assert!(c.current_cluster.is_empty());
    }

    /// Review: Debug output of a cluster must never contain secrets.
    #[test]
    fn inline_secrets_and_loose_permissions_are_detected() {
        let c = Config::parse(
            "clusters:\n- name: a\n  SASL: {password: 'env:PW', token: 'keyring:kaf/a/token'}\n",
        )
        .unwrap();
        assert!(!c.has_inline_secrets());
        let c = Config::parse(
            "clusters:\n- name: a\n  schema-registry-credentials: {username: u, password: plain}\n",
        )
        .unwrap();
        assert!(c.has_inline_secrets());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("config");
            fs::write(&path, "clusters: []\n").unwrap();
            let at = ConfigPath {
                path: path.clone(),
                explicit: true,
            };
            fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
            assert_eq!(at.loose_permissions(), Some(0o644));
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
            assert_eq!(at.loose_permissions(), None);
        }
    }

    #[test]
    fn debug_output_redacts_secrets() {
        let c = Config::parse(
            "clusters:\n- name: a\n  SASL: {mechanism: PLAIN, username: u, password: hunter2, clientSecret: s3cr3t, token: tok3n}\n  schema-registry-credentials: {username: sr, password: srpass}\n  schema-registry: {token: brr, client-secret: oauthsecret}\n",
        )
        .unwrap();
        let dbg = format!("{c:?}");
        for secret in ["hunter2", "s3cr3t", "tok3n", "srpass", "brr", "oauthsecret"] {
            assert!(!dbg.contains(secret), "{secret} leaked: {dbg}");
        }
        assert!(dbg.contains("<redacted>"));
        assert!(dbg.contains("username: \"u\""));
    }

    #[test]
    fn debug_output_redacts_urls_and_via() {
        let c = Config::parse(
            "clusters:\n- name: a\n  via: socks5://bob:viapw@proxy:1080\n  schema-registry-url: 'https://k:srpw@sr1:8081/?key=qtok,https://sr2'\n  SASL: {tokenURL: 'https://cid:tpw@idp/token?s=qtok2'}\n  schema-registry: {token-url: 'https://cid:tpw2@idp/t'}\n",
        )
        .unwrap();
        let dbg = format!("{c:?}");
        for secret in ["viapw", "srpw", "qtok", "tpw"] {
            assert!(!dbg.contains(secret), "{secret} leaked: {dbg}");
        }
        assert!(dbg.contains("sr2") && dbg.contains("proxy:1080"));
    }
}
