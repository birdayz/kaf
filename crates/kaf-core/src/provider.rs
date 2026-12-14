//! Cluster providers (RFC 0011): configured instances of a provider type that
//! discover clusters, build config entries for them, refresh saved entries and
//! supply tokens for `provider:NAME` references.
//!
//! Nothing here prints or prompts; front ends render [`Status`],
//! [`Discovery`], [`Refresh`] and drive [`LoginFlow`].

pub mod k8s;
mod manage;
#[cfg(feature = "redpanda-cloud")]
pub mod redpanda;
pub mod suggest;

use std::any::Any;
use std::fmt;
use std::ops::BitOr;
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use serde::{Serialize, Serializer};
use serde_yaml_ng::{Mapping, Value};

pub use crate::config::ProviderConfig;
use crate::config::{Cluster, ClusterSource, Config, Tls};
pub use crate::k8s::Entry;
use crate::secret::{self, SecretError};
use crate::via::Via;
pub use manage::{
    Outcome, Removed, SyncScope, Synced, add, added, apply, duplicate_name, imported, is_source_of,
    remove, same_import, select, sync, update,
};

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("a provider of type {0:?} has no name; every entry of providers: needs one")]
    Unnamed(String),
    #[error("provider {0:?} is configured more than once; provider names must be unique")]
    Duplicate(String),
    #[error("provider {name:?} has unknown type {type_id:?}; known types: {known}")]
    UnknownType {
        name: String,
        type_id: String,
        known: String,
    },
    #[error(
        "cluster {cluster:?} comes from provider {provider:?}, which is not configured; configure it under providers: or remove the cluster's source: block"
    )]
    UnknownSource { cluster: String, provider: String },
    #[error("provider {0:?} is not configured")]
    NotConfigured(String),
    #[error("provider {0:?} already exists; pick another name")]
    Exists(String),
    #[error("provider {provider:?}: {message}")]
    Settings { provider: String, message: String },
    #[error(
        "provider {provider:?} (type {type_id}) has no credentials, so provider:{provider} can't be resolved; use a provider that logs in, or an env:, cmd: or keyring: reference"
    )]
    NoCredentials { provider: String, type_id: String },
    #[error("provider {provider:?}: {message}")]
    Backend { provider: String, message: String },
    #[error("{0}")]
    Entry(String),
    /// The entry needs credentials the provider could not find on its own;
    /// front ends ask for exactly `missing` and build it again.
    #[error("{message}")]
    Credentials { message: String, missing: Missing },
    #[error(transparent)]
    Secret(#[from] SecretError),
}

/// What a provider type can do (RFC 0011 "What a provider can do").
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Caps(u8);

impl Caps {
    pub const NONE: Self = Self(0);
    /// Logs in (possibly delegated, e.g. to kubeconfig).
    pub const LOGIN: Self = Self(1);
    /// Lists clusters and builds config entries for them.
    pub const DISCOVER: Self = Self(1 << 1);
    /// Refreshes saved entries from their source.
    pub const REFRESH: Self = Self(1 << 2);
    /// Supplies tokens for `provider:NAME` references.
    pub const CREDENTIALS: Self = Self(1 << 3);
    /// Contributes a `via` transport.
    pub const ROUTE: Self = Self(1 << 4);
    pub const CREATE_USER: Self = Self(1 << 5);

    const NAMES: [(Self, &'static str); 6] = [
        (Self::LOGIN, "login"),
        (Self::DISCOVER, "discover"),
        (Self::REFRESH, "refresh"),
        (Self::CREDENTIALS, "credentials"),
        (Self::ROUTE, "route"),
        (Self::CREATE_USER, "create-user"),
    ];

    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }

    pub fn names(self) -> Vec<&'static str> {
        Self::NAMES
            .iter()
            .filter(|(c, _)| self.contains(*c))
            .map(|(_, n)| *n)
            .collect()
    }
}

impl BitOr for Caps {
    type Output = Self;
    fn bitor(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
    }
}

impl Serialize for Caps {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.names().serialize(s)
    }
}

/// Code that speaks one platform (`k8s`, `redpanda-cloud`, ...).
pub trait ProviderType: Send + Sync {
    fn id(&self) -> &'static str;
    fn caps(&self) -> Caps;
    /// The instance described by `cfg`. Parses its settings; no I/O.
    fn open(&self, cfg: &ProviderConfig) -> Result<Box<dyn Provider>>;
    /// Starts `provider add` / `provider login`.
    fn setup(&self, how: SetupInput) -> Result<Box<dyn LoginFlow>>;
}

/// One configured identity on a platform.
pub trait Provider: Send + Sync {
    /// The instance name (`source.provider` of its entries).
    fn name(&self) -> &str;
    fn type_id(&self) -> &'static str;
    /// Identity and the login state known locally (e.g. a cached token's
    /// expiry); no network, for `kaf provider ls`.
    fn summary(&self) -> Summary;
    /// Identity, login state and reachability; never a token.
    fn status(&self) -> BoxFuture<'_, Result<Status>>;
    fn discover(&self) -> BoxFuture<'_, Result<Discovery>>;
    /// The config entry for a cluster this provider discovered, with a
    /// `source:` block.
    fn entry(&self, d: &Discovered, choice: &EntryChoice) -> Result<Entry>;
    /// Compares a saved entry with what its source reports now.
    fn refresh<'a>(&'a self, saved: &'a Cluster) -> BoxFuture<'a, Result<Refresh>>;
    /// The token source behind `provider:NAME` references, if any.
    fn credentials(&self) -> Option<Arc<dyn TokenSource>>;
    /// The cluster of an imported entry, looked up by `source.id` (doctor).
    fn describe<'a>(&'a self, saved: &'a Cluster) -> BoxFuture<'a, Result<Lookup>> {
        let _ = saved;
        Box::pin(async { Ok(Lookup::Unknown) })
    }
}

/// What [`Provider::describe`] found.
#[derive(Debug)]
pub enum Lookup {
    Exists(Box<Discovered>),
    Gone,
    /// The type can't look clusters up by ID.
    Unknown,
}

/// What `kaf doctor` checks about an imported entry's provider before Kafka
/// (RFC 0011): its login and whether the cluster still exists.
#[derive(Debug)]
pub struct SourceCheck {
    pub provider: String,
    pub status: std::result::Result<Status, String>,
    pub cluster: std::result::Result<Lookup, String>,
}

/// Whether doctor checks `saved`'s provider: entries with `source:`, except
/// those of an implicit kube-context provider that isn't configured.
pub fn checks_source(providers: &[ProviderConfig], saved: &Cluster) -> bool {
    saved.source.as_ref().is_some_and(|s| {
        providers.iter().any(|p| p.name == s.provider) || !is_implicit_k8s_source(saved, s)
    })
}

/// [`SourceCheck`] of `saved`; `None` when [`checks_source`] says no.
pub async fn check_source(
    providers: &[ProviderConfig],
    saved: &Cluster,
    timeout: Duration,
) -> Option<SourceCheck> {
    if !checks_source(providers, saved) {
        return None;
    }
    let source = saved.source.as_ref()?;
    let mut check = SourceCheck {
        provider: source.provider.clone(),
        status: Err(String::new()),
        cluster: Err(String::new()),
    };
    let Some(cfg) = providers.iter().find(|p| p.name == source.provider) else {
        let m = format!(
            "{}; add it with `kaf provider add`",
            Error::NotConfigured(source.provider.clone())
        );
        check.status = Err(m.clone());
        check.cluster = Err(m);
        return Some(check);
    };
    let p = match Registry::builtin().open(cfg) {
        Ok(p) => p,
        Err(e) => {
            check.status = Err(e.to_string());
            check.cluster = Err(e.to_string());
            return Some(check);
        }
    };
    let late = || format!("no answer within {}s", timeout.as_secs());
    let (status, cluster) = futures::join!(
        tokio::time::timeout(timeout, p.status()),
        tokio::time::timeout(timeout, p.describe(saved))
    );
    check.status = status
        .map_err(|_| late())
        .and_then(|r| r.map_err(|e| e.to_string()));
    check.cluster = cluster
        .map_err(|_| late())
        .and_then(|r| r.map_err(|e| e.to_string()));
    Some(check)
}

/// Input of [`ProviderType::setup`]: the instance name (default chosen
/// by the type) and type-specific settings as they appear in the config.
#[derive(Clone, Default)]
pub struct SetupInput {
    pub name: Option<String>,
    pub settings: Mapping,
}

impl fmt::Debug for SetupInput {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SetupInput")
            .field("name", &self.name)
            .field(
                "settings",
                &crate::config::redacted_settings(&self.settings),
            )
            .finish()
    }
}

/// A login as a non-blocking state machine: `start` once, then `poll` at
/// the [`DeviceCode::poll_interval`] until [`LoginStep::Done`]. Neither call
/// waits for the user.
pub trait LoginFlow: Send {
    fn start(&mut self) -> BoxFuture<'_, Result<LoginStep>>;
    fn poll(&mut self) -> BoxFuture<'_, Result<LoginStep>>;
}

#[derive(Debug)]
pub enum LoginStep {
    /// The user has to confirm in a browser.
    Pending(DeviceCode),
    /// Logged in; the instance to save under `providers:`.
    Done(ProviderConfig),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeviceCode {
    pub verification_url: String,
    pub user_code: String,
    pub poll_interval: Duration,
}

/// A login that another tool owns (kubeconfig, AWS credential chain): done
/// as soon as it starts.
pub struct Delegated(pub ProviderConfig);

impl LoginFlow for Delegated {
    fn start(&mut self) -> BoxFuture<'_, Result<LoginStep>> {
        Box::pin(async { Ok(LoginStep::Done(self.0.clone())) })
    }

    fn poll(&mut self) -> BoxFuture<'_, Result<LoginStep>> {
        self.start()
    }
}

pub use kaf_client::token::{Token, TokenError, TokenSource};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Login {
    LoggedIn,
    LoggedOut,
    Expired,
    /// Another tool owns the login (kubeconfig, AWS credential chain).
    Delegated,
}

/// What a provider knows about itself without asking its platform.
#[derive(Clone, Debug, Serialize)]
pub struct Summary {
    pub identity: String,
    /// `None` when only the platform could tell.
    pub login: Option<Login>,
    #[serde(skip_serializing_if = "Option::is_none", serialize_with = "timestamp")]
    pub expires_at: Option<jiff::Timestamp>,
}

#[derive(Clone, Debug, Serialize)]
pub struct Status {
    pub provider: String,
    #[serde(rename = "type")]
    pub type_id: String,
    /// E.g. `context prod-eu, namespaces kafka` or `org Acme (7f3c…)`.
    pub identity: String,
    pub login: Login,
    #[serde(skip_serializing_if = "Option::is_none", serialize_with = "timestamp")]
    pub expires_at: Option<jiff::Timestamp>,
    /// Whether the platform's API answered; `None` if not checked.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reachable: Option<bool>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub notes: Vec<String>,
}

fn timestamp<S: Serializer>(t: &Option<jiff::Timestamp>, s: S) -> Result<S::Ok, S::Error> {
    match t {
        Some(t) => s.collect_str(t),
        None => s.serialize_none(),
    }
}

/// Clusters a provider sees, plus non-fatal problems (e.g. forbidden namespaces).
#[derive(Debug, Default, Serialize)]
pub struct Discovery {
    pub clusters: Vec<Discovered>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

/// One discovered cluster, in the columns every provider fills
/// (RFC 0011 `clusters discover`).
#[derive(Clone, Serialize)]
pub struct Discovered {
    pub provider: String,
    /// Stable ID in the provider (`source.id`). Together with `kind` it is
    /// the key: k8s clusters of different kinds may share `NAMESPACE/NAME`.
    pub id: String,
    /// Display path, e.g. `kafka/my-cluster`.
    pub path: String,
    pub kind: String,
    /// `ready`, `not-ready` or `unknown`.
    pub state: String,
    pub network: String,
    pub auth: String,
    pub bootstrap: String,
    /// The default config entry name.
    pub name: String,
    /// The provider type's own description, for [`Provider::entry`].
    #[serde(skip)]
    pub detail: Arc<dyn Any + Send + Sync>,
}

impl fmt::Debug for Discovered {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Discovered")
            .field("provider", &self.provider)
            .field("id", &self.id)
            .field("path", &self.path)
            .field("kind", &self.kind)
            .field("state", &self.state)
            .field("network", &self.network)
            .field("auth", &self.auth)
            .field("bootstrap", &self.bootstrap)
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// The credentials an import has to ask the user for.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "need", rename_all = "kebab-case")]
pub enum Missing {
    /// A username and password (or secret references) for `mechanism`.
    Password { mechanism: String },
    /// Which of these users the provider knows ([`EntryCredentials::User`]).
    User { users: Vec<String> },
}

/// How to build an entry for a discovered cluster (`clusters import` flags).
#[derive(Clone, Debug, Default)]
pub struct EntryChoice {
    /// Entry name; default [`Discovered::name`].
    pub name: Option<String>,
    pub listener: Option<String>,
    pub credentials: EntryCredentials,
    /// `public` or `private`, for providers with several networks.
    pub network: Option<String>,
}

#[derive(Clone, Default, PartialEq, Eq)]
pub enum EntryCredentials {
    /// Whatever the provider can find on its own (e.g. the only Kafka user).
    #[default]
    Auto,
    /// A user the provider knows by name (k8s: KafkaUser / User resource).
    User(String),
    /// Explicit SASL credentials; the password may be a secret reference.
    Password { username: String, password: String },
}

impl fmt::Debug for EntryCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Auto => f.write_str("Auto"),
            Self::User(u) => f.debug_tuple("User").field(u).finish(),
            Self::Password { username, .. } => f
                .debug_struct("Password")
                .field("username", username)
                .field("password", &"<redacted>")
                .finish(),
        }
    }
}

/// The result of [`Provider::refresh`].
#[derive(Debug)]
pub enum Refresh {
    Unchanged,
    /// The entry to save instead, and what differs. Settings the provider
    /// doesn't own (read-only, cache, partitioner, unknown keys, ...) are kept.
    Changed {
        cluster: Box<Cluster>,
        changes: Vec<Change>,
    },
    /// The cluster no longer exists in its source.
    Gone,
}

/// One changed top-level key of an entry, redacted like `kaf config view`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Change {
    pub field: String,
    pub before: Option<String>,
    pub after: Option<String>,
}

/// Compares a saved entry with a freshly built one: the provider-owned keys
/// (brokers, via, protocol, SASL, TLS, Schema Registry URL, credentials and
/// TLS, source) come from `fresh`; everything else stays as saved.
pub fn refreshed(saved: &Cluster, fresh: &Cluster) -> Refresh {
    let mut c = saved.clone();
    c.brokers = fresh.brokers.clone();
    c.via = fresh.via.clone();
    c.security_protocol = fresh.security_protocol.clone();
    c.sasl = fresh.sasl.clone().map(|mut s| {
        if let Some(old) = &saved.sasl {
            s.extra = old.extra.clone();
        }
        s
    });
    c.tls = fresh.tls.clone().map(|t| keep_tls(t, saved.tls.as_ref()));
    c.schema_registry_url = fresh.schema_registry_url.clone();
    c.schema_registry_credentials = fresh.schema_registry_credentials.clone();
    let saved_sr_tls = saved.schema_registry.as_ref().and_then(|s| s.tls.as_ref());
    let sr_tls = fresh
        .schema_registry
        .as_ref()
        .and_then(|s| s.tls.clone())
        .map(|t| keep_tls(t, saved_sr_tls));
    match (&mut c.schema_registry, sr_tls) {
        (Some(sr), tls) => {
            sr.tls = tls;
            if let Some(f) = fresh.schema_registry.as_ref()
                && sr.auth.is_none()
                && sr.token.is_none()
            {
                sr.auth = f.auth.clone();
                sr.token = f.token.clone();
            }
        }
        (None, tls) => {
            // A registry the saved entry had no block for keeps the fresh
            // entry's auth (e.g. a bearer provider token), not just its TLS.
            c.schema_registry = fresh.schema_registry.clone().map(|mut f| {
                f.tls = tls;
                f
            });
        }
    }
    if c.schema_registry.as_ref().is_some_and(is_empty) {
        c.schema_registry = None;
    }
    c.source = fresh.source.clone().map(|mut s| {
        if let Some(old) = &saved.source {
            for (k, v) in &old.extra {
                s.extra.entry(k.clone()).or_insert_with(|| v.clone());
            }
        }
        s
    });
    let changes = changes(saved, &c);
    if changes.is_empty() {
        Refresh::Unchanged
    } else {
        Refresh::Changed {
            cluster: Box::new(c),
            changes,
        }
    }
}

fn keep_tls(mut t: Tls, old: Option<&Tls>) -> Tls {
    if let Some(o) = old {
        t.insecure = o.insecure;
        t.extra = o.extra.clone();
    }
    t
}

fn is_empty<T: Serialize>(v: &T) -> bool {
    matches!(serde_yaml_ng::to_value(v), Ok(Value::Mapping(m)) if m.is_empty())
}

/// Compared on the real values, shown redacted.
fn changes(before: &Cluster, after: &Cluster) -> Vec<Change> {
    let map = |c: &Cluster| match serde_yaml_ng::to_value(c) {
        Ok(Value::Mapping(m)) => m,
        _ => Mapping::new(),
    };
    let (b, a) = (map(before), map(after));
    let (shown_b, shown_a) = (map(&before.redacted()), map(&after.redacted()));
    let mut keys: Vec<&Value> = a.keys().collect();
    keys.extend(b.keys().filter(|k| !a.contains_key(*k)));
    keys.into_iter()
        .filter(|k| b.get(*k) != a.get(*k))
        .map(|k| Change {
            field: k.as_str().map_or_else(|| render(k), str::to_string),
            before: shown_b.get(k).map(render),
            after: shown_a.get(k).map(render),
        })
        .collect()
}

fn render(v: &Value) -> String {
    serde_json::to_string(v).unwrap_or_else(|_| {
        serde_yaml_ng::to_string(v)
            .unwrap_or_default()
            .trim()
            .to_string()
    })
}

/// The built-in provider types.
pub struct Registry {
    types: Vec<Box<dyn ProviderType>>,
}

impl Registry {
    pub fn builtin() -> Self {
        Self::new(vec![
            Box::new(k8s::K8sType),
            #[cfg(feature = "redpanda-cloud")]
            Box::new(redpanda::RedpandaType),
        ])
    }

    pub fn new(types: Vec<Box<dyn ProviderType>>) -> Self {
        Self { types }
    }

    pub fn get(&self, id: &str) -> Option<&dyn ProviderType> {
        self.types.iter().find(|t| t.id() == id).map(AsRef::as_ref)
    }

    pub fn ids(&self) -> Vec<&'static str> {
        self.types.iter().map(|t| t.id()).collect()
    }

    pub fn open(&self, cfg: &ProviderConfig) -> Result<Box<dyn Provider>> {
        self.get(&cfg.type_id)
            .ok_or_else(|| Error::UnknownType {
                name: cfg.name.clone(),
                type_id: cfg.type_id.clone(),
                known: self.ids().join(", "),
            })?
            .open(cfg)
    }
}

impl Default for Registry {
    fn default() -> Self {
        Self::builtin()
    }
}

/// Checks `providers:` and every `source:` block: names are set and
/// unique, types are known, settings parse, and each source names a
/// configured provider or the implicit k8s provider of its `k8s://` route.
/// Offline: reads no kubeconfig and calls no API.
pub fn validate(config: &Config, registry: &Registry) -> Result<()> {
    for (i, p) in config.providers.iter().enumerate() {
        if p.name.trim().is_empty() {
            return Err(Error::Unnamed(p.type_id.clone()));
        }
        if config.providers[..i].iter().any(|q| q.name == p.name) {
            return Err(Error::Duplicate(p.name.clone()));
        }
        registry.open(p)?;
    }
    for c in &config.clusters {
        let Some(s) = &c.source else { continue };
        if config.provider(&s.provider).is_none() && !is_implicit_k8s_source(c, s) {
            return Err(Error::UnknownSource {
                cluster: c.name.clone(),
                provider: s.provider.clone(),
            });
        }
    }
    Ok(())
}

/// An entry built by the implicit k8s provider of a kube context is named
/// after that context and routed through it.
fn is_implicit_k8s_source(c: &Cluster, s: &ClusterSource) -> bool {
    let via = c.via.as_deref().and_then(|v| v.parse::<Via>().ok());
    matches!(&via, Some(v @ Via::K8s { .. }) if v.kube_context() == Some(s.provider.as_str()))
}

/// The provider instances of `config`: the configured ones, plus the
/// implicit k8s provider of the current kube context when no k8s provider is
/// configured (zero-config `kubectl kaf`, RFC 0011).
pub fn instances(config: &Config) -> Vec<ProviderConfig> {
    let kube = kaf_k8s::contexts().unwrap_or_default();
    instances_with(config, &kube)
}

/// [`instances`] for the kube contexts `kube`.
pub fn instances_with(config: &Config, kube: &kaf_k8s::KubeContexts) -> Vec<ProviderConfig> {
    let mut all = config.providers.clone();
    let has_k8s = all.iter().any(|p| p.type_id == k8s::TYPE_ID);
    if let Some(current) = &kube.current
        && !has_k8s
        && config.provider(current).is_none()
    {
        all.push(k8s::implicit(current));
    }
    all
}

/// The provider instance called `name`: a configured one, else the implicit
/// k8s provider of the kube context `name`, so entries imported without a
/// configured provider stay refreshable after the current context changes.
pub fn find(config: &Config, name: &str) -> Option<ProviderConfig> {
    find_with(config, name, || kaf_k8s::contexts().unwrap_or_default())
}

/// [`find`] with the kube contexts from `kube`, called only when no
/// provider `name` is configured.
pub fn find_with(
    config: &Config,
    name: &str,
    kube: impl FnOnce() -> kaf_k8s::KubeContexts,
) -> Option<ProviderConfig> {
    config
        .provider(name)
        .cloned()
        .or_else(|| implicit_k8s(name, &kube()))
}

fn implicit_k8s(name: &str, kube: &kaf_k8s::KubeContexts) -> Option<ProviderConfig> {
    kube.names
        .iter()
        .any(|n| n == name)
        .then(|| k8s::implicit(name))
}

/// The token source behind `provider:NAME` for provider `cfg`.
pub fn token_source_of(registry: &Registry, cfg: &ProviderConfig) -> Result<Arc<dyn TokenSource>> {
    registry
        .open(cfg)?
        .credentials()
        .ok_or_else(|| Error::NoCredentials {
            provider: cfg.name.clone(),
            type_id: cfg.type_id.clone(),
        })
}

/// Resolves a `provider:NAME` reference through the token source of
/// provider `NAME`. The token is never logged or part of an error.
pub async fn resolve_token(config: &Config, registry: &Registry, reference: &str) -> Result<Token> {
    resolve_token_with(registry, reference, |name| find(config, name)).await
}

async fn resolve_token_with(
    registry: &Registry,
    reference: &str,
    find: impl FnOnce(&str) -> Option<ProviderConfig>,
) -> Result<Token> {
    let name = secret::provider_reference(reference)
        .ok_or_else(|| SecretError::InvalidProviderRef(reference.to_string()))??;
    let cfg = find(name).ok_or_else(|| Error::NotConfigured(name.to_string()))?;
    let source = token_source_of(registry, &cfg)?;
    let name = cfg.name.clone();
    source.token().await.map_err(|e| Error::Backend {
        provider: name,
        message: e.0,
    })
}

#[cfg(test)]
mod tests;
