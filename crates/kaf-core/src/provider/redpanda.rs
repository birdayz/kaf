//! The redpanda-cloud provider type (RFC 0011 "Redpanda: one provider per
//! org"): one instance per Redpanda Cloud organization, logged in through rpk
//! (`rpk cloud auth token`). It discovers the org's serverless clusters across
//! resource groups and backs `provider:NAME` with the Cloud token, which those
//! clusters take for SASL OAUTHBEARER and the Schema Registry. Read-only against
//! Redpanda Cloud. Dedicated and BYOC clusters are not listed: their Kafka
//! listeners reject the Cloud token, so they are added by hand with SCRAM users
//! (`kaf config add redpanda`).

use std::sync::{Arc, OnceLock};

use futures::future::BoxFuture;
use kaf_redpanda_cloud as rp;
use serde::{Deserialize, Serialize};
use serde_yaml_ng::{Mapping, Value};

use super::{
    Caps, Discovered, Discovery, Entry, EntryChoice, EntryCredentials, Error, Login, LoginFlow,
    LoginStep, Lookup, Provider, ProviderConfig, ProviderType, Refresh, Result, SetupInput, Status,
    Summary, Token, TokenError, TokenSource, refreshed,
};
use crate::config::{Cluster, ClusterSource, Sasl, SchemaRegistry};

pub const TYPE_ID: &str = "redpanda-cloud";

/// The `provider:` platform hint of Redpanda Cloud entries (doctor, links).
pub const PLATFORM: &str = "redpanda";

/// How to add a dedicated or BYOC cluster, which this provider doesn't list.
pub const BY_HAND: &str = "Dedicated and BYOC clusters are not listed (their Kafka listeners don't take the Cloud login): add them by hand with a SCRAM user, `kaf config add redpanda NAME --bootstrap HOST:PORT --user USER --password PASSWORD`";

/// The type-specific keys of a redpanda-cloud provider.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct RedpandaSettings {
    /// The organization every token must belong to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub org_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub org_name: Option<String>,
    /// `rpk`, the only login.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub login: Option<String>,
}

impl RedpandaSettings {
    pub fn parse(name: &str, settings: &Mapping) -> Result<Self> {
        serde_yaml_ng::from_value(Value::Mapping(settings.clone())).map_err(|e| Error::Settings {
            provider: name.to_string(),
            message: e.to_string(),
        })
    }

    fn check_login(&self, name: &str) -> Result<()> {
        match self.login.as_deref().unwrap_or("rpk") {
            "rpk" => Ok(()),
            "sso" => Err(Error::Settings {
                provider: name.to_string(),
                message: rp::Error::SsoUnsupported.to_string(),
            }),
            other => Err(Error::Settings {
                provider: name.to_string(),
                message: format!(
                    "login {other:?} is not supported; kaf uses your rpk login (`login: rpk`, after `rpk cloud login`)"
                ),
            }),
        }
    }
}

/// Where rpk is: its config (rpk.yaml, for identities and the other-org
/// fallback) and its binary (`None`: `$KAF_RPK`, else `rpk` from PATH).
#[derive(Clone, Debug, Default)]
struct RpkLocation {
    config: Option<std::path::PathBuf>,
    command: Option<std::path::PathBuf>,
}

impl RpkLocation {
    fn local() -> Self {
        Self {
            config: crate::onboarding::rpk_config_path(),
            command: None,
        }
    }

    fn login(&self, provider: &str) -> Result<rp::Login> {
        Ok(rp::Login::Rpk {
            path: Some(
                self.config
                    .clone()
                    .ok_or_else(|| backend(provider, rp::Error::NoConfigDir))?,
            ),
            kind: None,
            command: self.command.clone(),
        })
    }
}

/// `Acme Corp.` → `acme-corp`.
fn slug(s: &str) -> String {
    let mut out = String::new();
    for c in s.chars() {
        if c.is_ascii_alphanumeric() {
            out.push(c.to_ascii_lowercase());
        } else if !out.ends_with('-') && !out.is_empty() {
            out.push('-');
        }
    }
    let out = out.trim_end_matches('-');
    if out.is_empty() {
        TYPE_ID.to_string()
    } else {
        out.to_string()
    }
}

fn backend(provider: &str, e: impl std::fmt::Display) -> Error {
    Error::Backend {
        provider: provider.to_string(),
        message: e.to_string(),
    }
}

pub struct RedpandaType;

impl ProviderType for RedpandaType {
    fn id(&self) -> &'static str {
        TYPE_ID
    }

    fn caps(&self) -> Caps {
        Caps::LOGIN | Caps::DISCOVER | Caps::REFRESH | Caps::CREDENTIALS
    }

    fn open(&self, cfg: &ProviderConfig) -> Result<Box<dyn Provider>> {
        Ok(Box::new(RedpandaProvider::new(cfg)?))
    }

    /// Picks rpk's login by `org`/`org-id`, else rpk's current login, else
    /// the only org rpk is logged in to.
    fn setup(&self, how: SetupInput) -> Result<Box<dyn LoginFlow>> {
        let label = how.name.clone().unwrap_or_else(|| TYPE_ID.into());
        let settings = RedpandaSettings::parse(&label, &how.settings)?;
        settings.check_login(&label)?;
        Ok(Box::new(Setup {
            how,
            label,
            settings,
            endpoints: rp::Endpoints::from_env(),
            rpk: RpkLocation::local(),
        }))
    }
}

struct Setup {
    how: SetupInput,
    label: String,
    settings: RedpandaSettings,
    endpoints: rp::Endpoints,
    rpk: RpkLocation,
}

/// An organization rpk is logged in to, for pickers (`kaf provider add
/// redpanda-cloud` on a terminal).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct RpkOrg {
    pub id: String,
    pub name: String,
    /// rpk's current login (`rpk cloud login` switches it).
    pub current: bool,
}

/// The organizations of rpk's logins in `path`, current first.
pub fn rpk_orgs(path: &std::path::Path) -> std::result::Result<Vec<RpkOrg>, String> {
    rp::RpkConfig::load(path)
        .map(|c| orgs_of(&c))
        .map_err(|e| e.to_string())
}

/// Identities only: tokens are never read here.
fn orgs_of(cfg: &rp::RpkConfig) -> Vec<RpkOrg> {
    let current = cfg.current_org_id().map(str::to_string);
    let mut orgs: Vec<RpkOrg> = Vec::new();
    for a in cfg.auths() {
        if a.org_id.is_empty() || orgs.iter().any(|o| o.id == a.org_id) {
            continue;
        }
        orgs.push(RpkOrg {
            current: current.as_deref() == Some(a.org_id.as_str()),
            id: a.org_id.clone(),
            name: a.organization.clone(),
        });
    }
    orgs.sort_by_key(|o| !o.current);
    orgs
}

impl Setup {
    /// The org of rpk's login: `org` (ID or name) or `org-id` if given, else
    /// rpk's current login, else the only org rpk is logged in to.
    fn rpk_org(&self) -> Result<String> {
        let path = self
            .rpk
            .config
            .as_deref()
            .ok_or_else(|| backend(&self.label, rp::Error::NoConfigDir))?;
        let missing = |e: rp::Error| match e {
            rp::Error::RpkConfigMissing { .. } => backend(
                &self.label,
                format!("{e}; run `rpk cloud login` first (kaf reuses rpk's login)"),
            ),
            e => backend(&self.label, e),
        };
        let cfg = rp::RpkConfig::load(path).map_err(missing)?;
        let orgs = orgs_of(&cfg);
        let list = || {
            orgs.iter()
                .map(|o| format!("{} ({})", o.name, o.id))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let want = self
            .how
            .settings
            .get("org")
            .and_then(Value::as_str)
            .or(self.settings.org_id.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty());
        if let Some(want) = want {
            if let Some(o) = orgs.iter().find(|o| o.id == want) {
                return Ok(o.id.clone());
            }
            let named: Vec<&RpkOrg> = orgs
                .iter()
                .filter(|o| o.name.eq_ignore_ascii_case(want))
                .collect();
            return match named.as_slice() {
                [one] => Ok(one.id.clone()),
                [] => Err(backend(
                    &self.label,
                    format!(
                        "rpk has no login for organization {want:?}; log in with `rpk cloud login` (logged in to: {})",
                        if orgs.is_empty() {
                            "none".into()
                        } else {
                            list()
                        }
                    ),
                )),
                many => Err(Error::Settings {
                    provider: self.label.clone(),
                    message: format!(
                        "several organizations are named {want:?}; pass --org with the ID: {}",
                        many.iter()
                            .map(|o| o.id.as_str())
                            .collect::<Vec<_>>()
                            .join(", ")
                    ),
                }),
            };
        }
        if let Some(id) = cfg.current_org_id() {
            return Ok(id.to_string());
        }
        match orgs.as_slice() {
            [one] => Ok(one.id.clone()),
            [] => Err(backend(
                &self.label,
                format!(
                    "{} has no Redpanda Cloud login; run `rpk cloud login` first",
                    path.display()
                ),
            )),
            _ => Err(Error::Settings {
                provider: self.label.clone(),
                message: format!(
                    "rpk is logged in to several organizations; pick one with --org ID or NAME: {}",
                    list()
                ),
            }),
        }
    }

    async fn run(&self) -> Result<ProviderConfig> {
        let org_id = self.rpk_org()?;
        let tokens = rp::CloudTokens::new(rp::Settings {
            name: self.label.clone(),
            org_id: Some(org_id),
            login: self.rpk.login(&self.label)?,
            endpoints: self.endpoints.clone(),
        })
        .map_err(|e| backend(&self.label, e))?;
        let org = tokens
            .organization()
            .await
            .map_err(|e| backend(&self.label, e))?;
        let mut settings = self.how.settings.clone();
        settings.remove("org");
        settings.insert("org-id".into(), org.id.clone().into());
        if !org.name.is_empty() {
            settings.insert("org-name".into(), org.name.clone().into());
        }
        settings.insert("login".into(), "rpk".into());
        let name = self.how.name.clone().unwrap_or_else(|| {
            slug(if org.name.is_empty() {
                &org.id
            } else {
                &org.name
            })
        });
        Ok(ProviderConfig {
            name,
            type_id: TYPE_ID.into(),
            settings,
        })
    }
}

impl LoginFlow for Setup {
    fn start(&mut self) -> BoxFuture<'_, Result<LoginStep>> {
        Box::pin(async { Ok(LoginStep::Done(self.run().await?)) })
    }

    fn poll(&mut self) -> BoxFuture<'_, Result<LoginStep>> {
        self.start()
    }
}

/// [`Discovered::detail`] of the redpanda-cloud type.
struct Found(rp::Discovered);

pub struct RedpandaProvider {
    name: String,
    settings: RedpandaSettings,
    org_id: String,
    endpoints: rp::Endpoints,
    rpk: RpkLocation,
    /// Built on first network use.
    tokens: OnceLock<std::result::Result<rp::CloudTokens, String>>,
}

impl RedpandaProvider {
    pub fn new(cfg: &ProviderConfig) -> Result<Self> {
        let settings = RedpandaSettings::parse(&cfg.name, &cfg.settings)?;
        settings.check_login(&cfg.name)?;
        let org_id = settings
            .org_id
            .clone()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Error::Settings {
                provider: cfg.name.clone(),
                message: "org-id is missing; add the provider again with `kaf provider add redpanda-cloud`".into(),
            })?;
        Ok(Self {
            name: cfg.name.clone(),
            settings,
            org_id,
            endpoints: rp::Endpoints::from_env(),
            rpk: RpkLocation::local(),
            tokens: OnceLock::new(),
        })
    }

    fn tokens(&self) -> Result<rp::CloudTokens> {
        self.tokens
            .get_or_init(|| {
                let login = self.rpk.login(&self.name).map_err(|e| e.to_string())?;
                rp::CloudTokens::new(rp::Settings {
                    name: self.name.clone(),
                    org_id: Some(self.org_id.clone()),
                    login,
                    endpoints: self.endpoints.clone(),
                })
                .map_err(|e| e.to_string())
            })
            .clone()
            .map_err(|m| backend(&self.name, m))
    }

    fn control_plane(&self) -> Result<rp::ControlPlane> {
        Ok(rp::ControlPlane::new(self.tokens()?))
    }

    fn identity(&self) -> String {
        match self.settings.org_name.as_deref().filter(|n| !n.is_empty()) {
            Some(n) => format!("org {n} ({}), login rpk", self.org_id),
            None => format!("org {}, login rpk", self.org_id),
        }
    }

    fn discovered(&self, d: rp::Discovered) -> Discovered {
        let path = d.path.join("/");
        let networks: Vec<&str> = d
            .listeners
            .iter()
            .map(|l| network_name(l.network))
            .collect();
        let preferred = preferred_listener(&d, None);
        Discovered {
            provider: self.name.clone(),
            id: d.id.clone(),
            name: format!("{}/{path}", self.name),
            path,
            kind: "serverless".into(),
            state: state_name(d.state).into(),
            network: if networks.is_empty() {
                "-".into()
            } else {
                networks.join(",")
            },
            auth: "cloud-login".into(),
            bootstrap: preferred
                .and_then(|l| l.bootstrap.first().cloned())
                .unwrap_or_default(),
            detail: Arc::new(Found(d)),
        }
    }

    /// The entry for a serverless cluster: SASL_SSL OAUTHBEARER and a bearer
    /// Schema Registry, both with the org's Cloud token (`provider:NAME`).
    fn build(&self, d: &rp::Discovered, default_name: &str, c: &EntryChoice) -> Result<Entry> {
        let path = d.path.join("/");
        if !matches!(c.credentials, EntryCredentials::Auto) {
            return Err(Error::Entry(format!(
                "{path} is a serverless cluster: it authenticates with your Redpanda Cloud login, not a user"
            )));
        }
        let mut notes = Vec::new();
        let listener = preferred_listener(d, c.network.as_deref()).ok_or_else(|| {
            Error::Entry(match &c.network {
                Some(n) => format!(
                    "{path} has no {n} Kafka endpoint; networks: {}",
                    d.listeners
                        .iter()
                        .map(|l| network_name(l.network))
                        .collect::<Vec<_>>()
                        .join(", ")
                ),
                None => format!(
                    "{path} has no Kafka seed brokers yet (state {})",
                    state_name(d.state)
                ),
            })
        })?;
        let network = listener.network;
        if c.network.is_none() && d.listeners.len() > 1 {
            notes.push(format!(
                "{path} is reachable over several networks; using {} (--network to choose)",
                network_name(network)
            ));
        }
        if network == rp::Network::Private {
            notes.push(format!(
                "{path} uses private networking: reach it through a route into its network, e.g. `--via ssh://bastion` (RFC 0007)"
            ));
        }
        if d.state != rp::State::Ready {
            notes.push(format!("{path} is {} right now", state_name(d.state)));
        }
        let registry = d
            .schema_registry
            .iter()
            .find(|e| e.network == network)
            .or(d.schema_registry.first());
        let cluster = serverless_entry(Serverless {
            provider: &self.name,
            name: c.name.as_deref().unwrap_or(default_name),
            brokers: listener.bootstrap.clone(),
            registry: registry.map(|r| r.url.as_str()),
            id: Some(&d.id),
            network: Some(network_name(network)),
        });
        Ok(Entry { cluster, notes })
    }

    async fn cluster_by_source(&self, source: &ClusterSource) -> Result<Option<rp::Discovered>> {
        if source.kind != "serverless" {
            return Err(Error::Entry(format!(
                "{} is a {} cluster; the redpanda-cloud provider manages serverless clusters only",
                source.id, source.kind
            )));
        }
        match self
            .control_plane()?
            .get_serverless_cluster(&source.id)
            .await
        {
            Ok(c) => Ok(Some(rp::Discovered::from_serverless(&c, ""))),
            Err(rp::Error::NotFound { .. }) => Ok(None),
            Err(e) => Err(backend(&self.name, e)),
        }
    }

    /// Offline: rpk's login for the org and its token's expiry, from rpk.yaml.
    fn summary_at(&self, rpk: Option<std::path::PathBuf>, now: i64) -> Summary {
        let mut s = Summary {
            identity: self.identity(),
            login: None,
            expires_at: None,
        };
        let Some(path) = rpk else {
            return s;
        };
        let logins = match rp::RpkConfig::load(&path) {
            Ok(cfg) => cfg.logins(),
            Err(rp::Error::RpkConfigMissing { .. }) => {
                s.login = Some(Login::LoggedOut);
                return s;
            }
            Err(_) => return s,
        };
        let mine: Vec<&rp::RpkLogin> = logins.iter().filter(|l| l.org_id == self.org_id).collect();
        if mine.is_empty() {
            s.login = Some(Login::LoggedOut);
            return s;
        }
        let exp = mine.iter().filter_map(|l| l.expires_at).max();
        s.expires_at = exp.and_then(|e| jiff::Timestamp::from_second(e).ok());
        let valid = exp.is_some_and(|e| e > now + rp::REFRESH_MARGIN_SECS);
        s.login = Some(if valid {
            Login::LoggedIn
        } else {
            Login::Expired
        });
        s
    }
}

/// What a serverless entry is built from.
pub struct Serverless<'a> {
    /// The redpanda-cloud provider whose token the entry uses.
    pub provider: &'a str,
    pub name: &'a str,
    pub brokers: Vec<String>,
    pub registry: Option<&'a str>,
    /// The cluster ID, for `source:`; without one the entry isn't linked.
    pub id: Option<&'a str>,
    pub network: Option<&'a str>,
}

/// A serverless cluster's entry: SASL_SSL OAUTHBEARER and a bearer Schema
/// Registry with the provider's Cloud token (`provider:NAME`), linked to the
/// provider. `clusters import` and `config import rpk` both build it here.
pub fn serverless_entry(s: Serverless<'_>) -> Cluster {
    let reference = format!("{}{}", crate::secret::PROVIDER_PREFIX, s.provider);
    let source = s.id.map(|id| {
        let mut extra = Mapping::new();
        if let Some(n) = s.network {
            extra.insert("network".into(), n.into());
        }
        ClusterSource {
            provider: s.provider.to_string(),
            id: id.to_string(),
            kind: "serverless".into(),
            extra,
        }
    });
    let mut cluster = Cluster {
        name: s.name.to_string(),
        brokers: s.brokers,
        provider: Some(PLATFORM.into()),
        security_protocol: "SASL_SSL".into(),
        sasl: Some(Sasl {
            mechanism: "OAUTHBEARER".into(),
            token: reference.clone(),
            ..Default::default()
        }),
        source,
        ..Default::default()
    };
    if let Some(url) = s.registry {
        cluster.schema_registry_url = url.to_string();
        cluster.schema_registry = Some(SchemaRegistry {
            auth: Some("bearer".into()),
            token: Some(reference),
            ..Default::default()
        });
    }
    cluster
}

fn network_name(n: rp::Network) -> &'static str {
    match n {
        rp::Network::Public => "public",
        rp::Network::Private => "private",
    }
}

fn state_name(s: rp::State) -> &'static str {
    match s {
        rp::State::Ready => "ready",
        rp::State::Creating => "creating",
        rp::State::Upgrading => "upgrading",
        rp::State::Deleting => "deleting",
        rp::State::Failed => "failed",
        rp::State::Suspended => "suspended",
        rp::State::Unknown => "unknown",
    }
}

/// The listener of `network`, else the public one, else the first.
fn preferred_listener<'a>(
    d: &'a rp::Discovered,
    network: Option<&str>,
) -> Option<&'a rp::Listener> {
    match network {
        Some(n) => d.listeners.iter().find(|l| network_name(l.network) == n),
        None => d
            .listeners
            .iter()
            .find(|l| l.network == rp::Network::Public)
            .or(d.listeners.first()),
    }
}

/// Hands out the org's Cloud token for `provider:NAME` (org-checked).
struct Tokens {
    provider: String,
    tokens: std::result::Result<rp::CloudTokens, String>,
}

impl TokenSource for Tokens {
    fn token(&self) -> BoxFuture<'_, std::result::Result<Token, TokenError>> {
        Box::pin(async move {
            let tokens = self
                .tokens
                .as_ref()
                .map_err(|m| TokenError(format!("provider {:?}: {m}", self.provider)))?;
            let t = tokens
                .token()
                .await
                .map_err(|e| TokenError(format!("provider {:?}: {e}", self.provider)))?;
            Ok(Token::new(
                t.expose(),
                jiff::Timestamp::from_second(t.expires_at()).ok(),
            ))
        })
    }
}

impl Provider for RedpandaProvider {
    fn name(&self) -> &str {
        &self.name
    }

    fn type_id(&self) -> &'static str {
        TYPE_ID
    }

    fn summary(&self) -> Summary {
        self.summary_at(self.rpk.config.clone(), jiff::Timestamp::now().as_second())
    }

    fn status(&self) -> BoxFuture<'_, Result<Status>> {
        Box::pin(async move {
            let mut status = Status {
                provider: self.name.clone(),
                type_id: TYPE_ID.into(),
                identity: self.identity(),
                login: Login::LoggedOut,
                expires_at: None,
                reachable: Some(false),
                notes: Vec::new(),
            };
            let tokens = match self.tokens() {
                Ok(t) => t,
                Err(e) => {
                    status.notes.push(e.to_string());
                    return Ok(status);
                }
            };
            match tokens.token().await {
                Ok(t) => {
                    status.login = Login::LoggedIn;
                    status.expires_at = jiff::Timestamp::from_second(t.expires_at()).ok();
                    status.reachable = Some(true);
                    if let Ok(org) = tokens.organization().await
                        && !org.name.is_empty()
                    {
                        status.identity = format!("org {} ({}), login rpk", org.name, org.id);
                    }
                }
                Err(e) => {
                    status.login = match &e {
                        rp::Error::LoginExpired { .. } => Login::Expired,
                        _ => Login::LoggedOut,
                    };
                    status.reachable = match &e {
                        rp::Error::Unavailable { .. } => Some(false),
                        rp::Error::RpkConfigMissing { .. }
                        | rp::Error::RpkOrgNotFound { .. }
                        | rp::Error::RpkNotFound { .. }
                        | rp::Error::RpkFailed { .. }
                        | rp::Error::LoginExpired { .. } => None,
                        _ => Some(true),
                    };
                    status.notes.push(e.to_string());
                }
            }
            Ok(status)
        })
    }

    fn discover(&self) -> BoxFuture<'_, Result<Discovery>> {
        Box::pin(async move {
            let found = self
                .control_plane()?
                .discover()
                .await
                .map_err(|e| backend(&self.name, e))?;
            let mut warnings = found.warnings;
            warnings.push(BY_HAND.to_string());
            Ok(Discovery {
                clusters: found
                    .clusters
                    .into_iter()
                    .map(|d| self.discovered(d))
                    .collect(),
                warnings,
            })
        })
    }

    fn entry(&self, d: &Discovered, choice: &EntryChoice) -> Result<Entry> {
        let Some(Found(rd)) = d.detail.downcast_ref::<Found>() else {
            return Err(Error::Entry(format!(
                "{} was not discovered by a redpanda-cloud provider",
                d.path
            )));
        };
        if d.provider != self.name {
            return Err(Error::Entry(format!(
                "{} was discovered by provider {:?}, not {:?}",
                d.path, d.provider, self.name
            )));
        }
        if choice.listener.is_some() {
            return Err(Error::Entry(
                "Redpanda Cloud clusters have one Kafka endpoint per network; use --network, not --listener".into(),
            ));
        }
        self.build(rd, &d.name, choice)
    }

    fn refresh<'a>(&'a self, saved: &'a Cluster) -> BoxFuture<'a, Result<Refresh>> {
        Box::pin(async move {
            let source = saved.source.as_ref().ok_or_else(|| {
                Error::Entry(format!(
                    "cluster {:?} has no source: block; only imported entries can be refreshed",
                    saved.name
                ))
            })?;
            if source.provider != self.name {
                return Err(Error::Entry(format!(
                    "cluster {:?} comes from provider {:?}, not {:?}",
                    saved.name, source.provider, self.name
                )));
            }
            let Some(d) = self.cluster_by_source(source).await? else {
                return Ok(Refresh::Gone);
            };
            let network = source
                .extra
                .get("network")
                .and_then(Value::as_str)
                .map(str::to_string);
            let choice = EntryChoice {
                name: Some(saved.name.clone()),
                network,
                ..Default::default()
            };
            let fresh = self.build(&d, &saved.name, &choice)?;
            Ok(refreshed(saved, &fresh.cluster))
        })
    }

    fn credentials(&self) -> Option<Arc<dyn TokenSource>> {
        Some(Arc::new(Tokens {
            provider: self.name.clone(),
            tokens: self.tokens().map_err(|e| e.to_string()),
        }))
    }

    fn describe<'a>(&'a self, saved: &'a Cluster) -> BoxFuture<'a, Result<Lookup>> {
        Box::pin(async move {
            let Some(source) = saved.source.as_ref().filter(|s| s.provider == self.name) else {
                return Ok(Lookup::Unknown);
            };
            Ok(match self.cluster_by_source(source).await? {
                Some(d) => Lookup::Exists(Box::new(self.discovered(d))),
                None => Lookup::Gone,
            })
        })
    }
}

#[cfg(test)]
mod tests;
