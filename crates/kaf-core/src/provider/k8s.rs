//! The k8s provider type (RFC 0011 "Kubernetes is the provider; operators
//! are kinds"): one instance per kube context. Strimzi, the Redpanda Operator,
//! Confluent for Kubernetes and plain Services are kinds it discovers, not
//! providers. Entries are exactly those of `kaf config add k8s` plus `source:`.

use std::sync::Arc;

use futures::future::BoxFuture;
use kaf_k8s::{Auth, DiscoveredCluster, KubeContext, Scope, Source};
use serde::{Deserialize, Serialize};
use serde_yaml_ng::{Mapping, Value};

use super::{
    Caps, Delegated, Discovered, Discovery, Entry, EntryChoice, EntryCredentials, Error, Login,
    LoginFlow, Provider, ProviderConfig, ProviderType, Refresh, Result, SetupInput, Status,
    Summary, TokenSource, refreshed,
};
use crate::config::{Cluster, ClusterSource};
use crate::k8s::{Credentials, cluster_entry, select_listener};
use crate::via::Via;

pub const TYPE_ID: &str = "k8s";

/// The type-specific keys of a k8s provider.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct K8sSettings {
    /// Kube context; default the current one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<String>,
    /// Namespaces to discover in; empty = all namespaces.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub namespaces: Vec<String>,
    /// Kinds to discover (`strimzi`, `redpanda`, `confluent`, `service`); empty = all.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub kinds: Vec<String>,
}

impl K8sSettings {
    pub fn parse(name: &str, settings: &Mapping) -> Result<Self> {
        serde_yaml_ng::from_value(Value::Mapping(settings.clone())).map_err(|e| Error::Settings {
            provider: name.to_string(),
            message: e.to_string(),
        })
    }

    fn kinds(&self, name: &str) -> Result<Vec<Source>> {
        self.kinds
            .iter()
            .map(|k| {
                Source::ALL
                    .into_iter()
                    .find(|s| s.as_str() == k)
                    .ok_or_else(|| Error::Settings {
                        provider: name.to_string(),
                        message: format!(
                            "unknown kind {k:?}; kinds: {}",
                            Source::ALL.map(Source::as_str).join(", ")
                        ),
                    })
            })
            .collect()
    }
}

/// The implicit provider of kube context `context`, named after it.
pub(crate) fn implicit(context: &str) -> ProviderConfig {
    let mut settings = Mapping::new();
    settings.insert("context".into(), context.into());
    ProviderConfig {
        name: context.to_string(),
        type_id: TYPE_ID.into(),
        settings,
    }
}

pub struct K8sType;

impl ProviderType for K8sType {
    fn id(&self) -> &'static str {
        TYPE_ID
    }

    fn caps(&self) -> Caps {
        Caps::LOGIN | Caps::DISCOVER | Caps::REFRESH | Caps::ROUTE
    }

    fn open(&self, cfg: &ProviderConfig) -> Result<Box<dyn Provider>> {
        Ok(Box::new(K8sProvider::new(cfg)?))
    }

    /// The login is kubeconfig's: checks that the context exists and returns
    /// the instance at once.
    fn setup(&self, how: SetupInput) -> Result<Box<dyn LoginFlow>> {
        let kube = kaf_k8s::contexts().map_err(|e| Error::Backend {
            provider: label(&how),
            message: e.to_string(),
        })?;
        Ok(Box::new(Delegated(setup_with(how, &kube)?)))
    }
}

/// The name the new provider will get, for errors before it has one.
fn label(how: &SetupInput) -> String {
    how.name
        .clone()
        .or_else(|| {
            how.settings
                .get("context")
                .and_then(|v| v.as_str())
                .map(str::to_string)
        })
        .unwrap_or_else(|| TYPE_ID.into())
}

fn setup_with(how: SetupInput, kube: &kaf_k8s::KubeContexts) -> Result<ProviderConfig> {
    let label = label(&how);
    let mut settings = K8sSettings::parse(&label, &how.settings)?;
    settings.kinds(&label)?;
    let Some(context) = settings.context.clone().or_else(|| kube.current.clone()) else {
        return Err(Error::Settings {
            provider: label,
            message: "no current kube context; pass a context or select one with `kubectl config use-context NAME`".into(),
        });
    };
    if !kube.names.contains(&context) {
        return Err(Error::Settings {
            provider: label,
            message: format!(
                "kube context {context:?} not found; available: {} (see `kubectl config get-contexts`)",
                if kube.names.is_empty() {
                    "none".to_string()
                } else {
                    kube.names.join(", ")
                }
            ),
        });
    }
    settings.context = Some(context.clone());
    let mut out = how.settings;
    if let Ok(Value::Mapping(typed)) = serde_yaml_ng::to_value(&settings) {
        for (k, v) in typed {
            out.insert(k, v);
        }
    }
    Ok(ProviderConfig {
        name: how.name.unwrap_or(context),
        type_id: TYPE_ID.into(),
        settings: out,
    })
}

pub struct K8sProvider {
    name: String,
    settings: K8sSettings,
    kinds: Vec<Source>,
}

impl K8sProvider {
    pub fn new(cfg: &ProviderConfig) -> Result<Self> {
        let settings = K8sSettings::parse(&cfg.name, &cfg.settings)?;
        let kinds = settings.kinds(&cfg.name)?;
        Ok(Self {
            name: cfg.name.clone(),
            settings,
            kinds,
        })
    }

    fn backend(&self, e: impl std::fmt::Display) -> Error {
        Error::Backend {
            provider: self.name.clone(),
            message: e.to_string(),
        }
    }

    /// The configured context, else the current one of the kubeconfig.
    fn context(&self) -> Result<String> {
        if let Some(c) = &self.settings.context {
            return Ok(c.clone());
        }
        kaf_k8s::contexts()
            .map_err(|e| self.backend(e))?
            .current
            .ok_or_else(|| {
                self.backend("no current kube context; set context: or run `kubectl config use-context NAME`")
            })
    }

    async fn connect(&self) -> Result<(String, KubeContext)> {
        let context = self.context()?;
        let kube = self.connect_to(&context).await?;
        Ok((context, kube))
    }

    async fn connect_to(&self, context: &str) -> Result<KubeContext> {
        KubeContext::connect(Some(context), None)
            .await
            .map_err(|e| self.backend(e))
    }

    fn identity(&self) -> String {
        let context = self
            .settings
            .context
            .as_deref()
            .map_or_else(|| "current context".to_string(), |c| format!("context {c}"));
        if self.settings.namespaces.is_empty() {
            format!("{context}, all namespaces")
        } else {
            format!(
                "{context}, namespaces {}",
                self.settings.namespaces.join(", ")
            )
        }
    }

    fn wanted(&self, c: &DiscoveredCluster) -> bool {
        self.kinds.is_empty() || self.kinds.contains(&c.source)
    }

    /// `context` is the kube context it was found in: the entry is routed
    /// through it even if the current context changes in between.
    fn discovered(&self, d: DiscoveredCluster, context: &str) -> Discovered {
        let preferred = d.preferred_listener();
        Discovered {
            provider: self.name.clone(),
            id: source_id(&d),
            path: source_id(&d),
            kind: d.source.as_str().into(),
            state: match d.ready {
                Some(true) => "ready",
                Some(false) => "not-ready",
                None => "unknown",
            }
            .into(),
            network: "cluster".into(),
            auth: preferred.map_or("-", |l| auth_label(&l.auth)).into(),
            bootstrap: preferred.map(|l| l.bootstrap.clone()).unwrap_or_default(),
            name: d.config_name(),
            detail: Arc::new(Found {
                context: context.to_string(),
                cluster: d,
            }),
        }
    }

    fn source(&self, d: &DiscoveredCluster) -> ClusterSource {
        source(&self.name, d)
    }

    fn build(
        &self,
        d: &DiscoveredCluster,
        listener: Option<&str>,
        context: &str,
        name: Option<&str>,
        creds: &Credentials,
    ) -> Result<Entry> {
        let l = select_listener(d, listener).map_err(|e| Error::Entry(e.0))?;
        let mut e = cluster_entry(d, l, context, name, creds).map_err(|e| Error::Entry(e.0))?;
        e.cluster.source = Some(self.source(d));
        Ok(e)
    }

    async fn status_now(&self) -> Status {
        let mut status = Status {
            provider: self.name.clone(),
            type_id: TYPE_ID.into(),
            identity: self.identity(),
            login: Login::Delegated,
            expires_at: None,
            reachable: Some(false),
            notes: Vec::new(),
        };
        match self.connect().await {
            Ok((_, kube)) => match kube.server_version().await {
                Ok(v) => {
                    status.reachable = Some(true);
                    status.notes.push(format!("Kubernetes {v}"));
                }
                Err(e) => status.notes.push(e.to_string()),
            },
            Err(e) => status.notes.push(e.to_string()),
        }
        status
    }

    async fn discover_now(&self) -> Result<Discovery> {
        let (context, kube) = self.connect().await?;
        let scopes: Vec<Scope> = if self.settings.namespaces.is_empty() {
            vec![Scope::All]
        } else {
            self.settings
                .namespaces
                .iter()
                .map(|n| Scope::Namespace(n.clone()))
                .collect()
        };
        let found = discover_in(&kube, &scopes)
            .await
            .map_err(|e| self.backend(e))?;
        Ok(self.discovery(found, &context))
    }

    /// The wanted kinds of a listing, as provider rows.
    fn discovery(&self, found: kaf_k8s::Discovery, context: &str) -> Discovery {
        let mut warnings = found.warnings;
        warnings.dedup();
        Discovery {
            clusters: found
                .clusters
                .into_iter()
                .filter(|c| self.wanted(c))
                .map(|c| self.discovered(c, context))
                .collect(),
            warnings,
        }
    }

    async fn refresh_now(&self, saved: &Cluster) -> Result<Refresh> {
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
        let (ns, name) = source
            .id
            .split_once('/')
            .filter(|(ns, name)| !ns.is_empty() && !name.is_empty())
            .ok_or_else(|| {
                Error::Entry(format!(
                    "cluster {:?}: source id {:?} is not NAMESPACE/NAME",
                    saved.name, source.id
                ))
            })?;
        let context = self.refresh_context(saved)?;
        let kube = self.connect_to(&context).await?;
        let found = discover_in(&kube, &[Scope::Namespace(ns.to_string())])
            .await
            .map_err(|e| self.backend(e))?;
        refresh_from(self, saved, ns, name, &found, &context)
    }

    /// A context-less provider refreshes in the context the entry is routed
    /// through, not whatever context is current now.
    fn refresh_context(&self, saved: &Cluster) -> Result<String> {
        if let Some(c) = &self.settings.context {
            return Ok(c.clone());
        }
        let routed = saved
            .via
            .as_deref()
            .and_then(|v| v.parse::<Via>().ok())
            .and_then(|v| v.kube_context().map(str::to_string));
        match routed {
            Some(c) => Ok(c),
            None => self.context(),
        }
    }

    /// The entry as built today for the same cluster, listener and user. The
    /// saved listener is the one with the saved bootstrap, else one with the
    /// same protocol and authentication (e.g. after a port change).
    fn fresh(&self, d: &DiscoveredCluster, saved: &Cluster, context: &str) -> Result<Entry> {
        let mechanism = saved.sasl.as_ref().map(|s| s.mechanism.as_str());
        let mtls = saved.tls.as_ref().is_some_and(|t| !t.clientfile.is_empty());
        let listener = saved
            .brokers
            .first()
            .and_then(|b| d.listeners.iter().find(|l| &l.bootstrap == b))
            .or_else(|| {
                d.listeners.iter().find(|l| {
                    l.security_protocol() == saved.security_protocol
                        && l.auth.sasl_mechanism() == mechanism
                        && (l.auth == Auth::Tls) == mtls
                })
            })
            .map(|l| l.name.as_str());
        self.build(
            d,
            listener,
            context,
            Some(&saved.name),
            &saved_credentials(d, saved),
        )
    }
}

/// [`Provider::refresh`] on a namespace listing.
fn refresh_from(
    p: &K8sProvider,
    saved: &Cluster,
    ns: &str,
    name: &str,
    found: &kaf_k8s::Discovery,
    context: &str,
) -> Result<Refresh> {
    let kind = saved.source.as_ref().map_or("", |s| s.kind.as_str());
    let Some(d) = found
        .clusters
        .iter()
        .find(|c| c.name == name && (kind.is_empty() || c.source.as_str() == kind))
    else {
        // A partial listing (e.g. a forbidden CRD) can't prove the cluster is gone.
        if found.warnings.is_empty() {
            return Ok(Refresh::Gone);
        }
        return Err(p.backend(format!(
            "cannot tell whether {ns}/{name} still exists: {}",
            found.warnings.join("; ")
        )));
    };
    Ok(refreshed(saved, &p.fresh(d, saved, context)?.cluster))
}

/// The Kafka clusters in `scopes` of `kube`, each once. Clusters of different
/// kinds may share a name (e.g. a Strimzi and a Redpanda cluster). `kaf k8s ls`
/// and the k8s provider's discovery share this.
pub async fn discover_in(
    kube: &KubeContext,
    scopes: &[Scope],
) -> kaf_k8s::Result<kaf_k8s::Discovery> {
    let mut out = kaf_k8s::Discovery::default();
    for scope in scopes {
        merge(&mut out, kaf_k8s::discover(kube, scope).await?);
    }
    Ok(out)
}

fn merge(out: &mut kaf_k8s::Discovery, found: kaf_k8s::Discovery) {
    out.warnings.extend(found.warnings);
    for c in found.clusters {
        let seen = |d: &DiscoveredCluster| {
            d.namespace == c.namespace && d.name == c.name && d.source == c.source
        };
        if !out.clusters.iter().any(seen) {
            out.clusters.push(c);
        }
    }
}

/// The `source:` block of an entry built for `d` by provider `provider`; for
/// the implicit provider of a kube context, `provider` is the context name.
pub fn source(provider: &str, d: &DiscoveredCluster) -> ClusterSource {
    ClusterSource {
        provider: provider.to_string(),
        id: source_id(d),
        kind: d.source.as_str().into(),
        extra: Mapping::new(),
    }
}

/// The provider an entry for a cluster in namespace `namespace` of kube
/// context `context` belongs to, as `clusters import` would pick it: a
/// configured k8s provider of that context, or one without `context:` while
/// it is the current context, that discovers in the namespace; else the
/// implicit provider named after the context. `None` when that name is
/// taken by another provider.
pub fn provider_for_context(
    config: &crate::config::Config,
    context: &str,
    namespace: &str,
) -> Option<String> {
    let current = kaf_k8s::contexts().ok().and_then(|k| k.current);
    provider_for_context_with(config, context, namespace, current.as_deref())
}

fn provider_for_context_with(
    config: &crate::config::Config,
    context: &str,
    namespace: &str,
    current: Option<&str>,
) -> Option<String> {
    let k8s = || {
        config
            .providers
            .iter()
            .filter(|p| p.type_id == TYPE_ID)
            .filter_map(|p| {
                K8sSettings::parse(&p.name, &p.settings)
                    .ok()
                    .map(|s| (p.name.clone(), s))
            })
            .filter(|(_, s)| s.namespaces.is_empty() || s.namespaces.iter().any(|n| n == namespace))
    };
    k8s()
        .find(|(_, s)| s.context.as_deref() == Some(context))
        .or_else(|| k8s().find(|(_, s)| s.context.is_none() && current == Some(context)))
        .map(|(name, _)| name)
        .or_else(|| {
            config
                .provider(context)
                .is_none()
                .then(|| context.to_string())
        })
}

/// The `source:` block of an entry `config add k8s` or the wizard builds for
/// `d` in kube context `context` ([`provider_for_context`]); `None` leaves
/// the entry unlinked.
pub fn link(
    config: &crate::config::Config,
    context: &str,
    d: &DiscoveredCluster,
) -> Option<ClusterSource> {
    provider_for_context(config, context, &d.namespace).map(|p| source(&p, d))
}

/// [`Discovered::detail`] of the k8s type.
struct Found {
    context: String,
    cluster: DiscoveredCluster,
}

fn source_id(d: &DiscoveredCluster) -> String {
    format!("{}/{}", d.namespace, d.name)
}

fn auth_label(a: &Auth) -> &str {
    match a {
        Auth::ScramSha256 | Auth::ScramSha512 => "scram",
        Auth::Tls => "mtls",
        other => other.as_str(),
    }
}

/// The credentials a saved entry uses, as a user resource when one matches.
fn saved_credentials(d: &DiscoveredCluster, saved: &Cluster) -> Credentials {
    if let Some(s) = saved.sasl.as_ref().filter(|s| !s.username.is_empty()) {
        let user = d.users.iter().find(|u| {
            u.username == s.username
                && u.password
                    .as_ref()
                    .is_some_and(|p| p.to_string() == s.password)
        });
        return match user {
            Some(u) => Credentials::User(u.name.clone()),
            None => Credentials::Password {
                username: s.username.clone(),
                password: s.password.clone(),
            },
        };
    }
    let cert = saved
        .tls
        .as_ref()
        .map(|t| t.clientfile.as_str())
        .unwrap_or_default();
    if !cert.is_empty()
        && let Some(u) = d.users.iter().find(|u| {
            u.certificate
                .as_ref()
                .is_some_and(|c| c.to_string() == cert)
        })
    {
        return Credentials::User(u.name.clone());
    }
    Credentials::Auto
}

impl Provider for K8sProvider {
    fn name(&self) -> &str {
        &self.name
    }

    fn type_id(&self) -> &'static str {
        TYPE_ID
    }

    fn status(&self) -> BoxFuture<'_, Result<Status>> {
        Box::pin(async { Ok(self.status_now().await) })
    }

    fn discover(&self) -> BoxFuture<'_, Result<Discovery>> {
        Box::pin(self.discover_now())
    }

    fn entry(&self, d: &Discovered, choice: &EntryChoice) -> Result<Entry> {
        let Some(Found {
            context,
            cluster: dc,
        }) = d.detail.downcast_ref::<Found>()
        else {
            return Err(Error::Entry(format!(
                "{} was not discovered by a k8s provider",
                d.path
            )));
        };
        if d.provider != self.name {
            return Err(Error::Entry(format!(
                "{} was discovered by provider {:?}, not {:?}",
                d.path, d.provider, self.name
            )));
        }
        if let Some(n) = &choice.network {
            return Err(Error::Entry(format!(
                "k8s clusters are reached through the Kubernetes API (k8s://); network {n:?} does not apply"
            )));
        }
        let auto = choice.credentials == EntryCredentials::Auto;
        let creds = match &choice.credentials {
            EntryCredentials::Auto => Credentials::Auto,
            EntryCredentials::User(u) => Credentials::User(u.clone()),
            EntryCredentials::Password { username, password } => Credentials::Password {
                username: username.clone(),
                password: password.clone(),
            },
        };
        self.build(
            dc,
            choice.listener.as_deref(),
            context,
            choice.name.as_deref(),
            &creds,
        )
        .map_err(|e| {
            let missing = auto
                .then(|| select_listener(dc, choice.listener.as_deref()).ok())
                .flatten()
                .and_then(|l| crate::k8s::missing_credentials(dc, l));
            match (e, missing) {
                (Error::Entry(message), Some(missing)) => Error::Credentials { message, missing },
                (e, _) => e,
            }
        })
    }

    fn refresh<'a>(&'a self, saved: &'a Cluster) -> BoxFuture<'a, Result<Refresh>> {
        Box::pin(self.refresh_now(saved))
    }

    fn credentials(&self) -> Option<Arc<dyn TokenSource>> {
        None
    }

    fn summary(&self) -> Summary {
        Summary {
            identity: self.identity(),
            login: Some(Login::Delegated),
            expires_at: None,
        }
    }
}

#[cfg(test)]
mod tests;
