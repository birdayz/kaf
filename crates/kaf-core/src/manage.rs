//! Cluster and provider management off the UI thread, for the TUI and the
//! desktop app (RFC 0011 "TUI and desktop"): discovery, imports, provider and
//! cluster changes, and watching the config file. Jobs that change the config
//! run one at a time. Each re-reads the file, changes it with the onboarding
//! and provider APIs, and saves only if the file is still as read: a config
//! another kaf process saved meanwhile is never overwritten with an older copy.
//! Front ends get [`Event`]s on a channel and supply their wording ([`Words`])
//! and connectivity check ([`Check`]).

use std::collections::HashMap;
use std::hash::{Hash, Hasher};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use futures::future::BoxFuture;
use serde_yaml_ng::Mapping;
#[cfg(test)]
use serde_yaml_ng::Value;
use tokio::runtime::Handle;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::task::JoinHandle;

use crate::config::{Cluster, Config, ConfigError, ConfigPath, ProviderConfig};
use crate::onboarding::{self, AddOptions, AuthInput, Imported, SecretStore, Stored};
use crate::provider::suggest::{self, Suggestion, Suggestions};
use crate::provider::{
    self, Caps, Discovered, EntryChoice, EntryCredentials, Error as ProviderError, Login,
    LoginStep, Missing, Outcome as SyncOutcome, Registry, SetupInput, SyncScope,
};
use crate::sr_probe::ProbeOptions;

pub mod input;
pub mod view;

/// A failed job or discovery, with what to do about it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    pub message: String,
    pub hints: Vec<String>,
}

impl Failure {
    pub fn error(message: impl Into<String>, hints: Vec<String>) -> Self {
        Self {
            message: message.into(),
            hints,
        }
    }
}

/// A provider instance as the front ends list it.
#[derive(Clone, Debug, PartialEq)]
pub struct ProviderRow {
    pub name: String,
    pub type_id: String,
    /// Not in the config: the current kube context while no k8s provider is.
    pub implicit: bool,
    pub identity: String,
    pub login: Option<Login>,
    pub expires: Option<String>,
    pub caps: Caps,
    /// The configured settings (empty for implicit providers).
    pub settings: Mapping,
}

/// How a front end names its actions in hints, e.g. "press r" in the TUI.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Words {
    /// The front end, e.g. "kaf ui".
    pub app: &'static str,
    /// Runs a provider's discovery again, lower case: "press r".
    pub refresh: &'static str,
    /// Logs in to the provider again: "P, then L".
    pub login: &'static str,
    /// Edits the provider: "P, then e".
    pub edit_provider: &'static str,
    /// Where providers are edited and removed: "P".
    pub providers: &'static str,
    /// Removes a cluster entry: "d removes it".
    pub remove_cluster: &'static str,
}

/// Upper-cases the first letter.
fn sentence(s: &str) -> String {
    let mut c = s.chars();
    c.next()
        .map(|f| f.to_uppercase().chain(c).collect())
        .unwrap_or_default()
}

/// How long one provider's discovery may take.
pub const DISCOVER_TIMEOUT: Duration = Duration::from_secs(20);
/// How often the config file is checked for changes by another process.
pub const WATCH_INTERVAL: Duration = Duration::from_secs(1);
/// How long a browser login may stay pending.
const LOGIN_TIMEOUT: Duration = Duration::from_secs(600);

/// A discovered cluster within its provider (`source.kind` + `source.id`).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct DiscKey {
    pub kind: String,
    pub id: String,
}

impl DiscKey {
    pub fn of(d: &Discovered) -> Self {
        Self {
            kind: d.kind.clone(),
            id: d.id.clone(),
        }
    }
}

/// A cluster added by hand (`kaf clusters add NAME -b ...`).
#[derive(Clone, Default, PartialEq, Eq)]
pub struct ClusterSpec {
    pub name: String,
    pub brokers: Vec<String>,
    pub security_protocol: Option<String>,
    pub mechanism: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub schema_registry: Option<String>,
    pub read_only: bool,
}

impl std::fmt::Debug for ClusterSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterSpec")
            .field("name", &self.name)
            .field("brokers", &self.brokers)
            .field("mechanism", &self.mechanism)
            .field("username", &self.username)
            .finish_non_exhaustive()
    }
}

/// Changes to one entry; `None` keeps the field as it is in the file.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct ClusterEdit {
    pub name: Option<String>,
    pub brokers: Option<Vec<String>>,
    pub schema_registry_url: Option<String>,
    /// `Some(None)` removes the color.
    pub color: Option<Option<String>>,
    pub read_only: Option<bool>,
    pub username: Option<String>,
    pub password: Option<String>,
}

impl std::fmt::Debug for ClusterEdit {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClusterEdit")
            .field("name", &self.name)
            .field("brokers", &self.brokers)
            .field("read_only", &self.read_only)
            .field("color", &self.color)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .finish_non_exhaustive()
    }
}

/// Which entries a sync refreshes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SyncTarget {
    Cluster(String),
    Provider(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    /// Read local identities without contacting providers.
    Suggest,
    /// Lists the providers, then discovers every provider
    /// (or only `only`); results arrive one provider at a time.
    Discover {
        only: Option<String>,
    },
    Import {
        provider: String,
        clusters: Vec<DiscKey>,
        creds: EntryCredentials,
    },
    /// Check a local identity and list its clusters without writing the config.
    PreviewProvider {
        type_id: String,
        name: Option<String>,
        settings: Mapping,
    },
    /// Save exactly the provider checked by this preview job.
    SavePreview {
        preview: u64,
    },
    AddProvider {
        type_id: String,
        name: Option<String>,
        settings: Mapping,
    },
    EditProvider {
        name: String,
        new_name: String,
        settings: Mapping,
    },
    RemoveProvider {
        name: String,
        with_clusters: bool,
    },
    Login {
        name: String,
    },
    /// Validate and connect without saving the cluster or storing its secrets.
    TestCluster(ClusterSpec),
    AddCluster(ClusterSpec),
    EditCluster {
        name: String,
        edit: ClusterEdit,
    },
    RemoveCluster {
        name: String,
    },
    Sync(SyncTarget),
}

/// A request to the manager. `id` comes back with the answer, so it reaches
/// only the form that sent it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Job {
    pub id: u64,
    pub op: Op,
}

/// What a finished job did, for a toast.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Done {
    pub message: String,
    /// Warnings and skipped clusters.
    pub notes: Vec<String>,
    /// The entry to select (an imported, added or renamed cluster).
    pub select: Option<String>,
    /// An entry that was renamed: (old, new).
    pub renamed: Option<(String, String)>,
}

/// What a provider's discovery found.
#[derive(Clone, Debug, Default)]
pub struct Found {
    pub clusters: Vec<Discovered>,
    pub warnings: Vec<String>,
}

/// Read-only checks of the draft in an add form.
#[derive(Debug)]
pub enum Tested {
    Cluster(String),
    Provider { name: String, found: Found },
}

#[derive(Debug)]
pub enum Event {
    /// The config as it is on disk now; `reloaded`: another process changed it.
    Config {
        config: Arc<Config>,
        reloaded: bool,
    },
    /// The file changed but is not valid; the last good config stays.
    ConfigInvalid(String),
    /// Configured providers, plus the implicit current context if enabled.
    Providers(Vec<ProviderRow>),
    Suggestions(Vec<Suggestion>, Vec<String>),
    Discovering(String),
    Discovered(String, Result<Found, Failure>),
    Tested(u64, Result<Tested, Failure>),
    Done(u64, Result<Done, Failure>),
    /// An import lacks credentials: ask for `missing`, then import again.
    NeedsCredentials {
        id: u64,
        provider: String,
        key: DiscKey,
        path: String,
        missing: Missing,
    },
    /// The connectivity check after an import or add.
    Checked {
        cluster: String,
        result: Result<String, String>,
        elapsed: Duration,
    },
    /// A browser login is waiting for the user.
    LoginPending {
        provider: String,
        url: String,
        code: String,
    },
}

/// What the machine knows: kube contexts and provider suggestions.
pub trait Local: Send + Sync {
    fn kube(&self) -> kaf_k8s::KubeContexts;
    fn suggestions(&self, config: &Config) -> Suggestions;
}

/// The user's kubeconfig, rpk.yaml and AWS config.
pub struct System;

impl Local for System {
    fn kube(&self) -> kaf_k8s::KubeContexts {
        kaf_k8s::contexts().unwrap_or_default()
    }

    fn suggestions(&self, config: &Config) -> Suggestions {
        suggest::suggest(config)
    }
}

/// The connectivity check: a summary such as "3 brokers, 12 topics", or why
/// it failed.
pub trait Check: Send + Sync {
    /// `config` gives the providers behind `provider:NAME` references.
    fn check(
        &self,
        config: Arc<Config>,
        cluster: Cluster,
    ) -> BoxFuture<'static, Result<String, String>>;
}

/// "3 brokers, 12 topics", or why the check failed.
pub fn check_summary<E: std::fmt::Display>(
    checked: onboarding::Checked<E>,
) -> Result<String, String> {
    let plural = |n: usize| if n == 1 { "" } else { "s" };
    match checked.result {
        Ok(c) => Ok(format!(
            "{} broker{}, {} topic{}",
            c.brokers,
            plural(c.brokers),
            c.topics,
            plural(c.topics)
        )),
        Err(onboarding::CheckError::Connect(e)) => Err(e.to_string()),
        Err(e) => Err(e.to_string()),
    }
}

pub struct Env {
    pub at: ConfigPath,
    pub registry: Arc<Registry>,
    pub local: Arc<dyn Local>,
    pub check: Arc<dyn Check>,
    /// Look for a Schema Registry next to new entries (like `config add`).
    pub probe: Option<ProbeOptions>,
    pub secret_store: SecretStore,
    pub discover_timeout: Duration,
    /// During discovery also read local suggestions and include the implicit
    /// current kube context. Otherwise only `Suggest` reads local identities.
    pub auto_detect_local: bool,
    pub words: Words,
    /// Runs right before each stale-file check (tests change the file there).
    #[doc(hidden)]
    pub before_check: Option<Arc<dyn Fn() + Send + Sync>>,
}

impl Env {
    /// The built-in provider types, the user's local files and the OS keychain.
    pub fn system(at: ConfigPath, check: Arc<dyn Check>, words: Words) -> Self {
        Self {
            at,
            registry: Arc::new(Registry::builtin()),
            local: Arc::new(System),
            check,
            probe: Some(ProbeOptions::default()),
            secret_store: SecretStore::Auto,
            discover_timeout: DISCOVER_TIMEOUT,
            auto_detect_local: true,
            words,
            before_check: None,
        }
    }
}

/// The running manager. Dropping it stops its work.
pub struct Manager {
    jobs: UnboundedSender<Job>,
    task: JoinHandle<()>,
}

impl Manager {
    /// `config` is what the UI shows; the manager reloads it when the file differs.
    pub fn spawn(rt: &Handle, env: Env, config: Arc<Config>, out: UnboundedSender<Event>) -> Self {
        let (jobs, rx) = unbounded_channel();
        let worker = Worker::new(env, config, out);
        let task = rt.spawn(worker.run(rx));
        Self { jobs, task }
    }

    pub fn send(&self, job: Job) {
        let _ = self.jobs.send(job);
    }

    /// Where jobs go, for a front end that sends from elsewhere.
    pub fn jobs(&self) -> UnboundedSender<Job> {
        self.jobs.clone()
    }
}

impl Drop for Manager {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// What identifies a version of the config file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Stamp {
    modified: Option<SystemTime>,
    len: u64,
    hash: u64,
}

fn stat(at: &ConfigPath) -> Option<(Option<SystemTime>, u64)> {
    let m = std::fs::metadata(&at.path).ok()?;
    Some((m.modified().ok(), m.len()))
}

fn hash(text: &str) -> u64 {
    let mut h = std::collections::hash_map::DefaultHasher::new();
    text.hash(&mut h);
    h.finish()
}

/// The config file and its stamp; a missing default config is empty.
fn read(at: &ConfigPath) -> Result<(Config, Option<Stamp>), String> {
    let meta = stat(at);
    let text = match std::fs::read_to_string(&at.path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound && !at.explicit => {
            return Ok((Config::default(), None));
        }
        Err(e) => return Err(format!("cannot read {}: {e}", at.path.display())),
    };
    let config =
        Config::parse(&text).map_err(|e| format!("invalid config {}: {e}", at.path.display()))?;
    Ok((
        config,
        meta.map(|(modified, len)| Stamp {
            modified,
            len,
            hash: hash(&text),
        }),
    ))
}

type Cache = Arc<Mutex<HashMap<String, (u64, Vec<Discovered>)>>>;

struct Worker {
    env: Arc<Env>,
    out: UnboundedSender<Event>,
    config: Arc<Config>,
    stamp: Option<Stamp>,
    /// The last discovery per provider, with its generation.
    found: Cache,
    /// A preview has its own results, never visible to imports until saved.
    preview: Option<Preview>,
    generation: u64,
    /// The file is invalid in this version; said once.
    invalid: Option<(Option<SystemTime>, u64)>,
}

struct Preview {
    id: u64,
    task: JoinHandle<Option<(ProviderConfig, Found)>>,
}

// A newer test replaces the old job. Dropping the manager also cancels it.
impl Drop for Preview {
    fn drop(&mut self) {
        self.task.abort();
    }
}

async fn discover_one(
    registry: &Registry,
    cfg: &ProviderConfig,
    timeout: Duration,
) -> Result<Found, String> {
    let provider = registry.open(cfg).map_err(|e| e.to_string())?;
    let d = tokio::time::timeout(timeout, provider.discover())
        .await
        .map_err(|_| format!("no answer within {}s", timeout.as_secs()))?
        .map_err(|e| e.to_string())?;
    Ok(Found {
        clusters: d.clusters,
        warnings: d.warnings,
    })
}

fn failure(e: impl std::fmt::Display) -> Failure {
    Failure::error(e.to_string(), Vec::new())
}

impl Worker {
    fn new(env: Env, config: Arc<Config>, out: UnboundedSender<Event>) -> Self {
        Self {
            env: Arc::new(env),
            out,
            config,
            stamp: None,
            found: Arc::default(),
            preview: None,
            generation: 0,
            invalid: None,
        }
    }

    fn send(&self, e: Event) {
        let _ = self.out.send(e);
    }

    async fn run(mut self, mut jobs: UnboundedReceiver<Job>) {
        self.start();
        let mut tick = tokio::time::interval(WATCH_INTERVAL);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                job = jobs.recv() => match job {
                    Some(job) => self.handle(job).await,
                    None => return,
                },
                _ = tick.tick() => self.watch(),
            }
        }
    }

    /// Takes the file as it is now; tells the UI only if it differs from
    /// what the UI was started with.
    fn start(&mut self) {
        match read(&self.env.at) {
            Ok((config, stamp)) => {
                self.stamp = stamp;
                let same = serde_yaml_ng::to_string(&config).ok()
                    == serde_yaml_ng::to_string(&*self.config).ok();
                if !same {
                    self.config = Arc::new(config);
                    self.send(Event::Config {
                        config: self.config.clone(),
                        reloaded: true,
                    });
                }
            }
            Err(_) => {
                let _ = self.reload();
            }
        }
    }

    /// Reloads the config when the file changed since it was last read.
    fn watch(&mut self) {
        let now = stat(&self.env.at);
        let known = self.stamp.map(|s| (s.modified, s.len));
        if now == known || (now.is_some() && now == self.invalid) {
            return;
        }
        let _ = self.reload();
    }

    /// Reads the file; sends the config if it differs from the last one.
    fn reload(&mut self) -> Result<(), Failure> {
        match read(&self.env.at) {
            Ok((config, stamp)) => {
                self.invalid = None;
                let changed = stamp.map(|s| s.hash) != self.stamp.map(|s| s.hash);
                self.stamp = stamp;
                if changed {
                    self.config = Arc::new(config);
                    self.send(Event::Config {
                        config: self.config.clone(),
                        reloaded: true,
                    });
                }
                Ok(())
            }
            Err(e) => {
                let now = stat(&self.env.at);
                if self.invalid != now {
                    self.invalid = now;
                    self.send(Event::ConfigInvalid(e.clone()));
                }
                Err(Failure::error(
                    e,
                    vec![format!(
                        "Fix the file (or run `kaf config edit`); {} keeps the last valid config.",
                        self.env.words.app
                    )],
                ))
            }
        }
    }

    /// The config as on disk now, for a change.
    fn fresh(&mut self) -> Result<Config, Failure> {
        self.reload()?;
        Ok((*self.config).clone())
    }

    /// After a save: remember the file as written and tell the UI.
    fn saved(&mut self, config: Config) {
        self.stamp = read(&self.env.at).ok().and_then(|(_, s)| s);
        self.config = Arc::new(config);
        self.send(Event::Config {
            config: self.config.clone(),
            reloaded: false,
        });
    }

    /// A check that the file is still as `fresh` read it, for right before
    /// a save.
    fn unchanged(&self) -> impl Fn() -> Result<(), ConfigError> + Send + Sync + use<> {
        let path = self.env.at.path.clone();
        let expect = self.stamp.map(|s| s.hash);
        let hook = self.env.before_check.clone();
        move || {
            if let Some(h) = &hook {
                h();
            }
            let now = std::fs::read_to_string(&path).ok().map(|t| hash(&t));
            if now == expect {
                Ok(())
            } else {
                Err(ConfigError::Changed { path: path.clone() })
            }
        }
    }

    /// Why a change was not saved; reloads the file, which changed or is
    /// not what the change expected.
    fn not_saved(&mut self, e: &dyn std::fmt::Display, changed: bool) -> Failure {
        let _ = self.reload();
        let hints = if changed {
            vec![format!(
                "{} reloaded it: check the change and try again.",
                self.env.words.app
            )]
        } else {
            Vec::new()
        };
        Failure::error(e.to_string(), hints)
    }

    /// Saves `config` unless the file changed since `fresh` read it.
    fn save(&mut self, config: Config) -> Result<(), Failure> {
        let result = (self.unchanged())().and_then(|()| config.save(&self.env.at));
        if let Err(e) = result {
            return Err(self.not_saved(&e, matches!(e, ConfigError::Changed { .. })));
        }
        self.saved(config);
        Ok(())
    }

    /// Stores a new SASL password of entry `name` like `config add` does
    /// (only that field). Returns the value to save (a keychain reference, or
    /// the password when there is no keychain), how it was stored, and what
    /// puts the keychain back unless kept.
    fn store_password(
        &self,
        name: &str,
        password: &str,
    ) -> Result<(String, Stored, onboarding::SecretUndo), Failure> {
        let mut only = Cluster {
            name: name.to_string(),
            sasl: Some(crate::config::Sasl {
                password: password.to_string(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let (s, undo) = onboarding::store_secrets_undoable(&mut only, self.env.secret_store)
            .map_err(failure)?;
        let value = only.sasl.map(|s| s.password).unwrap_or_default();
        Ok((value, s, undo))
    }

    async fn handle(&mut self, job: Job) {
        let Job { id, op } = job;
        let result = match op {
            Op::Suggest => {
                self.suggest().await;
                return;
            }
            Op::Discover { only } => {
                self.discover(only).await;
                return;
            }
            Op::Import {
                provider,
                clusters,
                creds,
            } => match self.import(id, &provider, &clusters, creds).await {
                Ok(Some(done)) => Ok(done),
                Ok(None) => return,
                Err(f) => Err(f),
            },
            Op::PreviewProvider {
                type_id,
                name,
                settings,
            } => {
                self.preview(id, type_id, name, settings);
                return;
            }
            Op::SavePreview { preview } => self.save_preview(preview).await,
            Op::AddProvider {
                type_id,
                name,
                settings,
            } => self.add_provider(&type_id, name, settings).await,
            Op::EditProvider {
                name,
                new_name,
                settings,
            } => self.edit_provider(&name, new_name, settings).await,
            Op::RemoveProvider {
                name,
                with_clusters,
            } => self.remove_provider(&name, with_clusters).await,
            Op::Login { name } => self.login(&name).await,
            Op::TestCluster(spec) => {
                self.test_cluster(id, spec);
                return;
            }
            Op::AddCluster(spec) => self.add_cluster(spec).await,
            Op::EditCluster { name, edit } => self.edit_cluster(&name, edit),
            Op::RemoveCluster { name } => self.remove_cluster(&name),
            Op::Sync(target) => self.sync(target).await,
        };
        self.send(Event::Done(id, result));
    }

    fn rows(&self, instances: &[ProviderConfig]) -> Vec<ProviderRow> {
        instances
            .iter()
            .map(|cfg| {
                let summary = self.env.registry.open(cfg).ok().map(|p| p.summary());
                let configured = self.config.provider(&cfg.name).is_some();
                ProviderRow {
                    name: cfg.name.clone(),
                    type_id: cfg.type_id.clone(),
                    implicit: !configured,
                    identity: summary
                        .as_ref()
                        .map_or_else(|| "-".into(), |s| s.identity.clone()),
                    login: summary.as_ref().and_then(|s| s.login),
                    expires: summary.and_then(|s| s.expires_at).map(|t| t.to_string()),
                    caps: self
                        .env
                        .registry
                        .get(&cfg.type_id)
                        .map_or(Caps::NONE, |t| t.caps()),
                    settings: if configured {
                        cfg.settings.clone()
                    } else {
                        Mapping::new()
                    },
                }
            })
            .collect()
    }

    async fn local<T: Send + 'static>(
        &self,
        f: impl FnOnce(&dyn Local, &Config) -> T + Send + 'static,
    ) -> T {
        let local = self.env.local.clone();
        let config = self.config.clone();
        tokio::task::spawn_blocking(move || f(local.as_ref(), &config))
            .await
            .expect("local files reader panicked")
    }

    async fn list_providers(&self) -> Vec<ProviderConfig> {
        let instances = if self.env.auto_detect_local {
            let kube = self.local(|l, _| l.kube()).await;
            provider::instances_with(&self.config, &kube)
        } else {
            self.config.providers.clone()
        };
        self.send(Event::Providers(self.rows(&instances)));
        if self.env.auto_detect_local {
            self.suggest().await;
        }
        instances
    }

    async fn suggest(&self) {
        let suggestions = self.local(|l, c| l.suggestions(c)).await;
        let available: Vec<Suggestion> = suggestions
            .items
            .into_iter()
            .filter(|s| s.available(&self.env.registry))
            .collect();
        self.send(Event::Suggestions(available, suggestions.warnings));
    }

    async fn discover(&mut self, only: Option<String>) {
        let registry = self.env.registry.clone();
        for cfg in self.list_providers().await {
            if only.as_ref().is_some_and(|o| *o != cfg.name)
                || !registry
                    .get(&cfg.type_id)
                    .is_some_and(|t| t.caps().contains(Caps::DISCOVER))
            {
                continue;
            }
            self.generation += 1;
            let generation = self.generation;
            let (registry, found, out) = (registry.clone(), self.found.clone(), self.out.clone());
            let (timeout, words) = (self.env.discover_timeout, self.env.words);
            let name = cfg.name.clone();
            if let Ok(mut f) = found.lock() {
                f.entry(name.clone()).or_default().0 = generation;
            }
            self.send(Event::Discovering(name.clone()));
            tokio::spawn(async move {
                let result = discover_one(&registry, &cfg, timeout)
                    .await
                    .map_err(|e| discover_failure(&cfg, &e, &words));
                let current = match found.lock() {
                    Ok(mut f) => {
                        let slot = f.entry(name.clone()).or_default();
                        let current = slot.0 == generation;
                        if let (true, Ok(found)) = (current, &result) {
                            slot.1 = found.clusters.clone();
                        }
                        current
                    }
                    Err(_) => false,
                };
                // A newer discovery of this provider has started.
                if current {
                    let _ = out.send(Event::Discovered(name, result));
                }
            });
        }
    }

    /// `Ok(None)`: the UI was asked for credentials.
    async fn import(
        &mut self,
        id: u64,
        provider_name: &str,
        keys: &[DiscKey],
        creds: EntryCredentials,
    ) -> Result<Option<Done>, Failure> {
        let kube = if self.env.auto_detect_local && self.config.provider(provider_name).is_none() {
            self.local(|l, _| l.kube()).await
        } else {
            Default::default()
        };
        let again = format!("{} to discover again.", sentence(self.env.words.refresh));
        let cfg = provider::find_with(&self.config, provider_name, || kube).ok_or_else(|| {
            Failure::error(
                format!("provider {provider_name:?} is not configured any more"),
                vec![again.clone()],
            )
        })?;
        let p = self.env.registry.open(&cfg).map_err(failure)?;
        let picks: Vec<Discovered> = {
            let found = self.found.lock().map_err(failure)?;
            let known = found
                .get(provider_name)
                .map(|f| f.1.as_slice())
                .unwrap_or(&[]);
            keys.iter()
                .map(|k| {
                    known
                        .iter()
                        .find(|d| DiscKey::of(d) == *k)
                        .cloned()
                        .ok_or_else(|| {
                            Failure::error(
                                format!("{} was not found by {provider_name} any more", k.id),
                                vec![again.clone()],
                            )
                        })
                })
                .collect::<Result<_, _>>()?
        };
        let choice = EntryChoice {
            credentials: creds,
            ..Default::default()
        };
        let mut imported = Vec::new();
        let mut notes = Vec::new();
        for d in &picks {
            match p.entry(d, &choice) {
                Ok(e) => imported.push(Imported {
                    cluster: e.cluster,
                    warnings: e.notes,
                }),
                Err(ProviderError::Credentials { missing, .. }) if picks.len() == 1 => {
                    self.send(Event::NeedsCredentials {
                        id,
                        provider: provider_name.to_string(),
                        key: DiscKey::of(d),
                        path: d.path.clone(),
                        missing,
                    });
                    return Ok(None);
                }
                Err(e) if picks.len() == 1 => return Err(failure(e)),
                Err(ProviderError::Credentials { .. }) => notes.push(format!(
                    "skipped {}: it needs credentials; import it on its own to enter them",
                    d.path
                )),
                Err(e) => notes.push(format!("skipped {}: {e}", d.path)),
            }
        }
        if imported.is_empty() {
            return Err(Failure::error("nothing imported", notes));
        }
        let fresh: Vec<Cluster> = imported.iter().map(|i| i.cluster.clone()).collect();
        if let Some(dup) = provider::duplicate_name(&fresh) {
            return Err(Failure::error(
                format!(
                    "two of the clusters would be saved as {dup:?} (same path, different kinds)"
                ),
                vec!["Import them one at a time.".into()],
            ));
        }
        let same = |existing: &Cluster| {
            fresh
                .iter()
                .any(|n| n.name == existing.name && provider::same_import(existing, n))
        };
        let mut config = self.fresh()?;
        let unchanged = self.unchanged();
        let opts = AddOptions {
            secret_store: self.env.secret_store,
            probe: self.env.probe.clone(),
            ..Default::default()
        };
        let report = onboarding::import_checked(
            &mut config,
            &self.env.at,
            imported,
            same,
            &opts,
            &unchanged,
        )
        .await;
        let report = match report {
            Ok(r) => r,
            Err(f) => {
                let mut e = self.not_saved(&f.error, changed(&f.error));
                e.hints.extend(skips(&f.report.entries));
                e.hints.extend(notes);
                return Err(e);
            }
        };
        notes.extend(skips(&report.entries));
        for e in &report.entries {
            notes.extend(e.report.warnings.iter().map(|w| format!("{}: {w}", e.name)));
            notes.extend(
                e.report
                    .stored
                    .as_ref()
                    .and_then(|s| inline_note(&e.name, s)),
            );
        }
        self.saved(config);
        let names: Vec<String> = report.added.iter().map(|c| c.name.clone()).collect();
        for c in report.added {
            self.spawn_check(c);
        }
        Ok(Some(Done {
            message: match names.as_slice() {
                [one] => format!("Imported {one}"),
                many => format!("Imported {} clusters", many.len()),
            },
            notes,
            select: names.first().cloned(),
            renamed: None,
        }))
    }

    fn spawn_check(&self, cluster: Cluster) {
        let (check, out) = (self.env.check.clone(), self.out.clone());
        let config = Arc::clone(&self.config);
        tokio::spawn(async move {
            let name = cluster.name.clone();
            let start = Instant::now();
            let result = check.check(config, cluster).await;
            let _ = out.send(Event::Checked {
                cluster: name,
                result,
                elapsed: start.elapsed(),
            });
        });
    }

    /// A slow or unreachable suggestion must not block other jobs or the file watcher.
    fn preview(&mut self, id: u64, type_id: String, name: Option<String>, settings: Mapping) {
        let env = self.env.clone();
        let out = self.out.clone();
        let task = tokio::spawn(async move {
            let check = async {
                let t = env
                    .registry
                    .get(&type_id)
                    .ok_or_else(|| failure(format!("Unknown provider type {type_id}")))?;
                let mut flow = t.setup(SetupInput { name, settings }).map_err(failure)?;
                // Suggestions use an existing local login, never a browser flow.
                let LoginStep::Done(cfg) = flow.start().await.map_err(failure)? else {
                    return Err(failure("Log in to this provider before discovery."));
                };
                Ok(cfg)
            };
            let result = async {
                let cfg = tokio::time::timeout(env.discover_timeout, check)
                    .await
                    .map_err(|_| {
                        failure("Provider login timed out. Check the connection and try again.")
                    })??;
                let found = discover_one(&env.registry, &cfg, env.discover_timeout)
                    .await
                    .map_err(failure)?;
                Ok((cfg, found))
            }
            .await;
            match result {
                Ok((cfg, found)) => {
                    let _ = out.send(Event::Tested(
                        id,
                        Ok(Tested::Provider {
                            name: cfg.name.clone(),
                            found: found.clone(),
                        }),
                    ));
                    Some((cfg, found))
                }
                Err(e) => {
                    let _ = out.send(Event::Tested(id, Err(e)));
                    None
                }
            }
        });
        self.preview = Some(Preview { id, task });
    }

    async fn save_preview(&mut self, id: u64) -> Result<Done, Failure> {
        let stale = || failure("This preview is no longer available. Discover clusters again.");
        let mut preview = self.preview.take_if(|p| p.id == id).ok_or_else(stale)?;
        let (cfg, found) = (&mut preview.task)
            .await
            .map_err(failure)?
            .ok_or_else(stale)?;
        self.save_provider(cfg, Some(found)).await
    }

    async fn save_provider(
        &mut self,
        cfg: ProviderConfig,
        preview: Option<Found>,
    ) -> Result<Done, Failure> {
        let name = cfg.name.clone();
        let mut config = self.fresh()?;
        provider::add(&mut config, &self.env.registry, cfg).map_err(failure)?;
        self.save(config)?;
        if let Some(found) = preview {
            // Publish the results the user reviewed without repeating discovery.
            self.generation += 1;
            if let Ok(mut cache) = self.found.lock() {
                cache.insert(name.clone(), (self.generation, found.clusters.clone()));
            }
            self.list_providers().await;
            self.send(Event::Discovered(name.clone(), Ok(found)));
        } else {
            self.discover(Some(name.clone())).await;
        }
        Ok(Done {
            message: format!("Added provider {name}"),
            ..Default::default()
        })
    }

    async fn add_provider(
        &mut self,
        type_id: &str,
        name: Option<String>,
        settings: Mapping,
    ) -> Result<Done, Failure> {
        let t = self.env.registry.get(type_id).ok_or_else(|| {
            failure(format!(
                "provider type {type_id:?} is not built into this kaf"
            ))
        })?;
        let flow = t.setup(SetupInput { name, settings }).map_err(failure)?;
        let cfg = self.drive(type_id, flow).await?;
        self.save_provider(cfg, None).await
    }

    /// Runs a login to its end; browser logins are shown to the user.
    async fn drive(
        &self,
        provider_name: &str,
        mut flow: Box<dyn provider::LoginFlow>,
    ) -> Result<ProviderConfig, Failure> {
        let start = Instant::now();
        let mut step = flow.start().await.map_err(failure)?;
        let mut shown = false;
        loop {
            match step {
                LoginStep::Done(cfg) => return Ok(cfg),
                LoginStep::Pending(code) => {
                    if !shown {
                        self.send(Event::LoginPending {
                            provider: provider_name.to_string(),
                            url: code.verification_url.clone(),
                            code: code.user_code.clone(),
                        });
                        shown = true;
                    }
                    if start.elapsed() > LOGIN_TIMEOUT {
                        return Err(failure("the login was not confirmed in time"));
                    }
                    tokio::time::sleep(code.poll_interval).await;
                    step = flow.poll().await.map_err(failure)?;
                }
            }
        }
    }

    async fn login(&mut self, name: &str) -> Result<Done, Failure> {
        let cfg = self
            .config
            .provider(name)
            .cloned()
            .ok_or_else(|| failure(format!("provider {name:?} is not configured")))?;
        let t =
            self.env.registry.get(&cfg.type_id).ok_or_else(|| {
                failure(format!("provider type {:?} is not built in", cfg.type_id))
            })?;
        let flow = t
            .setup(SetupInput {
                name: Some(cfg.name.clone()),
                settings: cfg.settings.clone(),
            })
            .map_err(failure)?;
        let next = self.drive(name, flow).await?;
        let mut config = self.fresh()?;
        provider::update(&mut config, &self.env.registry, name, |p| {
            p.settings = next.settings
        })
        .map_err(failure)?;
        self.save(config)?;
        self.discover(Some(name.to_string())).await;
        Ok(Done {
            message: format!("Logged in to {name}"),
            ..Default::default()
        })
    }

    async fn edit_provider(
        &mut self,
        name: &str,
        new_name: String,
        settings: Mapping,
    ) -> Result<Done, Failure> {
        let mut config = self.fresh()?;
        let moved = provider::update(&mut config, &self.env.registry, name, |p| {
            p.name = new_name.clone();
            p.settings = settings;
        })
        .map_err(failure)?;
        self.save(config)?;
        self.discover(Some(new_name.clone())).await;
        let mut notes = Vec::new();
        if moved > 0 {
            notes.push(format!(
                "{moved} cluster{} now come{} from {new_name}",
                if moved == 1 { "" } else { "s" },
                if moved == 1 { "s" } else { "" }
            ));
        }
        Ok(Done {
            message: format!("Saved provider {new_name}"),
            notes,
            ..Default::default()
        })
    }

    async fn remove_provider(&mut self, name: &str, with_clusters: bool) -> Result<Done, Failure> {
        let mut config = self.fresh()?;
        let removed = provider::remove(&mut config, name, with_clusters).map_err(failure)?;
        self.save(config)?;
        let mut notes = Vec::new();
        let refs = removed.keyring_refs().into_iter().chain(
            removed
                .clusters
                .iter()
                .flat_map(onboarding::owned_keyring_refs),
        );
        for r in refs {
            if let Err(e) = crate::secret::keyring_delete(&r) {
                notes.push(format!("could not delete {}: {e}", r.reference()));
            }
        }
        if let Ok(mut f) = self.found.lock() {
            f.remove(name);
        }
        // Without it, the current kube context may be a provider again.
        self.discover(None).await;
        let n = removed.clusters.len().max(removed.detached.len());
        let message = match (with_clusters, n) {
            (_, 0) => format!("Removed provider {name}"),
            (true, n) => format!(
                "Removed provider {name} and its {n} cluster{}",
                if n == 1 { "" } else { "s" }
            ),
            (false, n) => format!(
                "Removed provider {name}; its {n} cluster{} stay{}",
                if n == 1 { "" } else { "s" },
                if n == 1 { "s" } else { "" }
            ),
        };
        Ok(Done {
            message,
            notes,
            ..Default::default()
        })
    }

    fn draft_cluster(spec: ClusterSpec) -> Result<Cluster, Failure> {
        let mut cluster = Cluster {
            name: spec.name.clone(),
            brokers: spec.brokers,
            read_only: spec.read_only,
            schema_registry_url: spec.schema_registry.unwrap_or_default(),
            ..Default::default()
        };
        cluster.provider = Some(
            onboarding::Provider::guess(&cluster.brokers)
                .as_str()
                .into(),
        );
        AuthInput {
            security_protocol: spec.security_protocol,
            sasl_mechanism: spec.mechanism,
            username: spec.username,
            password: spec.password,
            ..Default::default()
        }
        .apply(&mut cluster);
        onboarding::validate(&cluster).map_err(failure)?;
        Ok(cluster)
    }

    fn test_cluster(&mut self, id: u64, spec: ClusterSpec) {
        let check = self.env.check.clone();
        let config = self.config.clone();
        let out = self.out.clone();
        let task = tokio::spawn(async move {
            let result = match Self::draft_cluster(spec) {
                Ok(cluster) => check
                    .check(config, cluster)
                    .await
                    .map(Tested::Cluster)
                    .map_err(failure),
                Err(e) => Err(e),
            };
            let _ = out.send(Event::Tested(id, result));
            None
        });
        self.preview = Some(Preview { id, task });
    }

    async fn add_cluster(&mut self, spec: ClusterSpec) -> Result<Done, Failure> {
        let cluster = Self::draft_cluster(spec)?;
        let mut config = self.fresh()?;
        let unchanged = self.unchanged();
        let opts = AddOptions {
            secret_store: self.env.secret_store,
            probe: self.env.probe.clone(),
            ..Default::default()
        };
        let added = match onboarding::add_checked(
            &mut config,
            &self.env.at,
            cluster,
            Vec::new(),
            &opts,
            &unchanged,
        )
        .await
        {
            Ok(a) => a,
            Err(f) => return Err(self.not_saved(&f.error, changed(&f.error))),
        };
        self.saved(config);
        let name = added.cluster.name.clone();
        let mut notes = added.report.warnings;
        notes.extend(
            added
                .report
                .stored
                .as_ref()
                .and_then(|s| inline_note(&name, s)),
        );
        if let Some(d) = &added.report.detected {
            notes.push(format!("found a Schema Registry at {}", d.url));
        }
        self.spawn_check(added.cluster);
        Ok(Done {
            message: format!("Added cluster {name}"),
            notes,
            select: Some(name),
            renamed: None,
        })
    }

    fn edit_cluster(&mut self, name: &str, edit: ClusterEdit) -> Result<Done, Failure> {
        let new = edit.name.clone().unwrap_or_else(|| name.to_string());
        let mut notes = Vec::new();
        let mut config = self.fresh()?;
        let unchanged = self.unchanged();
        let app = self.env.words.app;
        // Checked before a new password replaces the stored one.
        edited(&config, name, &new, &edit, None, app)?;
        let mut undo = onboarding::SecretUndo::default();
        let password = match &edit.password {
            Some(p) => {
                let (stored, s, u) = self.store_password(name, p)?;
                notes.extend(inline_note(name, &s));
                undo = u;
                Some(stored)
            }
            None => None,
        };
        let c = edited(&config, name, &new, &edit, password, app)?;
        let r = match onboarding::replace_cluster_checked(
            &mut config,
            &self.env.at,
            name,
            c,
            &unchanged,
        ) {
            Ok(r) => r,
            Err(e) => return Err(self.not_saved(&e, changed(&e))),
        };
        undo.keep();
        self.saved(config);
        notes.extend(
            r.leftover
                .iter()
                .map(|(k, e)| format!("could not delete {}: {e}", k.reference())),
        );
        if r.moved > 0 {
            notes.push(format!(
                "moved {} keychain secret{} to {new}",
                r.moved,
                if r.moved == 1 { "" } else { "s" }
            ));
        }
        let message = match (new != name, edit.read_only) {
            (true, _) => format!("Renamed {name} to {new}"),
            (false, Some(true)) => format!("{name} is read-only now"),
            (false, Some(false)) => format!("{name} allows changes now"),
            (false, None) => format!("Saved cluster {name}"),
        };
        Ok(Done {
            message,
            notes,
            select: Some(new.clone()),
            renamed: (new != name).then(|| (name.to_string(), new)),
        })
    }

    fn remove_cluster(&mut self, name: &str) -> Result<Done, Failure> {
        let mut config = self.fresh()?;
        let removed = config.remove_cluster(name).map_err(|e| {
            Failure::error(
                e.to_string(),
                vec![format!("{} reloaded the config.", self.env.words.app)],
            )
        })?;
        self.save(config)?;
        let notes = onboarding::owned_keyring_refs(&removed)
            .into_iter()
            .filter_map(|r| {
                crate::secret::keyring_delete(&r)
                    .err()
                    .map(|e| format!("could not delete {}: {e}", r.reference()))
            })
            .collect();
        Ok(Done {
            message: format!("Removed cluster {name}"),
            notes,
            ..Default::default()
        })
    }

    async fn sync(&mut self, target: SyncTarget) -> Result<Done, Failure> {
        let scope = match target {
            SyncTarget::Cluster(c) => SyncScope::Clusters(vec![c]),
            SyncTarget::Provider(p) => SyncScope::Provider(p),
        };
        let config = self.fresh()?;
        let synced = provider::sync(&config, &self.env.registry, &scope)
            .await
            .map_err(failure)?;
        if synced.is_empty() {
            return Ok(Done {
                message: "Nothing to sync: no cluster was imported from a provider".into(),
                ..Default::default()
            });
        }
        let mut notes = Vec::new();
        let (mut unchanged, mut gone, mut failed) = (0, 0, 0);
        for s in &synced {
            match &s.outcome {
                SyncOutcome::Unchanged => unchanged += 1,
                SyncOutcome::Changed { changes, .. } => notes.push(format!(
                    "{}: {}",
                    s.name,
                    changes
                        .iter()
                        .map(|c| c.field.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                )),
                SyncOutcome::Gone => {
                    gone += 1;
                    notes.push(format!(
                        "{} no longer exists in {}; the entry is kept ({})",
                        s.name, s.provider, self.env.words.remove_cluster
                    ));
                }
                SyncOutcome::Failed { error } => {
                    failed += 1;
                    notes.push(format!("{}: {error}", s.name));
                }
            }
        }
        // Applied to the file as it is now: the provider calls took a while.
        let mut config = self.fresh()?;
        let changed = provider::apply(&mut config, &synced);
        if changed > 0 {
            self.save(config)?;
        }
        let mut parts = vec![
            format!("{changed} changed"),
            format!("{unchanged} unchanged"),
        ];
        if gone > 0 {
            parts.push(format!("{gone} gone"));
        }
        if failed > 0 {
            parts.push(format!("{failed} failed"));
        }
        let message = format!("Synced: {}", parts.join(", "));
        if failed > 0 && failed == synced.len() {
            return Err(Failure::error(message, notes));
        }
        Ok(Done {
            message,
            notes,
            ..Default::default()
        })
    }
}

/// The entry `name` of `config` with `edit` applied, named `new`, with
/// `password` as its SASL password when given; checked like `config add`.
fn edited(
    config: &Config,
    name: &str,
    new: &str,
    edit: &ClusterEdit,
    password: Option<String>,
    app: &str,
) -> Result<Cluster, Failure> {
    let Some(mut c) = config.cluster(name).cloned() else {
        return Err(Failure::error(
            format!("cluster {name:?} is not in the config any more"),
            vec![format!(
                "Another kaf process changed the config; {app} reloaded it."
            )],
        ));
    };
    if new.trim().is_empty() {
        return Err(failure("the name is empty"));
    }
    if new != name && config.cluster(new).is_some() {
        return Err(failure(format!("cluster {new:?} already exists")));
    }
    c.name = new.to_string();
    if let Some(b) = &edit.brokers {
        c.brokers.clone_from(b);
    }
    if let Some(u) = &edit.schema_registry_url {
        c.schema_registry_url.clone_from(u);
    }
    match &edit.color {
        Some(Some(color)) => {
            c.extra.insert("color".into(), color.as_str().into());
        }
        Some(None) => {
            c.extra.remove("color");
        }
        None => {}
    }
    if let Some(ro) = edit.read_only {
        c.read_only = ro;
    }
    if let (Some(s), Some(u)) = (c.sasl.as_mut(), &edit.username) {
        s.username.clone_from(u);
    }
    if let (Some(s), Some(p)) = (c.sasl.as_mut(), password) {
        s.password = p;
    }
    onboarding::validate(&c).map_err(failure)?;
    Ok(c)
}

/// Says so when secrets went into the config file because no keychain is
/// available.
fn inline_note(name: &str, stored: &Stored) -> Option<String> {
    match stored {
        Stored::InlineFallback(reason) => Some(format!(
            "{name}: no OS keychain ({reason}); the password is in the config file, readable only by you"
        )),
        _ => None,
    }
}

/// The file changed since it was read.
fn changed(e: &onboarding::AddError) -> bool {
    matches!(e, onboarding::AddError::Config(ConfigError::Changed { .. }))
}

fn skips(entries: &[onboarding::ImportEntry]) -> Vec<String> {
    entries
        .iter()
        .filter_map(|e| match &e.skipped {
            Some(onboarding::Skip::Exists) => Some(format!(
                "skipped {}: a different cluster with that name exists",
                e.name
            )),
            Some(onboarding::Skip::Invalid(err)) => Some(format!("skipped {}: {err}", e.name)),
            None => None,
        })
        .collect()
}

/// Why a discovery failed, from its error text.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Problem {
    Forbidden,
    Login,
    TimedOut,
    NoContext,
    Unreachable,
}

impl Problem {
    pub fn of(message: &str) -> Option<Self> {
        let m = message.to_ascii_lowercase();
        Some(if m.contains("forbidden") || m.contains("403") {
            Self::Forbidden
        } else if m.contains("unauthorized") || m.contains("401") || m.contains("expired") {
            Self::Login
        } else if m.contains("no answer within") || m.contains("timed out") {
            Self::TimedOut
        } else if m.contains("context") && m.contains("not found") {
            Self::NoContext
        } else if m.contains("connect") || m.contains("refused") || m.contains("dns") {
            Self::Unreachable
        } else {
            return None;
        })
    }

    /// For a table cell.
    pub fn label(self) -> &'static str {
        match self {
            Self::Forbidden => "forbidden",
            Self::Login => "login expired",
            Self::TimedOut => "timed out",
            Self::NoContext => "context not found",
            Self::Unreachable => "unreachable",
        }
    }
}

/// A failed discovery, with what to do about it.
fn discover_failure(cfg: &ProviderConfig, message: &str, w: &Words) -> Failure {
    let context = cfg
        .settings
        .get("context")
        .and_then(|v| v.as_str())
        .unwrap_or(&cfg.name);
    let k8s = cfg.type_id == provider::k8s::TYPE_ID;
    let hint = match (Problem::of(message), k8s) {
        (Some(Problem::Forbidden), true) => format!(
            "Your kube user may not list these resources; limit the namespaces ({}) or ask for read access in {context}.",
            w.edit_provider
        ),
        (Some(Problem::Forbidden), false) => {
            "The login may not list clusters; check its permissions.".into()
        }
        (Some(Problem::Login), true) => format!(
            "Log in to {context} again (e.g. `kubectl --context {context} get ns`), then {}.",
            w.refresh
        ),
        (Some(Problem::Login), false) => format!("Log in again: {}.", w.login),
        (Some(Problem::NoContext), true) => format!(
            "The kube context is gone; edit or remove the provider ({}).",
            w.providers
        ),
        (_, true) => format!(
            "Is {context} reachable? Check the network or VPN and `kubectl --context {context} get ns`, then {}.",
            w.refresh
        ),
        (_, false) => format!("Check the network, then {} to try again.", w.refresh),
    };
    Failure::error(message.to_string(), vec![hint])
}

/// The login label of a provider row.
pub fn login_label(l: Option<Login>) -> &'static str {
    match l {
        Some(Login::LoggedIn) => "logged in",
        Some(Login::LoggedOut) => "logged out",
        Some(Login::Expired) => "expired",
        Some(Login::Delegated) => "delegated",
        None => "-",
    }
}

/// The settings a form edits: everything but secret keys, which stay as
/// they are.
pub fn editable(settings: &Mapping) -> Mapping {
    settings
        .iter()
        .filter(|(k, _)| !k.as_str().is_some_and(ProviderConfig::is_secret_key))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

/// `edited` plus the secret keys of `original`.
pub fn merged(original: &Mapping, edited: Mapping) -> Mapping {
    let mut out = edited;
    for (k, v) in original {
        if k.as_str().is_some_and(ProviderConfig::is_secret_key) {
            out.insert(k.clone(), v.clone());
        }
    }
    out
}

#[cfg(test)]
mod tests;
