//! Data sources: real clusters through kaf-core/kaf-client, or a synthetic
//! generator for scale tests. Runs on a Tokio runtime owned by the app, never
//! on the UI thread (RFC 0003 "Architecture constraints"); the UI receives
//! messages over a channel and coalesces them per frame.

use std::borrow::Cow;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use kaf_core::client::{Bytes, Client, ConsumeOptions, Header, PartitionRange, StartOffset};
use kaf_core::codec::wire;
use kaf_core::config::{Cluster, ClusterSource, Config, ConfigPath};
use kaf_core::manage::{self, Check, Event, Job, Words};
use kaf_core::profile::{Overrides, Profile};
use kaf_core::via::Route;
pub(crate) use kaf_core::via::Routes;
use tokio::sync::mpsc;

use crate::admin::{self, Ctx, RegistryFault, RegistryHandle, Synth};
use crate::model::*;
use crate::store::{Batch, Chip, RecMeta};

#[derive(Clone, Debug)]
pub struct ClusterEntry {
    pub name: String,
    pub detail: String,
    /// Environment hint for the per-cluster accent (RFC 0003): prod = danger.
    pub env: Env,
    /// `read-only: true` in the cluster config: mutations are refused.
    pub read_only: bool,
    pub has_registry: bool,
    pub schema_context: Option<String>,
    /// The provider it was imported from (`source:`), for grouping.
    pub source: Option<ClusterSource>,
    /// The configured partitioner for key lookups (RFC 0006).
    pub partitioner: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Env {
    Prod,
    Staging,
    Dev,
}

#[derive(Clone, Debug)]
pub enum Status {
    Connecting,
    Ok { brokers: usize, latency_ms: u64 },
    Err(String),
}

#[derive(Clone, Debug)]
pub struct TopicRow {
    pub name: String,
    pub partitions: i32,
    pub replicas: i32,
    pub records: Option<u64>,
    pub rate: Option<f32>,
    pub spark: [u8; 12],
}

/// Where each partition starts reading (RFC 0003 "Read").
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Start {
    /// The last N offsets (not records: compaction, audit C6).
    Tail(i64),
    /// The same offset in every partition, clamped to its log.
    Offset(i64),
    /// The first offset at or after a time (ms).
    Timestamp(i64),
    Earliest,
    /// The end offsets: only new records.
    Latest,
    /// A consumer group's committed offsets, fetched read-only: the group is
    /// never joined and nothing is committed.
    Group(String),
}

/// Where each partition stops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stop {
    /// Keep reading new records.
    Follow,
    /// The end offsets when the read starts (a snapshot).
    End,
    /// The end snapshot, keeping records timestamped before this (ms).
    Before(i64),
    /// At most N offsets per partition after its start.
    Count(i64),
}

/// The Kafka side of the message browser: which partitions, from where, to
/// where. Filters on content are separate and never change it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReadSpec {
    pub partitions: Option<Vec<i32>>,
    pub start: Start,
    pub stop: Stop,
}

/// One partition of a read as resolved at its start, for the range display.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReadRange {
    pub partition: i32,
    /// Log start offset.
    pub low: i64,
    /// End offset when the read started.
    pub high: i64,
    pub start: i64,
    /// The snapshot end; `None` when following.
    pub end: Option<i64>,
}

impl ReadSpec {
    pub fn from(start: Start) -> Self {
        Self {
            partitions: None,
            start,
            stop: Stop::Follow,
        }
    }

    pub fn follows(&self) -> bool {
        self.stop == Stop::Follow
    }

    pub fn starts_live(&self) -> bool {
        matches!(self.start, Start::Tail(_) | Start::Latest) && self.follows()
    }

    fn includes_time(&self, timestamp: i64) -> bool {
        // Kafka timestamps need not increase with offset. Seek to the first
        // candidate, then test both bounds on every record (audit C11, G3).
        !matches!(self.start, Start::Timestamp(from) if timestamp < from)
            && !matches!(self.stop, Stop::Before(end) if timestamp >= end)
    }

    /// The client's start position; a group resolves to offsets first.
    fn offset_start(&self) -> StartOffset {
        match self.start {
            Start::Tail(n) => StartOffset::Tail(n),
            Start::Offset(n) => StartOffset::Offset(n),
            Start::Timestamp(ms) => StartOffset::Timestamp(ms),
            Start::Earliest | Start::Group(_) => StartOffset::Earliest,
            Start::Latest => StartOffset::Latest,
        }
    }
}

pub enum Msg {
    Status {
        cluster: usize,
        status: Status,
    },
    Topics {
        cluster: usize,
        result: Result<Vec<TopicRow>, String>,
        elapsed: Duration,
    },
    Records {
        session: u64,
        batch: Batch,
    },
    Loaded {
        session: u64,
    },
    /// Where each partition of a read starts, before its first records.
    Ranges {
        session: u64,
        ranges: Vec<ReadRange>,
    },
    StreamError {
        session: u64,
        error: String,
    },
    /// The stream ended without an error: no more records will arrive for this
    /// session. The records already delivered stay available.
    Stopped {
        session: u64,
        reason: StopReason,
    },
    Produced {
        cluster: usize,
        req: u64,
        result: Result<String, String>,
    },
    Groups {
        cluster: usize,
        result: Result<GroupsSnapshot, String>,
    },
    GroupDetail {
        cluster: usize,
        name: String,
        result: Result<GroupDetail, String>,
    },
    Plan {
        cluster: usize,
        group: String,
        /// The preview request this answers (see `Cmd::PlanReset`).
        req: u64,
        result: Result<PlanView, String>,
    },
    Mutation {
        cluster: usize,
        kind: MutationKind,
        group: String,
        /// The mutation request this answers (see `Cmd::ApplyReset`).
        req: u64,
        result: Result<String, String>,
    },
    SchemaResult {
        cluster: usize,
        req: u64,
        result: Result<String, String>,
    },
    Subjects {
        cluster: usize,
        req: u64,
        context: Option<String>,
        result: Result<SubjectsSnapshot, Failure>,
    },
    SubjectInfos {
        cluster: usize,
        generation: u64,
        infos: Vec<(String, SubjectInfo)>,
    },
    SubjectDetail {
        cluster: usize,
        req: u64,
        name: String,
        result: Result<SubjectDetail, Failure>,
    },
    ReferencedBy {
        cluster: usize,
        req: u64,
        name: String,
        version: i32,
        result: Result<Vec<i32>, Failure>,
    },
}

#[derive(Debug)]
pub enum Cmd {
    Probe(usize),
    ListTopics(usize),
    Open {
        session: u64,
        cluster: usize,
        topic: String,
        partitions: i32,
        read: ReadSpec,
    },
    Produce(usize, u64, Box<Produce>),
    SetLive(bool),
    Close,
    ListGroups(usize),
    GroupDetail(usize, String),
    /// Cluster, request id (echoed in the answer), spec.
    PlanReset(usize, u64, ResetSpec),
    /// Cluster, request id, plan id, group.
    ApplyReset(usize, u64, u64, String),
    /// Cluster, request id, group, partitions.
    DeleteOffsets(usize, u64, String, Vec<(String, i32)>),
    /// Cluster, request id, group.
    DeleteGroup(usize, u64, String),
    SchemaAction(usize, u64, kaf_core::schema_admin::SchemaAction),
    ListSubjects(usize, u64, Option<String>),
    EnrichSubjects(usize, Vec<String>, u64),
    SubjectDetail(usize, u64, String, bool, Option<i32>),
    ReferencedBy(usize, u64, String, i32),
    /// The config gained an entry (or changed one): it gets slot `slot`, the
    /// next free one. Without a profile the entry cannot connect. A slot's
    /// entry never changes, so no answer for an old entry reaches a new one.
    AddCluster {
        slot: usize,
        entry: ClusterEntry,
        profile: Option<Box<Profile>>,
    },
    /// The slot's entry left the config: its connections close.
    DropCluster(usize),
}

/// Why a record stream stopped without failing. Never used for errors
/// ([`Msg::StreamError`]); both mean "no more records will arrive".
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StopReason {
    /// The buffer limit was reached: this many records / bytes (0 = not
    /// measured) are buffered and the tail is not running any more.
    Limit { records: usize, bytes: usize },
    /// The source has nothing more to deliver (stream closed, or a synthetic
    /// tail with rate 0).
    Ended,
}

#[derive(Clone, Copy, Debug)]
pub struct SyntheticOpts {
    pub topics: usize,
    pub records: usize,
    pub rate: u32,
    pub groups: usize,
    pub subjects: usize,
    pub fault: Option<RegistryFault>,
}

pub enum Mode {
    Kafka,
    Synthetic(SyntheticOpts),
}

pub struct Backend {
    /// Where the clusters came from, for the sidebar footer (`~/.kaf/config`, `--config`, `KAF_CONFIG`).
    pub config_label: String,
    pub clusters: Vec<ClusterEntry>,
    pub tx: mpsc::UnboundedSender<Cmd>,
    pub rx: mpsc::Receiver<Msg>,
    /// The `--via` override, for entries the config gains later.
    pub via: Option<String>,
    /// Cluster management; `None` with synthetic data.
    pub manage: Option<ManageLink>,
}

/// The cluster and provider manager (RFC 0011), running on the backend's
/// runtime.
pub struct ManageLink {
    /// The config the clusters were loaded from.
    pub config: Arc<Config>,
    pub jobs: mpsc::UnboundedSender<Job>,
    pub events: Option<mpsc::UnboundedReceiver<Event>>,
    /// Keeps the manager running; tests send jobs to a channel instead.
    pub manager: Option<manage::Manager>,
}

/// How the desktop app's actions are named in hints.
pub const WORDS: Words = Words {
    app: "kaf desktop",
    refresh: "click Refresh in the provider's menu",
    login: "Log in in the provider's menu",
    edit_provider: "Edit in the provider's menu",
    providers: "the provider's menu",
    remove_cluster: "Remove in its menu removes it",
};

/// Connects like a desktop session: the cluster's `via` (or the `--via`
/// override) with the same dialer, then reads brokers and topics.
pub struct DesktopCheck {
    pub via: Option<String>,
}

impl Check for DesktopCheck {
    fn check(
        &self,
        config: Arc<Config>,
        cluster: Cluster,
    ) -> BoxFuture<'static, Result<String, String>> {
        let via = self.via.clone();
        Box::pin(async move {
            // Tunnels live in the routes until the check is done.
            let routes = Arc::new(Routes::default());
            let r = routes.clone();
            let checked = kaf_core::onboarding::check(
                &config,
                &cluster,
                kaf_core::onboarding::CHECK_TIMEOUT,
                |p| async move {
                    let profile = profile_of(&p.cluster, &p.providers, via.as_deref())?;
                    connect(&profile, &r).await
                },
            )
            .await;
            drop(routes);
            manage::check_summary(checked)
        })
    }
}

/// Starts the backend thread and its runtime.
///
/// `via` is the `--via` override (RFC 0007): it replaces every cluster's own `via`
/// (`direct` disables it). Without it each cluster uses its configured route.
pub fn start(
    mode: Mode,
    config: Option<std::path::PathBuf>,
    via: Option<String>,
    selected: &mut Option<String>,
) -> Result<Backend, String> {
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    // Bounded: a slow UI applies backpressure to fetchers instead of growing memory.
    let (msg_tx, msg_rx) = mpsc::channel(256);
    let (clusters, profiles, config_label, loaded) = match &mode {
        Mode::Synthetic(_) => (
            synthetic_clusters(),
            Vec::new(),
            "Synthetic data".to_string(),
            None,
        ),
        Mode::Kafka => {
            let l = load(config, via.clone(), selected)?;
            (l.entries, l.profiles, l.label, Some((l.at, l.config)))
        }
    };
    // Never open the first cluster when a different one was requested.
    if let Some(name) = selected
        && !clusters.iter().any(|c| &c.name == name)
    {
        return Err(format!(
            "unknown cluster {name:?}; check --cluster and the kaf config"
        ));
    }
    let entries = clusters.clone();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|e| format!("cannot start runtime: {e}"))?;
    let manage = loaded.map(|(at, config)| {
        let (events_tx, events) = mpsc::unbounded_channel();
        let check = Arc::new(DesktopCheck { via: via.clone() });
        let mut env = manage::Env::system(at, check, WORDS);
        // Only the provider tab asks for local identities. Never discover an implicit context.
        env.auto_detect_local = false;
        let manager = manage::Manager::spawn(rt.handle(), env, config.clone(), events_tx);
        ManageLink {
            config,
            jobs: manager.jobs(),
            events: Some(events),
            manager: Some(manager),
        }
    });
    std::thread::Builder::new()
        .name("kaf-backend".into())
        .spawn(move || {
            rt.block_on(run(
                mode,
                entries,
                profiles.into_iter().map(Some).collect(),
                cmd_rx,
                msg_tx,
            ));
        })
        .map_err(|e| format!("cannot start backend: {e}"))?;
    Ok(Backend {
        config_label,
        clusters,
        tx: cmd_tx,
        rx: msg_rx,
        via,
        manage,
    })
}

fn synthetic_clusters() -> Vec<ClusterEntry> {
    vec![
        ClusterEntry {
            name: "prod-eu-1".into(),
            detail: "confluent · eu-central-1".into(),
            env: Env::Prod,
            read_only: true,
            has_registry: true,
            schema_context: None,
            source: None,
            partitioner: None,
        },
        ClusterEntry {
            name: "staging".into(),
            detail: "msk · eu-west-1".into(),
            env: Env::Staging,
            read_only: false,
            has_registry: true,
            schema_context: None,
            source: None,
            partitioner: None,
        },
        ClusterEntry {
            name: "local".into(),
            detail: "localhost:9092".into(),
            env: Env::Dev,
            read_only: false,
            has_registry: true,
            schema_context: None,
            source: None,
            partitioner: None,
        },
        ClusterEntry {
            name: "dr-us-east".into(),
            detail: "redpanda · us-east-1".into(),
            env: Env::Prod,
            read_only: true,
            has_registry: false,
            schema_context: None,
            source: None,
            partitioner: None,
        },
    ]
}

fn env_of(name: &str) -> Env {
    let n = name.to_ascii_lowercase();
    if n.contains("prod") || n.contains("prd") {
        Env::Prod
    } else if n.contains("stag") || n.contains("qa") {
        Env::Staging
    } else {
        Env::Dev
    }
}

/// The config file, its clusters and their profiles.
struct Loaded {
    entries: Vec<ClusterEntry>,
    profiles: Vec<Profile>,
    label: String,
    at: ConfigPath,
    config: Arc<Config>,
}

/// Clusters from the kaf config, with the CLI's contract: `--config` / `KAF_CONFIG` (a
/// missing file is an error), else `~/.kaf/config` (missing = built-in local defaults).
fn load(
    explicit: Option<std::path::PathBuf>,
    via: Option<String>,
    selected: &mut Option<String>,
) -> Result<Loaded, String> {
    let at = ConfigPath::resolve(explicit).map_err(|e| e.to_string())?;
    let config = Config::load(&at).map_err(|e| e.to_string())?;
    if selected.is_none() && !config.current_cluster.is_empty() {
        selected.clone_from(&Some(config.current_cluster.clone()));
    }
    let label =
        match dirs_home().and_then(|h| at.path.strip_prefix(&h).ok().map(|p| p.to_path_buf())) {
            Some(rel) => format!("~/{}", rel.display()),
            None => at.path.display().to_string(),
        };
    let mut entries = Vec::new();
    let mut profiles = Vec::new();
    for c in config_clusters(&config) {
        entries.push(entry_of(&c));
        profiles.push(profile_of(&c, &config.providers, via.as_deref())?);
    }
    Ok(Loaded {
        entries,
        profiles,
        label,
        at,
        config: Arc::new(config),
    })
}

#[cfg(test)]
fn kafka_clusters(
    explicit: Option<std::path::PathBuf>,
    via: Option<String>,
    selected: &mut Option<String>,
) -> Result<(Vec<ClusterEntry>, Vec<Profile>, String), String> {
    load(explicit, via, selected).map(|l| (l.entries, l.profiles, l.label))
}

/// The config's clusters; without any, the built-in local ones.
pub fn config_clusters(config: &Config) -> Vec<Cluster> {
    let mut clusters = config.clusters.clone();
    if clusters.is_empty() {
        for (name, broker) in [("local", "localhost:9092"), ("redpanda", "localhost:19092")] {
            clusters.push(Cluster {
                name: name.into(),
                brokers: vec![broker.into()],
                ..Default::default()
            });
        }
    }
    clusters
}

/// The sidebar entry of cluster `c`.
pub fn entry_of(c: &Cluster) -> ClusterEntry {
    let detail = match &c.provider {
        Some(p) => format!("{p} · {}", c.brokers.join(",")),
        None => c.brokers.join(","),
    };
    ClusterEntry {
        name: c.name.clone(),
        detail,
        env: env_of(&c.name),
        read_only: c.read_only,
        has_registry: !c.schema_registry_url.trim().is_empty(),
        schema_context: c
            .schema_registry
            .as_ref()
            .and_then(|r| r.context.as_deref())
            .map(kaf_core::codec::subject::normalize_context)
            .filter(|c| c != "."),
        source: c.source.clone(),
        partitioner: c.partitioner.clone(),
    }
}

/// How a session connects to `c`: its own `via`, unless `via` (`--via`)
/// overrides it.
/// `providers` resolve the cluster's `provider:NAME` references.
pub fn profile_of(
    c: &Cluster,
    providers: &[kaf_core::config::ProviderConfig],
    via: Option<&str>,
) -> Result<Profile, String> {
    let cfg = Config {
        clusters: vec![c.clone()],
        providers: providers.to_vec(),
        ..Default::default()
    };
    Profile::select(
        &cfg,
        &Overrides {
            cluster: Some(c.name.clone()),
            via: via.map(str::to_string),
            ..Default::default()
        },
    )
    .map_err(|e| e.to_string())
}

fn dirs_home() -> Option<std::path::PathBuf> {
    std::env::var_os("HOME").map(std::path::PathBuf::from)
}

struct State {
    mode: Mode,
    clusters: Vec<ClusterEntry>,
    profiles: Vec<Option<Profile>>,
    /// Slots whose entry left the config: a probe still running for one
    /// keeps no connection.
    dropped: Vec<bool>,
    clients: Vec<Option<Arc<Client>>>,
    registries: Vec<Option<RegistryHandle>>,
    /// Started tunnels, one per `via`; they live as long as the backend.
    routes: Arc<Routes>,
    synth: Option<Arc<Synth>>,
    plans: Arc<kaf_core::plans::PlanStore<kaf_core::client::OffsetPlan>>,
    next_plan: Arc<std::sync::atomic::AtomicU64>,
    tx: mpsc::Sender<Msg>,
    live: Arc<AtomicBool>,
    stream: Option<tokio::task::JoinHandle<()>>,
}

async fn run(
    mode: Mode,
    clusters: Vec<ClusterEntry>,
    profiles: Vec<Option<Profile>>,
    mut rx: mpsc::UnboundedReceiver<Cmd>,
    tx: mpsc::Sender<Msg>,
) {
    let state = Arc::new(tokio::sync::Mutex::new(State::new(
        mode, clusters, profiles, tx,
    )));
    let synthetic_epoch = kaf_core::time::now_ms();
    while let Some(cmd) = rx.recv().await {
        match cmd {
            Cmd::Probe(i) => {
                let st = state.clone();
                tokio::spawn(async move { probe(st, i).await });
            }
            Cmd::ListTopics(i) => {
                let st = state.clone();
                tokio::spawn(async move { list_topics(st, i).await });
            }
            Cmd::Open {
                session,
                cluster,
                topic,
                partitions,
                read,
            } => {
                let mut s = state.lock().await;
                if let Some(h) = s.stream.take() {
                    h.abort();
                }
                let tx = s.tx.clone();
                let live = s.live.clone();
                let handle = match &s.mode {
                    Mode::Synthetic(opts) => {
                        let opts = *opts;
                        let log = SyntheticLog::new(
                            &topic,
                            partitions,
                            opts.records,
                            synthetic_epoch,
                            read,
                        );
                        tokio::spawn(synthetic_stream(session, log, opts.rate, live, tx))
                    }
                    Mode::Kafka => {
                        let client = s.clients.get(cluster).cloned().flatten();
                        let registry = s
                            .registries
                            .get(cluster)
                            .cloned()
                            .flatten()
                            .and_then(Result::ok);
                        tokio::spawn(kafka_stream(session, client, registry, topic, read, tx))
                    }
                };
                s.stream = Some(handle);
            }
            Cmd::AddCluster {
                slot,
                entry,
                profile,
            } => state
                .lock()
                .await
                .add_cluster(slot, entry, profile.map(|p| *p)),
            Cmd::DropCluster(i) => state.lock().await.drop_cluster(i),
            Cmd::Produce(i, req, draft) => {
                let profile = state.lock().await.profiles.get(i).cloned().flatten();
                spawn_admin(&state, i, move |c| {
                    Box::pin(admin::produce(c, profile, req, *draft))
                })
                .await
            }
            Cmd::SetLive(on) => {
                state.lock().await.live.store(on, Ordering::Relaxed);
            }
            Cmd::Close => {
                if let Some(h) = state.lock().await.stream.take() {
                    h.abort();
                }
            }
            Cmd::ListGroups(i) => spawn_admin(&state, i, |c| Box::pin(admin::list_groups(c))).await,
            Cmd::GroupDetail(i, n) => {
                spawn_admin(&state, i, move |c| Box::pin(admin::group_detail(c, n))).await
            }
            Cmd::PlanReset(i, req, spec) => {
                spawn_admin(&state, i, move |c| {
                    Box::pin(admin::plan_reset_req(c, req, spec))
                })
                .await
            }
            Cmd::ApplyReset(i, req, id, g) => {
                spawn_admin(&state, i, move |c| {
                    Box::pin(admin::apply_reset_req(c, req, id, g))
                })
                .await
            }
            Cmd::DeleteOffsets(i, req, g, p) => {
                spawn_admin(&state, i, move |c| {
                    Box::pin(admin::delete_offsets_req(c, req, g, p))
                })
                .await
            }
            Cmd::DeleteGroup(i, req, g) => {
                spawn_admin(&state, i, move |c| {
                    Box::pin(admin::delete_group_req(c, req, g))
                })
                .await
            }
            Cmd::SchemaAction(i, req, action) => {
                spawn_admin(&state, i, move |c| {
                    Box::pin(admin::schema_action(c, req, action))
                })
                .await
            }
            Cmd::ListSubjects(i, req, ctx) => {
                spawn_admin(&state, i, move |c| {
                    Box::pin(admin::list_subjects(c, req, ctx))
                })
                .await
            }
            Cmd::EnrichSubjects(i, names, g) => {
                spawn_admin(&state, i, move |c| {
                    Box::pin(admin::enrich_subjects(c, names, g))
                })
                .await
            }
            Cmd::ReferencedBy(i, req, n, version) => {
                spawn_admin(&state, i, move |c| {
                    Box::pin(admin::referenced_by(c, req, n, version))
                })
                .await
            }
            Cmd::SubjectDetail(i, req, n, d, version) => {
                spawn_admin(&state, i, move |c| {
                    Box::pin(admin::subject_detail(c, req, n, d, version))
                })
                .await
            }
        }
    }
}

impl State {
    fn new(
        mode: Mode,
        clusters: Vec<ClusterEntry>,
        profiles: Vec<Option<Profile>>,
        tx: mpsc::Sender<Msg>,
    ) -> Self {
        let n = clusters.len();
        let synth = match &mode {
            Mode::Synthetic(o) => Some(Arc::new(Synth::new(o.groups, o.subjects, o.fault))),
            Mode::Kafka => None,
        };
        Self {
            mode,
            registries: vec![None; n],
            routes: Arc::default(),
            synth,
            plans: Arc::default(),
            next_plan: Arc::new(std::sync::atomic::AtomicU64::new(1)),
            clusters,
            profiles,
            dropped: vec![false; n],
            clients: vec![None; n],
            tx,
            live: Arc::new(AtomicBool::new(false)),
            stream: None,
        }
    }

    fn add_cluster(&mut self, slot: usize, entry: ClusterEntry, profile: Option<Profile>) {
        if slot != self.clusters.len() || matches!(self.mode, Mode::Synthetic(_)) {
            return;
        }
        self.clusters.push(entry);
        self.profiles.push(profile);
        self.dropped.push(false);
        self.clients.push(None);
        self.registries.push(None);
    }

    fn drop_cluster(&mut self, i: usize) {
        if i >= self.clusters.len() {
            return;
        }
        self.dropped[i] = true;
        self.profiles[i] = None;
        self.clients[i] = None;
        self.registries[i] = None;
    }
}

type AdminFuture = std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>;

/// Builds the per-cluster context and runs one admin operation as a task.
async fn spawn_admin(
    st: &Arc<tokio::sync::Mutex<State>>,
    cluster: usize,
    f: impl FnOnce(Ctx) -> AdminFuture,
) {
    let ctx = {
        let s = st.lock().await;
        if cluster >= s.clusters.len() {
            return;
        }
        Ctx {
            tx: s.tx.clone(),
            cluster,
            cluster_name: s.clusters[cluster].name.clone(),
            read_only: s.clusters[cluster].read_only,
            no_registry: !s.clusters[cluster].has_registry,
            // The synthetic DR cluster is unreachable: its admin calls fail like a dead broker.
            synth: s
                .synth
                .clone()
                .filter(|_| s.clusters[cluster].name != "dr-us-east"),
            client: s.clients.get(cluster).cloned().flatten(),
            registry: s.registries.get(cluster).cloned().flatten(),
            plans: s.plans.clone(),
            next_plan: s.next_plan.clone(),
        }
    };
    tokio::spawn(f(ctx));
}

/// The route of `profile`'s `via`, started on first use (no network I/O).
/// `Ok(None)` only when the profile is direct; an invalid or unstartable `via`
/// is an error, never a silent direct connection. Messages show the `via` with
/// credentials masked.
pub(crate) fn route_for(routes: &Routes, profile: &Profile) -> Result<Option<Arc<Route>>, String> {
    let via = profile.via().map_err(|e| e.to_string())?;
    let Some(via) = via else {
        return Ok(None);
    };
    routes.get(&via).map(Some).map_err(|e| {
        format!(
            "cannot set up via {via} for {}: {e}",
            profile.display_name()
        )
    })
}

/// Schema Registry settings of `profile`, reaching the registry through the
/// cluster's route like the CLI does. Fails closed: when the route cannot be
/// set up there is no registry handle, not a direct one.
fn registry_config(
    profile: &Profile,
    routes: &Routes,
) -> Result<Option<kaf_core::codec::registry::RegistryConfig>, Failure> {
    let route = route_for(routes, profile).map_err(|e| {
        Failure::error(
            format!("Schema Registry route is invalid: {e}"),
            vec!["Fix via in ~/.kaf/config or pass --via.".into()],
        )
    })?;
    profile
        .schema_registry_config_via(route.as_deref())
        .map_err(|e| {
            Failure::error(
                format!("Schema Registry config is invalid: {e}"),
                vec!["Fix schema-registry in ~/.kaf/config.".into()],
            )
        })
}

fn registry_handle(profile: &Profile, routes: &Routes) -> Option<RegistryHandle> {
    match registry_config(profile, routes) {
        Ok(None) => None,
        Ok(Some(cfg)) => Some(
            kaf_core::codec::RegistryClient::new(cfg)
                .map(Arc::new)
                .map_err(|e| {
                    Failure::error(
                        format!("Schema Registry config is invalid: {e}"),
                        vec!["Fix schema-registry in ~/.kaf/config.".into()],
                    )
                }),
        ),
        Err(e) => Some(Err(e)),
    }
}

async fn probe(st: Arc<tokio::sync::Mutex<State>>, i: usize) {
    let (tx, synthetic, profile, routes) = {
        let mut s = st.lock().await;
        if i >= s.clusters.len() || s.dropped[i] {
            return;
        }
        let profile = s.profiles.get(i).cloned().flatten();
        if let Some(p) = &profile {
            s.registries[i] = registry_handle(p, &s.routes);
        }
        (
            s.tx.clone(),
            matches!(s.mode, Mode::Synthetic(_)),
            profile,
            s.routes.clone(),
        )
    };
    let _ = tx
        .send(Msg::Status {
            cluster: i,
            status: Status::Connecting,
        })
        .await;
    let started = Instant::now();
    let status = if synthetic {
        tokio::time::sleep(Duration::from_millis(250 + 200 * i as u64)).await;
        let name = st.lock().await.clusters[i].name.clone();
        if name == "dr-us-east" {
            Status::Err(
                "connection refused (b-1.dr-us-east:9092); check VPN or run kaf doctor".into(),
            )
        } else {
            Status::Ok {
                brokers: [6, 3, 1][i % 3],
                latency_ms: [24, 41, 1][i % 3],
            }
        }
    } else if let Some(profile) = profile {
        match connect(&profile, &routes).await {
            Ok(client) => match client.describe_cluster().await {
                Ok(info) => {
                    let mut s = st.lock().await;
                    // Dropped while connecting: the connection closes here.
                    if !s.dropped[i] {
                        s.clients[i] = Some(Arc::new(client));
                    }
                    Status::Ok {
                        brokers: info.brokers.len(),
                        latency_ms: started.elapsed().as_millis() as u64,
                    }
                }
                Err(e) => Status::Err(e.to_string()),
            },
            Err(e) => Status::Err(e),
        }
    } else {
        Status::Err("this entry is invalid; fix it in the config".into())
    };
    let _ = tx.send(Msg::Status { cluster: i, status }).await;
}

/// Connects to `profile` through its `via` route if it has one (like the CLI). A
/// route that cannot be set up fails the connection; it never falls back to direct.
pub(crate) async fn connect(profile: &Profile, routes: &Routes) -> Result<Client, String> {
    let mut spec = profile.connect_spec().map_err(|e| e.to_string())?;
    spec.timeout = Duration::from_secs(5);
    let route = route_for(routes, profile)?;
    let path = route
        .as_ref()
        .map(|r| format!(" through {}", r.description()))
        .unwrap_or_default();
    let attempt = async {
        if let Some(r) = &route {
            r.ready().await.map_err(|e| {
                format!(
                    "cannot set up {} for {}: {e}",
                    r.description(),
                    profile.display_name()
                )
            })?;
        }
        spec.proxy = route.as_ref().and_then(|r| r.proxy());
        Client::connect(&spec).await.map_err(|e| {
            let mut msg = format!("cannot connect to {}{path}: {e}", spec.bootstrap.join(","));
            if let Some(t) = route.as_ref().and_then(|r| r.last_error()) {
                msg.push_str(&format!("; tunnel: {t}"));
            }
            msg
        })
    };
    match tokio::time::timeout(Duration::from_secs(6), attempt).await {
        Ok(r) => r,
        Err(_) => Err(format!(
            "timed out connecting to {}{path}",
            profile.cluster.brokers.join(",")
        )),
    }
}

async fn list_topics(st: Arc<tokio::sync::Mutex<State>>, i: usize) {
    let started = Instant::now();
    let (tx, synthetic, client) = {
        let s = st.lock().await;
        let synthetic = match s.mode {
            Mode::Synthetic(o) => Some(o),
            Mode::Kafka => None,
        };
        (s.tx.clone(), synthetic, s.clients.get(i).cloned().flatten())
    };
    let result = match (synthetic, client) {
        (Some(opts), _) => {
            let n = match i {
                0 => opts.topics,
                1 => opts.topics / 4,
                _ => 40,
            };
            Ok(synthetic_topics(n, i as u64))
        }
        (None, Some(client)) => client
            .list_topics(false)
            .await
            .map(|ts| {
                ts.into_iter()
                    .map(|t| TopicRow {
                        name: t.name,
                        partitions: t.partitions,
                        replicas: t.replication_factor,
                        records: None,
                        rate: None,
                        spark: [0; 12],
                    })
                    .collect()
            })
            .map_err(|e| e.to_string()),
        (None, None) => Err("not connected".into()),
    };
    let _ = tx
        .send(Msg::Topics {
            cluster: i,
            result,
            elapsed: started.elapsed(),
        })
        .await;
}

const TEAMS: &[&str] = &[
    "payments",
    "orders",
    "checkout",
    "inventory",
    "shipping",
    "identity",
    "search",
    "billing",
    "fraud",
    "catalog",
    "pricing",
    "notifications",
    "analytics",
    "ledger",
    "risk",
    "growth",
];
const ENTITIES: &[&str] = &[
    "order", "payment", "customer", "invoice", "refund", "shipment", "session", "cart", "account",
    "price", "sku", "event", "audit", "click", "transfer", "user",
];
const VERBS: &[&str] = &[
    "created",
    "updated",
    "deleted",
    "snapshot",
    "changelog",
    "dlq",
    "retry",
    "enriched",
    "compacted",
    "requested",
    "settled",
    "failed",
];

fn synthetic_topics(n: usize, seed: u64) -> Vec<TopicRow> {
    let mut rng = fastrand::Rng::with_seed(42 + seed);
    let mut seen = std::collections::HashSet::new();
    let mut out = Vec::with_capacity(n);
    for name in ["orders", "payments.settled", "audit.log"] {
        seen.insert(name.to_string());
        out.push(topic_row(&mut rng, name.to_string(), true));
    }
    while out.len() < n {
        let team = TEAMS[rng.usize(..TEAMS.len())];
        let ent = ENTITIES[rng.usize(..ENTITIES.len())];
        let verb = VERBS[rng.usize(..VERBS.len())];
        let name = match rng.u8(..4) {
            0 => format!("{team}.{ent}.{verb}"),
            1 => format!("{team}.{ent}-{verb}.v{}", rng.u8(1..4)),
            2 => format!("{team}-{ent}-{verb}-{}", rng.u16(..1000)),
            _ => format!("{team}.{ent}.{verb}.{}", rng.u16(..1000)),
        };
        if seen.insert(name.clone()) {
            out.push(topic_row(&mut rng, name, false));
        }
    }
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

fn topic_row(rng: &mut fastrand::Rng, name: String, big: bool) -> TopicRow {
    let records = if big {
        rng.u64(1_000_000..90_000_000)
    } else {
        10u64.pow(rng.u32(1..8)) * rng.u64(1..10)
    };
    let rate = if rng.u8(..4) == 0 {
        0.0
    } else {
        rng.f32() * 2000.0
    };
    let mut spark = [0u8; 12];
    let mut v = rng.u8(2..6) as i32;
    for s in &mut spark {
        v = (v + rng.i32(-2..=2)).clamp(0, 7);
        *s = if rate == 0.0 { 0 } else { v as u8 };
    }
    TopicRow {
        name,
        partitions: [1, 3, 6, 12, 24, 48][rng.usize(..6)],
        replicas: if rng.u8(..10) == 0 { 1 } else { 3 },
        records: Some(records),
        rate: Some(rate),
        spark,
    }
}

const NAMES: &[&str] = &[
    "Ada Lovelace",
    "Alan Turing",
    "Grace Hopper",
    "Edsger Dijkstra",
    "Barbara Liskov",
    "Ken Thompson",
    "Margaret Hamilton",
    "Donald Knuth",
    "Radia Perlman",
    "Leslie Lamport",
];
const STATUS: &[&str] = &[
    "created",
    "paid",
    "packed",
    "shipped",
    "delivered",
    "refunded",
];
const TIERS: &[&str] = &["free", "pro", "gold", "enterprise"];
const CURRENCIES: &[&str] = &["EUR", "USD", "GBP", "CHF"];

fn synthetic_value(rng: &mut fastrand::Rng, ts: i64, out: &mut Vec<u8>) {
    use std::io::Write;
    let items = rng.usize(1..4);
    let mut total = 0.0;
    let _ = write!(
        out,
        r#"{{"order_id":"ord_{:016x}","customer":{{"id":"cus_{:08x}","name":"{}","tier":"{}"}},"items":["#,
        rng.u64(..),
        rng.u32(..),
        NAMES[rng.usize(..NAMES.len())],
        TIERS[rng.usize(..TIERS.len())]
    );
    for i in 0..items {
        let price = rng.u32(199..19999) as f64 / 100.0;
        let qty = rng.u32(1..5);
        total += price * qty as f64;
        if i > 0 {
            out.push(b',');
        }
        let _ = write!(
            out,
            r#"{{"sku":"SKU-{:05}","qty":{qty},"price":{price:.2}}}"#,
            rng.u32(..99999)
        );
    }
    let _ = write!(
        out,
        r#"],"total":{total:.2},"currency":"{}","status":"{}","gift":{},"coupon":{},"created_at":{ts}}}"#,
        CURRENCIES[rng.usize(..CURRENCIES.len())],
        STATUS[rng.usize(..STATUS.len())],
        rng.bool(),
        if rng.u8(..5) == 0 {
            "\"WELCOME10\""
        } else {
            "null"
        },
    );
}

/// Schema chips of the synthetic "orders" topic: three versions of `orders-value`.
fn synthetic_chips(topic: &str) -> Vec<Arc<crate::store::Chip>> {
    if topic != "orders" && !topic.starts_with("payments.") {
        return Vec::new();
    }
    (1..=3)
        .map(|v| {
            Arc::new(crate::store::Chip {
                format: "avro".into(),
                id: Some(100 + i64::from(v)),
                subject: Some(format!("{topic}-value")),
                version: Some(v),
                source: Some("prefix-v0".into()),
                ..Default::default()
            })
        })
        .collect()
}

/// Round-robin partitions and a per-record seed keep offsets, timestamps
/// and payloads stable when the same synthetic log is queried again.
struct SyntheticLog {
    records: usize,
    partitions: usize,
    start_ms: i64,
    chips: Vec<Arc<Chip>>,
    read: ReadSpec,
}

impl SyntheticLog {
    fn new(topic: &str, partitions: i32, records: usize, epoch: i64, read: ReadSpec) -> Self {
        Self {
            records,
            partitions: partitions.max(1) as usize,
            start_ms: epoch - records as i64 * 11,
            chips: synthetic_chips(topic),
            read,
        }
    }

    /// The backfill's end offset of partition `p`.
    fn high(&self, p: i32) -> i64 {
        (self.records.saturating_sub(p as usize)).div_ceil(self.partitions) as i64
    }

    /// The first backfilled offset of partition `p` (time is filtered per record).
    fn start(&self, p: i32) -> i64 {
        let high = self.high(p);
        match self.read.start {
            Start::Latest => high,
            Start::Offset(n) => n.clamp(0, high),
            Start::Tail(n) => (high - n).max(0),
            Start::Timestamp(_) | Start::Earliest | Start::Group(_) => 0,
        }
    }

    fn selected(&self, p: i32) -> bool {
        self.read
            .partitions
            .as_ref()
            .is_none_or(|ps| ps.contains(&p))
    }

    fn ranges(&self) -> Vec<ReadRange> {
        (0..self.partitions as i32)
            .filter(|&p| self.selected(p))
            .map(|p| {
                let (high, start) = (self.high(p), self.start(p));
                ReadRange {
                    partition: p,
                    low: 0,
                    high,
                    start,
                    end: match self.read.stop {
                        Stop::Follow => None,
                        Stop::Count(n) => Some(high.min(start.saturating_add(n))),
                        Stop::End | Stop::Before(_) => Some(high),
                    },
                }
            })
            .collect()
    }

    fn batch(&self, base: usize, n: usize, live_ms: Option<i64>) -> Batch {
        let mut batch = Batch::with_capacity(n, n * 330);
        let mut val = Vec::with_capacity(512);
        for i in base..base + n {
            let p = (i % self.partitions) as i32;
            let o = (i / self.partitions) as i64;
            let t = live_ms.unwrap_or_else(|| self.start_ms + i as i64 * 11);
            if !self.selected(p) || !self.read.includes_time(t) {
                continue;
            }
            if live_ms.is_none() {
                let start = self.start(p);
                if o < start || matches!(self.read.stop, Stop::Count(n) if o >= start + n) {
                    continue;
                }
            }
            let mut rng = fastrand::Rng::with_seed(i as u64 + 1);
            val.clear();
            synthetic_value(&mut rng, t, &mut val);
            let key = format!("customer-{}", rng.u32(..50_000));
            let headers = (rng.u8(..8) == 0).then(|| {
                vec![
                    Header::new("trace-id", Some(format!("{:032x}", rng.u128(..)).into())),
                    Header::new("source", Some(Bytes::from_static(b"checkout-api"))),
                ]
                .into_boxed_slice()
            });
            let chip = self
                .chips
                .get((i * 3 / self.records.max(1)).min(2))
                .cloned();
            batch
                .push(t, p, o, Some(key.as_bytes()), Some(&val), headers)
                .value_chip = chip;
        }
        if batch.recs.len() < n {
            batch.arena.shrink_to_fit();
        }
        batch
    }
}

async fn synthetic_stream(
    session: u64,
    log: SyntheticLog,
    rate: u32,
    live: Arc<AtomicBool>,
    tx: mpsc::Sender<Msg>,
) {
    if let Start::Group(g) = &log.read.start {
        let error = format!("synthetic data has no committed offsets for group {g}");
        let _ = tx.send(Msg::StreamError { session, error }).await;
        return;
    }
    let ranges = log.ranges();
    if tx.send(Msg::Ranges { session, ranges }).await.is_err() {
        return;
    }
    let log = Arc::new(log);
    let mut done = 0usize;
    let mut buffered = 0;
    // Backfill: generate on a blocking thread in batches so the UI shows progress.
    while done < log.records {
        let n = (log.records - done).min(25_000);
        let source = log.clone();
        let batch = tokio::task::spawn_blocking(move || source.batch(done, n, None))
            .await
            .expect("generator");
        done += n;
        buffered += batch.recs.len();
        if !batch.recs.is_empty() && tx.send(Msg::Records { session, batch }).await.is_err() {
            return;
        }
    }
    let _ = tx.send(Msg::Loaded { session }).await;
    // Live tail: rate records/s (0 = none), paced by elapsed time so any
    // rate is honoured (also below 100/s and across skipped ticks).
    if rate == 0 || !log.read.follows() {
        let _ = tx
            .send(Msg::Stopped {
                session,
                reason: StopReason::Ended,
            })
            .await;
        return;
    }
    // Backfill plus live never buffer more than this (bounded memory).
    // Allow a full tail window after the requested backfill, even at the 1M default.
    let limit = buffered.saturating_add(MAX_RECORDS);
    let mut tick = tokio::time::interval(Duration::from_millis(10));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut pacer = Pacer::new(rate);
    loop {
        tick.tick().await;
        if !live.load(Ordering::Relaxed) {
            pacer.pause();
            continue;
        }
        if buffered >= limit {
            let reason = StopReason::Limit {
                records: buffered,
                bytes: 0,
            };
            let _ = tx.send(Msg::Stopped { session, reason }).await;
            return;
        }
        let n = pacer.take(Instant::now()).min(limit - buffered);
        if n == 0 {
            continue;
        }
        let batch = log.batch(done, n, Some(kaf_core::time::now_ms()));
        done += n;
        buffered += batch.recs.len();
        if !batch.recs.is_empty() && tx.send(Msg::Records { session, batch }).await.is_err() {
            return;
        }
    }
}

/// Paces the synthetic live tail from elapsed time: fractional records carry
/// over, so rates below 100/s work and skipped ticks are made up (bounded).
#[derive(Debug)]
struct Pacer {
    rate: f64,
    carry: f64,
    last: Option<Instant>,
}

impl Pacer {
    /// Longest interval credited at once, so a stall never causes a burst.
    const MAX_STEP: Duration = Duration::from_millis(250);

    fn new(rate: u32) -> Self {
        Self {
            rate: rate as f64,
            carry: 0.0,
            last: None,
        }
    }

    /// Whole records due at `now` (the first call only starts the clock).
    fn take(&mut self, now: Instant) -> usize {
        let dt = self
            .last
            .map_or(Duration::ZERO, |l| now.saturating_duration_since(l))
            .min(Self::MAX_STEP);
        self.last = Some(now);
        self.carry += self.rate * dt.as_secs_f64();
        let n = self.carry as usize;
        self.carry -= n as f64;
        n
    }

    /// Live is off: time passing earns nothing.
    fn pause(&mut self) {
        self.last = None;
        self.carry = 0.0;
    }
}

/// Upper bound of buffered records for a real topic (no eviction). When it is
/// reached the stream stops and reports [`StopReason::Limit`]; the buffered
/// records stay browsable, the tail does not continue.
const MAX_RECORDS: usize = 1_000_000;

/// Upper bound of buffered payload bytes (keys, values, headers plus a fixed
/// per-record overhead) for a real topic, so a few huge records cannot exhaust
/// memory long before `MAX_RECORDS`.
const MAX_BYTES: usize = 512 << 20;

/// Fixed bookkeeping cost charged per record on top of its payload.
const RECORD_OVERHEAD: usize = size_of::<RecMeta>();
const HEADER_OVERHEAD: usize = size_of::<Header>();
const CHIP_OVERHEAD: usize = size_of::<Chip>() + 2 * size_of::<usize>();

/// Admits records into the bounded buffer of a real stream. Sizes are what is
/// actually stored (decoded JSON or raw value, key, header strings, schema chip,
/// fixed overheads), not the bytes fetched from the broker.
#[derive(Debug)]
struct StreamBudget {
    max_records: usize,
    max_bytes: usize,
    records: usize,
    bytes: usize,
}

impl StreamBudget {
    fn new(max_records: usize, max_bytes: usize) -> Self {
        Self {
            max_records,
            max_bytes,
            records: 0,
            bytes: 0,
        }
    }

    /// Whether one more record of `size` bytes fits.
    fn fits(&self, size: usize) -> bool {
        self.records < self.max_records && size <= self.max_bytes.saturating_sub(self.bytes)
    }

    /// Charges one record of `size` bytes; `false` (nothing charged) when it
    /// does not fit.
    fn admit(&mut self, size: usize) -> bool {
        if !self.fits(size) {
            return false;
        }
        self.records += 1;
        self.bytes += size;
        true
    }

    /// No further record can be admitted: the record limit is reached or not even
    /// a minimal record (overhead only) fits in the remaining bytes.
    fn full(&self) -> bool {
        !self.fits(RECORD_OVERHEAD)
    }

    /// Bytes still available, to cap up-front allocations.
    fn remaining_bytes(&self) -> usize {
        self.max_bytes.saturating_sub(self.bytes)
    }

    fn reason(&self) -> StopReason {
        StopReason::Limit {
            records: self.records,
            bytes: self.bytes,
        }
    }
}

fn headers_size(headers: &[Header]) -> usize {
    headers
        .iter()
        .map(|h| HEADER_OVERHEAD + h.key.len() + h.value.as_ref().map_or(0, Bytes::len))
        .sum()
}

/// Charge the full writer identity including heap allocations for masking paths.
fn chip_size(c: &Chip) -> usize {
    CHIP_OVERHEAD
        + c.format.capacity()
        + [&c.guid, &c.subject, &c.context, &c.source, &c.message_type]
            .into_iter()
            .flatten()
            .map(String::capacity)
            .sum::<usize>()
        + c.encrypted.capacity() * size_of::<String>()
        + c.encrypted.iter().map(String::capacity).sum::<usize>()
}

fn schema_decoder(
    registry: Option<Arc<kaf_core::codec::RegistryClient>>,
) -> Option<kaf_core::record_codec::SchemaDecoder> {
    let registry = registry?;
    let opts = kaf_core::codec::DecoderOptions {
        resolve_subjects: true,
        ..Default::default()
    };
    kaf_core::codec::Decoder::new(Some(registry), opts)
        .ok()
        .map(|d| kaf_core::record_codec::SchemaDecoder(Arc::new(d)))
}

#[derive(Default)]
struct Side<'a> {
    bytes: Option<Cow<'a, [u8]>>,
    chip: Option<Arc<Chip>>,
    unresolved: bool,
}

/// Resolve both frames before rendering: either side may reveal protection
/// for the other. Keep ordinary unframed data borrowed from the fetch batch.
async fn decode_sides<'a>(
    decoder: Option<&kaf_core::record_codec::SchemaDecoder>,
    topic: &str,
    headers: &[Header],
    key: Option<&'a [u8]>,
    value: Option<&'a [u8]>,
) -> [Side<'a>; 2] {
    use kaf_core::record::format::DecodedRecord;
    let framed = |name: &str, bytes: &[u8]| {
        headers.iter().any(|h| h.key == name)
            || matches!(wire::parse_prefix(bytes), wire::Prefix::Registry(_))
    };
    let k = key.filter(|b| framed(wire::KEY_SCHEMA_ID_HEADER, b));
    let v = value.filter(|b| framed(wire::VALUE_SCHEMA_ID_HEADER, b));
    let [dk, dv] = match decoder {
        Some(dec) => DecodedRecord::decode_sides(topic, headers, k, v, dec).await,
        None => [None, None],
    };
    [(key, k, dk), (value, v, dv)].map(|(bytes, frame, decoded)| {
        if frame.is_none() {
            return Side {
                bytes: bytes.map(Cow::Borrowed),
                ..Default::default()
            };
        }
        if let Some(d) = decoded
            && let Some(chip) = d.schema
        {
            return Side {
                bytes: Some(Cow::Owned(
                    Box::<str>::from(d.json).into_string().into_bytes(),
                )),
                chip: Some(Arc::new(chip)),
                unresolved: false,
            };
        }
        // Never store a raw fallback for an unresolved frame, even if UTF-8.
        Side {
            bytes: Some(Cow::Borrowed(b"<schema unresolved>")),
            chip: None,
            unresolved: true,
        }
    })
}

/// Resolves a read into per-partition offset ranges, each with the
/// partition's end offset at planning time.
async fn plan_read(
    client: &Client,
    topic: &str,
    read: &ReadSpec,
) -> Result<Vec<(PartitionRange, i64)>, String> {
    let err = |e: kaf_core::client::Error| e.to_string();
    // Plan against the end snapshot: it carries each partition's end offset.
    let snapshot = ConsumeOptions {
        topic: topic.to_string(),
        partitions: read.partitions.clone(),
        start: read.offset_start(),
        follow: false,
        read_committed: false,
    };
    let mut ranges = client.plan_consume(&snapshot).await.map_err(err)?;
    if let Start::Group(group) = &read.start {
        let wanted: Vec<(String, i32)> = ranges
            .iter()
            .map(|r| (topic.to_string(), r.partition))
            .collect();
        let committed = client
            .committed_offsets(group, Some(&wanted))
            .await
            .map_err(err)?;
        if committed.iter().all(|c| c.offset.is_none()) {
            return Err(format!(
                "group {group} has no committed offsets on {topic}{}",
                if read.partitions.is_some() {
                    " in these partitions"
                } else {
                    ""
                }
            ));
        }
        for r in &mut ranges {
            let high = r.end.unwrap_or(r.low).max(r.low);
            // Uncommitted partitions have nothing the group has not read yet
            // to show: they start at the end.
            let at = committed
                .iter()
                .find(|c| c.partition == r.partition)
                .and_then(|c| c.offset);
            r.start = Some(at.unwrap_or(high).clamp(r.low, high));
        }
    }
    Ok(ranges
        .into_iter()
        .map(|mut r| {
            let high = r.end.unwrap_or(r.low);
            r.end = match read.stop {
                Stop::Follow => None,
                Stop::End | Stop::Before(_) => Some(high),
                Stop::Count(n) => Some(high.min(r.start.unwrap_or(r.low).saturating_add(n))),
            };
            (r, high)
        })
        .collect())
}

async fn kafka_stream(
    session: u64,
    client: Option<Arc<Client>>,
    registry: Option<Arc<kaf_core::codec::RegistryClient>>,
    topic: String,
    query: ReadSpec,
    tx: mpsc::Sender<Msg>,
) {
    let decoder = schema_decoder(registry);
    let Some(client) = client else {
        let _ = tx
            .send(Msg::StreamError {
                session,
                error: "not connected to this cluster".into(),
            })
            .await;
        return;
    };
    let follow = query.follows();
    let opened = async {
        let ranges = plan_read(&client, &topic, &query).await?;
        let shown = ranges.iter().map(|(r, high)| ReadRange {
            partition: r.partition,
            low: r.low,
            high: *high,
            start: r.start.unwrap_or(r.low),
            end: r.end,
        });
        let _ = tx
            .send(Msg::Ranges {
                session,
                ranges: shown.collect(),
            })
            .await;
        let ranges = ranges.into_iter().map(|(r, _)| r).collect();
        client
            .open_stream(&topic, ranges, follow, false)
            .await
            .map_err(|e| e.to_string())
    };
    let mut stream = match opened.await {
        Ok(s) => s,
        Err(error) => {
            let _ = tx.send(Msg::StreamError { session, error }).await;
            return;
        }
    };
    let mut budget = StreamBudget::new(MAX_RECORDS, MAX_BYTES);
    let mut loaded = false;
    loop {
        match stream.next_batch().await {
            Ok(Some(mut recs)) => {
                if recs.is_empty() {
                    if !loaded && follow {
                        loaded = true;
                        let _ = tx.send(Msg::Loaded { session }).await;
                    }
                    continue;
                }
                recs.retain(|r| query.includes_time(r.timestamp));
                if recs.is_empty() {
                    continue;
                }
                // Admit by the size of what is stored (decoded JSON or raw value,
                // key, headers, chip), record by record (audit: no silent
                // truncation, bounded memory); the rest is reported via Stopped.
                let raw: usize = recs
                    .iter()
                    .map(|r| {
                        r.value.as_ref().map_or(0, |v| v.len())
                            + r.key.as_ref().map_or(0, |k| k.len())
                    })
                    .sum();
                let mut batch = Batch::with_capacity(recs.len(), raw.min(budget.remaining_bytes()));
                let mut rejected = false;
                for r in &recs {
                    let mut extra = headers_size(&r.headers);
                    if !budget.fits(RECORD_OVERHEAD + extra) {
                        rejected = true;
                        break;
                    }
                    let [key, value] = decode_sides(
                        decoder.as_ref(),
                        &topic,
                        &r.headers,
                        r.key.as_deref(),
                        r.value.as_deref(),
                    )
                    .await;
                    for chip in [&key.chip, &value.chip].into_iter().flatten() {
                        extra += chip_size(chip);
                    }
                    let size = RECORD_OVERHEAD
                        + extra
                        + key.bytes.as_deref().map_or(0, <[u8]>::len)
                        + value.bytes.as_deref().map_or(0, <[u8]>::len);
                    if !budget.admit(size) {
                        rejected = true;
                        break;
                    }
                    // Detach header slices from Kafka's (possibly much larger) fetch buffer.
                    let headers = (!r.headers.is_empty()).then(|| {
                        r.headers
                            .iter()
                            .map(|h| {
                                Header::new(
                                    h.key.clone(),
                                    h.value.as_deref().map(Bytes::copy_from_slice),
                                )
                            })
                            .collect()
                    });
                    batch.extra_bytes += extra;
                    let meta = batch.push(
                        r.timestamp,
                        r.partition,
                        r.offset,
                        key.bytes.as_deref(),
                        value.bytes.as_deref(),
                        headers,
                    );
                    meta.key_chip = key.chip;
                    meta.value_chip = value.chip;
                    meta.unresolved = key.unresolved || value.unresolved;
                }
                batch.arena.shrink_to_fit();
                // Admitted records are always delivered before Stopped, in order.
                if !batch.recs.is_empty() && tx.send(Msg::Records { session, batch }).await.is_err()
                {
                    return;
                }
                // A busy live topic may never yield an idle poll. The first
                // batch is enough to start displaying the live rate and detail.
                if !loaded && query.starts_live() && budget.records > 0 {
                    loaded = true;
                    let _ = tx.send(Msg::Loaded { session }).await;
                }
                if rejected || budget.full() {
                    let reason = budget.reason();
                    let _ = tx.send(Msg::Stopped { session, reason }).await;
                    return;
                }
            }
            Ok(None) => {
                if !follow {
                    let _ = tx.send(Msg::Loaded { session }).await;
                }
                let _ = tx
                    .send(Msg::Stopped {
                        session,
                        reason: StopReason::Ended,
                    })
                    .await;
                return;
            }
            Err(e) => {
                let _ = tx
                    .send(Msg::StreamError {
                        session,
                        error: e.to_string(),
                    })
                    .await;
                return;
            }
        }
    }
}

/// Test hook: runs the app's real stream (with schema decoding) from the start of a topic.
#[cfg(test)]
pub(crate) async fn kafka_stream_for_test(
    session: u64,
    client: Arc<Client>,
    registry: Option<Arc<kaf_core::codec::RegistryClient>>,
    topic: String,
    tx: mpsc::Sender<Msg>,
) {
    kafka_stream(
        session,
        Some(client),
        registry,
        topic,
        ReadSpec::from(Start::Earliest),
        tx,
    )
    .await;
}

#[cfg(test)]
pub(crate) fn kafka_clusters_for_test(
    path: std::path::PathBuf,
) -> (Vec<ClusterEntry>, Vec<Profile>, String) {
    kafka_clusters(Some(path), None, &mut None).unwrap()
}

#[cfg(test)]
pub(crate) fn kafka_clusters_via_for_test(
    path: std::path::PathBuf,
    via: Option<String>,
) -> (Vec<ClusterEntry>, Vec<Profile>, String) {
    kafka_clusters(Some(path), via, &mut None).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use kaf_core::client::{Bytes, Header, NewTopicSpec, ProduceRecord, ProducerOptions};

    #[test]
    fn startup_respects_current_cluster_and_rejects_unknown_selection() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config");
        std::fs::write(&path, "current-cluster: b\nclusters: [{name: a, brokers: ['a:9092']}, {name: b, brokers: ['b:9092']}]\n").unwrap();
        let mut selected = None;
        kafka_clusters(Some(path.clone()), None, &mut selected).unwrap();
        assert_eq!(selected.as_deref(), Some("b"));
        selected = Some("missing".into());
        let err = start(Mode::Kafka, Some(path), None, &mut selected)
            .err()
            .unwrap();
        assert!(err.contains("unknown cluster"));
    }

    #[test]
    fn synthetic_values_are_json() {
        let log = SyntheticLog::new("orders", 4, 100, 2000, ReadSpec::from(Start::Earliest));
        let b = log.batch(0, 100, None);
        assert_eq!(b.recs.len(), 100);
        assert_eq!(b.recs.last().unwrap().offset, 24);
        for r in &b.recs {
            let v = &b.arena[r.val_off as usize..(r.val_off + r.val_len) as usize];
            serde_json::from_slice::<serde_json::Value>(v).expect("valid JSON");
        }
    }

    #[test]
    fn synthetic_queries_keep_partition_offsets_across_batches() {
        let mut log = SyntheticLog::new(
            "orders",
            3,
            10,
            1110,
            ReadSpec {
                start: Start::Tail(2),
                partitions: Some(vec![0, 2]),
                stop: Stop::Follow,
            },
        );
        let rows = |b: Batch| {
            b.recs
                .into_iter()
                .map(|r| (r.partition, r.offset))
                .collect::<Vec<_>>()
        };
        assert_eq!(rows(log.batch(0, 6, None)), [(2, 1)]);
        assert_eq!(rows(log.batch(6, 4, None)), [(0, 2), (2, 2), (0, 3)]);
        log.read.start = Start::Offset(3);
        assert_eq!(rows(log.batch(0, 10, None)), [(0, 3)]);
        log.read.start = Start::Latest;
        assert!(log.batch(0, 10, None).recs.is_empty());
        assert_eq!(rows(log.batch(10, 3, Some(1120))), [(2, 3), (0, 4)]);
        log.read.start = Start::Timestamp(1033);
        log.read.stop = Stop::Before(1066);
        assert_eq!(rows(log.batch(0, 10, None)), [(0, 1), (2, 1)]);
        log.read.start = Start::Offset(1);
        log.read.stop = Stop::Count(2);
        assert_eq!(
            rows(log.batch(0, 10, None)),
            [(0, 1), (2, 1), (0, 2), (2, 2)]
        );
        let r = log.ranges();
        assert_eq!(
            r.iter()
                .map(|r| (r.partition, r.start, r.end))
                .collect::<Vec<_>>(),
            [(0, 1, Some(3)), (2, 1, Some(3))]
        );
        assert_eq!(r[0].high, 4);
    }

    #[test]
    fn budget_limits_records_and_bytes() {
        let mut b = StreamBudget::new(3, 160 + RECORD_OVERHEAD);
        assert!(b.admit(80) && b.admit(80));
        assert!(!b.admit(80), "byte limit");
        assert!(!b.full(), "a minimal record still fits");
        assert!(b.admit(RECORD_OVERHEAD));
        assert!(b.full());
        assert!(!b.admit(0), "record limit");
        assert_eq!(
            b.reason(),
            StopReason::Limit {
                records: 3,
                bytes: 160 + RECORD_OVERHEAD
            }
        );
    }

    #[test]
    fn budget_is_full_when_no_minimal_record_fits() {
        let mut b = StreamBudget::new(10, 170);
        assert!(b.admit(80));
        assert!(!b.full());
        assert!(b.admit(80), "10 bytes left");
        assert!(b.full(), "less than the per-record overhead is left");
        assert_eq!(b.remaining_bytes(), 10);
    }

    #[test]
    fn stored_size_counts_everything_stored() {
        let hs = [
            Header::new("k", None),
            Header::new("bin", Some(Bytes::from_static(&[0xff, 0xfe]))),
        ];
        assert_eq!(headers_size(&hs), HEADER_OVERHEAD * 2 + 6);
        let chip = Chip {
            format: "avro".into(),
            id: Some(1),
            subject: Some("s-value".into()),
            version: Some(1),
            context: Some(".foo".into()),
            guid: Some("g".into()),
            source: Some("header".into()),
            encrypted: vec!["$.ssn".into()],
            ..Default::default()
        };
        assert_eq!(
            chip_size(&chip),
            CHIP_OVERHEAD + 4 + 7 + 4 + 1 + 6 + size_of::<String>() + 5
        );
    }

    #[tokio::test]
    async fn either_side_can_protect_the_other_before_first_record_storage() {
        use kaf_core::codec::{RegistryClient, RegistryConfig};
        use kaf_testkit::registry::{route, serve};
        let guid = "01010101-0101-0101-0101-010101010101";
        let global = serde_json::json!({"schemaType":"JSON","schema":"{}","guid":guid});
        let mut local = global.clone();
        local["ruleSet"] = serde_json::json!({"domainRules":[{"type":"ENCRYPT_PAYLOAD"}]});
        let m = serve(vec![
            route(
                "GET",
                &format!("/schemas/guids/{guid}"),
                200,
                &global.to_string(),
            ),
            route("GET", "/schemas/ids/7", 200, &local.to_string()),
        ])
        .await;
        let raw = br#"{"ssn":"private"}"#.as_slice();
        let framed = b"\0\0\0\0\x07private".as_slice();
        for (header, key, value) in [
            (wire::KEY_SCHEMA_ID_HEADER, raw, framed),
            (wire::VALUE_SCHEMA_ID_HEADER, framed, raw),
        ] {
            let client = RegistryClient::new(RegistryConfig::new(&m.url)).unwrap();
            let decoder = schema_decoder(Some(Arc::new(client)));
            let headers = [Header::new(header, Some(Bytes::from_static(&[1; 17])))];
            let sides = decode_sides(decoder.as_ref(), "t", &headers, Some(key), Some(value)).await;
            for side in sides {
                assert_eq!(side.bytes.as_deref(), Some(br#""<encrypted>""#.as_slice()));
                assert_eq!(side.chip.unwrap().encrypted, ["$"]);
                assert!(!side.unresolved);
            }
        }
    }

    #[tokio::test]
    async fn protected_sides_and_contract_details_are_redacted_before_display() {
        use kaf_core::codec::registry::{RegistryClient, RegistryConfig};
        use serde_json::json;
        let contract = json!({
            "subject": ":.acct:user", "version": 2, "id": 9,
            "schemaType":"AVRO", "schema": r#"{"type":"record","name":"User","fields":[{"name":"id","type":"long"},{"name":"ssn","type":"string","confluent:tags":["PII"]}]}"#,
            "metadata":{"tags":{"User.ssn":["PII"]},"properties":{"owner":"billing","token":"secret1"},"sensitive":["token"]},
            "ruleSet":{"domainRules":[{"name":"encrypt","kind":"TRANSFORM","mode":"WRITEREAD","type":"ENCRYPT","tags":["PII"],"params":{"key":"secret2"}}]}
        });
        let mock = kaf_testkit::registry::serve_with(move |method, target, _, _| {
            assert_eq!(method, "GET");
            let path = target.split('?').next().unwrap().replace("%3A", ":");
            let data = match path.as_str() {
                "/contexts/.acct/schemas/ids/9" | "/subjects/:.acct:user/versions/2" => {
                    contract.clone()
                }
                "/contexts/.acct/schemas/ids/9/versions" => {
                    json!([{"subject":":.acct:user","version":2}])
                }
                "/subjects/:.acct:user/versions" => json!([2]),
                "/contexts/.acct/subjects" => json!(["user"]),
                "/contexts" => json!([".", ".acct"]),
                _ => {
                    return (
                        404,
                        json!({"error_code":40401,"message":"not set"}).to_string(),
                        vec![],
                    );
                }
            };
            (200, data.to_string(), vec![])
        })
        .await;
        let mut cfg = RegistryConfig::new(&mock.url);
        cfg.context = ".acct".into();
        let registry = Arc::new(RegistryClient::new(cfg).unwrap());
        let decoder = schema_decoder(Some(registry.clone()));
        let hs = [Header::new(
            wire::KEY_SCHEMA_ID_HEADER,
            Some(Bytes::from_static(&[0, 0, 0, 0, 9])),
        )];
        let [key, value] = decode_sides(
            decoder.as_ref(),
            "users",
            &hs,
            Some(b"\x02\x08QUJD"),
            Some(b"\0\0\0\0\x09\x02\x08QUJD"),
        )
        .await;
        for (is_key, side) in [(true, key), (false, value)] {
            let shown: serde_json::Value =
                serde_json::from_slice(side.bytes.as_deref().unwrap()).unwrap();
            assert_eq!(shown, json!({"id":1,"ssn":"<encrypted>"}));
            let chip = side.chip.unwrap();
            assert_eq!(chip.encrypted, ["ssn"]);
            assert_eq!(chip.subject.as_deref(), Some(":.acct:user"));
            assert_eq!(
                chip.source.as_deref(),
                Some(if is_key { "header" } else { "prefix-v0" })
            );
        }
        let (ctx, mut rx) = crate::it::ctx_for(None, Some(Ok(registry)), false);
        admin::list_subjects(ctx.clone(), 42, Some(".acct".into())).await;
        let Some(Msg::Subjects {
            req: 42, result, ..
        }) = rx.recv().await
        else {
            panic!("expected subjects")
        };
        assert_eq!(result.unwrap().subjects, [":.acct:user"]);
        admin::subject_detail(ctx, 43, ":.acct:user".into(), false, Some(2)).await;
        let Some(Msg::SubjectDetail {
            req: 43, result, ..
        }) = rx.recv().await
        else {
            panic!("expected detail")
        };
        let shown = &result.unwrap().versions[0].contract;
        assert!(shown.contains("PII") && shown.contains("billing") && shown.contains("ENCRYPT"));
        assert!(!shown.contains("secret"));
    }

    #[tokio::test]
    async fn unresolved_framing_is_not_text_even_when_utf8() {
        for bytes in [
            b"\0\0\0\0\x01secret".as_slice(),
            b"\x01abcdefghijklmnopsecret",
        ] {
            let [side, _] = decode_sides(None, "topic", &[], Some(bytes), None).await;
            assert!(side.unresolved);
            assert_eq!(
                side.bytes.as_deref(),
                Some(b"<schema unresolved>".as_slice())
            );
        }
        let hs = [Header::new(
            wire::KEY_SCHEMA_ID_HEADER,
            Some(Bytes::from_static(b"bad")),
        )];
        let [key, value] = decode_sides(None, "t", &hs, Some(b"secret"), Some(b"plain")).await;
        assert!(key.unresolved);
        assert_eq!(value.bytes.as_deref(), Some(b"plain".as_slice()));
    }

    #[test]
    fn pacer_honours_rates() {
        let t0 = Instant::now();
        let run = |rate: u32, secs: u64| {
            let mut p = Pacer::new(rate);
            let mut n = p.take(t0);
            for i in 1..=secs * 100 {
                n += p.take(t0 + Duration::from_millis(i * 10));
            }
            n
        };
        assert_eq!(run(0, 10), 0, "rate 0 produces nothing");
        // Float carry may lose one record at the very end.
        assert!(
            (99..=100).contains(&run(10, 10)),
            "sub-100 rates are not rounded up"
        );
        assert!((9..=10).contains(&run(1, 10)));
        assert!((4_999..=5_000).contains(&run(5_000, 1)));
        // A stall is credited at most MAX_STEP, and pausing earns nothing.
        let mut p = Pacer::new(1_000);
        p.take(t0);
        assert_eq!(p.take(t0 + Duration::from_secs(60)), 250);
        p.pause();
        assert_eq!(p.take(t0 + Duration::from_secs(120)), 0);
    }

    #[test]
    fn synthetic_topics_are_unique() {
        let t = synthetic_topics(10_000, 0);
        let names: std::collections::HashSet<_> = t.iter().map(|t| &t.name).collect();
        assert_eq!(names.len(), 10_000);
        assert!(t.iter().any(|t| t.name == "orders"));
    }

    /// Headless timings of the data path:
    /// `cargo test --release -p kaf-app-gpui -- --ignored --nocapture headless_timings`.
    #[test]
    #[ignore]
    fn headless_timings() {
        use crate::store::{Filter, Store, fuzzy};
        let t = Instant::now();
        let log = SyntheticLog::new("t", 24, 1_000_000, 0, ReadSpec::from(Start::Earliest));
        let mut store = Store::default();
        for i in 0..40 {
            store.append(log.batch(i * 25_000, 25_000, None));
        }
        eprintln!(
            "generate+append 1M: {:?}, heap {} MiB",
            t.elapsed(),
            store.heap_bytes() >> 20
        );
        let t = Instant::now();
        let mut f = Filter::new(crate::store::Term::parse_all("Grace").unwrap());
        assert!(f.advance(&store, Duration::from_secs(60)));
        eprintln!(
            "substring filter over 1M (smart case): {:?}, {} matches",
            t.elapsed(),
            f.matches.len()
        );
        let topics = synthetic_topics(10_000, 0);
        let t = Instant::now();
        let n = topics
            .iter()
            .filter(|x| fuzzy("pay.stl", &x.name).is_some())
            .count();
        eprintln!("fuzzy over 10k topics: {:?}, {n} matches", t.elapsed());
    }

    /// Real-data path against a broker: consume through the same stream the app uses.
    #[tokio::test]
    async fn kafka_stream_reads_records_and_headers() {
        let Ok(brokers) = std::env::var("KAF_TEST_BROKERS") else {
            eprintln!("KAF_TEST_BROKERS not set; skipping broker test");
            return;
        };
        let cluster = Cluster {
            name: "test".into(),
            brokers: brokers.split(',').map(str::to_string).collect(),
            ..Default::default()
        };
        let cfg = Config {
            clusters: vec![cluster],
            ..Default::default()
        };
        let profile = Profile::select(
            &cfg,
            &Overrides {
                cluster: Some("test".into()),
                ..Default::default()
            },
        )
        .unwrap();
        let client = Arc::new(
            connect(&profile, &Routes::default())
                .await
                .expect("connect"),
        );
        let guard = kaf_testkit::Cleanup::new(&brokers);
        let topic = guard.topic(kaf_testkit::unique("gpui-it-stream"));
        client
            .create_topic(
                &NewTopicSpec {
                    name: topic.clone(),
                    partitions: 3,
                    replication_factor: 1,
                    configs: vec![],
                },
                false,
            )
            .await
            .expect("create topic");
        let producer = client
            .producer(&ProducerOptions::default())
            .await
            .expect("producer");
        let epoch = kaf_core::time::now_ms() - 10_000;
        let mut pending = Vec::new();
        for i in 0..50 {
            // Deliberately non-monotone times (audit C11): offsets 3 and 4
            // fall outside the time range, but offset 5 is back inside it.
            let delta = match i / 3 {
                3 => 5,
                4 => 0,
                5 => 4,
                offset => offset,
            };
            let rec = ProduceRecord {
                partition: Some(i % 3),
                timestamp: Some(epoch + i64::from(delta)),
                key: Some(Bytes::from(format!("k{i}"))),
                value: Some(Bytes::from(format!(r#"{{"n":{i}}}"#))),
                headers: vec![Header::new("h", Some(Bytes::from_static(b"v")))],
            };
            pending.push(producer.enqueue(&topic, rec).await.expect("enqueue"));
        }
        producer.flush().await.expect("flush");
        for delivery in pending {
            delivery.await.expect("delivered");
        }
        let (tx, mut rx) = mpsc::channel(64);
        let task = tokio::spawn(kafka_stream(
            7,
            Some(client.clone()),
            None,
            topic.clone(),
            ReadSpec::from(Start::Earliest),
            tx,
        ));
        let mut got = 0;
        let mut headers = 0;
        while got < 50 {
            match tokio::time::timeout(Duration::from_secs(20), rx.recv())
                .await
                .expect("records in time")
            {
                Some(Msg::Records { session, batch }) => {
                    assert_eq!(session, 7);
                    got += batch.recs.len();
                    headers += batch.recs.iter().filter(|r| r.headers.is_some()).count();
                }
                Some(Msg::StreamError { error, .. }) => panic!("{error}"),
                Some(_) => {}
                None => break,
            }
        }
        task.abort();
        assert_eq!(got, 50);
        assert_eq!(headers, 50);

        // A group committed at offset 14 of partition 1, never joined by the read.
        let group = guard.group(kaf_testkit::unique("gpui-it-read"));
        let plan = client
            .plan_offset_commit(
                &group,
                &[(topic.clone(), 1, kaf_core::client::OffsetTarget::Exact(14))],
            )
            .await
            .expect("plan commit");
        client.apply_offset_commit(&plan).await.expect("commit");

        for (start, stop, expected) in [
            (Start::Tail(2), Stop::Follow, vec![15, 16]),
            (Start::Offset(14), Stop::Follow, vec![14, 15, 16]),
            (Start::Offset(3), Stop::Count(2), vec![3, 4]),
            (Start::Group(group.clone()), Stop::End, vec![14, 15, 16]),
            (
                Start::Timestamp(epoch + 1),
                Stop::Before(epoch + 5),
                vec![1, 2, 5],
            ),
            (
                Start::Timestamp(epoch + 20),
                Stop::Before(epoch + 30),
                vec![],
            ),
        ] {
            let until = (stop != Stop::Follow).then_some(());
            let query = ReadSpec {
                start: start.clone(),
                stop,
                partitions: Some(vec![1]),
            };
            let (tx, mut rx) = mpsc::channel(64);
            let task = tokio::spawn(kafka_stream(
                8,
                Some(client.clone()),
                None,
                topic.clone(),
                query,
                tx,
            ));
            let mut offsets = vec![];
            let mut loaded = false;
            let mut ranges = None;
            loop {
                match tokio::time::timeout(Duration::from_secs(20), rx.recv())
                    .await
                    .expect("query in time")
                {
                    Some(Msg::Records { batch, .. }) => {
                        for r in batch.recs {
                            assert_eq!(r.partition, 1);
                            offsets.push(r.offset);
                        }
                    }
                    Some(Msg::Loaded { .. }) => loaded = true,
                    Some(Msg::Ranges { ranges: r, .. }) => {
                        assert!(offsets.is_empty(), "ranges come first");
                        ranges = Some(r);
                    }
                    Some(Msg::Stopped {
                        reason: StopReason::Ended,
                        ..
                    }) if until.is_some() => break,
                    Some(Msg::StreamError { error, .. }) => panic!("{error}"),
                    Some(_) => {}
                    None => panic!("query exited without completion"),
                }
                if until.is_none() && loaded && offsets.len() >= expected.len() {
                    break;
                }
            }
            assert!(loaded);
            task.abort();
            assert_eq!(offsets, expected, "{start:?}");
            let [r] = ranges.expect("ranges").try_into().unwrap();
            assert_eq!((r.partition, r.low, r.high), (1, 0, 17));
            assert_eq!(r.end.is_none(), stop == Stop::Follow);
        }
    }

    /// A "broker" that must never be reached directly.
    async fn trap() -> (tokio::net::TcpListener, String) {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        (l, addr)
    }

    async fn nothing_accepted(l: &tokio::net::TcpListener) -> bool {
        tokio::time::timeout(Duration::from_millis(200), l.accept())
            .await
            .is_err()
    }

    fn profile_of(yaml: &str, via: Option<&str>) -> Profile {
        // A private 0700 directory, removed on drop.
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("config.yaml");
        std::fs::write(&p, yaml).unwrap();
        let (_, mut profiles, _) = kafka_clusters_via_for_test(p, via.map(Into::into));
        profiles.remove(0)
    }

    #[tokio::test]
    async fn a_dropped_slot_is_not_probed() {
        let p = profile_of("clusters:\n- name: a\n  brokers: [\"127.0.0.1:1\"]\n", None);
        let (tx, mut rx) = mpsc::channel(16);
        let st = Arc::new(tokio::sync::Mutex::new(State::new(
            Mode::Kafka,
            vec![entry_of(&p.cluster)],
            vec![Some(p)],
            tx,
        )));
        st.lock().await.drop_cluster(0);
        probe(st.clone(), 0).await;
        assert!(rx.try_recv().is_err(), "no status for a dropped slot");
    }

    #[tokio::test]
    async fn a_probe_that_connects_after_its_slot_dropped_keeps_nothing() {
        let Ok(brokers) = std::env::var("KAF_TEST_BROKERS") else {
            return eprintln!("KAF_TEST_BROKERS not set; skipping");
        };
        let broker = brokers.split(',').next().unwrap().to_string();
        // A proxy to the broker that holds the first connection until the slot is dropped.
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = l.local_addr().unwrap().to_string();
        let (open, gate) = tokio::sync::oneshot::channel::<()>();
        let proxy = tokio::spawn(async move {
            let (mut inbound, _) = l.accept().await.unwrap();
            gate.await.unwrap();
            let mut outbound = tokio::net::TcpStream::connect(&broker).await.unwrap();
            let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
        });
        let p = profile_of(
            &format!(
                "clusters:\n- name: a\n  brokers: [\"{addr}\"]\n  schema-registry-url: http://127.0.0.1:1\n"
            ),
            None,
        );
        let (tx, mut rx) = mpsc::channel(16);
        let st = Arc::new(tokio::sync::Mutex::new(State::new(
            Mode::Kafka,
            vec![entry_of(&p.cluster)],
            vec![Some(p)],
            tx,
        )));
        let probing = tokio::spawn(probe(st.clone(), 0));
        assert!(matches!(
            rx.recv().await,
            Some(Msg::Status {
                cluster: 0,
                status: Status::Connecting
            })
        ));
        assert!(st.lock().await.registries[0].is_some(), "a registry entry");
        st.lock().await.drop_cluster(0);
        open.send(()).unwrap();
        probing.await.unwrap();
        assert!(
            matches!(
                rx.recv().await,
                Some(Msg::Status {
                    cluster: 0,
                    status: Status::Ok { .. }
                })
            ),
            "it connected"
        );
        let s = st.lock().await;
        assert!(s.clients[0].is_none(), "no connection for a dropped slot");
        assert!(s.registries[0].is_none() && s.profiles[0].is_none());
        drop(s);
        proxy.abort();
    }

    #[tokio::test]
    async fn configured_via_is_never_bypassed() {
        let (l, addr) = trap().await;
        // A dead SOCKS5 proxy: connecting must fail through it, not reach the broker directly.
        let yaml = format!(
            "clusters:\n- name: a\n  brokers: [\"{addr}\"]\n  via: socks5://me:s3cret@127.0.0.1:1\n"
        );
        let profile = profile_of(&yaml, None);
        let err = connect(&profile, &Routes::default())
            .await
            .err()
            .expect("must fail");
        assert!(err.contains("SOCKS5 proxy 127.0.0.1:1"), "{err}");
        assert!(!err.contains("s3cret"), "secret leaked: {err}");
        assert!(nothing_accepted(&l).await, "connected directly");
    }

    #[tokio::test]
    async fn invalid_via_fails_closed_for_broker_and_registry() {
        let (l, addr) = trap().await;
        let yaml = format!(
            "clusters:\n- name: a\n  brokers: [\"{addr}\"]\n  via: \"http://u:s3cret@proxy:1\"\n  schema-registry-url: http://127.0.0.1:1\n"
        );
        let profile = profile_of(&yaml, None);
        let routes = Routes::default();
        let err = connect(&profile, &routes).await.err().expect("must fail");
        assert!(err.contains("invalid via"), "{err}");
        assert!(!err.contains("s3cret"));
        assert!(nothing_accepted(&l).await, "connected directly");
        let Some(Err(f)) = registry_handle(&profile, &routes) else {
            panic!("registry must fail, not go direct");
        };
        assert!(format!("{f:?}").contains("route is invalid"), "{f:?}");
        assert!(!format!("{f:?}").contains("s3cret"));
    }

    #[tokio::test]
    async fn registry_goes_through_the_cluster_route() {
        let yaml = "clusters:\n- name: a\n  brokers: [\"b:9092\"]\n  via: ssh://bastion.invalid\n  schema-registry-url: http://sr.internal:8081\n  schema-registry-credentials: {username: u, password: s3cret}\n";
        let profile = profile_of(yaml, None);
        let routes = Routes::default();
        let cfg = registry_config(&profile, &routes).unwrap().unwrap();
        let proxy = cfg.proxy.expect("registry must use the tunnel");
        assert!(proxy.address.starts_with("127.0.0.1:"), "{}", proxy.address);
        // The broker connection shares that tunnel.
        let a = route_for(&routes, &profile).unwrap().unwrap();
        assert_eq!(a.proxy().unwrap().address, proxy.address);
        assert!(Arc::ptr_eq(
            &a,
            &route_for(&routes, &profile).unwrap().unwrap()
        ));
    }

    #[tokio::test]
    async fn different_credentials_never_share_a_route() {
        // Both display as socks5://me:***@127.0.0.1:1080.
        let route = |pw: &str| {
            let yaml = format!(
                "clusters:\n- name: a\n  brokers: [\"b:9092\"]\n  via: socks5://me:{pw}@127.0.0.1:1080\n"
            );
            profile_of(&yaml, None)
        };
        let routes = Routes::default();
        let (p1, p2, p3) = (route("one"), route("two"), route("one"));
        let r1 = route_for(&routes, &p1).unwrap().unwrap();
        let r2 = route_for(&routes, &p2).unwrap().unwrap();
        let r3 = route_for(&routes, &p3).unwrap().unwrap();
        assert_eq!(r1.proxy().unwrap().credentials.unwrap().1, "one");
        assert_eq!(r2.proxy().unwrap().credentials.unwrap().1, "two");
        assert!(Arc::ptr_eq(&r1, &r3));
        assert!(!Arc::ptr_eq(&r1, &r2));
    }

    #[tokio::test]
    async fn via_override_replaces_and_direct_disables() {
        let yaml = "clusters:\n- name: a\n  brokers: [\"b:9092\"]\n  via: ssh://bastion.invalid\n  schema-registry-url: http://sr:8081\n";
        let routes = Routes::default();
        let over = profile_of(yaml, Some("socks5://127.0.0.1:1080"));
        let r = route_for(&routes, &over).unwrap().unwrap();
        assert_eq!(r.description(), "SOCKS5 proxy 127.0.0.1:1080");
        let cfg = registry_config(&over, &routes).unwrap().unwrap();
        assert_eq!(cfg.proxy.unwrap().address, "127.0.0.1:1080");
        let direct = profile_of(yaml, Some("direct"));
        assert!(route_for(&routes, &direct).unwrap().is_none());
        assert!(
            registry_config(&direct, &routes)
                .unwrap()
                .unwrap()
                .proxy
                .is_none()
        );
        let bad = profile_of(yaml, Some("ftp://x"));
        assert!(
            route_for(&routes, &bad)
                .unwrap_err()
                .contains("invalid via")
        );
    }
}
