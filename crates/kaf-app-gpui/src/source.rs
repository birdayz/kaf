//! Data sources: real clusters through kaf-core/kaf-client, or a synthetic
//! generator for scale tests. Runs on a Tokio runtime owned by the app, never
//! on the UI thread (RFC 0003 "Architecture constraints"); the UI receives
//! messages over a channel and coalesces them per frame.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use kaf_core::client::{Client, ConsumeOptions, StartOffset};
use kaf_core::config::{Cluster, Config, ConfigPath};
use kaf_core::profile::{Overrides, Profile};
use tokio::sync::mpsc;

use crate::admin::{self, Ctx, RegistryFault, RegistryHandle, Synth};
use crate::model::*;
use crate::store::Batch;

#[derive(Clone, Debug)]
pub struct ClusterEntry {
    pub name: String,
    pub detail: String,
    /// Environment hint for the per-cluster accent (RFC 0003): prod = danger.
    pub env: Env,
    /// `read-only: true` in the cluster config: mutations are refused.
    pub read_only: bool,
    pub has_registry: bool,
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
    StreamError {
        session: u64,
        error: String,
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
        result: Result<PlanView, String>,
    },
    Mutation {
        cluster: usize,
        kind: MutationKind,
        group: String,
        result: Result<String, String>,
    },
    Subjects {
        cluster: usize,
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
        name: String,
        result: Result<SubjectDetail, Failure>,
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
        /// Read only this partition from `offset - context` (jump from a group).
        focus: Option<(i32, i64)>,
    },
    SetLive(bool),
    Close,
    ListGroups(usize),
    GroupDetail(usize, String),
    PlanReset(usize, ResetSpec),
    ApplyReset(usize, u64, String),
    DeleteOffsets(usize, String, Vec<(String, i32)>),
    DeleteGroup(usize, String),
    ListSubjects(usize, Option<String>),
    EnrichSubjects(usize, Vec<String>, u64),
    SubjectDetail(usize, String, bool),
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
}

/// Starts the backend thread and its runtime.
pub fn start(mode: Mode, config: Option<std::path::PathBuf>) -> Backend {
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    // Bounded: a slow UI applies backpressure to fetchers instead of growing memory.
    let (msg_tx, msg_rx) = mpsc::channel(256);
    let (clusters, profiles, config_label) = match &mode {
        Mode::Synthetic(_) => (
            synthetic_clusters(),
            Vec::new(),
            "Synthetic data".to_string(),
        ),
        Mode::Kafka => kafka_clusters(config),
    };
    let entries = clusters.clone();
    std::thread::Builder::new()
        .name("kaf-backend".into())
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("tokio runtime");
            rt.block_on(run(mode, entries, profiles, cmd_rx, msg_tx));
        })
        .expect("spawn backend thread");
    Backend {
        config_label,
        clusters,
        tx: cmd_tx,
        rx: msg_rx,
    }
}

fn synthetic_clusters() -> Vec<ClusterEntry> {
    vec![
        ClusterEntry {
            name: "prod-eu-1".into(),
            detail: "confluent · eu-central-1".into(),
            env: Env::Prod,
            read_only: true,
            has_registry: true,
        },
        ClusterEntry {
            name: "staging".into(),
            detail: "msk · eu-west-1".into(),
            env: Env::Staging,
            read_only: false,
            has_registry: true,
        },
        ClusterEntry {
            name: "local".into(),
            detail: "localhost:9092".into(),
            env: Env::Dev,
            read_only: false,
            has_registry: true,
        },
        ClusterEntry {
            name: "dr-us-east".into(),
            detail: "redpanda · us-east-1".into(),
            env: Env::Prod,
            read_only: true,
            has_registry: false,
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

/// Clusters from the kaf config, with the CLI's contract: `--config` / `KAF_CONFIG` (a
/// missing file is an error), else `~/.kaf/config` (missing = built-in local defaults).
fn kafka_clusters(
    explicit: Option<std::path::PathBuf>,
) -> (Vec<ClusterEntry>, Vec<Profile>, String) {
    let at = match ConfigPath::resolve(explicit) {
        Ok(p) => p,
        Err(e) => {
            eprintln!("kaf-app-gpui: {e}");
            std::process::exit(2);
        }
    };
    let config = match Config::load(&at) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("kaf-app-gpui: {e}");
            std::process::exit(2);
        }
    };
    let label =
        match dirs_home().and_then(|h| at.path.strip_prefix(&h).ok().map(|p| p.to_path_buf())) {
            Some(rel) => format!("~/{}", rel.display()),
            None => at.path.display().to_string(),
        };
    let mut clusters: Vec<Cluster> = config.clusters.clone();
    if clusters.is_empty() {
        for (name, broker) in [("local", "localhost:9092"), ("redpanda", "localhost:19092")] {
            clusters.push(Cluster {
                name: name.into(),
                brokers: vec![broker.into()],
                ..Default::default()
            });
        }
    }
    let mut entries = Vec::new();
    let mut profiles = Vec::new();
    for c in clusters {
        let detail = match &c.provider {
            Some(p) => format!("{p} · {}", c.brokers.join(",")),
            None => c.brokers.join(","),
        };
        entries.push(ClusterEntry {
            name: c.name.clone(),
            detail,
            env: env_of(&c.name),
            read_only: c.read_only,
            has_registry: !c.schema_registry_url.trim().is_empty(),
        });
        let cfg = Config {
            clusters: vec![c.clone()],
            ..Default::default()
        };
        let profile = Profile::select(
            &cfg,
            &Overrides {
                cluster: Some(c.name.clone()),
                ..Default::default()
            },
        )
        .expect("cluster exists");
        profiles.push(profile);
    }
    (entries, profiles, label)
}

fn dirs_home() -> Option<std::path::PathBuf> {
    std::env::var_os("HOME").map(std::path::PathBuf::from)
}

struct State {
    mode: Mode,
    clusters: Vec<ClusterEntry>,
    profiles: Vec<Profile>,
    clients: Vec<Option<Arc<Client>>>,
    registries: Vec<Option<RegistryHandle>>,
    synth: Option<Arc<Synth>>,
    plans: Arc<std::sync::Mutex<std::collections::HashMap<u64, kaf_core::client::OffsetPlan>>>,
    next_plan: Arc<std::sync::atomic::AtomicU64>,
    tx: mpsc::Sender<Msg>,
    live: Arc<AtomicBool>,
    stream: Option<tokio::task::JoinHandle<()>>,
}

async fn run(
    mode: Mode,
    clusters: Vec<ClusterEntry>,
    profiles: Vec<Profile>,
    mut rx: mpsc::UnboundedReceiver<Cmd>,
    tx: mpsc::Sender<Msg>,
) {
    let n = clusters.len();
    let synth = match &mode {
        Mode::Synthetic(o) => Some(Arc::new(Synth::new(o.groups, o.subjects, o.fault))),
        Mode::Kafka => None,
    };
    let state = Arc::new(tokio::sync::Mutex::new(State {
        mode,
        registries: vec![None; n],
        synth,
        plans: Arc::default(),
        next_plan: Arc::new(std::sync::atomic::AtomicU64::new(1)),
        clusters,
        profiles,
        clients: vec![None; n],
        tx,
        live: Arc::new(AtomicBool::new(false)),
        stream: None,
    }));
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
                focus,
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
                        tokio::spawn(synthetic_stream(session, topic, partitions, opts, live, tx))
                    }
                    Mode::Kafka => {
                        let client = s.clients.get(cluster).cloned().flatten();
                        let registry = s
                            .registries
                            .get(cluster)
                            .cloned()
                            .flatten()
                            .and_then(Result::ok);
                        tokio::spawn(kafka_stream(session, client, registry, topic, focus, tx))
                    }
                };
                s.stream = Some(handle);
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
            Cmd::PlanReset(i, spec) => {
                spawn_admin(&state, i, move |c| Box::pin(admin::plan_reset(c, spec))).await
            }
            Cmd::ApplyReset(i, id, g) => {
                spawn_admin(&state, i, move |c| Box::pin(admin::apply_reset(c, id, g))).await
            }
            Cmd::DeleteOffsets(i, g, p) => {
                spawn_admin(&state, i, move |c| Box::pin(admin::delete_offsets(c, g, p))).await
            }
            Cmd::DeleteGroup(i, g) => {
                spawn_admin(&state, i, move |c| Box::pin(admin::delete_group(c, g))).await
            }
            Cmd::ListSubjects(i, ctx) => {
                spawn_admin(&state, i, move |c| Box::pin(admin::list_subjects(c, ctx))).await
            }
            Cmd::EnrichSubjects(i, names, g) => {
                spawn_admin(&state, i, move |c| {
                    Box::pin(admin::enrich_subjects(c, names, g))
                })
                .await
            }
            Cmd::SubjectDetail(i, n, d) => {
                spawn_admin(&state, i, move |c| Box::pin(admin::subject_detail(c, n, d))).await
            }
        }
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

fn registry_handle(profile: &Profile) -> Option<RegistryHandle> {
    match profile.schema_registry_config() {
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
        Err(e) => Some(Err(Failure::error(
            format!("Schema Registry config is invalid: {e}"),
            vec!["Fix schema-registry in ~/.kaf/config.".into()],
        ))),
    }
}

async fn probe(st: Arc<tokio::sync::Mutex<State>>, i: usize) {
    let (tx, synthetic, profile) = {
        let s = st.lock().await;
        (
            s.tx.clone(),
            matches!(s.mode, Mode::Synthetic(_)),
            s.profiles.get(i).cloned(),
        )
    };
    let _ = tx
        .send(Msg::Status {
            cluster: i,
            status: Status::Connecting,
        })
        .await;
    if let Some(p) = &profile {
        st.lock().await.registries[i] = registry_handle(p);
    }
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
    } else {
        let profile = profile.expect("profile");
        match connect(&profile).await {
            Ok(client) => match client.describe_cluster().await {
                Ok(info) => {
                    st.lock().await.clients[i] = Some(Arc::new(client));
                    Status::Ok {
                        brokers: info.brokers.len(),
                        latency_ms: started.elapsed().as_millis() as u64,
                    }
                }
                Err(e) => Status::Err(e.to_string()),
            },
            Err(e) => Status::Err(e),
        }
    };
    let _ = tx.send(Msg::Status { cluster: i, status }).await;
}

pub(crate) async fn connect(profile: &Profile) -> Result<Client, String> {
    let mut spec = profile.connect_spec().map_err(|e| e.to_string())?;
    spec.timeout = Duration::from_secs(5);
    match tokio::time::timeout(Duration::from_secs(6), Client::connect(&spec)).await {
        Ok(Ok(c)) => Ok(c),
        Ok(Err(e)) => Err(format!(
            "cannot connect to {}: {e}",
            spec.bootstrap.join(",")
        )),
        Err(_) => Err(format!(
            "timed out connecting to {}",
            spec.bootstrap.join(",")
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

#[cfg(test)]
fn synthetic_batch(
    rng: &mut fastrand::Rng,
    n: usize,
    partitions: i32,
    offsets: &mut [i64],
    ts: impl FnMut(usize) -> i64,
) -> Batch {
    synthetic_batch_chips(rng, n, partitions, offsets, ts, &[], |_| 0)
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
            })
        })
        .collect()
}

fn synthetic_batch_chips(
    rng: &mut fastrand::Rng,
    n: usize,
    partitions: i32,
    offsets: &mut [i64],
    mut ts: impl FnMut(usize) -> i64,
    chips: &[Arc<crate::store::Chip>],
    chip_ix: impl Fn(usize) -> usize,
) -> Batch {
    let mut batch = Batch::with_capacity(n, n * 330);
    let mut val = Vec::with_capacity(512);
    for i in 0..n {
        let p = rng.i32(0..partitions);
        let t = ts(i);
        val.clear();
        synthetic_value(rng, t, &mut val);
        let key = format!("customer-{}", rng.u32(..50_000));
        let headers = (rng.u8(..8) == 0).then(|| {
            vec![
                ("trace-id".to_string(), format!("{:032x}", rng.u128(..))),
                ("source".to_string(), "checkout-api".to_string()),
            ]
            .into_boxed_slice()
        });
        let o = offsets[p as usize];
        offsets[p as usize] += 1;
        let chip = chips.get(chip_ix(i)).cloned();
        batch.push_chip(t, p, o, Some(key.as_bytes()), Some(&val), headers, chip);
    }
    batch
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

async fn synthetic_stream(
    session: u64,
    topic: String,
    partitions: i32,
    opts: SyntheticOpts,
    live: Arc<AtomicBool>,
    tx: mpsc::Sender<Msg>,
) {
    let partitions = partitions.max(1);
    let mut rng = fastrand::Rng::with_seed(session);
    let mut offsets = vec![0i64; partitions as usize];
    let start = now_ms() - opts.records as i64 * 11;
    let chips = synthetic_chips(&topic);
    let mut done = 0usize;
    // Backfill: generate on a blocking thread in batches so the UI shows progress.
    while done < opts.records {
        let n = (opts.records - done).min(25_000);
        let mut r = rng.clone();
        let mut offs = std::mem::take(&mut offsets);
        let base = done;
        let total = opts.records.max(1);
        let chips2 = chips.clone();
        let (batch, r, offs) = tokio::task::spawn_blocking(move || {
            let b = synthetic_batch_chips(
                &mut r,
                n,
                partitions,
                &mut offs,
                |i| start + (base + i) as i64 * 11,
                &chips2,
                |i| ((base + i) * 3 / total).min(2),
            );
            (b, r, offs)
        })
        .await
        .expect("generator");
        rng = r;
        offsets = offs;
        done += n;
        if tx.send(Msg::Records { session, batch }).await.is_err() {
            return;
        }
    }
    let _ = tx.send(Msg::Loaded { session }).await;
    // Live tail: opts.rate records/s in 10 ms ticks.
    let mut tick = tokio::time::interval(Duration::from_millis(10));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let per_tick = (opts.rate as f64 / 100.0).max(1.0);
    let mut carry = 0.0;
    loop {
        tick.tick().await;
        if !live.load(Ordering::Relaxed) {
            continue;
        }
        carry += per_tick;
        let n = carry as usize;
        carry -= n as f64;
        let now = now_ms();
        let batch = synthetic_batch_chips(
            &mut rng,
            n,
            partitions,
            &mut offsets,
            |_| now,
            &chips,
            |_| 2,
        );
        if tx.send(Msg::Records { session, batch }).await.is_err() {
            return;
        }
    }
}

/// Upper bound of buffered records for a real topic (spike: no eviction).
const MAX_RECORDS: usize = 1_000_000;

/// Schema-aware decoding of values (Confluent wire format, schema ID headers),
/// as in the TUI: the first decoder that recognizes a value wins; records no
/// decoder recognizes keep their raw bytes.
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

async fn kafka_stream(
    session: u64,
    client: Option<Arc<Client>>,
    registry: Option<Arc<kaf_core::codec::RegistryClient>>,
    topic: String,
    focus: Option<(i32, i64)>,
    tx: mpsc::Sender<Msg>,
) {
    use kaf_core::record::decode::ValueDecoder;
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
    let (partitions, start) = match focus {
        // A little context before the committed offset.
        Some((p, o)) => (Some(vec![p]), StartOffset::Offset((o - 200).max(0))),
        None => (None, StartOffset::Earliest),
    };
    let opts = ConsumeOptions {
        topic: topic.clone(),
        partitions,
        start,
        follow: true,
        read_committed: false,
    };
    let mut stream = match client.consume(&opts).await {
        Ok(s) => s,
        Err(e) => {
            let _ = tx
                .send(Msg::StreamError {
                    session,
                    error: e.to_string(),
                })
                .await;
            return;
        }
    };
    let mut total = 0usize;
    let mut idle = 0;
    loop {
        match stream.next_batch().await {
            Ok(Some(recs)) => {
                if recs.is_empty() {
                    idle += 1;
                    if idle == 1 {
                        let _ = tx.send(Msg::Loaded { session }).await;
                    }
                    continue;
                }
                let bytes: usize = recs
                    .iter()
                    .map(|r| {
                        r.value.as_ref().map_or(0, |v| v.len())
                            + r.key.as_ref().map_or(0, |k| k.len())
                    })
                    .sum();
                let mut batch = Batch::with_capacity(recs.len(), bytes);
                for r in &recs {
                    // Schema decoding: only values that look schema-framed (magic byte 0
                    // or schema ID headers) are sent through the registry.
                    let mut decoded: Option<(String, crate::store::Chip)> = None;
                    if let (Some(dec), Some(v)) = (&decoder, &r.value)
                        && (v.first() == Some(&0)
                            || r.headers
                                .iter()
                                .any(|h| h.key.starts_with("__") && h.key.ends_with("schema_id")))
                    {
                        dec.prepare(&topic, &r.headers, v, false).await;
                        if let Some(d) = dec.decode(&topic, &r.headers, v, false) {
                            let chip = d.schema.map(|i| crate::store::Chip {
                                format: i.format,
                                id: i.id,
                                subject: i.subject,
                                version: i.version,
                            });
                            decoded = chip.map(|c| (d.json.get().to_string(), c));
                        }
                    }
                    let headers = (!r.headers.is_empty()).then(|| {
                        r.headers
                            .iter()
                            .map(|h| {
                                (
                                    h.key.clone(),
                                    h.value
                                        .as_ref()
                                        .map(|v| String::from_utf8_lossy(v).into_owned())
                                        .unwrap_or_else(|| "null".into()),
                                )
                            })
                            .collect::<Vec<_>>()
                            .into_boxed_slice()
                    });
                    match decoded {
                        Some((json, chip)) => batch.push_chip(
                            r.timestamp,
                            r.partition,
                            r.offset,
                            r.key.as_deref(),
                            Some(json.as_bytes()),
                            headers,
                            Some(Arc::new(chip)),
                        ),
                        None => batch.push(
                            r.timestamp,
                            r.partition,
                            r.offset,
                            r.key.as_deref(),
                            r.value.as_deref(),
                            headers,
                        ),
                    }
                }
                total += recs.len();
                if tx.send(Msg::Records { session, batch }).await.is_err() {
                    return;
                }
                if total >= MAX_RECORDS {
                    return;
                }
            }
            Ok(None) => return,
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
    kafka_stream(session, Some(client), registry, topic, None, tx).await;
}

#[cfg(test)]
pub(crate) fn kafka_clusters_for_test(
    path: std::path::PathBuf,
) -> (Vec<ClusterEntry>, Vec<Profile>, String) {
    kafka_clusters(Some(path))
}

#[cfg(test)]
mod tests {
    use super::*;
    use kaf_core::client::{Bytes, Header, NewTopicSpec, ProduceRecord, ProducerOptions};

    #[test]
    fn synthetic_values_are_json() {
        let mut rng = fastrand::Rng::with_seed(1);
        let mut offsets = vec![0; 4];
        let b = synthetic_batch(&mut rng, 100, 4, &mut offsets, |i| i as i64);
        assert_eq!(b.recs.len(), 100);
        assert_eq!(offsets.iter().sum::<i64>(), 100);
        for r in &b.recs {
            let v = &b.arena[r.val_off as usize..(r.val_off + r.val_len) as usize];
            serde_json::from_slice::<serde_json::Value>(v).expect("valid JSON");
        }
    }

    #[test]
    fn synthetic_topics_are_unique() {
        let t = synthetic_topics(10_000, 0);
        let names: std::collections::HashSet<_> = t.iter().map(|t| &t.name).collect();
        assert_eq!(names.len(), 10_000);
        assert!(t.iter().any(|t| t.name == "orders"));
    }

    /// Headless timings for the spike report:
    /// `cargo test --release -p kaf-app-gpui -- --ignored --nocapture headless_timings`.
    #[test]
    #[ignore]
    fn headless_timings() {
        use crate::store::{Filter, Store, fuzzy};
        let t = Instant::now();
        let mut rng = fastrand::Rng::with_seed(3);
        let mut offsets = vec![0; 24];
        let mut store = Store::default();
        for _ in 0..40 {
            store.append(synthetic_batch(&mut rng, 25_000, 24, &mut offsets, |i| {
                i as i64
            }));
        }
        eprintln!(
            "generate+append 1M: {:?}, heap {} MiB",
            t.elapsed(),
            store.heap_bytes() >> 20
        );
        let t = Instant::now();
        let mut f = Filter::new("Grace");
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
        let client = Arc::new(connect(&profile).await.expect("connect"));
        let topic = format!("gpui-test-{}", fastrand::u32(..));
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
        let mut pending = Vec::new();
        for i in 0..50 {
            let rec = ProduceRecord {
                key: Some(Bytes::from(format!("k{i}"))),
                value: Some(Bytes::from(format!(r#"{{"n":{i}}}"#))),
                headers: vec![Header::new("h", Some(Bytes::from_static(b"v")))],
                ..Default::default()
            };
            pending.push(producer.enqueue(&topic, rec).await.expect("enqueue"));
        }
        producer.flush().await.expect("flush");
        drop(pending);
        let (tx, mut rx) = mpsc::channel(64);
        let task = tokio::spawn(kafka_stream(
            7,
            Some(client.clone()),
            None,
            topic.clone(),
            None,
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
        let _ = client.delete_topics(&[topic]).await;
    }
}
