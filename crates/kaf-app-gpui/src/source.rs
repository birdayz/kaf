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

use crate::store::Batch;

#[derive(Clone, Debug)]
pub struct ClusterEntry {
    pub name: String,
    pub detail: String,
    /// Environment hint for the per-cluster accent (RFC 0003): prod = danger.
    pub env: Env,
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
}

pub enum Cmd {
    Probe(usize),
    ListTopics(usize),
    Open {
        session: u64,
        cluster: usize,
        topic: String,
        partitions: i32,
    },
    SetLive(bool),
    Close,
}

#[derive(Clone, Copy, Debug)]
pub struct SyntheticOpts {
    pub topics: usize,
    pub records: usize,
    pub rate: u32,
}

pub enum Mode {
    Kafka,
    Synthetic(SyntheticOpts),
}

pub struct Backend {
    pub clusters: Vec<ClusterEntry>,
    pub tx: mpsc::UnboundedSender<Cmd>,
    pub rx: mpsc::Receiver<Msg>,
}

/// Starts the backend thread and its runtime.
pub fn start(mode: Mode) -> Backend {
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    // Bounded: a slow UI applies backpressure to fetchers instead of growing memory.
    let (msg_tx, msg_rx) = mpsc::channel(256);
    let (clusters, profiles) = match &mode {
        Mode::Synthetic(_) => (synthetic_clusters(), Vec::new()),
        Mode::Kafka => kafka_clusters(),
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
        },
        ClusterEntry {
            name: "staging".into(),
            detail: "msk · eu-west-1".into(),
            env: Env::Staging,
        },
        ClusterEntry {
            name: "local".into(),
            detail: "localhost:9092".into(),
            env: Env::Dev,
        },
        ClusterEntry {
            name: "dr-us-east".into(),
            detail: "redpanda · us-east-1".into(),
            env: Env::Prod,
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

fn kafka_clusters() -> (Vec<ClusterEntry>, Vec<Profile>) {
    let config = ConfigPath::resolve(None)
        .ok()
        .and_then(|p| Config::load(&p).ok())
        .unwrap_or_default();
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
    (entries, profiles)
}

struct State {
    mode: Mode,
    clusters: Vec<ClusterEntry>,
    profiles: Vec<Profile>,
    clients: Vec<Option<Arc<Client>>>,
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
    let state = Arc::new(tokio::sync::Mutex::new(State {
        mode,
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
                        tokio::spawn(synthetic_stream(session, partitions, opts, live, tx))
                    }
                    Mode::Kafka => {
                        let client = s.clients.get(cluster).cloned().flatten();
                        tokio::spawn(kafka_stream(session, client, topic, tx))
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
        }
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

async fn connect(profile: &Profile) -> Result<Client, String> {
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

fn synthetic_batch(
    rng: &mut fastrand::Rng,
    n: usize,
    partitions: i32,
    offsets: &mut [i64],
    mut ts: impl FnMut(usize) -> i64,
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
        batch.push(t, p, o, Some(key.as_bytes()), Some(&val), headers);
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
    partitions: i32,
    opts: SyntheticOpts,
    live: Arc<AtomicBool>,
    tx: mpsc::Sender<Msg>,
) {
    let partitions = partitions.max(1);
    let mut rng = fastrand::Rng::with_seed(session);
    let mut offsets = vec![0i64; partitions as usize];
    let start = now_ms() - opts.records as i64 * 11;
    let mut done = 0usize;
    // Backfill: generate on a blocking thread in batches so the UI shows progress.
    while done < opts.records {
        let n = (opts.records - done).min(25_000);
        let mut r = rng.clone();
        let mut offs = std::mem::take(&mut offsets);
        let base = done;
        let (batch, r, offs) = tokio::task::spawn_blocking(move || {
            let b = synthetic_batch(&mut r, n, partitions, &mut offs, |i| {
                start + (base + i) as i64 * 11
            });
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
        let batch = synthetic_batch(&mut rng, n, partitions, &mut offsets, |_| now);
        if tx.send(Msg::Records { session, batch }).await.is_err() {
            return;
        }
    }
}

/// Upper bound of buffered records for a real topic (spike: no eviction).
const MAX_RECORDS: usize = 1_000_000;

async fn kafka_stream(
    session: u64,
    client: Option<Arc<Client>>,
    topic: String,
    tx: mpsc::Sender<Msg>,
) {
    let Some(client) = client else {
        let _ = tx
            .send(Msg::StreamError {
                session,
                error: "not connected to this cluster".into(),
            })
            .await;
        return;
    };
    let opts = ConsumeOptions {
        topic,
        partitions: None,
        start: StartOffset::Earliest,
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
                    batch.push(
                        r.timestamp,
                        r.partition,
                        r.offset,
                        r.key.as_deref(),
                        r.value.as_deref(),
                        headers,
                    );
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
        let task = tokio::spawn(kafka_stream(7, Some(client.clone()), topic.clone(), tx));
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
