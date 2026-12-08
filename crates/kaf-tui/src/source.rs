//! Background data: one session per cluster, running on tokio and feeding
//! snapshots to the UI over a channel. The UI thread never does I/O; it sends
//! [`Request`]s and renders whatever [`Update`]s have arrived.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use kaf_core::browse::{History, Rates};
use kaf_core::cache::{CachedTopic, LiveWriter, MergeCursor, cached_consume};
use kaf_core::client::{self, Client};
use kaf_core::codec::RegistryClient;
use kaf_core::profile::Profile;
use kaf_core::record::StartOffset;
use kaf_core::record::format::DecodedRecord;
use tokio::runtime::Handle;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::task::JoinHandle;

use crate::demo::Demo;
use crate::live;
use crate::model::{
    ClusterRow, ConnState, Failure, GroupDetail, GroupRow, NodesView, Reach, SchemasView,
    SubjectDetail, TopicDetail, TopicRow,
};
use crate::mutate::{Mutation, PlanView, ResetSpec};

/// What the UI asks the session for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Request {
    /// Refetch everything now (and reconnect if disconnected).
    Refresh,
    /// The detail the user is looking at; it is polled more often.
    Focus(Focus),
    /// (Re)start the message browser's stream.
    Stream(StreamSpec),
    /// Change something on the cluster; the result comes back as
    /// [`Update::Mutated`].
    Mutate(Mutation),
    /// Preview an offset reset; the plan comes back as [`Update::ResetPlan`].
    PlanReset(ResetSpec),
    /// The topics in view (plus a margin). On big clusters only these get
    /// watermarks (records, throughput); the list is refetched when the set
    /// gains a topic that has none yet.
    Marks(Vec<String>),
    /// Records older than what the message browser holds (history paging
    /// through the record cache, RFC 0010); answered by [`Update::Older`].
    Older(OlderSpec),
}

/// Which records to load above the top of the message browser.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OlderSpec {
    pub topic: String,
    /// `None`: all partitions.
    pub partitions: Option<Vec<i32>>,
    /// The lowest offset the browser holds, per partition that has records.
    pub before: Vec<(i32, i64)>,
    /// Oldest timestamp held (ms), to place partitions without records.
    pub before_ts: i64,
    pub count: usize,
}

/// Where the message stream starts and which partitions it reads.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct StreamSpec {
    /// `None`: the newest records (the default tail).
    pub start: Option<StartOffset>,
    /// `None`: all partitions.
    pub partitions: Option<Vec<i32>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Focus {
    None,
    Topic(String),
    Group(String),
    Messages(String),
    Schemas,
    Subject(String),
}

/// A message from a session, tagged with the session's epoch so results from
/// a previous cluster are dropped after switching.
#[derive(Debug)]
pub struct Envelope {
    pub epoch: u64,
    pub update: Update,
}

#[derive(Debug)]
pub enum Update {
    Conn(ConnState),
    Topics(Result<Vec<TopicRow>, Failure>),
    Nodes(Result<NodesView, Failure>),
    Groups(Result<Vec<GroupRow>, Failure>),
    Topic(String, Result<TopicDetail, Failure>),
    Group(String, Result<GroupDetail, Failure>),
    Schemas(Result<SchemasView, Failure>),
    Subject(String, Result<SubjectDetail, Failure>),
    /// New records for the message browser (appended).
    Records(String, Result<Vec<DecodedRecord>, Failure>),
    /// Older records for the message browser (oldest first), to be placed
    /// above what it holds. Empty: the start of the log was reached.
    Older(String, Result<Vec<DecodedRecord>, Failure>),
    /// The message stream restarted: drop what was shown. Ordered after every
    /// batch of the previous stream.
    RecordsReset(String),
    /// Result of a [`Mutation`]: a success message for a toast, or why not.
    Mutated {
        verb: String,
        result: Result<String, Failure>,
    },
    /// The offset reset the user is about to confirm.
    ResetPlan(Result<PlanView, Failure>),
    /// Reachability of a configured cluster (not tied to a session).
    Probe(String, Reach),
    /// Result of writing an export file: (path, records) or why not.
    Exported(Result<(String, usize), String>),
}

/// Where a session gets its data.
pub enum Target {
    Live(Box<Profile>),
    Demo,
}

/// A running session. Dropping it stops all its background work.
pub struct Session {
    requests: UnboundedSender<Request>,
    task: JoinHandle<()>,
}

impl Session {
    pub fn spawn(rt: &Handle, target: Target, epoch: u64, out: UnboundedSender<Envelope>) -> Self {
        let (requests, rx) = unbounded_channel();
        let task = rt.spawn(run(target, epoch, out, rx));
        Self { requests, task }
    }

    pub fn send(&self, r: Request) {
        // The task only ends when the session is dropped.
        let _ = self.requests.send(r);
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum Resource {
    Topics,
    Nodes,
    Groups,
    Detail(Focus),
}

/// A live cluster: the Kafka client, the optional Schema Registry and the
/// offset plan awaiting confirmation.
#[derive(Clone)]
struct Live {
    client: Arc<Client>,
    registry: Option<Arc<RegistryClient>>,
    /// Why the registry could not be set up (bad config), shown in Schemas.
    registry_error: Option<String>,
    plan: Arc<Mutex<Option<client::OffsetPlan>>>,
    /// The record cache for this cluster (RFC 0010); `None` when disabled.
    cache: Option<kaf_core::cache::RecordCache>,
}

#[derive(Clone)]
enum Backend {
    Live(Live),
    Demo(Arc<Demo>),
}

/// Finished background work: the data, and whether it changed the cluster
/// (so lists should refetch right away).
struct Done {
    resource: Option<Resource>,
    update: Update,
    refresh: bool,
}

const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);

async fn run(
    target: Target,
    epoch: u64,
    out: UnboundedSender<Envelope>,
    mut rx: UnboundedReceiver<Request>,
) {
    let send = |update: Update| {
        let _ = out.send(Envelope { epoch, update });
    };
    let mut focus = Focus::None;
    let backend = loop {
        send(Update::Conn(ConnState::Connecting));
        match connect(&target).await {
            Ok((backend, brokers)) => {
                send(Update::Conn(ConnState::Connected { brokers }));
                break backend;
            }
            Err(f) => {
                send(Update::Conn(ConnState::Failed(f)));
                // Wait until the user asks to retry.
                loop {
                    match rx.recv().await {
                        None => return,
                        Some(Request::Refresh) => break,
                        Some(Request::Focus(f)) => focus = f,
                        Some(_) => {}
                    }
                }
            }
        }
    };

    let mut state = Derived::default();
    let (done_tx, mut done_rx) = unbounded_channel::<Done>();
    let mut inflight: HashSet<Resource> = HashSet::new();
    let mut last: HashMap<Resource, Instant> = HashMap::new();
    let mut tick = tokio::time::interval(Duration::from_millis(250));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut force = true;
    // Topics whose watermarks the UI wants (see `Request::Marks`), and the
    // set the last topic fetch used.
    let marks: Arc<Mutex<HashSet<String>>> = Arc::default();
    let mut fetched_marks: HashSet<String> = HashSet::new();
    // Live message browser: a follow-mode consume task, not polling.
    let mut tail: Option<JoinHandle<()>> = None;
    let mut tailing: Option<String> = None;

    loop {
        let want_tail = match (&backend, &focus) {
            (Backend::Live(_), Focus::Messages(t)) => Some(t.clone()),
            _ => None,
        };
        if want_tail != tailing {
            if let Some(h) = tail.take() {
                h.abort();
            }
            if let (Backend::Live(l), Some(t)) = (&backend, &want_tail) {
                tail = Some(spawn_tail(
                    l.clone(),
                    t.clone(),
                    StreamSpec::default(),
                    epoch,
                    out.clone(),
                ));
            }
            tailing = want_tail.clone();
        }
        let mut wanted = vec![Resource::Topics, Resource::Nodes, Resource::Groups];
        if focus != Focus::None && want_tail.is_none() {
            wanted.push(Resource::Detail(focus.clone()));
        }
        let now = Instant::now();
        for r in wanted {
            let due = force
                || last.get(&r).is_none_or(|t| {
                    now.duration_since(*t) >= interval(&backend, &r) * slowdown(&state, &r)
                });
            if due && !inflight.contains(&r) {
                inflight.insert(r.clone());
                last.insert(r.clone(), now);
                let (b, tx) = (backend.clone(), done_tx.clone());
                if r == Resource::Topics {
                    fetched_marks = marks.lock().map(|m| m.clone()).unwrap_or_default();
                }
                let marks = Arc::clone(&marks);
                tokio::spawn(async move {
                    let wanted = marks.lock().map(|m| m.clone()).unwrap_or_default();
                    let update = fetch(&b, &r, &wanted).await;
                    let _ = tx.send(Done {
                        resource: Some(r),
                        update,
                        refresh: false,
                    });
                });
            }
        }
        force = false;

        tokio::select! {
            _ = tick.tick() => {}
            Some(done) = done_rx.recv() => {
                if let Some(r) = &done.resource {
                    inflight.remove(r);
                }
                force |= done.refresh;
                send(state.enrich(&backend, done.update));
            }
            req = rx.recv() => match req {
                None => return,
                Some(Request::Refresh) => force = true,
                Some(Request::Marks(names)) => {
                    let names: HashSet<String> = names.into_iter().collect();
                    // Scrolled onto topics without watermarks: refetch now
                    // (the in-flight guard keeps this to one fetch at a time).
                    if matches!(backend, Backend::Live(_))
                        && state.topics_total > live::MAX_WATERMARK_TOPICS
                        && !names.is_subset(&fetched_marks)
                    {
                        last.remove(&Resource::Topics);
                    }
                    if let Ok(mut m) = marks.lock() {
                        *m = names;
                    }
                }
                Some(Request::Focus(f)) => {
                    if f != focus {
                        last.remove(&Resource::Detail(f.clone()));
                        if let (Backend::Demo(d), Focus::Messages(t)) = (&backend, &f) {
                            d.reset_cursor(t);
                        }
                        focus = f;
                    }
                }
                Some(Request::Stream(spec)) => {
                    if let Focus::Messages(t) = &focus {
                        if let Some(h) = tail.take() {
                            h.abort();
                        }
                        send(Update::RecordsReset(t.clone()));
                        match &backend {
                            Backend::Live(l) => {
                                tail = Some(spawn_tail(l.clone(), t.clone(), spec, epoch, out.clone()));
                            }
                            Backend::Demo(d) => {
                                d.reset_cursor(t);
                                d.set_partitions(t, spec.partitions.clone());
                            }
                        }
                    }
                }
                Some(Request::Mutate(m)) => {
                    let (b, tx) = (backend.clone(), done_tx.clone());
                    tokio::spawn(async move {
                        let verb = m.verb();
                        let result = mutate(&b, m).await;
                        let refresh = result.is_ok();
                        let _ = tx.send(Done {
                            resource: None,
                            update: Update::Mutated { verb, result },
                            refresh,
                        });
                    });
                }
                Some(Request::Older(spec)) => {
                    let (b, tx) = (backend.clone(), done_tx.clone());
                    tokio::spawn(async move {
                        let topic = spec.topic.clone();
                        let update = match &b {
                            Backend::Live(l) => Update::Older(topic, load_older(l, spec).await),
                            // The demo has no history beyond what it generated.
                            Backend::Demo(_) => Update::Older(topic, Ok(Vec::new())),
                        };
                        let _ = tx.send(Done {
                            resource: None,
                            update,
                            refresh: false,
                        });
                    });
                }
                Some(Request::PlanReset(spec)) => {
                    let (b, tx) = (backend.clone(), done_tx.clone());
                    tokio::spawn(async move {
                        let plan = plan_reset(&b, spec).await;
                        let _ = tx.send(Done {
                            resource: None,
                            update: Update::ResetPlan(plan),
                            refresh: false,
                        });
                    });
                }
            },
        }
    }
}

/// Records kept when opening the message browser: the newest ~500 across
/// partitions (RFC 0003 "Messages").
const TAIL_RECORDS: i64 = 500;

/// Streams `topic` in follow mode into the UI until aborted, decoding with
/// the Schema Registry when one is configured.
///
/// With the record cache (RFC 0010) the history part (the newest records, or
/// the range from a seek) is read through the cache and the live part is
/// written through to it; without it the whole thing is one follow-mode
/// consume.
fn spawn_tail(
    l: Live,
    topic: String,
    spec: StreamSpec,
    epoch: u64,
    out: UnboundedSender<Envelope>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let send = |u: Update| {
            let _ = out.send(Envelope { epoch, update: u });
        };
        let c = &l.client;
        let bootstrap = c.spec().bootstrap.join(",");
        let decoder = live::decoder(l.registry.clone());
        let fail = |e: &client::Error| Update::Records(topic.clone(), Err(failure(e, &bootstrap)));
        let parts = match &spec.partitions {
            Some(p) => p.len() as i64,
            None => i64::from(c.partition_count(&topic).await.unwrap_or(1).max(1)),
        };

        let cached = match &l.cache {
            Some(_) => CachedTopic::open(l.client.clone(), l.cache.clone(), &topic, false)
                .await
                .ok()
                .filter(CachedTopic::is_cached)
                .map(Arc::new),
            None => None,
        };
        // Where the live part starts, per partition (cached path only).
        let mut live_from: Vec<(i32, i64)> = Vec::new();
        if let Some(ct) = &cached {
            let history = async {
                let bounds: Vec<_> = ct
                    .offsets()
                    .await?
                    .into_iter()
                    .filter(|b| {
                        spec.partitions
                            .as_ref()
                            .is_none_or(|p| p.contains(&b.partition))
                    })
                    .collect();
                match spec.start {
                    None => {
                        let end = MergeCursor::at_end(&bounds);
                        let n = usize::try_from(TAIL_RECORDS).unwrap_or(500);
                        let (rows, _) = ct.merged_backward(&end, n, &bounds).await?;
                        Ok::<_, client::Error>((Some(rows), bounds))
                    }
                    Some(_) => Ok((None, bounds)),
                }
            }
            .await;
            match history {
                Ok((rows, bounds)) => {
                    live_from = bounds.iter().map(|b| (b.partition, b.high)).collect();
                    if let Some(rows) = rows {
                        let mut out = Vec::with_capacity(rows.len());
                        for r in rows {
                            out.push(DecodedRecord::decode(r, &decoder).await);
                        }
                        send(Update::Records(topic.clone(), Ok(out)));
                    }
                }
                Err(e) => {
                    send(fail(&e));
                    return;
                }
            }
            if let Some(start) = spec.start {
                // A seek: read from there to the end through the cache.
                let opts = client::records::ConsumeOptions {
                    topic: topic.clone(),
                    partitions: spec.partitions.clone(),
                    start,
                    follow: false,
                    read_committed: false,
                };
                match cached_consume(&l.client, l.cache.clone(), &opts).await {
                    Ok(mut src) => {
                        let ends: Vec<(i32, i64)> = src
                            .ranges()
                            .iter()
                            .map(|r| (r.partition, r.end.unwrap_or(r.low)))
                            .collect();
                        loop {
                            match src.next_batch().await {
                                Ok(Some(batch)) if batch.is_empty() => {}
                                Ok(Some(batch)) => {
                                    let mut out = Vec::with_capacity(batch.len());
                                    for r in batch {
                                        out.push(DecodedRecord::decode(r, &decoder).await);
                                    }
                                    send(Update::Records(topic.clone(), Ok(out)));
                                }
                                Ok(None) => break,
                                Err(e) => {
                                    send(fail(&e));
                                    return;
                                }
                            }
                        }
                        live_from = ends;
                    }
                    Err(e) => {
                        send(fail(&e));
                        return;
                    }
                }
            }
        }

        // The live part: everything from `live_from` (cached path) or from the
        // requested start (plain).
        let opened = if cached.is_some() {
            let ranges: Vec<client::records::PartitionRange> = live_from
                .iter()
                .map(|&(p, from)| client::records::PartitionRange {
                    partition: p,
                    low: 0,
                    start: Some(from),
                    end: None,
                })
                .collect();
            c.open_stream(&topic, ranges, true, false).await
        } else {
            let start = spec
                .start
                .unwrap_or(StartOffset::Tail((TAIL_RECORDS / parts.max(1)).max(1)));
            c.consume(&client::records::ConsumeOptions {
                topic: topic.clone(),
                partitions: spec.partitions.clone(),
                start,
                follow: true,
                read_committed: false,
            })
            .await
        };
        let mut stream = match opened {
            Ok(s) => s,
            Err(e) => {
                send(fail(&e));
                return;
            }
        };
        let mut writer = cached
            .as_ref()
            .map(|ct| LiveWriter::new(ct.clone(), live_from.iter().copied()));
        loop {
            match stream.next_batch_with_epochs().await {
                Ok(Some(batch)) if batch.is_empty() => {}
                Ok(Some(batch)) => {
                    if let Some(w) = &mut writer {
                        w.push(&batch, &stream.positions().await).await;
                    }
                    let mut out = Vec::with_capacity(batch.len());
                    for (r, _) in batch {
                        out.push(DecodedRecord::decode(r, &decoder).await);
                    }
                    send(Update::Records(topic.clone(), Ok(out)));
                }
                Ok(None) => break,
                Err(e) => {
                    send(fail(&e));
                    break;
                }
            }
        }
    })
}

/// Big group lists cost one OffsetFetch per group per poll: poll them less
/// often (every 30 s above [`BIG_GROUP_LIST`] groups instead of every 5 s).
fn slowdown(state: &Derived, r: &Resource) -> u32 {
    if *r == Resource::Groups && state.groups_total > BIG_GROUP_LIST {
        6
    } else {
        1
    }
}

const BIG_GROUP_LIST: usize = 500;

/// Loads `spec.count` records older than what the browser holds, through the
/// cache, decoded.
async fn load_older(l: &Live, spec: OlderSpec) -> Result<Vec<DecodedRecord>, Failure> {
    let bootstrap = l.client.spec().bootstrap.join(",");
    let fail = |e: client::Error| failure(&e, &bootstrap);
    let ct = CachedTopic::open(l.client.clone(), l.cache.clone(), &spec.topic, false)
        .await
        .map_err(fail)?;
    let bounds: Vec<_> = ct
        .offsets()
        .await
        .map_err(fail)?
        .into_iter()
        .filter(|b| {
            spec.partitions
                .as_ref()
                .is_none_or(|p| p.contains(&b.partition))
        })
        .collect();
    // Partitions the browser holds nothing of sit at the oldest time it holds.
    let by_time = ct.seek_time(spec.before_ts, &bounds).await.map_err(fail)?;
    let next = bounds
        .iter()
        .enumerate()
        .map(|(i, b)| {
            spec.before
                .iter()
                .find(|(p, _)| *p == b.partition)
                .map_or(by_time.next[i], |&(_, o)| o)
        })
        .collect();
    let (rows, _) = ct
        .merged_backward(&MergeCursor { next }, spec.count, &bounds)
        .await
        .map_err(fail)?;
    let decoder = live::decoder(l.registry.clone());
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        out.push(DecodedRecord::decode(r, &decoder).await);
    }
    Ok(out)
}

fn interval(b: &Backend, r: &Resource) -> Duration {
    let secs = match (b, r) {
        (Backend::Demo(_), Resource::Detail(Focus::Messages(_))) => 0.4,
        (Backend::Demo(_), Resource::Nodes) => 5.0,
        (Backend::Demo(_), _) => 1.0,
        (Backend::Live(_), Resource::Detail(Focus::Schemas | Focus::Subject(_))) => 10.0,
        (Backend::Live(_), Resource::Detail(_)) => 3.0,
        (Backend::Live(_), Resource::Topics | Resource::Groups) => 5.0,
        (Backend::Live(_), _) => 15.0,
    };
    Duration::from_secs_f64(secs)
}

async fn connect(target: &Target) -> Result<(Backend, usize), Failure> {
    match target {
        Target::Demo => {
            let demo = Demo::new();
            let brokers = demo.nodes_at(0.0).nodes.len();
            Ok((Backend::Demo(Arc::new(demo)), brokers))
        }
        Target::Live(profile) => {
            let profile = profile.clone();
            let cluster = profile.cluster.clone();
            // Resolving secrets may run commands (`cmd:` secrets): keep it off
            // the async workers.
            let (spec, registry) = tokio::task::spawn_blocking(move || {
                let spec = profile.connect_spec()?;
                let registry = profile.schema_registry().map_err(|e| e.to_string());
                Ok::<_, kaf_core::profile::ProfileError>((spec, registry))
            })
            .await
            .map_err(|e| Failure::error(e.to_string(), vec![]))?
            .map_err(|e| {
                Failure::error(
                    e.to_string(),
                    vec![
                        "Fix the cluster in ~/.kaf/config, or pick another one in Clusters (5)."
                            .into(),
                    ],
                )
            })?;
            let (registry, registry_error) = match registry {
                Ok(r) => (r, None),
                Err(e) => (None, Some(e)),
            };
            let bootstrap = spec.bootstrap.join(",");
            let connected = tokio::time::timeout(CONNECT_TIMEOUT, async {
                let c = Client::connect(&spec).await?;
                let info = c.describe_cluster().await?;
                Ok::<_, client::Error>((c, info.brokers.len()))
            })
            .await;
            match connected {
                Ok(Ok((c, n))) => Ok((
                    Backend::Live(Live {
                        cache: kaf_core::cache::cache_for_cluster(&cluster),
                        client: Arc::new(c),
                        registry,
                        registry_error,
                        plan: Arc::default(),
                    }),
                    n,
                )),
                Ok(Err(e)) => Err(failure(&e, &bootstrap)),
                Err(_) => Err(Failure::error(
                    format!(
                        "no answer from {bootstrap} within {}s",
                        CONNECT_TIMEOUT.as_secs()
                    ),
                    vec![
                        "Check the address, network and VPN.".into(),
                        "Run `kaf doctor` for a step-by-step diagnosis.".into(),
                    ],
                )),
            }
        }
    }
}

/// Maps client errors to a message plus the same hints the CLI gives.
pub fn failure(e: &client::Error, bootstrap: &str) -> Failure {
    use client::Error as E;
    let hints: Vec<String> = match e {
        E::Network(_) => vec![
            format!("Is a broker running at {bootstrap}?"),
            "Run `kaf doctor` for a step-by-step diagnosis.".into(),
        ],
        E::Auth(_) => vec![
            "Check the SASL mechanism, username and password of this cluster.".into(),
            "Run `kaf doctor` to see which step fails.".into(),
        ],
        E::Timeout(_) => vec![
            "The cluster did not answer in time; check network and VPN.".into(),
            "Run `kaf doctor` for a step-by-step diagnosis.".into(),
        ],
        E::Broker { code: 29..=31, .. } => {
            vec!["The credentials lack a permission (ACL) for this operation.".into()]
        }
        E::Config(_) => vec!["Fix the cluster in ~/.kaf/config.".into()],
        _ => vec!["Run `kaf doctor` for a step-by-step diagnosis.".into()],
    };
    Failure::error(e.to_string(), hints)
}

async fn fetch(b: &Backend, r: &Resource, marks: &HashSet<String>) -> Update {
    match b {
        Backend::Live(l) => fetch_live(l, r, marks).await,
        Backend::Demo(d) => fetch_demo(d, r),
    }
}

async fn fetch_live(l: &Live, r: &Resource, marks: &HashSet<String>) -> Update {
    let c = &l.client;
    let bootstrap = c.spec().bootstrap.join(",");
    let err = |e: client::Error| failure(&e, &bootstrap);
    match r {
        Resource::Topics => Update::Topics(live::topics(c, marks).await.map_err(err)),
        Resource::Nodes => Update::Nodes(live::nodes(c).await.map_err(err)),
        Resource::Groups => Update::Groups(live::groups(c).await.map_err(err)),
        Resource::Detail(Focus::Topic(t)) => {
            Update::Topic(t.clone(), live::topic(c, t).await.map_err(err))
        }
        Resource::Detail(Focus::Group(g)) => {
            Update::Group(g.clone(), live::group(c, g).await.map_err(err))
        }
        Resource::Detail(Focus::Schemas) => {
            Update::Schemas(live::schemas(l.registry.as_deref(), l.registry_error.as_deref()).await)
        }
        Resource::Detail(Focus::Subject(s)) => Update::Subject(
            s.clone(),
            live::subject(l.registry.as_deref(), l.registry_error.as_deref(), s).await,
        ),
        // Messages stream through `spawn_tail`, not polling.
        Resource::Detail(Focus::Messages(_) | Focus::None) => Update::Topics(Ok(Vec::new())),
    }
}

fn fetch_demo(d: &Demo, r: &Resource) -> Update {
    let t = d.now();
    match r {
        Resource::Topics => Update::Topics(Ok(d.topics_at(t))),
        Resource::Nodes => Update::Nodes(Ok(d.nodes_at(t))),
        Resource::Groups => Update::Groups(Ok(d.groups_at(t))),
        Resource::Detail(Focus::Topic(n)) => Update::Topic(n.clone(), d.topic_at(n, t)),
        Resource::Detail(Focus::Group(n)) => Update::Group(n.clone(), d.group_at(n, t)),
        Resource::Detail(Focus::Messages(n)) => Update::Records(n.clone(), d.records_until(n, t)),
        Resource::Detail(Focus::Schemas) => Update::Schemas(Ok(d.schemas())),
        Resource::Detail(Focus::Subject(s)) => Update::Subject(s.clone(), d.subject(s)),
        Resource::Detail(Focus::None) => Update::Topics(Ok(Vec::new())),
    }
}

async fn mutate(b: &Backend, m: Mutation) -> Result<String, Failure> {
    match b {
        Backend::Live(l) => live::mutate(l.client.as_ref(), &l.plan, m).await,
        // Demo data is read-only; confirm what would have happened.
        Backend::Demo(_) => {
            tokio::time::sleep(Duration::from_millis(400)).await;
            Ok(live::describe_demo(&m))
        }
    }
}

async fn plan_reset(b: &Backend, spec: ResetSpec) -> Result<PlanView, Failure> {
    match b {
        Backend::Live(l) => live::plan_reset(l.client.as_ref(), &l.plan, spec).await,
        Backend::Demo(d) => d.plan_reset(&spec),
    }
}

/// State derived across snapshots: throughput from watermark deltas and lag
/// histories (RFC 0003 "Live views").
#[derive(Default)]
struct Derived {
    rates: Option<Rates<String>>,
    lag: HashMap<String, History>,
    topics_warm: bool,
    groups_warm: bool,
    /// Rows in the last topic list.
    topics_total: usize,
    /// Rows in the last group list.
    groups_total: usize,
}

const HISTORY: usize = 60;

impl Derived {
    fn enrich(&mut self, backend: &Backend, u: Update) -> Update {
        let now = Instant::now();
        match u {
            Update::Topics(Ok(mut rows)) => {
                self.topics_total = rows.len();
                let rates = self.rates.get_or_insert_with(|| Rates::new(HISTORY));
                if let (Backend::Demo(d), false) = (backend, self.topics_warm) {
                    self.topics_warm = true;
                    // Demo only: pre-roll a minute so sparklines aren't empty.
                    for back in (1..=40u32).rev() {
                        let at = d.now() - f64::from(back);
                        let Some(when) = now.checked_sub(Duration::from_secs(back.into())) else {
                            continue;
                        };
                        for t in d.topics_at(at) {
                            if let Some(hwm) = t.high_watermark_sum {
                                rates.observe(&t.name, when, hwm);
                            }
                        }
                    }
                }
                for row in &mut rows {
                    if let Some(hwm) = row.high_watermark_sum {
                        rates.observe(&row.name, now, hwm);
                        row.rate = rates.rate(&row.name);
                        row.rate_history = rates.history(&row.name);
                    }
                }
                let names: HashSet<String> = rows.iter().map(|r| r.name.clone()).collect();
                rates.retain(|k| names.contains(k));
                Update::Topics(Ok(rows))
            }
            Update::Groups(Ok(mut rows)) => {
                self.groups_total = rows.len();
                if let (Backend::Demo(d), false) = (backend, self.groups_warm) {
                    self.groups_warm = true;
                    for back in (1..=40u32).rev() {
                        for g in d.groups_at(d.now() - f64::from(back)) {
                            if let Some(l) = g.lag {
                                self.lag
                                    .entry(g.name.clone())
                                    .or_insert_with(|| History::new(HISTORY))
                                    .push(l as f64);
                            }
                        }
                    }
                }
                for row in &mut rows {
                    if let Some(l) = row.lag {
                        let h = self
                            .lag
                            .entry(row.name.clone())
                            .or_insert_with(|| History::new(HISTORY));
                        h.push(l as f64);
                        row.lag_history = h.to_vec();
                    }
                }
                Update::Groups(Ok(rows))
            }
            Update::Group(name, Ok(mut g)) => {
                if let Some(h) = self.lag.get(&name) {
                    g.lag_history = h.to_vec();
                }
                Update::Group(name, Ok(g))
            }
            other => other,
        }
    }
}

/// Probes every configured cluster with a TCP connect to its first broker.
/// Cheap, needs no credentials and never runs secret commands.
pub fn probe(rt: &Handle, clusters: &[ClusterRow], demo: bool, out: &UnboundedSender<Envelope>) {
    for c in clusters {
        let (name, out) = (c.name.clone(), out.clone());
        let send = move |reach| {
            let _ = out.send(Envelope {
                epoch: 0,
                update: Update::Probe(name, reach),
            });
        };
        if demo {
            send(Demo::reach(&c.name));
            continue;
        }
        if c.via.is_some() {
            send(Reach::Tunneled);
            continue;
        }
        let Some(addr) = c.brokers.first().cloned() else {
            send(Reach::Unreachable("no brokers configured".into()));
            continue;
        };
        rt.spawn(async move {
            let start = Instant::now();
            let r =
                tokio::time::timeout(Duration::from_secs(3), tokio::net::TcpStream::connect(addr))
                    .await;
            send(match r {
                Ok(Ok(_)) => Reach::Reachable(start.elapsed()),
                Ok(Err(e)) => Reach::Unreachable(short_io_error(&e)),
                Err(_) => Reach::Unreachable("timed out".into()),
            });
        });
    }
}

fn short_io_error(e: &std::io::Error) -> String {
    use std::io::ErrorKind as K;
    match e.kind() {
        K::ConnectionRefused => "connection refused".into(),
        K::TimedOut => "timed out".into(),
        _ => {
            let s = e.to_string();
            // "failed to lookup address information: Name or service not known"
            if s.contains("lookup") || s.contains("not known") {
                "unknown host".into()
            } else {
                s
            }
        }
    }
}
