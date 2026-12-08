//! Background data: one session per cluster, running on tokio and feeding
//! snapshots to the UI over a channel. The UI thread never does I/O; it sends
//! [`Request`]s and renders whatever [`Update`]s have arrived.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use kaf_core::browse::{History, Rates};
use kaf_core::client::{self, Client};
use kaf_core::profile::Profile;
use kaf_core::record::StartOffset;
use tokio::runtime::Handle;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::task::JoinHandle;

use crate::demo::Demo;
use crate::live;
use crate::model::{
    ClusterRow, ConnState, Failure, GroupDetail, GroupRow, NodesView, Reach, RecordRow,
    TopicDetail, TopicRow,
};

/// What the UI asks the session for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Request {
    /// Refetch everything now (and reconnect if disconnected).
    Refresh,
    /// The detail the user is looking at; it is polled more often.
    Focus(Focus),
    /// Restart the message browser's stream at this position.
    Seek(StartOffset),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum Focus {
    None,
    Topic(String),
    Group(String),
    Messages(String),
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
    /// New records for the message browser (appended).
    Records(String, Result<Vec<RecordRow>, Failure>),
    /// The message stream restarted (seek): drop what was shown. Ordered
    /// after every batch of the previous stream.
    RecordsReset(String),
    /// Reachability of a configured cluster (not tied to a session).
    Probe(String, Reach),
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

#[derive(Clone)]
enum Backend {
    Live(Arc<Client>),
    Demo(Arc<Demo>),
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
                        Some(Request::Seek(_)) => {}
                    }
                }
            }
        }
    };

    let mut state = Derived::default();
    let (done_tx, mut done_rx) = unbounded_channel::<(Resource, Update)>();
    let mut inflight: HashSet<Resource> = HashSet::new();
    let mut last: HashMap<Resource, Instant> = HashMap::new();
    let mut tick = tokio::time::interval(Duration::from_millis(250));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut force = true;
    // Live message browser: a follow-mode consume task, not polling.
    let mut tail: Option<JoinHandle<()>> = None;
    let mut tailing: Option<String> = None;

    loop {
        let streaming = matches!((&backend, &focus), (Backend::Live(_), Focus::Messages(_)));
        let want_tail = match (&backend, &focus) {
            (Backend::Live(_), Focus::Messages(t)) => Some(t.clone()),
            _ => None,
        };
        if want_tail != tailing {
            if let Some(h) = tail.take() {
                h.abort();
            }
            if let (Backend::Live(c), Some(t)) = (&backend, &want_tail) {
                tail = Some(spawn_tail(c.clone(), t.clone(), None, epoch, out.clone()));
            }
            tailing = want_tail;
        }
        let mut wanted = vec![Resource::Topics, Resource::Nodes, Resource::Groups];
        if focus != Focus::None && !streaming {
            wanted.push(Resource::Detail(focus.clone()));
        }
        let now = Instant::now();
        for r in wanted {
            let due = force
                || last
                    .get(&r)
                    .is_none_or(|t| now.duration_since(*t) >= interval(&backend, &r));
            if due && !inflight.contains(&r) {
                inflight.insert(r.clone());
                last.insert(r.clone(), now);
                let (b, tx) = (backend.clone(), done_tx.clone());
                tokio::spawn(async move {
                    let u = fetch(&b, &r).await;
                    let _ = tx.send((r, u));
                });
            }
        }
        force = false;

        tokio::select! {
            _ = tick.tick() => {}
            Some((r, u)) = done_rx.recv() => {
                inflight.remove(&r);
                send(state.enrich(&backend, u));
            }
            req = rx.recv() => match req {
                None => return,
                Some(Request::Refresh) => force = true,
                Some(Request::Focus(f)) => {
                    if f != focus {
                        last.remove(&Resource::Detail(f.clone()));
                        focus = f;
                    }
                }
                Some(Request::Seek(start)) => {
                    if let Focus::Messages(t) = &focus {
                        if let Some(h) = tail.take() {
                            h.abort();
                        }
                        send(Update::RecordsReset(t.clone()));
                        match &backend {
                            Backend::Live(c) => {
                                tail = Some(spawn_tail(c.clone(), t.clone(), Some(start), epoch, out.clone()));
                            }
                            Backend::Demo(d) => d.reset_cursor(t),
                        }
                    }
                }
            },
        }
    }
}

/// Records kept when opening the message browser: the newest ~500 across
/// partitions (RFC 0003 "Messages").
const TAIL_RECORDS: i64 = 500;

/// Streams `topic` in follow mode into the UI until aborted.
fn spawn_tail(
    c: Arc<Client>,
    topic: String,
    start: Option<StartOffset>,
    epoch: u64,
    out: UnboundedSender<Envelope>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let send = |u: Update| {
            let _ = out.send(Envelope { epoch, update: u });
        };
        let bootstrap = c.spec().bootstrap.join(",");
        let start = match start {
            Some(s) => s,
            None => {
                let parts = c.partition_count(&topic).await.unwrap_or(1).max(1);
                StartOffset::Tail((TAIL_RECORDS / i64::from(parts)).max(1))
            }
        };
        let opts = client::records::ConsumeOptions {
            topic: topic.clone(),
            partitions: None,
            start,
            follow: true,
            read_committed: false,
        };
        let mut stream = match c.consume(&opts).await {
            Ok(s) => s,
            Err(e) => {
                send(Update::Records(topic, Err(failure(&e, &bootstrap))));
                return;
            }
        };
        loop {
            match stream.next_batch().await {
                Ok(Some(batch)) if batch.is_empty() => {}
                Ok(Some(batch)) => send(Update::Records(
                    topic.clone(),
                    Ok(batch.into_iter().map(live::record).collect()),
                )),
                Ok(None) => break,
                Err(e) => {
                    send(Update::Records(topic.clone(), Err(failure(&e, &bootstrap))));
                    break;
                }
            }
        }
    })
}

fn interval(b: &Backend, r: &Resource) -> Duration {
    let secs = match (b, r) {
        (Backend::Demo(_), Resource::Detail(Focus::Messages(_))) => 0.4,
        (Backend::Demo(_), Resource::Nodes) => 5.0,
        (Backend::Demo(_), _) => 1.0,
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
            // Resolving secrets may run commands (`cmd:` secrets): keep it off
            // the async workers.
            let spec = tokio::task::spawn_blocking(move || profile.connect_spec())
                .await
                .map_err(|e| Failure::error(e.to_string(), vec![]))?
                .map_err(|e| {
                    Failure::error(
                        e.to_string(),
                        vec!["Fix the cluster in ~/.kaf/config, or pick another one in Clusters (4).".into()],
                    )
                })?;
            let bootstrap = spec.bootstrap.join(",");
            let connected = tokio::time::timeout(CONNECT_TIMEOUT, async {
                let c = Client::connect(&spec).await?;
                let info = c.describe_cluster().await?;
                Ok::<_, client::Error>((c, info.brokers.len()))
            })
            .await;
            match connected {
                Ok(Ok((c, n))) => Ok((Backend::Live(Arc::new(c)), n)),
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

async fn fetch(b: &Backend, r: &Resource) -> Update {
    match b {
        Backend::Live(c) => fetch_live(c, r).await,
        Backend::Demo(d) => fetch_demo(d, r),
    }
}

async fn fetch_live(c: &Client, r: &Resource) -> Update {
    let bootstrap = c.spec().bootstrap.join(",");
    let err = |e: client::Error| failure(&e, &bootstrap);
    match r {
        Resource::Topics => Update::Topics(live::topics(c).await.map_err(err)),
        Resource::Nodes => Update::Nodes(live::nodes(c).await.map_err(err)),
        Resource::Groups => Update::Groups(live::groups(c).await.map_err(err)),
        Resource::Detail(Focus::Topic(t)) => {
            Update::Topic(t.clone(), live::topic(c, t).await.map_err(err))
        }
        Resource::Detail(Focus::Group(g)) => {
            Update::Group(g.clone(), live::group(c, g).await.map_err(err))
        }
        // Consume streams are not in kaf-client yet; the view is ready (see `model::RecordRow`).
        Resource::Detail(Focus::Messages(t)) => {
            Update::Records(t.clone(), Err(Failure::unavailable("Messages")))
        }
        Resource::Detail(Focus::None) => Update::Topics(Ok(Vec::new())),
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
        Resource::Detail(Focus::None) => Update::Topics(Ok(Vec::new())),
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
}

const HISTORY: usize = 60;

impl Derived {
    fn enrich(&mut self, backend: &Backend, u: Update) -> Update {
        let now = Instant::now();
        match u {
            Update::Topics(Ok(mut rows)) => {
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
