//! Integration tests of the group and schema backends against real brokers
//! and registries. They run the same functions the app calls (admin::*) with
//! a Ctx built around a live client, and read the answers off the Msg channel.
//!
//! Set KAF_TEST_BROKERS (Kafka), KAF_TEST_REDPANDA_BROKERS (Redpanda) and
//! KAF_TEST_SCHEMA_REGISTRY (e.g. http://localhost:18081); tests skip when
//! their variable is unset. Names are prefixed gpui-it- and cleaned up by
//! kaf-testkit (also when a test fails).

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, Instant};

use kaf_core::client::{
    Bytes, Client, ConsumeOptions, NewTopicSpec, OffsetTarget, ProduceRecord, ProducerOptions,
    StartOffset,
};
use kaf_core::codec::registry::{NewSchema, Reference, RegistryClient, RegistryConfig, SchemaType};
use kaf_core::codec::{Subject, Version};
use kaf_core::config::{Cluster, Config};
use kaf_core::profile::{Overrides, Profile};
use kaf_testkit::{Cleanup, unique};
use tokio::sync::{mpsc, oneshot};

use crate::admin::{self, Ctx};
use crate::model::*;
use crate::source::Msg;

mod k8s;
mod worker;

struct Env {
    ctx: Ctx,
    rx: mpsc::Receiver<Msg>,
    client: Arc<Client>,
}

async fn connect(brokers: &str) -> Arc<Client> {
    let cluster = Cluster {
        name: "it".into(),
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
            cluster: Some("it".into()),
            ..Default::default()
        },
    )
    .unwrap();
    Arc::new(
        crate::source::connect(&profile, &crate::source::Routes::default())
            .await
            .expect("connect"),
    )
}

pub(crate) fn ctx_for(
    client: Option<Arc<Client>>,
    registry: Option<admin::RegistryHandle>,
    read_only: bool,
) -> (Ctx, mpsc::Receiver<Msg>) {
    let (tx, rx) = mpsc::channel(4096);
    let ctx = Ctx {
        tx,
        cluster: 0,
        cluster_name: "it".into(),
        read_only,
        no_registry: false,
        synth: None,
        client,
        registry,
        plans: Arc::default(),
        next_plan: Arc::new(AtomicU64::new(1)),
    };
    (ctx, rx)
}

async fn env(brokers: &str) -> Env {
    let client = connect(brokers).await;
    let (ctx, rx) = ctx_for(Some(client.clone()), None, false);
    Env { ctx, rx, client }
}

impl Env {
    async fn next(&mut self) -> Msg {
        tokio::time::timeout(Duration::from_secs(180), self.rx.recv())
            .await
            .expect("backend answered in time")
            .expect("channel open")
    }

    async fn groups(&mut self) -> GroupsSnapshot {
        admin::list_groups(self.ctx.clone()).await;
        match self.next().await {
            Msg::Groups { result, .. } => result.expect("list groups"),
            _ => unreachable!("expected Groups"),
        }
    }

    async fn detail(&mut self, name: &str) -> Result<GroupDetail, String> {
        admin::group_detail(self.ctx.clone(), name.into()).await;
        match self.next().await {
            Msg::GroupDetail { result, .. } => result,
            _ => unreachable!("expected GroupDetail"),
        }
    }

    async fn plan(
        &mut self,
        group: &str,
        to: &str,
        parts: Vec<(String, i32)>,
    ) -> Result<PlanView, String> {
        admin::plan_reset_req(
            self.ctx.clone(),
            0,
            ResetSpec {
                group: group.into(),
                to: to.into(),
                partitions: parts,
            },
        )
        .await;
        match self.next().await {
            Msg::Plan { result, .. } => result,
            _ => unreachable!("expected Plan"),
        }
    }

    async fn apply(&mut self, plan: &PlanView) -> Result<String, String> {
        admin::apply_reset_req(self.ctx.clone(), 0, plan.id, plan.group.clone()).await;
        match self.next().await {
            Msg::Mutation { result, .. } => result,
            _ => unreachable!("expected Mutation"),
        }
    }

    async fn delete_offsets(
        &mut self,
        group: &str,
        parts: Vec<(String, i32)>,
    ) -> Result<String, String> {
        admin::delete_offsets_req(self.ctx.clone(), 0, group.into(), parts).await;
        match self.next().await {
            Msg::Mutation { result, .. } => result,
            _ => unreachable!("expected Mutation"),
        }
    }

    async fn delete_group(&mut self, group: &str) -> Result<String, String> {
        admin::delete_group_req(self.ctx.clone(), 0, group.into()).await;
        match self.next().await {
            Msg::Mutation { result, .. } => result,
            _ => unreachable!("expected Mutation"),
        }
    }

    async fn create_topic(&self, name: &str, partitions: i32) {
        self.client
            .create_topic(
                &NewTopicSpec {
                    name: name.into(),
                    partitions,
                    replication_factor: 1,
                    configs: vec![],
                },
                false,
            )
            .await
            .expect("create topic");
    }

    async fn produce(&self, topic: &str, n: usize) {
        let p = self
            .client
            .producer(&ProducerOptions::default())
            .await
            .expect("producer");
        let mut pending = Vec::new();
        for i in 0..n {
            let rec = ProduceRecord {
                key: Some(Bytes::from(format!("k{i}"))),
                value: Some(Bytes::from(format!("{{\"n\":{i}}}"))),
                ..Default::default()
            };
            pending.push(p.enqueue(topic, rec).await.expect("enqueue"));
        }
        p.flush().await.expect("flush");
        for d in pending {
            d.await.expect("delivered");
        }
    }
}

/// A live group member that polls (and commits what it read) until stopped. Uses the
/// engine's consumer directly: kaf-client's RecordStream stops polling once its
/// assignment is empty, which would make a second member drop out of the group.
struct Member {
    stop: Option<oneshot::Sender<()>>,
    handle: tokio::task::JoinHandle<()>,
}

impl Member {
    async fn start(brokers: &str, group: &str, topic: &str, commit: bool) -> Member {
        use krafka::admin::TopicPartition;
        use krafka::consumer::{AutoOffsetReset, OffsetAndMetadata};
        let kafka = krafka::Kafka::builder(brokers)
            .client_id("gpui-it-member")
            .connect()
            .await
            .expect("connect");
        let consumer = kafka
            .consumer(group.to_string())
            .auto_offset_reset(AutoOffsetReset::Earliest)
            .enable_auto_commit(false)
            .build()
            .await
            .expect("build consumer");
        consumer.subscribe([topic]).await.expect("subscribe");
        let topic = topic.to_string();
        let (stop, mut stop_rx) = oneshot::channel::<()>();
        let handle = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = &mut stop_rx => break,
                    r = consumer.poll(Duration::from_millis(500)) => match r {
                        Ok(recs) => {
                            if commit && !recs.is_empty() {
                                let mut last = std::collections::BTreeMap::new();
                                for r in &recs {
                                    last.insert(r.partition, r.offset + 1);
                                }
                                let _ = consumer
                                    .commit_offsets(last.into_iter().map(|(p, o)| (TopicPartition::new(topic.clone(), p), OffsetAndMetadata::new(o))))
                                    .await;
                            }
                        }
                        Err(_) => tokio::time::sleep(Duration::from_millis(200)).await,
                    },
                }
            }
            let _ = consumer.close().await;
        });
        Member {
            stop: Some(stop),
            handle,
        }
    }

    async fn stop(mut self) {
        if let Some(s) = self.stop.take() {
            let _ = s.send(());
        }
        let _ = tokio::time::timeout(Duration::from_secs(30), self.handle).await;
    }
}

async fn eventually<T>(what: &str, secs: u64, mut f: impl AsyncFnMut() -> Option<T>) -> T {
    eventually_with(what, secs, async || (f().await, String::new())).await
}

/// Like `eventually`, and the panic shows the last observed state.
async fn eventually_with<T>(
    what: &str,
    secs: u64,
    mut f: impl AsyncFnMut() -> (Option<T>, String),
) -> T {
    let end = Instant::now() + Duration::from_secs(secs);
    loop {
        let (v, seen) = f().await;
        if let Some(v) = v {
            return v;
        }
        assert!(
            Instant::now() < end,
            "timed out waiting for: {what}; last seen: {seen}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

fn describe(d: &Result<GroupDetail, String>) -> String {
    match d {
        Ok(d) => format!(
            "state={} kind={} members={:?} assigned={:?}",
            d.state,
            d.kind,
            d.members
                .iter()
                .map(|m| m.client_id.clone())
                .collect::<Vec<_>>(),
            d.members
                .iter()
                .map(|m| m.assigned_count())
                .collect::<Vec<_>>()
        ),
        Err(e) => format!("error {e}"),
    }
}

// ---- groups ----------------------------------------------------------------------

/// The whole life of a group as the app sees it: join, rebalance, lag, refused
/// mutations while it has members, reset with preview once empty, delete.
async fn groups_lifecycle(brokers: &str) {
    let mut e = env(brokers).await;
    let guard = Cleanup::new(brokers);
    let topic = guard.topic(unique("gpui-it-grp"));
    let group = guard.group(unique("gpui-it-g"));
    e.create_topic(&topic, 3).await;
    e.produce(&topic, 60).await;

    // Member A joins and commits what it reads.
    let a = Member::start(brokers, &group, &topic, true).await;
    let d = eventually(
        "group Stable with one member owning 3 partitions",
        60,
        async || {
            let d = e.detail(&group).await.ok()?;
            (d.state == "Stable"
                && d.members.len() == 1
                && d.members[0].assigned_count() == 3
                && d.offsets.len() == 3
                && d.offsets.iter().all(|o| o.committed.is_some()))
            .then_some(d)
        },
    )
    .await;
    assert_eq!(d.members[0].assignment.as_ref().unwrap()[0].0, topic);
    assert_eq!(
        d.total_lag(),
        d.offsets
            .iter()
            .map(|o| o.end - o.committed.unwrap())
            .sum::<i64>()
    );
    assert!(
        d.offsets.iter().all(|o| o.member.is_some()),
        "every partition names its owner"
    );
    // It shows in the list with its state and partitions.
    let list = e.groups().await;
    let row = list.rows.iter().find(|r| r.name == group).expect("listed");
    assert_eq!(row.members, 1);
    assert_eq!(row.partitions, 3);
    assert_eq!(row.topics, 1);

    // Member B joins: a rebalance splits the partitions.
    let b = Member::start(brokers, &group, &topic, true).await;
    let d2 = eventually_with("rebalance to two members", 90, async || {
        let r = e.detail(&group).await;
        let seen = describe(&r);
        let ok = r.ok().filter(|d| {
            d.state == "Stable"
                && d.members.len() == 2
                && d.members.iter().all(|m| m.assigned_count() >= 1)
                && d.members.iter().map(|m| m.assigned_count()).sum::<usize>() == 3
        });
        (ok, seen)
    })
    .await;
    assert_eq!(d2.members.len(), 2);

    // Mutations are refused while the group has members, with clear messages.
    let parts: Vec<(String, i32)> = (0..3).map(|p| (topic.clone(), p)).collect();
    let err = e
        .plan(&group, "earliest", parts.clone())
        .await
        .expect_err("non-empty group");
    assert!(
        err.contains("active member") || err.contains("NON_EMPTY"),
        "{err}"
    );
    let err = e.delete_group(&group).await.expect_err("non-empty group");
    assert!(
        err.to_ascii_lowercase().contains("member") || err.contains("NON_EMPTY"),
        "{err}"
    );

    // Both leave. The group becomes Empty (or Redpanda drops it: then the detail says so).
    a.stop().await;
    b.stop().await;
    let gone_or_empty = eventually("group empty or gone", 90, async || {
        match e.detail(&group).await {
            Ok(d) if d.members.is_empty() => Some(Some(d)),
            Ok(_) => None,
            Err(m) if m.contains("no longer exists") => Some(None),
            Err(m) => panic!("unexpected error: {m}"),
        }
    })
    .await;
    let Some(d) = gone_or_empty else {
        eprintln!(
            "group was removed once empty (Redpanda behaviour); the friendly message was shown"
        );
        return;
    };
    assert!(d.is_empty());
    let committed_before: Vec<Option<i64>> = d.offsets.iter().map(|o| o.committed).collect();

    // Reset with preview: earliest, then shift, then latest; apply; verify on the broker.
    let plan = e
        .plan(&group, "earliest", parts.clone())
        .await
        .expect("plan earliest");
    assert_eq!(plan.rows.len(), 3);
    assert!(plan.rows.iter().all(|r| r.new == r.log_start));
    assert!(
        plan.rows
            .iter()
            .zip(&committed_before)
            .all(|(r, c)| r.current == *c)
    );
    e.apply(&plan).await.expect("apply earliest");
    let d = e.detail(&group).await.expect("detail after reset");
    assert!(d.offsets.iter().all(|o| o.committed == Some(o.log_start)));
    assert_eq!(
        d.total_lag(),
        d.offsets.iter().map(|o| o.end - o.log_start).sum::<i64>()
    );

    let plan = e
        .plan(&group, "+5", parts.clone())
        .await
        .expect("plan shift");
    assert!(
        plan.rows
            .iter()
            .all(|r| r.new == (r.log_start + 5).min(r.end)),
        "{:?}",
        plan.rows
    );
    // A plan that was previewed is applied as previewed, once.
    e.apply(&plan).await.expect("apply shift");
    assert!(
        e.apply(&plan).await.is_err(),
        "a plan can only be applied once"
    );

    let plan = e
        .plan(&group, "latest", parts.clone())
        .await
        .expect("plan latest");
    e.apply(&plan).await.expect("apply latest");
    assert_eq!(e.detail(&group).await.unwrap().total_lag(), 0);

    // Time targets resolve on the broker too (an hour ago: before the first record: earliest).
    let plan = e
        .plan(&group, "-1h", parts.clone())
        .await
        .expect("plan relative time");
    assert!(plan.rows.iter().all(|r| r.new == r.log_start));
    // Bad targets and bad partitions say what is wrong.
    assert!(e.plan(&group, "tomorrow-ish", parts.clone()).await.is_err());
    assert!(
        e.plan(&group, "earliest", vec![(topic.clone(), 99)])
            .await
            .is_err()
    );
    assert!(e.plan(&group, "earliest", vec![]).await.is_err());

    // Read-only clusters refuse everything before touching the broker.
    let (ro_ctx, mut ro_rx) = ctx_for(Some(e.client.clone()), None, true);
    admin::plan_reset_req(
        ro_ctx.clone(),
        0,
        ResetSpec {
            group: group.clone(),
            to: "earliest".into(),
            partitions: parts.clone(),
        },
    )
    .await;
    let Some(Msg::Plan {
        result: Err(msg), ..
    }) = ro_rx.recv().await
    else {
        panic!("refused")
    };
    assert!(msg.contains("read-only"), "{msg}");
    admin::delete_group_req(ro_ctx, 0, group.clone()).await;
    let Some(Msg::Mutation {
        result: Err(msg), ..
    }) = ro_rx.recv().await
    else {
        panic!("refused")
    };
    assert!(msg.contains("read-only"), "{msg}");

    // Delete the committed offsets, then the group.
    e.delete_offsets(&group, parts.clone())
        .await
        .expect("delete offsets");
    let d = e.detail(&group).await;
    if let Ok(d) = d {
        assert!(
            d.offsets.iter().all(|o| o.committed.is_none()),
            "{:?}",
            d.offsets
        );
    }
    let _ = e.delete_group(&group).await;
    let after = e.detail(&group).await.expect_err("group is gone");
    assert!(after.contains("no longer exists"), "{after}");
    assert!(e.groups().await.rows.iter().all(|r| r.name != group));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kafka_groups_lifecycle() {
    let Ok(b) = std::env::var("KAF_TEST_BROKERS") else {
        return eprintln!("KAF_TEST_BROKERS not set; skipping");
    };
    groups_lifecycle(&b).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn redpanda_groups_lifecycle() {
    let Ok(b) = std::env::var("KAF_TEST_REDPANDA_BROKERS") else {
        return eprintln!("KAF_TEST_REDPANDA_BROKERS not set; skipping");
    };
    groups_lifecycle(&b).await;
}

/// A group that exists only through committed offsets (no members, never joined) and
/// vanishes between list and detail: the app shows "no longer exists", not a raw error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn group_deleted_between_list_and_detail() {
    let Ok(brokers) = std::env::var("KAF_TEST_BROKERS") else {
        return eprintln!("KAF_TEST_BROKERS not set; skipping");
    };
    let mut e = env(&brokers).await;
    let guard = Cleanup::new(&brokers);
    let topic = guard.topic(unique("gpui-it-vanish"));
    let group = guard.group(unique("gpui-it-vg"));
    e.create_topic(&topic, 2).await;
    e.produce(&topic, 10).await;
    // Create the group with an admin commit (what "reset offsets" does for a new group).
    let parts: Vec<(String, i32)> = (0..2).map(|p| (topic.clone(), p)).collect();
    let plan = e
        .plan(&group, "latest", parts)
        .await
        .expect("plan for a new group");
    assert_eq!(plan.state, None, "the group does not exist yet");
    e.apply(&plan).await.expect("creates the group");
    let list = e.groups().await;
    assert!(
        list.rows
            .iter()
            .any(|r| r.name == group && r.state == "Empty")
    );
    // Someone else deletes it right after the list.
    e.client
        .delete_group(&group)
        .await
        .expect("delete behind the app's back");
    let err = e.detail(&group).await.expect_err("gone");
    assert!(err.contains("no longer exists"), "{err}");
}

/// Exercise the same plan, apply, detail and list assertions on shared test brokers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn group_with_many_partitions() {
    group_with_partitions(32).await;
}

/// Creating and deleting 3,000 logs can stall metadata propagation for other
/// topics for over a minute. CI runs this separately after the ordinary suites.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a dedicated broker; run explicitly in CI"]
async fn huge_group_with_thousands_of_partitions() {
    group_with_partitions(3000).await;
}

async fn group_with_partitions(count: i32) {
    let Ok(brokers) = std::env::var("KAF_TEST_BROKERS") else {
        return eprintln!("KAF_TEST_BROKERS not set; skipping");
    };
    let mut e = env(&brokers).await;
    let guard = Cleanup::new(&brokers);
    let topic = guard.topic(unique("gpui-it-huge"));
    let group = guard.group(unique("gpui-it-hg"));
    e.create_topic(&topic, count).await;
    e.produce(&topic, count as usize).await;
    let parts: Vec<(String, i32)> = (0..count).map(|p| (topic.clone(), p)).collect();
    let t = Instant::now();
    let plan = e
        .plan(&group, "earliest", parts)
        .await
        .expect("plan offsets");
    assert_eq!(plan.rows.len(), count as usize);
    e.apply(&plan).await.expect("apply offsets");
    eprintln!("plan+apply of {count} partitions: {:?}", t.elapsed());
    let t = Instant::now();
    let d = e.detail(&group).await.expect("detail");
    let detail_time = t.elapsed();
    eprintln!("group detail with {count} partitions: {detail_time:?}");
    assert_eq!(d.offsets.len(), count as usize);
    assert!(d.offsets.iter().all(|o| o.committed.is_some()));
    assert_eq!(d.total_lag(), i64::from(count), "all records are unread");
    // The elapsed time is reported above, not asserted: the same body runs with 3,000
    // partitions on shared hardware, where a slow broker must not fail a correct result.
    let t = Instant::now();
    let list = e.groups().await;
    eprintln!(
        "group list ({} groups incl. the huge one): {:?}",
        list.rows.len(),
        t.elapsed()
    );
    let row = list.rows.iter().find(|r| r.name == group).unwrap();
    assert_eq!(row.partitions, count as u32);
}

/// Thousands of groups: the list (list + describe + lag) completes and is complete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn thousands_of_groups() {
    let Ok(brokers) = std::env::var("KAF_TEST_BROKERS") else {
        return eprintln!("KAF_TEST_BROKERS not set; skipping");
    };
    let mut e = env(&brokers).await;
    let guard = Cleanup::new(&brokers);
    let topic = guard.topic(unique("gpui-it-many"));
    e.create_topic(&topic, 1).await;
    e.produce(&topic, 5).await;
    const N: usize = 1500;
    let prefix = unique("gpui-it-mg");
    let names: Vec<String> = (0..N)
        .map(|i| guard.group(format!("{prefix}-{i:05}")))
        .collect();
    let t = Instant::now();
    let tp = vec![(topic.clone(), 0)];
    let mut handles = Vec::new();
    for chunk in names.chunks(N / 8) {
        let chunk = chunk.to_vec();
        let client = e.client.clone();
        let tp = tp.clone();
        handles.push(tokio::spawn(async move {
            for g in chunk {
                let plan = client
                    .plan_offset_commit(&g, &[(tp[0].0.clone(), 0, OffsetTarget::Latest)])
                    .await
                    .expect("plan");
                client.apply_offset_commit(&plan).await.expect("commit");
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    eprintln!("created {N} groups in {:?}", t.elapsed());
    let t = Instant::now();
    let list = e.groups().await;
    let ours: BTreeSet<&str> = list
        .rows
        .iter()
        .filter(|r| r.name.starts_with(&prefix))
        .map(|r| r.name.as_str())
        .collect();
    eprintln!(
        "listed {} groups ({} ours) in {:?}",
        list.rows.len(),
        ours.len(),
        t.elapsed()
    );
    assert_eq!(ours.len(), N, "every group is listed exactly once");
    assert!(list.failures.is_empty(), "{:?}", list.failures);
    assert!(
        list.rows
            .iter()
            .filter(|r| r.name.starts_with(&prefix))
            .all(|r| r.lag == Some(0) && r.state == "Empty")
    );
}

// ---- schemas ---------------------------------------------------------------------

fn registry_url() -> Option<String> {
    std::env::var("KAF_TEST_SCHEMA_REGISTRY").ok()
}

fn registry_ctx(url: &str) -> (Ctx, mpsc::Receiver<Msg>, Arc<RegistryClient>) {
    let r = Arc::new(RegistryClient::new(RegistryConfig::new(url)).expect("registry client"));
    let (ctx, rx) = ctx_for(None, Some(Ok(r.clone())), false);
    (ctx, rx, r)
}

async fn next_msg(rx: &mut mpsc::Receiver<Msg>) -> Msg {
    tokio::time::timeout(Duration::from_secs(180), rx.recv())
        .await
        .expect("answered")
        .expect("open")
}

async fn subjects(
    ctx: &Ctx,
    rx: &mut mpsc::Receiver<Msg>,
    context: Option<&str>,
) -> Result<SubjectsSnapshot, Failure> {
    admin::list_subjects(ctx.clone(), 1, context.map(str::to_string)).await;
    match next_msg(rx).await {
        Msg::Subjects { result, .. } => result,
        _ => unreachable!("expected Subjects"),
    }
}

async fn subject_detail(
    ctx: &Ctx,
    rx: &mut mpsc::Receiver<Msg>,
    name: &str,
    deleted: bool,
) -> Result<SubjectDetail, Failure> {
    admin::subject_detail(ctx.clone(), 2, name.into(), deleted, None).await;
    match next_msg(rx).await {
        Msg::SubjectDetail { result, .. } => result,
        _ => unreachable!("expected SubjectDetail"),
    }
}

const AVRO_V1: &str =
    r#"{"type":"record","name":"A","namespace":"gpui","fields":[{"name":"a","type":"string"}]}"#;
const AVRO_V2: &str = r#"{"type":"record","name":"A","namespace":"gpui","fields":[{"name":"a","type":"string"},{"name":"b","type":["null","string"],"default":null}]}"#;
const AVRO_V3: &str = r#"{"type":"record","name":"A","namespace":"gpui","fields":[{"name":"a","type":"string"},{"name":"b","type":["null","string"],"default":null},{"name":"c","type":["null","long"],"default":null}]}"#;
const JSON_SCHEMA: &str =
    r#"{"type":"object","properties":{"x":{"type":"integer"}},"required":["x"]}"#;
const PROTO_MONEY: &str = "syntax = \"proto3\";\npackage gpui;\nmessage Money {\n  string currency = 1;\n  int64 units = 2;\n}\n";

/// A context root is a pseudo-subject, not a global setting or a settings
/// endpoint below /contexts. Assert the exact inheritance query as well.
#[tokio::test]
async fn registry_list_settings_follow_the_selected_context() {
    use serde_json::json;
    let mock = kaf_testkit::registry::serve_with(|method, target, _, body| {
        assert_eq!(method, "GET");
        assert!(body.is_empty());
        let data = match target {
            "/contexts" => json!([".", ".billing", ".legacy", ".private"]),
            "/subjects" => json!(["local", ":.billing:orders"]),
            "/contexts/.billing/subjects" => json!(["orders"]),
            "/contexts/.legacy/subjects" | "/contexts/.private/subjects" => json!([]),
            "/config" | "/config?defaultToGlobal=true" => json!({"compatibilityLevel":"BACKWARD"}),
            "/mode" | "/mode?defaultToGlobal=true" => json!({"mode":"READWRITE"}),
            "/config/:.billing:?defaultToGlobal=true" => json!({"compatibilityLevel":"FULL"}),
            "/mode/:.billing:?defaultToGlobal=true" => json!({"mode":"READONLY"}),
            "/config/:.legacy:?defaultToGlobal=true" | "/mode/:.legacy:?defaultToGlobal=true" => {
                let code = if target.starts_with("/mode") {
                    40409
                } else {
                    40408
                };
                return (
                    404,
                    json!({"error_code":code, "message":"not configured"}).to_string(),
                    vec![],
                );
            }
            "/config/:.private:?defaultToGlobal=true" | "/mode/:.private:?defaultToGlobal=true" => {
                return (
                    403,
                    json!({"error_code":40301, "message":"forbidden"}).to_string(),
                    vec![],
                );
            }
            _ => panic!("unexpected request {target}"),
        };
        (200, data.to_string(), vec![])
    })
    .await;
    let (ctx, mut rx, _) = registry_ctx(&mock.url);
    for (context, names, compatibility, mode) in [
        (
            Some(".billing"),
            vec![":.billing:orders"],
            Some("FULL"),
            Some("READONLY"),
        ),
        (
            None,
            vec![":.billing:orders", "local"],
            Some("BACKWARD"),
            Some("READWRITE"),
        ),
        (
            Some("."),
            vec!["local"],
            Some("BACKWARD"),
            Some("READWRITE"),
        ),
        (Some(".legacy"), vec![], Some("BACKWARD"), Some("READWRITE")),
        (Some(".private"), vec![], None, None),
    ] {
        let snap = subjects(&ctx, &mut rx, context).await.unwrap();
        assert_eq!(snap.subjects, names);
        assert_eq!(snap.compatibility.as_deref(), compatibility, "{context:?}");
        assert_eq!(snap.mode.as_deref(), mode, "{context:?}");
    }
}

#[tokio::test]
async fn registry_deleted_history_handles_an_entirely_soft_deleted_subject() {
    use serde_json::json;
    let mock = kaf_testkit::registry::serve_with(|method, target, _, _| {
        assert_eq!(method, "GET");
        let (status, data) = match target {
            "/subjects/:.billing:orders/versions"
            | "/subjects/:.billing:orders/versions/1/referencedby" => (
                404,
                json!({"error_code":40401, "message":"Subject not found"}),
            ),
            "/subjects/:.billing:orders/versions?deleted=true" => (200, json!([1])),
            "/subjects/:.billing:orders/versions/1?deleted=true" => (
                200,
                json!({
                    "subject":":.billing:orders", "version":1, "id":7,
                    "guid":"6e505ab6-b6f3-6e9d-c1ad-4114614a3806", "schemaType":"JSON",
                    "schema":r#"{"type":"object"}"#, "ts":1797104255136_i64, "deleted":true
                }),
            ),
            "/config/:.billing:orders" => {
                (404, json!({"error_code":40408, "message":"not configured"}))
            }
            "/config/:.billing:orders?defaultToGlobal=true" => {
                (200, json!({"compatibilityLevel":"FULL"}))
            }
            "/mode/:.billing:orders?defaultToGlobal=true" => (200, json!({"mode":"READONLY"})),
            _ => panic!("unexpected request {target}"),
        };
        (status, data.to_string(), vec![])
    })
    .await;
    let (ctx, mut rx, _) = registry_ctx(&mock.url);
    let d = subject_detail(&ctx, &mut rx, ":.billing:orders", true)
        .await
        .unwrap();
    assert_eq!(d.version_count, 1);
    assert!(d.versions[0].deleted);
    assert_eq!(d.versions[0].id, 7);
    let ReverseReferences::Loaded(Err(failure)) = &d.versions[0].referenced_by else {
        panic!("expected incoming IDs for a deleted writer to be unavailable");
    };
    assert_eq!(failure.kind, FailureKind::Error);
    assert!(
        failure.message.contains("HTTP 404, error 40401"),
        "{failure:?}"
    );
    assert!(
        failure
            .hints
            .iter()
            .any(|hint| hint.contains("subject and context"))
    );
    let requests = mock.recorded.requests.lock().unwrap();
    let incoming: Vec<_> = requests
        .iter()
        .filter_map(|request| request.lines().next())
        .filter(|line| line.contains("/referencedby"))
        .collect();
    assert_eq!(
        incoming,
        ["GET /subjects/:.billing:orders/versions/1/referencedby HTTP/1.1"]
    );
    assert_eq!(d.compatibility.as_deref(), Some("FULL"));
    assert!(!d.compatibility_own);
    assert_eq!(d.mode.as_deref(), Some("READONLY"));
}

/// Subject settings are read from their own endpoints and only the endpoint's
/// own "not configured" code means "inherit". Anything else (another code, a
/// swapped compat/mode code, a bare 404, denial, a server error) must not turn
/// into the inherited or global value: the detail shows no setting at all and
/// issues no second read, while a successful inherited route stays unused.
#[tokio::test]
async fn subject_detail_never_invents_settings_from_unrelated_failures() {
    use serde_json::json;
    use std::sync::{Arc, Mutex};
    // (status, compat code, mode code, expected compat, expected mode)
    type Case = (u16, i32, i32, Option<&'static str>, Option<&'static str>);
    let cases: [Case; 6] = [
        // Control: the endpoint-specific codes inherit (global mode read as fallback).
        (404, 40408, 40409, Some("FULL"), Some("READWRITE")),
        (404, 40401, 40401, None, None),
        (404, 404, 404, None, None),
        // Swapped codes belong to the other endpoint.
        (404, 40409, 40408, None, None),
        // Denied or failing, even with the unset code in the body.
        (403, 40408, 40409, None, None),
        (500, 40408, 40409, None, None),
    ];
    for (status, compat_code, mode_code, want_compat, want_mode) in cases {
        let seen = Arc::new(Mutex::new(Vec::<String>::new()));
        let log = seen.clone();
        let mock = kaf_testkit::registry::serve_with(move |_, target, _, _| {
            log.lock().unwrap().push(target.to_string());
            let fail = |code: i32| {
                (
                    status,
                    json!({"error_code": code, "message": "x"}).to_string(),
                    vec![],
                )
            };
            let ok = |v: serde_json::Value| (200, v.to_string(), vec![]);
            match target {
                "/subjects/s/versions" => ok(json!([1])),
                "/subjects/s/versions/1" => ok(json!({
                    "subject":"s", "version":1, "id":7,
                    "guid":"6e505ab6-b6f3-6e9d-c1ad-4114614a3806",
                    "schemaType":"JSON", "schema":r#"{"type":"object"}"#
                })),
                "/subjects/s/versions/1/referencedby" => ok(json!([])),
                "/config/s" => fail(compat_code),
                "/mode/s?defaultToGlobal=true" => fail(mode_code),
                // Inherited routes: only reachable through a genuine "not configured".
                "/config/s?defaultToGlobal=true" | "/config" | "/config?defaultToGlobal=true" => {
                    ok(json!({"compatibilityLevel":"FULL"}))
                }
                "/mode" | "/mode?defaultToGlobal=true" => ok(json!({"mode":"READWRITE"})),
                _ => panic!("unexpected request {target}"),
            }
        })
        .await;
        let (ctx, mut rx, _) = registry_ctx(&mock.url);
        let d = subject_detail(&ctx, &mut rx, "s", false).await.unwrap();
        let case = (status, compat_code, mode_code);
        assert_eq!(d.compatibility.as_deref(), want_compat, "{case:?}");
        assert_eq!(d.mode.as_deref(), want_mode, "{case:?}");
        assert!(!d.compatibility_own, "{case:?}");
        let seen = seen.lock().unwrap();
        let count = |t: &str| seen.iter().filter(|s| s.as_str() == t).count();
        // Server errors are retried by the client; everything else is read once.
        let reads = |n: usize| if status >= 500 { n >= 1 } else { n == 1 };
        assert!(reads(count("/config/s")), "{case:?}: own read");
        assert!(reads(count("/mode/s?defaultToGlobal=true")), "{case:?}");
        if want_compat.is_none() {
            for t in [
                "/config/s?defaultToGlobal=true",
                "/config",
                "/config?defaultToGlobal=true",
            ] {
                assert_eq!(count(t), 0, "{case:?}: {t} must not be read");
            }
        }
        if want_mode.is_none() {
            for t in ["/mode", "/mode?defaultToGlobal=true"] {
                assert_eq!(count(t), 0, "{case:?}: {t} must not be read");
            }
        }
    }
}

#[tokio::test]
async fn registry_deleted_history_propagates_listing_failures() {
    use serde_json::json;
    for (show_deleted, active, inclusive, kind) in [
        (false, (404, 40401), None, FailureKind::Error),
        (true, (404, 40402), None, FailureKind::Error),
        (true, (404, 404), None, FailureKind::Error),
        (true, (403, 40301), None, FailureKind::Auth),
        (true, (503, 50001), None, FailureKind::Server),
        (true, (404, 40401), Some((401, 40101)), FailureKind::Auth),
        (true, (404, 40401), Some((404, 40401)), FailureKind::Error),
    ] {
        let mock = kaf_testkit::registry::serve_with(move |_, target, _, _| {
            let (status, code) = match target {
                "/subjects/orders/versions" => active,
                "/subjects/orders/versions?deleted=true" => inclusive.unwrap(),
                _ => panic!("unexpected request {target}"),
            };
            (
                status,
                json!({"error_code":code,"message":"private-token"}).to_string(),
                vec![],
            )
        })
        .await;
        let mut cfg = RegistryConfig::new(&mock.url);
        cfg.retries = 0;
        let (ctx, mut rx) = ctx_for(
            None,
            Some(Ok(Arc::new(RegistryClient::new(cfg).unwrap()))),
            false,
        );
        let error = subject_detail(&ctx, &mut rx, "orders", show_deleted)
            .await
            .unwrap_err();
        assert_eq!(error.kind, kind);
        assert!(
            error
                .message
                .contains(&inclusive.unwrap_or(active).1.to_string())
        );
        assert!(!error.message.contains("private-token"));
        let missing_subject = inclusive.unwrap_or(active) == (404, 40401);
        assert_eq!(
            error.hints.iter().any(|h| h.contains("Show deleted")),
            missing_subject && !show_deleted
        );
        assert_eq!(
            error
                .hints
                .iter()
                .any(|h| h.contains("permanently deleted")),
            missing_subject && show_deleted
        );
        assert_eq!(
            mock.recorded.requests.lock().unwrap().len(),
            if inclusive.is_some() { 2 } else { 1 }
        );
    }
}

/// Avro, JSON Schema and Protobuf with references, soft-deleted versions, compat and mode.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registry_formats_references_and_deleted_versions() {
    let Some(url) = registry_url() else {
        return eprintln!("KAF_TEST_SCHEMA_REGISTRY not set; skipping");
    };
    let guard = Cleanup::registry_only(&url);
    let (ctx, mut rx, r) = registry_ctx(&url);
    let p = unique("gpui-it-sr");
    let avro = guard.subject(format!("{p}-avro"));
    let json = guard.subject(format!("{p}-json"));
    // Cleanup runs in registration order. Delete Order before its Money import.
    let order = guard.subject(format!("{p}-order"));
    let money = guard.subject(format!("{p}-money"));
    for (s, v) in [(&avro, AVRO_V1), (&avro, AVRO_V2), (&avro, AVRO_V3)] {
        r.register(
            &Subject::new(s.clone()),
            &NewSchema::new(SchemaType::Avro, v),
            false,
        )
        .await
        .expect("register avro");
    }
    r.register(
        &Subject::new(json.clone()),
        &NewSchema::new(SchemaType::Json, JSON_SCHEMA),
        false,
    )
    .await
    .expect("register json");
    r.register(
        &Subject::new(money.clone()),
        &NewSchema::new(SchemaType::Protobuf, PROTO_MONEY),
        false,
    )
    .await
    .expect("register money");
    let order_schema = NewSchema {
        schema_type: SchemaType::Protobuf,
        schema: "syntax = \"proto3\";\npackage gpui;\nimport \"money.proto\";\nmessage Order {\n  Money total = 1;\n}\n".into(),
        references: vec![Reference { name: "money.proto".into(), subject: money.clone(), version: 1 }],
        ..Default::default()
    };
    r.register(&Subject::new(order.clone()), &order_schema, false)
        .await
        .expect("register protobuf with reference");
    // Order remains pinned to Money v1 even when a new writer is registered.
    let money_v2 = PROTO_MONEY.replace('}', "  int32 nanos = 3;\n}");
    r.register(
        &Subject::new(money.clone()),
        &NewSchema::new(SchemaType::Protobuf, money_v2),
        false,
    )
    .await
    .expect("register money v2");
    // Soft-delete avro v2.
    r.delete_version(&Subject::new(avro.clone()), Version::Number(2), false)
        .await
        .expect("soft delete v2");

    // The list contains them, with type, latest version, id and reference counts after enrichment.
    let snap = subjects(&ctx, &mut rx, None).await.expect("list");
    for s in [&avro, &json, &money, &order] {
        assert!(snap.subjects.contains(s), "{s} missing");
    }
    assert!(snap.compatibility.is_some() && snap.mode.is_some());
    assert!(
        snap.contexts.contains(&".".to_string()),
        "{:?}",
        snap.contexts
    );
    admin::enrich_subjects(
        ctx.clone(),
        vec![
            avro.clone(),
            json.clone(),
            money.clone(),
            order.clone(),
            "does-not-exist".into(),
        ],
        9,
    )
    .await;
    let Msg::SubjectInfos {
        infos, generation, ..
    } = next_msg(&mut rx).await
    else {
        unreachable!()
    };
    assert_eq!(generation, 9);
    let info = |n: &str| {
        infos
            .iter()
            .find(|(k, _)| k == n)
            .map(|(_, i)| i.clone())
            .unwrap_or_else(|| panic!("no info for {n}"))
    };
    assert_eq!(info(&avro).format, "avro");
    assert_eq!(info(&avro).latest, 3);
    assert_eq!(info(&json).format, "json");
    assert_eq!(info(&money).format, "protobuf");
    assert_eq!(info(&order).references, 1);
    assert!(
        infos.iter().all(|(k, _)| k != "does-not-exist"),
        "unknown subjects are skipped, not fatal"
    );

    // Detail without deleted versions: v1 and v3.
    let d = subject_detail(&ctx, &mut rx, &avro, false)
        .await
        .expect("avro detail");
    assert_eq!(
        d.versions.iter().map(|v| v.version).collect::<Vec<_>>(),
        [1, 3]
    );
    assert!(d.versions.iter().all(|v| !v.deleted && v.format == "avro"));
    assert_eq!(d.previous(1).unwrap().version, 1);
    assert!(d.compatibility.is_some());
    // With deleted versions: v2 shows up flagged and carries its schema.
    let d = subject_detail(&ctx, &mut rx, &avro, true)
        .await
        .expect("avro detail with deleted");
    assert_eq!(
        d.versions
            .iter()
            .map(|v| (v.version, v.deleted))
            .collect::<Vec<_>>(),
        [(1, false), (2, true), (3, false)]
    );
    assert!(d.versions[1].schema.contains("\"b\""));
    assert_eq!(d.previous(2).unwrap().version, 2);
    // Protobuf with a reference: shown, and the base knows who references it.
    let d = subject_detail(&ctx, &mut rx, &order, false)
        .await
        .expect("order detail");
    assert_eq!(
        d.versions[0].references,
        vec![("money.proto".to_string(), money.clone(), 1)]
    );
    assert!(d.versions[0].schema.contains("import \"money.proto\""));
    let order_id = d.versions[0].id;
    let d = subject_detail(&ctx, &mut rx, &money, false)
        .await
        .expect("money detail");
    assert_eq!(d.versions.len(), 2);
    assert_eq!(d.versions[0].referenced_by, ReverseReferences::Unrequested);
    assert_eq!(
        d.versions[1].referenced_by,
        ReverseReferences::Loaded(Ok(vec![]))
    );
    admin::referenced_by(ctx.clone(), 3, money.clone(), 1).await;
    let Msg::ReferencedBy {
        req: 3,
        version: 1,
        result,
        ..
    } = next_msg(&mut rx).await
    else {
        panic!("expected incoming IDs for Money v1");
    };
    assert_eq!(result.unwrap(), [order_id]);
    // An own compatibility level is reported as such.
    r.set_compatibility_level(Some(&Subject::new(json.clone())), "NONE")
        .await
        .expect("set level");
    let d = subject_detail(&ctx, &mut rx, &json, false)
        .await
        .expect("json detail");
    assert_eq!(d.compatibility.as_deref(), Some("NONE"));
    assert!(d.compatibility_own);
    // Confluent now returns 40401 on the active list, but the subject and
    // all three writers remain available to a Show deleted refresh.
    r.delete_subject(&Subject::new(avro.clone()), false)
        .await
        .expect("soft-delete all");
    let history = subject_detail(&ctx, &mut rx, &avro, true)
        .await
        .expect("fully deleted history");
    assert_eq!(
        history
            .versions
            .iter()
            .map(|v| (v.version, v.deleted))
            .collect::<Vec<_>>(),
        [(1, true), (2, true), (3, true)]
    );
    assert_eq!(history.previous(2).unwrap().version, 2);
    // Unknown subject: an actionable failure, not a panic.
    let err = subject_detail(&ctx, &mut rx, "gpui-it-sr-does-not-exist", false)
        .await
        .expect_err("404");
    assert!(!err.message.is_empty());

    drop(guard);
    let remaining = r.subjects(None, true).await.expect("list after cleanup");
    for subject in [avro, json, order, money] {
        assert!(!remaining.contains(&subject), "cleanup left {subject}");
    }
}

/// Thousands of subjects: listing is one request, enrichment streams in chunks and is complete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registry_with_thousands_of_subjects() {
    let Some(url) = registry_url() else {
        return eprintln!("KAF_TEST_SCHEMA_REGISTRY not set; skipping");
    };
    let guard = Cleanup::registry_only(&url);
    let (ctx, mut rx, r) = registry_ctx(&url);
    let p = unique("gpui-it-many");
    const N: usize = 1200;
    let names: Vec<String> = (0..N)
        .map(|i| guard.subject(format!("{p}-{i:05}-value")))
        .collect();
    let t = Instant::now();
    let mut handles = Vec::new();
    for chunk in names.chunks(N / 12) {
        let chunk = chunk.to_vec();
        let r = r.clone();
        handles.push(tokio::spawn(async move {
            for (i, n) in chunk.iter().enumerate() {
                let schema = format!(r#"{{"type":"record","name":"R{i}","namespace":"gpui.many","fields":[{{"name":"f","type":"string"}}]}}"#);
                r.register(&Subject::new(n.clone()), &NewSchema::new(SchemaType::Avro, schema), false).await.expect("register");
            }
        }));
    }
    for h in handles {
        h.await.unwrap();
    }
    eprintln!("registered {N} subjects in {:?}", t.elapsed());
    let t = Instant::now();
    let snap = subjects(&ctx, &mut rx, None).await.expect("list");
    let ours: Vec<String> = snap
        .subjects
        .iter()
        .filter(|s| s.starts_with(&p))
        .cloned()
        .collect();
    eprintln!(
        "listed {} subjects ({} ours) in {:?}",
        snap.subjects.len(),
        ours.len(),
        t.elapsed()
    );
    assert_eq!(ours.len(), N);
    let t = Instant::now();
    admin::enrich_subjects(ctx.clone(), ours.clone(), 1).await;
    let mut got = 0;
    while got < N {
        let Msg::SubjectInfos { infos, .. } = next_msg(&mut rx).await else {
            unreachable!()
        };
        assert!(
            infos
                .iter()
                .all(|(_, i)| i.format == "avro" && i.latest == 1)
        );
        got += infos.len();
    }
    eprintln!("enriched {got} subjects in {:?}", t.elapsed());
    assert_eq!(got, N);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registry_down_is_reported_with_hints() {
    let mut cfg = RegistryConfig::new("http://127.0.0.1:1");
    cfg.retries = 0;
    cfg.timeout = Duration::from_secs(2);
    let r = Arc::new(RegistryClient::new(cfg).unwrap());
    let (ctx, mut rx) = ctx_for(None, Some(Ok(r)), false);
    let f = subjects(&ctx, &mut rx, None)
        .await
        .expect_err("nothing listens on port 1");
    assert_eq!(f.kind, FailureKind::Unreachable);
    let history = subject_detail(&ctx, &mut rx, "orders", true)
        .await
        .unwrap_err();
    assert_eq!(history.kind, FailureKind::Unreachable);
    assert!(f.message.contains("cannot reach"), "{}", f.message);
    assert!(
        f.hints.iter().any(|h| h.contains("reachable")),
        "{:?}",
        f.hints
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registry_401_is_an_auth_failure() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let _ = s.read(&mut buf).await;
                let body = r#"{"error_code":40101,"message":"Unauthorized: private-token"}"#;
                let resp = format!(
                    "HTTP/1.1 401 Unauthorized\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s.write_all(resp.as_bytes()).await;
            });
        }
    });
    let mut cfg = RegistryConfig::new(&format!("http://{addr}"));
    cfg.retries = 0;
    let r = Arc::new(RegistryClient::new(cfg).unwrap());
    let (ctx, mut rx) = ctx_for(None, Some(Ok(r)), false);
    let f = subjects(&ctx, &mut rx, None).await.expect_err("401");
    assert_eq!(f.kind, FailureKind::Auth, "{f:?}");
    assert!(f.message.contains("HTTP 401, error 40101"), "{}", f.message);
    assert!(!format!("{f:?}").contains("private-token"));
    assert!(
        f.hints.iter().any(|h| h.contains("credentials")),
        "{:?}",
        f.hints
    );
    // The same failure on the detail path.
    let f = subject_detail(&ctx, &mut rx, "x-value", false)
        .await
        .expect_err("401");
    assert_eq!(f.kind, FailureKind::Auth);
    assert!(!format!("{f:?}").contains("private-token"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_registry_configured_is_not_an_error_state() {
    let (ctx, mut rx) = ctx_for(None, None, false);
    let f = subjects(&ctx, &mut rx, None)
        .await
        .expect_err("not configured");
    assert_eq!(f.kind, FailureKind::NotConfigured);
    assert!(f.hints.iter().any(|h| h.contains("schema-registry-url")));
}

/// Drive the same dispatcher as the desktop, including its probe, profile,
/// channel, encoder and background consumer. No window or GPU required.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Confluent Schema Registry with GUIDs; run in CI"]
async fn gpui_confluent_codec_matrix() {
    use crate::source::Cmd;
    use kaf_core::client::Header;
    use kaf_core::record_codec::InteractiveEncoding;
    use kaf_core::schema_admin::ActionKind;

    let (Some(url), Ok(brokers)) = (registry_url(), std::env::var("KAF_TEST_BROKERS")) else {
        return eprintln!("KAF_TEST_BROKERS and KAF_TEST_SCHEMA_REGISTRY required; skipping");
    };
    let guard = Cleanup::new(&brokers).with_registry(&url);
    let topic = guard.topic(unique("gpui-it-csr"));
    let namespace = topic.replace('-', "_");
    let context = ".gpui";
    let e = env(&brokers).await;
    e.create_topic(&topic, 1).await;
    let registry = RegistryClient::new(RegistryConfig::new(&url)).unwrap();
    let mut worker = worker::start(serde_json::json!({
        "name":"it", "brokers":brokers.split(',').collect::<Vec<_>>(),
        "schema-registry-url":url, "schema-registry":{"context":context}
    }))
    .await;
    assert_eq!(worker.clusters[0].schema_context.as_deref(), Some(context));
    let tx = worker.tx;
    let rx = &mut worker.rx;
    let mut expected = Vec::new();
    for format in [SchemaType::Avro, SchemaType::Json, SchemaType::Protobuf] {
        let mut sides = Vec::new();
        for side in ["Key", "Value"] {
            let name = format!("{topic}-{format}-{side}");
            let subject = Subject::in_context(&name, context);
            let qualified = guard.subject(subject.qualified());
            let schema = match format {
                SchemaType::Avro => {
                    serde_json::json!({"type":"record","name":side,"namespace":namespace,
                    "fields":[{"name":"n","type":"int"}]})
                    .to_string()
                }
                SchemaType::Json => serde_json::json!({"type":"object","title":name,
                    "properties":{"n":{"type":"integer"}},"required":["n"]})
                .to_string(),
                // Nonzero message index, also exercised inside GUID headers (audit C10).
                SchemaType::Protobuf => format!(
                    r#"syntax = "proto3"; package {namespace}; message First {{}} message {side} {{ int32 n = 1; }}"#
                ),
            };
            let id = registry
                .register(&subject, &NewSchema::new(format, schema), false)
                .await
                .unwrap()
                .id;
            let guid = registry
                .version(&subject, Version::Latest, false)
                .await
                .unwrap()
                .guid
                .clone()
                .expect("GUID");
            let message = if format == SchemaType::Protobuf {
                format!("{namespace}.{side}")
            } else {
                String::new()
            };
            sides.push((qualified, id, guid, message));
        }
        if format == SchemaType::Avro {
            let mut action = ActionKind::Lookup.form(None, Some(context));
            action.values[0] = format!("id:{}", sides[0].1);
            tx.send(Cmd::SchemaAction(0, 7, action)).unwrap();
            let Msg::SchemaResult { req: 7, result, .. } = next_msg(rx).await else {
                panic!("expected schema lookup")
            };
            let result = result.unwrap();
            assert!(
                result.contains(&sides[0].2) && result.contains(context),
                "{result}"
            );
        }
        for (placement, source) in [
            ("prefix", "prefix-v0"),
            ("header", "header"),
            ("prefix-guid", "prefix-v1"),
        ] {
            let draft = Produce {
                topic: topic.clone(),
                record: ProduceRecord {
                    key: Some(Bytes::from_static(br#"{"n":11}"#)),
                    value: Some(Bytes::from_static(br#"{"n":22}"#)),
                    headers: vec![Header::new("trace", None)],
                    ..Default::default()
                },
                encoding: InteractiveEncoding {
                    key_schema: format!("{}@1", sides[0].0),
                    value_schema: format!("{topic}-{format}-Value"), // profile context
                    key_proto_type: sides[0].3.clone(),
                    value_proto_type: sides[1].3.clone(),
                    placement: placement.into(),
                    ..Default::default()
                },
            };
            let seq = expected.len() as u64;
            tx.send(Cmd::Produce(0, seq, Box::new(draft))).unwrap();
            let Msg::Produced { req, result, .. } = next_msg(rx).await else {
                panic!("expected Produce")
            };
            assert_eq!(req, seq);
            assert!(result.unwrap().contains(&format!("offset {seq}")));
            expected.push((format, source, sides.clone()));
        }
    }
    tx.send(Cmd::Open {
        session: 11,
        cluster: 0,
        topic: topic.clone(),
        partitions: 1,
        query: crate::source::MessageQuery::from(kaf_core::client::StartOffset::Earliest),
    })
    .unwrap();
    let mut store = crate::store::Store::default();
    // Re-encode one complete set through Produce copy. The worker regenerates
    // both binary schema headers and keeps the selected Protobuf type.
    let n = expected.len();
    let mut sent = 0;
    let mut acked = 0;
    while store.len() < 2 * n || acked < n {
        match next_msg(rx).await {
            Msg::Records { session: 11, batch } => store.append(batch),
            Msg::Loaded { .. } => (),
            Msg::Produced { result, .. } => {
                result.unwrap();
                acked += 1;
            }
            Msg::StreamError { error, .. } => panic!("stream: {error}"),
            _ => panic!("unexpected worker reply"),
        }
        if store.len() >= n && sent == acked && sent < n {
            let draft = Produce::copy(topic.clone(), store.get(sent).unwrap()).unwrap();
            assert_eq!(draft.record.headers, [Header::new("trace", None)]);
            assert_eq!(
                draft.encoding.schema_headers.len(),
                if expected[sent].1 == "header" { 2 } else { 0 }
            );
            tx.send(Cmd::Produce(0, (n + sent) as u64, Box::new(draft)))
                .unwrap();
            sent += 1;
        }
    }
    tx.send(Cmd::Close).unwrap();
    for ix in 0..2 * n {
        let r = store.get(ix).unwrap();
        let (format, source, sides) = &expected[ix % n];
        assert_eq!(r.meta.offset, ix as i64);
        assert_eq!(r.key.unwrap(), br#"{"n":11}"#);
        assert_eq!(r.value.unwrap(), br#"{"n":22}"#);
        for (chip, (subject, id, guid, message)) in [&r.meta.key_chip, &r.meta.value_chip]
            .into_iter()
            .zip(sides)
        {
            let chip = chip.as_ref().unwrap();
            assert_eq!(chip.format, format.as_str());
            assert_eq!(chip.source.as_deref(), Some(*source));
            assert_eq!(chip.context.as_deref(), Some(context));
            assert_eq!(chip.guid.as_ref(), Some(guid));
            if *source == "prefix-v0" {
                assert_eq!(chip.id, Some(i64::from(*id)));
                assert_eq!(chip.subject.as_ref(), Some(subject));
                assert_eq!(chip.version, Some(1));
            } else {
                // Confluent 8.4.1's global GUID endpoint provides no context-local ID.
                assert_eq!(
                    (chip.id, chip.subject.as_ref(), chip.version),
                    (None, None, None)
                );
            }
            assert_eq!(chip.message_type.as_deref().unwrap_or_default(), message);
        }
    }
}

/// Consuming a topic whose values were produced with the registry's wire format shows schema chips.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn records_carry_schema_chips() {
    let (Some(url), Ok(brokers)) = (
        registry_url(),
        std::env::var("KAF_TEST_REDPANDA_BROKERS").or_else(|_| std::env::var("KAF_TEST_BROKERS")),
    ) else {
        return eprintln!("needs a registry and brokers; skipping");
    };
    let e = env(&brokers).await;
    let guard = Cleanup::new(&brokers).with_registry(&url);
    let topic = guard.topic(unique("gpui-it-chip"));
    e.create_topic(&topic, 1).await;
    let r = Arc::new(RegistryClient::new(RegistryConfig::new(&url)).unwrap());
    let subject = format!("{topic}-value");
    let reg = r.register(&Subject::new(subject.clone()), &NewSchema::new(SchemaType::Avro, r#"{"type":"record","name":"C","namespace":"gpui","fields":[{"name":"n","type":"long"}]}"#), false).await.expect("register");
    // Confluent wire format: 0x00, 4-byte big-endian schema id, Avro binary (zigzag long 21 = 0x2a).
    let mut value = vec![0u8];
    value.extend_from_slice(&reg.id.to_be_bytes());
    value.push(0x2a);
    let p = e
        .client
        .producer(&ProducerOptions::default())
        .await
        .unwrap();
    p.enqueue(
        &topic,
        ProduceRecord {
            value: Some(Bytes::from(value)),
            ..Default::default()
        },
    )
    .await
    .unwrap()
    .await
    .unwrap();
    p.flush().await.unwrap();
    // Run the app's stream and look at what it buffers.
    let (tx, mut rx) = mpsc::channel(64);
    let task = tokio::spawn(crate::source::kafka_stream_for_test(
        7,
        e.client.clone(),
        Some(r),
        topic.clone(),
        tx,
    ));
    let mut found = None;
    let end = Instant::now() + Duration::from_secs(30);
    while found.is_none() && Instant::now() < end {
        if let Ok(Some(Msg::Records { batch, .. })) =
            tokio::time::timeout(Duration::from_secs(5), rx.recv()).await
        {
            found = batch
                .recs
                .into_iter()
                .find(|r| r.value_chip.is_some())
                .map(|r| {
                    (
                        r.value_chip.clone().unwrap(),
                        batch.arena.clone(),
                        r.val_off,
                        r.val_len,
                    )
                });
        }
    }
    task.abort();
    let (chip, arena, off, len) = found.expect("a record with a schema chip");
    assert_eq!(chip.format, "avro");
    assert_eq!(chip.id, Some(i64::from(reg.id)));
    let text = String::from_utf8_lossy(&arena[off as usize..(off + len) as usize]).to_string();
    assert!(text.contains("21"), "decoded value is JSON: {text}");
    let _ = ConsumeOptions {
        topic,
        partitions: None,
        start: StartOffset::Earliest,
        follow: false,
        read_committed: false,
    };
}

/// A one-trick HTTP server: answers every request with `status` and `body`.
async fn fake_registry(status: &'static str, body: &'static str) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let _ = s.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = s.write_all(resp.as_bytes()).await;
            });
        }
    });
    format!("http://{addr}")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registry_503_is_a_server_error_not_unreachable() {
    let url = fake_registry(
        "503 Service Unavailable",
        r#"{"error_code":50003,"message":"Error while forwarding request to the primary"}"#,
    )
    .await;
    let mut cfg = RegistryConfig::new(&url);
    cfg.retries = 0;
    let (ctx, mut rx) = ctx_for(
        None,
        Some(Ok(Arc::new(RegistryClient::new(cfg).unwrap()))),
        false,
    );
    let f = subjects(&ctx, &mut rx, None).await.expect_err("503");
    assert_eq!(f.kind, FailureKind::Server, "{f:?}");
    assert!(f.message.contains("503"), "{}", f.message);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registry_garbage_body_is_an_invalid_response() {
    let url = fake_registry("200 OK", "<html><body>Log in: private-token</body></html>").await;
    let mut cfg = RegistryConfig::new(&url);
    cfg.retries = 0;
    let (ctx, mut rx) = ctx_for(
        None,
        Some(Ok(Arc::new(RegistryClient::new(cfg).unwrap()))),
        false,
    );
    let f = subjects(&ctx, &mut rx, None).await.expect_err("garbage");
    assert_eq!(f.kind, FailureKind::Invalid, "{f:?}");
    assert!(!format!("{f:?}").contains("private-token"));
    assert!(
        f.hints.iter().any(|h| h.contains("Schema Registry")),
        "{:?}",
        f.hints
    );
}
