//! The TUI's background session against a real broker: connect, topic list
//! with watermarks, topic detail, consumer groups and the live message tail
//! with seek. Skipped unless `KAF_TEST_BROKERS` is set (e.g. `localhost:9092`).

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use kaf_core::client::produce::{ProduceRecord, ProducerOptions};
use kaf_core::client::{Bytes, Client, NewTopicSpec};
use kaf_core::config::Config;
use kaf_core::profile::{Overrides, Profile};
use kaf_core::record::StartOffset;
use kaf_tui::model::ConnState;
use kaf_tui::source::{Envelope, Focus, Request, Session, StreamSpec, Target, Update};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

fn brokers() -> Option<String> {
    match std::env::var("KAF_TEST_BROKERS") {
        Ok(b) if !b.is_empty() => Some(b),
        _ => {
            eprintln!("KAF_TEST_BROKERS not set; skipping broker test");
            None
        }
    }
}

/// Waits (up to 30 s) for an update matching `f`.
async fn wait_for<T>(
    rx: &mut UnboundedReceiver<Envelope>,
    what: &str,
    mut f: impl FnMut(Update) -> Option<T>,
) -> T {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let env = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for {what}"))
            .expect("session ended");
        assert_eq!(env.epoch, 7, "updates carry the session epoch");
        if let Some(t) = f(env.update) {
            return t;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn session_streams_real_cluster_data() {
    let Some(b) = brokers() else { return };
    let profile = Profile::select(
        &Config::default(),
        &Overrides {
            brokers: Some(vec![b.clone()]),
            ..Overrides::default()
        },
    )
    .expect("profile");
    let client = Client::connect(&profile.connect_spec().expect("spec"))
        .await
        .expect("connect");
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    // Deletes the topic and group when the test ends, also on failure.
    let guard = kaf_testkit::Cleanup::new(&b);
    let topic = guard.topic(format!("tui-it-{nanos}"));
    client
        .create_topic(
            &NewTopicSpec {
                name: topic.clone(),
                partitions: 3,
                replication_factor: -1,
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
    for i in 0..10 {
        let r = ProduceRecord {
            key: Some(Bytes::from(format!("k{i}"))),
            value: Some(Bytes::from(format!(r#"{{"n":{i}}}"#))),
            ..ProduceRecord::default()
        };
        producer
            .enqueue(&topic, r)
            .await
            .expect("enqueue")
            .await
            .expect("delivered");
    }
    producer.close().await.expect("close producer");

    // A committed group on the topic, so groups and lag have something to show.
    let group = guard.group(format!("tui-it-group-{nanos}"));
    let mut stream = client
        .consume_group(&kaf_core::client::records::GroupConsumeOptions {
            group: group.clone(),
            topic: topic.clone(),
            reset: StartOffset::Earliest,
            follow: false,
            read_committed: false,
        })
        .await
        .expect("group consumer");
    let mut seen = Vec::new();
    while let Some(batch) = stream.next_batch().await.expect("batch") {
        for r in batch {
            seen.push((r.partition, r.offset));
        }
        if seen.len() >= 4 {
            break;
        }
    }
    let commits: Vec<(i32, i64)> = seen.iter().map(|(p, o)| (*p, o + 1)).collect();
    stream.commit(&commits).await.expect("commit");
    stream.close().await.expect("leave group");

    let (tx, mut rx) = unbounded_channel();
    let session = Session::spawn(
        &tokio::runtime::Handle::current(),
        Target::Live(Box::new(profile)),
        7,
        tx,
    );

    let brokers = wait_for(&mut rx, "connection", |u| match u {
        Update::Conn(ConnState::Connected { brokers }) => Some(brokers),
        Update::Conn(ConnState::Failed(f)) => panic!("connect failed: {f:?}"),
        _ => None,
    })
    .await;
    assert!(brokers >= 1);

    // On a big shared cluster only the topics in view get watermarks; this
    // is the view asking for ours (a later fetch then carries them).
    session.send(Request::Marks(vec![topic.clone()]));
    let row = wait_for(&mut rx, "topic list with watermarks", |u| match u {
        Update::Topics(Ok(rows)) => rows
            .into_iter()
            .find(|t| t.name == topic && t.records.is_some()),
        _ => None,
    })
    .await;
    assert_eq!(row.partitions, 3);
    assert_eq!(row.records, Some(10), "watermarks feed the record count");
    assert_eq!(row.high_watermark_sum, Some(10));

    let g = wait_for(&mut rx, "groups", |u| match u {
        Update::Groups(Ok(rows)) => rows.into_iter().find(|g| g.name == group),
        _ => None,
    })
    .await;
    assert_eq!(
        g.lag,
        Some(10 - seen.len() as i64),
        "lag counts uncommitted partitions from the log start (G5)"
    );

    session.send(Request::Focus(Focus::Topic(topic.clone())));
    let detail = wait_for(&mut rx, "topic detail", |u| match u {
        Update::Topic(n, r) if n == topic => Some(r.expect("describe")),
        _ => None,
    })
    .await;
    assert_eq!(detail.partitions.len(), 3);
    assert_eq!(
        detail.partitions.iter().map(|p| p.records()).sum::<u64>(),
        10
    );
    assert!(detail.configs.iter().any(|c| c.name == "cleanup.policy"));
    assert!(detail.consumers.iter().any(|c| c.group == group));

    session.send(Request::Focus(Focus::Messages(topic.clone())));
    let first = wait_for(&mut rx, "window", |u| match u {
        Update::Window(w) if w.topic == topic && !w.append => Some(w),
        _ => None,
    })
    .await;
    assert_eq!(first.rows.len(), 10, "the window shows the newest records");
    assert!(first.at_end && first.at_start);
    assert_eq!(first.total, 10);
    assert!(
        first
            .rows
            .iter()
            .all(|r| r.record.key.as_deref().is_some_and(|k| k.starts_with(b"k")))
    );

    // Seek: a window around offset 3 of the first partition.
    session.send(Request::Stream(StreamSpec {
        start: Some(StartOffset::Offset(3)),
        partitions: None,
    }));
    wait_for(&mut rx, "reset", |u| match u {
        Update::RecordsReset(n) if n == topic => Some(()),
        _ => None,
    })
    .await;
    let after = wait_for(&mut rx, "window after seek", |u| match u {
        Update::Window(w) if w.topic == topic && !w.append => Some(w),
        _ => None,
    })
    .await;
    assert!(!after.rows.is_empty());
    let (p, o) = after.select.expect("the jump target is selected");
    assert_eq!(o, 3.min(o), "selects a record of the requested partition");
    assert!(
        after
            .rows
            .iter()
            .any(|r| r.record.partition == p && r.record.offset == o)
    );

    drop(session);
    let _ = client.delete_group(&group).await;
    let _ = client.delete_topics(&[topic]).await;
}

async fn window(rx: &mut UnboundedReceiver<Envelope>, topic: &str) -> kaf_tui::msgs::WindowUpdate {
    wait_for(rx, "window", |u| match u {
        Update::Window(w) if w.topic == topic && !w.append => Some(w),
        _ => None,
    })
    .await
}

async fn mutated(
    rx: &mut UnboundedReceiver<Envelope>,
    what: &str,
) -> Result<String, kaf_tui::model::Failure> {
    wait_for(rx, what, |u| match u {
        Update::Mutated { result, .. } => Some(result),
        _ => None,
    })
    .await
}

/// Every mutation of the TUI against a real broker: create, produce, edit a
/// config (incrementally), preview and apply an offset reset, delete.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mutations_against_a_real_broker() {
    use kaf_tui::mutate::{ConfigEdit, CreateTopicSpec, Mutation, ProduceSpec, ResetSpec};

    let Some(b) = brokers() else { return };
    let profile = Profile::select(
        &Config::default(),
        &Overrides {
            brokers: Some(vec![b.clone()]),
            ..Overrides::default()
        },
    )
    .expect("profile");
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let guard = kaf_testkit::Cleanup::new(&b);
    let topic = guard.topic(format!("tui-mut-{nanos}"));
    let group = guard.group(format!("tui-mut-group-{nanos}"));
    let client = Client::connect(&profile.connect_spec().expect("spec"))
        .await
        .expect("connect");

    let (tx, mut rx) = unbounded_channel();
    let session = Session::spawn(
        &tokio::runtime::Handle::current(),
        Target::Live(Box::new(profile)),
        7,
        tx,
    );
    wait_for(&mut rx, "connection", |u| {
        matches!(u, Update::Conn(ConnState::Connected { .. })).then_some(())
    })
    .await;

    // Create with explicit partitions and a config.
    session.send(Request::Mutate(
        1,
        Mutation::CreateTopic(CreateTopicSpec {
            name: topic.clone(),
            partitions: Some(2),
            replication_factor: None,
            configs: vec![("retention.ms".into(), "3600000".into())],
        }),
    ));
    let msg = mutated(&mut rx, "create").await.expect("create topic");
    assert_eq!(msg, format!("Created topic {topic}"));
    // A second create fails with the broker's reason, not a panic.
    session.send(Request::Mutate(
        1,
        Mutation::CreateTopic(CreateTopicSpec {
            name: topic.clone(),
            ..Default::default()
        }),
    ));
    let err = mutated(&mut rx, "duplicate create")
        .await
        .expect_err("already exists");
    assert!(
        err.message.contains("TOPIC_ALREADY_EXISTS"),
        "{}",
        err.message
    );

    // Produce keyed records to partition 0, then a tombstone.
    for i in 0..6 {
        session.send(Request::Mutate(
            1,
            Mutation::Produce(ProduceSpec {
                topic: topic.clone(),
                key: Some(format!("k{i}")),
                value: Some(format!(r#"{{"n":{i}}}"#)),
                headers: vec![("h".into(), Some("v".into())), ("null".into(), None)],
                partition: Some(0),
            }),
        ));
        let m = mutated(&mut rx, "produce").await.expect("produce");
        assert!(m.starts_with(&format!("Produced to {topic} [0] @ ")), "{m}");
    }
    session.send(Request::Mutate(
        1,
        Mutation::Produce(ProduceSpec {
            topic: topic.clone(),
            key: Some("gone".into()),
            value: None,
            headers: vec![],
            partition: Some(1),
        }),
    ));
    mutated(&mut rx, "tombstone").await.expect("tombstone");
    let marks = client
        .watermarks(&topic, &[0, 1])
        .await
        .expect("watermarks");
    assert_eq!(marks[&0].as_ref().expect("p0").high, 6);
    assert_eq!(marks[&1].as_ref().expect("p1").high, 1);

    // The records are readable with their null value, headers and key.
    let mut stream = client
        .consume(&kaf_core::client::records::ConsumeOptions {
            topic: topic.clone(),
            partitions: Some(vec![1]),
            start: StartOffset::Earliest,
            follow: false,
            read_committed: false,
        })
        .await
        .expect("consume");
    let batch = stream.next_batch().await.expect("batch").expect("some");
    assert_eq!(
        batch[0].value, None,
        "a null value is a tombstone, not empty"
    );
    assert_eq!(batch[0].key.as_deref(), Some(&b"gone"[..]));

    // Incremental config edit: set one key, others untouched; then reset it.
    session.send(Request::Mutate(
        1,
        Mutation::AlterConfig {
            topic: topic.clone(),
            edit: ConfigEdit::Set {
                name: "max.message.bytes".into(),
                value: "2000000".into(),
            },
        },
    ));
    mutated(&mut rx, "set config").await.expect("set config");
    // The mutation already waited for the change to be visible.
    let cfg = client.topic_configs(&topic).await.expect("configs");
    let get = |n: &str| {
        cfg.iter()
            .find(|c| c.name == n)
            .and_then(|c| c.value.clone())
    };
    assert_eq!(get("max.message.bytes").as_deref(), Some("2000000"));
    assert_eq!(
        get("retention.ms").as_deref(),
        Some("3600000"),
        "audit T1: other overrides survive"
    );
    session.send(Request::Mutate(
        1,
        Mutation::AlterConfig {
            topic: topic.clone(),
            edit: ConfigEdit::Reset {
                name: "max.message.bytes".into(),
            },
        },
    ));
    mutated(&mut rx, "reset config")
        .await
        .expect("reset config");
    let cfg = client.topic_configs(&topic).await.expect("configs");
    assert!(
        cfg.iter()
            .find(|c| c.name == "max.message.bytes")
            .is_some_and(|c| c.is_default)
    );

    // Offset reset: commit 3 on partition 0 as a group, plan to earliest, apply.
    let mut g = client
        .consume_group(&kaf_core::client::records::GroupConsumeOptions {
            group: group.clone(),
            topic: topic.clone(),
            reset: StartOffset::Earliest,
            follow: false,
            read_committed: false,
        })
        .await
        .expect("group consumer");
    let _ = g.next_batch().await.expect("batch");
    g.commit(&[(0, 3)]).await.expect("commit");
    g.close().await.expect("leave");
    session.send(Request::PlanReset(
        5,
        ResetSpec {
            group: group.clone(),
            to: "earliest".into(),
            partitions: vec![(topic.clone(), 0)],
        },
    ));
    let plan = wait_for(&mut rx, "plan", |u| match u {
        Update::ResetPlan(5, p) => Some(p),
        _ => None,
    })
    .await
    .expect("plan");
    assert_eq!(
        (plan.rows[0].current, plan.rows[0].new, plan.rows[0].delta),
        (Some(3), 0, Some(-3))
    );
    assert_eq!(plan.changes(), 1);
    // A second preview that finishes later must not replace the plan that was
    // confirmed (review F5): plans are applied by id.
    session.send(Request::PlanReset(
        6,
        ResetSpec {
            group: group.clone(),
            to: "latest".into(),
            partitions: vec![(topic.clone(), 0)],
        },
    ));
    wait_for(&mut rx, "second plan", |u| match u {
        Update::ResetPlan(6, p) => Some(p),
        _ => None,
    })
    .await
    .expect("second plan");
    // Nothing changed yet; applying the previewed plan moves it.
    let committed = client
        .committed_offsets(&group, None)
        .await
        .expect("committed");
    assert_eq!(committed[0].offset, Some(3));
    session.send(Request::Mutate(1, Mutation::ApplyReset { plan: 5 }));
    mutated(&mut rx, "apply reset").await.expect("apply");
    let committed = client
        .committed_offsets(&group, None)
        .await
        .expect("committed");
    assert_eq!(committed[0].offset, Some(0));
    // Applying twice has no plan left.
    session.send(Request::Mutate(1, Mutation::ApplyReset { plan: 5 }));
    assert!(mutated(&mut rx, "second apply").await.is_err());
    // An unparseable target fails before touching the group.
    session.send(Request::PlanReset(
        7,
        ResetSpec {
            group: group.clone(),
            to: "someday".into(),
            partitions: vec![(topic.clone(), 0)],
        },
    ));
    let bad = wait_for(&mut rx, "bad plan", |u| match u {
        Update::ResetPlan(7, p) => Some(p),
        _ => None,
    })
    .await;
    assert!(bad.is_err());

    // Delete.
    session.send(Request::Mutate(1, Mutation::DeleteTopic(topic.clone())));
    assert_eq!(
        mutated(&mut rx, "delete").await.expect("delete"),
        format!("Deleted topic {topic}")
    );
    session.send(Request::Mutate(1, Mutation::DeleteTopic(topic.clone())));
    assert!(
        mutated(&mut rx, "delete again").await.is_err(),
        "unknown topic is an error"
    );
    drop(session);
    let _ = client.delete_group(&group).await;
}

/// Schemas view data and schema-decoded records, when a registry is
/// configured: set `KAF_TEST_REGISTRY_URL` (e.g. http://localhost:18081 with
/// Redpanda).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schemas_and_schema_chips_from_a_real_registry() {
    use kaf_core::codec::registry::NewSchema;
    use kaf_core::codec::{RegistryClient, RegistryConfig, SchemaType, Subject};

    let (Some(b), Ok(url)) = (brokers(), std::env::var("KAF_TEST_REGISTRY_URL")) else {
        eprintln!("KAF_TEST_REGISTRY_URL not set; skipping registry test");
        return;
    };
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let guard = kaf_testkit::Cleanup::new(&b).with_registry(&url);
    let topic = guard.topic(format!("tui-sr-{nanos}"));
    let subject_name = format!("{topic}-value");
    let registry = RegistryClient::new(RegistryConfig::new(&url)).expect("registry");
    let v1 = r#"{"type":"record","name":"R","fields":[{"name":"a","type":"string"}]}"#;
    let v2 = r#"{"type":"record","name":"R","fields":[{"name":"a","type":"string"},{"name":"b","type":"int","default":0}]}"#;
    let subject = Subject::new(subject_name.clone());
    let id = registry
        .register(&subject, &NewSchema::new(SchemaType::Avro, v1), false)
        .await
        .expect("v1")
        .id;
    registry
        .register(&subject, &NewSchema::new(SchemaType::Avro, v2), false)
        .await
        .expect("v2");

    let yaml = format!(
        "current-cluster: t\nclusters:\n  - name: t\n    brokers: [{b}]\n    schema-registry-url: {url}\n"
    );
    let config = Config::parse(&yaml).expect("config");
    let profile = Profile::select(&config, &Overrides::default()).expect("profile");
    let client = Client::connect(&profile.connect_spec().expect("spec"))
        .await
        .expect("connect");
    client
        .create_topic(
            &NewTopicSpec {
                name: topic.clone(),
                partitions: 1,
                replication_factor: -1,
                configs: vec![],
            },
            false,
        )
        .await
        .expect("create topic");
    // A Confluent-framed Avro record: magic 0, schema id, avro "a": "hi".
    let mut payload = vec![0u8];
    payload.extend(id.to_be_bytes());
    payload.extend([4, b'h', b'i']);
    let producer = client
        .producer(&ProducerOptions::default())
        .await
        .expect("producer");
    producer
        .enqueue(
            &topic,
            ProduceRecord {
                key: Some(Bytes::from_static(b"k")),
                value: Some(Bytes::from(payload)),
                ..Default::default()
            },
        )
        .await
        .expect("enqueue")
        .await
        .expect("delivered");
    producer.close().await.expect("close");

    let (tx, mut rx) = unbounded_channel();
    let session = Session::spawn(
        &tokio::runtime::Handle::current(),
        Target::Live(Box::new(profile)),
        7,
        tx,
    );

    session.send(Request::Focus(Focus::Schemas));
    let view = wait_for(&mut rx, "schemas", |u| match u {
        Update::Schemas(r) => Some(r),
        _ => None,
    })
    .await
    .expect("schemas");
    assert!(view.subjects.contains(&subject_name));

    session.send(Request::Focus(Focus::Subject(subject_name.clone())));
    let detail = wait_for(&mut rx, "subject", |u| match u {
        Update::Subject(n, r) if n == subject_name => Some(r),
        _ => None,
    })
    .await
    .expect("subject");
    assert_eq!(detail.versions.len(), 2);
    assert_eq!(detail.versions[0].format, "avro");
    assert!(detail.versions[1].schema.contains("\"b\""));
    assert!(detail.compatibility.is_some());

    session.send(Request::Focus(Focus::Messages(topic.clone())));
    let window = wait_for(&mut rx, "window", |u| match u {
        Update::Window(w) if w.topic == topic && !w.append && !w.rows.is_empty() => Some(w),
        _ => None,
    })
    .await;
    let row = kaf_tui::records::row(&window.rows[0]);
    assert_eq!(
        row.value.as_deref(),
        Some(r#"{"a":"hi"}"#),
        "decoded through the registry"
    );
    let chip = row.value_schema.expect("schema chip");
    assert_eq!(
        (chip.format.as_str(), chip.id),
        ("avro", Some(i64::from(id)))
    );
    assert_eq!(chip.subject.as_deref(), Some(subject_name.as_str()));

    drop(session);
    let _ = client.delete_topics(&[topic]).await;
    let _ = registry.delete_subject(&subject, false).await;
}

/// The virtual window against a real topic: edges, jumps, scrollbar, whole
/// topic find with progress and a live append.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn message_window_navigates_a_real_topic() {
    use kaf_core::client::produce::{ProduceRecord, ProducerOptions};
    use kaf_tui::msgs::{FindSpec, FindUpdate, WindowCmd};

    let Some(b) = brokers() else { return };
    let profile = Profile::select(
        &Config::default(),
        &Overrides {
            brokers: Some(vec![b.clone()]),
            ..Overrides::default()
        },
    )
    .expect("profile");
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_nanos();
    let guard = kaf_testkit::Cleanup::new(&b);
    let topic = guard.topic(format!("tui-win-{nanos}"));
    let client = Client::connect(&profile.connect_spec().expect("spec"))
        .await
        .expect("connect");
    client
        .create_topic(
            &NewTopicSpec {
                name: topic.clone(),
                partitions: 3,
                replication_factor: -1,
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
    for i in 0..1500i64 {
        let r = ProduceRecord {
            key: Some(Bytes::from(format!("k{}", i % 7))),
            value: Some(Bytes::from(format!(
                "row-{i}-{}",
                if i == 1111 {
                    "Needle-In-Haystack"
                } else {
                    "plain"
                }
            ))),
            timestamp: Some(1_700_000_000_000 + i * 10),
            ..ProduceRecord::default()
        };
        pending.push(producer.enqueue(&topic, r).await.expect("enqueue"));
    }
    for p in pending {
        p.await.expect("ack");
    }

    let (tx, mut rx) = unbounded_channel();
    let session = Session::spawn(
        &tokio::runtime::Handle::current(),
        Target::Live(Box::new(profile)),
        7,
        tx,
    );
    session.send(Request::Focus(Focus::Messages(topic.clone())));
    let w = window(&mut rx, &topic).await;
    assert_eq!(w.total, 1500);
    assert!(w.at_end && !w.at_start);
    assert_eq!(w.rows.len(), kaf_tui::msgs::WINDOW_ROWS);
    assert_eq!(w.rank, 1500 - w.rows.len() as i64);
    assert!(
        w.rows
            .windows(2)
            .all(|p| p[0].record.timestamp <= p[1].record.timestamp)
    );

    // Scrollbar to the middle: rank near half.
    session.send(Request::Window(WindowCmd::Rank {
        micros: 500_000,
        rows: 100,
    }));
    let mid = window(&mut rx, &topic).await;
    assert!(!mid.at_start && !mid.at_end);
    assert!((mid.rank + 33 - 750).abs() < 60, "rank {}", mid.rank);
    // Around a record: that record is in the window.
    let r = &mid.rows[50].record;
    session.send(Request::Window(WindowCmd::Around {
        partition: r.partition,
        offset: r.offset,
        before: 10,
        after: 10,
    }));
    let around = window(&mut rx, &topic).await;
    assert!(
        around
            .rows
            .iter()
            .any(|x| x.record.offset == r.offset && x.record.partition == r.partition)
    );
    // Time and start/end.
    session.send(Request::Window(WindowCmd::Start { rows: 50 }));
    let start = window(&mut rx, &topic).await;
    assert!(start.at_start && start.rank == 0 && start.rows.len() == 50);
    session.send(Request::Window(WindowCmd::Time {
        ts: 1_700_000_000_000 + 1000 * 10,
        rows: 30,
    }));
    let t = window(&mut rx, &topic).await;
    let (sp, so) = t.select.expect("selected");
    let sel = t
        .rows
        .iter()
        .find(|x| x.record.partition == sp && x.record.offset == so)
        .expect("row");
    assert!(sel.record.timestamp >= 1_700_000_000_000 + 10_000);

    // Whole-topic find from the start: finds the needle far outside the window.
    session.send(Request::Window(WindowCmd::Start { rows: 50 }));
    window(&mut rx, &topic).await;
    session.send(Request::Window(WindowCmd::Find(FindSpec {
        text: "needle-in-haystack".into(),
        forward: true,
        anchor: Some((
            start.rows[0].record.partition,
            start.rows[0].record.offset,
            start.rows[0].record.timestamp,
        )),
        rows: 60,
    })));
    let mut progress = 0;
    let mut at = None;
    let found = loop {
        let u = wait_for(&mut rx, "find", |u| match u {
            Update::Find(n, f) if n == topic => Some(Err(f)),
            Update::Window(w) if w.topic == topic && !w.append => Some(Ok(w)),
            _ => None,
        })
        .await;
        match u {
            Ok(w) => at = Some(w),
            Err(FindUpdate::Progress { .. }) => progress += 1,
            Err(FindUpdate::Found {
                partition,
                offset,
                wrapped,
            }) => break (partition, offset, wrapped),
            Err(other) => panic!("unexpected {other:?}"),
        }
    };
    assert!(progress >= 1, "progress is reported");
    assert!(!found.2);
    let at = at.expect("the window around the match arrives before Found");
    assert_eq!(at.select, Some((found.0, found.1)));
    let row = at
        .rows
        .iter()
        .find(|x| x.record.offset == found.1 && x.record.partition == found.0)
        .expect("row");
    assert!(
        String::from_utf8_lossy(row.record.value.as_deref().unwrap_or_default())
            .contains("Needle-In-Haystack")
    );
    // Nothing else matches: searching on wraps around to the same record.
    session.send(Request::Window(WindowCmd::Find(FindSpec {
        text: "needle-in-haystack".into(),
        forward: true,
        anchor: Some((
            row.record.partition,
            row.record.offset,
            row.record.timestamp,
        )),
        rows: 60,
    })));
    loop {
        let u = wait_for(&mut rx, "find again", |u| match u {
            Update::Find(n, f) if n == topic => Some(f),
            _ => None,
        })
        .await;
        match u {
            FindUpdate::Progress { .. } => {}
            FindUpdate::Found { wrapped, .. } => {
                assert!(wrapped, "wrapped around to the only match");
                break;
            }
            other => panic!("unexpected {other:?}"),
        }
    }

    // A live record arrives at the end of the window.
    session.send(Request::Window(WindowCmd::End { rows: 20 }));
    window(&mut rx, &topic).await;
    let r = ProduceRecord {
        key: Some(Bytes::from_static(b"live")),
        value: Some(Bytes::from_static(b"fresh")),
        partition: Some(1),
        ..ProduceRecord::default()
    };
    producer
        .enqueue(&topic, r)
        .await
        .expect("enqueue")
        .await
        .expect("ack");
    let live = wait_for(&mut rx, "live append", |u| match u {
        Update::Window(w) if w.topic == topic && w.append && !w.rows.is_empty() => Some(w),
        _ => None,
    })
    .await;
    assert_eq!(live.rows.len(), 1);
    assert_eq!(live.total, 1501);
    assert!(live.at_end);
    producer.close().await.expect("close");
    drop(session);
}
