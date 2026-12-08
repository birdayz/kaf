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
use kaf_tui::source::{Envelope, Focus, Request, Session, Target, Update};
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
            brokers: Some(vec![b]),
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
    let topic = format!("tui-it-{nanos}");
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
    let group = format!("tui-it-group-{nanos}");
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

    let row = wait_for(&mut rx, "topic list", |u| match u {
        Update::Topics(Ok(rows)) => rows.into_iter().find(|t| t.name == topic),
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
    let mut records = Vec::new();
    while records.len() < 10 {
        let batch = wait_for(&mut rx, "records", |u| match u {
            Update::Records(n, r) if n == topic => Some(r.expect("consume")),
            _ => None,
        })
        .await;
        records.extend(batch);
    }
    assert_eq!(records.len(), 10, "the tail shows the newest records");
    assert!(
        records
            .iter()
            .all(|r| r.key.as_deref().is_some_and(|k| k.starts_with('k')))
    );

    session.send(Request::Seek(StartOffset::Offset(3)));
    wait_for(&mut rx, "reset", |u| match u {
        Update::RecordsReset(n) if n == topic => Some(()),
        _ => None,
    })
    .await;
    let mut after = Vec::new();
    while after.is_empty() {
        after = wait_for(&mut rx, "records after seek", |u| match u {
            Update::Records(n, r) if n == topic => Some(r.expect("consume")),
            _ => None,
        })
        .await;
    }
    assert!(
        after.iter().all(|r| r.offset >= 3),
        "seek moved every partition"
    );

    drop(session);
    let _ = client.delete_group(&group).await;
    let _ = client.delete_topics(&[topic]).await;
}
