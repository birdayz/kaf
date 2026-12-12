//! Consumer group operations against a real broker. Set `KAF_TEST_BROKERS`
//! (e.g. `localhost:9092`) to run; skipped otherwise.

use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use kaf_client::{Client, ConnectSpec, Error, LagBasis, OffsetTarget, SecurityProtocol};
use krafka::admin::{CreateTopicsOptions, DeleteTopicsOptions, NewTopic, TopicPartition};
use krafka::consumer::{AutoOffsetReset, Consumer, GroupProtocol, OffsetAndMetadata};

const PARTITIONS: i32 = 3;
const PER_PARTITION: i64 = 10;

fn brokers() -> Option<String> {
    match std::env::var("KAF_TEST_BROKERS") {
        Ok(b) if !b.is_empty() => Some(b),
        _ => {
            eprintln!("KAF_TEST_BROKERS not set; skipping broker test");
            None
        }
    }
}

/// Redpanda 23.1/23.3 (the matrix rows set `KAF_TEST_BROKER_ROW`) answer
/// OffsetDelete with GROUP_SUBSCRIBED_TO_TOPIC for empty admin-only groups
/// that nobody is subscribed to; later versions and Kafka delete the offsets.
fn refuses_offset_delete_of_empty_groups() -> bool {
    matches!(
        std::env::var("KAF_TEST_BROKER_ROW").as_deref(),
        Ok("redpanda-23.1" | "redpanda-23.3")
    )
}

fn unique(prefix: &str) -> String {
    kaf_testkit::unique(&format!("groups-it-{prefix}"))
}

struct Fixture {
    /// Deletes the topic and group when the test ends, also on failure.
    _cleanup: kaf_testkit::Cleanup,
    client: Client,
    kafka: krafka::Kafka,
    topic: String,
    group: String,
}

impl Fixture {
    async fn new(brokers: &str, name: &str) -> Self {
        let spec = ConnectSpec {
            bootstrap: vec![brokers.to_string()],
            client_id: "kaf-groups-test".into(),
            security_protocol: SecurityProtocol::Plaintext,
            tls: None,
            sasl: None,
            timeout: Duration::from_secs(30),
            proxy: None,
        };
        let client = Client::connect(&spec).await.unwrap();
        let kafka = krafka::Kafka::builder(brokers).connect().await.unwrap();
        let cleanup = kaf_testkit::Cleanup::new(brokers);
        let topic = cleanup.topic(unique(name));
        let created = kafka
            .admin()
            .create_topics(
                [NewTopic::new(&topic, PARTITIONS, 1).unwrap()],
                CreateTopicsOptions::default(),
            )
            .await
            .unwrap();
        for r in created.into_values() {
            r.unwrap();
        }
        let producer = kafka.producer().build().await.unwrap();
        for p in 0..PARTITIONS {
            for i in 0..PER_PARTITION {
                let record = krafka::Record::new(&topic, format!("v{i}")).partition(p);
                let _ = producer.send(record).await.unwrap();
            }
        }
        producer.close().await.unwrap();
        let group = cleanup.group(topic.replace("groups-it-", "groups-it-g-"));
        Self {
            _cleanup: cleanup,
            client,
            kafka,
            topic,
            group,
        }
    }

    /// A consumer in the group that owns every partition of the topic.
    async fn join(&self, protocol: GroupProtocol) -> Consumer {
        self.try_join(protocol).await.unwrap()
    }

    /// As [`join`](Self::join), but returns the error of a broker that
    /// doesn't support the group protocol.
    async fn try_join(&self, protocol: GroupProtocol) -> krafka::Result<Consumer> {
        let consumer = self
            .kafka
            .consumer(&self.group)
            .group_protocol(protocol)
            .auto_offset_reset(AutoOffsetReset::Earliest)
            .enable_auto_commit(false)
            .build()
            .await
            .unwrap();
        consumer.subscribe([&self.topic]).await?;
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            consumer.poll(Duration::from_millis(200)).await?;
            let owned = consumer
                .assignment()
                .await
                .get(&self.topic)
                .map_or(0, Vec::len);
            if owned == PARTITIONS as usize {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "consumer never got its assignment"
            );
        }
        Ok(consumer)
    }

    async fn cleanup(self) {
        let _ = self.client.delete_group(&self.group).await;
        let _ = self
            .kafka
            .admin()
            .delete_topics([self.topic.as_str()], DeleteTopicsOptions::default())
            .await;
    }

    fn tp(&self, p: i32) -> TopicPartition {
        TopicPartition::new(&self.topic, p)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn classic_group_lifecycle() {
    let Some(brokers) = brokers() else { return };
    let f = Fixture::new(&brokers, "classic").await;
    let consumer = f.join(GroupProtocol::Classic).await;
    // p0 fully consumed, p1 partly, p2 assigned but never committed.
    consumer
        .commit_offsets([
            (f.tp(0), OffsetAndMetadata::new(PER_PARTITION)),
            (f.tp(1), OffsetAndMetadata::with_metadata(4, "checkpoint")),
        ])
        .await
        .unwrap();

    // Listed by its coordinator, with its type.
    let listed = f.client.list_groups().await.unwrap();
    assert!(listed.failures.is_empty(), "{:?}", listed.failures);
    let g = listed.groups.iter().find(|g| g.name == f.group).unwrap();
    assert_eq!(g.group_type, "classic");
    assert_eq!(g.protocol_type, "consumer");

    // Active group: members with decoded assignments.
    let d = f.client.describe_group(&f.group).await.unwrap();
    assert_eq!(d.state, "Stable");
    assert_eq!(d.members.len(), 1);
    assert_eq!(d.protocol_type.as_deref(), Some("consumer"));
    let assignment = d.members[0].assignment.as_ref().unwrap();
    assert_eq!(assignment[0].topic, f.topic);
    assert_eq!(assignment[0].partitions, vec![0, 1, 2]);

    // Lag: the uncommitted partition lags from the log start (audit G5).
    let lag = f
        .client
        .group_lag(&d, std::slice::from_ref(&f.topic), LagBasis::LastStable)
        .await
        .unwrap();
    let by_p: Vec<_> = lag
        .partitions
        .iter()
        .map(|p| (p.partition, p.committed, p.lag))
        .collect();
    assert_eq!(
        by_p,
        vec![
            (0, Some(10), Some(0)),
            (1, Some(4), Some(6)),
            (2, None, Some(10))
        ]
    );
    assert_eq!(lag.partitions[1].metadata.as_deref(), Some("checkpoint"));
    assert_eq!(lag.total_lag, 16);
    assert!(lag.partitions.iter().all(|p| p.member_id.is_some()));

    // Admin commits are refused while members are active (audit G1).
    let err = f
        .client
        .plan_offset_commit(&f.group, &[(f.topic.clone(), 0, OffsetTarget::Earliest)])
        .await
        .unwrap_err();
    assert_eq!(err.kafka_code(), Some(68), "{err}");

    consumer.close().await.unwrap();

    // A stopped consumer still shows up in topic lag (audit G8).
    let d = f.client.describe_group(&f.group).await.unwrap();
    assert_eq!(d.state, "Empty");
    assert!(d.members.is_empty());
    let tl = f
        .client
        .topic_lag(&f.topic, LagBasis::LastStable)
        .await
        .unwrap();
    let g = tl.groups.iter().find(|g| g.group == f.group).unwrap();
    assert_eq!(g.state.as_deref(), Some("Empty"));
    assert_eq!(g.committed_partitions, 2);
    assert_eq!(g.members, 0);
    assert_eq!(g.lag, 6);

    // Plan and apply an admin commit.
    let future = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
        + 86_400_000;
    let plan = f
        .client
        .plan_offset_commit(
            &f.group,
            &[
                (f.topic.clone(), 0, OffsetTarget::Shift(-3)),
                // audit G3: past the last record ⇒ end offset.
                (f.topic.clone(), 1, OffsetTarget::Timestamp(future)),
                (f.topic.clone(), 2, OffsetTarget::Exact(1_000)),
            ],
        )
        .await
        .unwrap();
    assert_eq!(plan.state.as_deref(), Some("Empty"));
    let planned: Vec<_> = plan
        .offsets
        .iter()
        .map(|o| (o.partition, o.current, o.new, o.delta, o.clamped))
        .collect();
    assert_eq!(
        planned,
        vec![
            (0, Some(10), 7, Some(-3), false),
            (1, Some(4), 10, Some(6), false),
            (2, None, 10, None, true),
        ]
    );
    let outcomes = f.client.apply_offset_commit(&plan).await.unwrap();
    assert!(outcomes.iter().all(|o| o.error.is_none()), "{outcomes:?}");
    let committed: Vec<_> = f
        .client
        .committed_offsets(&f.group, None)
        .await
        .unwrap()
        .iter()
        .map(|c| (c.partition, c.offset))
        .collect();
    assert_eq!(committed, vec![(0, Some(7)), (1, Some(10)), (2, Some(10))]);

    // Partitions that don't exist are rejected before anything is sent.
    let err = f
        .client
        .plan_offset_commit(&f.group, &[(f.topic.clone(), 9, OffsetTarget::Earliest)])
        .await
        .unwrap_err();
    assert!(
        err.to_string().contains("partition 9 does not exist"),
        "{err}"
    );

    // Delete one partition's offset.
    let out = f
        .client
        .delete_committed_offsets(&f.group, &[(f.topic.clone(), 1)])
        .await
        .unwrap();
    assert!(out[0].error.is_none(), "{out:?}");
    let left: Vec<_> = f
        .client
        .committed_offsets(&f.group, None)
        .await
        .unwrap()
        .iter()
        .map(|c| c.partition)
        .collect();
    assert_eq!(left, vec![0, 2]);

    // Delete the group.
    f.client.delete_group(&f.group).await.unwrap();
    assert!(matches!(
        f.client.describe_group(&f.group).await,
        Err(Error::GroupNotFound(_))
    ));
    assert!(matches!(
        f.client.delete_group(&f.group).await,
        Err(Error::GroupNotFound(_))
    ));
    f.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn admin_commit_creates_a_new_group() {
    let Some(brokers) = brokers() else { return };
    let f = Fixture::new(&brokers, "create").await;
    let targets: Vec<_> = (0..PARTITIONS)
        .map(|p| (f.topic.clone(), p, OffsetTarget::Latest))
        .collect();
    let plan = f
        .client
        .plan_offset_commit(&f.group, &targets)
        .await
        .unwrap();
    assert_eq!(plan.state, None, "group does not exist yet");
    assert!(plan.offsets.iter().all(|o| o.new == PER_PARTITION));
    f.client.apply_offset_commit(&plan).await.unwrap();
    let d = f.client.describe_group(&f.group).await.unwrap();
    assert_eq!(d.state, "Empty");
    let lag = f
        .client
        .group_lag(&d, &[], LagBasis::HighWatermark)
        .await
        .unwrap();
    assert_eq!(lag.total_lag, 0);
    assert_eq!(lag.partitions.len(), PARTITIONS as usize);
    // Shifts need a current commit; a fresh group has none.
    let fresh = unique("fresh");
    let err = f
        .client
        .plan_offset_commit(&fresh, &[(f.topic.clone(), 0, OffsetTarget::Shift(1))])
        .await
        .unwrap_err();
    assert!(err.to_string().contains("no committed offset"), "{err}");
    f.cleanup().await;
}

/// A group that only has admin-committed offsets (no member ever joined) is a
/// real group on both brokers: listed, described as Empty, deletable. Once its
/// last offset is deleted Kafka keeps it (Empty) while Redpanda drops it; in
/// both cases listing, describing and deleting agree with each other.
#[tokio::test(flavor = "multi_thread")]
async fn offsets_only_group_lifecycle() {
    let Some(brokers) = brokers() else { return };
    let f = Fixture::new(&brokers, "offsets-only").await;
    let targets: Vec<_> = (0..PARTITIONS)
        .map(|p| (f.topic.clone(), p, OffsetTarget::Exact(3)))
        .collect();
    let plan = f
        .client
        .plan_offset_commit(&f.group, &targets)
        .await
        .unwrap();
    f.client.apply_offset_commit(&plan).await.unwrap();

    let listed = f.client.list_groups().await.unwrap();
    assert!(listed.groups.iter().any(|g| g.name == f.group));
    let d = f.client.describe_group(&f.group).await.unwrap();
    assert_eq!(d.state, "Empty");
    assert!(d.members.is_empty());
    assert_eq!(
        f.client
            .committed_offsets(&f.group, None)
            .await
            .unwrap()
            .len(),
        PARTITIONS as usize
    );

    // Delete every offset.
    let all: Vec<_> = (0..PARTITIONS).map(|p| (f.topic.clone(), p)).collect();
    let out = f
        .client
        .delete_committed_offsets(&f.group, &all)
        .await
        .unwrap();
    if refuses_offset_delete_of_empty_groups() {
        // Protocol limitation of old Redpanda: every partition is refused, by
        // name, and nothing changes; the group stays empty and deletable.
        assert_eq!(out.len(), PARTITIONS as usize, "{out:?}");
        for (p, o) in (0..PARTITIONS).zip(&out) {
            assert_eq!((o.topic.as_str(), o.partition), (f.topic.as_str(), p));
            let e = o.error.as_deref().unwrap_or_default();
            assert!(e.starts_with("GROUP_SUBSCRIBED_TO_TOPIC"), "{out:?}");
        }
        let kept = f.client.committed_offsets(&f.group, None).await.unwrap();
        let kept: Vec<_> = kept.iter().map(|c| (c.partition, c.offset)).collect();
        let want: Vec<_> = (0..PARTITIONS).map(|p| (p, Some(3))).collect();
        assert_eq!(kept, want, "offsets must be unaffected");
        let d = f.client.describe_group(&f.group).await.unwrap();
        assert_eq!(d.state, "Empty");
        assert!(d.members.is_empty());
        f.client.delete_group(&f.group).await.unwrap();
        assert!(matches!(
            f.client.describe_group(&f.group).await,
            Err(Error::GroupNotFound(_))
        ));
        f.cleanup().await;
        return;
    }
    assert!(out.iter().all(|o| o.error.is_none()), "{out:?}");

    let exists = f
        .client
        .list_groups()
        .await
        .unwrap()
        .groups
        .iter()
        .any(|g| g.name == f.group);
    match f.client.describe_group(&f.group).await {
        Ok(d) => {
            assert!(exists, "described but not listed");
            assert_eq!(d.state, "Empty");
            f.client.delete_group(&f.group).await.unwrap();
        }
        Err(Error::GroupNotFound(_)) => {
            assert!(!exists, "listed but not found");
            assert!(matches!(
                f.client.delete_group(&f.group).await,
                Err(Error::GroupNotFound(_))
            ));
        }
        Err(e) => panic!("{e}"),
    }
    f.cleanup().await;
}

/// `group peek` reads: ranges are clamped to the log and end at the snapshot
/// (audit C3), also when the range reaches past the end.
#[tokio::test(flavor = "multi_thread")]
async fn peek_ranges_terminate() {
    let Some(brokers) = brokers() else { return };
    let f = Fixture::new(&brokers, "peek").await;
    let mut stream = f
        .client
        .consume_ranges(
            &f.topic,
            &[(0, 7, 1_000_000), (1, -5, 2), (2, 10, 11)],
            false,
        )
        .await
        .unwrap();
    let mut got: Vec<(i32, i64)> = Vec::new();
    while let Some(batch) = tokio::time::timeout(Duration::from_secs(30), stream.next_batch())
        .await
        .expect("peek must terminate")
        .unwrap()
    {
        got.extend(batch.iter().map(|r| (r.partition, r.offset)));
    }
    stream.close().await.unwrap();
    got.sort();
    assert_eq!(
        got,
        vec![(0, 7), (0, 8), (0, 9), (1, 0), (1, 1)],
        "p2 starts at the end, so nothing"
    );
    f.cleanup().await;
}

/// audit G6: an open transaction holds the last stable offset below the high
/// watermark; read_committed lag ignores the in-flight records.
#[tokio::test(flavor = "multi_thread")]
async fn lag_with_open_transaction() {
    let Some(brokers) = brokers() else { return };
    let f = Fixture::new(&brokers, "txn").await;
    let plan = f
        .client
        .plan_offset_commit(&f.group, &[(f.topic.clone(), 0, OffsetTarget::Latest)])
        .await
        .unwrap();
    f.client.apply_offset_commit(&plan).await.unwrap();
    let txn = f
        .kafka
        .producer()
        .build_transactional(unique("txn"))
        .await
        .unwrap();
    txn.begin().unwrap();
    for i in 0..5 {
        let _ = txn
            .send(krafka::Record::new(&f.topic, format!("t{i}")).partition(0))
            .await
            .unwrap();
    }
    txn.flush().await.unwrap();

    let d = f.client.describe_group(&f.group).await.unwrap();
    let committed = f
        .client
        .group_lag(&d, &[], LagBasis::LastStable)
        .await
        .unwrap();
    let p = &committed.partitions[0];
    assert!(p.open_transaction(), "{p:?}");
    // Redpanda 23.x writes a fence batch (one offset) when a transaction begins.
    assert!(
        matches!(p.last_stable, Some(l) if (PER_PARTITION..=PER_PARTITION + 1).contains(&l)),
        "{p:?}"
    );
    assert!(matches!(p.lag, Some(0 | 1)), "{p:?}");
    let uncommitted = f
        .client
        .group_lag(&d, &[], LagBasis::HighWatermark)
        .await
        .unwrap();
    // Kafka: exactly the 5 in-flight records; Redpanda may count a marker too.
    assert!(uncommitted.partitions[0].lag >= Some(5), "{uncommitted:?}");

    txn.abort().await.unwrap();
    txn.close().await.unwrap();
    f.cleanup().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn kip848_consumer_group() {
    let Some(brokers) = brokers() else { return };
    let f = Fixture::new(&brokers, "kip848").await;
    let consumer = match f.try_join(GroupProtocol::Consumer).await {
        Ok(c) => c,
        Err(e) => {
            // E.g. Redpanda, which has no KIP-848 coordinator.
            eprintln!("broker does not support KIP-848 consumer groups ({e}); skipping");
            f.cleanup().await;
            return;
        }
    };
    consumer
        .commit_offsets([(f.tp(0), OffsetAndMetadata::new(3))])
        .await
        .unwrap();
    let listed = f.client.list_groups().await.unwrap();
    let g = listed.groups.iter().find(|g| g.name == f.group).unwrap();
    assert_eq!(g.group_type, "consumer");

    let d = f.client.describe_group(&f.group).await.unwrap();
    assert_eq!(d.group_type, "consumer");
    assert_eq!(d.members.len(), 1);
    assert!(d.group_epoch.is_some());
    let assignment = d.members[0].assignment.as_ref().unwrap();
    assert_eq!(assignment[0].partitions, vec![0, 1, 2]);
    let lag = f
        .client
        .group_lag(&d, &[], LagBasis::LastStable)
        .await
        .unwrap();
    assert_eq!(lag.total_lag, 7 + 10 + 10);

    let err = f
        .client
        .plan_offset_commit(&f.group, &[(f.topic.clone(), 0, OffsetTarget::Earliest)])
        .await
        .unwrap_err();
    assert_eq!(err.kafka_code(), Some(68), "{err}");
    consumer.close().await.unwrap();
    f.cleanup().await;
}
