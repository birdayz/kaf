//! Consume/produce against a real broker. Skipped unless KAF_TEST_BROKERS is
//! set (e.g. `localhost:9092`).

use std::time::Duration;

use kaf_client::{
    Bytes, Client, ConnectSpec, ConsumeOptions, ConsumedRecord, Header, ProduceRecord,
    ProducerOptions, SecurityProtocol, StartOffset,
};
use krafka::admin::{CreateTopicsOptions, NewTopic};

fn brokers() -> Option<String> {
    match std::env::var("KAF_TEST_BROKERS") {
        Ok(b) if !b.is_empty() => Some(b),
        _ => {
            eprintln!("KAF_TEST_BROKERS not set; skipping broker test");
            None
        }
    }
}

fn unique(name: &str) -> String {
    kaf_testkit::unique(&format!("records-it-{name}"))
}

/// The topic is deleted when the returned guard drops (also on failure).
async fn setup(
    brokers: &str,
    name: &str,
    partitions: i32,
) -> (Client, krafka::Kafka, String, kaf_testkit::Cleanup) {
    let guard = kaf_testkit::Cleanup::new(brokers);
    let topic = guard.topic(unique(name));
    let kafka = krafka::Kafka::builder(brokers).connect().await.unwrap();
    let created = kafka
        .admin()
        .create_topics(
            [NewTopic::new(topic.clone(), partitions, -1).unwrap()],
            CreateTopicsOptions::default(),
        )
        .await
        .unwrap();
    for (_, r) in created {
        r.unwrap();
    }
    let client = Client::connect(&ConnectSpec {
        bootstrap: vec![brokers.to_string()],
        client_id: "kaf-test".into(),
        security_protocol: SecurityProtocol::Plaintext,
        tls: None,
        sasl: None,
        timeout: Duration::from_secs(20),
        proxy: None,
    })
    .await
    .unwrap();
    // Leaders of a new topic take a moment to be elected.
    for _ in 0..50 {
        if client.partition_offsets(&topic, None, false).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    (client, kafka, topic, guard)
}

/// Reads until the stream ends; fails if it doesn't within 30 s (audit C1).
async fn read_all(client: &Client, opts: ConsumeOptions) -> Vec<ConsumedRecord> {
    tokio::time::timeout(Duration::from_secs(30), async {
        let mut stream = client.consume(&opts).await.unwrap();
        let mut out = Vec::new();
        while let Some(batch) = stream.next_batch().await.unwrap() {
            out.extend(batch);
        }
        stream.close().await.unwrap();
        out
    })
    .await
    .expect("non-follow consume did not terminate")
}

fn opts(topic: &str, start: StartOffset, read_committed: bool) -> ConsumeOptions {
    ConsumeOptions {
        topic: topic.to_string(),
        partitions: None,
        start,
        follow: false,
        read_committed,
    }
}

fn values(rs: &[ConsumedRecord]) -> Vec<String> {
    rs.iter()
        .map(|r| String::from_utf8_lossy(r.value.as_deref().unwrap_or(b"<null>")).into_owned())
        .collect()
}

#[tokio::test]
async fn terminates_when_log_ends_with_transaction_markers() {
    let Some(b) = brokers() else { return };
    let (client, kafka, topic, _guard) = setup(&b, "txn", 1).await;
    let txn = kafka
        .producer()
        .build_transactional(unique("txn-id"))
        .await
        .unwrap();
    txn.begin().unwrap();
    for v in ["c1", "c2", "c3"] {
        let _ = txn
            .send(krafka::Record::new(topic.as_str(), v))
            .await
            .unwrap();
    }
    txn.commit().await.unwrap();
    txn.begin().unwrap();
    for v in ["a1", "a2"] {
        let _ = txn
            .send(krafka::Record::new(topic.as_str(), v))
            .await
            .unwrap();
    }
    txn.abort().await.unwrap();

    // The log is c1 c2 c3 COMMIT a1 a2 ABORT: the last offset is a control
    // record no consumer ever sees, which made kaf 0.2 hang.
    let committed = read_all(&client, opts(&topic, StartOffset::Earliest, true)).await;
    assert_eq!(values(&committed), ["c1", "c2", "c3"]);
    let all = read_all(&client, opts(&topic, StartOffset::Earliest, false)).await;
    // Redpanda 23.x filters aborted records even for read_uncommitted readers.
    let all = values(&all);
    assert!(
        all == ["c1", "c2", "c3", "a1", "a2"] || all == ["c1", "c2", "c3"],
        "{all:?}"
    );
    // Starting on the commit marker itself.
    // (Redpanda also numbers a transaction's fence batch, so don't hardcode 3.)
    let marker = committed.last().map_or(3, |r| r.offset + 1);
    let from_marker = read_all(&client, opts(&topic, StartOffset::Offset(marker), true)).await;
    assert!(from_marker.is_empty());
}

#[tokio::test]
async fn offsets_at_or_past_the_end_terminate_empty() {
    let Some(b) = brokers() else { return };
    let (client, _kafka, topic, _guard) = setup(&b, "end", 2).await;
    assert!(
        read_all(&client, opts(&topic, StartOffset::Earliest, false))
            .await
            .is_empty()
    );
    let producer = client.producer(&ProducerOptions::default()).await.unwrap();
    for i in 0..4 {
        let r = ProduceRecord {
            value: Some(Bytes::from(format!("v{i}"))),
            partition: Some(0),
            ..Default::default()
        };
        producer.enqueue(&topic, r).await.unwrap().await.unwrap();
    }
    producer.close().await.unwrap();
    for start in [
        StartOffset::Offset(4),
        StartOffset::Offset(1000),
        StartOffset::Latest,
    ] {
        assert!(
            read_all(&client, opts(&topic, start, false))
                .await
                .is_empty(),
            "{start:?}"
        );
    }
    let tail = read_all(&client, opts(&topic, StartOffset::Tail(2), false)).await;
    assert_eq!(values(&tail), ["v2", "v3"]);
    let from = read_all(&client, opts(&topic, StartOffset::Offset(1), false)).await;
    assert_eq!(values(&from), ["v1", "v2", "v3"]);
    let future = read_all(
        &client,
        opts(&topic, StartOffset::Timestamp(i64::MAX / 2), false),
    )
    .await;
    assert!(future.is_empty());
    let past = read_all(&client, opts(&topic, StartOffset::Timestamp(0), false)).await;
    assert_eq!(past.len(), 4);
}

#[tokio::test]
async fn produce_preserves_nulls_empties_headers_and_timestamps() {
    let Some(b) = brokers() else { return };
    let (client, _kafka, topic, _guard) = setup(&b, "nulls", 1).await;
    let producer = client.producer(&ProducerOptions::default()).await.unwrap();
    let sent = vec![
        ProduceRecord {
            key: None,
            value: Some(Bytes::new()),
            headers: vec![Header::new("n", None), Header::new("e", Some(Bytes::new()))],
            partition: None,
            timestamp: Some(1_700_000_000_123),
        },
        ProduceRecord {
            key: Some(Bytes::new()),
            value: None,
            headers: vec![
                Header::new("dup", Some(Bytes::from_static(b"1"))),
                Header::new("dup", Some(Bytes::from_static(&[0xff]))),
            ],
            partition: None,
            timestamp: Some(1_700_000_000_456),
        },
    ];
    let mut pending = Vec::new();
    for r in sent.clone() {
        pending.push(producer.enqueue(&topic, r).await.unwrap());
    }
    for (i, p) in pending.into_iter().enumerate() {
        let d = p.await.unwrap();
        assert_eq!((d.partition, d.offset), (0, i as i64));
    }
    producer.close().await.unwrap();
    let got = read_all(&client, opts(&topic, StartOffset::Earliest, false)).await;
    assert_eq!(got.len(), 2);
    for (s, g) in sent.iter().zip(&got) {
        assert_eq!(s.key, g.key);
        assert_eq!(s.value, g.value);
        assert_eq!(s.headers, g.headers);
        assert_eq!(s.timestamp, Some(g.timestamp));
    }
    assert_eq!(
        client.group_member_count(&unique("nobody")).await.unwrap(),
        0
    );
}

/// Finishing one partition early (`consume -l N`) must not stall the others:
/// its undelivered, buffered records used to fill the engine's buffer cap, so
/// polls returned empty at once and the others were never fetched (scale
/// fixture: `consume -l 5` on 6 partitions spun at 100% CPU).
#[tokio::test]
async fn finishing_a_partition_does_not_stall_the_others() {
    let Some(b) = brokers() else { return };
    let (client, _kafka, topic, _cleanup) = setup(&b, "finish", 3).await;
    let p = client.producer(&ProducerOptions::default()).await.unwrap();
    let mut pending = Vec::new();
    for i in 0..2400 {
        pending.push(
            p.enqueue(
                &topic,
                ProduceRecord {
                    value: Some(Bytes::from(format!("v{i}"))),
                    partition: Some(i % 3),
                    ..ProduceRecord::default()
                },
            )
            .await
            .unwrap(),
        );
    }
    for d in pending {
        d.await.unwrap();
    }
    p.close().await.unwrap();

    let got = tokio::time::timeout(Duration::from_secs(30), async {
        let mut stream = client
            .consume(&opts(&topic, StartOffset::Earliest, false))
            .await
            .unwrap();
        let mut per = [0usize; 3];
        let mut finished = false;
        while let Some(batch) = stream.next_batch().await.unwrap() {
            for r in batch {
                per[r.partition as usize] += 1;
            }
            if !finished && per[0] > 0 {
                finished = true;
                stream.finish_partition(0).await;
            }
        }
        stream.close().await.unwrap();
        per
    })
    .await
    .expect("consume stalled after finishing a partition");
    assert_eq!(
        &got[1..],
        [800, 800],
        "the other partitions are read in full"
    );
    assert!(got[0] > 0 && got[0] < 800);
}
