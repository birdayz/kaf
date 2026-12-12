//! `topic truncate` plan/apply against a real broker. Skipped unless
//! `KAF_TEST_BROKERS` is set (e.g. `localhost:9092`).

use std::time::Duration;

use kaf_client::{Client, ConnectSpec, NewTopicSpec, SecurityProtocol};
use kaf_core::topics::{TruncateBefore, apply_truncate, now_ms, plan_truncate};

fn unique(name: &str) -> String {
    kaf_testkit::unique(&format!("topics-it-{name}"))
}

/// Produces `n` records to each of `partitions` with the engine directly
/// (producing is not part of the topics work area).
async fn produce(brokers: &str, topic: &str, partitions: &[i32], n: usize) {
    let kafka = krafka::Kafka::builder(brokers).connect().await.unwrap();
    let producer = kafka.producer().build().await.unwrap();
    for &p in partitions {
        for i in 0..n {
            let _ = producer
                .send(krafka::Record::new(topic, format!("v{i}").into_bytes()).partition(p))
                .await
                .unwrap();
        }
    }
    producer.close().await.unwrap();
}

#[tokio::test]
async fn truncate_plan_and_apply() {
    let Ok(brokers) = std::env::var("KAF_TEST_BROKERS") else {
        eprintln!("KAF_TEST_BROKERS not set; skipping");
        return;
    };
    let c = Client::connect(&ConnectSpec {
        bootstrap: brokers.split(',').map(str::to_string).collect(),
        client_id: "kaf-test".into(),
        security_protocol: SecurityProtocol::Plaintext,
        tls: None,
        sasl: None,
        timeout: Duration::from_secs(30),
        proxy: None,
    })
    .await
    .unwrap();
    let guard = kaf_testkit::Cleanup::new(&brokers);
    let topic = guard.topic(unique("truncate"));
    c.create_topic(
        &NewTopicSpec {
            name: topic.clone(),
            partitions: 3,
            replication_factor: -1,
            configs: vec![],
        },
        false,
    )
    .await
    .unwrap();
    for _ in 0..50 {
        if c.describe_partitions(&topic).await.is_ok() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Partition 0: 10 records, 1: 4 records, 2: empty.
    produce(&brokers, &topic, &[0], 10).await;
    produce(&brokers, &topic, &[1], 4).await;

    // An offset beyond a partition's end deletes that whole partition.
    let plan = plan_truncate(&c, &topic, &[], TruncateBefore::Offset(6))
        .await
        .unwrap();
    let cut: Vec<(i32, i64, i64)> = plan
        .partitions
        .iter()
        .map(|p| (p.partition, p.delete_before, p.records_deleted))
        .collect();
    assert_eq!(cut, vec![(0, 6, 6), (1, 4, 4), (2, 0, 0)]);
    assert_eq!(plan.records_deleted(), 10);

    // Only partition 0; nothing happens until apply.
    let plan = plan_truncate(&c, &topic, &[0], TruncateBefore::Offset(6))
        .await
        .unwrap();
    assert_eq!(plan.partitions.len(), 1);
    let w = c.watermarks(&topic, &[0]).await.unwrap();
    assert_eq!(w[&0].as_ref().unwrap().low, 0);

    let results = apply_truncate(&c, &plan).await.unwrap();
    if results[0]
        .error
        .as_deref()
        .is_some_and(|e| e.contains("does not support the DeleteRecords API"))
    {
        // Redpanda before 23.2 has no DeleteRecords.
        eprintln!("skipped: broker lacks DeleteRecords");
        c.delete_topics(&[topic]).await.unwrap();
        return;
    }
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].low_watermark, Some(6), "{results:?}");
    let d = c.describe_topic(&topic).await.unwrap();
    assert_eq!(d.partitions[0].low_watermark, Some(6));
    assert_eq!(d.partitions[1].low_watermark, Some(0));
    assert_eq!(d.approximate_records, 4 + 4);

    // A timestamp in the future resolves to the end (audit G3 semantics).
    let plan = plan_truncate(
        &c,
        &topic,
        &[],
        TruncateBefore::Timestamp(now_ms() + 3_600_000),
    )
    .await
    .unwrap();
    let ends: Vec<i64> = plan.partitions.iter().map(|p| p.delete_before).collect();
    assert_eq!(ends, vec![10, 4, 0]);
    // A timestamp before everything deletes nothing.
    let plan = plan_truncate(&c, &topic, &[], TruncateBefore::Timestamp(0))
        .await
        .unwrap();
    assert_eq!(plan.records_deleted(), 0);

    // Truncate everything.
    let plan = plan_truncate(&c, &topic, &[], TruncateBefore::End)
        .await
        .unwrap();
    assert_eq!(plan.records_deleted(), 4 + 4);
    let results = apply_truncate(&c, &plan).await.unwrap();
    assert!(results.iter().all(|r| r.error.is_none()), "{results:?}");
    assert_eq!(
        c.describe_topic(&topic).await.unwrap().approximate_records,
        0
    );

    // Unknown partitions are rejected.
    assert!(
        plan_truncate(&c, &topic, &[9], TruncateBefore::End)
            .await
            .is_err()
    );

    c.delete_topics(&[topic]).await.unwrap();
}
