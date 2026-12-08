//! The guard deletes its resources on drop, also when the test panics, and the
//! sweeper only touches old known-prefix names. Skipped unless `KAF_TEST_BROKERS` is set.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::time::Duration;

use kaf_testkit::{Cleanup, SweepOptions, sweep, unique};
use krafka::admin::{CreateTopicsOptions, ListTopicsOptions, NewTopic};

async fn topics(brokers: &str) -> Vec<String> {
    let kafka = krafka::Kafka::builder(brokers).connect().await.unwrap();
    kafka
        .admin()
        .list_topics(ListTopicsOptions::default())
        .await
        .unwrap()
}

async fn create(brokers: &str, name: &str) {
    let kafka = krafka::Kafka::builder(brokers).connect().await.unwrap();
    for (_, r) in kafka
        .admin()
        .create_topics(
            [NewTopic::new(name, 1, -1).unwrap()],
            CreateTopicsOptions::default(),
        )
        .await
        .unwrap()
    {
        r.unwrap();
    }
}

async fn eventually(brokers: &str, name: &str, present: bool) -> bool {
    for _ in 0..100 {
        if topics(brokers).await.iter().any(|t| t == name) == present {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    false
}

fn brokers() -> Option<String> {
    let b = std::env::var("KAF_TEST_BROKERS")
        .ok()
        .filter(|b| !b.is_empty());
    if b.is_none() {
        eprintln!("KAF_TEST_BROKERS not set; skipping");
    }
    b
}

#[tokio::test(flavor = "multi_thread")]
async fn guard_deletes_topics_even_when_the_test_panics() {
    let Some(b) = brokers() else { return };
    let name = unique("review-guard");
    create(&b, &name).await;
    assert!(eventually(&b, &name, true).await, "topic was not created");
    let result = catch_unwind(AssertUnwindSafe(|| {
        let guard = Cleanup::new(&b);
        guard.topic(name.clone());
        panic!("test failed half way");
    }));
    assert!(result.is_err());
    assert!(eventually(&b, &name, false).await, "{name} leaked");
}

#[tokio::test(flavor = "multi_thread")]
async fn sweep_removes_only_old_test_topics() {
    let Some(b) = brokers() else { return };
    // Old timestamps, unique per run so reruns and parallel runs don't collide.
    let salt = kaf_testkit::now_nanos() % 1_000_000_000;
    let old = format!("review-sweep-{}", 1_700_000_000_000_000_000u128 + salt);
    let young = unique("review-sweep");
    let foreign = format!("scale-t-review-{}", 1_700_000_000_000_000_000u128 + salt);
    // Registered first, so a failing assertion below still cleans up.
    let guard = Cleanup::new(&b);
    guard.topic(young.clone());
    guard.topic(foreign.clone());
    for t in [&old, &young, &foreign] {
        create(&b, t).await;
    }
    assert!(eventually(&b, &foreign, true).await);
    let opts = SweepOptions {
        // Narrow prefixes so a concurrent run of another suite is never swept.
        prefixes: vec!["review-sweep-".into(), "scale-t-review-".into()],
        dry_run: false,
        ..SweepOptions::default()
    };
    let report = sweep(&b, &opts).await.unwrap();
    assert!(report.failures.is_empty(), "{:?}", report.failures);
    assert!(eventually(&b, &old, false).await, "old topic not removed");
    let now = topics(&b).await;
    assert!(now.contains(&young), "young topic must stay");
    assert!(now.contains(&foreign), "excluded prefix must stay");
}
