//! Topic administration against a real broker. Skipped unless
//! `KAF_TEST_BROKERS` is set (e.g. `localhost:9092`).

use std::collections::BTreeMap;
use std::time::Duration;

use kaf_client::{
    Client, ConfigChange, ConfigSource, ConnectSpec, Error, NewTopicSpec, SecurityProtocol,
};

/// The client and a guard that deletes the registered topics when the test ends
/// (also on failure).
async fn client() -> Option<(Client, kaf_testkit::Cleanup)> {
    let Ok(brokers) = std::env::var("KAF_TEST_BROKERS") else {
        eprintln!("KAF_TEST_BROKERS not set; skipping");
        return None;
    };
    let spec = ConnectSpec {
        bootstrap: brokers.split(',').map(str::to_string).collect(),
        client_id: "kaf-test".into(),
        security_protocol: SecurityProtocol::Plaintext,
        tls: None,
        sasl: None,
        timeout: Duration::from_secs(30),
        proxy: None,
    };
    let guard = kaf_testkit::Cleanup::new(&brokers);
    Some((Client::connect(&spec).await.expect("connect"), guard))
}

fn unique(name: &str) -> String {
    kaf_testkit::unique(&format!("topics-it-{name}"))
}

/// Topic-level overrides only (source = topic).
async fn overrides(c: &Client, topic: &str) -> BTreeMap<String, String> {
    c.topic_configs(topic)
        .await
        .unwrap()
        .into_iter()
        .filter(|e| e.source == ConfigSource::Topic)
        .map(|e| (e.name, e.value.unwrap_or_default()))
        .collect()
}

fn set(name: &str, value: &str) -> ConfigChange {
    ConfigChange::Set {
        name: name.into(),
        value: value.into(),
    }
}

/// Config and metadata changes reach the brokers asynchronously (KRaft), so
/// reads right after a write may be stale for a moment.
async fn overrides_eventually(
    c: &Client,
    topic: &str,
    expected: BTreeMap<String, String>,
) -> BTreeMap<String, String> {
    let mut last = BTreeMap::new();
    for _ in 0..50 {
        last = overrides(c, topic).await;
        if last == expected {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    last
}

async fn partition_count_eventually(c: &Client, topic: &str, expected: i32) -> i32 {
    let mut last = 0;
    for _ in 0..50 {
        last = c.partition_count(topic).await.unwrap();
        if last == expected {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    last
}

/// Metadata of a freshly created topic can lag briefly.
async fn wait_for_topic(c: &Client, topic: &str) {
    for _ in 0..50 {
        if c.describe_partitions(topic).await.is_ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("topic {topic} did not appear");
}

#[tokio::test]
async fn create_describe_configs_delete() {
    let Some((c, guard)) = client().await else {
        return;
    };
    let topic = guard.topic(unique("lifecycle"));
    c.create_topic(
        &NewTopicSpec {
            name: topic.clone(),
            partitions: 3,
            // Broker default (audit T4).
            replication_factor: -1,
            configs: vec![
                ("retention.ms".into(), "86400000".into()),
                ("cleanup.policy".into(), "compact,delete".into()),
            ],
        },
        false,
    )
    .await
    .unwrap();
    wait_for_topic(&c, &topic).await;

    let d = c.describe_topic(&topic).await.unwrap();
    assert_eq!(d.partitions.len(), 3);
    assert!(d.replication_factor >= 1);
    // Topic IDs need Kafka 2.8+; Redpanda before 24.x has none.
    assert!(
        d.topic_id.is_some()
            || std::env::var_os("KAF_TEST_NO_TOPIC_IDS").is_some() // Kafka before 2.8
            || c.describe_cluster()
                .await
                .unwrap()
                .cluster_id
                .starts_with("redpanda"),
        "{d:?}"
    );
    assert_eq!(d.approximate_records, 0);
    for p in &d.partitions {
        assert_eq!((p.low_watermark, p.high_watermark), (Some(0), Some(0)));
        assert!(p.leader.is_some());
    }
    assert!(d.size_bytes.is_some(), "{:?}", d.size_unavailable);
    let cp = d
        .configs
        .iter()
        .find(|e| e.name == "cleanup.policy")
        .unwrap();
    assert_eq!(cp.value.as_deref(), Some("compact,delete"));
    assert_eq!(cp.source, ConfigSource::Topic);
    assert!(!cp.is_default);
    let segment = d
        .configs
        .iter()
        .find(|e| e.name == "segment.bytes")
        .unwrap();
    assert!(segment.is_default, "{segment:?}");

    // audit T1: adding one config keeps every other override.
    c.alter_topic_configs(&topic, &[set("segment.bytes", "10485760")], false)
        .await
        .unwrap();
    let expected = BTreeMap::from([
        ("cleanup.policy".into(), "compact,delete".into()),
        ("retention.ms".into(), "86400000".into()),
        ("segment.bytes".into(), "10485760".into()),
    ]);
    assert_eq!(
        overrides_eventually(&c, &topic, expected.clone()).await,
        expected
    );

    // audit T2: removing one config removes only that key.
    c.alter_topic_configs(
        &topic,
        &[ConfigChange::Delete {
            name: "retention.ms".into(),
        }],
        false,
    )
    .await
    .unwrap();
    let expected = BTreeMap::from([
        ("cleanup.policy".into(), "compact,delete".into()),
        ("segment.bytes".into(), "10485760".into()),
    ]);
    assert_eq!(
        overrides_eventually(&c, &topic, expected.clone()).await,
        expected
    );

    // validate_only changes nothing.
    c.alter_topic_configs(&topic, &[set("retention.ms", "1000")], true)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!overrides(&c, &topic).await.contains_key("retention.ms"));

    // Invalid values are rejected with the broker's error code.
    let err = c
        .alter_topic_configs(&topic, &[set("retention.ms", "abc")], false)
        .await
        .unwrap_err();
    // INVALID_CONFIG (40); brokers before Kafka 3.x answer INVALID_REQUEST (42).
    assert!(matches!(err.kafka_code(), Some(40 | 42)), "{err}");

    // Partitions only grow.
    c.create_partitions(&topic, 5, None, false).await.unwrap();
    assert_eq!(partition_count_eventually(&c, &topic, 5).await, 5);
    assert!(c.create_partitions(&topic, 2, None, false).await.is_err());

    let results = c.delete_topics(std::slice::from_ref(&topic)).await.unwrap();
    assert!(results[0].1.is_ok(), "{results:?}");
    for _ in 0..50 {
        if matches!(c.describe_topic(&topic).await, Err(Error::TopicNotFound(_))) {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("topic {topic} still exists after delete");
}

#[tokio::test]
async fn create_existing_topic_fails_with_code() {
    let Some((c, guard)) = client().await else {
        return;
    };
    let topic = guard.topic(unique("exists"));
    let spec = NewTopicSpec {
        name: topic.clone(),
        partitions: 1,
        replication_factor: -1,
        configs: vec![],
    };
    // validate_only creates nothing.
    c.create_topic(&spec, true).await.unwrap();
    assert!(matches!(
        c.describe_topic(&topic).await,
        Err(Error::TopicNotFound(_))
    ));
    c.create_topic(&spec, false).await.unwrap();
    let err = c.create_topic(&spec, false).await.unwrap_err();
    assert_eq!(err.kafka_code(), Some(36), "{err}");
    c.delete_topics(&[topic]).await.unwrap();
}

#[tokio::test]
async fn missing_topic_is_not_found() {
    let Some((c, _guard)) = client().await else {
        return;
    };
    let topic = unique("missing");
    assert!(matches!(
        c.describe_topic(&topic).await,
        Err(Error::TopicNotFound(_))
    ));
    assert!(matches!(
        c.topic_configs(&topic).await,
        Err(Error::TopicNotFound(_)) | Err(Error::Broker { code: 3, .. })
    ));
}

#[tokio::test]
async fn new_partitions_with_assignments() {
    let Some((c, guard)) = client().await else {
        return;
    };
    let topic = guard.topic(unique("assign"));
    c.create_topic(
        &NewTopicSpec {
            name: topic.clone(),
            partitions: 1,
            replication_factor: 1,
            configs: vec![],
        },
        false,
    )
    .await
    .unwrap();
    wait_for_topic(&c, &topic).await;
    let broker = c.describe_partitions(&topic).await.unwrap()[0].replicas[0];
    // Wrong number of assignments is rejected before any request.
    assert!(matches!(
        c.create_partitions(&topic, 3, Some(&[vec![broker]]), false)
            .await,
        Err(Error::Config(_))
    ));
    c.create_partitions(&topic, 3, Some(&[vec![broker], vec![broker]]), false)
        .await
        .unwrap();
    assert_eq!(partition_count_eventually(&c, &topic, 3).await, 3);
    let parts = c.describe_partitions(&topic).await.unwrap();
    assert!(parts.iter().all(|p| p.replicas == vec![broker]));
    c.delete_topics(&[topic]).await.unwrap();
}

/// `alter_topic_configs_and_wait` returns the settled state, so a plain read
/// right after it already shows the change (no polling in the caller).
#[tokio::test]
async fn alter_and_wait_returns_before_and_settled_after() {
    let Some((c, guard)) = client().await else {
        return;
    };
    let topic = unique("alterwait");
    guard.topic(&topic);
    c.create_topic_and_wait(
        &NewTopicSpec {
            name: topic.clone(),
            partitions: 1,
            replication_factor: -1,
            configs: vec![("retention.ms".into(), "86400000".into())],
        },
        false,
    )
    .await
    .unwrap();
    let value = |l: &Option<Vec<kaf_client::TopicConfig>>, n: &str| {
        l.as_ref()?.iter().find(|e| e.name == n)?.value.clone()
    };

    let a = c
        .alter_topic_configs_and_wait(&topic, &[set("segment.bytes", "10485760")], false)
        .await
        .unwrap();
    assert!(a.settled);
    // The broker default (it differs between Kafka and Redpanda), not our value.
    assert!(value(&a.before, "segment.bytes").is_some_and(|v| v != "10485760"));
    assert_eq!(
        value(&a.after, "segment.bytes").as_deref(),
        Some("10485760")
    );
    assert_eq!(
        value(&a.after, "retention.ms").as_deref(),
        Some("86400000"),
        "audit T1"
    );
    // No sleeping or retrying here: the change is already visible.
    assert_eq!(overrides(&c, &topic).await["segment.bytes"], "10485760");

    // DELETE settles to "no topic override".
    let a = c
        .alter_topic_configs_and_wait(
            &topic,
            &[ConfigChange::Delete {
                name: "segment.bytes".into(),
            }],
            false,
        )
        .await
        .unwrap();
    assert!(a.settled);
    assert!(!overrides(&c, &topic).await.contains_key("segment.bytes"));

    // Dry run: validated, nothing changed, nothing awaited.
    let a = c
        .alter_topic_configs_and_wait(&topic, &[set("retention.ms", "1000")], true)
        .await
        .unwrap();
    assert!(a.settled && a.after.is_none());
    assert_eq!(overrides(&c, &topic).await["retention.ms"], "86400000");

    // Unknown topics are a clear error before anything is sent.
    let err = c
        .alter_topic_configs_and_wait(&unique("nope"), &[set("retention.ms", "1")], false)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::TopicNotFound(_)), "{err}");
    // Invalid values still carry the broker's code.
    let err = c
        .alter_topic_configs_and_wait(&topic, &[set("retention.ms", "abc")], false)
        .await
        .unwrap_err();
    assert!(matches!(err.kafka_code(), Some(40 | 42)), "{err}");
}

/// `create_topic_and_wait`: the topic is listed with leaders right away.
#[tokio::test]
async fn create_and_wait_lists_the_topic_immediately() {
    let Some((c, guard)) = client().await else {
        return;
    };
    let topic = unique("createwait");
    guard.topic(&topic);
    let spec = NewTopicSpec {
        name: topic.clone(),
        partitions: 3,
        replication_factor: -1,
        configs: vec![],
    };
    assert!(c.create_topic_and_wait(&spec, false).await.unwrap());
    let parts = c.describe_partitions(&topic).await.unwrap();
    assert_eq!(parts.len(), 3);
    assert!(parts.iter().all(|p| p.leader.is_some()));
    assert!(
        c.list_topics(false)
            .await
            .unwrap()
            .iter()
            .any(|t| t.name == topic)
    );
    // A duplicate still fails with the broker's error instead of waiting.
    let err = c.create_topic_and_wait(&spec, false).await.unwrap_err();
    assert_eq!(err.kafka_code(), Some(36), "{err}");
    // Dry runs create nothing and wait for nothing.
    let ghost = NewTopicSpec {
        name: unique("ghost"),
        ..spec
    };
    assert!(c.create_topic_and_wait(&ghost, true).await.unwrap());
    assert!(
        !c.list_topics(false)
            .await
            .unwrap()
            .iter()
            .any(|t| t.name == ghost.name)
    );
}

/// A topic created through this client is listed right away, although
/// `connect` fetched the cluster metadata a moment ago: `list_topics` reuses
/// that fetch only while it is current (perf: avoids the 100 ms metadata
/// backoff of krafka), never across our own writes.
#[tokio::test]
async fn list_after_create_sees_the_new_topic() {
    let Some((c, guard)) = client().await else {
        return;
    };
    let name = guard.topic(unique("list-fresh"));
    c.create_topic_and_wait(
        &NewTopicSpec {
            name: name.clone(),
            partitions: 1,
            replication_factor: 1,
            configs: Vec::new(),
        },
        false,
    )
    .await
    .unwrap();
    let listed = c.list_topics(false).await.unwrap();
    assert!(listed.iter().any(|t| t.name == name), "{name} not listed");
}

/// `kaf topic create` followed by `kaf topics` is two processes: a new client
/// connecting right after `create_topic_and_wait` must list the topic.
#[tokio::test]
async fn new_client_lists_a_just_created_topic() {
    let Some((c, guard)) = client().await else {
        return;
    };
    let brokers = std::env::var("KAF_TEST_BROKERS").unwrap_or_default();
    for i in 0..5 {
        let name = guard.topic(unique(&format!("visible{i}")));
        c.create_topic_and_wait(
            &NewTopicSpec {
                name: name.clone(),
                partitions: 1,
                replication_factor: 1,
                configs: Vec::new(),
            },
            false,
        )
        .await
        .unwrap();
        let spec = ConnectSpec {
            bootstrap: brokers.split(',').map(str::to_string).collect(),
            client_id: "kaf-test".into(),
            security_protocol: SecurityProtocol::Plaintext,
            tls: None,
            sasl: None,
            timeout: Duration::from_secs(30),
            proxy: None,
        };
        let fresh = Client::connect(&spec).await.unwrap();
        let listed = fresh.list_topics(false).await.unwrap();
        assert!(listed.iter().any(|t| t.name == name), "{name} missing");
    }
}

/// `delete_topics` returns once the brokers' metadata no longer lists the
/// topics, so a new client connecting right after does not see them.
#[tokio::test]
async fn new_client_does_not_list_a_just_deleted_topic() {
    let Some((c, guard)) = client().await else {
        return;
    };
    let brokers = std::env::var("KAF_TEST_BROKERS").unwrap_or_default();
    for i in 0..5 {
        let name = guard.topic(unique(&format!("gone{i}")));
        c.create_topic_and_wait(
            &NewTopicSpec {
                name: name.clone(),
                partitions: 1,
                replication_factor: 1,
                configs: Vec::new(),
            },
            false,
        )
        .await
        .unwrap();
        c.delete_topics(std::slice::from_ref(&name)).await.unwrap();
        let spec = ConnectSpec {
            bootstrap: brokers.split(',').map(str::to_string).collect(),
            client_id: "kaf-test".into(),
            security_protocol: SecurityProtocol::Plaintext,
            tls: None,
            sasl: None,
            timeout: Duration::from_secs(30),
            proxy: None,
        };
        let fresh = Client::connect(&spec).await.unwrap();
        let listed = fresh.list_topics(false).await.unwrap();
        assert!(
            !listed.iter().any(|t| t.name == name),
            "{name} still listed"
        );
    }
}
