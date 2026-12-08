//! End to end through the Kubernetes tunnel (RFC 0007): admin, produce and
//! consume against brokers that are only reachable through port-forwards.
//!
//! Needs a Kafka cluster in Kubernetes whose advertised listeners are pod DNS
//! names, e.g. the k3d setup in `docs/rfc/0007-kubernetes-and-tunneling.md`:
//!
//! ```sh
//! KAF_TEST_K8S_VIA=k8s://k3d-kaf-test/k8s-kafka \
//! KAF_TEST_K8S_BOOTSTRAP=kafka-bootstrap.k8s-kafka.svc:19092 \
//!     cargo test -p kaf-core --test k8s_tunnel
//! ```
//!
//! Skipped when the variables are unset.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use kaf_core::client::{Client, NewTopicSpec};
use kaf_core::config::{Cluster, Config};
use kaf_core::profile::{Overrides, Profile};
use kaf_core::via;
use krafka::consumer::AutoOffsetReset;
use krafka::{Kafka, ProxyConfig, Record};

fn env() -> Option<(String, String)> {
    match (
        std::env::var("KAF_TEST_K8S_VIA"),
        std::env::var("KAF_TEST_K8S_BOOTSTRAP"),
    ) {
        (Ok(v), Ok(b)) => Some((v, b)),
        _ => {
            eprintln!("skipped: set KAF_TEST_K8S_VIA and KAF_TEST_K8S_BOOTSTRAP");
            None
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn admin_produce_consume_through_k8s_tunnel() {
    let Some((via_url, bootstrap)) = env() else {
        return;
    };
    let config = Config {
        current_cluster: "k8s".into(),
        clusters: vec![Cluster {
            name: "k8s".into(),
            brokers: vec![bootstrap.clone()],
            via: Some(via_url),
            ..Default::default()
        }],
        ..Default::default()
    };
    let profile = Profile::select(&config, &Overrides::default()).unwrap();
    let route = via::start(&profile.via().unwrap().unwrap()).await.unwrap();
    assert!(route.is_tunneled());
    let mut spec = profile.connect_spec().unwrap();
    spec.proxy = route.proxy();

    // Admin through the tunnel; the brokers advertise pod DNS names.
    let client = Client::connect(&spec).await.unwrap();
    let cluster = client.describe_cluster().await.unwrap();
    assert!(!cluster.brokers.is_empty());
    assert!(
        cluster.brokers.iter().all(|b| b.host.contains(".svc")),
        "{:?}",
        cluster.brokers
    );

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let topic = format!("k8s-it-{nanos}");
    client
        .create_topic(
            &NewTopicSpec {
                name: topic.clone(),
                partitions: 6,
                replication_factor: -1,
                configs: Vec::new(),
            },
            false,
        )
        .await
        .unwrap();

    // Produce and consume with the same proxy settings kaf-client uses.
    let p = spec.proxy.clone().unwrap();
    let (user, pass) = p.credentials.clone().unwrap();
    let kafka = Kafka::builder(bootstrap)
        .client_id("kaf-k8s-it")
        .proxy(ProxyConfig::with_credentials(p.address, user, pass))
        .connect()
        .await
        .unwrap();
    let producer = kafka.producer().build().await.unwrap();
    for i in 0..30 {
        let m = producer
            .send(Record::new(&topic, format!("v{i}")).key(format!("k{i}")))
            .await
            .unwrap();
        assert!(m.offset >= 0);
    }
    producer.close().await.unwrap();

    let consumer = kafka
        .consumer(format!("k8s-it-{nanos}"))
        .auto_offset_reset(AutoOffsetReset::Earliest)
        .enable_auto_commit(false)
        .build()
        .await
        .unwrap();
    consumer.subscribe([topic.as_str()]).await.unwrap();
    let mut seen = std::collections::BTreeSet::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while seen.len() < 30 && tokio::time::Instant::now() < deadline {
        for r in consumer.poll(Duration::from_secs(1)).await.unwrap() {
            seen.insert((r.partition, r.value_str().unwrap_or_default().to_string()));
        }
    }
    consumer.close().await.unwrap();
    assert_eq!(seen.len(), 30, "all records consumed");
    let partitions: std::collections::BTreeSet<_> = seen.iter().map(|(p, _)| *p).collect();
    assert!(
        partitions.len() > 1,
        "records spread over several partitions (and brokers)"
    );

    let deleted = client
        .delete_topics(std::slice::from_ref(&topic))
        .await
        .unwrap();
    assert!(deleted.iter().all(|(_, r)| r.is_ok()));
    assert!(route.last_error().is_none(), "{:?}", route.last_error());
}
