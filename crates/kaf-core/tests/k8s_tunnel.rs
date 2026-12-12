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
//! Skipped when the variables are unset. Update the count in `scripts/ci/k8s.sh` when adding tests.

use std::collections::BTreeSet;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use kaf_core::client::{
    Client, ConsumeOptions, NewTopicSpec, ProduceRecord, ProducerOptions, StartOffset,
};
use kaf_core::config::{Cluster, Config};
use kaf_core::profile::{Overrides, Profile};
use kaf_core::via;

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

    // Produce and consume with kaf's own client, through the same tunnel.
    let producer = client.producer(&ProducerOptions::default()).await.unwrap();
    let mut pending = Vec::new();
    for i in 0..30 {
        let r = ProduceRecord {
            key: Some(Bytes::from(format!("k{i}"))),
            value: Some(Bytes::from(format!("v{i}"))),
            ..Default::default()
        };
        pending.push(producer.enqueue(&topic, r).await.unwrap());
    }
    for p in pending {
        assert!(p.await.unwrap().offset >= 0);
    }
    producer.close().await.unwrap();

    let mut stream = client
        .consume(&ConsumeOptions {
            topic: topic.clone(),
            partitions: None,
            start: StartOffset::Earliest,
            follow: false,
            read_committed: false,
        })
        .await
        .unwrap();
    let mut seen = BTreeSet::new();
    let deadline = Duration::from_secs(60);
    tokio::time::timeout(deadline, async {
        while let Some(batch) = stream.next_batch().await.unwrap() {
            for r in batch {
                seen.insert((r.partition, r.value.unwrap_or_default()));
            }
        }
    })
    .await
    .expect("consume reaches the end snapshot");
    stream.close().await.unwrap();
    assert_eq!(seen.len(), 30, "all records consumed");
    let partitions: BTreeSet<_> = seen.iter().map(|(p, _)| *p).collect();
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

/// Needs the full `crates/kaf-k8s/tests/k3d/setup.sh` cluster: Strimzi-shaped
/// resources with a mutual-TLS listener and a stand-in Schema Registry.
/// Set `KAF_TEST_K8S_CONTEXT` and `KAF_TEST_K8S_NAMESPACE`.
#[tokio::test(flavor = "multi_thread")]
async fn discovered_mtls_listener_and_registry_through_the_tunnel() {
    use kaf_core::config::Config;
    use kaf_core::k8s::{Credentials, cluster_entry, select_listener};
    use kaf_k8s::{KubeContext, Scope};

    let (Ok(context), Ok(ns)) = (
        std::env::var("KAF_TEST_K8S_CONTEXT"),
        std::env::var("KAF_TEST_K8S_NAMESPACE"),
    ) else {
        eprintln!("skipped: set KAF_TEST_K8S_CONTEXT and KAF_TEST_K8S_NAMESPACE");
        return;
    };
    let kube = KubeContext::connect(Some(&context), Some(&ns))
        .await
        .unwrap();
    let found = kaf_k8s::discover(&kube, &Scope::Namespace(ns.clone()))
        .await
        .unwrap();
    let cluster = found
        .clusters
        .iter()
        .find(|c| c.name == "my-cluster")
        .unwrap();
    let listener = select_listener(cluster, Some("tls")).unwrap();
    let mut entry = cluster_entry(cluster, listener, &context, None, &Credentials::Auto)
        .unwrap()
        .cluster;
    entry.schema_registry_url = format!("http://schema-registry.{ns}.svc:8081");
    let tls = entry.tls.clone().unwrap();
    assert!(tls.clientkeyfile.starts_with("k8s-secret:"), "{tls:?}");
    let config = Config {
        current_cluster: entry.name.clone(),
        clusters: vec![entry],
        ..Default::default()
    };
    let profile = Profile::select(&config, &Overrides::default()).unwrap();

    // The CA, client certificate and key are read from Secrets into memory.
    let route = via::start(&profile.via().unwrap().unwrap()).await.unwrap();
    let mut spec = profile.connect_spec().unwrap();
    let t = spec.tls.as_ref().unwrap();
    assert!(t.ca_pem.is_some() && t.client_identity.is_some());
    assert!(t.ca_file.is_none() && t.client_cert_file.is_none() && t.client_key_file.is_none());
    spec.proxy = route.proxy();
    let client = Client::connect(&spec).await.unwrap();
    assert_eq!(client.describe_cluster().await.unwrap().brokers.len(), 3);

    // The Schema Registry Service is reached through the same tunnel.
    let registry = profile.schema_registry_via(Some(&route)).unwrap().unwrap();
    assert_eq!(
        registry.subjects(None, false).await.unwrap(),
        ["k8s-demo-value"]
    );
    assert!(route.last_error().is_none(), "{:?}", route.last_error());
}
