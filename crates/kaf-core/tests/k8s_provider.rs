//! The k8s provider type (RFC 0011) against the k3d cluster of
//! `crates/kaf-k8s/tests/k3d/setup.sh`:
//!
//! ```sh
//! KAF_TEST_K8S_CONTEXT=k3d-kaf-test KAF_TEST_K8S_NAMESPACE=k8s-kafka \
//!     cargo test -p kaf-core --test k8s_provider
//! ```
//!
//! Skipped when the variables are unset. Update the count in `scripts/ci/k8s.sh` when adding tests.

use kaf_core::k8s::{Credentials, cluster_entry, select_listener};
use kaf_core::provider::{EntryChoice, Login, ProviderConfig, Refresh, Registry};
use kaf_k8s::{KubeContext, Scope};

#[tokio::test]
async fn k8s_provider_discovers_builds_and_refreshes_entries() {
    let (Ok(context), Ok(ns)) = (
        std::env::var("KAF_TEST_K8S_CONTEXT"),
        std::env::var("KAF_TEST_K8S_NAMESPACE"),
    ) else {
        eprintln!("skipped: set KAF_TEST_K8S_CONTEXT and KAF_TEST_K8S_NAMESPACE");
        return;
    };
    let cfg = ProviderConfig {
        name: "k3d".into(),
        type_id: "k8s".into(),
        settings: serde_yaml_ng::from_str(&format!("{{context: {context}, namespaces: [{ns}]}}"))
            .unwrap(),
    };
    let p = Registry::builtin().open(&cfg).unwrap();

    let status = p.status().await.unwrap();
    assert_eq!(status.login, Login::Delegated);
    assert_eq!(status.reachable, Some(true), "{:?}", status.notes);

    let found = p.discover().await.unwrap();
    assert!(found.warnings.is_empty(), "{:?}", found.warnings);
    let d = found
        .clusters
        .iter()
        .find(|d| d.path == format!("{ns}/my-cluster"))
        .unwrap_or_else(|| panic!("{:?}", found.clusters));
    assert_eq!((d.provider.as_str(), d.kind.as_str()), ("k3d", "strimzi"));

    let choice = EntryChoice {
        listener: Some("tls".into()),
        ..Default::default()
    };
    let entry = p.entry(d, &choice).unwrap().cluster;
    let source = entry.source.clone().unwrap();
    assert_eq!(
        (
            source.provider.as_str(),
            source.id.as_str(),
            source.kind.as_str()
        ),
        ("k3d", format!("{ns}/my-cluster").as_str(), "strimzi")
    );

    // The same entry as `kaf config add k8s my-cluster --listener tls`.
    let kube = KubeContext::connect(Some(&context), Some(&ns))
        .await
        .unwrap();
    let today = kaf_k8s::discover(&kube, &Scope::Namespace(ns.clone()))
        .await
        .unwrap();
    let dc = today
        .clusters
        .iter()
        .find(|c| c.name == "my-cluster")
        .unwrap();
    let listener = select_listener(dc, Some("tls")).unwrap();
    let expected = cluster_entry(dc, listener, &context, None, &Credentials::Auto)
        .unwrap()
        .cluster;
    let mut without_source = entry.clone();
    without_source.source = None;
    assert_eq!(
        serde_yaml_ng::to_string(&without_source).unwrap(),
        serde_yaml_ng::to_string(&expected).unwrap()
    );

    assert!(matches!(
        p.refresh(&entry).await.unwrap(),
        Refresh::Unchanged
    ));
    let mut stale = entry.clone();
    stale.brokers = vec!["stale.invalid:1".into()];
    match p.refresh(&stale).await.unwrap() {
        Refresh::Changed { cluster, changes } => {
            assert_eq!(cluster.brokers, entry.brokers);
            assert_eq!(changes.len(), 1, "{changes:?}");
        }
        other => panic!("expected a change, got {other:?}"),
    }
    let open = |settings: String| {
        Registry::builtin()
            .open(&ProviderConfig {
                name: "k3d".into(),
                type_id: "k8s".into(),
                settings: serde_yaml_ng::from_str(&settings).unwrap(),
            })
            .unwrap()
    };
    let paths = |d: kaf_core::provider::Discovery| -> Vec<String> {
        d.clusters.into_iter().map(|c| c.path).collect()
    };
    let other_kind = open(format!(
        "{{context: {context}, namespaces: [{ns}], kinds: [confluent]}}"
    ));
    assert!(paths(other_kind.discover().await.unwrap()).is_empty());
    let everywhere = open(format!("{{context: {context}}}"));
    assert!(paths(everywhere.discover().await.unwrap()).contains(&format!("{ns}/my-cluster")));

    let mut gone = entry;
    gone.source.as_mut().unwrap().id = format!("{ns}/no-such-cluster");
    assert!(matches!(p.refresh(&gone).await.unwrap(), Refresh::Gone));
}
