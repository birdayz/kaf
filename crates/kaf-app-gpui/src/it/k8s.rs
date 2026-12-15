//! Cluster management of the desktop app (RFC 0011) against the k3d cluster
//! of `crates/kaf-k8s/tests/k3d/setup.sh`: the backend's manager discovers the
//! k8s provider and imports a cluster, the check runs through its `k8s://`
//! tunnel, and the new entry connects like a desktop session does.
//!
//! ```sh
//! KUBECONFIG=$PWD/target/kaf-test.kubeconfig KAF_TEST_K8S_CONTEXT=k3d-kaf-test \
//!     KAF_TEST_K8S_NAMESPACE=k8s-kafka cargo test -p kaf-app-gpui it::k8s
//! ```
//!
//! Skipped when the variables are unset. Update the count in `scripts/ci/k8s.sh` when adding tests.

use kaf_core::manage::{DiscKey, Event, Job, Op};
use kaf_core::provider::EntryCredentials;

use super::*;
use crate::source::{self, Cmd, Status, entry_of, profile_of};

#[tokio::test(flavor = "multi_thread")]
async fn an_imported_k8s_cluster_connects_through_its_via() {
    let (Ok(context), Ok(ns)) = (
        std::env::var("KAF_TEST_K8S_CONTEXT"),
        std::env::var("KAF_TEST_K8S_NAMESPACE"),
    ) else {
        eprintln!("skipped: set KAF_TEST_K8S_CONTEXT and KAF_TEST_K8S_NAMESPACE");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("config");
    std::fs::write(
        &path,
        format!(
            "providers:\n  - {{name: k3d, type: k8s, context: {context}, namespaces: [{ns}]}}\n"
        ),
    )
    .unwrap();
    // No --via: the entry's own route must be used.
    let mut backend =
        source::start(source::Mode::Kafka, Some(path.clone()), None, &mut None).unwrap();
    let link = backend.manage.as_mut().expect("a managed config");
    let mut events = link.events.take().unwrap();
    let mut next = async || {
        tokio::time::timeout(Duration::from_secs(90), events.recv())
            .await
            .expect("the manager answered in time")
            .expect("the manager runs")
    };
    link.jobs
        .send(Job {
            id: 0,
            op: Op::Discover {
                only: Some("k3d".into()),
            },
        })
        .unwrap();
    let found = loop {
        if let Event::Discovered(p, r) = next().await {
            assert_eq!(p, "k3d");
            break r.unwrap_or_else(|f| panic!("{f:?}"));
        }
    };
    let d = found
        .clusters
        .iter()
        .find(|d| d.path == format!("{ns}/my-cluster"))
        .unwrap_or_else(|| panic!("{:?}", found.clusters));
    link.jobs
        .send(Job {
            id: 1,
            op: Op::Import {
                provider: "k3d".into(),
                clusters: vec![DiscKey::of(d)],
                creds: EntryCredentials::Auto,
            },
        })
        .unwrap();
    let name = loop {
        match next().await {
            Event::Done(1, r) => break r.unwrap_or_else(|f| panic!("{f:?}")).select.unwrap(),
            Event::NeedsCredentials { missing, .. } => panic!("{missing:?}"),
            _ => {}
        }
    };
    let checked = loop {
        if let Event::Checked {
            cluster, result, ..
        } = next().await
        {
            assert_eq!(cluster, name);
            break result;
        }
    };
    let summary = checked.unwrap_or_else(|e| panic!("check through the tunnel: {e}"));
    assert!(summary.starts_with("3 brokers"), "{summary}");

    let saved = Config::load(&kaf_core::config::ConfigPath {
        path,
        explicit: true,
    })
    .unwrap();
    let c = saved.cluster(&name).unwrap();
    assert_eq!(
        c.via.as_deref(),
        Some(format!("k8s://{context}/{ns}").as_str())
    );
    // What the app does with a new entry: a new slot, probed, topics listed.
    let slot = backend.clusters.len();
    backend
        .tx
        .send(Cmd::AddCluster {
            slot,
            entry: entry_of(c),
            profile: Some(Box::new(profile_of(c, &[], None).unwrap())),
        })
        .unwrap();
    backend.tx.send(Cmd::Probe(slot)).unwrap();
    loop {
        match next_msg(&mut backend.rx).await {
            Msg::Status {
                cluster,
                status: Status::Ok { brokers, .. },
            } if cluster == slot => {
                assert_eq!(brokers, 3);
                break;
            }
            Msg::Status {
                status: Status::Err(e),
                ..
            } => panic!("session through the tunnel: {e}"),
            _ => {}
        }
    }
    backend.tx.send(Cmd::ListTopics(slot)).unwrap();
    loop {
        if let Msg::Topics {
            cluster, result, ..
        } = next_msg(&mut backend.rx).await
            && cluster == slot
        {
            result.unwrap_or_else(|e| panic!("topics through the tunnel: {e}"));
            break;
        }
    }
}
