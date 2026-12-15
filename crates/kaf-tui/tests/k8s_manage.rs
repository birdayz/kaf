//! Cluster management of `kaf ui` (RFC 0011) against the k3d cluster of
//! `crates/kaf-k8s/tests/k3d/setup.sh`: discover the k8s provider, import a
//! cluster, check it through its `k8s://` tunnel and open a session on it.
//!
//! ```sh
//! KUBECONFIG=$PWD/target/kaf-test.kubeconfig KAF_TEST_K8S_CONTEXT=k3d-kaf-test \\
//!     KAF_TEST_K8S_NAMESPACE=k8s-kafka cargo test -p kaf-tui --test k8s_manage
//! ```
//!
//! Skipped when the variables are unset. Update the count in `scripts/ci/k8s.sh` when adding tests.

use std::sync::Arc;

use futures::FutureExt;
use std::time::Duration;

use kaf_core::config::{Config, ConfigPath};
use kaf_core::onboarding::SecretStore;
use kaf_core::profile::Profile;
use kaf_core::provider::{EntryCredentials, Registry};
use kaf_tui::manage::{Connect, DiscKey, Env, Event, Job, Manager, Op, System, WORDS};
use kaf_tui::mutate::{CreateTopicSpec, Mutation};
use kaf_tui::source::{Focus, Request, Session, Target, Update};

#[tokio::test(flavor = "multi_thread")]
async fn discover_import_and_check_a_k8s_cluster() {
    let (Ok(context), Ok(ns)) = (
        std::env::var("KAF_TEST_K8S_CONTEXT"),
        std::env::var("KAF_TEST_K8S_NAMESPACE"),
    ) else {
        eprintln!("skipped: set KAF_TEST_K8S_CONTEXT and KAF_TEST_K8S_NAMESPACE");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let at = ConfigPath {
        path: dir.path().join("config"),
        explicit: true,
    };
    let text = format!(
        "providers:\n  - {{name: k3d, type: k8s, context: {context}, namespaces: [{ns}]}}\n"
    );
    std::fs::write(&at.path, &text).unwrap();
    let env = Env {
        at: at.clone(),
        registry: Arc::new(Registry::builtin()),
        local: Arc::new(System),
        check: Arc::new(Connect),
        probe: None,
        secret_store: SecretStore::Inline,
        discover_timeout: Duration::from_secs(60),
        words: WORDS,
        auto_detect_local: true,
        before_check: None,
    };
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let config = Arc::new(Config::parse(&text).unwrap());
    let m = Manager::spawn(&tokio::runtime::Handle::current(), env, config, tx);
    let mut next = async || loop {
        if let Update::Manage(e) = rx.recv().await.expect("manager event").update {
            return e;
        }
    };

    m.send(Job {
        id: 0,
        op: Op::Discover {
            only: Some("k3d".into()),
        },
    });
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

    m.send(Job {
        id: 1,
        op: Op::Import {
            provider: "k3d".into(),
            clusters: vec![DiscKey::of(d)],
            creds: EntryCredentials::Auto,
        },
    });
    let name = loop {
        match next().await {
            Event::Done(1, r) => break r.unwrap_or_else(|f| panic!("{f:?}")).select.unwrap(),
            Event::NeedsCredentials { missing, .. } => panic!("{missing:?}"),
            _ => {}
        }
    };
    let saved = Config::load(&at).unwrap();
    let c = saved.cluster(&name).unwrap();
    assert_eq!(c.source.as_ref().unwrap().provider, "k3d");
    assert_eq!(
        c.via.as_deref(),
        Some(format!("k8s://{context}/{ns}").as_str())
    );

    let checked = loop {
        if let Event::Checked {
            cluster, result, ..
        } = next().await
        {
            assert_eq!(cluster, name);
            break result;
        }
    };
    let summary = checked.unwrap_or_else(|e| panic!("through the tunnel: {e}"));
    assert!(summary.starts_with("3 brokers"), "{summary}");

    // A session on the entry lists topics after connecting: its tunnel
    // outlives the connect.
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let profile = Profile {
        name: Some(name.clone()),
        cluster: c.clone(),
        providers: Vec::new(),
    };
    let session = Session::spawn(
        &tokio::runtime::Handle::current(),
        Target::Live(Box::new(profile)),
        1,
        tx,
    );
    let mut wait = async |what: &str, f: &dyn Fn(&Update) -> Option<Result<(), String>>| {
        tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let u = rx.recv().await.expect("session update").update;
                if let Update::Conn(kaf_tui::model::ConnState::Failed(e)) = &u {
                    return Err(e.message.clone());
                }
                if let Some(r) = f(&u) {
                    return r;
                }
            }
        })
        .await
        .unwrap_or_else(|_| Err(format!("no {what} within 60s")))
        .unwrap_or_else(|e| panic!("{what} through the tunnel: {e}"));
    };
    wait("topics", &|u| match u {
        Update::Topics(r) => Some(r.as_ref().map(drop).map_err(|f| f.message.clone())),
        _ => None,
    })
    .await;
    // Partition leaders on every broker: later connections need the tunnel too.
    let topic = kaf_testkit::unique("tui-it");
    session.send(Request::Mutate(
        1,
        Mutation::CreateTopic(CreateTopicSpec {
            name: topic.clone(),
            partitions: Some(6),
            replication_factor: Some(1),
            configs: Vec::new(),
        }),
    ));
    let mutated = |u: &Update| match u {
        Update::Mutated { result, .. } => {
            Some(result.as_ref().map(drop).map_err(|f| f.message.clone()))
        }
        _ => None,
    };
    wait("create topic", &mutated).await;
    session.send(Request::Focus(Focus::Topic(topic.clone())));
    // The topic goes again even when reading it fails (kaf-test-sweep knows
    // the prefix for runs that were killed).
    let detail = std::panic::AssertUnwindSafe(wait("topic detail", &|u| match u {
        Update::Topic(n, Ok(d)) if *n == topic && d.partitions.len() == 6 => Some(Ok(())),
        Update::Topic(n, Err(f)) if *n == topic => Some(Err(f.message.clone())),
        _ => None,
    }))
    .catch_unwind()
    .await;
    session.send(Request::Mutate(2, Mutation::DeleteTopic(topic)));
    wait("delete topic", &mutated).await;
    if let Err(panic) = detail {
        std::panic::resume_unwind(panic);
    }
}
