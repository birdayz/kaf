use std::sync::Arc;

use super::*;

fn config(text: &str) -> Config {
    Config::parse(text).unwrap()
}

fn d(provider: &str, path: &str, kind: &str) -> Discovered {
    Discovered {
        provider: provider.into(),
        id: path.into(),
        path: path.into(),
        kind: kind.into(),
        state: "ready".into(),
        network: "cluster".into(),
        auth: "none".into(),
        bootstrap: "b:9092".into(),
        name: format!("k8s/{path}"),
        detail: Arc::new(()),
    }
}

const TWO: &str = "current-cluster: a\nproviders:\n- {name: eu, type: k8s, context: prod-eu}\n- {name: us, type: k8s, context: prod-us}\nclusters:\n\
    - {name: a, brokers: [x:1], source: {provider: eu, id: kafka/a, kind: strimzi}}\n\
    - {name: b, brokers: [x:1], source: {provider: us, id: kafka/b}}\n\
    - {name: c, brokers: [x:1]}\n";

#[test]
fn add_checks_name_uniqueness_and_settings() {
    let r = Registry::builtin();
    let mut c = config(TWO);
    let cfg = |name: &str, settings: &str| ProviderConfig {
        name: name.into(),
        type_id: "k8s".into(),
        settings: serde_yaml_ng::from_str(settings).unwrap(),
    };
    add(&mut c, &r, cfg("dev", "context: kind-dev")).unwrap();
    assert_eq!(c.providers.len(), 3);
    let e = add(&mut c, &r, cfg("dev", "context: x"))
        .unwrap_err()
        .to_string();
    assert_eq!(e, "provider \"dev\" already exists; pick another name");
    let e = add(&mut c, &r, cfg(" ", "{}")).unwrap_err().to_string();
    assert!(e.contains("has no name"), "{e}");
    let e = add(&mut c, &r, cfg("bad", "kinds: [kafka]"))
        .unwrap_err()
        .to_string();
    assert!(e.contains("unknown kind"), "{e}");
    assert_eq!(c.providers.len(), 3);
}

#[test]
fn update_renames_sources_and_rejects_bad_changes() {
    let r = Registry::builtin();
    let mut c = config(TWO);
    let n = update(&mut c, &r, "eu", |p| p.name = "europe".into()).unwrap();
    assert_eq!(n, 1);
    assert_eq!(
        c.cluster("a").unwrap().source.as_ref().unwrap().provider,
        "europe"
    );
    assert_eq!(
        c.cluster("b").unwrap().source.as_ref().unwrap().provider,
        "us"
    );
    update(&mut c, &r, "europe", |p| {
        p.settings.insert("namespaces".into(), vec!["kafka"].into());
    })
    .unwrap();
    assert!(
        c.provider("europe")
            .unwrap()
            .settings
            .contains_key("namespaces")
    );

    let before = format!("{:?}", c.providers);
    let err = |c: &mut Config, f: &dyn Fn(&mut ProviderConfig)| {
        update(c, &r, "europe", f).unwrap_err().to_string()
    };
    assert!(err(&mut c, &|p| p.name = "us".into()).contains("\"us\" already exists"));
    assert!(err(&mut c, &|p| p.type_id = "msk".into()).contains("type of a provider can't change"));
    assert!(
        err(&mut c, &|p| {
            p.settings.insert("kinds".into(), "zookeeper".into());
        })
        .starts_with("provider \"europe\"")
    );
    assert_eq!(format!("{:?}", c.providers), before);
    let e = update(&mut c, &r, "nope", |_| {}).unwrap_err().to_string();
    assert_eq!(e, "provider \"nope\" is not configured");
}

#[test]
fn remove_keeps_entries_without_source_or_takes_them_along() {
    let mut c = config(TWO);
    let r = remove(&mut c, "eu", false).unwrap();
    assert_eq!(r.provider.name, "eu");
    assert_eq!(r.detached, ["a"]);
    assert!(r.clusters.is_empty());
    assert!(c.cluster("a").unwrap().source.is_none());
    assert_eq!(c.current_cluster, "a");

    let mut c = config(TWO);
    remove(&mut c, "us", true).unwrap();
    assert_eq!(
        c.current_cluster, "a",
        "only a removed current cluster is unset"
    );
    assert!(c.cluster("b").is_none());

    let mut c = config(TWO);
    let r = remove(&mut c, "eu", true).unwrap();
    assert_eq!(
        r.clusters
            .iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>(),
        ["a"]
    );
    assert!(c.cluster("a").is_none() && c.current_cluster.is_empty());
    assert_eq!(c.clusters.len(), 2);
    assert!(matches!(
        remove(&mut c, "eu", true),
        Err(Error::NotConfigured(_))
    ));

    let mut c = config(
        "providers:\n- {name: ci, type: fake, client-secret: 'keyring:kaf/provider/ci', other: 'keyring:svc/x', plain: 'keyring:kaf/prod/sasl'}\n",
    );
    let refs = remove(&mut c, "ci", false).unwrap().keyring_refs();
    assert_eq!(
        refs.iter().map(|r| r.reference()).collect::<Vec<_>>(),
        ["keyring:kaf/provider/ci"]
    );
}

#[test]
fn added_matches_provider_id_and_kind() {
    let c = config(TWO);
    assert_eq!(added(&c, &d("eu", "kafka/a", "strimzi")).unwrap().name, "a");
    assert!(added(&c, &d("eu", "kafka/a", "redpanda")).is_none());
    assert!(added(&c, &d("us", "kafka/a", "strimzi")).is_none());
    // A source without kind matches any kind.
    assert_eq!(added(&c, &d("us", "kafka/b", "service")).unwrap().name, "b");
    assert_eq!(imported(&c, "eu").count(), 1);
}

#[test]
fn duplicate_names_are_found() {
    let c = config(TWO);
    assert_eq!(duplicate_name(&c.clusters), None);
    let mut twice = c.clusters.clone();
    twice.push(c.clusters[1].clone());
    assert_eq!(duplicate_name(&twice), Some("b"));
    assert_eq!(duplicate_name(&[]), None);
}

#[test]
fn same_import_needs_provider_id_and_kind() {
    let c = config(TWO);
    let a = c.cluster("a").unwrap();
    let mut new = a.clone();
    assert!(same_import(a, &new));
    new.source.as_mut().unwrap().kind = "redpanda".into();
    assert!(!same_import(a, &new));
    new.source.as_mut().unwrap().kind.clear();
    assert!(same_import(a, &new));
    new.source.as_mut().unwrap().id = "kafka/x".into();
    assert!(!same_import(a, &new));
    assert!(!same_import(c.cluster("c").unwrap(), a));
}

#[test]
fn select_by_path_name_or_last_segment() {
    let found = vec![
        d("eu", "kafka/orders", "strimzi"),
        d("eu", "kafka/orders", "redpanda"),
        d("eu", "kafka/billing", "strimzi"),
        d("eu", "other/billing", "service"),
    ];
    let w = |v: &[&str]| v.iter().map(ToString::to_string).collect::<Vec<_>>();
    let paths = |r: Result<Vec<&Discovered>>| -> Vec<String> {
        r.unwrap()
            .iter()
            .map(|d| format!("{}:{}", d.path, d.kind))
            .collect()
    };
    let err = |r: Result<Vec<&Discovered>>| r.unwrap_err().to_string();
    assert_eq!(
        paths(select("eu", &found, &w(&["kafka/billing"]), false, None)),
        ["kafka/billing:strimzi"]
    );
    assert_eq!(
        paths(select(
            "eu",
            &found,
            &w(&["k8s/other/billing"]),
            false,
            None
        )),
        ["other/billing:service"]
    );
    assert_eq!(
        paths(select(
            "eu",
            &found,
            &w(&["orders"]),
            false,
            Some("redpanda")
        )),
        ["kafka/orders:redpanda"]
    );
    let e = err(select("eu", &found, &w(&["orders"]), false, None));
    assert!(
        e.contains("matches several clusters: kafka/orders (strimzi), kafka/orders (redpanda)"),
        "{e}"
    );
    let e = err(select("eu", &found, &w(&["billing"]), false, None));
    assert!(e.contains("matches several"), "{e}");
    let e = err(select("eu", &found, &w(&["nope"]), false, Some("service")));
    assert_eq!(
        e,
        "provider \"eu\" has no cluster \"nope\"; found: other/billing"
    );
    assert_eq!(
        select("eu", &found, &[], true, Some("strimzi"))
            .unwrap()
            .len(),
        2
    );
    let e = err(select("eu", &found, &[], false, None));
    assert!(
        e.contains("found 4 clusters; name one") && e.contains("or pass --all"),
        "{e}"
    );
    assert_eq!(
        paths(select("eu", &found, &[], false, Some("service"))),
        ["other/billing:service"]
    );
    let e = err(select("eu", &found, &w(&["x"]), true, None));
    assert!(e.contains("not both"), "{e}");
    let e = err(select("eu", &[], &[], true, None));
    assert_eq!(e, "provider \"eu\" found no clusters");
    // Naming a cluster twice imports it once.
    assert_eq!(
        select(
            "eu",
            &found,
            &w(&["kafka/billing", "k8s/kafka/billing"]),
            false,
            None
        )
        .unwrap()
        .len(),
        1
    );
}

#[tokio::test]
async fn sync_scopes_and_failures() {
    let r = Registry::builtin();
    let c = config(TWO);
    let e = sync(&c, &r, &SyncScope::Clusters(vec!["c".into()]))
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("\"c\" has no source: block"), "{e}");
    let e = sync(&c, &r, &SyncScope::Clusters(vec!["zz".into()]))
        .await
        .unwrap_err()
        .to_string();
    assert!(e.contains("\"zz\" not found"), "{e}");
    let e = sync(&c, &r, &SyncScope::Provider("zz".into()))
        .await
        .unwrap_err()
        .to_string();
    assert_eq!(e, "provider \"zz\" is not configured");

    let orphan =
        config("clusters:\n- {name: o, brokers: [x:1], source: {provider: gone, id: kafka/o}}\n");
    let s = sync(&orphan, &r, &SyncScope::All).await.unwrap();
    assert_eq!(s.len(), 1);
    assert!(
        matches!(&s[0].outcome, Outcome::Failed { error } if error == "provider \"gone\" is not configured")
    );
    assert_eq!(
        serde_json::to_string(&s[0]).unwrap(),
        r#"{"name":"o","provider":"gone","result":"failed","error":"provider \"gone\" is not configured"}"#
    );
}

#[test]
fn apply_replaces_changed_entries() {
    let mut c = config(TWO);
    let mut updated = c.cluster("a").unwrap().clone();
    updated.brokers = vec!["y:2".into()];
    let synced = vec![
        Synced {
            name: "a".into(),
            provider: "eu".into(),
            outcome: Outcome::Changed {
                changes: vec![],
                cluster: Box::new(updated),
            },
        },
        Synced {
            name: "b".into(),
            provider: "us".into(),
            outcome: Outcome::Gone,
        },
    ];
    assert_eq!(apply(&mut c, &synced), 1);
    assert_eq!(c.cluster("a").unwrap().brokers, ["y:2"]);
    assert_eq!(
        serde_json::to_string(&synced[1]).unwrap(),
        r#"{"name":"b","provider":"us","result":"gone"}"#
    );
}
