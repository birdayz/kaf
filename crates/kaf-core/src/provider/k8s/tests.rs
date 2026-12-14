use kaf_k8s::{KafkaUser, Listener, SecretKeyRef};

use super::*;
use crate::provider::Change;

fn provider(settings: &str) -> K8sProvider {
    let settings: Mapping = serde_yaml_ng::from_str(settings).unwrap();
    K8sProvider::new(&ProviderConfig {
        name: "prod-eu".into(),
        type_id: TYPE_ID.into(),
        settings,
    })
    .unwrap()
}

fn listener(name: &str, bootstrap: &str, tls: bool, auth: Auth) -> Listener {
    Listener {
        name: name.into(),
        bootstrap: bootstrap.into(),
        tls,
        auth,
        external: false,
        ca: tls.then(|| SecretKeyRef::new("kafka", "my-cluster-cluster-ca-cert", "ca.crt")),
    }
}

fn user(name: &str, auth: Auth) -> KafkaUser {
    let tls = auth == Auth::Tls;
    KafkaUser {
        name: name.into(),
        username: format!("{name}-principal"),
        password: (!tls).then(|| SecretKeyRef::new("kafka", name, "password")),
        certificate: tls.then(|| SecretKeyRef::new("kafka", name, "user.crt")),
        key: tls.then(|| SecretKeyRef::new("kafka", name, "user.key")),
        auth,
    }
}

fn strimzi() -> DiscoveredCluster {
    DiscoveredCluster {
        namespace: "kafka".into(),
        name: "my-cluster".into(),
        source: Source::Strimzi,
        ready: Some(true),
        listeners: vec![
            listener(
                "plain",
                "my-cluster-kafka-bootstrap.kafka.svc:9092",
                false,
                Auth::None,
            ),
            listener(
                "scram",
                "my-cluster-kafka-bootstrap.kafka.svc:9094",
                true,
                Auth::ScramSha512,
            ),
            listener(
                "mtls",
                "my-cluster-kafka-bootstrap.kafka.svc:9093",
                true,
                Auth::Tls,
            ),
        ],
        schema_registry: None,
        schema_registry_ca: None,
        users: vec![user("app", Auth::ScramSha512), user("cert", Auth::Tls)],
    }
}

fn redpanda() -> DiscoveredCluster {
    DiscoveredCluster {
        namespace: "redpanda".into(),
        name: "rp".into(),
        source: Source::Redpanda,
        ready: None,
        listeners: vec![listener(
            "internal",
            "rp.redpanda.svc:9093",
            true,
            Auth::ScramSha256,
        )],
        schema_registry: Some("https://rp.redpanda.svc:8081".into()),
        schema_registry_ca: Some(SecretKeyRef::new("redpanda", "rp-ca", "ca.crt")),
        users: vec![user("rp-user", Auth::ScramSha256)],
    }
}

fn service() -> DiscoveredCluster {
    DiscoveredCluster {
        namespace: "default".into(),
        name: "kafka".into(),
        source: Source::Service,
        ready: Some(false),
        listeners: vec![listener(
            "kafka",
            "kafka.default.svc:9092",
            false,
            Auth::Unknown,
        )],
        schema_registry: None,
        schema_registry_ca: None,
        users: vec![],
    }
}

fn yaml(c: &Cluster) -> String {
    serde_yaml_ng::to_string(c).unwrap()
}

/// RFC 0011 "Ported code": the k8s type builds exactly today's
/// `config add k8s` entries, plus `source:`.
#[test]
fn entries_equal_todays_config_add_k8s_entries_plus_source() {
    let p = provider("context: prod-eu");
    let password = Credentials::Password {
        username: "u".into(),
        password: "env:PW".into(),
    };
    let cases: Vec<(
        DiscoveredCluster,
        Option<&str>,
        Credentials,
        EntryCredentials,
    )> = vec![
        (strimzi(), None, Credentials::Auto, EntryCredentials::Auto),
        (
            strimzi(),
            Some("scram"),
            Credentials::Auto,
            EntryCredentials::Auto,
        ),
        (
            strimzi(),
            Some("mtls"),
            Credentials::User("cert".into()),
            EntryCredentials::User("cert".into()),
        ),
        (redpanda(), None, Credentials::Auto, EntryCredentials::Auto),
        (service(), None, Credentials::Auto, EntryCredentials::Auto),
        (
            service(),
            None,
            password.clone(),
            EntryCredentials::Password {
                username: "u".into(),
                password: "env:PW".into(),
            },
        ),
    ];
    for (d, listener, creds, choice_creds) in cases {
        let l = select_listener(&d, listener).unwrap();
        let today = cluster_entry(&d, l, "prod-eu", None, &creds).unwrap();
        let discovered = p.discovered(d.clone(), "prod-eu");
        let choice = EntryChoice {
            listener: listener.map(str::to_string),
            credentials: choice_creds,
            ..Default::default()
        };
        let mut e = p.entry(&discovered, &choice).unwrap();
        assert_eq!(e.notes, today.notes);
        assert_eq!(
            e.cluster.source,
            Some(ClusterSource {
                provider: "prod-eu".into(),
                id: format!("{}/{}", d.namespace, d.name),
                kind: d.source.as_str().into(),
                extra: Mapping::new(),
            })
        );
        e.cluster.source = None;
        assert_eq!(
            yaml(&e.cluster),
            yaml(&today.cluster),
            "{}",
            d.config_name()
        );
    }
}

#[test]
fn entry_names_and_errors() {
    let p = provider("context: prod-eu");
    let d = p.discovered(strimzi(), "prod-eu");
    let named = EntryChoice {
        name: Some("mine".into()),
        ..Default::default()
    };
    let e = p.entry(&d, &named).unwrap();
    assert_eq!(e.cluster.name, "mine");
    assert_eq!(e.cluster.via.as_deref(), Some("k8s://prod-eu/kafka"));

    let err = |choice: EntryChoice| p.entry(&d, &choice).unwrap_err().to_string();
    let e = err(EntryChoice {
        listener: Some("nope".into()),
        ..Default::default()
    });
    assert!(e.contains("has no listener \"nope\""), "{e}");
    let e = err(EntryChoice {
        network: Some("private".into()),
        ..Default::default()
    });
    assert!(e.contains("network \"private\" does not apply"), "{e}");

    let other = provider("context: other");
    let mut foreign = other.discovered(strimzi(), "prod-eu");
    foreign.provider = "other".into();
    let e = p
        .entry(&foreign, &EntryChoice::default())
        .unwrap_err()
        .to_string();
    assert!(e.contains("discovered by provider \"other\""), "{e}");
    let mut opaque = d.clone();
    opaque.detail = Arc::new(());
    let e = p
        .entry(&opaque, &EntryChoice::default())
        .unwrap_err()
        .to_string();
    assert!(e.contains("not discovered by a k8s provider"), "{e}");
}

/// Front ends ask for exactly what an import lacks (RFC 0011 "TUI and desktop").
#[test]
fn missing_credentials_say_what_to_ask_for() {
    use crate::provider::Missing;
    let p = provider("context: prod-eu");
    let missing = |d: DiscoveredCluster, listener: Option<&str>| {
        let d = p.discovered(d, "prod-eu");
        let choice = EntryChoice {
            listener: listener.map(str::to_string),
            ..Default::default()
        };
        match p.entry(&d, &choice) {
            Err(Error::Credentials { message, missing }) => {
                assert!(!message.is_empty());
                Some(missing)
            }
            Err(e) => panic!("{e}"),
            Ok(_) => None,
        }
    };
    let mut nobody = redpanda();
    nobody.users.clear();
    assert_eq!(
        missing(nobody.clone(), None),
        Some(Missing::Password {
            mechanism: "SCRAM-SHA-256".into()
        })
    );
    let mut two = redpanda();
    two.users.push(user("other", Auth::ScramSha256));
    assert_eq!(
        missing(two, None),
        Some(Missing::User {
            users: vec!["rp-user".into(), "other".into()]
        })
    );
    let mut certs = strimzi();
    certs.users.push(user("cert2", Auth::Tls));
    assert_eq!(
        missing(certs, Some("mtls")),
        Some(Missing::User {
            users: vec!["cert".into(), "cert2".into()]
        })
    );
    assert_eq!(missing(redpanda(), None), None);
    assert_eq!(missing(service(), None), None);
    let mut no_certs = strimzi();
    no_certs.users.retain(|u| u.auth != Auth::Tls);
    let d = p.discovered(no_certs, "prod-eu");
    let choice = EntryChoice {
        listener: Some("mtls".into()),
        ..Default::default()
    };
    assert!(matches!(p.entry(&d, &choice), Err(Error::Entry(_))));
    let pw = EntryChoice {
        credentials: EntryCredentials::Password {
            username: "u".into(),
            password: "env:PW".into(),
        },
        ..Default::default()
    };
    nobody.users.clear();
    assert!(p.entry(&p.discovered(nobody, "prod-eu"), &pw).is_ok());
}

#[test]
fn discovered_rows_fill_the_shared_columns() {
    let p = provider("context: prod-eu");
    let row = |d: DiscoveredCluster| {
        let d = p.discovered(d, "prod-eu");
        (
            d.path,
            d.kind,
            d.state,
            d.network,
            d.auth,
            d.bootstrap,
            d.name,
        )
    };
    assert_eq!(
        row(strimzi()),
        (
            "kafka/my-cluster".into(),
            "strimzi".into(),
            "ready".into(),
            "cluster".into(),
            "none".into(),
            "my-cluster-kafka-bootstrap.kafka.svc:9092".into(),
            "k8s/kafka/my-cluster".into()
        )
    );
    let (_, kind, state, _, auth, ..) = row(redpanda());
    assert_eq!(
        (kind.as_str(), state.as_str(), auth.as_str()),
        ("redpanda", "unknown", "scram")
    );
    let (.., state, _, auth, _, _) = row(service());
    assert_eq!((state.as_str(), auth.as_str()), ("not-ready", "unknown"));

    let only = provider("{context: prod-eu, kinds: [redpanda]}");
    assert!(only.wanted(&redpanda()) && !only.wanted(&strimzi()));
    assert!(p.wanted(&service()));
}

#[test]
fn identity_names_context_and_namespaces() {
    assert_eq!(
        provider("context: prod-eu").identity(),
        "context prod-eu, all namespaces"
    );
    assert_eq!(
        provider("{namespaces: [kafka, redpanda]}").identity(),
        "current context, namespaces kafka, redpanda"
    );
}

#[test]
fn setup_checks_the_context_and_keeps_given_settings() {
    let kube = kaf_k8s::KubeContexts {
        names: vec!["kind-dev".into(), "prod-eu".into()],
        current: Some("kind-dev".into()),
    };
    let input = |name: Option<&str>, settings: &str| SetupInput {
        name: name.map(str::to_string),
        settings: serde_yaml_ng::from_str(settings).unwrap(),
    };
    let p = setup_with(input(None, "{namespaces: [kafka], future: 1}"), &kube).unwrap();
    assert_eq!((p.name.as_str(), p.type_id.as_str()), ("kind-dev", "k8s"));
    let s = K8sSettings::parse(&p.name, &p.settings).unwrap();
    assert_eq!(s.context.as_deref(), Some("kind-dev"));
    assert_eq!(s.namespaces, ["kafka"]);
    assert!(p.settings.contains_key("future"));

    let p = setup_with(input(Some("eu"), "context: prod-eu"), &kube).unwrap();
    assert_eq!(p.name, "eu");
    K8sType.open(&p).unwrap();

    let e = setup_with(input(None, "context: gone"), &kube)
        .unwrap_err()
        .to_string();
    assert!(
        e.contains("kube context \"gone\" not found; available: kind-dev, prod-eu"),
        "{e}"
    );
    let e = setup_with(input(None, "{}"), &kaf_k8s::KubeContexts::default())
        .unwrap_err()
        .to_string();
    assert!(e.contains("no current kube context"), "{e}");
    let e = setup_with(input(None, "kinds: [zookeeper]"), &kube)
        .unwrap_err()
        .to_string();
    assert!(e.contains("unknown kind \"zookeeper\""), "{e}");
}

fn saved(p: &K8sProvider, d: &DiscoveredCluster, listener: Option<&str>) -> Cluster {
    let mut c = p
        .entry(
            &p.discovered(d.clone(), "prod-eu"),
            &EntryChoice {
                listener: listener.map(str::to_string),
                ..Default::default()
            },
        )
        .unwrap()
        .cluster;
    c.read_only = true;
    c
}

fn listing(clusters: Vec<DiscoveredCluster>, warnings: &[&str]) -> kaf_k8s::Discovery {
    kaf_k8s::Discovery {
        clusters,
        warnings: warnings.iter().map(ToString::to_string).collect(),
    }
}

#[test]
fn refresh_keeps_the_listener_and_user_of_the_saved_entry() {
    let p = provider("context: prod-eu");
    let d = strimzi();
    let refresh = |saved: &Cluster, found: &kaf_k8s::Discovery| {
        refresh_from(&p, saved, "kafka", "my-cluster", found, "prod-eu").unwrap()
    };
    let mut two_users = d.clone();
    two_users.users.push(user("other", Auth::ScramSha512));
    let mut scram = saved(&p, &d, Some("scram"));
    assert!(matches!(
        refresh(&scram, &listing(vec![two_users.clone()], &[])),
        Refresh::Unchanged
    ));

    let mut moved = two_users.clone();
    moved.listeners[1].bootstrap = "my-cluster-kafka-bootstrap.kafka.svc:9095".into();
    scram.brokers = vec![d.listeners[1].bootstrap.clone()];
    let Refresh::Changed { cluster, changes } = refresh(&scram, &listing(vec![moved.clone()], &[]))
    else {
        panic!("expected a change");
    };
    assert_eq!(
        changes,
        [Change {
            field: "brokers".into(),
            before: Some(r#"["my-cluster-kafka-bootstrap.kafka.svc:9094"]"#.into()),
            after: Some(r#"["my-cluster-kafka-bootstrap.kafka.svc:9095"]"#.into()),
        }]
    );
    assert_eq!(cluster.sasl.as_ref().unwrap().username, "app-principal");

    // Without a listener of the same kind, the preferred one is used.
    moved.listeners.remove(1);
    let Refresh::Changed { cluster, changes } = refresh(&scram, &listing(vec![moved], &[])) else {
        panic!("expected a change");
    };
    let fields: Vec<&str> = changes.iter().map(|c| c.field.as_str()).collect();
    assert_eq!(fields, ["brokers", "security-protocol", "SASL", "TLS"]);
    assert_eq!(changes[2].after, None);
    assert_eq!(cluster.security_protocol, "PLAINTEXT");
    assert!(cluster.read_only);

    let mtls = saved(&p, &d, Some("mtls"));
    assert!(matches!(
        refresh(&mtls, &listing(vec![two_users], &[])),
        Refresh::Unchanged
    ));
}

#[test]
fn refresh_reports_gone_only_on_a_complete_listing() {
    let p = provider("context: prod-eu");
    let s = saved(&p, &strimzi(), None);
    let r = refresh_from(
        &p,
        &s,
        "kafka",
        "my-cluster",
        &listing(vec![service()], &[]),
        "prod-eu",
    );
    assert!(matches!(r, Ok(Refresh::Gone)));
    let e = refresh_from(
        &p,
        &s,
        "kafka",
        "my-cluster",
        &listing(vec![], &["cannot list kafkas.kafka.strimzi.io: forbidden"]),
        "prod-eu",
    )
    .unwrap_err()
    .to_string();
    assert!(
        e.contains("cannot tell whether kafka/my-cluster still exists"),
        "{e}"
    );
}

#[tokio::test]
async fn refresh_needs_a_source_of_this_provider() {
    let p = provider("context: prod-eu");
    let mut s = saved(&p, &strimzi(), None);
    s.source.as_mut().unwrap().provider = "other".into();
    let e = p.refresh(&s).await.unwrap_err().to_string();
    assert!(
        e.contains("comes from provider \"other\", not \"prod-eu\""),
        "{e}"
    );
    s.source.as_mut().unwrap().provider = "prod-eu".into();
    s.source.as_mut().unwrap().id = "no-slash".into();
    let e = p.refresh(&s).await.unwrap_err().to_string();
    assert!(e.contains("is not NAMESPACE/NAME"), "{e}");
    s.source = None;
    let e = p.refresh(&s).await.unwrap_err().to_string();
    assert!(e.contains("has no source: block"), "{e}");
}

#[test]
fn saved_inline_credentials_are_kept() {
    let d = service();
    let c = Cluster {
        sasl: Some(crate::config::Sasl {
            username: "u".into(),
            password: "env:PW".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert_eq!(
        saved_credentials(&d, &c),
        Credentials::Password {
            username: "u".into(),
            password: "env:PW".into()
        }
    );
    assert_eq!(
        saved_credentials(&d, &Cluster::default()),
        Credentials::Auto
    );
}

#[test]
fn entries_use_the_context_of_discovery_and_refresh_the_routed_one() {
    let floating = provider("{}");
    let e = floating
        .entry(
            &floating.discovered(strimzi(), "dev"),
            &EntryChoice::default(),
        )
        .unwrap();
    assert_eq!(e.cluster.via.as_deref(), Some("k8s://dev/kafka"));
    assert_eq!(floating.refresh_context(&e.cluster).unwrap(), "dev");
    let pinned = provider("context: prod-eu");
    assert_eq!(pinned.refresh_context(&e.cluster).unwrap(), "prod-eu");
}

#[test]
fn clusters_of_different_kinds_may_share_a_name() {
    let p = provider("context: prod-eu");
    let mut rp = strimzi();
    rp.source = Source::Redpanda;
    let mut found = kaf_k8s::Discovery::default();
    merge(&mut found, listing(vec![strimzi(), rp.clone()], &["w"]));
    merge(&mut found, listing(vec![strimzi()], &["w"]));
    let out = p.discovery(found, "prod-eu");
    let kinds: Vec<&str> = out.clusters.iter().map(|d| d.kind.as_str()).collect();
    assert_eq!(kinds, ["strimzi", "redpanda"]);
    assert_eq!(out.warnings, ["w"]);

    let only = provider("{context: prod-eu, kinds: [redpanda]}");
    let out = only.discovery(
        listing(vec![strimzi(), rp.clone(), service()], &[]),
        "prod-eu",
    );
    let kinds: Vec<&str> = out.clusters.iter().map(|d| d.kind.as_str()).collect();
    assert_eq!(kinds, ["redpanda"]);
    assert_eq!(
        source("ctx", &rp),
        ClusterSource {
            provider: "ctx".into(),
            id: "kafka/my-cluster".into(),
            kind: "redpanda".into(),
            extra: Mapping::new(),
        }
    );
    let s = only.summary();
    assert_eq!(s.identity, "context prod-eu, all namespaces");
    assert_eq!(s.login, Some(Login::Delegated));

    // A Strimzi entry is not refreshed from the Redpanda cluster of its name.
    let s = saved(&p, &strimzi(), None);
    let r = refresh_from(
        &p,
        &s,
        "kafka",
        "my-cluster",
        &listing(vec![rp], &[]),
        "prod-eu",
    );
    assert!(matches!(r, Ok(Refresh::Gone)));
}

#[test]
fn hand_added_entries_link_to_the_provider_of_their_context() {
    let cfg = |text: &str| crate::config::Config::parse(text).unwrap();
    let d = strimzi();
    let linked = |c: &crate::config::Config, ctx: &str| link(c, ctx, &d).map(|s| s.provider);
    let none = cfg("clusters: []\n");
    assert_eq!(linked(&none, "prod-eu").as_deref(), Some("prod-eu"));
    let s = link(&none, "prod-eu", &d).unwrap();
    assert_eq!(
        (s.id.as_str(), s.kind.as_str()),
        ("kafka/my-cluster", "strimzi")
    );
    // A configured provider of the context wins over the implicit one.
    let eu = cfg(
        "providers:\n- {name: other, type: k8s, context: dev}\n- {name: eu, type: k8s, context: prod-eu}\n",
    );
    assert_eq!(linked(&eu, "prod-eu").as_deref(), Some("eu"));
    assert_eq!(linked(&eu, "staging").as_deref(), Some("staging"));
    // The context's name is taken by a provider of another context or type.
    let taken = cfg(
        "providers:\n- {name: prod, type: k8s, context: prod-admin}\n- {name: acme, type: redpanda-cloud}\n",
    );
    assert_eq!(linked(&taken, "prod"), None);
    assert_eq!(linked(&taken, "acme"), None);
    assert_eq!(linked(&taken, "prod-admin").as_deref(), Some("prod"));

    // A provider without context: follows the current context, even when it
    // is named after it.
    let floating = cfg("providers:
- {name: prod-eu, type: k8s}
- {name: mine, type: k8s, namespaces: [kafka]}
");
    let with = |ctx: &str, current: Option<&str>| {
        provider_for_context_with(&floating, ctx, "kafka", current)
    };
    assert_eq!(with("prod-eu", Some("prod-eu")).as_deref(), Some("prod-eu"));
    assert_eq!(with("dev", Some("dev")).as_deref(), Some("prod-eu"));
    assert_eq!(with("dev", Some("other")).as_deref(), Some("dev"));
    assert_eq!(with("prod-eu", None), None);
    let pinned = cfg("providers:
- {name: any, type: k8s}
- {name: eu, type: k8s, context: dev}
");
    assert_eq!(
        provider_for_context_with(&pinned, "dev", "kafka", Some("dev")).as_deref(),
        Some("eu")
    );

    // Only a provider that discovers in the cluster's namespace owns it.
    let scoped = cfg(
        "providers:\n- {name: teams, type: k8s, context: prod, namespaces: [team-a]}\n- {name: all, type: k8s, context: prod}\n",
    );
    assert_eq!(
        provider_for_context_with(&scoped, "prod", "team-a", None).as_deref(),
        Some("teams")
    );
    assert_eq!(
        provider_for_context_with(&scoped, "prod", "kafka", None).as_deref(),
        Some("all")
    );
    let only = cfg("providers:\n- {name: teams, type: k8s, context: prod, namespaces: [team-a]}\n");
    assert_eq!(
        provider_for_context_with(&only, "prod", "kafka", None).as_deref(),
        Some("prod")
    );
}
