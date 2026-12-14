use super::*;
use crate::config::{Credentials as SrCredentials, Sasl, SchemaRegistry};

fn config(text: &str) -> Config {
    Config::parse(text).unwrap()
}

fn kube(current: Option<&str>, names: &[&str]) -> kaf_k8s::KubeContexts {
    kaf_k8s::KubeContexts {
        names: names.iter().map(ToString::to_string).collect(),
        current: current.map(str::to_string),
    }
}

/// A provider type with a token source, standing in for redpanda-cloud.
struct Fake;

struct FakeProvider(String);

struct FakeTokens;

impl TokenSource for FakeTokens {
    fn token(&self) -> BoxFuture<'_, Result<Token, TokenError>> {
        Box::pin(async { Ok(Token::new("tok3n", None)) })
    }
}

impl ProviderType for Fake {
    fn id(&self) -> &'static str {
        "fake"
    }
    fn caps(&self) -> Caps {
        Caps::CREDENTIALS
    }
    fn open(&self, cfg: &ProviderConfig) -> Result<Box<dyn Provider>> {
        Ok(Box::new(FakeProvider(cfg.name.clone())))
    }
    fn setup(&self, how: SetupInput) -> Result<Box<dyn LoginFlow>> {
        Ok(Box::new(Delegated(ProviderConfig {
            name: how.name.unwrap_or_default(),
            type_id: "fake".into(),
            settings: how.settings,
        })))
    }
}

impl Provider for FakeProvider {
    fn name(&self) -> &str {
        &self.0
    }
    fn type_id(&self) -> &'static str {
        "fake"
    }
    fn status(&self) -> BoxFuture<'_, Result<Status>> {
        unimplemented!()
    }
    fn discover(&self) -> BoxFuture<'_, Result<Discovery>> {
        unimplemented!()
    }
    fn entry(&self, _: &Discovered, _: &EntryChoice) -> Result<Entry> {
        unimplemented!()
    }
    fn refresh<'a>(&'a self, _: &'a Cluster) -> BoxFuture<'a, Result<Refresh>> {
        unimplemented!()
    }
    fn credentials(&self) -> Option<Arc<dyn TokenSource>> {
        Some(Arc::new(FakeTokens))
    }
    fn summary(&self) -> Summary {
        Summary {
            identity: "org Fake".into(),
            login: None,
            expires_at: None,
        }
    }
}

fn registry() -> Registry {
    Registry::new(vec![Box::new(k8s::K8sType), Box::new(Fake)])
}

#[test]
fn caps_list_their_names() {
    let caps = Caps::LOGIN | Caps::DISCOVER | Caps::ROUTE;
    assert!(caps.contains(Caps::DISCOVER) && !caps.contains(Caps::CREDENTIALS));
    assert_eq!(caps.names(), ["login", "discover", "route"]);
    assert_eq!(
        serde_json::to_string(&caps).unwrap(),
        r#"["login","discover","route"]"#
    );
    let builtin = Registry::builtin();
    #[cfg(feature = "redpanda-cloud")]
    assert_eq!(builtin.ids(), ["k8s", "redpanda-cloud"]);
    #[cfg(not(feature = "redpanda-cloud"))]
    assert_eq!(builtin.ids(), ["k8s"]);
    assert!(
        !builtin
            .get("k8s")
            .unwrap()
            .caps()
            .contains(Caps::CREDENTIALS)
    );
}

#[test]
fn validation_accepts_configured_and_implicit_sources() {
    let c = config(
        "providers:\n- {name: prod-eu, type: k8s, context: prod-eu, kinds: [strimzi]}\nclusters:\n\
         - {name: a, source: {provider: prod-eu, id: kafka/a}}\n\
         - {name: b, via: 'k8s://kind-dev/kafka', source: {provider: kind-dev, id: kafka/b}}\n\
         - {name: c}\n",
    );
    validate(&c, &Registry::builtin()).unwrap();
    validate(&Config::default(), &Registry::builtin()).unwrap();
}

#[test]
fn validation_errors_name_the_problem() {
    let err = |text: &str| {
        validate(&config(text), &registry())
            .unwrap_err()
            .to_string()
    };
    let e = err("providers:\n- {name: a, type: k8s}\n- {name: a, type: fake}\n");
    assert!(e.contains("\"a\" is configured more than once"), "{e}");
    let e = err("providers:\n- {name: '', type: k8s}\n");
    assert!(e.contains("has no name"), "{e}");
    let e = err("providers:\n- {name: aws, type: msk}\n");
    assert!(
        e.contains("unknown type \"msk\"; known types: k8s, fake"),
        "{e}"
    );
    let e = err("providers:\n- {name: p, type: k8s, kinds: [strimzi, kafka]}\n");
    assert!(
        e.contains("unknown kind \"kafka\"; kinds: strimzi, redpanda, confluent, service"),
        "{e}"
    );
    let e = err("providers:\n- {name: p, type: k8s, namespaces: kafka}\n");
    assert!(e.starts_with("provider \"p\": "), "{e}");
    let e = err("clusters:\n- {name: x, source: {provider: gone, id: '1'}}\n");
    assert!(
        e.contains("cluster \"x\" comes from provider \"gone\""),
        "{e}"
    );
    // A k8s:// route of another context is no implicit provider of "gone".
    let e = err(
        "clusters:\n- {name: x, via: 'k8s://other/kafka', source: {provider: gone, id: kafka/x}}\n",
    );
    assert!(e.contains("\"gone\""), "{e}");
}

#[test]
fn the_current_kube_context_is_an_implicit_provider_unless_k8s_is_configured() {
    let names = |v: Vec<ProviderConfig>| -> Vec<(String, String)> {
        v.into_iter().map(|p| (p.name, p.type_id)).collect()
    };
    let none = Config::default();
    let all = instances_with(&none, &kube(Some("kind-dev"), &["kind-dev", "prod"]));
    assert_eq!(names(all.clone()), [("kind-dev".into(), "k8s".into())]);
    assert_eq!(
        k8s::K8sSettings::parse("kind-dev", &all[0].settings)
            .unwrap()
            .context
            .as_deref(),
        Some("kind-dev")
    );
    assert!(instances_with(&none, &kube(None, &["prod"])).is_empty());

    let other_type = config("providers:\n- {name: acme, type: fake}\n");
    assert_eq!(
        names(instances_with(
            &other_type,
            &kube(Some("kind-dev"), &["kind-dev"])
        )),
        [
            ("acme".into(), "fake".into()),
            ("kind-dev".into(), "k8s".into())
        ]
    );
    let configured = config("providers:\n- {name: prod-eu, type: k8s, context: prod}\n");
    assert_eq!(
        names(instances_with(
            &configured,
            &kube(Some("kind-dev"), &["kind-dev", "prod"])
        )),
        [("prod-eu".into(), "k8s".into())]
    );

    let k = kube(Some("kind-dev"), &["kind-dev", "prod"]);
    assert_eq!(
        find_with(&configured, "prod-eu", || k.clone())
            .unwrap()
            .type_id,
        "k8s"
    );
    assert_eq!(find_with(&none, "prod", || k.clone()).unwrap().name, "prod");
    assert!(find_with(&none, "elsewhere", || k.clone()).is_none());
}

#[tokio::test]
async fn provider_references_resolve_through_the_token_source() {
    let c = config(
        "providers:\n- {name: acme, type: fake}\n- {name: prod-eu, type: k8s, context: prod}\n",
    );
    let k = kube(Some("kind-dev"), &["kind-dev"]);
    let r = registry();
    let token = resolve_token_with(&r, "provider:acme", |n| find_with(&c, n, || k.clone()))
        .await
        .unwrap();
    assert_eq!(token.secret(), "tok3n");
    assert!(!format!("{token:?}").contains("tok3n"));

    let e = resolve_token_with(&r, "provider:prod-eu", |n| find_with(&c, n, || k.clone()))
        .await
        .unwrap_err();
    assert!(matches!(&e, Error::NoCredentials { provider, .. } if provider == "prod-eu"));
    assert!(
        e.to_string().contains("(type k8s) has no credentials"),
        "{e}"
    );
    // The implicit k8s provider has none either.
    let e = resolve_token_with(&r, "provider:kind-dev", |n| find_with(&c, n, || k.clone()))
        .await
        .unwrap_err();
    assert!(matches!(e, Error::NoCredentials { .. }), "{e}");
    let e = resolve_token_with(&r, "provider:nope", |n| find_with(&c, n, || k.clone()))
        .await
        .unwrap_err();
    assert_eq!(e.to_string(), "provider \"nope\" is not configured");
    for bad in ["provider:", "env:X"] {
        let e = resolve_token_with(&r, bad, |n| find_with(&c, n, || k.clone()))
            .await
            .unwrap_err();
        assert!(
            matches!(e, Error::Secret(SecretError::InvalidProviderRef(_))),
            "{bad}: {e}"
        );
    }
}

#[tokio::test]
async fn delegated_logins_are_done_at_once() {
    let mut flow = Fake
        .setup(SetupInput {
            name: Some("acme".into()),
            ..Default::default()
        })
        .unwrap();
    for step in [flow.start().await.unwrap(), flow.poll().await.unwrap()] {
        assert!(matches!(step, LoginStep::Done(p) if p.name == "acme"));
    }
    let mut settings = Mapping::new();
    settings.insert("client-secret".into(), "s3cr3t".into());
    let dbg = format!(
        "{:?}",
        SetupInput {
            name: None,
            settings
        }
    );
    assert!(!dbg.contains("s3cr3t"), "{dbg}");
}

fn entry() -> Cluster {
    Cluster {
        name: "k8s/kafka/my-cluster".into(),
        brokers: vec!["b:9093".into()],
        via: Some("k8s://prod/kafka".into()),
        security_protocol: "SASL_SSL".into(),
        sasl: Some(Sasl {
            mechanism: "SCRAM-SHA-512".into(),
            username: "app".into(),
            password: "k8s-secret:kafka/app#password".into(),
            ..Default::default()
        }),
        tls: Some(Tls {
            cafile: "k8s-secret:kafka/ca#ca.crt".into(),
            ..Default::default()
        }),
        source: Some(ClusterSource {
            provider: "prod".into(),
            id: "kafka/my-cluster".into(),
            kind: "strimzi".into(),
            extra: Mapping::new(),
        }),
        ..Default::default()
    }
}

#[test]
fn refresh_replaces_provider_fields_and_keeps_the_users() {
    let fresh = entry();
    assert!(matches!(refreshed(&fresh, &fresh), Refresh::Unchanged));

    let mut saved = entry();
    saved.read_only = true;
    saved.partitioner = Some("murmur2".into());
    saved.extra.insert("color".into(), "red".into());
    saved.tls.as_mut().unwrap().insecure = true;
    saved
        .tls
        .as_mut()
        .unwrap()
        .extra
        .insert("tls-future".into(), 1.into());
    saved
        .sasl
        .as_mut()
        .unwrap()
        .extra
        .insert("sasl-future".into(), 2.into());
    saved.schema_registry = Some(SchemaRegistry {
        context: Some(".billing".into()),
        tls: Some(Tls {
            cafile: "k8s-secret:kafka/sr#ca.crt".into(),
            insecure: true,
            ..Default::default()
        }),
        ..Default::default()
    });
    saved
        .source
        .as_mut()
        .unwrap()
        .extra
        .insert("note".into(), "x".into());
    let mut fresh_with_sr = fresh.clone();
    fresh_with_sr.schema_registry = Some(SchemaRegistry {
        tls: Some(Tls {
            cafile: "k8s-secret:kafka/sr#ca.crt".into(),
            ..Default::default()
        }),
        ..Default::default()
    });
    assert!(matches!(
        refreshed(&saved, &fresh_with_sr),
        Refresh::Unchanged
    ));

    let mut moved = fresh.clone();
    moved.brokers = vec!["b2:9094".into()];
    moved.schema_registry_url = "https://sr:8081".into();
    moved.schema_registry = Some(SchemaRegistry {
        tls: Some(Tls {
            cafile: "k8s-secret:kafka/sr2#ca.crt".into(),
            ..Default::default()
        }),
        ..Default::default()
    });
    let Refresh::Changed { cluster, changes } = refreshed(&saved, &moved) else {
        panic!("expected a change");
    };
    let fields: Vec<&str> = changes.iter().map(|c| c.field.as_str()).collect();
    assert_eq!(
        fields,
        ["brokers", "schema-registry-url", "schema-registry"]
    );
    assert_eq!(changes[0].before.as_deref(), Some(r#"["b:9093"]"#));
    assert_eq!(changes[0].after.as_deref(), Some(r#"["b2:9094"]"#));
    assert_eq!(cluster.brokers, ["b2:9094"]);
    assert!(cluster.read_only && cluster.tls.as_ref().unwrap().insecure);
    assert_eq!(cluster.partitioner.as_deref(), Some("murmur2"));
    assert!(cluster.extra.contains_key("color"));
    assert!(cluster.source.as_ref().unwrap().extra.contains_key("note"));
    let sr = cluster.schema_registry.as_ref().unwrap();
    assert_eq!(sr.context.as_deref(), Some(".billing"));
    let sr_tls = sr.tls.as_ref().unwrap();
    assert_eq!(sr_tls.cafile, "k8s-secret:kafka/sr2#ca.crt");
    assert!(sr_tls.insecure);
    assert!(
        cluster
            .tls
            .as_ref()
            .unwrap()
            .extra
            .contains_key("tls-future")
    );
    assert!(
        cluster
            .sasl
            .as_ref()
            .unwrap()
            .extra
            .contains_key("sasl-future")
    );

    // A registry block that only held provider TLS goes away with it.
    let Refresh::Changed { cluster, .. } = refreshed(&moved, &fresh) else {
        panic!("expected a change");
    };
    assert!(cluster.schema_registry.is_none());
}

#[test]
fn refresh_changes_never_show_inline_secrets() {
    let mut saved = entry();
    saved.sasl.as_mut().unwrap().password = "hunter2".into();
    saved.schema_registry_credentials = Some(SrCredentials {
        username: "u".into(),
        password: "cmd:pass show sr".into(),
    });
    let mut fresh = entry();
    fresh.sasl.as_mut().unwrap().password = "s3cr3t".into();
    let Refresh::Changed { changes, .. } = refreshed(&saved, &fresh) else {
        panic!("expected a change");
    };
    let shown = format!("{changes:?}");
    for secret in ["hunter2", "s3cr3t", "pass show"] {
        assert!(!shown.contains(secret), "{secret}: {shown}");
    }
    assert_eq!(
        changes.iter().map(|c| c.field.as_str()).collect::<Vec<_>>(),
        ["SASL", "schema-registry-credentials"]
    );
}

#[test]
fn configured_providers_shadow_kube_contexts_of_the_same_name() {
    let c = config("providers:\n- {name: kind-dev, type: fake}\n");
    let k = kube(Some("kind-dev"), &["kind-dev"]);
    let all = instances_with(&c, &k);
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].type_id, "fake");
    assert_eq!(
        find_with(&c, "kind-dev", || k.clone()).unwrap().type_id,
        "fake"
    );
    // A configured provider never reads the kubeconfig.
    assert!(find_with(&c, "kind-dev", || panic!("kubeconfig read")).is_some());
}

#[test]
fn refresh_changes_redact_urls_like_config_view() {
    let mut saved = entry();
    saved.via = Some("socks5://bob:viapw@proxy:1080".into());
    let Refresh::Changed { changes, .. } = refreshed(&saved, &entry()) else {
        panic!("expected a change");
    };
    let shown = format!("{changes:?}");
    assert!(
        !shown.contains("viapw") && shown.contains("proxy:1080"),
        "{shown}"
    );
}

#[test]
fn status_and_discovered_serialize_for_front_ends() {
    let s = Status {
        provider: "acme".into(),
        type_id: "fake".into(),
        identity: "org Acme".into(),
        login: Login::LoggedIn,
        expires_at: Some("2026-12-14T10:00:00Z".parse().unwrap()),
        reachable: None,
        notes: vec![],
    };
    assert_eq!(
        serde_json::to_string(&s).unwrap(),
        r#"{"provider":"acme","type":"fake","identity":"org Acme","login":"logged-in","expires_at":"2026-12-14T10:00:00Z"}"#
    );
    let d = Discovered {
        provider: "p".into(),
        id: "kafka/a".into(),
        path: "kafka/a".into(),
        kind: "strimzi".into(),
        state: "ready".into(),
        network: "cluster".into(),
        auth: "scram".into(),
        bootstrap: "a:9092".into(),
        name: "k8s/kafka/a".into(),
        detail: Arc::new(()),
    };
    assert_eq!(
        serde_json::to_string(&d).unwrap(),
        r#"{"provider":"p","id":"kafka/a","path":"kafka/a","kind":"strimzi","state":"ready","network":"cluster","auth":"scram","bootstrap":"a:9092","name":"k8s/kafka/a"}"#
    );
}

#[tokio::test]
async fn doctor_skips_implicit_kube_context_providers() {
    let c = config(
        "clusters:\n- name: k\n  brokers: [b:9092]\n  via: k8s://ctx-a/kafka\n  source: {provider: ctx-a, id: kafka/k, kind: strimzi}\n- name: o\n  brokers: [b:9092]\n  source: {provider: gone, id: x, kind: serverless}\n",
    );
    let implicit = c.cluster("k").unwrap();
    assert!(
        check_source(&c.providers, implicit, Duration::from_secs(1))
            .await
            .is_none()
    );
    let orphan = c.cluster("o").unwrap();
    let check = check_source(&c.providers, orphan, Duration::from_secs(1))
        .await
        .unwrap();
    let err = check.status.unwrap_err();
    assert!(
        err.contains("\"gone\" is not configured") && err.contains("kaf provider add"),
        "{err}"
    );
    assert!(
        check_source(&c.providers, &Cluster::default(), Duration::from_secs(1))
            .await
            .is_none()
    );
}

#[test]
fn refresh_adds_the_fresh_registry_auth_to_a_block_without_one() {
    let mut saved = Cluster {
        name: "a".into(),
        brokers: vec!["b:9092".into()],
        schema_registry_url: "https://sr".into(),
        schema_registry: Some(SchemaRegistry {
            context: Some(".x".into()),
            ..Default::default()
        }),
        ..Default::default()
    };
    let fresh = Cluster {
        schema_registry_url: "https://sr".into(),
        schema_registry: Some(SchemaRegistry {
            auth: Some("bearer".into()),
            token: Some("provider:acme".into()),
            ..Default::default()
        }),
        ..saved.clone()
    };
    let Refresh::Changed { cluster, .. } = refreshed(&saved, &fresh) else {
        panic!("the auth is new")
    };
    let sr = cluster.schema_registry.unwrap();
    assert_eq!(
        sr.context.as_deref(),
        Some(".x"),
        "the user's settings stay"
    );
    assert_eq!(
        (sr.auth.as_deref(), sr.token.as_deref()),
        (Some("bearer"), Some("provider:acme"))
    );

    saved.schema_registry.as_mut().unwrap().auth = Some("basic".into());
    let kept = match refreshed(&saved, &fresh) {
        Refresh::Changed { cluster, .. } => *cluster,
        _ => saved.clone(),
    };
    let sr = kept.schema_registry.unwrap();
    assert_eq!(
        (sr.auth.as_deref(), sr.token.as_deref()),
        (Some("basic"), None),
        "own auth wins"
    );
}
