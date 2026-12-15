use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use kaf_testkit::registry::{Mock, serve_with};
use serde_json::{Value as Json, json};

use super::*;

const ORG: &str = "org-acme";
const AUD: &str = "test-audience";

fn provider(settings: &str) -> RedpandaProvider {
    let settings: Mapping = serde_yaml_ng::from_str(settings).unwrap();
    RedpandaProvider::new(&ProviderConfig {
        name: "acme".into(),
        type_id: TYPE_ID.into(),
        settings,
    })
    .unwrap()
}

fn acme() -> RedpandaProvider {
    provider("{org-id: org-acme, org-name: Acme}")
}

fn listener(network: rp::Network, broker: &str) -> rp::Listener {
    rp::Listener {
        network,
        bootstrap: vec![broker.into()],
        tls: true,
    }
}

fn serverless() -> rp::Discovered {
    rp::Discovered {
        id: "s1".into(),
        path: vec!["default".into(), "sandbox".into()],
        state: rp::State::Ready,
        region: Some("pro-eu-central-1".into()),
        listeners: vec![listener(rp::Network::Public, "s1.example:9092")],
        schema_registry: vec![rp::HttpEndpoint {
            network: rp::Network::Public,
            url: "https://sr-s1.example".into(),
        }],
        console_url: None,
    }
}

fn private_only() -> rp::Discovered {
    rp::Discovered {
        id: "s2".into(),
        path: vec!["prod".into(), "vault".into()],
        listeners: vec![listener(rp::Network::Private, "s2.private.example:9092")],
        schema_registry: vec![],
        ..serverless()
    }
}

fn password(user: &str) -> EntryCredentials {
    EntryCredentials::Password {
        username: user.into(),
        password: "env:PW".into(),
    }
}

#[test]
fn discovered_rows_fill_the_shared_columns() {
    let p = acme();
    let s = p.discovered(serverless());
    assert_eq!(
        (
            s.name.as_str(),
            s.path.as_str(),
            s.kind.as_str(),
            s.state.as_str(),
            s.network.as_str(),
            s.auth.as_str(),
            s.bootstrap.as_str()
        ),
        (
            "acme/default/sandbox",
            "default/sandbox",
            "serverless",
            "ready",
            "public",
            "cloud-login",
            "s1.example:9092"
        )
    );
    let v = p.discovered(private_only());
    assert_eq!(v.network, "private");
    let mut creating = serverless();
    creating.state = rp::State::Creating;
    creating.listeners.clear();
    let c = p.discovered(creating);
    assert_eq!((c.state.as_str(), c.network.as_str()), ("creating", "-"));
    let err = p.entry(&c, &EntryChoice::default()).unwrap_err();
    assert!(
        err.to_string()
            .contains("no Kafka seed brokers yet (state creating)"),
        "{err}"
    );
}

#[test]
fn serverless_entries_use_the_cloud_login_for_kafka_and_the_registry() {
    let p = acme();
    let d = p.discovered(serverless());
    let e = p.entry(&d, &EntryChoice::default()).unwrap();
    assert!(e.notes.is_empty(), "{:?}", e.notes);
    let c = e.cluster;
    assert_eq!(c.name, "acme/default/sandbox");
    assert_eq!(c.brokers, ["s1.example:9092"]);
    assert_eq!(c.security_protocol, "SASL_SSL");
    assert_eq!(c.provider.as_deref(), Some("redpanda"));
    let sasl = c.sasl.unwrap();
    assert_eq!(
        (sasl.mechanism.as_str(), sasl.token.as_str()),
        ("OAUTHBEARER", "provider:acme")
    );
    assert!(sasl.username.is_empty() && sasl.password.is_empty());
    assert_eq!(c.schema_registry_url, "https://sr-s1.example");
    let sr = c.schema_registry.unwrap();
    assert_eq!(
        (sr.auth.as_deref(), sr.token.as_deref()),
        (Some("bearer"), Some("provider:acme"))
    );
    assert!(c.schema_registry_credentials.is_none() && c.tls.is_none());
    let src = c.source.unwrap();
    assert_eq!(
        (src.provider.as_str(), src.id.as_str(), src.kind.as_str()),
        ("acme", "s1", "serverless")
    );
    assert_eq!(
        src.extra.get("network").and_then(Value::as_str),
        Some("public")
    );

    for creds in [password("bob"), EntryCredentials::User("bob".into())] {
        let choice = EntryChoice {
            credentials: creds,
            ..Default::default()
        };
        let err = p.entry(&d, &choice).unwrap_err().to_string();
        assert!(err.contains("not a user"), "{err}");
    }
}

#[test]
fn private_networks_warn_and_several_networks_can_be_chosen() {
    let p = acme();
    let e = p
        .entry(&p.discovered(private_only()), &EntryChoice::default())
        .unwrap();
    assert_eq!(e.cluster.brokers, ["s2.private.example:9092"]);
    assert!(
        e.notes
            .iter()
            .any(|n| n.contains("private networking") && n.contains("--via")),
        "{:?}",
        e.notes
    );
    assert!(e.cluster.schema_registry.is_none());

    let mut both = serverless();
    both.listeners
        .push(listener(rp::Network::Private, "s1.private:9092"));
    let d = p.discovered(both);
    let e = p.entry(&d, &EntryChoice::default()).unwrap();
    assert_eq!(e.cluster.brokers, ["s1.example:9092"], "public by default");
    assert!(
        e.notes.iter().any(|n| n.contains("several networks")),
        "{:?}",
        e.notes
    );
    let private = EntryChoice {
        network: Some("private".into()),
        ..Default::default()
    };
    let e = p.entry(&d, &private).unwrap();
    assert_eq!(e.cluster.brokers, ["s1.private:9092"]);
    assert_eq!(
        e.cluster
            .source
            .unwrap()
            .extra
            .get("network")
            .and_then(Value::as_str),
        Some("private")
    );

    let pub_only = p.discovered(serverless());
    let err = p.entry(&pub_only, &private).unwrap_err().to_string();
    assert!(
        err.contains("has no private Kafka endpoint; networks: public"),
        "{err}"
    );
    let listener = EntryChoice {
        listener: Some("x".into()),
        ..Default::default()
    };
    assert!(
        p.entry(&pub_only, &listener)
            .unwrap_err()
            .to_string()
            .contains("--network")
    );
    let mut foreign = p.discovered(serverless());
    foreign.provider = "globex".into();
    assert!(
        p.entry(&foreign, &EntryChoice::default())
            .unwrap_err()
            .to_string()
            .contains("globex")
    );
}

fn jwt(claims: Json) -> String {
    let enc = |v: &[u8]| URL_SAFE_NO_PAD.encode(v);
    format!(
        "{}.{}.{}",
        enc(br#"{"alg":"RS256"}"#),
        enc(claims.to_string().as_bytes()),
        enc(b"sig")
    )
}

/// rpk.yaml in `dir` with one login per `(org, kind, exp)`.
fn rpk_yaml(dir: &tempfile::TempDir, auths: &[(&str, &str, i64)]) -> PathBuf {
    let mut y = String::from("version: 7\ncloud_auth:\n");
    for (org, kind, exp) in auths {
        y.push_str(&format!(
            "  - name: {org}-{kind}\n    organization: Org {org}\n    org_id: {org}\n    kind: {kind}\n    auth_token: {}\n",
            jwt(json!({"exp": exp, "aud": [AUD]}))
        ));
    }
    static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = N.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let path = dir.path().join(format!("rpk-{n}.yaml"));
    std::fs::write(&path, y).unwrap();
    path
}

#[test]
fn summary_reads_rpk_logins_offline() {
    let dir = tempfile::tempdir().unwrap();
    let p = acme();
    let now = 1_000_000;
    let at = |auths: &[(&str, &str, i64)]| p.summary_at(Some(rpk_yaml(&dir, auths)), now);

    let s = at(&[(ORG, "sso", now + 3600), ("org-other", "sso", now + 7200)]);
    assert_eq!(s.identity, "org Acme (org-acme), login rpk");
    assert_eq!(s.login, Some(Login::LoggedIn));
    assert_eq!(s.expires_at.map(|t| t.as_second()), Some(now + 3600));
    assert_eq!(at(&[(ORG, "sso", now - 10)]).login, Some(Login::Expired));
    assert_eq!(
        at(&[("org-other", "sso", now + 3600)]).login,
        Some(Login::LoggedOut)
    );
    let missing = p.summary_at(Some(dir.path().join("none.yaml")), now);
    assert_eq!(missing.login, Some(Login::LoggedOut));
    assert_eq!(
        provider("{org-id: org-acme}")
            .summary_at(None, now)
            .identity,
        "org org-acme, login rpk"
    );
}

fn setup(settings: &str, rpk: Option<PathBuf>) -> Setup {
    let settings: Mapping = serde_yaml_ng::from_str(settings).unwrap();
    Setup {
        label: TYPE_ID.into(),
        settings: RedpandaSettings::parse(TYPE_ID, &settings).unwrap(),
        how: SetupInput {
            name: None,
            settings,
        },
        endpoints: rp::Endpoints::from_env(),
        rpk: RpkLocation {
            config: rpk,
            command: None,
        },
    }
}

fn with_current(path: &std::path::Path, org: &str) {
    let y = std::fs::read_to_string(path).unwrap();
    std::fs::write(path, format!("current_cloud_auth_org_id: {org}\n{y}")).unwrap();
}

#[test]
fn setup_picks_the_org_of_rpk_logins() {
    let dir = tempfile::tempdir().unwrap();
    let pick = |settings: &str, rpk: &PathBuf| setup(settings, Some(rpk.clone())).rpk_org();
    let one = rpk_yaml(&dir, &[(ORG, "sso", 1), (ORG, "client-credentials", 1)]);
    assert_eq!(pick("{}", &one).unwrap(), ORG);

    let two = rpk_yaml(&dir, &[(ORG, "sso", 1), ("org-b", "sso", 1)]);
    let err = pick("{}", &two).unwrap_err().to_string();
    assert!(
        err.contains("--org ID or NAME")
            && err.contains("Org org-acme (org-acme)")
            && err.contains("org-b"),
        "{err}"
    );
    assert_eq!(pick("{org: org-b}", &two).unwrap(), "org-b");
    assert_eq!(
        pick("{org: 'org ORG-B'}", &two).unwrap(),
        "org-b",
        "by name, any case"
    );
    assert_eq!(pick("{org-id: org-b}", &two).unwrap(), "org-b");
    let err = pick("{org: globex}", &two).unwrap_err().to_string();
    assert!(
        err.contains("no login for organization \"globex\"") && err.contains("rpk cloud login"),
        "{err}"
    );
    with_current(&two, "org-b");
    assert_eq!(pick("{}", &two).unwrap(), "org-b", "rpk's current login");
    assert_eq!(
        pick("{org: org-acme}", &two).unwrap(),
        ORG,
        "--org beats the current login"
    );

    let twins = rpk_yaml(&dir, &[("org-1", "sso", 1), ("org-2", "sso", 1)]);
    let y = std::fs::read_to_string(&twins)
        .unwrap()
        .replace("Org org-1", "Same")
        .replace("Org org-2", "Same");
    std::fs::write(&twins, y).unwrap();
    assert!(
        pick("{org: same}", &twins)
            .unwrap_err()
            .to_string()
            .contains("org-1, org-2")
    );

    assert!(
        pick("{}", &rpk_yaml(&dir, &[]))
            .unwrap_err()
            .to_string()
            .contains("rpk cloud login")
    );
    let err = pick("{}", &dir.path().join("missing.yaml"))
        .unwrap_err()
        .to_string();
    assert!(err.contains("rpk cloud login"), "{err}");
    assert!(setup("{}", None).rpk_org().is_err());

    with_current(&one, ORG);
    assert_eq!(
        rpk_orgs(&one).unwrap(),
        [RpkOrg {
            id: ORG.into(),
            name: "Org org-acme".into(),
            current: true
        }]
    );
    assert_eq!(slug("Acme Corp."), "acme-corp");
    assert_eq!(slug("  "), TYPE_ID);
}

#[test]
fn rpk_is_the_only_login() {
    let open = |s: &str| {
        RedpandaType
            .open(&ProviderConfig {
                name: "acme".into(),
                type_id: TYPE_ID.into(),
                settings: serde_yaml_ng::from_str(s).unwrap(),
            })
            .err()
            .map(|e| e.to_string())
    };
    let sso = open("{org-id: o, login: sso}").unwrap();
    assert!(
        sso.contains(&rp::Error::SsoUnsupported.to_string()),
        "{sso}"
    );
    let cc = open("{org-id: o, login: client-credentials}").unwrap();
    assert!(
        cc.contains("not supported") && cc.contains("rpk cloud login"),
        "{cc}"
    );
    assert!(
        open("{login: rpk}")
            .unwrap()
            .contains("kaf provider add redpanda-cloud")
    );
    assert!(open("{org-id: o}").is_none());
    assert!(
        RedpandaType
            .setup(SetupInput {
                settings: serde_yaml_ng::from_str("{login: sso}").unwrap(),
                ..Default::default()
            })
            .is_err()
    );
    assert_eq!(
        RedpandaType.caps(),
        Caps::LOGIN | Caps::DISCOVER | Caps::REFRESH | Caps::CREDENTIALS
    );
}

/// Every request: method and path?query.
type Calls = Arc<Mutex<Vec<(String, String)>>>;

/// A loopback Cloud API (GET only): the org, and the serverless clusters by
/// ID from `clusters`.
async fn cloud(clusters: Arc<Mutex<Vec<Json>>>) -> (Mock, Calls) {
    let calls: Calls = Arc::default();
    let rec = calls.clone();
    let mock = serve_with(move |method, target, _, _| {
        rec.lock().unwrap().push((method.to_string(), target.to_string()));
        let path = target.split_once('?').map_or(target, |(p, _)| p);
        if method != "GET" {
            return (405, "{}".into(), vec![]);
        }
        let body = if path == "/v1/organizations/current" {
            Some(json!({"organization": {"id": ORG, "name": "Acme"}}))
        } else if path == "/v1/resource-groups" {
            Some(json!({"resource_groups": [{"id": "rg1", "name": "default"}], "next_page_token": ""}))
        } else if path == "/v1/serverless/clusters" {
            Some(json!({"serverless_clusters": *clusters.lock().unwrap(), "next_page_token": ""}))
        } else if let Some(id) = path.strip_prefix("/v1/serverless/clusters/") {
            clusters
                .lock()
                .unwrap()
                .iter()
                .find(|c| c["id"] == id)
                .map(|c| json!({"serverless_cluster": c}))
        } else {
            None
        };
        match body {
            Some(b) => (200, b.to_string(), vec![]),
            None => (404, json!({"code": "NOT_FOUND", "message": "no route"}).to_string(), vec![]),
        }
    })
    .await;
    (mock, calls)
}

/// A fake `rpk` in `dir` whose `rpk cloud auth token` prints `token`.
#[cfg(unix)]
fn fake_rpk(dir: &tempfile::TempDir, token: &str) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;
    static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = N.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    let p = dir.path().join(format!("fake-rpk-{n}"));
    std::fs::write(&p, format!("#!/bin/sh\nprintf '%s\\n' '{token}'\n")).unwrap();
    std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
    p
}

#[cfg(unix)]
fn online(url: &str, dir: &tempfile::TempDir, token: &str) -> RedpandaProvider {
    let mut p = acme();
    p.endpoints = rp::Endpoints {
        api_url: url.into(),
        audience: AUD.into(),
    };
    p.rpk = RpkLocation {
        config: Some(dir.path().join("rpk.yaml")),
        command: Some(fake_rpk(dir, token)),
    };
    p
}

fn sandbox_json(broker: &str) -> Json {
    json!({"id": "s1", "name": "sandbox", "resource_group_id": "rg1", "state": "STATE_READY",
        "kafka_api": {"seed_brokers": [broker], "private_seed_brokers": []},
        "schema_registry": {"url": "https://sr-s1.example", "private_url": ""},
        "networking_config": {"public": "STATE_ENABLED", "private": "STATE_DISABLED"}})
}

#[cfg(unix)]
#[tokio::test]
async fn the_rpk_login_backs_setup_credentials_and_status() {
    let (m, calls) = cloud(Arc::default()).await;
    let dir = tempfile::tempdir().unwrap();
    let token = jwt(json!({"exp": 4_000_000_000i64, "aud": [AUD]}));
    let rpk = rpk_yaml(&dir, &[(ORG, "sso", 4_000_000_000)]);

    let mut s = setup("{login: rpk}", Some(rpk.clone()));
    s.endpoints = rp::Endpoints {
        api_url: m.url.clone(),
        audience: AUD.into(),
    };
    s.rpk.command = Some(fake_rpk(&dir, &token));
    let cfg = s.run().await.unwrap();
    assert_eq!(cfg.name, "acme");
    assert_eq!(
        serde_yaml_ng::to_string(&cfg.settings).unwrap(),
        "login: rpk\norg-id: org-acme\norg-name: Acme\n"
    );

    let p = online(&m.url, &dir, &token);
    let t = p.credentials().unwrap().token().await.unwrap();
    assert_eq!(t.secret(), token);
    assert_eq!(t.expires_at.map(|e| e.as_second()), Some(4_000_000_000));
    let status = p.status().await.unwrap();
    assert_eq!(status.login, Login::LoggedIn);
    assert_eq!(status.identity, "org Acme (org-acme), login rpk");

    let foreign = jwt(json!({"exp": 4_000_000_000i64, "aud": ["another-audience"]}));
    let err = online(&m.url, &dir, &foreign)
        .credentials()
        .unwrap()
        .token()
        .await
        .unwrap_err();
    assert!(
        err.0.contains("another-audience"),
        "the audience is checked: {}",
        err.0
    );

    let expired = jwt(json!({"exp": 1_000, "aud": [AUD]}));
    let mut p = online(&m.url, &dir, &expired);
    p.rpk.config = Some(rpk_yaml(&dir, &[(ORG, "sso", 1_000)]));
    let status = p.status().await.unwrap();
    assert_eq!(status.login, Login::Expired);
    assert!(
        status.notes.iter().any(|n| n.contains("rpk cloud login")),
        "{:?}",
        status.notes
    );
    for n in &status.notes {
        assert!(!n.contains(&expired) && !n.contains("eyJ"), "{n}");
    }
    assert!(calls.lock().unwrap().iter().all(|(m, _)| m == "GET"));
}

#[cfg(unix)]
#[tokio::test]
async fn refresh_and_describe_look_the_cluster_up_by_id() {
    let clusters = Arc::new(Mutex::new(vec![sandbox_json("s1.example:9092")]));
    let (m, calls) = cloud(clusters.clone()).await;
    let dir = tempfile::tempdir().unwrap();
    let p = online(
        &m.url,
        &dir,
        &jwt(json!({"exp": 4_000_000_000i64, "aud": [AUD]})),
    );
    let saved = p
        .entry(&p.discovered(serverless()), &EntryChoice::default())
        .unwrap()
        .cluster;
    assert!(matches!(
        p.refresh(&saved).await.unwrap(),
        Refresh::Unchanged
    ));
    assert!(matches!(
        p.describe(&saved).await.unwrap(),
        Lookup::Exists(_)
    ));

    *clusters.lock().unwrap() = vec![sandbox_json("s1-new.example:9092")];
    let Refresh::Changed { cluster, .. } = p.refresh(&saved).await.unwrap() else {
        panic!("brokers moved")
    };
    assert_eq!(cluster.brokers, ["s1-new.example:9092"]);
    assert_eq!(cluster.sasl.unwrap().token, "provider:acme");

    // An entry without a registry block (e.g. from `config import rpk`) gets
    // the registry's bearer auth along with its URL.
    let mut bare = saved.clone();
    bare.schema_registry = None;
    bare.schema_registry_url.clear();
    let Refresh::Changed { cluster, .. } = p.refresh(&bare).await.unwrap() else {
        panic!("the registry appeared")
    };
    assert_eq!(cluster.schema_registry_url, "https://sr-s1.example");
    let sr = cluster.schema_registry.unwrap();
    assert_eq!(
        (sr.auth.as_deref(), sr.token.as_deref()),
        (Some("bearer"), Some("provider:acme"))
    );

    clusters.lock().unwrap().clear();
    assert!(matches!(p.refresh(&saved).await.unwrap(), Refresh::Gone));
    assert!(matches!(p.describe(&saved).await.unwrap(), Lookup::Gone));

    let mut dedicated = saved.clone();
    dedicated.source.as_mut().unwrap().kind = "dedicated".into();
    assert!(
        p.refresh(&dedicated)
            .await
            .unwrap_err()
            .to_string()
            .contains("serverless clusters only")
    );
    let mut foreign = saved.clone();
    foreign.source.as_mut().unwrap().provider = "globex".into();
    assert!(p.refresh(&foreign).await.is_err());

    // Read-only: GETs on the org and the cluster by ID, nothing else.
    for (method, target) in calls.lock().unwrap().iter() {
        assert_eq!(method, "GET", "{target}");
        assert!(
            target == "/v1/organizations/current" || target.starts_with("/v1/serverless/clusters/"),
            "{target}"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn discovery_lists_serverless_and_says_how_to_add_dedicated_clusters() {
    let (m, _) = cloud(Arc::new(Mutex::new(vec![sandbox_json("s1.example:9092")]))).await;
    let dir = tempfile::tempdir().unwrap();
    let p = online(
        &m.url,
        &dir,
        &jwt(json!({"exp": 4_000_000_000i64, "aud": [AUD]})),
    );
    let d = p.discover().await.unwrap();
    assert_eq!(d.clusters.len(), 1);
    assert_eq!(d.clusters[0].name, "acme/default/sandbox");
    assert_eq!(d.warnings, [BY_HAND]);
    assert!(BY_HAND.contains("kaf config add redpanda NAME --bootstrap"));
}
