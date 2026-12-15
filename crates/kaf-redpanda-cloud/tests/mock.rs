//! Logins, the org check, listings and error mapping against a loopback server.

mod common;

use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use common::*;
use kaf_redpanda_cloud::{AuthKind, CloudTokens, ControlPlane, Error, Login, Network, State};
use kaf_testkit::registry::serve_with;
use serde_json::json;

const RG_PATH: &str = "GET /v1/resource-groups";
const SL_PATH: &str = "GET /v1/serverless/clusters";

#[tokio::test]
async fn rpk_tokens_are_cached_and_refreshed_before_expiry() {
    let now = Arc::new(AtomicI64::new(1_000));
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("token");
    set_token(&file, &token("tok-1", 4_600));
    let (m, calls) = server(vec![(ORG_PATH, org(ORG, "Acme"))]).await;
    let login = rpk_login_with(dir.path(), rpk_from_file(dir.path(), &file));
    let tokens = cloud_tokens(settings(&m.url, Some(ORG), login), &now);

    let t1 = tokens.token().await.unwrap();
    assert_eq!(sub(t1.expose()), "tok-1");
    assert_eq!(t1.expires_at(), 4_600);
    assert_eq!(calls.to(ORG_PATH)[0].0.as_deref(), Some(t1.expose()));

    now.store(4_600 - 61, Ordering::SeqCst);
    set_token(&file, "rpk-must-not-be-asked");
    assert_eq!(tokens.token().await.unwrap().expose(), t1.expose());
    assert_eq!(calls.to(ORG_PATH).len(), 1);

    // audit S4: a token is refreshed before expiry, never treated as static.
    set_token(&file, &token("tok-2", 8_200));
    now.store(4_600 - 60, Ordering::SeqCst);
    let t2 = tokens.token().await.unwrap();
    assert_eq!(sub(t2.expose()), "tok-2");
    assert_eq!(
        calls.to(ORG_PATH).len(),
        2,
        "every new token is checked against the org"
    );
    assert_eq!(calls.to(ORG_PATH)[1].0.as_deref(), Some(t2.expose()));

    now.store(8_200 - 60, Ordering::SeqCst);
    set_token(&file, &token("tok-2", 8_200));
    assert!(
        tokens.token().await.is_err(),
        "rpk handing out the same token again is no refresh"
    );
    assert_eq!(
        calls.to(ORG_PATH).len(),
        2,
        "an expiring token is never sent"
    );
}

#[tokio::test]
async fn a_token_for_another_org_is_rejected() {
    let now = Arc::new(AtomicI64::new(1_000));
    let dir = tempfile::tempdir().unwrap();
    let (m, _) = server(vec![(ORG_PATH, org("org-other", "Other"))]).await;
    let tokens = cloud_tokens(settings(&m.url, Some(ORG), rpk_ok(dir.path())), &now);
    let err = tokens.token().await.unwrap_err();
    assert!(matches!(err, Error::WrongOrg { .. }), "{err:?}");
    let msg = err.to_string();
    assert!(
        msg.contains("logged in to org Other (org-other), provider acme is org org-acme"),
        "{msg}"
    );
    assert!(msg.contains("rpk cloud auth use org-acme"), "{msg}");
    assert!(!msg.contains("eyJ"), "{msg}");
    assert!(
        tokens.token().await.is_err(),
        "a rejected token is never cached"
    );
}

#[tokio::test]
async fn the_org_is_the_tokens_org() {
    let now = Arc::new(AtomicI64::new(1_000));
    let dir = tempfile::tempdir().unwrap();
    let (m, _) = server(vec![(ORG_PATH, org(ORG, "Acme"))]).await;
    let tokens = cloud_tokens(settings(&m.url, Some(ORG), rpk_ok(dir.path())), &now);
    let o = tokens.organization().await.unwrap();
    assert_eq!((o.id.as_str(), o.name.as_str()), (ORG, "Acme"));
    let cp = ControlPlane::new(tokens);
    assert_eq!(cp.current_organization().await.unwrap().name, "Acme");
}

#[tokio::test]
async fn the_audience_override_decides_which_tokens_are_accepted() {
    let now = Arc::new(AtomicI64::new(1_000));
    let dir = tempfile::tempdir().unwrap();
    let (m, calls) = server(vec![(ORG_PATH, org(ORG, "Acme"))]).await;
    let mut s = settings(&m.url, Some(ORG), rpk_ok(dir.path()));
    s.endpoints.audience = "another-cloud".into();
    let err = cloud_tokens(s.clone(), &now).token().await.unwrap_err();
    assert!(matches!(err, Error::WrongAudience { .. }), "{err:?}");
    let msg = err.to_string();
    assert!(msg.contains(AUD) && msg.contains("another-cloud"), "{msg}");
    assert!(
        calls.to(ORG_PATH).is_empty(),
        "a foreign token is never sent"
    );

    let own = jwt(json!({"exp": 1_000_000, "aud": ["another-cloud"], "sub": "tok"}));
    s.login = rpk_login_with(dir.path(), rpk_printing(dir.path(), &own));
    assert_eq!(cloud_tokens(s, &now).token().await.unwrap().expose(), own);
}

#[tokio::test]
async fn listings_follow_page_tokens() {
    let now = Arc::new(AtomicI64::new(1_000));
    let dir = tempfile::tempdir().unwrap();
    let (m, calls) = server(vec![
        (ORG_PATH, org(ORG, "Acme")),
        (
            SL_PATH,
            h(|r| match r.param("page_token").as_deref().unwrap_or("") {
                "" => ok(json!({"serverless_clusters":[{"id":"c1"},{"id":"c2"}],"next_page_token":"p2"})),
                "p2" => ok(json!({"serverless_clusters":[{"id":"c3"},{"id":"c4"}],"nextPageToken":"p3 &x"})),
                "p3 &x" => ok(json!({"serverless_clusters":[{"id":"c5"}]})),
                t => panic!("unexpected page token {t}"),
            }),
        ),
    ])
    .await;
    let cp = ControlPlane::new(cloud_tokens(
        settings(&m.url, Some(ORG), rpk_ok(dir.path())),
        &now,
    ))
    .with_paging(2, 10);
    let ids: Vec<String> = cp
        .list_serverless_clusters()
        .await
        .unwrap()
        .into_iter()
        .map(|c| c.id)
        .collect();
    assert_eq!(ids, ["c1", "c2", "c3", "c4", "c5"]);
    assert_eq!(
        calls.queries(SL_PATH),
        [
            "page_size=2",
            "page_size=2&page_token=p2",
            "page_size=2&page_token=p3%20%26x",
        ]
    );
    assert!(calls.to(SL_PATH).iter().all(|(_, body)| body.is_empty()));
    assert_eq!(calls.to(ORG_PATH).len(), 1);
    assert_eq!(
        calls.header(SL_PATH, "connect-protocol-version"),
        vec![None; 3]
    );
    assert_eq!(
        calls.header(SL_PATH, "accept"),
        vec![Some("application/json".to_string()); 3]
    );
    assert_eq!(
        calls.header(SL_PATH, "content-type"),
        vec![None; 3],
        "a GET carries no body"
    );
}

#[tokio::test]
async fn endless_listings_stop_with_an_error() {
    let now = Arc::new(AtomicI64::new(1_000));
    let dir = tempfile::tempdir().unwrap();
    let n = Arc::new(AtomicUsize::new(0));
    let (m, calls) = server(vec![
        (ORG_PATH, org(ORG, "Acme")),
        (
            SL_PATH,
            h(move |_| {
                let i = n.fetch_add(1, Ordering::SeqCst);
                ok(json!({"serverless_clusters":[{"id":"c"}],"nextPageToken":format!("p{i}")}))
            }),
        ),
        (
            RG_PATH,
            h(|_| ok(json!({"resource_groups":[],"next_page_token":"same"}))),
        ),
    ])
    .await;
    let cp = ControlPlane::new(cloud_tokens(
        settings(&m.url, Some(ORG), rpk_ok(dir.path())),
        &now,
    ))
    .with_paging(1, 3);
    let err = cp.list_serverless_clusters().await.unwrap_err();
    assert!(
        matches!(err, Error::TooManyPages { max_pages: 3, .. }),
        "{err:?}"
    );
    assert_eq!(calls.to(SL_PATH).len(), 3);
    let err = cp.list_resource_groups().await.unwrap_err();
    assert!(matches!(err, Error::PageLoop { .. }), "{err:?}");
    assert_eq!(calls.to(RG_PATH).len(), 2);
}

#[tokio::test]
async fn http_errors_map_to_actionable_errors() {
    let now = Arc::new(AtomicI64::new(1_000));
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("token");
    let first = token("tok-1", 1_000_000);
    set_token(&file, &first);
    let status = Arc::new(AtomicUsize::new(0));
    let (s, f) = (status.clone(), file.clone());
    let (m, calls) = server(vec![
        (ORG_PATH, org(ORG, "Acme")),
        (
            SL_PATH,
            h(move |r| {
                let st = s.load(Ordering::SeqCst) as u16;
                let echoed = r.bearer.clone().unwrap_or_default();
                if st == 401 && echoed == first {
                    set_token(&f, &token("tok-2", 1_000_000));
                }
                (
                    st,
                    json!({"code":"some_code","message":format!("rejected {echoed}")}).to_string(),
                )
            }),
        ),
        (
            "GET /v1/serverless/clusters/abc",
            h(|_| {
                (
                    404,
                    json!({"code":"NOT_FOUND","message":"cluster not found","details":[]})
                        .to_string(),
                )
            }),
        ),
    ])
    .await;
    let login = rpk_login_with(dir.path(), rpk_from_file(dir.path(), &file));
    let cp = ControlPlane::new(cloud_tokens(settings(&m.url, Some(ORG), login), &now));
    let mut tokens = vec![];

    status.store(401, Ordering::SeqCst);
    let err = cp.list_serverless_clusters().await.unwrap_err();
    assert!(matches!(err, Error::Unauthenticated { .. }), "{err:?}");
    assert!(err.to_string().contains("run `rpk cloud login`"), "{err}");
    assert_eq!(
        calls.to(ORG_PATH).len(),
        2,
        "a 401 retries once with a fresh token, which is checked too"
    );
    assert_eq!(calls.to(SL_PATH).len(), 2);
    tokens.extend(calls.to(SL_PATH).into_iter().filter_map(|(a, _)| a));

    for (code, check) in [
        (
            403,
            (|e: &Error| matches!(e, Error::PermissionDenied { .. })) as fn(&Error) -> bool,
        ),
        (503, |e| matches!(e, Error::Unavailable { .. })),
        (500, |e| matches!(e, Error::Api { status: 500, .. })),
    ] {
        status.store(code, Ordering::SeqCst);
        let err = cp.list_serverless_clusters().await.unwrap_err();
        assert!(check(&err), "{code}: {err:?}");
        assert!(err.to_string().contains("ListServerlessClusters"), "{err}");
        if code == 403 {
            assert!(err.to_string().contains("read clusters"), "{err}");
        }
        assert!(err.to_string().contains("rejected ***"), "{err}");
        tokens.extend(calls.to(SL_PATH).into_iter().filter_map(|(a, _)| a));
        for t in &tokens {
            assert!(!err.to_string().contains(t.as_str()), "{err}");
        }
    }

    let err = cp.get_serverless_cluster("abc").await.unwrap_err();
    assert!(matches!(err, Error::NotFound { .. }), "{err:?}");
    assert_eq!(
        err.to_string(),
        "serverless cluster abc not found: cluster not found; check the ID, or whether it was deleted"
    );
    assert_eq!(calls.to("GET /v1/serverless/clusters/abc").len(), 1);
}

#[tokio::test]
async fn an_unreachable_api_is_unavailable() {
    let now = Arc::new(AtomicI64::new(1_000));
    let dir = tempfile::tempdir().unwrap();
    let err = cloud_tokens(
        settings("http://127.0.0.1:1", Some(ORG), rpk_ok(dir.path())),
        &now,
    )
    .token()
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Unavailable { .. }), "{err:?}");
    assert!(err.to_string().contains("try again later"), "{err}");
    assert!(
        err.to_string().to_lowercase().contains("refused"),
        "the cause is kept: {err}"
    );
}

fn rpk_yaml(now: i64, acme_token: &str) -> String {
    let expired = jwt(json!({"exp": now - 1, "aud": AUD}));
    let ci = ci_token(now);
    format!(
        r#"version: 7
current_cloud_auth_org_id: org-beta
current_cloud_auth_kind: sso
cloud_auths:
  - name: org-beta-sso Beta
    organization: Beta
    org_id: org-beta
    kind: sso
    auth_token: {expired}
  - name: org-acme-sso Acme
    organization: Acme
    org_id: org-acme
    kind: sso
    auth_token: {acme_token}
  - name: org-ci-client-credentials CI
    organization: CI
    org_id: org-ci
    kind: client-credentials
    auth_token: {ci}
    client_id: rpk-cid
    client_secret: rpk-csecret
"#
    )
}

fn ci_token(now: i64) -> String {
    jwt(json!({"exp": now + 5_000, "aud": AUD, "sub": "ci"}))
}

/// rpk.yaml at `path`, read because rpk's current login (`rpk cloud auth
/// token`) has expired.
fn rpk_login(path: &Path) -> Login {
    let dir = path.parent().unwrap();
    Login::Rpk {
        path: Some(path.to_path_buf()),
        kind: None,
        command: Some(rpk_printing(dir, &jwt(json!({"exp": 1, "aud": AUD})))),
    }
}

#[tokio::test]
async fn rpk_yaml_logins_are_reused_by_org_and_never_written() {
    let now = Arc::new(AtomicI64::new(10_000));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rpk.yaml");
    let acme = jwt(json!({"exp": 20_000, "aud": AUD}));
    let text = rpk_yaml(10_000, &acme);
    std::fs::write(&path, &text).unwrap();
    let orgs = Arc::new(Mutex::new("org-acme"));
    let o = orgs.clone();
    let (m, _) = server(vec![(
        ORG_PATH,
        h(move |_| ok(json!({"organization": {"id": *o.lock().unwrap(), "name": "X"}}))),
    )])
    .await;

    let tokens = cloud_tokens(settings(&m.url, Some("org-acme"), rpk_login(&path)), &now);
    assert_eq!(tokens.token().await.unwrap().expose(), acme);

    let err = cloud_tokens(settings(&m.url, Some("org-beta"), rpk_login(&path)), &now)
        .token()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::LoginExpired { .. }), "{err:?}");
    assert!(err.to_string().contains("org-beta"), "{err}");
    assert!(err.to_string().contains("run `rpk cloud login`"), "{err}");

    *orgs.lock().unwrap() = "org-ci";
    let ci = cloud_tokens(settings(&m.url, Some("org-ci"), rpk_login(&path)), &now);
    assert_eq!(
        ci.token().await.unwrap().expose(),
        ci_token(10_000),
        "a client-credentials entry is used by its token, never refreshed"
    );

    let err = cloud_tokens(settings(&m.url, Some("org-zeta"), rpk_login(&path)), &now)
        .token()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::RpkOrgNotFound { .. }), "{err:?}");
    assert!(err.to_string().contains("Acme (org-acme, sso)"), "{err}");

    let Login::Rpk { command, .. } = rpk_login(&path) else {
        unreachable!()
    };
    let pinned = |org: &str| {
        let login = Login::Rpk {
            path: Some(path.clone()),
            kind: Some(AuthKind::ClientCredentials),
            command: command.clone(),
        };
        settings(&m.url, Some(org), login)
    };
    let err = cloud_tokens(pinned("org-acme"), &now)
        .token()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("(client-credentials)"), "{err}");
    assert_eq!(
        cloud_tokens(pinned("org-ci"), &now)
            .token()
            .await
            .unwrap()
            .expose(),
        ci_token(10_000)
    );

    let missing = dir.path().join("nope.yaml");
    let err = cloud_tokens(
        settings(&m.url, Some("org-acme"), rpk_login(&missing)),
        &now,
    )
    .token()
    .await
    .unwrap_err();
    assert!(matches!(err, Error::RpkConfigMissing { .. }), "{err:?}");

    assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
    let files = std::fs::read_dir(dir.path())
        .unwrap()
        .filter(|e| {
            !e.as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("rpk-")
        })
        .count();
    assert_eq!(files, 1, "nothing but rpk.yaml, unchanged");
}

#[tokio::test]
async fn rpk_yaml_tokens_for_another_audience_are_rejected() {
    let now = Arc::new(AtomicI64::new(10_000));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rpk.yaml");
    let foreign = jwt(json!({"exp": 20_000, "aud": ["someone-else"]}));
    std::fs::write(&path, rpk_yaml(10_000, &foreign)).unwrap();
    let (m, calls) = server(vec![(ORG_PATH, org(ORG, "Acme"))]).await;
    let err = cloud_tokens(settings(&m.url, Some(ORG), rpk_login(&path)), &now)
        .token()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::WrongAudience { .. }), "{err:?}");
    assert!(err.to_string().contains("someone-else"), "{err}");
    assert!(
        calls.to(ORG_PATH).is_empty(),
        "a foreign token is never sent"
    );
}

#[tokio::test]
async fn a_401_asks_rpk_again_and_retries_once() {
    let now = Arc::new(AtomicI64::new(10_000));
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("token");
    let old = token("old", 20_000);
    let new = token("new", 30_000);
    set_token(&file, &old);
    let (f, o, n) = (file.clone(), old.clone(), new.clone());
    let (m, calls) = server(vec![
        (ORG_PATH, org(ORG, "Acme")),
        (
            SL_PATH,
            h(move |r| {
                if r.bearer.as_deref() == Some(o.as_str()) {
                    set_token(&f, &n);
                    (
                        401,
                        json!({"code":"unauthenticated","message":"revoked"}).to_string(),
                    )
                } else {
                    ok(json!({"serverless_clusters":[{"id":"c1"}]}))
                }
            }),
        ),
    ])
    .await;
    let login = rpk_login_with(dir.path(), rpk_from_file(dir.path(), &file));
    let cp = ControlPlane::new(cloud_tokens(settings(&m.url, Some(ORG), login), &now));
    assert_eq!(cp.list_serverless_clusters().await.unwrap()[0].id, "c1");
    let used: Vec<Option<String>> = calls.to(SL_PATH).into_iter().map(|(a, _)| a).collect();
    assert_eq!(used, [Some(old), Some(new.clone())]);
    assert_eq!(cp.tokens().token().await.unwrap().expose(), new);
}

#[tokio::test]
async fn a_401_with_no_newer_rpk_token_fails_with_the_rpk_hint() {
    let now = Arc::new(AtomicI64::new(10_000));
    let dir = tempfile::tempdir().unwrap();
    let (m, calls) = server(vec![
        (ORG_PATH, org(ORG, "Acme")),
        (
            SL_PATH,
            h(|_| (401, json!({"code":"unauthenticated"}).to_string())),
        ),
    ])
    .await;
    let cp = ControlPlane::new(cloud_tokens(
        settings(&m.url, Some(ORG), rpk_ok(dir.path())),
        &now,
    ));
    let err = cp.list_serverless_clusters().await.unwrap_err();
    assert!(matches!(err, Error::Unauthenticated { .. }), "{err:?}");
    assert!(err.to_string().contains("run `rpk cloud login`"), "{err}");
    assert_eq!(calls.to(SL_PATH).len(), 1, "the same token is not resent");
}

#[tokio::test]
async fn discover_lists_serverless_clusters_with_resource_group_paths() {
    let now = Arc::new(AtomicI64::new(1_000));
    let dir = tempfile::tempdir().unwrap();
    let (m, calls) = server(vec![
        (ORG_PATH, org(ORG, "Acme")),
        (
            RG_PATH,
            h(|_| ok(json!({"resource_groups":[{"id":"rg1","name":"default"},{"id":"rg2","name":"prod"}],"next_page_token":""}))),
        ),
        (
            SL_PATH,
            h(|_| {
                ok(json!({"serverless_clusters":[
                    {"id":"s1","name":"sandbox","resource_group_id":"rg1","state":"STATE_READY","serverless_region":"pro-eu-central-1",
                     "kafka_api":{"seed_brokers":["s1.serverless.example:9092"],"private_seed_brokers":[]},
                     "schema_registry":{"url":"https://sr-s1.example","private_url":""},"console_url":"https://console-s1.example",
                     "networking_config":{"public":"STATE_ENABLED","private":"STATE_DISABLED"}},
                    {"id":"s2","name":"vault","resource_group_id":"rg2","state":"STATE_READY",
                     "kafka_api":{"seed_brokers":[],"private_seed_brokers":["s2.private.example:9092"]},
                     "networking_config":{"public":"STATE_DISABLED","private":"STATE_ENABLED"}},
                    {"id":"s3","name":"legacy","resource_group_id":"rg-gone","state":"STATE_READY"}
                ],"next_page_token":""}))
            }),
        ),
    ])
    .await;
    let cp = ControlPlane::new(cloud_tokens(
        settings(&m.url, Some(ORG), rpk_ok(dir.path())),
        &now,
    ));
    let d = cp.discover().await.unwrap();
    assert_eq!(
        calls.to(ORG_PATH).len(),
        1,
        "concurrent listings share one token and one org check"
    );
    let paths: Vec<String> = d.clusters.iter().map(|c| c.path.join("/")).collect();
    assert_eq!(paths, ["default/sandbox", "prod/vault", "rg-gone/legacy"]);

    let sandbox = &d.clusters[0];
    assert_eq!(sandbox.state, State::Ready);
    assert_eq!(sandbox.listeners[0].network, Network::Public);
    assert_eq!(
        sandbox.listeners[0].bootstrap,
        ["s1.serverless.example:9092"]
    );
    assert_eq!(sandbox.schema_registry[0].url, "https://sr-s1.example");
    assert_eq!(
        sandbox.console_url.as_deref(),
        Some("https://console-s1.example")
    );
    let vault = &d.clusters[1];
    assert_eq!(vault.listeners.len(), 1);
    assert_eq!(vault.listeners[0].network, Network::Private);
    assert_eq!(vault.listeners[0].bootstrap, ["s2.private.example:9092"]);

    assert_eq!(d.warnings.len(), 2, "{:?}", d.warnings);
    assert!(
        d.warnings[0].contains("unknown resource group rg-gone"),
        "{:?}",
        d.warnings
    );
    assert!(d.warnings[1].contains("rg-gone/legacy is ready but has no Kafka seed brokers"));
}

#[test]
fn sso_is_a_typed_unsupported_login() {
    let err = CloudTokens::new(settings("http://unused", Some(ORG), Login::Sso)).unwrap_err();
    assert!(matches!(err, Error::SsoUnsupported), "{err:?}");
    assert!(err.to_string().contains("rpk cloud login"), "{err}");
}

#[tokio::test]
async fn debug_output_never_shows_tokens() {
    let now = Arc::new(AtomicI64::new(1_000));
    let dir = tempfile::tempdir().unwrap();
    let (m, _) = server(vec![(ORG_PATH, org(ORG, "Acme"))]).await;
    let s = settings(&m.url, Some(ORG), rpk_ok(dir.path()));
    let tokens = cloud_tokens(s.clone(), &now);
    let t = tokens.token().await.unwrap();
    let cp = ControlPlane::new(tokens.clone());
    let shown = format!(
        "{s:?} {tokens:?} {cp:?} {t:?} {:?}",
        tokens.organization().await
    );
    assert!(!shown.contains(t.expose()), "{shown}");
    assert!(
        !shown.contains(t.expose().split('.').nth(1).unwrap()),
        "{shown}"
    );
    assert!(shown.contains("acme"), "{shown}");
}

#[tokio::test]
async fn get_by_id_decodes_and_reports_missing_clusters() {
    let now = Arc::new(AtomicI64::new(1_000));
    let dir = tempfile::tempdir().unwrap();
    let (m, calls) = server(vec![
        (ORG_PATH, org(ORG, "Acme")),
        (
            "GET /v1/serverless/clusters/c1",
            h(|_| ok(json!({"serverless_cluster":{"id":"c1","name":"orders","kafka_api":{"seed_brokers":["b:9092"]}}}))),
        ),
        (
            "GET /v1/serverless/clusters/c2",
            h(|_| ok(json!({"id":"c2","name":"bare","kafkaApi":{"seedBrokers":["b2:9092"]}}))),
        ),
        ("GET /v1/serverless/clusters/gone", h(|_| ok(json!({})))),
        (
            "GET /v1/serverless/clusters/a%20b%2Fc%3F",
            h(|_| ok(json!({"serverless_cluster":{"id":"a b/c?"}}))),
        ),
        (
            "GET /v1/serverless/clusters/s1",
            h(|_| ok(json!({"serverless_cluster":{"id":"s1","name":"sandbox","console_url":"https://c"}}))),
        ),
        (
            "GET /v1/serverless/clusters/s2",
            h(|_| ok(json!({"id":"s2","name":"bare","console_url":"https://c2"}))),
        ),
    ])
    .await;
    let cp = ControlPlane::new(cloud_tokens(
        settings(&m.url, Some(ORG), rpk_ok(dir.path())),
        &now,
    ));
    let c = cp.get_serverless_cluster("c1").await.unwrap();
    assert_eq!((c.id.as_str(), c.name.as_str()), ("c1", "orders"));
    assert_eq!(c.kafka_api.unwrap().seed_brokers, ["b:9092"]);
    let c = cp.get_serverless_cluster("c2").await.unwrap();
    assert_eq!((c.id.as_str(), c.name.as_str()), ("c2", "bare"));
    assert_eq!(c.kafka_api.unwrap().seed_brokers, ["b2:9092"]);
    assert_eq!(
        cp.get_serverless_cluster("a b/c?").await.unwrap().id,
        "a b/c?"
    );
    let s = cp.get_serverless_cluster("s1").await.unwrap();
    assert_eq!((s.id.as_str(), s.console_url.as_str()), ("s1", "https://c"));
    let s = cp.get_serverless_cluster("s2").await.unwrap();
    assert_eq!(
        (s.id.as_str(), s.console_url.as_str()),
        ("s2", "https://c2")
    );
    assert_eq!(calls.to("GET /v1/serverless/clusters/s1").len(), 1);
    let err = cp.get_serverless_cluster("gone").await.unwrap_err();
    assert!(matches!(err, Error::NotFound { .. }), "{err:?}");
    assert!(
        err.to_string()
            .starts_with("serverless cluster gone not found"),
        "{err}"
    );
}

fn rpk_one(org_id: &str, token: &str) -> String {
    format!(
        "cloud_auths:\n  - name: one\n    organization: Acme\n    org_id: {org_id}\n    kind: client-credentials\n    auth_token: {token}\n    client_id: rpk-cid\n    client_secret: rpk-csecret\n"
    )
}

#[tokio::test]
async fn a_malformed_rpk_yaml_token_fails_clearly() {
    let now = Arc::new(AtomicI64::new(10_000));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rpk.yaml");
    let (m, _) = server(vec![(ORG_PATH, org(ORG, "Acme"))]).await;

    std::fs::write(&path, rpk_one(ORG, "garbled-secret-token")).unwrap();
    let err = cloud_tokens(settings(&m.url, Some(ORG), rpk_login(&path)), &now)
        .token()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidToken { .. }), "{err:?}");
    let msg = err.to_string();
    assert!(msg.contains(&path.display().to_string()), "{msg}");
    assert!(msg.contains("rpk cloud login"), "{msg}");
    assert!(!msg.contains("garbled-secret-token"), "{msg}");
    assert!(!msg.contains("rpk-csecret"), "{msg}");

    let err = cloud_tokens(settings(&m.url, None, rpk_login(&path)), &now)
        .token()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Config(_)), "{err:?}");
}

#[tokio::test]
async fn the_org_check_handles_missing_audiences_rejections_and_empty_answers() {
    let now = Arc::new(AtomicI64::new(10_000));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rpk.yaml");
    std::fs::write(&path, rpk_one(ORG, &jwt(json!({"exp": 20_000})))).unwrap();
    let reply = Arc::new(Mutex::new((
        200u16,
        json!({"organization":{"id":ORG,"name":"Acme"}}),
    )));
    let r2 = reply.clone();
    let (m, _) = server(vec![(
        ORG_PATH,
        h(move |_| {
            let (s, b) = r2.lock().unwrap().clone();
            (s, b.to_string())
        }),
    )])
    .await;
    let tokens = || cloud_tokens(settings(&m.url, Some(ORG), rpk_login(&path)), &now);
    assert_eq!(
        tokens().organization().await.unwrap().id,
        ORG,
        "a token without aud is accepted"
    );

    *reply.lock().unwrap() = (401, json!({"code":"unauthenticated","message":"expired"}));
    let err = tokens().token().await.unwrap_err();
    assert!(matches!(err, Error::Unauthenticated { .. }), "{err:?}");
    assert!(err.to_string().contains("expired"), "{err}");
    assert!(err.to_string().contains("run `rpk cloud login`"), "{err}");

    *reply.lock().unwrap() = (403, json!({"code":"permission_denied"}));
    let err = tokens().token().await.unwrap_err();
    assert!(matches!(err, Error::PermissionDenied { .. }), "{err:?}");
    assert!(
        err.to_string().contains("cannot read its organization"),
        "{err}"
    );

    for body in [json!({}), json!({"organization":{}})] {
        *reply.lock().unwrap() = (200, body);
        let err = tokens().token().await.unwrap_err();
        assert!(matches!(err, Error::Decode { .. }), "{err:?}");
        assert!(err.to_string().contains("no organization"), "{err}");
    }
}

#[tokio::test]
async fn redirects_are_not_followed_with_the_token() {
    let now = Arc::new(AtomicI64::new(1_000));
    let dir = tempfile::tempdir().unwrap();
    let (elsewhere, elsewhere_calls) = server(vec![]).await;
    let target = format!("{}/v1/clusters", elsewhere.url);
    let mock = serve_with(
        move |method, path, _, _| match format!("{method} {path}").as_str() {
            ORG_PATH => (200, json!({"organization":{"id":ORG}}).to_string(), vec![]),
            _ => (
                307,
                String::new(),
                vec![("Location".into(), target.clone())],
            ),
        },
    )
    .await;
    let cp = ControlPlane::new(cloud_tokens(
        settings(&mock.url, Some(ORG), rpk_ok(dir.path())),
        &now,
    ));
    let err = cp.list_serverless_clusters().await.unwrap_err();
    assert!(matches!(err, Error::Api { status: 307, .. }), "{err:?}");
    assert!(elsewhere_calls.0.lock().unwrap().is_empty());
}

/// kaf is read-only against Redpanda Cloud (RFC 0011): these four routes are
/// everything it ever requests, and every request is a `GET`. No auth server,
/// no token route.
const ALLOWED: [&str; 4] = [
    "GET /v1/organizations/current",
    "GET /v1/resource-groups",
    "GET /v1/serverless/clusters",
    "GET /v1/serverless/clusters/s1",
];

#[tokio::test]
async fn every_cloud_call_is_a_get_on_the_allowed_list() {
    let now = Arc::new(AtomicI64::new(1_000));
    let dir = tempfile::tempdir().unwrap();
    let (m, calls) = server(vec![
        (ORG_PATH, org(ORG, "Acme")),
        (RG_PATH, h(|_| ok(json!({"resource_groups":[{"id":"rg1","name":"default"}]})))),
        (
            SL_PATH,
            h(|_| ok(json!({"serverless_clusters":[{"id":"s1","name":"sandbox","resource_group_id":"rg1",
                "state":"STATE_READY","kafka_api":{"seed_brokers":["s1.example:9092"]}}]}))),
        ),
        (
            "GET /v1/serverless/clusters/s1",
            h(|_| ok(json!({"serverless_cluster":{"id":"s1","name":"sandbox"}}))),
        ),
    ])
    .await;
    let cp = ControlPlane::new(cloud_tokens(
        settings(&m.url, Some(ORG), rpk_ok(dir.path())),
        &now,
    ));
    cp.current_organization().await.unwrap();
    assert_eq!(cp.discover().await.unwrap().clusters.len(), 1);
    cp.get_serverless_cluster("s1").await.unwrap();
    now.store(2_000_000, Ordering::SeqCst);
    assert!(cp.discover().await.is_err(), "an expired token is not used");

    let seen: Vec<String> = calls
        .0
        .lock()
        .unwrap()
        .iter()
        .map(|c| c.0.clone())
        .collect();
    assert_eq!(seen.len(), 4, "{seen:?}");
    for route in &seen {
        assert!(
            ALLOWED.contains(&route.as_str()),
            "{route} is not on the list"
        );
    }
    for route in ALLOWED {
        assert!(seen.iter().any(|r| r == route), "{route} never called");
    }
}

#[tokio::test]
async fn the_test_server_refuses_anything_but_get() {
    let (m, calls) = server(vec![(ORG_PATH, org(ORG, "Acme"))]).await;
    let http = reqwest::Client::new();
    for req in [
        http.post(format!("{}/oauth/token", m.url)),
        http.post(format!("{}/v1/organizations/current", m.url)),
        http.put(format!("{}/v1/organizations/current", m.url)),
        http.delete(format!("{}/v1/organizations/current", m.url)),
    ] {
        assert_eq!(req.send().await.unwrap().status().as_u16(), 405);
    }
    assert_eq!(calls.0.lock().unwrap().len(), 4);
    assert_eq!(
        http.get(format!("{}/v1/organizations/current", m.url))
            .send()
            .await
            .unwrap()
            .status()
            .as_u16(),
        200
    );
}
