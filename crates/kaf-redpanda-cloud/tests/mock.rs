//! Logins, the org check, listings and error mapping against a loopback server.

use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use kaf_redpanda_cloud::{
    AuthKind, CloudTokens, ControlPlane, Endpoints, Error, Kind, Login, Network, Secret, Settings,
    State, http_client,
};
use kaf_testkit::registry::{Mock, serve_with};
use serde_json::{Value, json};

const ORG: &str = "org-acme";
const AUD: &str = "test-audience";
const TOKEN_PATH: &str = "/oauth/token";
const ORG_PATH: &str = "/redpanda.api.iam.v1.OrganizationService/GetCurrentOrganization";
const RG_PATH: &str = "/redpanda.api.controlplane.v1.ResourceGroupService/ListResourceGroups";
const LIST_PATH: &str = "/redpanda.api.controlplane.v1.ClusterService/ListClusters";
const GET_PATH: &str = "/redpanda.api.controlplane.v1.ClusterService/GetCluster";
const SL_PATH: &str =
    "/redpanda.api.controlplane.v1.ServerlessClusterService/ListServerlessClusters";
const SL_GET_PATH: &str =
    "/redpanda.api.controlplane.v1.ServerlessClusterService/GetServerlessCluster";

fn jwt(claims: Value) -> String {
    let enc = |v: &[u8]| URL_SAFE_NO_PAD.encode(v);
    format!(
        "{}.{}.{}",
        enc(br#"{"alg":"RS256"}"#),
        enc(claims.to_string().as_bytes()),
        enc(b"sig")
    )
}

struct Req {
    path: String,
    bearer: Option<String>,
    body: String,
}

type Handler = Box<dyn Fn(&Req) -> (u16, String) + Send + Sync>;

/// Path, bearer token and body of one request.
type Call = (String, Option<String>, String);

#[derive(Clone, Default)]
struct Calls(Arc<Mutex<Vec<Call>>>);

impl Calls {
    fn to(&self, path: &str) -> Vec<(Option<String>, String)> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(p, _, _)| p == path)
            .map(|(_, a, b)| (a.clone(), b.clone()))
            .collect()
    }
}

async fn server(routes: Vec<(&'static str, Handler)>) -> (Mock, Calls) {
    let calls = Calls::default();
    let rec = calls.clone();
    let mock = serve_with(move |method, target, head, body| {
        let bearer = head.lines().find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("authorization")
                .then(|| v.trim().strip_prefix("Bearer ").map(String::from))?
        });
        let req = Req {
            path: target.to_string(),
            bearer,
            body: body.to_string(),
        };
        rec.0
            .lock()
            .unwrap()
            .push((req.path.clone(), req.bearer.clone(), req.body.clone()));
        assert_eq!(method, "POST", "{target}");
        match routes.iter().find(|(p, _)| *p == req.path) {
            Some((_, h)) => {
                let (status, body) = h(&req);
                (status, body, vec![])
            }
            None => (
                404,
                json!({"code":"not_found","message":"no route"}).to_string(),
                vec![],
            ),
        }
    })
    .await;
    (mock, calls)
}

fn h(f: impl Fn(&Req) -> (u16, String) + Send + Sync + 'static) -> Handler {
    Box::new(f)
}

fn ok(v: Value) -> (u16, String) {
    (200, v.to_string())
}

/// A token endpoint that mints `tok-N` JWTs valid for an hour from `now`.
fn minting(now: Arc<AtomicI64>) -> Handler {
    let n = AtomicUsize::new(0);
    h(move |_| {
        let i = n.fetch_add(1, Ordering::SeqCst) + 1;
        let exp = now.load(Ordering::SeqCst) + 3600;
        ok(json!({
            "access_token": jwt(json!({"exp": exp, "aud": [AUD], "sub": format!("tok-{i}")})),
            "expires_in": 3600,
            "token_type": "Bearer",
        }))
    })
}

fn org(id: &'static str, name: &'static str) -> Handler {
    h(move |_| ok(json!({"organization": {"id": id, "name": name}})))
}

fn settings(url: &str, org_id: Option<&str>, login: Login) -> Settings {
    Settings {
        name: "acme".into(),
        org_id: org_id.map(String::from),
        login,
        endpoints: Endpoints {
            api_url: url.into(),
            auth_url: url.into(),
            audience: AUD.into(),
        },
    }
}

fn client_credentials() -> Login {
    Login::ClientCredentials {
        client_id: "cid".into(),
        client_secret: Secret::new("csecret"),
    }
}

fn source(s: Settings, now: &Arc<AtomicI64>) -> CloudTokens {
    let now = now.clone();
    CloudTokens::with(
        s,
        http_client().unwrap(),
        Arc::new(move || now.load(Ordering::SeqCst)),
    )
    .unwrap()
}

fn sub(token: &str) -> String {
    kaf_redpanda_cloud::Claims::parse(token)
        .unwrap()
        .sub
        .unwrap()
}

#[tokio::test]
async fn client_credentials_are_minted_cached_and_refreshed_before_expiry() {
    let now = Arc::new(AtomicI64::new(1_000));
    let (m, calls) = server(vec![
        (TOKEN_PATH, minting(now.clone())),
        (ORG_PATH, org(ORG, "Acme")),
    ])
    .await;
    let ts = source(settings(&m.url, Some(ORG), client_credentials()), &now);

    let t1 = ts.token().await.unwrap();
    assert_eq!(sub(t1.expose()), "tok-1");
    assert_eq!(t1.expires_at(), 4_600);
    let mints = calls.to(TOKEN_PATH);
    assert_eq!(mints.len(), 1);
    let form = &mints[0].1;
    for pair in [
        "grant_type=client_credentials",
        "client_id=cid",
        "client_secret=csecret",
        "audience=test-audience",
    ] {
        assert!(form.split('&').any(|p| p == pair), "{form}");
    }
    assert_eq!(calls.to(ORG_PATH)[0].0.as_deref(), Some(t1.expose()));

    now.store(4_600 - 61, Ordering::SeqCst);
    assert_eq!(ts.token().await.unwrap().expose(), t1.expose());
    assert_eq!(calls.to(TOKEN_PATH).len(), 1);

    now.store(4_600 - 60, Ordering::SeqCst);
    let t2 = ts.token().await.unwrap();
    assert_eq!(sub(t2.expose()), "tok-2");
    assert_eq!(calls.to(TOKEN_PATH).len(), 2);
    assert_eq!(
        calls.to(ORG_PATH).len(),
        2,
        "every new token is checked against the org"
    );
}

#[tokio::test]
async fn a_token_for_another_org_is_rejected() {
    let now = Arc::new(AtomicI64::new(1_000));
    let (m, _) = server(vec![
        (TOKEN_PATH, minting(now.clone())),
        (ORG_PATH, org("org-other", "Other")),
    ])
    .await;
    let ts = source(settings(&m.url, Some(ORG), client_credentials()), &now);
    let err = ts.token().await.unwrap_err();
    assert!(matches!(err, Error::WrongOrg { .. }), "{err:?}");
    let msg = err.to_string();
    assert!(
        msg.contains("logged in to org Other (org-other), provider acme is org org-acme"),
        "{msg}"
    );
    assert!(msg.contains("kaf provider login acme"), "{msg}");
    assert!(!msg.contains("eyJ"), "{msg}");
    assert!(
        ts.token().await.is_err(),
        "a rejected token is never cached"
    );
}

#[tokio::test]
async fn setup_learns_the_org_from_the_token() {
    let now = Arc::new(AtomicI64::new(1_000));
    let (m, _) = server(vec![
        (TOKEN_PATH, minting(now.clone())),
        (ORG_PATH, org(ORG, "Acme")),
    ])
    .await;
    let ts = source(settings(&m.url, None, client_credentials()), &now);
    let o = ts.organization().await.unwrap();
    assert_eq!((o.id.as_str(), o.name.as_str()), (ORG, "Acme"));
    let cp = ControlPlane::new(ts);
    assert_eq!(cp.current_organization().await.unwrap().name, "Acme");
}

#[tokio::test]
async fn token_endpoint_failures_map_to_actionable_errors_without_the_secret() {
    const SECRET: &str = "c+s/e=cret&x";
    let now = Arc::new(AtomicI64::new(1_000));
    let reply = Arc::new(Mutex::new((0u16, String::new())));
    let r2 = reply.clone();
    let (m, calls) = server(vec![(
        TOKEN_PATH,
        h(move |r| {
            let (status, body) = r2.lock().unwrap().clone();
            (status, body.replace("ECHO", &r.body))
        }),
    )])
    .await;
    let login = Login::ClientCredentials {
        client_id: "cid".into(),
        client_secret: Secret::new(SECRET),
    };
    let ts = source(settings(&m.url, Some(ORG), login), &now);
    let rejected =
        json!({"error":"access_denied","error_description":format!("Unauthorized {SECRET} ECHO")})
            .to_string();
    type Check = fn(&Error) -> bool;
    let cases: Vec<(u16, String, Check)> = vec![
        (401, rejected.clone(), |e| {
            matches!(e, Error::ClientCredentialsRejected { status: 401, .. })
        }),
        (403, rejected.clone(), |e| {
            matches!(e, Error::ClientCredentialsRejected { status: 403, .. })
        }),
        (400, rejected.clone(), |e| {
            matches!(e, Error::ClientCredentialsRejected { status: 400, .. })
        }),
        (500, rejected.clone(), |e| {
            matches!(e, Error::Unavailable { .. })
        }),
        (200, "not json".to_string(), |e| {
            matches!(e, Error::Decode { .. })
        }),
        (200, json!({"access_token":"opaque"}).to_string(), |e| {
            matches!(e, Error::InvalidToken { .. })
        }),
        (
            200,
            json!({"access_token": jwt(json!({"exp": 1_030, "aud": AUD}))}).to_string(),
            |e| matches!(e, Error::InvalidToken { .. }),
        ),
    ];
    for (status, body, check) in cases {
        *reply.lock().unwrap() = (status, body);
        let err = ts.token().await.unwrap_err();
        assert!(check(&err), "{status}: {err:?}");
        let msg = err.to_string();
        assert!(!msg.contains(SECRET), "{msg}");
        assert!(!msg.contains("c%2Bs%2Fe%3Dcret%26x"), "{msg}");
        if status != 200 && status != 500 {
            assert!(msg.contains("Unauthorized"), "{msg}");
            assert!(msg.contains("kaf provider login acme"), "{msg}");
        }
    }
    let form = &calls.to(TOKEN_PATH)[0].1;
    assert!(
        form.split('&')
            .any(|p| p == "client_secret=c%2Bs%2Fe%3Dcret%26x"),
        "{form}"
    );
}

#[tokio::test]
async fn listings_follow_page_tokens() {
    let now = Arc::new(AtomicI64::new(1_000));
    let (m, calls) = server(vec![
        (TOKEN_PATH, minting(now.clone())),
        (ORG_PATH, org(ORG, "Acme")),
        (
            LIST_PATH,
            h(|r| {
                let body: Value = serde_json::from_str(&r.body).unwrap();
                match body["pageToken"].as_str().unwrap_or("") {
                    "" => ok(json!({"clusters":[{"id":"c1"},{"id":"c2"}],"nextPageToken":"p2"})),
                    "p2" => {
                        ok(json!({"clusters":[{"id":"c3"},{"id":"c4"}],"next_page_token":"p3"}))
                    }
                    "p3" => ok(json!({"clusters":[{"id":"c5"}]})),
                    t => panic!("unexpected page token {t}"),
                }
            }),
        ),
    ])
    .await;
    let cp = ControlPlane::new(source(
        settings(&m.url, Some(ORG), client_credentials()),
        &now,
    ))
    .with_paging(2, 10);
    let ids: Vec<String> = cp
        .list_clusters()
        .await
        .unwrap()
        .into_iter()
        .map(|c| c.id)
        .collect();
    assert_eq!(ids, ["c1", "c2", "c3", "c4", "c5"]);
    let bodies: Vec<Value> = calls
        .to(LIST_PATH)
        .iter()
        .map(|(_, b)| serde_json::from_str(b).unwrap())
        .collect();
    assert_eq!(
        bodies,
        [
            json!({"pageSize": 2}),
            json!({"pageSize": 2, "pageToken": "p2"}),
            json!({"pageSize": 2, "pageToken": "p3"}),
        ]
    );
    assert_eq!(calls.to(TOKEN_PATH).len(), 1);
}

#[tokio::test]
async fn endless_listings_stop_with_an_error() {
    let now = Arc::new(AtomicI64::new(1_000));
    let n = Arc::new(AtomicUsize::new(0));
    let (m, calls) = server(vec![
        (TOKEN_PATH, minting(now.clone())),
        (ORG_PATH, org(ORG, "Acme")),
        (
            LIST_PATH,
            h(move |_| {
                let i = n.fetch_add(1, Ordering::SeqCst);
                ok(json!({"clusters":[{"id":"c"}],"nextPageToken":format!("p{i}")}))
            }),
        ),
        (
            SL_PATH,
            h(|_| ok(json!({"serverlessClusters":[],"nextPageToken":"same"}))),
        ),
    ])
    .await;
    let cp = ControlPlane::new(source(
        settings(&m.url, Some(ORG), client_credentials()),
        &now,
    ))
    .with_paging(1, 3);
    let err = cp.list_clusters().await.unwrap_err();
    assert!(
        matches!(err, Error::TooManyPages { max_pages: 3, .. }),
        "{err:?}"
    );
    assert_eq!(calls.to(LIST_PATH).len(), 3);
    let err = cp.list_serverless_clusters().await.unwrap_err();
    assert!(matches!(err, Error::PageLoop { .. }), "{err:?}");
    assert_eq!(calls.to(SL_PATH).len(), 2);
}

#[tokio::test]
async fn http_errors_map_to_actionable_errors() {
    let now = Arc::new(AtomicI64::new(1_000));
    let status = Arc::new(AtomicUsize::new(0));
    let s = status.clone();
    let (m, calls) = server(vec![
        (TOKEN_PATH, minting(now.clone())),
        (ORG_PATH, org(ORG, "Acme")),
        (
            LIST_PATH,
            h(move |r| {
                let st = s.load(Ordering::SeqCst) as u16;
                let echoed = r.bearer.clone().unwrap_or_default();
                (
                    st,
                    json!({"code":"some_code","message":format!("rejected {echoed}")}).to_string(),
                )
            }),
        ),
        (
            GET_PATH,
            h(|_| {
                (
                    404,
                    json!({"code":"not_found","message":"cluster not found"}).to_string(),
                )
            }),
        ),
    ])
    .await;
    let cp = ControlPlane::new(source(
        settings(&m.url, Some(ORG), client_credentials()),
        &now,
    ));
    let mut tokens = vec![];

    status.store(401, Ordering::SeqCst);
    let err = cp.list_clusters().await.unwrap_err();
    assert!(matches!(err, Error::Unauthenticated { .. }), "{err:?}");
    assert!(err.to_string().contains("kaf provider login acme"), "{err}");
    assert_eq!(
        calls.to(TOKEN_PATH).len(),
        2,
        "a 401 retries once with a fresh token"
    );
    assert_eq!(calls.to(LIST_PATH).len(), 2);
    tokens.extend(calls.to(LIST_PATH).into_iter().filter_map(|(a, _)| a));

    for (code, check) in [
        (
            403,
            (|e: &Error| matches!(e, Error::PermissionDenied { .. })) as fn(&Error) -> bool,
        ),
        (503, |e| matches!(e, Error::Unavailable { .. })),
        (500, |e| matches!(e, Error::Api { status: 500, .. })),
    ] {
        status.store(code, Ordering::SeqCst);
        let err = cp.list_clusters().await.unwrap_err();
        assert!(check(&err), "{code}: {err:?}");
        assert!(err.to_string().contains("ListClusters"), "{err}");
        assert!(err.to_string().contains("rejected ***"), "{err}");
        tokens.extend(calls.to(LIST_PATH).into_iter().filter_map(|(a, _)| a));
        for t in &tokens {
            assert!(!err.to_string().contains(t.as_str()), "{err}");
        }
    }

    let err = cp.get_cluster("abc").await.unwrap_err();
    assert!(matches!(err, Error::NotFound { .. }), "{err:?}");
    assert_eq!(
        err.to_string(),
        "cluster abc not found: cluster not found; check the ID, or whether it was deleted"
    );
    assert_eq!(
        serde_json::from_str::<Value>(&calls.to(GET_PATH)[0].1).unwrap(),
        json!({"id": "abc"})
    );
}

#[tokio::test]
async fn an_unreachable_api_is_unavailable() {
    let now = Arc::new(AtomicI64::new(1_000));
    let err = source(
        settings("http://127.0.0.1:1", Some(ORG), client_credentials()),
        &now,
    )
    .token()
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Unavailable { .. }), "{err:?}");
    assert!(err.to_string().contains("try again later"), "{err}");
}

fn rpk_yaml(now: i64, acme_token: &str) -> String {
    let expired = jwt(json!({"exp": now - 1, "aud": AUD}));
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
    auth_token: {expired}
    client_id: rpk-cid
    client_secret: rpk-csecret
"#
    )
}

fn rpk_login(path: &Path) -> Login {
    Login::Rpk {
        path: Some(path.to_path_buf()),
        kind: None,
    }
}

#[tokio::test]
async fn rpk_logins_are_reused_by_org_and_never_written() {
    let now = Arc::new(AtomicI64::new(10_000));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rpk.yaml");
    let acme = jwt(json!({"exp": 20_000, "aud": AUD}));
    let text = rpk_yaml(10_000, &acme);
    std::fs::write(&path, &text).unwrap();
    let orgs = Arc::new(Mutex::new("org-acme"));
    let o = orgs.clone();
    let (m, calls) = server(vec![
        (TOKEN_PATH, minting(now.clone())),
        (
            ORG_PATH,
            h(move |_| ok(json!({"organization": {"id": *o.lock().unwrap(), "name": "X"}}))),
        ),
    ])
    .await;

    let ts = source(settings(&m.url, Some("org-acme"), rpk_login(&path)), &now);
    assert_eq!(ts.token().await.unwrap().expose(), acme);
    assert!(calls.to(TOKEN_PATH).is_empty());

    let err = source(settings(&m.url, Some("org-beta"), rpk_login(&path)), &now)
        .token()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::LoginExpired { .. }), "{err:?}");
    assert!(err.to_string().contains("org-beta"), "{err}");
    assert!(err.to_string().contains("run `rpk cloud login`"), "{err}");

    *orgs.lock().unwrap() = "org-ci";
    let ci = source(settings(&m.url, Some("org-ci"), rpk_login(&path)), &now);
    assert_eq!(sub(ci.token().await.unwrap().expose()), "tok-1");
    let form = &calls.to(TOKEN_PATH)[0].1;
    assert!(form.split('&').any(|p| p == "client_id=rpk-cid"), "{form}");
    assert!(
        form.split('&').any(|p| p == "client_secret=rpk-csecret"),
        "{form}"
    );

    let err = source(settings(&m.url, Some("org-zeta"), rpk_login(&path)), &now)
        .token()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::RpkOrgNotFound { .. }), "{err:?}");
    assert!(err.to_string().contains("Acme (org-acme, sso)"), "{err}");

    let pinned = Login::Rpk {
        path: Some(path.clone()),
        kind: Some(AuthKind::ClientCredentials),
    };
    let err = source(settings(&m.url, Some("org-acme"), pinned), &now)
        .token()
        .await
        .unwrap_err();
    assert!(err.to_string().contains("(client-credentials)"), "{err}");

    let missing = dir.path().join("nope.yaml");
    let err = source(
        settings(&m.url, Some("org-acme"), rpk_login(&missing)),
        &now,
    )
    .token()
    .await
    .unwrap_err();
    assert!(matches!(err, Error::RpkConfigMissing { .. }), "{err:?}");

    assert_eq!(std::fs::read_to_string(&path).unwrap(), text);
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[tokio::test]
async fn rpk_tokens_for_another_audience_are_rejected() {
    let now = Arc::new(AtomicI64::new(10_000));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rpk.yaml");
    let foreign = jwt(json!({"exp": 20_000, "aud": ["someone-else"]}));
    std::fs::write(&path, rpk_yaml(10_000, &foreign)).unwrap();
    let (m, calls) = server(vec![(ORG_PATH, org(ORG, "Acme"))]).await;
    let err = source(settings(&m.url, Some(ORG), rpk_login(&path)), &now)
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
async fn a_401_rereads_rpk_and_retries_once() {
    let now = Arc::new(AtomicI64::new(10_000));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rpk.yaml");
    let old = jwt(json!({"exp": 20_000, "aud": AUD, "sub": "old"}));
    let new = jwt(json!({"exp": 30_000, "aud": AUD, "sub": "new"}));
    std::fs::write(&path, rpk_yaml(10_000, &old)).unwrap();
    let (p, o, n) = (path.clone(), old.clone(), new.clone());
    let (m, calls) = server(vec![
        (ORG_PATH, org(ORG, "Acme")),
        (
            LIST_PATH,
            h(move |r| {
                if r.bearer.as_deref() == Some(o.as_str()) {
                    std::fs::write(&p, rpk_yaml(10_000, &n)).unwrap();
                    (
                        401,
                        json!({"code":"unauthenticated","message":"revoked"}).to_string(),
                    )
                } else {
                    ok(json!({"clusters":[{"id":"c1"}]}))
                }
            }),
        ),
    ])
    .await;
    let cp = ControlPlane::new(source(settings(&m.url, Some(ORG), rpk_login(&path)), &now));
    assert_eq!(cp.list_clusters().await.unwrap()[0].id, "c1");
    let used: Vec<Option<String>> = calls.to(LIST_PATH).into_iter().map(|(a, _)| a).collect();
    assert_eq!(used, [Some(old), Some(new.clone())]);
    assert_eq!(cp.tokens().token().await.unwrap().expose(), new);
}

#[tokio::test]
async fn a_401_with_no_newer_rpk_token_fails_with_the_rpk_hint() {
    let now = Arc::new(AtomicI64::new(10_000));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rpk.yaml");
    std::fs::write(
        &path,
        rpk_yaml(10_000, &jwt(json!({"exp": 20_000, "aud": AUD}))),
    )
    .unwrap();
    let (m, calls) = server(vec![
        (ORG_PATH, org(ORG, "Acme")),
        (
            LIST_PATH,
            h(|_| (401, json!({"code":"unauthenticated"}).to_string())),
        ),
    ])
    .await;
    let cp = ControlPlane::new(source(settings(&m.url, Some(ORG), rpk_login(&path)), &now));
    let err = cp.list_clusters().await.unwrap_err();
    assert!(matches!(err, Error::Unauthenticated { .. }), "{err:?}");
    assert!(err.to_string().contains("run `rpk cloud login`"), "{err}");
    assert_eq!(calls.to(LIST_PATH).len(), 1, "the same token is not resent");
}

#[tokio::test]
async fn discover_maps_every_cluster_with_resource_group_paths() {
    let now = Arc::new(AtomicI64::new(1_000));
    let (m, calls) = server(vec![
        (TOKEN_PATH, minting(now.clone())),
        (ORG_PATH, org(ORG, "Acme")),
        (
            RG_PATH,
            h(|_| ok(json!({"resourceGroups":[{"id":"rg1","name":"default"},{"id":"rg2","name":"prod"}]}))),
        ),
        (
            LIST_PATH,
            h(|_| {
                ok(json!({"clusters":[
                    {"id":"c1","name":"orders","resource_group_id":"rg2","state":"STATE_READY","type":"TYPE_BYOC",
                     "cloud_provider":"CLOUD_PROVIDER_AWS","region":"eu-west-1",
                     "kafka_api":{"seed_brokers":["seed-c1.example:9092"]},
                     "schema_registry":{"url":"https://sr-c1.example"},
                     "redpanda_console":{"url":"https://console-c1.example"}},
                    {"id":"c2","name":"legacy","resource_group_id":"rg-gone","state":"STATE_READY","type":"TYPE_DEDICATED"}
                ]}))
            }),
        ),
        (
            SL_PATH,
            h(|_| {
                ok(json!({"serverlessClusters":[
                    {"id":"s1","name":"sandbox","resourceGroupId":"rg1","state":"STATE_READY","serverlessRegion":"pro-eu-central-1",
                     "kafkaApi":{"seedBrokers":["s1.serverless.example:9092"]},
                     "schemaRegistry":{"url":"https://sr-s1.example"},"consoleUrl":"https://console-s1.example",
                     "networkingConfig":{"public":"STATE_ENABLED","private":"STATE_DISABLED"}}
                ]}))
            }),
        ),
    ])
    .await;
    let cp = ControlPlane::new(source(
        settings(&m.url, Some(ORG), client_credentials()),
        &now,
    ));
    let d = cp.discover().await.unwrap();
    assert_eq!(
        calls.to(TOKEN_PATH).len(),
        1,
        "concurrent listings share one token"
    );
    assert_eq!(calls.to(ORG_PATH).len(), 1);
    let paths: Vec<String> = d.clusters.iter().map(|c| c.path.join("/")).collect();
    assert_eq!(paths, ["default/sandbox", "prod/orders", "rg-gone/legacy"]);

    let sandbox = &d.clusters[0];
    assert_eq!(
        (sandbox.kind, sandbox.state),
        (Kind::Serverless, State::Ready)
    );
    assert_eq!(sandbox.listeners[0].network, Network::Public);
    assert_eq!(
        sandbox.listeners[0].bootstrap,
        ["s1.serverless.example:9092"]
    );
    assert_eq!(
        serde_json::to_value(&sandbox.listeners[0].auth).unwrap(),
        json!(["cloud-login"])
    );
    let orders = &d.clusters[1];
    assert_eq!(orders.kind, Kind::Byoc);
    assert_eq!(orders.cloud_provider.as_deref(), Some("aws"));
    assert_eq!(
        serde_json::to_value(&orders.listeners[0].auth).unwrap(),
        json!(["scram"])
    );
    assert_eq!(orders.schema_registry[0].url, "https://sr-c1.example");
    assert_eq!(
        orders.console_url.as_deref(),
        Some("https://console-c1.example")
    );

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

#[test]
fn debug_output_never_shows_secrets() {
    let s = settings("http://unused", Some(ORG), client_credentials());
    let shown = format!("{s:?} {:?}", CloudTokens::new(s.clone()).unwrap());
    assert!(!shown.contains("csecret"), "{shown}");
    assert!(shown.contains("cid"), "{shown}");
}

#[tokio::test]
async fn get_by_id_decodes_and_reports_missing_clusters() {
    let now = Arc::new(AtomicI64::new(1_000));
    let (m, calls) = server(vec![
        (TOKEN_PATH, minting(now.clone())),
        (ORG_PATH, org(ORG, "Acme")),
        (
            GET_PATH,
            h(|r| {
                let id: Value = serde_json::from_str(&r.body).unwrap();
                match id["id"].as_str().unwrap() {
                    "c1" => ok(json!({"cluster":{"id":"c1","name":"orders","kafkaApi":{"seedBrokers":["b:9092"]}}})),
                    _ => ok(json!({})),
                }
            }),
        ),
        (
            SL_GET_PATH,
            h(|_| ok(json!({"serverlessCluster":{"id":"s1","name":"sandbox","consoleUrl":"https://c"}}))),
        ),
    ])
    .await;
    let cp = ControlPlane::new(source(
        settings(&m.url, Some(ORG), client_credentials()),
        &now,
    ));
    let c = cp.get_cluster("c1").await.unwrap();
    assert_eq!((c.id.as_str(), c.name.as_str()), ("c1", "orders"));
    assert_eq!(c.kafka_api.unwrap().seed_brokers, ["b:9092"]);
    let s = cp.get_serverless_cluster("s1").await.unwrap();
    assert_eq!((s.id.as_str(), s.console_url.as_str()), ("s1", "https://c"));
    assert_eq!(
        serde_json::from_str::<Value>(&calls.to(SL_GET_PATH)[0].1).unwrap(),
        json!({"id": "s1"})
    );
    let err = cp.get_cluster("gone").await.unwrap_err();
    assert!(matches!(err, Error::NotFound { .. }), "{err:?}");
    assert!(
        err.to_string().starts_with("cluster gone not found"),
        "{err}"
    );
}

fn rpk_one(org_id: &str, token: &str, creds: bool) -> String {
    let creds = if creds {
        "    client_id: rpk-cid\n    client_secret: rpk-csecret\n"
    } else {
        ""
    };
    format!(
        "cloud_auths:\n  - name: one\n    organization: Acme\n    org_id: {org_id}\n    kind: client-credentials\n    auth_token: {token}\n{creds}"
    )
}

#[tokio::test]
async fn malformed_rpk_tokens_fail_clearly_or_fall_back_to_saved_credentials() {
    let now = Arc::new(AtomicI64::new(10_000));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("rpk.yaml");
    let (m, calls) = server(vec![
        (TOKEN_PATH, minting(now.clone())),
        (ORG_PATH, org(ORG, "Acme")),
    ])
    .await;

    std::fs::write(&path, rpk_one(ORG, "garbled-secret-token", false)).unwrap();
    let err = source(settings(&m.url, Some(ORG), rpk_login(&path)), &now)
        .token()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidToken { .. }), "{err:?}");
    let msg = err.to_string();
    assert!(msg.contains(&path.display().to_string()), "{msg}");
    assert!(msg.contains("rpk cloud login"), "{msg}");
    assert!(!msg.contains("garbled-secret-token"), "{msg}");
    assert!(calls.to(TOKEN_PATH).is_empty());

    std::fs::write(&path, rpk_one(ORG, "garbled-secret-token", true)).unwrap();
    let t = source(settings(&m.url, Some(ORG), rpk_login(&path)), &now)
        .token()
        .await
        .unwrap();
    assert_eq!(sub(t.expose()), "tok-1");
    assert!(calls.to(TOKEN_PATH)[0].1.contains("client_id=rpk-cid"));

    let err = source(settings(&m.url, None, rpk_login(&path)), &now)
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
    std::fs::write(&path, rpk_one(ORG, &jwt(json!({"exp": 20_000})), false)).unwrap();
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
    let ts = || source(settings(&m.url, Some(ORG), rpk_login(&path)), &now);
    assert_eq!(
        ts().organization().await.unwrap().id,
        ORG,
        "a token without aud is accepted"
    );

    *reply.lock().unwrap() = (401, json!({"code":"unauthenticated","message":"expired"}));
    let err = ts().token().await.unwrap_err();
    assert!(matches!(err, Error::Unauthenticated { .. }), "{err:?}");
    assert!(err.to_string().contains("expired"), "{err}");
    assert!(err.to_string().contains("run `rpk cloud login`"), "{err}");

    for body in [json!({}), json!({"organization":{}})] {
        *reply.lock().unwrap() = (200, body);
        let err = ts().token().await.unwrap_err();
        assert!(matches!(err, Error::Decode { .. }), "{err:?}");
        assert!(err.to_string().contains("no organization"), "{err}");
    }
}

#[tokio::test]
async fn redirects_are_not_followed_with_the_token() {
    let now = Arc::new(AtomicI64::new(1_000));
    let (elsewhere, elsewhere_calls) = server(vec![]).await;
    let target = format!("{}{LIST_PATH}", elsewhere.url);
    let mock = serve_with(move |_, path, _, _| match path {
        TOKEN_PATH => (
            200,
            json!({"access_token": jwt(json!({"exp": 9_999, "aud": AUD}))}).to_string(),
            vec![],
        ),
        ORG_PATH => (200, json!({"organization":{"id":ORG}}).to_string(), vec![]),
        _ => (
            307,
            String::new(),
            vec![("Location".into(), target.clone())],
        ),
    })
    .await;
    let cp = ControlPlane::new(source(
        settings(&mock.url, Some(ORG), client_credentials()),
        &now,
    ));
    let err = cp.list_clusters().await.unwrap_err();
    assert!(matches!(err, Error::Api { status: 307, .. }), "{err:?}");
    assert!(elsewhere_calls.0.lock().unwrap().is_empty());
}
