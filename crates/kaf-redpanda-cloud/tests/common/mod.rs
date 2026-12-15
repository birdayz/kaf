//! Loopback Cloud API for the integration tests: routes by `"METHOD /path"` (query
//! excluded), records each request's method, path, query, bearer token and body.
#![allow(dead_code)]

use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use kaf_redpanda_cloud::{CloudTokens, Endpoints, Login, Secret, Settings, http_client};
use kaf_testkit::registry::{Mock, serve_with};
use serde_json::{Value, json};

pub const ORG: &str = "org-acme";
pub const AUD: &str = "test-audience";
pub const TOKEN_PATH: &str = "POST /oauth/token";
pub const ORG_PATH: &str = "GET /v1/organizations/current";

pub fn jwt(claims: Value) -> String {
    let enc = |v: &[u8]| URL_SAFE_NO_PAD.encode(v);
    format!(
        "{}.{}.{}",
        enc(br#"{"alg":"RS256"}"#),
        enc(claims.to_string().as_bytes()),
        enc(b"sig")
    )
}

pub struct Req {
    pub method: String,
    pub path: String,
    pub query: String,
    pub bearer: Option<String>,
    pub body: String,
}

impl Req {
    /// The decoded value of query parameter `name`.
    pub fn param(&self, name: &str) -> Option<String> {
        query_param(&self.query, name)
    }
}

pub fn query_param(query: &str, name: &str) -> Option<String> {
    reqwest::Url::parse(&format!("http://x/?{query}"))
        .unwrap()
        .query_pairs()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.into_owned())
}

pub type Handler = Box<dyn Fn(&Req) -> (u16, String) + Send + Sync>;

/// Route key (`"METHOD /path"`), query, bearer token, body and raw head of one request.
pub type Call = (String, String, Option<String>, String, String);

#[derive(Clone, Default)]
pub struct Calls(pub Arc<Mutex<Vec<Call>>>);

impl Calls {
    pub fn to(&self, key: &str) -> Vec<(Option<String>, String)> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, ..)| k == key)
            .map(|(_, _, a, b, _)| (a.clone(), b.clone()))
            .collect()
    }

    /// The raw (still percent-encoded) query string of each request to `key`.
    pub fn queries(&self, key: &str) -> Vec<String> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, ..)| k == key)
            .map(|(_, q, ..)| q.clone())
            .collect()
    }

    /// The value of header `name` on each request to `key`.
    pub fn header(&self, key: &str, name: &str) -> Vec<Option<String>> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(k, ..)| k == key)
            .map(|(.., head)| {
                head.lines().find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.eq_ignore_ascii_case(name).then(|| v.trim().to_string())
                })
            })
            .collect()
    }
}

pub async fn server(routes: Vec<(&'static str, Handler)>) -> (Mock, Calls) {
    let calls = Calls::default();
    let rec = calls.clone();
    let mock = serve_with(move |method, target, head, body| {
        let bearer = head.lines().find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("authorization")
                .then(|| v.trim().strip_prefix("Bearer ").map(String::from))?
        });
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        let req = Req {
            method: method.to_string(),
            path: path.to_string(),
            query: query.to_string(),
            bearer,
            body: body.to_string(),
        };
        let key = format!("{method} {path}");
        rec.0.lock().unwrap().push((
            key.clone(),
            req.query.clone(),
            req.bearer.clone(),
            req.body.clone(),
            head.to_string(),
        ));
        // kaf is read-only against Redpanda Cloud: GET only, besides the OAuth
        // token request of a client-credentials login.
        if method != "GET" && key != TOKEN_PATH {
            return (
                405,
                json!({"code":"METHOD_NOT_ALLOWED","message":key,"details":[]}).to_string(),
                vec![],
            );
        }
        match routes.iter().find(|(p, _)| *p == key) {
            Some((_, h)) => {
                let (status, body) = h(&req);
                (status, body, vec![])
            }
            None => (
                404,
                json!({"code":"NOT_FOUND","message":"no route","details":[]}).to_string(),
                vec![],
            ),
        }
    })
    .await;
    (mock, calls)
}

pub fn h(f: impl Fn(&Req) -> (u16, String) + Send + Sync + 'static) -> Handler {
    Box::new(f)
}

pub fn ok(v: Value) -> (u16, String) {
    (200, v.to_string())
}

/// A token endpoint that mints `tok-N` JWTs valid for an hour from `now`.
pub fn minting(now: Arc<AtomicI64>) -> Handler {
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

pub fn org(id: &'static str, name: &'static str) -> Handler {
    h(move |_| ok(json!({"organization": {"id": id, "name": name}})))
}

pub fn settings(url: &str, org_id: Option<&str>, login: Login) -> Settings {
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

pub fn client_credentials() -> Login {
    Login::ClientCredentials {
        client_id: "cid".into(),
        client_secret: Secret::new("csecret"),
    }
}

pub fn cloud_tokens(s: Settings, now: &Arc<AtomicI64>) -> CloudTokens {
    let now = now.clone();
    CloudTokens::with(
        s,
        http_client().unwrap(),
        Arc::new(move || now.load(Ordering::SeqCst)),
    )
    .unwrap()
}

pub fn sub(token: &str) -> String {
    kaf_redpanda_cloud::Claims::parse(token)
        .unwrap()
        .sub
        .unwrap()
}
