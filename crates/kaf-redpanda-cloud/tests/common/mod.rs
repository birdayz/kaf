//! Loopback Cloud API for the integration tests: routes by `"METHOD /path"` (query
//! excluded), records each request's method, path, query, bearer token and body.
#![allow(dead_code)]

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use kaf_redpanda_cloud::{CloudTokens, Endpoints, Login, Settings, http_client};
use kaf_testkit::registry::{Mock, serve_with};
use serde_json::{Value, json};

pub const ORG: &str = "org-acme";
pub const AUD: &str = "test-audience";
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
        // kaf is read-only against Redpanda Cloud: GET only, and no token route.
        if method != "GET" {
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
            audience: AUD.into(),
        },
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

/// What a fake `rpk cloud auth token` does.
pub enum FakeRpk<'a> {
    /// Prints this token.
    Prints(&'a str),
    /// Prints whatever is in this file, so a test can change the token between calls.
    PrintsFile(&'a Path),
    /// Prints this message to stderr and exits 1.
    Fails(&'a str),
}

/// A fake `rpk` in `dir`: a shell script on unix, `NAME.cmd` on Windows.
pub fn fake_rpk(dir: &Path, name: &str, behavior: FakeRpk<'_>) -> PathBuf {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let body = match behavior {
            FakeRpk::Prints(token) => format!("printf '%s\\n' '{token}'"),
            FakeRpk::PrintsFile(file) => format!("cat '{}'", file.display()),
            FakeRpk::Fails(msg) => format!("echo '{msg}' >&2\nexit 1"),
        };
        let p = dir.join(name);
        std::fs::write(&p, format!("#!/bin/sh\n{body}\n")).unwrap();
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o755)).unwrap();
        p
    }
    #[cfg(windows)]
    {
        let body = match behavior {
            FakeRpk::Prints(token) => format!("echo {token}"),
            FakeRpk::PrintsFile(file) => format!("type \"{}\"", file.display()),
            FakeRpk::Fails(msg) => format!("echo {msg} 1>&2\r\nexit /b 1"),
        };
        let p = dir.join(format!("{name}.cmd"));
        std::fs::write(&p, format!("@echo off\r\n{body}\r\n")).unwrap();
        p
    }
}

fn unique_name() -> String {
    static N: AtomicUsize = AtomicUsize::new(0);
    format!("rpk-{}", N.fetch_add(1, Ordering::SeqCst))
}

/// A fake `rpk` whose current login is `token`.
pub fn rpk_printing(dir: &Path, token: &str) -> PathBuf {
    fake_rpk(dir, &unique_name(), FakeRpk::Prints(token))
}

/// A fake `rpk` whose current login is whatever `file` holds.
pub fn rpk_from_file(dir: &Path, file: &Path) -> PathBuf {
    fake_rpk(dir, &unique_name(), FakeRpk::PrintsFile(file))
}

/// An rpk login through `command`; rpk.yaml does not exist.
pub fn rpk_login_with(dir: &Path, command: PathBuf) -> Login {
    Login::Rpk {
        path: Some(dir.join("no-rpk.yaml")),
        kind: None,
        command: Some(command),
    }
}

/// A token for the test audience, valid until `exp`; `sub` tells tokens apart.
pub fn token(sub: &str, exp: i64) -> String {
    jwt(json!({"exp": exp, "aud": [AUD], "sub": sub}))
}

/// The generic login of the mock tests: rpk's current token is valid for ages.
pub fn rpk_ok(dir: &Path) -> Login {
    rpk_login_with(dir, rpk_printing(dir, &token("tok", 1_000_000)))
}

/// Overwrites `file` with `token`, as rpk does when it logs in again.
pub fn set_token(file: &Path, token: &str) {
    std::fs::write(file, token).unwrap();
}

/// `GetCurrentOrganization` answering with the org named by the token's `sub`.
pub fn org_by_sub() -> Handler {
    h(|r| {
        let org = r.bearer.as_deref().map(sub).unwrap_or_default();
        ok(json!({"organization": {"id": org, "name": format!("Org {org}")}}))
    })
}
