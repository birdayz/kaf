//! Strict loopback and provider replay of Confluent REST exchanges.
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use kaf_testkit::now_nanos;
use kaf_testkit::registry::serve_with;
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

pub const MEDIA: &str = "application/vnd.schemaregistry.v1+json";
pub const ACCEPT: &str = "application/vnd.schemaregistry.v1+json, application/vnd.schemaregistry+json; q=0.9, application/json; q=0.5";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Exchange {
    pub method: String,
    pub path: String,
    pub request: Option<Value>,
    pub status: u16,
    pub response: Value,
}

impl Exchange {
    pub fn matches(&self, method: &str, target: &str, head: &str, body: &str) -> bool {
        let header = |name: &str| {
            head.lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.trim())
        };
        self.method == method
            && self.path == target
            && header("accept") == Some(ACCEPT)
            && match &self.request {
                Some(expected) => {
                    header("content-type") == Some(MEDIA)
                        && serde_json::from_str::<Value>(body).as_ref().ok() == Some(expected)
                }
                None => body.is_empty(),
            }
    }
}

pub struct Replay {
    pub url: String,
    total: usize,
    cursor: Arc<AtomicUsize>,
    mismatch: Arc<AtomicBool>,
}

impl Replay {
    pub fn assert_complete(&self) {
        assert!(!self.mismatch.load(Ordering::SeqCst));
        assert_eq!(self.cursor.load(Ordering::SeqCst), self.total);
    }
}

pub async fn replay(recording: &str) -> Replay {
    let tape: Vec<Exchange> = serde_json::from_str(recording).unwrap();
    let total = tape.len();
    let cursor = Arc::new(AtomicUsize::new(0));
    let pos = cursor.clone();
    let mismatch = Arc::new(AtomicBool::new(false));
    let failed = mismatch.clone();
    // Strict order matters: a missing subject becomes readable only after
    // registration. Never return a success for a wrong body, query or retry.
    let server = serve_with(move |method, target, head, body| {
        let i = pos.fetch_add(1, Ordering::SeqCst);
        if let Some(step) = tape.get(i)
            && step.matches(method, target, head, body)
        {
            return (step.status, step.response.to_string(), vec![]);
        }
        failed.store(true, Ordering::SeqCst);
        eprintln!("unexpected registry exchange {i}: {method} {target}");
        (
            400,
            r#"{"error_code":400,"message":"unexpected contract request"}"#.into(),
            vec![],
        )
    })
    .await;
    Replay {
        url: server.url,
        total,
        cursor,
        mismatch,
    }
}

#[derive(Default)]
struct Bindings {
    guids: HashMap<Uuid, Uuid>,
    timestamps: HashMap<u64, u64>,
}

impl Bindings {
    fn bind(&mut self, step: &mut Exchange, actual: &Value, started_ms: u128) {
        let expected = &mut step.response;
        if let Some(guid) = expected["guid"].as_str() {
            let captured = Uuid::parse_str(guid).unwrap();
            // Only registration can introduce a new GUID. A qualified reference
            // changes its hash with the context; other schemas retain theirs.
            if step.method == "POST" && step.path.split('?').next().unwrap().ends_with("/versions")
            {
                let live = Uuid::parse_str(actual["guid"].as_str().unwrap()).unwrap();
                assert!(!live.is_nil());
                assert_eq!(live != captured, expected.get("references").is_some());
                self.guids.entry(captured).or_insert(live);
            }
            expected["guid"] = json!(self.guids[&captured].to_string());
        }
        if let Some(captured) = expected["ts"].as_u64() {
            let live = actual["ts"].as_u64().unwrap();
            // Allow one minute of clock skew between the runner and provider.
            assert!(
                (started_ms - 60_000..=now_nanos() / 1_000_000 + 60_000)
                    .contains(&u128::from(live))
            );
            expected["ts"] = json!(*self.timestamps.entry(captured).or_insert(live));
            // Version soft deletion gets a new ts with createTs pointing back
            // to the original. Whole-subject soft deletion retains the old ts.
            if let Some(created) = expected["createTs"].as_u64() {
                assert!(live >= self.timestamps[&created]);
                expected["createTs"] = json!(self.timestamps[&created]);
            }
        }
    }
}

pub struct Provider {
    pub url: String,
    pub http: reqwest::Client,
    bindings: Bindings,
    started_ms: u128,
}

impl Provider {
    pub async fn connect() -> Option<Self> {
        let Ok(url) = std::env::var("KAF_TEST_SCHEMA_REGISTRY") else {
            eprintln!("KAF_TEST_SCHEMA_REGISTRY not set; skipping provider contract");
            return None;
        };
        let base = reqwest::Url::parse(&url).unwrap();
        assert!(
            matches!(base.scheme(), "http" | "https")
                && base.path() == "/"
                && base.query().is_none()
                && base.fragment().is_none()
                && base.username().is_empty()
                && base.password().is_none()
        );
        let url = base.origin().ascii_serialization();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let response = http
            .get(format!("{url}/v1/metadata/version"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::OK);
        let provider: Value = response.json().await.unwrap();
        assert_eq!(provider["version"], "8.4.1");

        Some(Self {
            url,
            http,
            bindings: Bindings::default(),
            started_ms: now_nanos() / 1_000_000,
        })
    }

    pub async fn exchange(
        &mut self,
        step: &mut Exchange,
        allowed_write: impl Fn(&str, &str) -> bool,
    ) -> Value {
        if let Some(captured) = step.path.strip_prefix("/schemas/guids/") {
            let captured = Uuid::parse_str(captured).unwrap();
            if !captured.is_nil() {
                let live = self.bindings.guids[&captured];
                step.path = format!("/schemas/guids/{live}");
            }
        }
        let http = &self.http;
        let url = &self.url;
        let method = step.method.as_str();
        let path = &step.path;
        if method != "GET" {
            assert!(allowed_write(method, path), "unsafe {method} {path}");
        }
        let endpoint = format!("{url}{path}");
        let request = match (method, &step.request) {
            ("GET", None) => http.get(endpoint),
            ("DELETE", None) => http.delete(endpoint),
            ("PUT", Some(body)) => http.put(endpoint).header("content-type", MEDIA).json(body),
            ("POST", Some(body)) => http.post(endpoint).header("content-type", MEDIA).json(body),
            _ => panic!("invalid contract exchange: {method} {path}"),
        };
        let response = request.header("accept", ACCEPT).send().await.unwrap();
        assert_eq!(response.status().as_u16(), step.status, "{method} {path}");
        assert_eq!(response.headers()["content-type"], MEDIA, "{method} {path}");
        let actual: Value = response.json().await.unwrap();
        self.bindings.bind(step, &actual, self.started_ms);
        actual
    }

    pub fn assert_guids(&self, n: usize) {
        let guids = &self.bindings.guids;
        assert_eq!(guids.len(), n);
        assert_eq!(guids.values().collect::<HashSet<_>>().len(), n);
    }
}
