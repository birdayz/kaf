//! Strict loopback replay of a sequence of Confluent REST exchanges.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use kaf_testkit::registry::serve_with;
use serde::Deserialize;
use serde_json::Value;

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
