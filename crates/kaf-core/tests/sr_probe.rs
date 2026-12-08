//! Schema Registry detection against the local Redpanda (compose profile
//! `redpanda`: Kafka on 19092, registry published on 18081 instead of 8081).
//!
//! Needs `KAF_TEST_REDPANDA_BROKERS=localhost:19092` and
//! `KAF_TEST_SCHEMA_REGISTRY=http://localhost:18081`; skipped otherwise.

use std::time::{Duration, Instant};

use kaf_core::config::{Cluster, Sasl};
use kaf_core::sr_probe::{self, DetectedAuth, ProbeOptions};

fn env() -> Option<(String, u16)> {
    let brokers = std::env::var("KAF_TEST_REDPANDA_BROKERS").ok();
    let sr = std::env::var("KAF_TEST_SCHEMA_REGISTRY").ok();
    let (Some(b), Some(sr)) = (brokers, sr) else {
        eprintln!("skipped: set KAF_TEST_REDPANDA_BROKERS and KAF_TEST_SCHEMA_REGISTRY");
        return None;
    };
    let port = sr.rsplit(':').next()?.trim_end_matches('/').parse().ok()?;
    Some((b, port))
}

fn cluster(brokers: &str) -> Cluster {
    Cluster {
        name: "auth-sr-probe".into(),
        brokers: vec![brokers.into()],
        ..Default::default()
    }
}

#[tokio::test]
async fn finds_the_registry_next_to_redpanda() {
    let Some((brokers, port)) = env() else { return };
    let opts = ProbeOptions {
        ports: vec![8081, port],
        ..Default::default()
    };
    let started = Instant::now();
    let found = sr_probe::detect(&cluster(&brokers), &opts)
        .await
        .expect("registry detected");
    assert_eq!(found.url, format!("http://localhost:{port}"));
    assert_eq!(found.auth, DetectedAuth::None);
    assert!(started.elapsed() < Duration::from_millis(2500));
}

#[tokio::test]
async fn kafka_alone_has_no_registry() {
    // Plain Kafka on 9092 serves nothing on the registry ports.
    let Some(kafka) = std::env::var("KAF_TEST_BROKERS").ok() else {
        eprintln!("skipped: set KAF_TEST_BROKERS");
        return;
    };
    let opts = ProbeOptions {
        ports: vec![8081],
        ..Default::default()
    };
    let started = Instant::now();
    let found = sr_probe::detect(&cluster(&kafka), &opts).await;
    assert!(found.is_none(), "{found:?}");
    assert!(started.elapsed() < Duration::from_millis(2500));
}

#[tokio::test]
async fn closed_ports_fail_fast() {
    let opts = ProbeOptions {
        ports: vec![1],
        ..Default::default()
    };
    let started = Instant::now();
    assert!(
        sr_probe::detect(&cluster("127.0.0.1:9092"), &opts)
            .await
            .is_none()
    );
    assert!(started.elapsed() < Duration::from_millis(2500));
}

/// A registry that answers 401 unless the request carries basic auth for
/// `u:p` (Redpanda with SASL on the Schema Registry).
async fn spawn_authenticated_registry() -> u16 {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                let req = String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase();
                // base64("u:p")
                let ok = req.contains("authorization: basic dtpw");
                let (status, body) = if ok {
                    ("200 OK", r#"{"mode":"READWRITE"}"#)
                } else {
                    (
                        "401 Unauthorized",
                        r#"{"error_code":40101,"message":"Unauthorized"}"#,
                    )
                };
                let resp = format!(
                    "HTTP/1.1 {status}\r\ncontent-type: application/vnd.schemaregistry.v1+json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    port
}

fn sasl_cluster(user: &str, password: &str) -> Cluster {
    Cluster {
        provider: Some("redpanda".into()),
        sasl: Some(Sasl {
            mechanism: "SCRAM-SHA-256".into(),
            username: user.into(),
            password: password.into(),
            ..Default::default()
        }),
        ..cluster("127.0.0.1:9092")
    }
}

#[tokio::test]
async fn tries_the_sasl_user_when_anonymous_is_refused() {
    let port = spawn_authenticated_registry().await;
    let opts = ProbeOptions {
        ports: vec![port],
        advertised_hosts: false,
        ..Default::default()
    };
    let found = sr_probe::detect(&sasl_cluster("u", "p"), &opts)
        .await
        .unwrap();
    assert_eq!(found.auth, DetectedAuth::KafkaCredentials);
    assert_eq!(found.url, format!("http://127.0.0.1:{port}"));
    let creds = found.credentials.unwrap();
    assert_eq!(
        (creds.username.as_str(), creds.password.as_str()),
        ("u", "p")
    );

    // Wrong credentials: the registry is reported, the user must supply some.
    let found = sr_probe::detect(&sasl_cluster("u", "wrong"), &opts)
        .await
        .unwrap();
    assert_eq!(found.auth, DetectedAuth::Required);
    assert!(found.credentials.is_none());
    let found = sr_probe::detect(&cluster("127.0.0.1:9092"), &opts)
        .await
        .unwrap();
    assert_eq!(found.auth, DetectedAuth::Required);
}
