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

/// Serves `status`/`body` to every request and records each request head.
async fn spawn_server(
    status: &'static str,
    body: &'static str,
) -> (u16, std::sync::Arc<std::sync::Mutex<Vec<String>>>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let seen = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let log = seen.clone();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                return;
            };
            let log = log.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let n = sock.read(&mut buf).await.unwrap_or(0);
                log.lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&buf[..n]).to_ascii_lowercase());
                let resp = format!(
                    "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });
    (port, seen)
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

fn local_opts(port: u16) -> ProbeOptions {
    ProbeOptions {
        ports: vec![port],
        advertised_hosts: false,
        ..Default::default()
    }
}

/// Audit F20: the Kafka SASL password is never sent to a probed endpoint.
#[tokio::test]
async fn never_forwards_the_sasl_password() {
    let (port, seen) = spawn_server(
        "401 Unauthorized",
        r#"{"error_code":40101,"message":"Unauthorized"}"#,
    )
    .await;
    let found = sr_probe::detect(&sasl_cluster("u", "p"), &local_opts(port))
        .await
        .unwrap();
    assert_eq!(found.auth, DetectedAuth::Required);
    assert_eq!(found.url, format!("http://127.0.0.1:{port}"));
    let seen = seen.lock().unwrap();
    assert!(!seen.is_empty());
    assert!(
        seen.iter().all(|r| !r.contains("authorization")),
        "{seen:?}"
    );
}

/// Audit F21: a 401/403 from an unrelated web server is not a registry.
#[tokio::test]
async fn auth_protected_non_registry_is_ignored() {
    let (port, _) = spawn_server("401 Unauthorized", "<html>login</html>").await;
    assert!(
        sr_probe::detect(&cluster("127.0.0.1:9092"), &local_opts(port))
            .await
            .is_none()
    );
    let (port, _) = spawn_server("403 Forbidden", r#"{"error_code":40401}"#).await;
    assert!(
        sr_probe::detect(&cluster("127.0.0.1:9092"), &local_opts(port))
            .await
            .is_none()
    );
}
