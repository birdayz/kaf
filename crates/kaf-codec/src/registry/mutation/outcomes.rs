//! Mutation outcomes seen from the client: requests that never reach the
//! registry change nothing, and a response that arrives after cancellation is
//! never answered with another write.
use std::sync::atomic::AtomicUsize;

use kaf_testkit::registry::{response_gate, serve_with};

use super::*;

const AVRO: &str = r#""string""#;

fn closed_endpoint() -> String {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    format!("http://{}", listener.local_addr().unwrap())
}

#[tokio::test]
async fn requests_that_cannot_be_built_or_connected_keep_pins_and_owner_lists() {
    for invalid_header in [false, true] {
        let mut config = RegistryConfig::new(&closed_endpoint());
        config.retries = 0;
        if invalid_header {
            config.auth = RegistryAuth::Bearer {
                token: "bad\ntoken".into(),
                logical_cluster: None,
                identity_pool: None,
            };
        }
        let client = RegistryClient::new(config).unwrap();
        let subject = Subject::new("orders");
        let binding = client.version_binding(&subject).unwrap();
        let schema = NewSchema::new(SchemaType::Avro, AVRO);
        let errors = [
            client.delete_subject(&subject, false).await.unwrap_err(),
            client
                .delete_version(&subject, Version::Number(1), false)
                .await
                .unwrap_err(),
            client.register(&subject, &schema, false).await.unwrap_err(),
        ];
        for err in errors {
            assert!(
                matches!(err, RegistryError::Transport { .. }),
                "invalid header {invalid_header}: {err:?}"
            );
        }
        let sent = [
            client
                .delete_subject_detailed(&subject, false)
                .await
                .unwrap_err(),
            client
                .delete_version_detailed(&subject, Version::Number(1), false)
                .await
                .unwrap_err(),
        ];
        for err in sent {
            assert_eq!(err.disposition, DeleteDisposition::NotSent, "{err:?}");
        }
        assert_eq!(client.subjects_revision("."), 0, "{invalid_header}");
        binding.check(Some(1)).unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_retryable_registration_reply_after_cancellation_is_not_retried() {
    let (gate, hold) = response_gate();
    let server = serve_with(move |method, path, _, _| match (method, path) {
        ("POST", "/subjects/orders/versions") => {
            hold();
            (
                503,
                r#"{"error_code":50301,"message":"busy"}"#.into(),
                vec![("Retry-After".into(), "1".into())],
            )
        }
        _ => (400, "{}".into(), vec![]),
    })
    .await;
    let notices = Arc::new(AtomicUsize::new(0));
    let counter = notices.clone();
    let mut config = RegistryConfig::new(&server.url);
    config.retries = 2;
    config.on_retry = Some(RetryNotice(Arc::new(move |_| {
        counter.fetch_add(1, Ordering::SeqCst);
    })));
    let client = Arc::new(RegistryClient::new(config).unwrap());
    let caller = client.clone();
    let task = tokio::spawn(async move {
        caller
            .register(
                &Subject::new("orders"),
                &NewSchema::new(SchemaType::Avro, AVRO),
                false,
            )
            .await
    });
    gate.started().await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(client.subjects_revision("."), 1, "revoked on cancellation");
    gate.release();
    // The abandoned exchange completes once and invalidates again.
    for _ in 0..500 {
        if client.subjects_revision(".") >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(client.subjects_revision("."), 2, "completion never ran");
    assert_eq!(
        server.recorded.count("POST", "/subjects/orders/versions"),
        1
    );
    assert_eq!(notices.load(Ordering::SeqCst), 0, "retried after cancel");
}

fn throttled() -> impl Fn(&str, &str, &str, &str) -> kaf_testkit::registry::Response {
    |_, _, _, _| {
        (
            429,
            r#"{"error_code":42901,"message":"slow down"}"#.into(),
            vec![("Retry-After".into(), "1".into())],
        )
    }
}

/// A DELETE whose turn arrives after the queue consumed most of its budget
/// may not retry on a Retry-After that only a fresh budget would fit.
#[tokio::test]
async fn queue_time_is_spent_from_the_budget_of_the_retry_decision() {
    for queued in [true, false] {
        let server = serve_with(throttled()).await;
        let notices = Arc::new(AtomicUsize::new(0));
        let counter = notices.clone();
        let mut config = RegistryConfig::new(&server.url);
        config.retries = 2;
        config.deadline = Duration::from_millis(1500);
        config.on_retry = Some(RetryNotice(Arc::new(move |_| {
            counter.fetch_add(1, Ordering::SeqCst);
        })));
        let client = RegistryClient::new(config).unwrap();
        let subject = Subject::new("orders");
        let mut guard = client
            .begin_delete(&subject, Some(Version::Number(1)))
            .await
            .unwrap();
        if queued {
            // The turn arrived after 1s of the 1.5s budget was spent queueing.
            Arc::get_mut(&mut guard).unwrap().started -= Duration::from_millis(1000);
        }
        let result = client
            .send_bounded::<i32>(
                Method::DELETE,
                &["subjects", "orders", "versions", "1"],
                &[],
                None,
                None,
                Operation::Delete(&guard),
            )
            .await;
        assert_eq!(result.unwrap_err().status(), Some(429));
        // Control: with the whole budget left, the same reply is retried.
        let (requests, retried) = if queued { (1, 0) } else { (2, 1) };
        assert_eq!(
            server
                .recorded
                .count("DELETE", "/subjects/orders/versions/1"),
            requests
        );
        assert_eq!(notices.load(Ordering::SeqCst), retried, "queued: {queued}");
    }
}

/// A rejected token is refreshed under the token lock; waiting for it is
/// bounded by the operation deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn waiting_for_the_token_lock_after_a_401_respects_the_deadline() {
    let (gate, hold) = response_gate();
    let server = serve_with(move |method, path, _, _| match (method, path) {
        ("POST", "/token") => (
            200,
            r#"{"access_token":"old","expires_in":3600}"#.into(),
            vec![],
        ),
        ("GET", "/contexts") => (200, r#"["."]"#.into(), vec![]),
        ("DELETE", _) => {
            hold();
            (401, "{}".into(), vec![])
        }
        _ => (400, "{}".into(), vec![]),
    })
    .await;
    let mut config = RegistryConfig::new(&server.url);
    config.deadline = Duration::from_millis(600);
    config.auth = RegistryAuth::OAuth(OAuthConfig {
        token_url: format!("{}/token", server.url),
        client_id: "client".into(),
        client_secret: "test".into(),
        scope: None,
        logical_cluster: None,
        identity_pool: None,
    });
    let client = Arc::new(RegistryClient::new(config).unwrap());
    client.contexts().await.unwrap(); // caches the token
    let subject = Subject::new("orders");
    let binding = client.version_binding(&subject).unwrap();
    let caller = client.clone();
    let task = tokio::spawn(async move {
        caller
            .delete_subject_detailed(&Subject::new("orders"), false)
            .await
    });
    gate.started().await;
    // Another request is refreshing the token when the 401 arrives.
    let refreshing = client.token.lock().await;
    gate.release();
    let err = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the token wait outlived the operation deadline")
        .unwrap()
        .unwrap_err();
    drop(refreshing);
    assert!(
        matches!(err.source, RegistryError::Transport { .. }),
        "{err:?}"
    );
    assert_ne!(err.disposition, DeleteDisposition::Uncertain);
    assert_eq!(server.recorded.count("DELETE", "/subjects/orders"), 1);
    assert_eq!(client.subjects_revision("."), 0);
    binding.check(Some(1)).unwrap();
}
