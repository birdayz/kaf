//! Mutation outcomes seen from the client: requests that never reach the
//! registry change nothing, and a response that arrives after cancellation is
//! never answered with another write.
use std::sync::atomic::AtomicUsize;

use kaf_testkit::registry::{response_gate, serve_with};

use super::*;

const AVRO: &str = r#""string""#;

/// A bound socket that never listens refuses connections, and keeps its
/// port reserved so no other test can start answering there.
fn refusing_endpoint() -> (tokio::net::TcpSocket, String) {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let url = format!("http://{}", socket.local_addr().unwrap());
    (socket, url)
}

/// Waits (bounded) until the abandoned exchange's task has ended.
async fn exchange_finished(client: &RegistryClient) {
    tokio::time::timeout(Duration::from_secs(10), client.detached_exit.notified())
        .await
        .expect("the detached exchange never finished");
}

#[tokio::test]
async fn requests_that_cannot_be_built_or_connected_keep_pins_and_owner_lists() {
    for invalid_header in [false, true] {
        // The refused connection and the unbuildable request must each fail
        // without a request reaching any registry.
        let (_reserved, refusing) = refusing_endpoint();
        let live = serve_with(|_, _, _, _| (400, "{}".into(), vec![])).await;
        let mut config = RegistryConfig::new(if invalid_header { &live.url } else { &refusing });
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
        assert!(live.recorded.requests.lock().unwrap().is_empty());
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
    exchange_finished(&client).await;
    assert_eq!(client.subjects_revision("."), 2, "completion never ran");
    assert_eq!(
        server.recorded.count("POST", "/subjects/orders/versions"),
        1
    );
    assert_eq!(notices.load(Ordering::SeqCst), 0, "retried after cancel");
}

/// The cancellation fence belongs to this attempt. A later registration's
/// fence doesn't, even when it didn't publish a numbered slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_detached_deleted_receipt_retires_only_its_own_owner_revision() {
    const POST: &str = "/subjects/orders/versions";
    for newer in [false, true] {
        let (gate, hold) = response_gate();
        let server = serve_with(move |method, path, _, _| match (method, path) {
            ("POST", POST) if hold() => {
                (200, r#"{"id":7,"version":3,"deleted":true}"#.into(), vec![])
            }
            ("POST", POST) => (200, r#"{"id":8}"#.into(), vec![]),
            _ => (400, "{}".into(), vec![]),
        })
        .await;
        let client = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
        let subject = Subject::new("orders");
        let schema = NewSchema::new(SchemaType::Avro, AVRO);
        tokio::select! {
            result = client.register(&subject, &schema, false) => panic!("expected a held POST: {result:?}"),
            () = gate.started() => (),
        }
        assert_eq!(client.subjects_revision("."), 1);
        if newer {
            let receipt = client.register(&subject, &schema, false).await.unwrap();
            assert_eq!(receipt.id, 8);
            assert_eq!(client.subjects_revision("."), 2);
        }
        gate.release();
        exchange_finished(&client).await;
        assert_eq!(client.subjects_revision("."), 2, "newer={newer}");
        assert_eq!(server.recorded.count("POST", POST), 1 + usize::from(newer));
    }
}

fn throttled() -> impl Fn(&str, &str, &str, &str) -> kaf_testkit::registry::Response {
    |_, _, _, _| {
        (
            429,
            r#"{"error_code":42901,"message":"slow down"}"#.into(),
            vec![("Retry-After".into(), "4".into())],
        )
    }
}

/// A waiter that really blocked behind another delete keeps the start of its
/// budget from before the wait; being granted the turn does not renew it.
#[tokio::test]
async fn a_blocked_delete_keeps_the_start_of_its_budget() {
    let server = serve_with(|_, _, _, _| (400, "{}".into(), vec![])).await;
    let client = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let subject = Subject::new("orders");
    let first = client.begin_delete(&subject, None).await.unwrap();
    let mut next = std::pin::pin!(client.begin_delete(&subject, Some(Version::Number(1))));
    assert!(futures::poll!(next.as_mut()).is_pending(), "must be queued");
    let released = Instant::now();
    drop(first);
    let second = next.await.unwrap();
    assert!(second.started < released, "budget restarted on acquisition");
}

const BUDGET: Duration = Duration::from_secs(8);
const QUEUED: Duration = Duration::from_secs(6);

/// The same caller deadline has different consequences on either side of
/// dispatch. The first request still owns the turn after the caller times
/// out, so the second request must expire without reaching the registry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn caller_deadline_distinguishes_queued_and_dispatched_deletes() {
    let run = |whole: bool| async move {
        let (gate, hold) = response_gate();
        let server = serve_with(move |method, path, _, _| match (method, path) {
            ("DELETE", "/subjects/orders" | "/subjects/orders/versions/1") => {
                hold();
                (200, if whole { "[1]" } else { "1" }.into(), vec![])
            }
            _ => (400, "{}".into(), vec![]),
        })
        .await;
        let client = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
        let subject = Subject::new("orders");
        let before = client.version_binding(&subject).unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        let delete = async |all| {
            if all {
                client
                    .delete_subject_detailed_within(&subject, false, deadline)
                    .await
                    .unwrap_err()
            } else {
                client
                    .delete_version_detailed_within(&subject, Version::Number(1), false, deadline)
                    .await
                    .unwrap_err()
            }
        };
        let (sent, queued) = tokio::join!(delete(whole), async {
            gate.started().await;
            delete(!whole).await
        });
        assert_eq!(sent.disposition, DeleteDisposition::Uncertain);
        assert_eq!(queued.disposition, DeleteDisposition::NotSent);
        assert_eq!(client.subjects_revision("."), 1);
        assert!(before.check(Some(1)).is_err());
        let refill = client.version_binding(&subject).unwrap();
        gate.release();
        exchange_finished(&client).await;
        assert_eq!(client.subjects_revision("."), 2);
        assert!(refill.check(Some(1)).is_err());
        assert_eq!(refill.check(Some(2)).is_err(), whole);
        assert!(lock(&client.delete_gates).is_empty());
        assert_eq!(server.recorded.requests.lock().unwrap().len(), 1);
    };
    tokio::join!(run(true), run(false));
}

/// A DELETE whose turn arrived after the queue consumed most of its budget
/// may not retry on a Retry-After that only a fresh budget would fit. The
/// queue time is injected by moving the start of the budget back; every
/// margin is at least a second of real time.
#[tokio::test]
async fn queue_time_is_spent_from_the_budget_of_the_retry_decision() {
    for queued in [true, false] {
        let server = serve_with(throttled()).await;
        let notices = Arc::new(AtomicUsize::new(0));
        let counter = notices.clone();
        let mut config = RegistryConfig::new(&server.url);
        config.retries = 1;
        config.deadline = BUDGET;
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
            Arc::get_mut(&mut guard).unwrap().started -= QUEUED;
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
        let err = guard.error(result.unwrap_err());
        assert_eq!(err.source.status(), Some(429));
        assert_eq!(err.disposition, DeleteDisposition::Refused);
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
/// bounded by what is left of the operation budget, and the attempt that
/// never got to send is reported as not sent.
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
    config.deadline = BUDGET;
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
    let mut guard = client.begin_delete(&subject, None).await.unwrap();
    // Two seconds remain for the gated exchange and the wait.
    Arc::get_mut(&mut guard).unwrap().started -= QUEUED;
    let caller = client.clone();
    let task = tokio::spawn(async move {
        caller
            .send_bounded::<Vec<i32>>(
                Method::DELETE,
                &["subjects", "orders"],
                &[],
                None,
                None,
                Operation::Delete(&guard),
            )
            .await
            .map_err(|e| guard.error(e))
    });
    gate.started().await;
    // Another request is refreshing the token when the 401 arrives.
    let refreshing = client.token.lock().await;
    gate.release();
    // The watchdog sits between what is left (about 2s) and a fresh budget (8s).
    let err = tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("the token wait outlived what was left of the budget")
        .unwrap()
        .unwrap_err();
    drop(refreshing);
    assert!(
        matches!(err.source, RegistryError::Transport { .. }),
        "{err:?}"
    );
    assert_eq!(err.disposition, DeleteDisposition::NotSent);
    assert_eq!(server.recorded.count("DELETE", "/subjects/orders"), 1);
    assert_eq!(client.subjects_revision("."), 0);
    binding.check(Some(1)).unwrap();
}

/// After a 429 the retry needs a new token, and the token supplier fails:
/// nothing more is sent and the attempt is reported as not sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_token_refresh_after_a_429_reports_not_sent() {
    let (gate, hold) = response_gate();
    let tokens = AtomicUsize::new(0);
    let server = serve_with(move |method, path, _, _| match (method, path) {
        ("POST", "/token") if tokens.fetch_add(1, Ordering::SeqCst) == 0 => (
            200,
            r#"{"access_token":"old","expires_in":3600}"#.into(),
            vec![],
        ),
        ("POST", "/token") => (500, "{}".into(), vec![]),
        ("GET", "/contexts") => (200, r#"["."]"#.into(), vec![]),
        ("DELETE", _) => {
            hold();
            (
                429,
                r#"{"error_code":42901,"message":"slow down"}"#.into(),
                vec![("Retry-After".into(), "1".into())],
            )
        }
        _ => (400, "{}".into(), vec![]),
    })
    .await;
    let mut config = RegistryConfig::new(&server.url);
    config.retries = 1;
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
    // The cached token expires while the first request is held.
    *client.token.lock().await = None;
    gate.release();
    let err = task.await.unwrap().unwrap_err();
    assert!(matches!(err.source, RegistryError::OAuth { .. }), "{err:?}");
    assert_eq!(err.disposition, DeleteDisposition::NotSent);
    assert_eq!(server.recorded.count("DELETE", "/subjects/orders"), 1);
    assert_eq!(client.subjects_revision("."), 0);
    binding.check(Some(1)).unwrap();
}

/// A caller deadline that is already past must stop a delete even when its
/// turn is free and every other step would be ready; nothing is sent.
#[tokio::test]
async fn an_expired_caller_deadline_sends_nothing_even_with_a_free_turn() {
    use futures::FutureExt;
    let server = serve_with(|method, path, _, _| match (method, path) {
        ("DELETE", "/subjects/orders") => (200, "[1]".into(), vec![]),
        ("DELETE", "/subjects/orders/versions/1") => (200, "1".into(), vec![]),
        _ => (400, "{}".into(), vec![]),
    })
    .await;
    let client = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let subject = Subject::new("orders");
    let binding = client.version_binding(&subject).unwrap();
    let past = tokio::time::Instant::now();
    let errors = [
        client
            .delete_subject_detailed_within(&subject, false, past)
            .await
            .unwrap_err(),
        client
            .delete_version_detailed_within(&subject, Version::Number(1), false, past)
            .await
            .unwrap_err(),
    ];
    for err in errors {
        assert_eq!(err.disposition, DeleteDisposition::NotSent, "{err:?}");
        assert!(
            matches!(err.source, RegistryError::Transport { .. }),
            "{err:?}"
        );
    }
    assert!(server.recorded.requests.lock().unwrap().is_empty());
    assert_eq!(client.subjects_revision("."), 0);
    assert!(client.detached_exit.notified().now_or_never().is_none());
    binding.check(Some(1)).unwrap();
    // Control: the same calls with time left are sent and answered.
    let later = tokio::time::Instant::now() + Duration::from_secs(30);
    assert_eq!(
        client
            .delete_subject_detailed_within(&subject, false, later)
            .await
            .unwrap(),
        [1]
    );
    assert_eq!(
        client
            .delete_version_detailed_within(&subject, Version::Number(1), false, later)
            .await
            .unwrap(),
        1
    );
}

/// A successful DELETE that names the wrong version, or none, may have
/// changed the registry: the attempt stays uncertain.
#[tokio::test]
async fn an_unexpected_numbered_receipt_is_uncertain() {
    for (receipt, version) in [
        ("3", Version::Number(1)),
        ("0", Version::Number(1)),
        ("-1", Version::Number(1)),
        ("0", Version::Latest),
    ] {
        let server = serve_with(move |_, _, _, _| (200, receipt.into(), vec![])).await;
        let client = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
        let err = client
            .delete_version_detailed(&Subject::new("orders"), version, false)
            .await
            .unwrap_err();
        assert_eq!(err.disposition, DeleteDisposition::Uncertain, "{receipt}");
        assert!(
            matches!(err.source, RegistryError::InvalidResponse { .. }),
            "{receipt}: {err:?}"
        );
        assert_eq!(server.recorded.requests.lock().unwrap().len(), 1);
    }
    // Control: the receipt for the requested version succeeds.
    let server = serve_with(|_, _, _, _| (200, "1".into(), vec![])).await;
    let client = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let deleted = client
        .delete_version_detailed(&Subject::new("orders"), Version::Number(1), false)
        .await;
    assert_eq!(deleted.unwrap(), 1);
}

/// The registry sends refusal headers and then stalls the body. The caller's
/// deadline ends the wait, but the refusal it already saw is the answer.
#[tokio::test]
async fn a_caller_deadline_during_a_refusal_body_keeps_the_refusal() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

    let attempts = [403u16, 404, 422].map(|status| async move {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let registry = tokio::spawn(async move {
            let mut lines = BufReader::new(listener.accept().await.unwrap().0).lines();
            while !lines.next_line().await.unwrap().unwrap().is_empty() {}
            let head = format!("HTTP/1.1 {status} X\r\nContent-Length: 100\r\n\r\n{{\"err");
            lines.get_mut().write_all(head.as_bytes()).await.unwrap();
            std::future::pending::<()>().await; // the rest never arrives
        });
        let client = RegistryClient::new(RegistryConfig::new(&url)).unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        let err = client
            .delete_version_detailed_within(
                &Subject::new("orders"),
                Version::Number(1),
                false,
                deadline,
            )
            .await
            .unwrap_err();
        registry.abort();
        (status, err)
    });
    for (status, err) in futures::future::join_all(attempts).await {
        assert_eq!(err.disposition, DeleteDisposition::Refused, "{status}");
        assert_eq!(err.source.status(), Some(status), "{err:?}");
    }
}

/// A 429 refusal is answered by a retry that then stalls past the caller's
/// deadline. The final attempt may have been applied: Uncertain, with the
/// deadline as its error and no HTTP status inherited from the first attempt.
#[tokio::test]
async fn a_stalled_retry_does_not_report_the_previous_refusal() {
    use kaf_testkit::registry::stall_reply;
    use std::sync::atomic::Ordering;

    let attempts = Arc::new(AtomicUsize::new(0));
    let seen = attempts.clone();
    let server = serve_with(move |method, path, _, _| match (method, path) {
        ("DELETE", "/subjects/orders/versions/1") => {
            if seen.fetch_add(1, Ordering::SeqCst) == 0 {
                (429, "{}".into(), vec![("Retry-After".into(), "0".into())])
            } else {
                stall_reply()
            }
        }
        _ => (400, "{}".into(), vec![]),
    })
    .await;
    let client = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let err = client
        .delete_version_detailed_within(
            &Subject::new("orders"),
            Version::Number(1),
            false,
            deadline,
        )
        .await
        .unwrap_err();
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(err.disposition, DeleteDisposition::Uncertain, "{err:?}");
    assert_eq!(err.source.status(), None, "{err:?}");
    assert!(
        matches!(err.source, RegistryError::Transport { .. }),
        "{err:?}"
    );
}

/// The caller's deadline ends the wait before a retry is dispatched, in
/// backoff after a 429 or during token refresh after a 401: the attempt was
/// not sent, and the refusal that caused the wait is not its status.
#[tokio::test(start_paused = true)]
async fn a_deadline_while_waiting_to_retry_does_not_report_the_refusal() {
    kaf_testkit::registry::with_manual_time(retry_deadlines()).await;
}

async fn retry_deadlines() {
    use tokio::{sync::Notify, time};

    for oauth in [false, true] {
        let waiting = Arc::new(Notify::new());
        let refreshing = waiting.clone();
        let cached = AtomicBool::new(false);
        let server = serve_with(move |method, path, _, _| match (method, path) {
            ("POST", "/token") if cached.swap(true, Ordering::SeqCst) => {
                refreshing.notify_one();
                kaf_testkit::registry::stall_reply()
            }
            ("POST", "/token") => (
                200,
                r#"{"access_token":"old","expires_in":3600}"#.into(),
                vec![],
            ),
            ("GET", "/contexts") => (200, r#"["."]"#.into(), vec![]),
            ("DELETE", "/subjects/orders") if oauth => (401, "{}".into(), vec![]),
            ("DELETE", "/subjects/orders") => {
                (429, "{}".into(), vec![("Retry-After".into(), "4".into())])
            }
            _ => (400, "{}".into(), vec![]),
        })
        .await;
        let mut config = RegistryConfig::new(&server.url);
        if oauth {
            config.auth = RegistryAuth::OAuth(OAuthConfig {
                token_url: format!("{}/token", server.url),
                client_id: "client".into(),
                client_secret: "test".into(),
                scope: None,
                logical_cluster: None,
                identity_pool: None,
            });
        } else {
            let backoff = waiting.clone();
            config.on_retry = Some(RetryNotice(Arc::new(move |_| backoff.notify_one())));
        }
        let client = RegistryClient::new(config).unwrap();
        let start = time::Instant::now();
        let budget = Duration::from_secs(2);
        let subject = Subject::new("orders");
        let (result, ()) = tokio::join!(
            client.delete_subject_detailed_within(&subject, false, start + budget),
            async {
                waiting.notified().await;
                assert_eq!(start.elapsed(), Duration::ZERO);
                time::advance(budget + Duration::from_millis(1)).await;
            }
        );
        assert_eq!(
            server.recorded.count("POST", "/token"),
            if oauth { 2 } else { 0 }
        );
        let err = result.unwrap_err();
        assert_eq!(
            err.disposition,
            DeleteDisposition::NotSent,
            "oauth {oauth}: {err:?}"
        );
        assert_eq!(err.source.status(), None, "oauth {oauth}: {err:?}");
        assert!(
            matches!(err.source, RegistryError::Transport { .. }),
            "oauth {oauth}: {err:?}"
        );
        assert_eq!(
            server.recorded.count("DELETE", "/subjects/orders"),
            1,
            "oauth {oauth}"
        );
    }
}
