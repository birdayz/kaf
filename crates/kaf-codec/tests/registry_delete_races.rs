//! DELETE outcomes that the client cannot see (lost, malformed or cancelled
//! replies) and overlapping deletes of one subject. Each registry fake applies
//! the deletion, so the cache must not outlive it.
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kaf_codec::registry::Reference;
use kaf_codec::registry::{OAuthConfig, RegistryAuth, RetryNotice};
use kaf_codec::{
    CodecError, DecodeAs, Decoder, DecoderOptions, EncodeSchema, Encoder, EncoderOptions,
    RegistryClient, RegistryConfig, SchemaSelector, Subject, Version,
};
use kaf_testkit::registry::{Mock, Recorded, Response, serve_with};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use kaf_testkit::registry::response_gate;

const ID: &str = "/schemas/ids/7";
const ONE: &str = "/subjects/price/versions/1";
const TWO: &str = "/subjects/price/versions/2";
const LATEST: &str = "/subjects/price/versions/latest";
const SUBJECT: &str = "/subjects/price";
const PRICE: &str =
    r#"{"type":"record","name":"Price","fields":[{"name":"amount","type":"string"}]}"#;
const ORDER: &str =
    r#"{"type":"record","name":"Order","fields":[{"name":"price","type":"Price"}]}"#;
const FRAME: &[u8] = b"\0\0\0\0\x07\x04ok";
const NO_HEADERS: [(&str, Option<&[u8]>); 0] = [];

#[derive(Clone, Copy, Debug)]
enum Target {
    Number,
    Latest,
    Subject,
}

impl Target {
    fn path(self) -> &'static str {
        match self {
            Target::Number => ONE,
            Target::Latest => LATEST,
            Target::Subject => SUBJECT,
        }
    }
    /// Latest and whole-subject deletes could have removed any version.
    fn whole(self) -> bool {
        !matches!(self, Target::Number)
    }
}

struct Fixture {
    recorded: Recorded,
    reg: Arc<RegistryClient>,
    enc: Encoder,
    held: EncodeSchema,
    dec: Decoder,
    gone: Arc<AtomicBool>,
    _server: Option<Mock>,
}

fn ok(reply: Value) -> Response {
    (200, reply.to_string(), vec![])
}

fn denied() -> Response {
    (
        403,
        r#"{"error_code":40301,"message":"denied"}"#.into(),
        vec![],
    )
}

/// Everything except DELETE: the price subject disappears once `gone` is set.
fn read_reply(gone: &AtomicBool, path: &str) -> Response {
    match path {
        ID => ok(json!({"schema":ORDER,"references":[Reference {
            name: "Price".into(), subject: "price".into(), version: 1 }]})),
        ONE | TWO if !gone.load(Ordering::SeqCst) => ok(json!({
            "subject":"price","version":if path == ONE {1} else {2},"id":8,"schema":PRICE})),
        ONE | TWO => (
            404,
            r#"{"error_code":40402,"message":"gone"}"#.into(),
            vec![],
        ),
        _ => (400, "{}".into(), vec![]),
    }
}

/// A registry where `on_delete` produces the reply for each DELETE path. It
/// sets `gone` at the moment the registry applies the deletion, which for a
/// held reply is before the hold; a refused delete leaves the subject alone.
async fn fixture(
    on_delete: impl Fn(&str, &AtomicBool) -> Response + Send + Sync + 'static,
) -> Fixture {
    fixture_with(
        |_, _| {},
        move |method, path, _, gone| (method == "DELETE").then(|| on_delete(path, gone)),
    )
    .await
}

/// Like `fixture`, with client configuration (given the server URL) and a
/// handler that may override any request; `None` serves the default registry.
async fn fixture_with(
    configure: impl FnOnce(&mut RegistryConfig, &str),
    handler: impl Fn(&str, &str, &str, &AtomicBool) -> Option<Response> + Send + Sync + 'static,
) -> Fixture {
    let gone = Arc::new(AtomicBool::new(false));
    let flag = gone.clone();
    let server = serve_with(move |method, path, head, _| {
        handler(method, path, head, &flag).unwrap_or_else(|| read_reply(&flag, path))
    })
    .await;
    let (url, recorded) = (server.url.clone(), server.recorded.clone());
    Fixture::warm(&url, recorded, gone, Some(server), configure).await
}

/// A raw HTTP/1.1 registry that applies every DELETE and closes the
/// connection without answering.
async fn dropping_fixture() -> Fixture {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let recorded = Recorded {
        requests: Arc::new(Mutex::new(Vec::new())),
    };
    let gone = Arc::new(AtomicBool::new(false));
    let (log, flag) = (recorded.requests.clone(), gone.clone());
    tokio::spawn(async move {
        loop {
            let (socket, _) = listener.accept().await.unwrap();
            let (log, flag) = (log.clone(), flag.clone());
            tokio::spawn(async move {
                let mut lines = BufReader::new(socket).lines();
                while let Ok(Some(first)) = lines.next_line().await {
                    while let Ok(Some(line)) = lines.next_line().await {
                        if line.is_empty() {
                            break;
                        }
                    }
                    log.lock().unwrap().push(format!("{first}\r\n"));
                    let mut parts = first.split(' ');
                    let (method, path) = (parts.next().unwrap(), parts.next().unwrap());
                    if method == "DELETE" {
                        flag.store(true, Ordering::SeqCst);
                        return; // dropped: the reply is lost
                    }
                    let (status, body, _) = read_reply(&flag, path);
                    let head = format!(
                        "HTTP/1.1 {status} X\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                        body.len()
                    );
                    if lines.get_mut().write_all(head.as_bytes()).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    Fixture::warm(&url, recorded, gone, None, |_, _| {}).await
}

impl Fixture {
    async fn warm(
        url: &str,
        recorded: Recorded,
        gone: Arc<AtomicBool>,
        server: Option<Mock>,
        configure: impl FnOnce(&mut RegistryConfig, &str),
    ) -> Self {
        let mut config = RegistryConfig::new(url);
        configure(&mut config, url);
        let reg = Arc::new(RegistryClient::new(config).unwrap());
        let enc = Encoder::new(reg.clone(), EncoderOptions::default());
        let selector = SchemaSelector::parse("id:7", None).unwrap();
        let held = enc.resolve("orders", &selector, false, None).await.unwrap();
        let dec = Decoder::new(
            Some(reg.clone()),
            DecoderOptions {
                value: DecodeAs::Avro,
                ..Default::default()
            },
        )
        .unwrap();
        assert!(
            dec.decode("t", &NO_HEADERS, FRAME, false)
                .await
                .unwrap()
                .is_some()
        );
        // A second, independently warm version of the same subject.
        reg.version(&Subject::new("price"), Version::Number(2), false)
            .await
            .unwrap();
        Self {
            recorded,
            reg,
            enc,
            held,
            dec,
            gone,
            _server: server,
        }
    }

    fn row() -> Value {
        json!({"price":{"amount":"ok"}})
    }

    /// The deleted target lost every cached proof; sibling versions only when
    /// the delete could have removed them too.
    async fn assert_revoked(&self, target: Target, case: &str) {
        let err: CodecError = self.enc.encode(&self.held, &Self::row()).unwrap_err();
        assert!(
            err.to_string().contains("conflicting writers"),
            "{case}: {err}"
        );
        assert!(
            self.dec
                .decode_prepared("t", &NO_HEADERS, FRAME, false)
                .is_err(),
            "{case}"
        );
        let two = self
            .reg
            .version(&Subject::new("price"), Version::Number(2), false)
            .await;
        if target.whole() {
            assert!(two.is_err(), "{case}: sibling must be read again");
            assert_eq!(self.recorded.count("GET", TWO), 2, "{case}");
        } else {
            assert!(two.is_ok(), "{case}: sibling must stay cached");
            assert_eq!(self.recorded.count("GET", TWO), 1, "{case}");
        }
    }
}

async fn delete(reg: &RegistryClient, target: Target) -> bool {
    let price = Subject::new("price");
    match target {
        Target::Subject => reg.delete_subject(&price, false).await.is_ok(),
        Target::Latest => reg
            .delete_version(&price, Version::Latest, false)
            .await
            .is_ok(),
        Target::Number => reg
            .delete_version(&price, Version::Number(1), false)
            .await
            .is_ok(),
    }
}

#[tokio::test]
async fn malformed_or_lost_delete_replies_revoke_only_what_the_delete_could_have_removed() {
    for target in [Target::Number, Target::Latest, Target::Subject] {
        for lost in [false, true] {
            let fx = if lost {
                dropping_fixture().await
            } else {
                fixture(|_, gone| {
                    gone.store(true, Ordering::SeqCst);
                    (200, "not json".into(), vec![])
                })
                .await
            };
            assert!(!delete(&fx.reg, target).await);
            assert_eq!(fx.recorded.count("DELETE", target.path()), 1, "one attempt");
            fx.assert_revoked(target, &format!("{target:?} lost: {lost}"))
                .await;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_delete_that_reached_the_registry_revokes_like_a_lost_reply() {
    for target in [Target::Number, Target::Latest, Target::Subject] {
        let (gate, hold) = response_gate();
        let fx = fixture(move |_, gone| {
            gone.store(true, Ordering::SeqCst);
            hold();
            ok(json!(1))
        })
        .await;
        let reg = fx.reg.clone();
        let task = tokio::spawn(async move { delete(&reg, target).await });
        gate.started().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        gate.release();
        fx.assert_revoked(target, &format!("cancelled {target:?}"))
            .await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deletes_of_one_subject_never_overlap_but_other_subjects_stay_independent() {
    let (gate, hold) = response_gate();
    let inflight = Arc::new(AtomicUsize::new(0));
    let peak = Arc::new(AtomicUsize::new(0));
    let (i, p) = (inflight.clone(), peak.clone());
    let fx = fixture(move |path, gone| {
        gone.store(true, Ordering::SeqCst);
        if path == SUBJECT {
            let now = i.fetch_add(1, Ordering::SeqCst) + 1;
            p.fetch_max(now, Ordering::SeqCst);
            hold();
            i.fetch_sub(1, Ordering::SeqCst);
        }
        ok(json!([1, 2]))
    })
    .await;
    let first = fx.reg.clone();
    let a = tokio::spawn(async move { delete(&first, Target::Subject).await });
    gate.started().await;
    let second = fx.reg.clone();
    let b = tokio::spawn(async move { delete(&second, Target::Subject).await });
    // An unrelated subject is not queued behind the held delete.
    tokio::time::timeout(
        Duration::from_secs(5),
        fx.reg.delete_subject(&Subject::new("other"), false),
    )
    .await
    .expect("unrelated subject was blocked")
    .unwrap();
    // The competing delete is running on its own task. Give it every chance
    // to dispatch while the first stays held.
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    assert_eq!(fx.recorded.count("DELETE", SUBJECT), 1);
    gate.release();
    let (a, b) = tokio::join!(a, b);
    assert!(a.unwrap() && b.unwrap());
    assert_eq!(peak.load(Ordering::SeqCst), 1, "deletes overlapped");
    assert_eq!(fx.recorded.count("DELETE", SUBJECT), 2);
    fx.assert_revoked(Target::Subject, "after both deletes")
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_a_queued_delete_never_invalidates_or_reaches_the_registry() {
    let (gate, hold) = response_gate();
    let fx = fixture(move |path, _| {
        if path == TWO {
            hold();
            return denied();
        }
        ok(json!([1, 2]))
    })
    .await;
    let first = fx.reg.clone();
    let a = tokio::spawn(async move {
        first
            .delete_version(&Subject::new("price"), Version::Number(2), false)
            .await
    });
    gate.started().await;
    {
        let mut b = pin!(delete(&fx.reg, Target::Subject));
        assert!(futures::poll!(b.as_mut()).is_pending());
    } // dropped while still queued
    gate.release();
    assert!(a.await.unwrap().is_err(), "refused");
    // Neither a refusal nor a delete that never started changes any pin.
    assert_eq!(fx.recorded.count("DELETE", SUBJECT), 0);
    assert_eq!(
        fx.enc.encode(&fx.held, &Fixture::row()).unwrap().bytes,
        FRAME
    );
    assert!(
        fx.dec
            .decode_prepared("t", &NO_HEADERS, FRAME, false)
            .unwrap()
            .is_some()
    );
}

/// A queued delete starts only after the one ahead of it finished. A writer
/// published for the recreated subject while it is in flight is revoked only
/// if it succeeds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_queued_delete_acts_on_the_generation_published_while_it_was_waiting() {
    for refused in [true, false] {
        let (first_gate, hold_first) = response_gate();
        let (second_gate, hold_second) = response_gate();
        let fx = fixture(move |path, gone| {
            if path == SUBJECT {
                gone.store(true, Ordering::SeqCst);
                hold_first();
                ok(json!([1, 2]))
            } else {
                hold_second();
                if refused {
                    return denied();
                }
                gone.store(true, Ordering::SeqCst);
                ok(json!(1))
            }
        })
        .await;
        let first = fx.reg.clone();
        let a = tokio::spawn(async move { delete(&first, Target::Subject).await });
        first_gate.started().await;
        let mut b = pin!(delete(&fx.reg, Target::Number));
        assert!(futures::poll!(b.as_mut()).is_pending());
        assert_eq!(fx.recorded.count("DELETE", ONE), 0);
        first_gate.release();
        tokio::select! {
            () = second_gate.started() => {}
            _ = b.as_mut() => panic!("delete finished before reaching the registry"),
        }
        assert!(a.await.unwrap());

        // The subject is recreated while the queued delete is in flight.
        fx.gone.store(false, Ordering::SeqCst);
        let selector = SchemaSelector::parse("id:7", None).unwrap();
        let fresh = fx
            .enc
            .resolve("orders", &selector, false, None)
            .await
            .unwrap();
        assert_eq!(fx.enc.encode(&fresh, &Fixture::row()).unwrap().bytes, FRAME);
        second_gate.release();
        assert_eq!(b.await, !refused);
        let kept = fx.enc.encode(&fresh, &Fixture::row());
        if refused {
            assert_eq!(kept.unwrap().bytes, FRAME, "refusal keeps the replacement");
        } else {
            assert!(
                kept.unwrap_err()
                    .to_string()
                    .contains("conflicting writers"),
                "success revokes the replacement"
            );
        }
    }
}

/// Cancelled while the registry has the DELETE but has not applied it: the
/// pins are revoked at once, the client cannot refill them from the not yet
/// deleted version for good, and the applied deletion is reconciled later.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cancelled_delete_applied_after_rewarming_is_reconciled() {
    for target in [Target::Number, Target::Subject] {
        let (gate, hold) = response_gate();
        let fx = fixture(move |_, gone| {
            hold(); // the registry applies the deletion only after release
            gone.store(true, Ordering::SeqCst);
            ok(json!(1))
        })
        .await;
        let reg = fx.reg.clone();
        let task = tokio::spawn(async move { delete(&reg, target).await });
        gate.started().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        let err = fx.enc.encode(&fx.held, &Fixture::row()).unwrap_err();
        assert!(err.to_string().contains("conflicting writers"), "{err}");

        // Everything is still readable and cacheable before the registry applies it.
        let price = Subject::new("price");
        reg_read(&fx, &price).await.unwrap();
        let selector = SchemaSelector::parse("id:7", None).unwrap();
        let fresh = fx
            .enc
            .resolve("orders", &selector, false, None)
            .await
            .unwrap();
        assert_eq!(fx.enc.encode(&fresh, &Fixture::row()).unwrap().bytes, FRAME);
        gate.release();

        // The abandoned request finishes in the background: bounded wait for
        // the final invalidation, then every refilled entry must be gone.
        let mut revoked = false;
        for _ in 0..500 {
            if fx.enc.encode(&fresh, &Fixture::row()).is_err() {
                revoked = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            revoked,
            "{target:?}: the refilled writer survived the deletion"
        );
        let reads = fx.recorded.count("GET", ONE);
        assert!(
            reg_read(&fx, &price).await.is_err(),
            "{target:?}: stale hit"
        );
        assert_eq!(
            fx.recorded.count("GET", ONE),
            reads + 1,
            "{target:?}: must miss"
        );
    }
}

async fn reg_read(fx: &Fixture, price: &Subject) -> Result<(), kaf_codec::RegistryError> {
    fx.reg
        .version(price, Version::Number(1), false)
        .await
        .map(|_| ())
}

impl Fixture {
    /// Nothing was deleted: held codecs and cached siblings stay valid.
    async fn assert_intact(&self, case: &str) {
        assert_eq!(
            self.enc.encode(&self.held, &Self::row()).unwrap().bytes,
            FRAME,
            "{case}"
        );
        assert!(
            self.dec
                .decode_prepared("t", &NO_HEADERS, FRAME, false)
                .unwrap()
                .is_some(),
            "{case}"
        );
        let price = Subject::new("price");
        self.reg
            .version(&price, Version::Number(2), false)
            .await
            .unwrap();
        assert_eq!(
            self.recorded.count("GET", TWO),
            1,
            "{case}: sibling re-read"
        );
    }
}

fn oauth(config: &mut RegistryConfig, url: &str) {
    config.auth = RegistryAuth::OAuth(OAuthConfig {
        token_url: format!("{url}/token"),
        client_id: "cid".into(),
        client_secret: "secret".into(),
        scope: None,
        logical_cluster: None,
        identity_pool: None,
    });
}

/// A delete that is still waiting to be sent -- for a fresh OAuth token or
/// for the retry after an explicit refusal -- could not have deleted anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancelling_a_delete_before_dispatch_keeps_every_pin() {
    for target in [Target::Number, Target::Latest, Target::Subject] {
        // Waiting for the token that replaces one the registry rejected.
        let (gate, hold) = response_gate();
        let fetched = AtomicUsize::new(0);
        let fx = fixture_with(oauth, move |method, path, head, _| match (method, path) {
            ("POST", "/token") => {
                let first = fetched.fetch_add(1, Ordering::SeqCst) == 0;
                if !first {
                    hold();
                }
                Some(ok(
                    json!({"access_token":if first {"old"} else {"fresh"},"expires_in":3600}),
                ))
            }
            ("DELETE", _) if head.contains("Bearer old") => Some((401, "{}".into(), vec![])),
            _ => None,
        })
        .await;
        let reg = fx.reg.clone();
        let task = tokio::spawn(async move { delete(&reg, target).await });
        gate.started().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        gate.release();
        assert_eq!(fx.recorded.count("DELETE", target.path()), 1);
        fx.assert_intact(&format!("oauth wait, {target:?}")).await;

        // Backing off after the registry answered 429 to the DELETE.
        let backoff = Arc::new(tokio::sync::Notify::new());
        let signal = backoff.clone();
        let fx = fixture_with(
            move |config, _| {
                config.retries = 2;
                config.on_retry = Some(RetryNotice(Arc::new(move |_| signal.notify_one())));
            },
            |method, _, _, _| {
                (method == "DELETE").then(|| {
                    (
                        429,
                        r#"{"error_code":42901,"message":"slow down"}"#.into(),
                        vec![("Retry-After".into(), "10".into())],
                    )
                })
            },
        )
        .await;
        let reg = fx.reg.clone();
        let task = tokio::spawn(async move { delete(&reg, target).await });
        tokio::time::timeout(Duration::from_secs(10), backoff.notified())
            .await
            .expect("the DELETE was not retried");
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(fx.recorded.count("DELETE", target.path()), 1);
        fx.assert_intact(&format!("429 backoff, {target:?}")).await;
    }
}

/// Waits for the turn of every delete still running for the subject,
/// including abandoned ones that finish in the background.
async fn take_turn(fx: &Fixture) {
    let _ = fx
        .reg
        .delete_version(&Subject::new("price"), Version::Number(9), false)
        .await;
}

/// An abandoned numbered DELETE reconciles with the same evidence as a caller
/// that stayed: a missing subject or a different deleted number removes more
/// than the requested version, a missing version removes only that one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abandoned_numbered_delete_uses_the_outcome_it_eventually_receives() {
    let missing = |code: u32| {
        (
            404,
            json!({"error_code":code,"message":"not found"}).to_string(),
            vec![],
        )
    };
    let cases: [(&str, Response, Target); 4] = [
        ("subject missing", missing(40401), Target::Subject),
        ("another number deleted", ok(json!(2)), Target::Subject),
        ("version missing", missing(40402), Target::Number),
        ("requested number deleted", ok(json!(1)), Target::Number),
    ];
    for (case, reply, revoked) in cases {
        let (gate, hold) = response_gate();
        let wipes = case != "version missing";
        let fx = fixture(move |path, gone| {
            if path != ONE {
                return denied(); // the turn-taking delete
            }
            hold();
            if wipes {
                gone.store(true, Ordering::SeqCst);
            }
            reply.clone()
        })
        .await;
        let reg = fx.reg.clone();
        let task = tokio::spawn(async move { delete(&reg, Target::Number).await });
        gate.started().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        gate.release();
        take_turn(&fx).await;
        fx.assert_revoked(revoked, case).await;
    }
}

/// A retryable status that arrives only after the caller left is not
/// answered with another write.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_rate_limit_after_cancellation_is_not_retried() {
    let (gate, hold) = response_gate();
    let notices = Arc::new(AtomicUsize::new(0));
    let counter = notices.clone();
    let fx = fixture_with(
        move |config, _| {
            config.retries = 2;
            config.on_retry = Some(RetryNotice(Arc::new(move |_| {
                counter.fetch_add(1, Ordering::SeqCst);
            })));
        },
        move |method, path, _, _| {
            (method == "DELETE" && path == ONE).then(|| {
                hold();
                (
                    429,
                    r#"{"error_code":42901,"message":"slow down"}"#.into(),
                    vec![("Retry-After".into(), "1".into())],
                )
            })
        },
    )
    .await;
    let reg = fx.reg.clone();
    let task = tokio::spawn(async move { delete(&reg, Target::Number).await });
    gate.started().await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    gate.release();
    take_turn(&fx).await;
    assert_eq!(fx.recorded.count("DELETE", ONE), 1);
    assert_eq!(notices.load(Ordering::SeqCst), 0, "retried after cancel");
    fx.assert_revoked(Target::Number, "rate limited").await;
}
