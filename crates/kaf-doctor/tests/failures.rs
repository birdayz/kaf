//! Failure modes and their hints, against an in-process fake broker (no
//! external services needed).

mod common;

use common::*;
use kaf_doctor::{Check, Status, StepData};

/// The future must be `Send` so callers can spawn it (the MCP server does).
#[test]
fn diagnose_future_is_send() {
    fn assert_send<T: Send>(_: &T) {}
    let profile = profile("brokers: [localhost:9092]");
    let options = options();
    let mut observer = ();
    let future = kaf_doctor::diagnose(&profile, &options, &mut observer);
    assert_send(&future);
}

#[tokio::test]
async fn unresolvable_host() {
    let r = diagnose("brokers: [doctor-nosuchhost.invalid:9092]").await;
    let s = failed_at(&r, Check::Dns);
    assert!(
        s.summary
            .contains("cannot resolve doctor-nosuchhost.invalid"),
        "{s:#?}"
    );
    assert!(hint(s).contains("nslookup"), "{s:#?}");
}

#[tokio::test]
async fn closed_port() {
    let port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
        l.local_addr().expect("addr").port()
    };
    let r = diagnose(&format!("brokers: [127.0.0.1:{port}]")).await;
    let s = failed_at(&r, Check::Tcp);
    assert!(
        hint(s).contains(&format!("Nothing is listening on 127.0.0.1:{port}")),
        "{s:#?}"
    );
}

#[tokio::test]
async fn old_broker_hints_distinguish_fetch_support_from_the_supported_minimum() {
    use kafka_protocol::messages::ApiKey;

    let upgrade = "Upgrade to Kafka 2.4 or later. Kafka 2.1–2.3 support only some commands.";
    let mut old = Fake::plain();
    old.sasl = Some(vec!["PLAIN"]);
    old.apis
        .retain(|(api, ..)| *api != ApiKey::SaslAuthenticate);
    let addr = old.start().await;
    let report = diagnose(&format!(
        "brokers: ['{addr}']\n  security-protocol: SASL_PLAINTEXT\n  SASL: {{mechanism: PLAIN, username: {USER}, password: {PASSWORD}}}"
    )).await;
    assert_eq!(hint(failed_at(&report, Check::SaslAuthenticate)), upgrade);

    let mut old = Fake::plain();
    for (api, min, max) in &mut old.apis {
        match api {
            ApiKey::Metadata => (*min, *max) = (0, 0),
            ApiKey::Fetch => *max = 9,
            _ => {}
        }
    }
    let addr = old.start().await;
    let report = diagnose(&format!("brokers: ['{addr}']")).await;
    let versions = step(&report, Check::ApiVersions);
    assert_eq!(versions.status, Status::Warn);
    assert_eq!(
        hint(versions),
        format!("The broker is older than Kafka 2.1 (Fetch < v10). {upgrade}")
    );
    assert_eq!(hint(failed_at(&report, Check::Metadata)), upgrade);
}

#[tokio::test]
async fn wrong_sasl_mechanism() {
    let addr = Fake {
        sasl: Some(vec!["PLAIN"]),
        ..Fake::plain()
    }
    .start()
    .await;
    let r = diagnose(&format!(
        "brokers: ['{addr}']\n  security-protocol: SASL_PLAINTEXT\n  SASL: {{mechanism: SCRAM-SHA-256, username: {USER}, password: {PASSWORD}}}"
    ))
    .await;
    let s = failed_at(&r, Check::SaslHandshake);
    let h = hint(s);
    assert!(
        h.contains("offers PLAIN but kaf is configured for SCRAM-SHA-256")
            && h.contains("SASL.mechanism: PLAIN"),
        "{h}"
    );
    assert!(matches!(&s.data, Some(StepData::Sasl { mechanisms }) if mechanisms == &["PLAIN"]));
}

#[tokio::test]
async fn wrong_password() {
    let addr = Fake {
        sasl: Some(vec!["PLAIN"]),
        ..Fake::plain()
    }
    .start()
    .await;
    let r = diagnose(&format!(
        "brokers: ['{addr}']\n  security-protocol: SASL_PLAINTEXT\n  SASL: {{mechanism: PLAIN, username: {USER}, password: wrong}}"
    ))
    .await;
    assert_eq!(step(&r, Check::SaslHandshake).status, Status::Ok);
    let s = failed_at(&r, Check::SaslAuthenticate);
    assert!(s.summary.contains("Invalid username or password"), "{s:#?}");
    assert!(
        hint(s).contains("Check SASL.username and SASL.password"),
        "{s:#?}"
    );
}

#[tokio::test]
async fn sasl_listener_without_sasl_config() {
    let addr = Fake {
        sasl: Some(vec!["SCRAM-SHA-512"]),
        ..Fake::plain()
    }
    .start()
    .await;
    let r = diagnose(&format!("brokers: ['{addr}']")).await;
    let s = failed_at(&r, Check::Metadata);
    assert!(
        s.summary.contains("requires SASL (SCRAM-SHA-512)"),
        "{s:#?}"
    );
    assert!(
        hint(s).contains("security-protocol SASL_PLAINTEXT") && hint(s).contains("SCRAM-SHA-512"),
        "{s:#?}"
    );
}

#[tokio::test]
async fn sasl_config_on_plaintext_listener() {
    let addr = Fake::plain().start().await;
    let r = diagnose(&format!(
        "brokers: ['{addr}']\n  security-protocol: SASL_PLAINTEXT\n  SASL: {{mechanism: PLAIN, username: u, password: p}}"
    ))
    .await;
    let s = failed_at(&r, Check::SaslHandshake);
    assert!(hint(s).contains("does not use SASL"), "{s:#?}");
}

#[tokio::test]
async fn advertised_docker_name() {
    let addr = Fake {
        advertise: Some(("doctor-kafka".into(), 9092)),
        ..Fake::plain()
    }
    .start()
    .await;
    let r = diagnose(&format!("brokers: ['localhost:{}']", addr.port())).await;
    assert_eq!(step(&r, Check::Metadata).status, Status::Ok);
    let s = failed_at(&r, Check::AdvertisedListeners);
    let h = hint(s);
    assert!(
        h.contains("doctor-kafka")
            && h.contains("Docker")
            && h.contains(&format!("PLAINTEXT://localhost:{}", addr.port())),
        "{h}"
    );
    assert!(
        s.details[0].contains("broker 1 doctor-kafka:9092"),
        "{s:#?}"
    );
}

#[tokio::test]
async fn advertised_kubernetes_name() {
    let addr = Fake {
        advertise: Some(("doctor-kafka-0.doctor-kafka-brokers.kafka.svc".into(), 9092)),
        ..Fake::plain()
    }
    .start()
    .await;
    let r = diagnose(&format!("brokers: ['{addr}']")).await;
    let s = failed_at(&r, Check::AdvertisedListeners);
    assert!(hint(s).contains("k8s://"), "{s:#?}");
}

/// TLS settings for the fake broker; advertising an unresolvable name stops
/// doctor right after the steps under test.
fn tls_cluster(broker: &str, tls: &str) -> String {
    format!("brokers: ['{broker}']\n  security-protocol: SSL\n  TLS: {{{tls}}}")
}

async fn tls_fake() -> std::net::SocketAddr {
    Fake {
        tls: true,
        advertise: Some(("doctor-stop".into(), 1)),
        ..Fake::plain()
    }
    .start()
    .await
}

#[tokio::test]
async fn tls_verified_with_ca_file() {
    let addr = tls_fake().await;
    let r = diagnose(&tls_cluster(
        &format!("localhost:{}", addr.port()),
        &format!("cafile: '{}'", testdata("ca.pem")),
    ))
    .await;
    let s = step(&r, Check::Tls);
    assert_eq!(s.status, Status::Ok, "{s:#?}");
    let Some(StepData::Tls(info)) = &s.data else {
        panic!("no TLS data: {s:#?}")
    };
    assert!(info.verified && info.name_matches, "{info:#?}");
    assert_eq!(info.chain[0].subject, "CN=localhost");
    assert_eq!(info.chain[0].issuer, "CN=kaf doctor test CA");
    assert_eq!(info.chain[0].subject_alt_names, vec!["localhost"]);
    assert!(info.chain[0].days_left > 99 * 365);
    assert_eq!(step(&r, Check::ApiVersions).status, Status::Ok);
    failed_at(&r, Check::AdvertisedListeners);
}

#[tokio::test]
async fn tls_unknown_ca() {
    let addr = tls_fake().await;
    let r = diagnose(&tls_cluster(&format!("localhost:{}", addr.port()), "")).await;
    let s = failed_at(&r, Check::Tls);
    assert!(s.summary.contains("not trusted"), "{s:#?}");
    assert!(hint(s).contains("TLS.cafile"), "{s:#?}");
    // The rejected chain is still reported.
    assert!(matches!(&s.data, Some(StepData::Tls(i)) if !i.verified && i.chain.len() == 1));
}

#[tokio::test]
async fn tls_name_mismatch() {
    let addr = tls_fake().await;
    let r = diagnose(&tls_cluster(
        &addr.to_string(),
        &format!("cafile: '{}'", testdata("ca.pem")),
    ))
    .await;
    let s = failed_at(&r, Check::Tls);
    assert!(
        hint(s).contains("valid for localhost, not 127.0.0.1"),
        "{s:#?}"
    );
}

#[tokio::test]
async fn tls_insecure_is_a_warning() {
    let addr = tls_fake().await;
    let r = diagnose(&tls_cluster(
        &format!("localhost:{}", addr.port()),
        "insecure: true",
    ))
    .await;
    assert_eq!(step(&r, Check::Config).status, Status::Warn);
    assert_eq!(step(&r, Check::Tls).status, Status::Warn);
    assert_eq!(step(&r, Check::ApiVersions).status, Status::Ok);
}

#[tokio::test]
async fn tls_against_plaintext_port() {
    let addr = Fake::plain().start().await;
    let r = diagnose(&tls_cluster(&addr.to_string(), "insecure: true")).await;
    let s = failed_at(&r, Check::Tls);
    assert!(hint(s).contains("speaks plaintext Kafka"), "{s:#?}");
    assert!(hint(s).contains("security-protocol PLAINTEXT"), "{s:#?}");
}

#[tokio::test]
async fn plaintext_against_tls_port() {
    let addr = tls_fake().await;
    let r = diagnose(&format!("brokers: ['{addr}']")).await;
    let s = failed_at(&r, Check::ApiVersions);
    assert!(
        hint(s).contains("expects TLS. Set security-protocol SSL"),
        "{s:#?}"
    );
}

#[tokio::test]
async fn missing_ca_file_is_a_config_failure() {
    let r = diagnose(&tls_cluster(
        "localhost:9093",
        "cafile: /nonexistent/doctor-ca.pem",
    ))
    .await;
    let s = failed_at(&r, Check::Config);
    assert!(s.summary.contains("/nonexistent/doctor-ca.pem"), "{s:#?}");
}

#[tokio::test]
async fn one_dead_bootstrap_is_a_warning() {
    let addr = Fake {
        advertise: Some(("doctor-stop".into(), 1)),
        ..Fake::plain()
    }
    .start()
    .await;
    let r = diagnose(&format!(
        "brokers: ['doctor-nosuchhost.invalid:9092', '{addr}']"
    ))
    .await;
    assert_eq!(step(&r, Check::Dns).status, Status::Fail);
    assert_eq!(r.effective(step(&r, Check::Dns)), Status::Warn);
    assert_eq!(step(&r, Check::Metadata).status, Status::Ok);
}

#[tokio::test]
async fn json_report_has_no_secrets() {
    let addr = Fake {
        sasl: Some(vec!["PLAIN"]),
        advertise: Some(("doctor-stop".into(), 1)),
        ..Fake::plain()
    }
    .start()
    .await;
    let r = diagnose(&format!(
        "brokers: ['{addr}']\n  security-protocol: SASL_PLAINTEXT\n  SASL: {{mechanism: PLAIN, username: {USER}, password: {PASSWORD}}}"
    ))
    .await;
    assert_eq!(step(&r, Check::SaslAuthenticate).status, Status::Ok);
    let json = serde_json::to_string(&r).expect("serializes");
    assert!(!json.contains(PASSWORD), "{json}");
    assert!(json.contains("\"sasl_mechanism\":\"PLAIN\""), "{json}");
}

async fn flavor_of(fake: Fake) -> (kaf_doctor::Report, kaf_doctor::Flavor) {
    let addr = Fake {
        advertise: Some(("doctor-stop".into(), 1)),
        ..fake
    }
    .start()
    .await;
    let r = diagnose(&format!("brokers: ['{addr}']")).await;
    let s = step(&r, Check::ApiVersions);
    let Some(StepData::ApiVersions(apis)) = &s.data else {
        panic!("no ApiVersions data: {s:#?}")
    };
    let flavor = apis.flavor.clone();
    (r, flavor)
}

/// Newer Redpanda releases need not advertise a vendor API key; the
/// Metadata cluster ID (`redpanda.<uuid>`) identifies them, and the earlier
/// ApiVersions step is updated.
#[tokio::test]
async fn redpanda_is_found_by_cluster_id_without_vendor_key() {
    let (r, flavor) = flavor_of(Fake {
        cluster_id: "redpanda.9a9863d7-5f13-43b9-9a21-75cc853533f9",
        ..Fake::plain()
    })
    .await;
    assert!(matches!(flavor, kaf_doctor::Flavor::Redpanda), "{flavor:?}");
    let s = step(&r, Check::ApiVersions);
    assert!(s.summary.starts_with("Redpanda"), "{s:#?}");
    assert!(
        s.details
            .iter()
            .any(|d| d.contains("identified as Redpanda by cluster ID redpanda.9a98")),
        "{s:#?}"
    );
}

#[tokio::test]
async fn redpanda_with_vendor_key_needs_no_cluster_id() {
    let (_, flavor) = flavor_of(Fake {
        vendor_key: true,
        ..Fake::plain()
    })
    .await;
    assert!(matches!(flavor, kaf_doctor::Flavor::Redpanda), "{flavor:?}");
}

#[tokio::test]
async fn unlabelled_broker_stays_generic() {
    // flavor_of uses options() whose admin port is guaranteed closed.
    let (_, flavor) = flavor_of(Fake::plain()).await;
    assert!(matches!(flavor, kaf_doctor::Flavor::Kafka), "{flavor:?}");
}

async fn flavor_with_admin(admin: Option<(i32, &str, Option<u16>)>) -> kaf_doctor::Step {
    let addr = Fake::plain().start().await;
    let mut options = options();
    if let Some((id, host, port)) = admin {
        options.admin_port = fake_admin(id, host, port.unwrap_or(addr.port())).await;
    }
    let r = kaf_doctor::diagnose(
        &profile(&format!("brokers: ['localhost:{}']", addr.port())),
        &options,
        &mut (),
    )
    .await;
    step(&r, Check::ApiVersions).clone()
}

fn apis(s: &kaf_doctor::Step) -> &kaf_doctor::BrokerApis {
    match &s.data {
        Some(StepData::ApiVersions(a)) => a,
        other => panic!("no ApiVersions data: {other:?}"),
    }
}

/// The admin API reports this broker's node ID and advertised address.
#[tokio::test]
async fn admin_api_tied_to_the_broker_identifies_redpanda() {
    // The fake broker is node 1 and advertises localhost:<its port>.
    let s = flavor_with_admin(Some((1, "localhost", None))).await;
    assert!(
        matches!(apis(&s).flavor, kaf_doctor::Flavor::Redpanda),
        "{s:#?}"
    );
    assert!(s.summary.starts_with("Redpanda"), "{s:#?}");
    assert!(
        apis(&s).evidence[0].contains("node ID and advertised address"),
        "{s:#?}"
    );
}

/// A Redpanda on the same host (dev machine, shared VM) must not make a
/// Kafka look like Redpanda: its admin API is another node's.
#[tokio::test]
async fn unrelated_admin_api_on_the_same_host_is_not_decisive() {
    for admin in [
        (0, "localhost", None),        // other node ID
        (1, "localhost", Some(29292)), // other advertised port
        (1, "redpanda.example", None), // other advertised host
    ] {
        let s = flavor_with_admin(Some(admin)).await;
        assert!(
            matches!(apis(&s).flavor, kaf_doctor::Flavor::Kafka),
            "{admin:?}: {s:#?}"
        );
        assert!(
            apis(&s)
                .evidence
                .iter()
                .any(|e| e.starts_with("not decisive")),
            "{admin:?}: {s:#?}"
        );
        assert!(
            s.details.iter().any(|d| d.contains("not this broker's")),
            "{s:#?}"
        );
    }
}

/// Entries of an implicit kube-context provider get no Provider step; a
/// source whose provider is gone from the config does, and says so.
#[tokio::test]
async fn provider_step_only_for_configured_or_missing_providers() {
    #[derive(Default)]
    struct Seen {
        started: Vec<Check>,
        finished: Vec<Check>,
    }
    impl kaf_doctor::Observer for Seen {
        fn started(&mut self, check: Check, _: Option<&str>) {
            self.started.push(check);
        }
        fn finished(&mut self, step: &kaf_doctor::Step) {
            self.finished.push(step.check);
        }
    }
    let port = common::closed_port();
    let mut seen = Seen::default();
    let r = kaf_doctor::diagnose(
        &profile(&format!(
            "brokers: ['127.0.0.1:{port}']\n  via: k8s://doctor-ctx/kafka\n  source: {{provider: doctor-ctx, id: kafka/x, kind: strimzi}}"
        )),
        &options(),
        &mut seen,
    )
    .await;
    assert!(
        r.steps.iter().all(|s| s.check != Check::Provider),
        "{:#?}",
        r.steps
    );
    assert!(
        !seen.started.contains(&Check::Provider),
        "{:?}",
        seen.started
    );
    assert_eq!(seen.started, seen.finished, "every started step finishes");

    let r = diagnose(&format!(
        "brokers: ['127.0.0.1:{port}']\n  source: {{provider: gone, id: s1, kind: serverless}}"
    ))
    .await;
    let s = step(&r, Check::Provider);
    assert_eq!(s.status, Status::Fail);
    assert!(s.summary.contains("\"gone\" is not configured"), "{s:#?}");
}
