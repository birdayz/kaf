//! Doctor against real brokers. Each test is skipped unless its variable is set:
//!
//! - `KAF_TEST_BROKERS=localhost:9092` (Apache Kafka, `docker compose up -d kafka`)
//! - `KAF_TEST_REDPANDA_BROKERS=localhost:19092` (`docker compose --profile redpanda up -d`)
//! - `KAF_TEST_SASL_BROKERS=localhost:9094` (SASL_PLAINTEXT, user `kaf` / `kaf-secret`
//!   with PLAIN and SCRAM-SHA-256/512)

mod common;

use common::*;
use kaf_doctor::{Check, Flavor, Options, Status, StepData};

fn env(var: &str) -> Option<String> {
    let v = std::env::var(var).ok().filter(|v| !v.is_empty());
    if v.is_none() {
        eprintln!("{var} not set; skipping");
    }
    v
}

async fn all_ok(cluster_yaml: &str) -> kaf_doctor::Report {
    let profile = profile(cluster_yaml);
    let r = kaf_doctor::diagnose(&profile, &Options::default(), &mut ()).await;
    assert_eq!(r.status, Status::Ok, "{:#?}", r.steps);
    for check in [
        Check::Config,
        Check::Dns,
        Check::Tcp,
        Check::ApiVersions,
        Check::Metadata,
        Check::AdvertisedListeners,
        Check::Client,
        Check::DescribeTopics,
        Check::ListGroups,
    ] {
        assert_eq!(
            step(&r, check).status,
            Status::Ok,
            "{check:?}: {:#?}",
            r.steps
        );
    }
    r
}

fn flavor(r: &kaf_doctor::Report) -> &Flavor {
    match &step(r, Check::ApiVersions).data {
        Some(StepData::ApiVersions(apis)) => &apis.flavor,
        other => panic!("no ApiVersions data: {other:?}"),
    }
}

#[tokio::test]
async fn configured_broker_passes() {
    let Some(b) = env("KAF_TEST_BROKERS") else {
        return;
    };
    let r = all_ok(&format!("brokers: [{b}]")).await;
    // In a Redpanda compatibility row the whole suite, not just the
    // Redpanda-specific tests, runs against the same broker.
    if std::env::var("KAF_TEST_REDPANDA_BROKERS").as_ref() == Ok(&b) {
        assert!(matches!(flavor(&r), Flavor::Redpanda), "{:?}", flavor(&r));
    } else {
        assert!(
            matches!(flavor(&r), Flavor::ApacheKafka | Flavor::Kafka),
            "{:?}",
            flavor(&r)
        );
    }
    assert_eq!(step(&r, Check::Tls).status, Status::Skip);
    assert_eq!(step(&r, Check::SaslHandshake).status, Status::Skip);
}

#[tokio::test]
async fn redpanda_is_recognized() {
    let Some(b) = env("KAF_TEST_REDPANDA_BROKERS") else {
        return;
    };
    let r = all_ok(&format!("brokers: [{b}]")).await;
    assert!(matches!(flavor(&r), Flavor::Redpanda), "{:?}", flavor(&r));
    // The Metadata cluster ID agrees with the ApiVersions-based detection.
    let Some(StepData::Metadata(m)) = &step(&r, Check::Metadata).data else {
        panic!("no metadata: {:#?}", r.steps)
    };
    assert!(
        m.cluster_id
            .as_deref()
            .is_some_and(|id| id.starts_with("redpanda.")),
        "{m:?}"
    );
}

#[tokio::test]
async fn tls_against_a_plaintext_broker() {
    let Some(b) = env("KAF_TEST_BROKERS") else {
        return;
    };
    let r = diagnose(&format!("brokers: [{b}]\n  security-protocol: SSL")).await;
    let s = failed_at(&r, Check::Tls);
    assert!(hint(s).contains("speaks plaintext Kafka"), "{s:#?}");
}

#[tokio::test]
async fn sasl_on_a_plaintext_broker() {
    let Some(b) = env("KAF_TEST_BROKERS") else {
        return;
    };
    let r = diagnose(&format!(
        "brokers: [{b}]\n  security-protocol: SASL_PLAINTEXT\n  SASL: {{mechanism: SCRAM-SHA-256, username: u, password: p}}"
    ))
    .await;
    let s = failed_at(&r, Check::SaslHandshake);
    assert!(hint(s).contains("does not use SASL"), "{s:#?}");
}

fn sasl(b: &str, mechanism: &str, password: &str) -> String {
    format!(
        "brokers: [{b}]\n  security-protocol: SASL_PLAINTEXT\n  SASL: {{mechanism: {mechanism}, username: kaf, password: '{password}'}}"
    )
}

#[tokio::test]
async fn sasl_mechanisms_authenticate() {
    let Some(b) = env("KAF_TEST_SASL_BROKERS") else {
        return;
    };
    for m in ["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"] {
        let r = all_ok(&sasl(&b, m, "kaf-secret")).await;
        let s = step(&r, Check::SaslAuthenticate);
        assert_eq!(s.summary, format!("authenticated as kaf ({m})"));
    }
}

#[tokio::test]
async fn sasl_wrong_password() {
    let Some(b) = env("KAF_TEST_SASL_BROKERS") else {
        return;
    };
    let r = diagnose(&sasl(&b, "SCRAM-SHA-256", "doctor-wrong")).await;
    let s = failed_at(&r, Check::SaslAuthenticate);
    assert!(s.summary.contains("invalid credentials"), "{s:#?}");
    assert!(hint(s).contains("SASL.password"), "{s:#?}");
}

#[tokio::test]
async fn sasl_listener_without_credentials() {
    let Some(b) = env("KAF_TEST_SASL_BROKERS") else {
        return;
    };
    let r = diagnose(&format!("brokers: [{b}]")).await;
    let s = failed_at(&r, Check::Metadata);
    assert!(hint(s).contains("requires SASL authentication"), "{s:#?}");
}
