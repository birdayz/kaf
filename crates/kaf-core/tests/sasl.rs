//! SASL against the compose profile `sasl` (`docker compose --profile sasl up -d`).
//!
//! Run with `KAF_TEST_SASL_BROKERS=localhost:9094`; skipped when unset. The
//! listener accepts user `kaf` / `kaf-secret` with PLAIN, SCRAM-SHA-256 and
//! SCRAM-SHA-512.

use kaf_core::client::{Client, Error};
use kaf_core::config::Config;
use kaf_core::profile::{Overrides, Profile};

fn brokers() -> Option<String> {
    let b = std::env::var("KAF_TEST_SASL_BROKERS").ok();
    if b.is_none() {
        eprintln!("KAF_TEST_SASL_BROKERS not set; skipping SASL integration test");
    }
    b
}

async fn connect(brokers: &str, mechanism: &str, password: &str) -> Result<Client, Error> {
    let yaml = format!(
        "current-cluster: auth-sasl\nclusters:\n- name: auth-sasl\n  brokers: [{brokers}]\n  security-protocol: SASL_PLAINTEXT\n  SASL: {{mechanism: {mechanism}, username: kaf, password: '{password}'}}\n"
    );
    let config = Config::parse(&yaml).expect("config");
    let spec = Profile::select(&config, &Overrides::default())
        .expect("profile")
        .connect_spec()
        .expect("spec");
    Client::connect(&spec).await
}

#[tokio::test]
async fn plain_and_scram_authenticate() {
    let Some(b) = brokers() else { return };
    for mechanism in ["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"] {
        let client = connect(&b, mechanism, "kaf-secret")
            .await
            .unwrap_or_else(|e| panic!("{mechanism}: {e}"));
        let cluster = client
            .describe_cluster()
            .await
            .unwrap_or_else(|e| panic!("{mechanism}: {e}"));
        assert!(!cluster.brokers.is_empty(), "{mechanism}");
    }
}

#[tokio::test]
async fn wrong_password_is_an_auth_error() {
    let Some(b) = brokers() else { return };
    for mechanism in ["PLAIN", "SCRAM-SHA-512"] {
        let err = match connect(&b, mechanism, "wrong").await {
            Ok(c) => c.describe_cluster().await.map(drop).expect_err(mechanism),
            Err(e) => e,
        };
        assert!(matches!(err, Error::Auth(_)), "{mechanism}: {err:?}");
    }
}

#[tokio::test]
async fn secret_reference_is_resolved() {
    let Some(b) = brokers() else { return };
    let client = connect(&b, "SCRAM-SHA-256", "cmd:printf kaf-secret")
        .await
        .expect("connect with cmd: secret");
    client.describe_cluster().await.expect("describe");
}
