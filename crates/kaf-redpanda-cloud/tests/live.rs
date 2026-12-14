//! Read-only calls against Redpanda Cloud with a service account. Skipped unless
//! KAF_TEST_REDPANDA_CLOUD_CLIENT_ID and KAF_TEST_REDPANDA_CLOUD_CLIENT_SECRET are set.

use kaf_redpanda_cloud::{CloudTokens, ControlPlane, Endpoints, Login, Secret, Settings};

#[tokio::test]
async fn live_login_org_check_and_discover() {
    let (Ok(client_id), Ok(secret)) = (
        std::env::var("KAF_TEST_REDPANDA_CLOUD_CLIENT_ID"),
        std::env::var("KAF_TEST_REDPANDA_CLOUD_CLIENT_SECRET"),
    ) else {
        eprintln!("skipped: KAF_TEST_REDPANDA_CLOUD_CLIENT_ID/_SECRET unset");
        return;
    };
    let mut settings = Settings {
        name: "live".into(),
        org_id: None,
        login: Login::ClientCredentials {
            client_id,
            client_secret: Secret::new(secret),
        },
        endpoints: Endpoints::from_env(),
    };
    let org = CloudTokens::new(settings.clone())
        .unwrap()
        .organization()
        .await
        .unwrap();
    assert!(!org.id.is_empty());

    settings.org_id = Some(org.id.clone());
    let cp = ControlPlane::new(CloudTokens::new(settings).unwrap());
    let d = cp.discover().await.unwrap();
    assert!(
        !d.clusters.is_empty(),
        "the live org needs at least one cluster, or nothing is decoded"
    );
    assert!(d.warnings.is_empty(), "{:?}", d.warnings);
    for c in &d.clusters {
        assert_eq!(c.path.len(), 2, "{c:?}");
        assert!(!c.id.is_empty() && !c.path[1].is_empty(), "{c:?}");
        if c.state == kaf_redpanda_cloud::State::Ready {
            assert!(!c.listeners.is_empty(), "{c:?}");
        }
    }
    eprintln!(
        "org {} ({}): {} clusters, warnings: {:?}",
        org.name,
        org.id,
        d.clusters.len(),
        d.warnings
    );
}
