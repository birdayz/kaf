//! Calls against Redpanda Cloud with a service account. Skipped unless
//! KAF_TEST_REDPANDA_CLOUD_CLIENT_ID and KAF_TEST_REDPANDA_CLOUD_CLIENT_SECRET are set.
//! The Data Plane round trip also needs KAF_TEST_REDPANDA_CLOUD_CLUSTER_ID, a dedicated
//! or BYOC cluster of that org; it removes the user and ACL it creates.

use kaf_redpanda_cloud::{
    Acl, CloudTokens, ControlPlane, DataPlane, Endpoints, Error, Login, Operation, PatternType,
    ResourceType, ScramMechanism, Secret, Settings,
};

/// Deletes the test's ACL and user when the test ends, also when it panics. It
/// builds its own client: the test's pooled connections belong to the test runtime,
/// which is blocked while this runs.
struct Cleanup {
    settings: Settings,
    url: String,
    user: String,
    acl: Acl,
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        let (settings, url) = (self.settings.clone(), self.url.clone());
        let (user, acl) = (self.user.clone(), self.acl.clone());
        let done = std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let dp = DataPlane::new(url, CloudTokens::new(settings).unwrap());
                if let Err(e) = dp.delete_acl(&acl).await {
                    eprintln!("cleanup: {e}");
                }
                match dp.delete_user(&user).await {
                    Ok(()) | Err(Error::NotFound { .. }) => {}
                    Err(e) => eprintln!("cleanup: {e}"),
                }
            })
        });
        let _ = done.join();
    }
}

async fn live() -> Option<ControlPlane> {
    let (Ok(client_id), Ok(secret)) = (
        std::env::var("KAF_TEST_REDPANDA_CLOUD_CLIENT_ID"),
        std::env::var("KAF_TEST_REDPANDA_CLOUD_CLIENT_SECRET"),
    ) else {
        eprintln!("skipped: KAF_TEST_REDPANDA_CLOUD_CLIENT_ID/_SECRET unset");
        return None;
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
    eprintln!("org {} ({})", org.name, org.id);
    settings.org_id = Some(org.id);
    Some(ControlPlane::new(CloudTokens::new(settings).unwrap()))
}

#[tokio::test]
async fn live_login_org_check_and_discover() {
    let Some(cp) = live().await else { return };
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
    eprintln!("{} clusters", d.clusters.len());
}

#[tokio::test]
async fn live_data_plane_user_and_acl_round_trip() {
    let Ok(cluster_id) = std::env::var("KAF_TEST_REDPANDA_CLOUD_CLUSTER_ID") else {
        eprintln!("skipped: KAF_TEST_REDPANDA_CLOUD_CLUSTER_ID unset");
        return;
    };
    let Some(cp) = live().await else { return };
    let cluster = cp.get_cluster(&cluster_id).await.unwrap();
    let url = cluster.dataplane_api.map(|d| d.url).unwrap_or_default();
    assert!(
        !url.is_empty(),
        "cluster {cluster_id} has no dataplane_api.url"
    );
    let dp = DataPlane::new(url.clone(), cp.tokens().clone());

    let user = kaf_testkit::unique("kaf-cloud-it");
    let password = Secret::new(format!("Kaf-{}-pw", kaf_testkit::now_nanos()));
    let acl = Acl {
        resource_type: ResourceType::Topic,
        resource_name: user.clone(),
        pattern: PatternType::Literal,
        operation: Operation::Describe,
        user: user.clone(),
    };

    let cleanup = Cleanup {
        settings: cp.tokens().settings().clone(),
        url,
        user: user.clone(),
        acl: acl.clone(),
    };

    dp.create_user(&user, &password, ScramMechanism::Sha256)
        .await
        .unwrap();
    assert_eq!(
        dp.user(&user).await.unwrap().map(|u| u.name),
        Some(user.clone())
    );
    dp.create_acl(&acl).await.unwrap();
    let again = dp
        .create_user(&user, &password, ScramMechanism::Sha256)
        .await;
    assert!(matches!(again, Err(Error::UserExists { .. })), "{again:?}");
    assert_eq!(dp.delete_acl(&acl).await.unwrap(), 1);
    dp.delete_user(&user).await.unwrap();
    drop(cleanup);
    assert_eq!(dp.user(&user).await.unwrap(), None);
}
