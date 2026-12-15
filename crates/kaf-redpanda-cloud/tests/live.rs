//! Read-only calls against Redpanda Cloud with your rpk login (`rpk cloud login`).
//! Skipped unless KAF_TEST_REDPANDA_CLOUD_RPK=1; rpk.yaml is only read.
//! KAF_TEST_REDPANDA_CLOUD_ORG picks the org (ID or name) [default: rpk's current
//! login]. KAF_REDPANDA_API_URL and _AUDIENCE select a non-production Cloud.

use kaf_redpanda_cloud::{CloudTokens, ControlPlane, Endpoints, Login, RpkConfig, Settings};

/// The org of the live test: `KAF_TEST_REDPANDA_CLOUD_ORG` (ID or name), else
/// rpk's current login, else the only org rpk is logged in to.
fn live_org(rpk: &RpkConfig) -> String {
    let logins = rpk.logins();
    if let Ok(want) = std::env::var("KAF_TEST_REDPANDA_CLOUD_ORG")
        && !want.is_empty()
    {
        return logins
            .iter()
            .find(|l| l.org_id == want || l.organization.eq_ignore_ascii_case(&want))
            .map(|l| l.org_id.clone())
            .unwrap_or_else(|| {
                panic!("rpk has no login for KAF_TEST_REDPANDA_CLOUD_ORG={want:?}")
            });
    }
    if let Some(id) = rpk.current_org_id() {
        return id.to_string();
    }
    let mut ids: Vec<&str> = logins.iter().map(|l| l.org_id.as_str()).collect();
    ids.dedup();
    match ids.as_slice() {
        [one] => one.to_string(),
        _ => panic!("rpk is logged in to several orgs; set KAF_TEST_REDPANDA_CLOUD_ORG"),
    }
}

/// A Control Plane client with your rpk login; `None` (skipped) unless
/// `KAF_TEST_REDPANDA_CLOUD_RPK=1`.
async fn live() -> Option<ControlPlane> {
    if std::env::var("KAF_TEST_REDPANDA_CLOUD_RPK").as_deref() != Ok("1") {
        eprintln!("skipped: set KAF_TEST_REDPANDA_CLOUD_RPK=1 (uses your rpk login)");
        return None;
    }
    let path = RpkConfig::default_path().expect("no config dir for rpk.yaml");
    let rpk = RpkConfig::load(&path).unwrap();
    let org_id = live_org(&rpk);
    let settings = Settings {
        name: "live".into(),
        org_id: Some(org_id),
        login: Login::Rpk {
            path: Some(path),
            kind: None,
            command: None,
        },
        endpoints: Endpoints::from_env(),
    };
    Some(ControlPlane::new(CloudTokens::new(settings).unwrap()))
}

#[tokio::test]
async fn live_login_org_check_and_discover() {
    let Some(cp) = live().await else { return };
    let org = cp.current_organization().await.unwrap();
    assert!(!org.id.is_empty());
    eprintln!("org {} ({})", org.name, org.id);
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
