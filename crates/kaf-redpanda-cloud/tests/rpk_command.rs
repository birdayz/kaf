//! `login: rpk` through `rpk cloud auth token` (a fake rpk), with rpk.yaml as
//! the fallback when rpk's current login is another org or has expired.
mod common;

use std::sync::Arc;
use std::sync::atomic::AtomicI64;

use common::*;
use kaf_redpanda_cloud::{Error, Login};

const NOW: i64 = 10_000;

fn login(command: std::path::PathBuf, rpk_yaml: std::path::PathBuf) -> Login {
    Login::Rpk {
        path: Some(rpk_yaml),
        kind: None,
        command: Some(command),
    }
}

fn yaml_for(dir: &std::path::Path, org: &str, token: &str) -> std::path::PathBuf {
    let p = dir.join(format!("{org}.yaml"));
    std::fs::write(
        &p,
        format!("cloud_auth:\n  - name: {org}-sso\n    organization: Org {org}\n    org_id: {org}\n    kind: sso\n    auth_token: {token}\n"),
    )
    .unwrap();
    p
}

fn never_shown(err: &Error, secrets: &[&str]) {
    let shown = format!("{err} {err:?}");
    for s in secrets {
        assert!(!shown.contains(s), "{shown}");
    }
    assert!(!shown.contains("eyJ"), "{shown}");
}

#[tokio::test]
async fn rpks_current_token_is_used_when_it_is_for_the_org() {
    let now = Arc::new(AtomicI64::new(NOW));
    let dir = tempfile::tempdir().unwrap();
    let (m, calls) = server(vec![(ORG_PATH, org_by_sub())]).await;
    let t = token(ORG, 20_000);
    let tokens = cloud_tokens(
        settings(
            &m.url,
            Some(ORG),
            login(rpk_printing(dir.path(), &t), dir.path().join("none.yaml")),
        ),
        &now,
    );
    assert_eq!(tokens.token().await.unwrap().expose(), t);
    assert_eq!(tokens.token().await.unwrap().expose(), t);
    assert_eq!(calls.to(ORG_PATH).len(), 1, "one org check per token");
    assert!(!format!("{tokens:?}").contains(&t));
}

#[tokio::test]
async fn another_org_falls_back_to_rpk_yaml_or_says_how_to_switch() {
    let now = Arc::new(AtomicI64::new(NOW));
    let dir = tempfile::tempdir().unwrap();
    let (m, calls) = server(vec![(ORG_PATH, org_by_sub())]).await;
    let other = token("org-beta", 20_000);
    let mine = token(ORG, 20_000);
    let rpk = rpk_printing(dir.path(), &other);

    let yaml = yaml_for(dir.path(), ORG, &mine);
    let tokens = cloud_tokens(settings(&m.url, Some(ORG), login(rpk.clone(), yaml)), &now);
    assert_eq!(
        tokens.token().await.unwrap().expose(),
        mine,
        "several orgs at once"
    );
    assert_eq!(
        calls.to(ORG_PATH).len(),
        2,
        "rpk's token, then the org's own"
    );

    let none = dir.path().join("none.yaml");
    let err = cloud_tokens(settings(&m.url, Some(ORG), login(rpk, none)), &now)
        .token()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::WrongOrg { .. }), "{err:?}");
    let msg = err.to_string();
    assert!(msg.contains("Org org-beta (org-beta)"), "{msg}");
    assert!(
        msg.contains("rpk cloud auth use org-acme") && msg.contains("rpk cloud login"),
        "{msg}"
    );
    never_shown(&err, &[&other, &mine]);
}

#[tokio::test]
async fn an_expired_login_says_rpk_cloud_login() {
    let now = Arc::new(AtomicI64::new(NOW));
    let dir = tempfile::tempdir().unwrap();
    let (m, calls) = server(vec![(ORG_PATH, org_by_sub())]).await;
    let expired = token(ORG, NOW - 5);
    let rpk = rpk_printing(dir.path(), &expired);
    let yaml = yaml_for(dir.path(), ORG, &expired);
    let err = cloud_tokens(settings(&m.url, Some(ORG), login(rpk, yaml)), &now)
        .token()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::LoginExpired { .. }), "{err:?}");
    let msg = err.to_string();
    assert!(
        msg.contains("rpk cloud login") && msg.contains("rpk cloud auth use org-acme"),
        "{msg}"
    );
    assert!(
        calls.to(ORG_PATH).is_empty(),
        "an expired token is never sent"
    );
    never_shown(&err, &[&expired]);
}

#[tokio::test]
async fn a_missing_or_failing_rpk_is_reported_without_tokens() {
    let now = Arc::new(AtomicI64::new(NOW));
    let dir = tempfile::tempdir().unwrap();
    let (m, _) = server(vec![(ORG_PATH, org_by_sub())]).await;
    let yaml = yaml_for(dir.path(), ORG, &token(ORG, 20_000));

    // Without rpk on PATH (a desktop app from a launcher), rpk.yaml's saved
    // login for the org is used.
    let gone = dir.path().join("no-such-rpk");
    let saved = token(ORG, 20_000);
    let yaml_ok = dir.path().join("saved.yaml");
    std::fs::copy(yaml_for(dir.path(), ORG, &saved), &yaml_ok).unwrap();
    let t = cloud_tokens(
        settings(&m.url, Some(ORG), login(gone.clone(), yaml_ok)),
        &now,
    )
    .token()
    .await
    .unwrap();
    assert_eq!(t.expose(), saved);
    let stale = dir.path().join("stale.yaml");
    std::fs::copy(yaml_for(dir.path(), ORG, &token(ORG, NOW - 5)), &stale).unwrap();
    for yaml in [stale, dir.path().join("none.yaml")] {
        let err = cloud_tokens(settings(&m.url, Some(ORG), login(gone.clone(), yaml)), &now)
            .token()
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                Error::RpkNotFound {
                    fallback: Some(_),
                    ..
                }
            ),
            "{err:?}"
        );
        let msg = err.to_string();
        assert!(
            msg.contains("KAF_RPK") && msg.contains("rpk cloud login"),
            "{msg}"
        );
        never_shown(&err, &[&saved]);
    }

    let leaked = token(ORG, 20_000);
    let failing = fake_rpk(
        dir.path(),
        "rpk-failing",
        FakeRpk::Fails(&format!("not logged in; stale token {leaked}")),
    );
    let err = cloud_tokens(
        settings(&m.url, Some(ORG), login(failing, yaml.clone())),
        &now,
    )
    .token()
    .await
    .unwrap_err();
    assert!(matches!(err, Error::RpkFailed { .. }), "{err:?}");
    let msg = err.to_string();
    assert!(
        msg.contains("not logged in; stale token") && msg.contains("rpk cloud login"),
        "{msg}"
    );
    never_shown(&err, &[&leaked]);

    let garbage = fake_rpk(
        dir.path(),
        "rpk-garbage",
        FakeRpk::Prints("not-a-jwt-secret"),
    );
    let err = cloud_tokens(settings(&m.url, Some(ORG), login(garbage, yaml)), &now)
        .token()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::InvalidToken { .. }), "{err:?}");
    never_shown(&err, &["not-a-jwt-secret"]);
}
