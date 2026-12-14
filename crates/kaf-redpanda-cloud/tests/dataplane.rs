//! SCRAM users and ACLs through a cluster's Data Plane API, against a loopback server.

mod common;

use std::sync::atomic::AtomicI64;
use std::sync::{Arc, Mutex};

use common::*;
use kaf_redpanda_cloud::{
    Acl, DataPlane, Error, Operation, PatternType, ResourceType, ScramMechanism, Secret, User,
};
use serde_json::{Value, json};

const CREATE_USER: &str = "/redpanda.api.dataplane.v1.UserService/CreateUser";
const LIST_USERS: &str = "/redpanda.api.dataplane.v1.UserService/ListUsers";
const DELETE_USER: &str = "/redpanda.api.dataplane.v1.UserService/DeleteUser";
const CREATE_ACL: &str = "/redpanda.api.dataplane.v1.ACLService/CreateACL";
const DELETE_ACLS: &str = "/redpanda.api.dataplane.v1.ACLService/DeleteACLs";
const PASSWORD: &str = r#"gen"er\ated-p@ss/word+1"#;
const PASSWORD_IN_JSON: &str = r#"gen\"er\\ated-p@ss/word+1"#;

/// A Control Plane mock for the token and the org check, plus the Data Plane routes.
async fn data_plane(
    routes: Vec<(&'static str, Handler)>,
) -> (DataPlane, Calls, Vec<kaf_testkit::registry::Mock>) {
    let now = Arc::new(AtomicI64::new(1_000));
    let (cp, _) = server(vec![
        (TOKEN_PATH, minting(now.clone())),
        (ORG_PATH, org(ORG, "Acme")),
    ])
    .await;
    let (dp, calls) = server(routes).await;
    let tokens = cloud_tokens(settings(&cp.url, Some(ORG), client_credentials()), &now);
    (DataPlane::new(dp.url.clone(), tokens), calls, vec![cp, dp])
}

fn body(calls: &Calls, path: &str, i: usize) -> Value {
    serde_json::from_str(&calls.to(path)[i].1).unwrap()
}

fn acl() -> Acl {
    Acl {
        resource_type: ResourceType::Topic,
        resource_name: "orders".into(),
        pattern: PatternType::Literal,
        operation: Operation::Read,
        user: "kaf-alice".into(),
    }
}

#[tokio::test]
async fn creates_a_scram_user_with_the_cloud_token() {
    let (dp, calls, _m) = data_plane(vec![(
        CREATE_USER,
        h(|_| ok(json!({"user":{"name":"kaf-alice","mechanism":"SASL_MECHANISM_SCRAM_SHA_512"}}))),
    )])
    .await;
    let u = dp
        .create_user("kaf-alice", &Secret::new(PASSWORD), ScramMechanism::Sha512)
        .await
        .unwrap();
    assert_eq!(
        u,
        User {
            name: "kaf-alice".into(),
            mechanism: Some(ScramMechanism::Sha512)
        }
    );
    assert_eq!(
        body(&calls, CREATE_USER, 0),
        json!({"user":{"name":"kaf-alice","password":PASSWORD,"mechanism":"SASL_MECHANISM_SCRAM_SHA_512"}})
    );
    let bearer = calls.to(CREATE_USER)[0].0.clone().unwrap();
    assert_eq!(sub(&bearer), "tok-1");
    assert_eq!(
        calls.header(CREATE_USER, "connect-protocol-version"),
        [Some("1".to_string())]
    );
}

#[tokio::test]
async fn an_existing_user_is_never_reset() {
    let (dp, calls, _m) = data_plane(vec![(
        CREATE_USER,
        h(|r| {
            (
                409,
                json!({"code":"already_exists","message":format!("user exists: {}", r.body)})
                    .to_string(),
            )
        }),
    )])
    .await;
    let err = dp
        .create_user("kaf-alice", &Secret::new(PASSWORD), ScramMechanism::Sha256)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::UserExists { .. }), "{err:?}");
    let msg = err.to_string();
    assert!(
        msg.contains("kaf-alice") && msg.contains("never resets"),
        "{msg}"
    );
    assert!(!msg.contains("p@ss"), "{msg}");
    assert_eq!(calls.to(CREATE_USER).len(), 1, "no retry, no update");
}

#[tokio::test]
async fn data_plane_errors_name_the_fix_and_never_the_password() {
    let reply = Arc::new(Mutex::new((0u16, String::new())));
    let r2 = reply.clone();
    let (dp, _, _m) = data_plane(vec![(
        CREATE_USER,
        h(move |r| {
            let (s, msg) = r2.lock().unwrap().clone();
            let msg = msg.replace("BODY", &r.body);
            (
                s,
                json!({"code":"invalid_argument","message":msg}).to_string(),
            )
        }),
    )])
    .await;
    let password = Secret::new(PASSWORD);
    let raw = format!("rejected password {PASSWORD}");
    for (status, msg) in [
        (403, "rejected BODY"),
        (400, "rejected BODY"),
        (400, raw.as_str()),
    ] {
        *reply.lock().unwrap() = (status, msg.to_string());
        let err = dp
            .create_user("kaf-alice", &password, ScramMechanism::Sha256)
            .await
            .unwrap_err();
        let shown = err.to_string();
        if status == 403 {
            assert!(matches!(err, Error::PermissionDenied { .. }), "{err:?}");
            assert!(shown.contains("manage users and ACLs"), "{shown}");
        } else {
            assert!(matches!(err, Error::Api { status: 400, .. }), "{err:?}");
            assert!(shown.contains("invalid_argument"), "{shown}");
        }
        assert!(shown.contains("rejected"), "{shown}");
        assert!(!shown.contains(PASSWORD), "{shown}");
        assert!(!shown.contains(PASSWORD_IN_JSON), "{shown}");
        assert!(!shown.contains("p@ss"), "{shown}");
    }
}

#[tokio::test]
async fn only_already_exists_means_the_user_exists() {
    let reply = Arc::new(Mutex::new((0u16, String::new())));
    let r2 = reply.clone();
    let (dp, _, _m) = data_plane(vec![(CREATE_USER, h(move |_| r2.lock().unwrap().clone()))]).await;
    let password = Secret::new(PASSWORD);
    let create = || dp.create_user("kaf-alice", &password, ScramMechanism::Sha256);
    for (status, body, exists) in [
        (409, json!({}), true),
        (400, json!({"code":"ALREADY_EXISTS","message":"dup"}), true),
        (
            409,
            json!({"code":"aborted","message":"conflict, retry"}),
            false,
        ),
    ] {
        *reply.lock().unwrap() = (status, body.to_string());
        let err = create().await.unwrap_err();
        assert_eq!(
            matches!(err, Error::UserExists { .. }),
            exists,
            "{status} {body}: {err:?}"
        );
        if !exists {
            assert!(err.to_string().contains("conflict, retry"), "{err}");
        }
    }
    *reply.lock().unwrap() = (200, "{}".into());
    assert_eq!(
        create().await.unwrap(),
        User {
            name: "kaf-alice".into(),
            mechanism: Some(ScramMechanism::Sha256)
        }
    );
}

#[tokio::test]
async fn a_repeated_user_page_token_stops_the_listing() {
    let (dp, calls, _m) = data_plane(vec![(
        LIST_USERS,
        h(|_| ok(json!({"users":[{"name":"a"}],"next_page_token":"same"}))),
    )])
    .await;
    let err = dp.list_users().await.unwrap_err();
    assert!(matches!(err, Error::PageLoop { .. }), "{err:?}");
    assert_eq!(calls.to(LIST_USERS).len(), 2);
}

#[tokio::test]
async fn an_unreachable_data_plane_suggests_an_existing_user() {
    let now = Arc::new(AtomicI64::new(1_000));
    let (cp, _) = server(vec![
        (TOKEN_PATH, minting(now.clone())),
        (ORG_PATH, org(ORG, "Acme")),
    ])
    .await;
    let tokens = cloud_tokens(settings(&cp.url, Some(ORG), client_credentials()), &now);
    let dp = DataPlane::new("http://127.0.0.1:1", tokens);
    let err = dp
        .create_user("kaf-alice", &Secret::new(PASSWORD), ScramMechanism::Sha256)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::DataPlaneUnreachable { .. }), "{err:?}");
    let msg = err.to_string();
    assert!(msg.contains("http://127.0.0.1:1"), "{msg}");
    assert!(
        msg.contains("--user/--password") && msg.contains("via"),
        "{msg}"
    );
    assert!(
        msg.to_lowercase().contains("refused"),
        "the cause is kept: {msg}"
    );
}

#[tokio::test]
async fn users_are_found_by_name_and_listed_across_pages() {
    let (dp, calls, _m) = data_plane(vec![(
        LIST_USERS,
        h(|r| {
            let b: Value = serde_json::from_str(&r.body).unwrap();
            match (b["filter"]["name"].as_str(), b["pageToken"].as_str()) {
                (Some("kaf-alice"), _) => ok(json!({"users":[{"name":"kaf-alice","mechanism":"SASL_MECHANISM_SCRAM_SHA_256"}]})),
                (Some(_), _) => ok(json!({})),
                (None, None) => ok(json!({"users":[{"name":"a"}],"nextPageToken":"p2"})),
                (None, Some("p2")) => ok(json!({"users":[{"name":"b"}]})),
                other => panic!("{other:?}"),
            }
        }),
    )])
    .await;
    let u = dp.user("kaf-alice").await.unwrap().unwrap();
    assert_eq!(u.mechanism, Some(ScramMechanism::Sha256));
    assert_eq!(
        body(&calls, LIST_USERS, 0),
        json!({"filter":{"name":"kaf-alice"},"pageSize":100})
    );
    assert_eq!(dp.user("nobody").await.unwrap(), None);
    let names: Vec<String> = dp
        .list_users()
        .await
        .unwrap()
        .into_iter()
        .map(|u| u.name)
        .collect();
    assert_eq!(names, ["a", "b"]);
    assert_eq!(
        body(&calls, LIST_USERS, 3),
        json!({"pageSize":100,"pageToken":"p2"})
    );
}

#[tokio::test]
async fn users_are_deleted_by_name() {
    let (dp, calls, _m) = data_plane(vec![(
        DELETE_USER,
        h(|r| {
            let b: Value = serde_json::from_str(&r.body).unwrap();
            match b["name"].as_str() {
                Some("kaf-alice") => ok(json!({})),
                _ => (
                    404,
                    json!({"code":"not_found","message":"user not found"}).to_string(),
                ),
            }
        }),
    )])
    .await;
    dp.delete_user("kaf-alice").await.unwrap();
    assert_eq!(body(&calls, DELETE_USER, 0), json!({"name":"kaf-alice"}));
    let err = dp.delete_user("gone").await.unwrap_err();
    assert!(matches!(err, Error::NotFound { .. }), "{err:?}");
    assert!(err.to_string().starts_with("user gone not found"), "{err}");
}

#[tokio::test]
async fn acls_are_created_and_deleted_exactly() {
    let matched = Arc::new(Mutex::new(
        json!({"matchingAcls":[{"principal":"User:kaf-alice"}]}),
    ));
    let m2 = matched.clone();
    let (dp, calls, _m) = data_plane(vec![
        (CREATE_ACL, h(|_| ok(json!({})))),
        (DELETE_ACLS, h(move |_| ok(m2.lock().unwrap().clone()))),
    ])
    .await;
    let want = json!({
        "resourceType": "RESOURCE_TYPE_TOPIC",
        "resourceName": "orders",
        "resourcePatternType": "RESOURCE_PATTERN_TYPE_LITERAL",
        "principal": "User:kaf-alice",
        "host": "*",
        "operation": "OPERATION_READ",
        "permissionType": "PERMISSION_TYPE_ALLOW",
    });
    dp.create_acl(&acl()).await.unwrap();
    assert_eq!(body(&calls, CREATE_ACL, 0), want);

    assert_eq!(dp.delete_acl(&acl()).await.unwrap(), 1);
    assert_eq!(body(&calls, DELETE_ACLS, 0), json!({"filter": want}));

    *matched.lock().unwrap() = json!({});
    assert_eq!(dp.delete_acl(&acl()).await.unwrap(), 0);

    *matched.lock().unwrap() =
        json!({"matching_acls":[{"error":{"code":7,"message":"not authorized"}}]});
    let err = dp.delete_acl(&acl()).await.unwrap_err();
    assert!(matches!(err, Error::AclDeleteFailed { .. }), "{err:?}");
    assert!(
        err.to_string()
            .contains("Read Literal topic=orders for User:kaf-alice"),
        "{err}"
    );
    assert!(err.to_string().contains("not authorized"), "{err}");

    *matched.lock().unwrap() = json!({"matchingAcls":[{"error":{"code":7}}]});
    let err = dp.delete_acl(&acl()).await.unwrap_err();
    assert!(matches!(err, Error::AclDeleteFailed { .. }), "{err:?}");
    assert!(err.to_string().contains("code 7"), "{err}");
}
