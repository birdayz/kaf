//! ACL administration against a real broker. Skipped unless
//! `KAF_TEST_BROKERS` is set (e.g. `localhost:9092`).

use std::time::Duration;

use kaf_client::{
    AclBinding, AclFilter, AclOperation, AclPatternType, AclPermissionType, AclResourceType,
    Client, ConnectSpec, SecurityProtocol,
};

async fn client() -> Option<(Client, kaf_testkit::Cleanup)> {
    let Ok(brokers) = std::env::var("KAF_TEST_BROKERS") else {
        eprintln!("KAF_TEST_BROKERS not set; skipping");
        return None;
    };
    let spec = ConnectSpec {
        bootstrap: brokers.split(',').map(str::to_string).collect(),
        client_id: "kaf-test".into(),
        security_protocol: SecurityProtocol::Plaintext,
        tls: None,
        sasl: None,
        timeout: Duration::from_secs(30),
        proxy: None,
    };
    let guard = kaf_testkit::Cleanup::new(&brokers);
    Some((Client::connect(&spec).await.expect("connect"), guard))
}

#[tokio::test]
async fn acl_create_describe_delete_round_trip() {
    let Some((client, guard)) = client().await else {
        return;
    };
    // The topic itself need not exist for a literal ACL; registering its
    // name with the guard also sweeps a topic if a future change creates one.
    let topic = guard.topic(kaf_testkit::unique("acls-it-topic"));
    let principal = format!("User:{}", kaf_testkit::unique("acls-it-user"));
    let binding = AclBinding {
        resource_type: AclResourceType::Topic,
        resource_name: topic.clone(),
        pattern_type: AclPatternType::Literal,
        principal: principal.clone(),
        host: "*".into(),
        operation: AclOperation::Read,
        permission_type: AclPermissionType::Allow,
    };
    let filter = AclFilter::for_resource(AclResourceType::Topic, topic.clone());

    let created = client
        .create_acls(std::slice::from_ref(&binding))
        .await
        .unwrap();
    assert_eq!(created.len(), 1);
    assert_eq!(created[0].error, None);
    // Creating the same binding again is not an error (apply relies on it).
    let again = client
        .create_acls(std::slice::from_ref(&binding))
        .await
        .unwrap();
    assert_eq!(again[0].error, None);

    let listed = client.describe_acls(&filter).await.unwrap();
    assert!(
        listed.contains(&binding),
        "binding missing from describe: {listed:?}"
    );

    let deleted = client
        .delete_acls(std::slice::from_ref(&binding))
        .await
        .unwrap();
    assert_eq!(deleted[0].error, None);
    assert_eq!(deleted[0].deleted, vec![binding.clone()]);

    let listed = client.describe_acls(&filter).await.unwrap();
    assert!(
        !listed.contains(&binding),
        "binding still listed after delete: {listed:?}"
    );
}
