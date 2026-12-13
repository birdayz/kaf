//! Raw subjects must be checked before registry access, including dependency I/O.
use std::sync::Arc;

use kaf_codec::registry::{NewSchema, Reference};
use kaf_codec::{
    Encoder, EncoderOptions, RegistryClient, RegistryConfig, RegistryError, SchemaType, Subject,
};
use kaf_testkit::registry::{route, serve};

#[tokio::test]
async fn controls_in_raw_subjects_and_references_never_reach_a_registry_path() {
    let server = serve(vec![]).await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let owner = Subject::new("orders");
    for control in ['\t', '\n', '\r'] {
        for raw in [
            format!("ord{control}ers"),
            format!(":.::{control}.prod:orders"),
        ] {
            let target = Subject::parse(&raw, None);
            assert!(matches!(
                reg.delete_subject(&target, true).await,
                Err(RegistryError::Config(_))
            ));
            assert!(matches!(
                reg.set_mode(Some(&target), "READONLY", false).await,
                Err(RegistryError::Config(_))
            ));
            let mut file = NewSchema::new(SchemaType::Avro, r#""Dep""#);
            file.references.push(Reference {
                name: "Dep".into(),
                subject: raw,
                version: 1,
            });
            assert!(matches!(
                reg.resolve_references(&file.references, ".").await,
                Err(RegistryError::Config(_))
            ));
            assert!(matches!(
                reg.register(&owner, &file, false).await,
                Err(RegistryError::Config(_))
            ));
        }
    }
    assert!(server.recorded.requests.lock().unwrap().is_empty());
}

#[tokio::test]
async fn file_encoder_checks_the_owner_before_fetching_a_valid_reference() {
    let path = "/subjects/:.src:dep/versions/1";
    let server = serve(vec![route(
        "GET",
        path,
        403,
        r#"{"error_code":40301,"message":"Access denied"}"#,
    )])
    .await;
    let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
    let enc = Encoder::new(Arc::new(reg), EncoderOptions::default());
    let mut file = NewSchema::new(SchemaType::Avro, r#""Dep""#);
    file.references.push(Reference {
        name: "Dep".into(),
        subject: "dep".into(),
        version: 1,
    });
    for raw in [
        ":.src::.other:orders",
        ":.::.other:orders",
        ":.src:ord\ters",
        ":.::\t.prod:orders",
    ] {
        for register in [false, true] {
            let owner = Subject::parse(raw, None);
            let err = enc
                .from_file("t", &file, Some(owner), register, false, None)
                .await
                .unwrap_err();
            assert!(
                matches!(err.registry(), Some(RegistryError::Config(reason))
                if reason.contains("ambiguous subject")),
                "{raw:?}: {err}"
            );
        }
    }
    assert!(server.recorded.requests.lock().unwrap().is_empty());

    // With a valid owner the same reference does reach the context-local
    // endpoint. Its failure must not mask an invalid owner above.
    let owner = Subject::parse_checked(":.src:orders", None).unwrap();
    let err = enc
        .from_file("t", &file, Some(owner), true, false, None)
        .await
        .unwrap_err();
    assert_eq!(err.registry().unwrap().status(), Some(403));
    let requests = server.recorded.requests.lock().unwrap();
    assert_eq!(requests.len(), 1);
    assert!(requests[0].starts_with(&format!("GET {path} ")));
}
