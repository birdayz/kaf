//! Against a real Kubernetes cluster running the reference deployment in
//! `tests/k3d/kafka.yaml` (see `tests/k3d/setup.sh`):
//!
//! ```sh
//! KAF_TEST_K8S_CONTEXT=k3d-kaf-test KAF_TEST_K8S_NAMESPACE=k8s-kafka cargo test -p kaf-k8s --test live
//! ```
//!
//! Skipped when the variables are unset. Update the count in `scripts/ci/k8s.sh` when adding tests.

use std::collections::BTreeMap;

use k8s_openapi::ByteString;
use k8s_openapi::api::core::v1::Secret;
use kaf_k8s::access::{self, Permission};
use kaf_k8s::{KubeContext, PortForwardDialer, Scope, SecretKeyRef, Source, secret};
use kaf_tunnel::{DialErrorKind, Dialer};
use kube::Api;
use kube::api::{DeleteParams, ObjectMeta, PostParams};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn ctx() -> Option<KubeContext> {
    let (Ok(c), Ok(ns)) = (
        std::env::var("KAF_TEST_K8S_CONTEXT"),
        std::env::var("KAF_TEST_K8S_NAMESPACE"),
    ) else {
        eprintln!("skipped: set KAF_TEST_K8S_CONTEXT and KAF_TEST_K8S_NAMESPACE");
        return None;
    };
    Some(KubeContext::connect(Some(&c), Some(&ns)).await.unwrap())
}

#[tokio::test]
async fn discovers_the_strimzi_shaped_cluster() {
    let Some(ctx) = ctx().await else { return };
    let ns = ctx.namespace().to_string();
    let d = kaf_k8s::discover(&ctx, &Scope::Namespace(ns.clone()))
        .await
        .unwrap();
    assert!(d.warnings.is_empty(), "{:?}", d.warnings);
    let names: Vec<_> = d.clusters.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        names,
        ["my-cluster"],
        "the bootstrap and headless Services belong to the Strimzi cluster; the registry is no Kafka"
    );
    let c = &d.clusters[0];
    assert_eq!(c.source, Source::Strimzi);
    let tls = c.listeners.iter().find(|l| l.name == "tls").unwrap();
    assert_eq!(tls.bootstrap, format!("kafka-bootstrap.{ns}.svc:19095"));
    assert_eq!(tls.auth, kaf_k8s::Auth::Tls);
    assert_eq!(
        tls.ca,
        Some(SecretKeyRef::new(
            &ns,
            "my-cluster-cluster-ca-cert",
            "ca.crt"
        ))
    );
    assert_eq!(
        c.users[0].certificate,
        Some(SecretKeyRef::new(&ns, "kaf-client", "user.crt"))
    );

    let all = kaf_k8s::discover(&ctx, &Scope::All).await.unwrap();
    assert!(all.clusters.iter().any(|c| c.namespace == ns));
}

#[tokio::test]
async fn maps_addresses_to_pods_and_forwards() {
    let Some(ctx) = ctx().await else { return };
    let ns = ctx.namespace().to_string();
    let d = PortForwardDialer::new(ctx);

    let t = d
        .resolve(&format!("kafka-1.kafka.{ns}.svc.cluster.local"), 9092)
        .await
        .unwrap();
    assert_eq!((t.pod.as_str(), t.port), ("kafka-1", 9092));
    // Service port 19092 -> named targetPort "kafka" (9092) on a ready pod.
    let t = d
        .resolve(&format!("kafka-bootstrap.{ns}.svc"), 19092)
        .await
        .unwrap();
    assert!(t.pod.starts_with("kafka-"), "{t:?}");
    assert_eq!(t.port, 9092);
    // Short names resolve in the context namespace.
    assert_eq!(
        d.resolve("kafka-bootstrap", 19092).await.unwrap().port,
        9092
    );

    let err = d
        .resolve(&format!("kafka-7.kafka.{ns}.svc"), 9092)
        .await
        .unwrap_err();
    assert_eq!(err.kind, DialErrorKind::HostUnreachable);
    assert!(
        err.message.contains("no pod with hostname kafka-7"),
        "{}",
        err.message
    );
    let err = d
        .resolve(&format!("kafka-bootstrap.{ns}.svc"), 1234)
        .await
        .unwrap_err();
    assert!(err.message.contains("has no port 1234"), "{}", err.message);

    // A Kafka ApiVersions request through the port-forward gets an answer.
    let mut s = d
        .dial(&format!("kafka-0.kafka.{ns}.svc"), 9092)
        .await
        .unwrap();
    // size, api_key=18, api_version=0, correlation_id=7, client_id=""
    let req = [0u8, 0, 0, 10, 0, 18, 0, 0, 0, 0, 0, 7, 0, 0];
    s.write_all(&req).await.unwrap();
    let mut head = [0u8; 8];
    s.read_exact(&mut head).await.unwrap();
    assert_eq!(&head[4..8], &[0, 0, 0, 7], "correlation id echoed");
}

#[tokio::test]
async fn reads_secret_references_and_checks_rbac() {
    let Some(ctx) = ctx().await else { return };
    let ns = ctx.namespace().to_string();
    let name = "k8s-secret-ref-test";
    let api: Api<Secret> = Api::namespaced(ctx.client().clone(), &ns);
    let _ = api.delete(name, &DeleteParams::default()).await;
    api.create(
        &PostParams::default(),
        &Secret {
            metadata: ObjectMeta {
                name: Some(name.into()),
                ..Default::default()
            },
            data: Some(BTreeMap::from([(
                "password".into(),
                ByteString(b"s3cret\n".to_vec()),
            )])),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let r = SecretKeyRef::new(&ns, name, "password");
    assert_eq!(secret::read_string(&ctx, &r).await.unwrap(), "s3cret");
    let context = ctx.context().map(str::to_string);
    let blocking =
        tokio::task::spawn_blocking(move || secret::read_blocking(context.as_deref(), &r))
            .await
            .unwrap()
            .unwrap();
    assert_eq!(blocking, b"s3cret\n");
    let err = secret::read(&ctx, &SecretKeyRef::new(&ns, name, "nope"))
        .await
        .unwrap_err();
    assert!(err.to_string().contains("keys: password"), "{err}");
    let err = secret::read(&ctx, &SecretKeyRef::new(&ns, "k8s-missing", "x"))
        .await
        .unwrap_err();
    assert!(err.is_not_found(), "{err}");
    api.delete(name, &DeleteParams::default()).await.unwrap();

    // The k3d admin may do everything.
    let mut perms = access::tunnel_permissions(&ns);
    perms.push(Permission::new("get", "", "secrets", Some(&ns)).named(name));
    let checks = access::check(&ctx, &perms).await.unwrap();
    assert!(checks.iter().all(|c| c.allowed), "{checks:?}");
    access::require(&ctx, &perms).await.unwrap();
}
