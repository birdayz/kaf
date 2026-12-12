//! Kafka cluster discovery from operator resources and Services.

mod confluent;
mod json;
mod redpanda;
mod services;
mod strimzi;

use std::collections::HashSet;

use k8s_openapi::api::core::v1::Service;
use kube::Api;
use kube::api::{ApiResource, DynamicObject, GroupVersionKind, ListParams};
use serde::Serialize;
use serde_json::Value;

use crate::error::status_code;
use crate::model::DiscoveredCluster;
use crate::{Error, KubeContext, Result};

/// Which namespaces to search.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Scope {
    Namespace(String),
    All,
}

impl Scope {
    fn describe(&self) -> String {
        match self {
            Self::Namespace(ns) => format!("namespace {ns}"),
            Self::All => "all namespaces".into(),
        }
    }
}

/// Discovered clusters plus non-fatal problems (missing RBAC permissions).
#[derive(Clone, Debug, Default, Serialize)]
pub struct Discovery {
    pub clusters: Vec<DiscoveredCluster>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
}

struct Crd {
    group: &'static str,
    versions: &'static [&'static str],
    kind: &'static str,
    plural: &'static str,
}

impl Crd {
    const fn new(
        group: &'static str,
        versions: &'static [&'static str],
        (kind, plural): (&'static str, &'static str),
    ) -> Self {
        Self {
            group,
            versions,
            kind,
            plural,
        }
    }

    fn resource(&self) -> String {
        format!("{}.{}", self.plural, self.group)
    }
}

const STRIMZI_KAFKA: Crd = Crd::new(strimzi::GROUP, strimzi::VERSIONS, strimzi::KAFKA);
const STRIMZI_USER: Crd = Crd::new(strimzi::GROUP, strimzi::VERSIONS, strimzi::USER);
const REDPANDA: Crd = Crd::new(redpanda::GROUP, redpanda::VERSIONS, redpanda::REDPANDA);
const REDPANDA_USER: Crd = Crd::new(redpanda::GROUP, redpanda::VERSIONS, redpanda::USER);
const CFK_KAFKA: Crd = Crd::new(confluent::GROUP, confluent::VERSIONS, confluent::KAFKA);
const CFK_SR: Crd = Crd::new(
    confluent::GROUP,
    confluent::VERSIONS,
    confluent::SCHEMA_REGISTRY,
);

/// Lists every Kafka cluster visible in `scope`.
///
/// Operators that are not installed are skipped silently; resources the user
/// may not list become warnings naming the missing permission.
pub async fn discover(ctx: &KubeContext, scope: &Scope) -> Result<Discovery> {
    let mut warnings = Vec::new();

    // Core API first: if this fails for reasons other than RBAC, the cluster
    // is unreachable and there's no point in going on.
    let svc_api: Api<Service> = match scope {
        Scope::Namespace(ns) => Api::namespaced(ctx.client().clone(), ns),
        Scope::All => Api::all(ctx.client().clone()),
    };
    let mut forbidden_resources: Vec<String> = Vec::new();
    let services = match svc_api.list(&ListParams::default()).await {
        Ok(l) => l.items,
        Err(e) if status_code(&e) == Some(403) => {
            forbidden_resources.push("services".into());
            Vec::new()
        }
        Err(e) => {
            return Err(Error::api(
                format!("list services in {}", scope.describe()),
                e,
            ));
        }
    };

    let (sk, su, rp, ru, ck, csr) = tokio::join!(
        list(ctx, &STRIMZI_KAFKA, scope),
        list(ctx, &STRIMZI_USER, scope),
        list(ctx, &REDPANDA, scope),
        list(ctx, &REDPANDA_USER, scope),
        list(ctx, &CFK_KAFKA, scope),
        list(ctx, &CFK_SR, scope),
    );
    let mut take = |r: Result<Vec<Value>, ListError>| match r {
        Ok(v) => v,
        Err(ListError::Forbidden(resource)) => {
            forbidden_resources.push(resource);
            Vec::new()
        }
        Err(ListError::Other(w)) => {
            warnings.push(w);
            Vec::new()
        }
    };
    let (sk, su, rp, ru, ck, csr) = (take(sk), take(su), take(rp), take(ru), take(ck), take(csr));
    if !forbidden_resources.is_empty() {
        warnings.insert(0, forbidden("list", &forbidden_resources, scope));
    }

    let mut clusters: Vec<DiscoveredCluster> = Vec::new();
    clusters.extend(sk.iter().map(|k| strimzi::parse(k, &su)));
    clusters.extend(rp.iter().map(|r| redpanda::parse(r, &ru)));
    clusters.extend(ck.iter().map(|k| confluent::parse(k, &csr)));

    let managed: HashSet<String> = clusters
        .iter()
        .flat_map(|c| &c.listeners)
        .filter_map(|l| service_of(&l.bootstrap))
        .collect();
    clusters.extend(services::parse(&services, &managed));
    clusters
        .sort_by(|a, b| (&a.namespace, &a.name, a.source).cmp(&(&b.namespace, &b.name, b.source)));
    Ok(Discovery { clusters, warnings })
}

/// `<service>.<namespace>` of an in-cluster bootstrap address.
fn service_of(bootstrap: &str) -> Option<String> {
    let host = bootstrap.rsplit_once(':').map_or(bootstrap, |(h, _)| h);
    let mut labels = host.split('.');
    let (svc, ns, marker) = (labels.next()?, labels.next()?, labels.next()?);
    (marker == "svc").then(|| format!("{svc}.{ns}"))
}

/// One warning for every resource the user may not list.
fn forbidden(verb: &str, resources: &[String], scope: &Scope) -> String {
    let flag = match scope {
        Scope::Namespace(ns) => format!("-n {ns}"),
        Scope::All => "-A".into(),
    };
    format!(
        "not allowed to {verb} {} in {}; clusters found through {} are not shown (check: kubectl auth can-i {verb} {} {flag})",
        resources.join(", "),
        scope.describe(),
        if resources.len() == 1 { "it" } else { "them" },
        resources[0],
    )
}

enum ListError {
    Forbidden(String),
    Other(String),
}

/// Lists a custom resource as JSON objects, trying each served version.
/// A CRD that isn't installed is an empty list.
async fn list(ctx: &KubeContext, crd: &Crd, scope: &Scope) -> Result<Vec<Value>, ListError> {
    for version in crd.versions {
        let gvk = GroupVersionKind::gvk(crd.group, version, crd.kind);
        let ar = ApiResource::from_gvk_with_plural(&gvk, crd.plural);
        let api: Api<DynamicObject> = match scope {
            Scope::Namespace(ns) => Api::namespaced_with(ctx.client().clone(), ns, &ar),
            Scope::All => Api::all_with(ctx.client().clone(), &ar),
        };
        match api.list(&ListParams::default()).await {
            Ok(l) => {
                return Ok(l
                    .items
                    .into_iter()
                    .filter_map(|o| serde_json::to_value(o).ok())
                    .collect());
            }
            Err(e) if status_code(&e) == Some(404) => continue,
            Err(e) if status_code(&e) == Some(403) => {
                return Err(ListError::Forbidden(crd.resource()));
            }
            Err(e) => {
                return Err(ListError::Other(format!(
                    "cannot list {}: {}",
                    crd.resource(),
                    crate::error::ApiMessage(&e)
                )));
            }
        }
    }
    Ok(Vec::new())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Auth, SecretKeyRef, Source};

    fn fixture(name: &str) -> Vec<Value> {
        let path = format!("{}/tests/fixtures/{name}", env!("CARGO_MANIFEST_DIR"));
        let text = std::fs::read_to_string(&path).unwrap();
        serde_yaml_ng::Deserializer::from_str(&text)
            .map(|d| serde::Deserialize::deserialize(d).unwrap())
            .filter(|v: &Value| !v.is_null())
            .collect()
    }

    #[test]
    fn strimzi_cluster_with_status_and_users() {
        let objs = fixture("strimzi.yaml");
        let (kafkas, users): (Vec<_>, Vec<_>) =
            objs.into_iter().partition(|o| o["kind"] == "Kafka");
        let c = strimzi::parse(&kafkas[0], &users);
        assert_eq!(c.config_name(), "k8s/kafka/my-cluster");
        assert_eq!(c.source, Source::Strimzi);
        assert_eq!(c.ready, Some(true));
        let names: Vec<&str> = c.listeners.iter().map(|l| l.name.as_str()).collect();
        assert_eq!(names, ["plain", "tls", "external"]);

        let plain = &c.listeners[0];
        assert_eq!(plain.bootstrap, "my-cluster-kafka-bootstrap.kafka.svc:9092");
        assert_eq!(
            (plain.tls, &plain.auth, plain.external),
            (false, &Auth::None, false)
        );
        assert_eq!(plain.ca, None);

        let tls = &c.listeners[1];
        assert_eq!(tls.auth, Auth::ScramSha512);
        assert_eq!(tls.security_protocol(), "SASL_SSL");
        assert_eq!(
            tls.ca,
            Some(SecretKeyRef::new(
                "kafka",
                "my-cluster-cluster-ca-cert",
                "ca.crt"
            ))
        );

        let ext = &c.listeners[2];
        assert!(ext.external);
        assert_eq!(
            ext.bootstrap, "34.89.1.2:9094",
            "first address of status.bootstrapServers"
        );
        assert_eq!(ext.auth, Auth::Tls);
        assert_eq!(ext.ca, None, "custom listener certificate");

        // Only users of this cluster, in its namespace.
        assert_eq!(c.users.len(), 2);
        let scram = &c.users[0];
        assert_eq!(scram.username, "my-user");
        assert_eq!(
            scram.password,
            Some(SecretKeyRef::new("kafka", "my-user", "password"))
        );
        assert_eq!(c.users[1].auth, Auth::Tls);
        assert_eq!(c.users[1].password, None);
        assert_eq!(
            c.users[1].certificate,
            Some(SecretKeyRef::new("kafka", "my-tls-user", "user.crt"))
        );
        assert_eq!(
            c.users[1].key,
            Some(SecretKeyRef::new("kafka", "my-tls-user", "user.key"))
        );

        assert_eq!(c.preferred_listener().unwrap().name, "plain");
    }

    #[test]
    fn strimzi_cluster_without_status() {
        let objs = fixture("strimzi-pending.yaml");
        let c = strimzi::parse(&objs[0], &[]);
        assert_eq!(c.ready, Some(false));
        assert_eq!(
            c.listeners[0].bootstrap,
            "pending-kafka-bootstrap.streams.svc:9093"
        );
        assert!(c.listeners[0].tls);
    }

    #[test]
    fn redpanda_operator_defaults_and_users() {
        let objs = fixture("redpanda.yaml");
        let (rps, users): (Vec<_>, Vec<_>) =
            objs.into_iter().partition(|o| o["kind"] == "Redpanda");
        let c = redpanda::parse(&rps[0], &users);
        assert_eq!(c.source, Source::Redpanda);
        assert_eq!(c.ready, Some(true));
        let l = &c.listeners[0];
        assert_eq!(l.bootstrap, "redpanda.redpanda.svc.cluster.local:9093");
        assert!(l.tls);
        assert_eq!(l.auth, Auth::ScramSha512);
        assert_eq!(
            l.ca,
            Some(SecretKeyRef::new(
                "redpanda",
                "redpanda-default-cert",
                "ca.crt"
            ))
        );
        assert_eq!(
            c.schema_registry.as_deref(),
            Some("https://redpanda.redpanda.svc.cluster.local:8081")
        );
        assert_eq!(c.schema_registry_ca, c.listeners[0].ca);
        assert_eq!(c.users.len(), 2);
        assert_eq!(
            c.users[0].password,
            Some(SecretKeyRef::new("redpanda", "travis-password", "password"))
        );
        assert_eq!(
            c.users[1].password,
            Some(SecretKeyRef::new("redpanda", "generated", "password"))
        );

        // Minimal resource: chart defaults.
        let c = redpanda::parse(&rps[1], &[]);
        assert_eq!(c.listeners[0].bootstrap, "dev.dev.svc.cluster.local:9093");
        assert!(!c.listeners[0].tls);
        assert_eq!(c.listeners[0].auth, Auth::None);
        assert_eq!(
            c.schema_registry.as_deref(),
            Some("http://dev.dev.svc.cluster.local:8081")
        );
        assert_eq!(c.schema_registry_ca, None, "plain HTTP needs no CA");
        assert_eq!(c.ready, None);
    }

    #[test]
    fn redpanda_sasl_authentication_method_resolves_to_the_mechanism() {
        let objs = fixture("redpanda.yaml");
        let by_name = |n: &str| {
            let rp = objs.iter().find(|o| o["metadata"]["name"] == n).unwrap();
            redpanda::parse(rp, &[]).listeners.remove(0)
        };
        let explicit = by_name("explicit-sasl");
        assert_eq!(explicit.auth, Auth::ScramSha256);
        assert_eq!(explicit.security_protocol(), "SASL_SSL");
        assert_eq!(by_name("default-mechanism").auth, Auth::ScramSha512);
        // `none` wins even when SASL is enabled elsewhere in the values.
        assert_eq!(by_name("method-none").auth, Auth::None);
    }

    #[test]
    fn confluent_for_kubernetes() {
        let objs = fixture("confluent.yaml");
        let (kafkas, srs): (Vec<_>, Vec<_>) = objs.into_iter().partition(|o| o["kind"] == "Kafka");
        let c = confluent::parse(&kafkas[0], &srs);
        assert_eq!(c.source, Source::Confluent);
        assert_eq!(c.ready, Some(true));
        let names: Vec<&str> = c.listeners.iter().map(|l| l.name.as_str()).collect();
        assert_eq!(names, ["external", "external/external", "internal"]);
        let internal = c.listeners.iter().find(|l| l.name == "internal").unwrap();
        assert_eq!(internal.bootstrap, "kafka.confluent.svc.cluster.local:9071");
        assert_eq!(internal.auth, Auth::Plain);
        assert!(internal.tls);
        assert_eq!(
            internal.ca,
            Some(SecretKeyRef::new(
                "confluent",
                "ca-pair-sslcerts",
                "tls.crt"
            ))
        );
        let ext = c
            .listeners
            .iter()
            .find(|l| l.name == "external/external")
            .unwrap();
        assert!(ext.external);
        assert_eq!(ext.bootstrap, "kafka.example.com:9092");
        assert_eq!(
            c.schema_registry.as_deref(),
            Some("https://schemaregistry.confluent.svc.cluster.local:8081")
        );
        assert_eq!(
            c.schema_registry_ca,
            Some(SecretKeyRef::new(
                "confluent",
                "ca-pair-sslcerts",
                "tls.crt"
            ))
        );
        assert_eq!(c.preferred_listener().unwrap().name, "external");
    }

    #[test]
    fn plain_services() {
        let text = std::fs::read_to_string(format!(
            "{}/tests/fixtures/services.yaml",
            env!("CARGO_MANIFEST_DIR")
        ))
        .unwrap();
        let services: Vec<Service> = serde_yaml_ng::Deserializer::from_str(&text)
            .map(|d| serde::Deserialize::deserialize(d).unwrap())
            .collect();
        let managed: HashSet<String> = ["my-cluster-kafka-bootstrap.kafka".to_string()].into();
        let found = services::parse(&services, &managed);
        let names: Vec<String> = found.iter().map(|c| c.config_name()).collect();
        assert_eq!(
            names,
            [
                "k8s/data/bitnami-kafka",
                "k8s/data/plain-headless",
                "k8s/data/rp-helm"
            ]
        );
        let bitnami = &found[0];
        let ports: Vec<&str> = bitnami
            .listeners
            .iter()
            .map(|l| l.bootstrap.as_str())
            .collect();
        assert_eq!(
            ports,
            ["bitnami-kafka.data.svc:9092"],
            "controller port is skipped"
        );
        assert_eq!(bitnami.listeners[0].auth, Auth::Unknown);
        let rp = &found[2];
        assert_eq!(rp.listeners[0].bootstrap, "rp-helm.data.svc:9093");
        assert_eq!(
            rp.listeners.len(),
            1,
            "admin/http/rpc/schema ports are skipped"
        );
    }

    #[test]
    fn service_of_bootstrap() {
        assert_eq!(
            service_of("a-kafka-bootstrap.kafka.svc:9092").as_deref(),
            Some("a-kafka-bootstrap.kafka")
        );
        assert_eq!(
            service_of("rp.rp.svc.cluster.local:9093").as_deref(),
            Some("rp.rp")
        );
        assert_eq!(service_of("kafka.example.com:9092"), None);
    }
}
