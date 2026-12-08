//! Plain Services with Kafka ports: Helm charts (Bitnami, Redpanda without the
//! operator) and hand-written StatefulSets. Bootstrap only; auth is unknown.

use std::collections::{BTreeMap, HashSet};

use k8s_openapi::api::core::v1::{Service, ServicePort};

use crate::model::{Auth, DiscoveredCluster, Listener, Source};

/// Labels or owners that mark a Service as managed by a supported operator,
/// which is discovered from its custom resource instead.
fn operator_managed(svc: &Service) -> bool {
    let labels = svc.metadata.labels.as_ref();
    let label = |k: &str| labels.and_then(|l| l.get(k)).map(String::as_str);
    if label("strimzi.io/cluster").is_some() || label("platform.confluent.io/type").is_some() {
        return true;
    }
    if matches!(
        label("app.kubernetes.io/managed-by"),
        Some("strimzi-cluster-operator" | "redpanda-operator" | "confluent-operator")
    ) {
        return true;
    }
    svc.metadata.owner_references.iter().flatten().any(|o| {
        matches!(
            (o.api_version.split('/').next(), o.kind.as_str()),
            (
                Some("kafka.strimzi.io" | "cluster.redpanda.com" | "platform.confluent.io"),
                _
            )
        )
    })
}

fn is_kafka_port(p: &ServicePort) -> bool {
    if p.protocol.as_deref().is_some_and(|proto| proto != "TCP") {
        return false;
    }
    let name = p.name.as_deref().unwrap_or_default().to_ascii_lowercase();
    const NOT_KAFKA: &[&str] = &[
        "controller",
        "metrics",
        "jmx",
        "exporter",
        "admin",
        "http",
        "rpc",
        "schema",
        "proxy",
        "connect",
        "zookeeper",
        "internal-replication",
    ];
    if NOT_KAFKA.iter().any(|x| name.contains(x)) {
        return false;
    }
    name.contains("kafka") || name.contains("broker") || matches!(p.port, 9092..=9094)
}

/// `managed` holds `<service>.<namespace>` of addresses already covered by
/// operator clusters.
pub(crate) fn parse(services: &[Service], managed: &HashSet<String>) -> Vec<DiscoveredCluster> {
    // Services selecting the same pods as a managed Service (e.g. the headless
    // per-pod Service next to an operator's bootstrap Service) belong to it.
    let selector_of = |s: &Service| {
        let ns = s.metadata.namespace.clone().unwrap_or_default();
        let sel: BTreeMap<String, String> = s
            .spec
            .as_ref()
            .and_then(|sp| sp.selector.clone())
            .unwrap_or_default();
        (ns, sel)
    };
    let managed_selectors: HashSet<_> = services
        .iter()
        .filter(|s| {
            let name = s.metadata.name.as_deref().unwrap_or_default();
            let ns = s.metadata.namespace.as_deref().unwrap_or("default");
            operator_managed(s) || managed.contains(&format!("{name}.{ns}"))
        })
        .map(selector_of)
        .filter(|(_, sel)| !sel.is_empty())
        .collect();
    let candidates: Vec<(&Service, Vec<&ServicePort>)> = services
        .iter()
        .filter(|s| !operator_managed(s))
        .filter(|s| !managed_selectors.contains(&selector_of(s)))
        .filter_map(|s| {
            let spec = s.spec.as_ref()?;
            if spec.type_.as_deref() == Some("ExternalName") {
                return None;
            }
            let name = s.metadata.name.as_deref()?;
            let ns = s.metadata.namespace.as_deref().unwrap_or("default");
            if managed.contains(&format!("{name}.{ns}")) {
                return None;
            }
            let ports: Vec<&ServicePort> = spec
                .ports
                .iter()
                .flatten()
                .filter(|p| is_kafka_port(p))
                .collect();
            (!ports.is_empty()).then_some((s, ports))
        })
        .collect();

    // A headless Service next to a ClusterIP one with the same selector is
    // the per-pod DNS of the same brokers; list the bootstrap Service only.
    let selector_key = |s: &Service| {
        let ns = s.metadata.namespace.clone().unwrap_or_default();
        let sel: BTreeMap<String, String> = s
            .spec
            .as_ref()
            .and_then(|sp| sp.selector.clone())
            .unwrap_or_default();
        (ns, sel)
    };
    let is_headless =
        |s: &Service| s.spec.as_ref().and_then(|sp| sp.cluster_ip.as_deref()) == Some("None");
    let with_clusterip: HashSet<_> = candidates
        .iter()
        .filter(|(s, _)| !is_headless(s))
        .map(|(s, _)| selector_key(s))
        .filter(|(_, sel)| !sel.is_empty())
        .collect();

    let mut out: Vec<DiscoveredCluster> = candidates
        .into_iter()
        .filter(|(s, _)| !(is_headless(s) && with_clusterip.contains(&selector_key(s))))
        .map(|(s, ports)| {
            let name = s.metadata.name.clone().unwrap_or_default();
            let ns = s
                .metadata
                .namespace
                .clone()
                .unwrap_or_else(|| "default".into());
            let listeners = ports
                .iter()
                .map(|p| {
                    let pname = p.name.clone().unwrap_or_else(|| p.port.to_string());
                    let lower = pname.to_ascii_lowercase();
                    Listener {
                        bootstrap: format!("{name}.{ns}.svc:{}", p.port),
                        tls: lower.contains("tls") || lower.contains("ssl"),
                        name: pname,
                        auth: Auth::Unknown,
                        external: false,
                        ca: None,
                    }
                })
                .collect();
            DiscoveredCluster {
                namespace: ns,
                name,
                source: Source::Service,
                ready: None,
                listeners,
                schema_registry: None,
                schema_registry_ca: None,
                users: Vec::new(),
            }
        })
        .collect();
    out.sort_by(|a, b| (&a.namespace, &a.name).cmp(&(&b.namespace, &b.name)));
    out
}
