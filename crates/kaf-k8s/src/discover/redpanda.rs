//! Redpanda Operator: `redpandas.cluster.redpanda.com` (Helm values in
//! `spec.clusterSpec`) and `users.cluster.redpanda.com`.

use serde_json::Value;

use super::json::{bool_at, get, name, namespace, ready_condition, str_at, u64_at};
use crate::model::{Auth, DiscoveredCluster, KafkaUser, Listener, SecretKeyRef, Source};

pub(crate) const GROUP: &str = "cluster.redpanda.com";
pub(crate) const VERSIONS: &[&str] = &["v1alpha2", "v1alpha1"];
pub(crate) const REDPANDA: (&str, &str) = ("Redpanda", "redpandas");
pub(crate) const USER: (&str, &str) = ("User", "users");

/// Chart defaults: TLS on with the `default` certificate, SASL off,
/// Kafka on 9093, Schema Registry on 8081.
pub(crate) fn parse(rp: &Value, users: &[Value]) -> DiscoveredCluster {
    let cluster = name(rp);
    let ns = namespace(rp);
    let spec = get(rp, &["spec", "clusterSpec"]).unwrap_or(&Value::Null);
    let fullname = str_at(spec, &["fullnameOverride"]).unwrap_or(cluster);
    let host = format!("{fullname}.{ns}.svc.cluster.local");
    let global_tls = bool_at(spec, &["tls", "enabled"]).unwrap_or(true);

    let tls_of = |listener: &str| -> (bool, Option<SecretKeyRef>) {
        let enabled =
            bool_at(spec, &["listeners", listener, "tls", "enabled"]).unwrap_or(global_tls);
        if !enabled {
            return (false, None);
        }
        let cert = str_at(spec, &["listeners", listener, "tls", "cert"]).unwrap_or("default");
        let ca_enabled = bool_at(spec, &["tls", "certs", cert, "caEnabled"]).unwrap_or(true);
        let secret = str_at(spec, &["tls", "certs", cert, "secretRef", "name"])
            .map(str::to_string)
            .unwrap_or_else(|| format!("{fullname}-{cert}-cert"));
        (
            true,
            ca_enabled.then(|| SecretKeyRef::new(ns, &secret, "ca.crt")),
        )
    };

    let sasl = bool_at(spec, &["auth", "sasl", "enabled"]).unwrap_or(false);
    // The chart's `sasl` means the mechanism configured in auth.sasl.mechanism
    // (SCRAM-SHA-512 by default); `none` and `mtls_identity` map directly.
    let sasl_auth =
        || Auth::parse(str_at(spec, &["auth", "sasl", "mechanism"]).unwrap_or("SCRAM-SHA-512"));
    let auth = match str_at(spec, &["listeners", "kafka", "authenticationMethod"]) {
        Some(m) if m.eq_ignore_ascii_case("sasl") => sasl_auth(),
        Some(m) => Auth::parse(m),
        None if sasl => sasl_auth(),
        None => Auth::None,
    };
    let (tls, ca) = tls_of("kafka");
    let port = u64_at(spec, &["listeners", "kafka", "port"]).unwrap_or(9093);
    let listeners = vec![Listener {
        name: "internal".into(),
        bootstrap: format!("{host}:{port}"),
        tls,
        auth,
        external: false,
        ca,
    }];

    let (sr_tls, sr_ca) = tls_of("schemaRegistry");
    let schema_registry =
        (bool_at(spec, &["listeners", "schemaRegistry", "enabled"]) != Some(false)).then(|| {
            let port = u64_at(spec, &["listeners", "schemaRegistry", "port"]).unwrap_or(8081);
            let scheme = if sr_tls { "https" } else { "http" };
            format!("{scheme}://{host}:{port}")
        });
    let schema_registry_ca = schema_registry.as_ref().and(sr_ca);

    let users = users
        .iter()
        .filter(|u| {
            namespace(u) == ns
                && str_at(u, &["spec", "cluster", "clusterRef", "name"]) == Some(cluster)
        })
        .map(|u| parse_user(u, ns))
        .collect();

    DiscoveredCluster {
        namespace: ns.to_string(),
        name: cluster.to_string(),
        source: Source::Redpanda,
        ready: ready_condition(rp),
        listeners,
        schema_registry,
        schema_registry_ca,
        users,
    }
}

fn parse_user(u: &Value, ns: &str) -> KafkaUser {
    let uname = name(u);
    let auth =
        Auth::parse(str_at(u, &["spec", "authentication", "type"]).unwrap_or("scram-sha-512"));
    let r = [
        "spec",
        "authentication",
        "password",
        "valueFrom",
        "secretKeyRef",
    ];
    // Without an explicit reference the operator stores a generated password
    // in a Secret named after the user.
    let secret = str_at(u, &[r.as_slice(), &["name"]].concat()).unwrap_or(uname);
    let key = str_at(u, &[r.as_slice(), &["key"]].concat()).unwrap_or("password");
    KafkaUser {
        name: uname.to_string(),
        username: uname.to_string(),
        password: matches!(auth, Auth::ScramSha512 | Auth::ScramSha256)
            .then(|| SecretKeyRef::new(ns, secret, key)),
        certificate: None,
        key: None,
        auth,
    }
}
