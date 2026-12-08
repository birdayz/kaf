//! Strimzi: `kafkas.kafka.strimzi.io` and `kafkausers.kafka.strimzi.io`.

use serde_json::Value;

use super::json::{
    array_at, bool_at, get, label, name, namespace, ready_condition, str_at, u64_at,
};
use crate::model::{Auth, DiscoveredCluster, KafkaUser, Listener, SecretKeyRef, Source};

pub(crate) const GROUP: &str = "kafka.strimzi.io";
/// Served versions, newest first (v1 since Strimzi 0.49).
pub(crate) const VERSIONS: &[&str] = &["v1", "v1beta2"];
pub(crate) const KAFKA: (&str, &str) = ("Kafka", "kafkas");
pub(crate) const USER: (&str, &str) = ("KafkaUser", "kafkausers");

/// One `Kafka` resource plus the `KafkaUser`s of its namespace.
pub(crate) fn parse(kafka: &Value, users: &[Value]) -> DiscoveredCluster {
    let cluster = name(kafka);
    let ns = namespace(kafka);
    let status_listeners = array_at(kafka, &["status", "listeners"]);
    let listeners = array_at(kafka, &["spec", "kafka", "listeners"])
        .iter()
        .filter_map(|l| {
            let lname = str_at(l, &["name"])?;
            let port = u64_at(l, &["port"])?;
            let kind = str_at(l, &["type"]).unwrap_or("internal");
            let tls = bool_at(l, &["tls"]).unwrap_or(false);
            let status = status_listeners
                .iter()
                .find(|s| str_at(s, &["name"]) == Some(lname));
            let bootstrap = status
                .and_then(|s| str_at(s, &["bootstrapServers"]))
                .map(|b| b.split(',').next().unwrap_or(b).to_string())
                .unwrap_or_else(|| format!("{cluster}-kafka-bootstrap.{ns}.svc:{port}"));
            // Custom listener certificates are usually signed by a public or
            // corporate CA; only the cluster CA is managed by Strimzi.
            let custom_cert = get(l, &["configuration", "brokerCertChainAndKey"]).is_some();
            Some(Listener {
                name: lname.to_string(),
                bootstrap,
                tls,
                auth: str_at(l, &["authentication", "type"]).map_or(Auth::None, Auth::parse),
                external: !matches!(kind, "internal" | "cluster-ip"),
                ca: (tls && !custom_cert).then(|| {
                    SecretKeyRef::new(ns, &format!("{cluster}-cluster-ca-cert"), "ca.crt")
                }),
            })
        })
        .collect();
    let users = users
        .iter()
        .filter(|u| namespace(u) == ns && label(u, "strimzi.io/cluster") == Some(cluster))
        .map(|u| parse_user(u, ns))
        .collect();
    DiscoveredCluster {
        namespace: ns.to_string(),
        name: cluster.to_string(),
        source: Source::Strimzi,
        ready: ready_condition(kafka),
        listeners,
        schema_registry: None,
        schema_registry_ca: None,
        users,
    }
}

fn parse_user(u: &Value, ns: &str) -> KafkaUser {
    let uname = name(u);
    let auth = str_at(u, &["spec", "authentication", "type"]).map_or(Auth::None, Auth::parse);
    let secret = str_at(u, &["status", "secret"]).unwrap_or(uname);
    KafkaUser {
        name: uname.to_string(),
        username: str_at(u, &["status", "username"])
            .unwrap_or(uname)
            .to_string(),
        password: matches!(auth, Auth::ScramSha512 | Auth::ScramSha256)
            .then(|| SecretKeyRef::new(ns, secret, "password")),
        // Strimzi stores the user certificate and PKCS#8 key in the user's Secret.
        certificate: (auth == Auth::Tls).then(|| SecretKeyRef::new(ns, secret, "user.crt")),
        key: (auth == Auth::Tls).then(|| SecretKeyRef::new(ns, secret, "user.key")),
        auth,
    }
}
