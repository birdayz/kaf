//! Discovered clusters as plain, serializable data.

use std::fmt;
use std::str::FromStr;

use serde::{Serialize, Serializer};

/// Where a cluster was discovered.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Source {
    Strimzi,
    Redpanda,
    Confluent,
    /// A plain Service with Kafka ports (Helm charts, hand-written StatefulSets).
    Service,
}

impl Source {
    pub const ALL: [Self; 4] = [
        Self::Strimzi,
        Self::Redpanda,
        Self::Confluent,
        Self::Service,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Strimzi => "strimzi",
            Self::Redpanda => "redpanda",
            Self::Confluent => "confluent",
            Self::Service => "service",
        }
    }
}

/// Client authentication a listener requires.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Auth {
    None,
    ScramSha256,
    ScramSha512,
    Plain,
    /// Mutual TLS (client certificates).
    Tls,
    OAuth,
    /// Not known (plain Services).
    Unknown,
    Other(String),
}

impl Auth {
    pub fn as_str(&self) -> &str {
        match self {
            Self::None => "none",
            Self::ScramSha256 => "scram-sha-256",
            Self::ScramSha512 => "scram-sha-512",
            Self::Plain => "plain",
            Self::Tls => "tls",
            Self::OAuth => "oauth",
            Self::Unknown => "unknown",
            Self::Other(s) => s,
        }
    }

    /// The SASL mechanism for kaf's config, if this is SASL with a password.
    pub fn sasl_mechanism(&self) -> Option<&'static str> {
        match self {
            Self::ScramSha256 => Some("SCRAM-SHA-256"),
            Self::ScramSha512 => Some("SCRAM-SHA-512"),
            Self::Plain => Some("PLAIN"),
            _ => None,
        }
    }

    /// Parses operator spellings (`scram-sha-512`, `SCRAM-SHA-256`, `plain`, ...).
    pub(crate) fn parse(s: &str) -> Self {
        match s.to_ascii_lowercase().replace('_', "-").as_str() {
            "" | "none" => Self::None,
            "scram-sha-512" => Self::ScramSha512,
            "scram-sha-256" => Self::ScramSha256,
            "plain" | "ldap" => Self::Plain,
            "tls" | "mtls" | "tls-external" | "mtls-identity" => Self::Tls,
            "oauth" | "oauthbearer" => Self::OAuth,
            other => Self::Other(other.to_string()),
        }
    }
}

impl fmt::Display for Auth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl Serialize for Auth {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(self.as_str())
    }
}

/// A key in a Kubernetes Secret: `k8s-secret:<namespace>/<name>#<key>`.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SecretKeyRef {
    pub namespace: String,
    pub name: String,
    pub key: String,
}

impl SecretKeyRef {
    pub const PREFIX: &'static str = "k8s-secret:";

    pub fn new(namespace: &str, name: &str, key: &str) -> Self {
        Self {
            namespace: namespace.into(),
            name: name.into(),
            key: key.into(),
        }
    }
}

impl fmt::Display for SecretKeyRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}{}/{}#{}",
            Self::PREFIX,
            self.namespace,
            self.name,
            self.key
        )
    }
}

impl FromStr for SecretKeyRef {
    type Err = String;

    /// Parses `k8s-secret:ns/name#key` (the prefix is optional).
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let body = s.strip_prefix(Self::PREFIX).unwrap_or(s);
        let invalid = || {
            format!("invalid secret reference {s:?}; expected k8s-secret:<namespace>/<name>#<key>")
        };
        let (path, key) = body.split_once('#').ok_or_else(invalid)?;
        let (namespace, name) = path.split_once('/').ok_or_else(invalid)?;
        if [namespace, name, key].iter().any(|p| p.is_empty()) || name.contains('/') {
            return Err(invalid());
        }
        Ok(Self::new(namespace, name, key))
    }
}

impl Serialize for SecretKeyRef {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

/// One way to reach a cluster.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Listener {
    pub name: String,
    /// Bootstrap address, `host:port`.
    pub bootstrap: String,
    pub tls: bool,
    pub auth: Auth,
    /// Exposed outside the cluster (route, load balancer, node port, ingress).
    pub external: bool,
    /// CA certificate to trust for this listener's TLS, if the operator manages one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ca: Option<SecretKeyRef>,
}

impl Listener {
    /// The Kafka security protocol for kaf's config.
    pub fn security_protocol(&self) -> &'static str {
        match (
            self.auth.sasl_mechanism().is_some() || self.auth == Auth::OAuth,
            self.tls,
        ) {
            (true, true) => "SASL_SSL",
            (true, false) => "SASL_PLAINTEXT",
            (false, true) => "SSL",
            (false, false) => "PLAINTEXT",
        }
    }
}

/// A Kafka user managed by an operator (Strimzi `KafkaUser`, Redpanda `User`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct KafkaUser {
    /// Resource name.
    pub name: String,
    /// Principal name used to authenticate.
    pub username: String,
    pub auth: Auth,
    /// The password (SCRAM) as a secret reference.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub password: Option<SecretKeyRef>,
    /// Client certificate (mutual TLS users), PEM.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub certificate: Option<SecretKeyRef>,
    /// Client private key (mutual TLS users), PEM.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<SecretKeyRef>,
}

/// A Kafka cluster found in Kubernetes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct DiscoveredCluster {
    pub namespace: String,
    pub name: String,
    pub source: Source,
    /// Readiness reported by the operator, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ready: Option<bool>,
    pub listeners: Vec<Listener>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema_registry: Option<String>,
    /// CA certificate of an HTTPS Schema Registry, if the operator manages one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub schema_registry_ca: Option<SecretKeyRef>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub users: Vec<KafkaUser>,
}

impl DiscoveredCluster {
    /// The default kaf config entry name, `k8s/<namespace>/<name>`.
    pub fn config_name(&self) -> String {
        format!("k8s/{}/{}", self.namespace, self.name)
    }

    /// The listener kaf should use through a tunnel: internal before
    /// external, then auth kaf can configure from secrets (none, SCRAM,
    /// PLAIN) before mTLS/OAuth, then plaintext before TLS (fewer moving parts).
    pub fn preferred_listener(&self) -> Option<&Listener> {
        self.listeners.iter().min_by_key(|l| {
            let auth_rank = match l.auth {
                Auth::None | Auth::ScramSha512 | Auth::ScramSha256 => 0,
                Auth::Plain | Auth::Unknown => 1,
                _ => 2,
            };
            (l.external, auth_rank, l.tls)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn secret_refs_round_trip() {
        let r: SecretKeyRef = "k8s-secret:kafka/my-user#password".parse().unwrap();
        assert_eq!(r, SecretKeyRef::new("kafka", "my-user", "password"));
        assert_eq!(r.to_string(), "k8s-secret:kafka/my-user#password");
        assert_eq!(
            "kafka/my-cluster-cluster-ca-cert#ca.crt"
                .parse::<SecretKeyRef>()
                .unwrap()
                .key,
            "ca.crt"
        );
        for bad in [
            "k8s-secret:",
            "k8s-secret:ns/name",
            "k8s-secret:name#key",
            "k8s-secret:/n#k",
            "k8s-secret:ns/a/b#k",
            "k8s-secret:ns/n#",
        ] {
            assert!(bad.parse::<SecretKeyRef>().is_err(), "{bad}");
        }
    }

    #[test]
    fn auth_spellings() {
        assert_eq!(Auth::parse("scram-sha-512"), Auth::ScramSha512);
        assert_eq!(Auth::parse("SCRAM-SHA-256"), Auth::ScramSha256);
        assert_eq!(Auth::parse("mtls_identity"), Auth::Tls);
        assert_eq!(Auth::parse("custom"), Auth::Other("custom".into()));
        assert_eq!(Auth::parse(""), Auth::None);
    }

    #[test]
    fn listener_security_protocol() {
        let l = |tls, auth| Listener {
            name: "x".into(),
            bootstrap: "b:1".into(),
            tls,
            auth,
            external: false,
            ca: None,
        };
        assert_eq!(l(true, Auth::ScramSha512).security_protocol(), "SASL_SSL");
        assert_eq!(l(false, Auth::None).security_protocol(), "PLAINTEXT");
        assert_eq!(l(true, Auth::Tls).security_protocol(), "SSL");
        assert_eq!(l(false, Auth::Plain).security_protocol(), "SASL_PLAINTEXT");
    }
}
