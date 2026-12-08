//! Facade over the Kafka client engine.
//!
//! Everything kaf needs from Kafka goes through [`Client`]. The engine (krafka,
//! RFC 0001) is an implementation detail: its types never appear in this crate's
//! public API, so it can be replaced without touching the rest of kaf.

mod error;
mod spec;
mod types;

use std::collections::BTreeSet;
use std::time::Duration;

use krafka::admin::{
    AdminClient, DescribeClusterOptions, DescribeTopicsOptions, ListTopicsOptions,
};
use krafka::auth::{AuthConfig, TlsConfig};

pub use error::{Error, Result};
pub use spec::{ConnectSpec, SaslSpec, SecurityProtocol, TlsSpec};
pub use types::{BrokerInfo, ClusterInfo, TopicSummary};

/// A connection to one Kafka cluster. Cheap to share by reference.
pub struct Client {
    admin: AdminClient,
}

impl Client {
    /// Connects to the cluster described by `spec`.
    pub async fn connect(spec: &ConnectSpec) -> Result<Self> {
        let auth = auth_config(spec)?;
        let kafka = krafka::Kafka::builder(spec.bootstrap.join(","))
            .client_id(spec.client_id.clone())
            .security(auth)
            .connect_timeout(spec.timeout)
            .request_timeout(spec.timeout)
            .connect()
            .await
            .map_err(Error::from_krafka)?;
        let admin = kafka.admin().default_api_timeout(spec.timeout);
        Ok(Self { admin })
    }

    /// Cluster ID, controller and brokers, ordered by broker ID.
    pub async fn describe_cluster(&self) -> Result<ClusterInfo> {
        let c = self
            .admin
            .describe_cluster(DescribeClusterOptions::default())
            .await
            .map_err(Error::from_krafka)?;
        let mut brokers: Vec<BrokerInfo> = c
            .brokers
            .into_iter()
            .map(|b| BrokerInfo {
                id: b.id,
                host: b.host,
                port: b.port,
                rack: b.rack,
                is_controller: b.id == c.controller_id,
                is_fenced: b.is_fenced,
            })
            .collect();
        brokers.sort_by_key(|b| b.id);
        Ok(ClusterInfo {
            cluster_id: c.cluster_id,
            controller_id: c.controller_id,
            brokers,
        })
    }

    /// Topics with partition and replica counts, ordered by name. Uses metadata
    /// only, so it needs no DescribeConfigs permission (kaf 0.2 audit T5).
    pub async fn list_topics(&self, include_internal: bool) -> Result<Vec<TopicSummary>> {
        let names = self
            .admin
            .list_topics(ListTopicsOptions::default().include_internal(include_internal))
            .await
            .map_err(Error::from_krafka)?;
        if names.is_empty() {
            return Ok(Vec::new());
        }
        let described = self
            .admin
            .describe_topics(
                names.iter().map(String::as_str),
                DescribeTopicsOptions::default(),
            )
            .await
            .map_err(Error::from_krafka)?;
        let mut topics = Vec::with_capacity(described.len());
        for (name, result) in described {
            // A topic deleted between list and describe is simply skipped.
            let Ok(t) = result else { continue };
            let replica_counts: BTreeSet<usize> =
                t.partitions.iter().map(|p| p.replicas.len()).collect();
            topics.push(TopicSummary {
                name,
                partitions: t.partitions.len() as i32,
                replication_factor: replica_counts.last().copied().unwrap_or(0) as i32,
                uneven_replication: replica_counts.len() > 1,
                is_internal: t.is_internal,
            });
        }
        topics.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(topics)
    }

    /// Number of partitions of `topic`.
    pub async fn partition_count(&self, topic: &str) -> Result<i32> {
        let mut described = self
            .admin
            .describe_topics([topic], DescribeTopicsOptions::default())
            .await
            .map_err(Error::from_krafka)?;
        match described.remove(topic) {
            Some(Ok(t)) => Ok(t.partitions.len() as i32),
            Some(Err(e)) => Err(Error::from_krafka(e)),
            None => Err(Error::TopicNotFound(topic.to_string())),
        }
    }
}

fn auth_config(spec: &ConnectSpec) -> Result<AuthConfig> {
    let tls = spec.tls.as_ref().map(tls_config).transpose()?;
    let sasl = match &spec.sasl {
        None => None,
        Some(SaslSpec::Plain { username, password }) => {
            Some(AuthConfig::sasl_plain(username, password))
        }
        Some(SaslSpec::ScramSha256 { username, password }) => {
            Some(AuthConfig::sasl_scram_sha256(username, password))
        }
        Some(SaslSpec::ScramSha512 { username, password }) => {
            Some(AuthConfig::sasl_scram_sha512(username, password))
        }
        Some(SaslSpec::OAuthBearerToken { token }) => {
            Some(AuthConfig::sasl_oauthbearer(token.clone()))
        }
    };
    Ok(match (spec.security_protocol, sasl, tls) {
        (SecurityProtocol::Plaintext, None, _) => AuthConfig::plaintext(),
        (SecurityProtocol::Ssl, None, tls) => AuthConfig::ssl(tls.unwrap_or_else(default_tls)),
        (SecurityProtocol::SaslPlaintext, Some(sasl), _) => sasl,
        (SecurityProtocol::SaslSsl, Some(sasl), tls) => {
            sasl.with_tls(tls.unwrap_or_else(default_tls))
        }
        (protocol, sasl, _) => {
            return Err(Error::Config(format!(
                "security protocol {protocol} {} SASL credentials",
                if sasl.is_some() {
                    "does not use"
                } else {
                    "requires"
                }
            )));
        }
    })
}

fn default_tls() -> TlsConfig {
    // OS trust store, so corporate CAs and cloud certificates just work.
    TlsConfig::new().with_native_roots()
}

fn tls_config(t: &TlsSpec) -> Result<TlsConfig> {
    let mut c = if t.insecure {
        TlsConfig::insecure()
    } else {
        TlsConfig::new()
    };
    match &t.ca_file {
        Some(ca) => c = c.with_ca_cert(ca.clone()),
        None => c = c.with_native_roots(),
    }
    match (&t.client_cert_file, &t.client_key_file) {
        (Some(cert), Some(key)) => c = c.with_client_cert(cert.clone(), key.clone()),
        (None, None) => {}
        _ => {
            return Err(Error::Config(
                "TLS client authentication needs both clientfile and clientkeyfile".into(),
            ));
        }
    }
    Ok(c)
}

/// Default deadline for a single operation.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);
