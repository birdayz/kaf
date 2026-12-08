//! Facade over the Kafka client engine.
//!
//! Everything kaf needs from Kafka goes through [`Client`]. The engine (krafka,
//! RFC 0001) is an implementation detail: its types never appear in this crate's
//! public API, so it can be replaced without touching the rest of kaf.

mod cluster;
mod error;
mod probes;
mod spec;
mod topics;
mod types;

use std::time::Duration;

use krafka::admin::AdminClient;
use krafka::auth::{AuthConfig, TlsConfig};

pub use error::{Error, Result};
pub use spec::{ConnectSpec, SaslSpec, SecurityProtocol, TlsSpec};
pub use topics::{
    ConfigChange, ConfigSource, NewTopicSpec, PartitionDetail, TopicConfig, TopicDetail, Watermarks,
};
pub use types::{BrokerInfo, ClusterInfo, TopicSummary};

/// A connection to one Kafka cluster. Cheap to share by reference.
///
/// Operations are grouped by area in submodules (`cluster`, `topics`, ...),
/// each adding an `impl Client` block.
pub struct Client {
    #[allow(dead_code, reason = "used by produce/consume")]
    pub(crate) kafka: krafka::Kafka,
    pub(crate) admin: AdminClient,
    pub(crate) spec: ConnectSpec,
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
        Ok(Self {
            kafka,
            admin,
            spec: spec.clone(),
        })
    }

    /// The parameters this client was created with.
    pub fn spec(&self) -> &ConnectSpec {
        &self.spec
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
