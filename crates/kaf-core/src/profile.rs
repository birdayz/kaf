//! Turning a configured cluster plus overrides into connection parameters.

use kaf_client::{ConnectSpec, SaslSpec, SecurityProtocol, TlsSpec};

use crate::config::{Cluster, Config};
use crate::secret::{self, SecretError};

pub const DEFAULT_BROKER: &str = "localhost:9092";

#[derive(Debug, thiserror::Error)]
pub enum ProfileError {
    #[error("cluster {0:?} not found in config; run `kaf config get-clusters`")]
    UnknownCluster(String),
    #[error("cluster {cluster:?}: {message}")]
    Invalid { cluster: String, message: String },
    #[error("cluster {cluster:?}: {source}")]
    Secret {
        cluster: String,
        source: SecretError,
    },
}

/// Per-invocation overrides from flags or environment.
#[derive(Debug, Default, Clone)]
pub struct Overrides {
    pub cluster: Option<String>,
    pub brokers: Option<Vec<String>>,
}

/// The cluster selected for this invocation.
#[derive(Debug, Clone)]
pub struct Profile {
    /// Name from the config, or `None` for the built-in local default.
    pub name: Option<String>,
    pub cluster: Cluster,
}

impl Profile {
    /// Resolution order: --cluster → current-cluster → `localhost:9092`.
    /// --brokers replaces the brokers of whichever cluster was selected.
    pub fn select(config: &Config, o: &Overrides) -> Result<Self, ProfileError> {
        let mut profile = match &o.cluster {
            Some(name) => {
                let c = config
                    .cluster(name)
                    .ok_or_else(|| ProfileError::UnknownCluster(name.clone()))?;
                Self {
                    name: Some(name.clone()),
                    cluster: c.clone(),
                }
            }
            None => match config.cluster(&config.current_cluster) {
                Some(c) => Self {
                    name: Some(c.name.clone()),
                    cluster: c.clone(),
                },
                None => Self {
                    name: None,
                    cluster: Cluster {
                        brokers: vec![DEFAULT_BROKER.into()],
                        ..Default::default()
                    },
                },
            },
        };
        if let Some(b) = &o.brokers {
            profile.cluster.brokers = b.clone();
        }
        Ok(profile)
    }

    pub fn display_name(&self) -> &str {
        self.name.as_deref().unwrap_or("local (default)")
    }

    /// Connection parameters with secrets resolved.
    ///
    /// Unlike kaf 0.2, the security protocol is authoritative (no plaintext
    /// when SSL is configured, audit S1) and the SASL mechanism is never
    /// downgraded (audit S2).
    pub fn connect_spec(&self) -> Result<ConnectSpec, ProfileError> {
        let c = &self.cluster;
        let invalid = |message: String| ProfileError::Invalid {
            cluster: self.display_name().to_string(),
            message,
        };
        let secret = |v: &str| {
            secret::resolve(v).map_err(|source| ProfileError::Secret {
                cluster: self.display_name().to_string(),
                source,
            })
        };

        if c.brokers.is_empty() {
            return Err(invalid("no brokers configured".into()));
        }
        if let Some(via) = &c.via {
            return Err(invalid(format!(
                "tunnels (via: {via}) are not implemented yet"
            )));
        }

        let has_sasl = c.sasl.is_some();
        let has_tls = c.tls.is_some();
        let protocol = match c.security_protocol.to_ascii_uppercase().as_str() {
            "" => match (has_sasl, has_tls) {
                (true, true) => SecurityProtocol::SaslSsl,
                (true, false) => SecurityProtocol::SaslPlaintext,
                (false, true) => SecurityProtocol::Ssl,
                (false, false) => SecurityProtocol::Plaintext,
            },
            "PLAINTEXT" => SecurityProtocol::Plaintext,
            "SSL" => SecurityProtocol::Ssl,
            "SASL_PLAINTEXT" => SecurityProtocol::SaslPlaintext,
            "SASL_SSL" => SecurityProtocol::SaslSsl,
            other => return Err(invalid(format!("unknown security-protocol {other:?}"))),
        };
        if protocol.uses_sasl() && !has_sasl {
            return Err(invalid(format!(
                "security-protocol {protocol} needs a SASL section"
            )));
        }
        if !protocol.uses_sasl() && has_sasl {
            return Err(invalid(format!(
                "SASL is configured but security-protocol is {protocol}; use SASL_SSL or SASL_PLAINTEXT"
            )));
        }

        let tls = if protocol.uses_tls() {
            let t = c.tls.clone().unwrap_or_default();
            let opt = |s: String| (!s.is_empty()).then_some(s);
            Some(TlsSpec {
                ca_file: opt(t.cafile),
                client_cert_file: opt(t.clientfile),
                client_key_file: opt(t.clientkeyfile),
                insecure: t.insecure,
            })
        } else {
            None
        };

        let sasl = match &c.sasl {
            None => None,
            Some(s) => {
                let user_pass = || -> Result<(String, String), ProfileError> {
                    if s.username.is_empty() {
                        return Err(invalid(format!(
                            "SASL {} needs a username",
                            mech_name(&s.mechanism)
                        )));
                    }
                    Ok((s.username.clone(), secret(&s.password)?))
                };
                Some(match s.mechanism.to_ascii_uppercase().as_str() {
                    "" | "PLAIN" => {
                        let (username, password) = user_pass()?;
                        SaslSpec::Plain { username, password }
                    }
                    "SCRAM-SHA-256" => {
                        let (username, password) = user_pass()?;
                        SaslSpec::ScramSha256 { username, password }
                    }
                    "SCRAM-SHA-512" => {
                        let (username, password) = user_pass()?;
                        SaslSpec::ScramSha512 { username, password }
                    }
                    "OAUTHBEARER" if !s.token.is_empty() => SaslSpec::OAuthBearerToken {
                        token: secret(&s.token)?,
                    },
                    "OAUTHBEARER" => {
                        return Err(invalid(
                            "OAUTHBEARER client credentials are not implemented yet".into(),
                        ));
                    }
                    "AWS_MSK_IAM" => {
                        return Err(invalid("AWS_MSK_IAM is not implemented yet".into()));
                    }
                    other => return Err(invalid(format!("unsupported SASL mechanism {other:?}"))),
                })
            }
        };

        Ok(ConnectSpec {
            bootstrap: c.brokers.clone(),
            client_id: format!("kaf/{}", env!("CARGO_PKG_VERSION")),
            security_protocol: protocol,
            tls,
            sasl,
            timeout: kaf_client::DEFAULT_TIMEOUT,
        })
    }
}

fn mech_name(m: &str) -> &str {
    if m.is_empty() { "PLAIN" } else { m }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(yaml: &str) -> Config {
        Config::parse(yaml).unwrap()
    }

    fn spec(yaml: &str) -> Result<ConnectSpec, ProfileError> {
        Profile::select(&cfg(yaml), &Overrides::default())?.connect_spec()
    }

    #[test]
    fn default_is_localhost_plaintext() {
        let p = Profile::select(&Config::default(), &Overrides::default()).unwrap();
        assert_eq!(p.name, None);
        let s = p.connect_spec().unwrap();
        assert_eq!(s.bootstrap, vec![DEFAULT_BROKER]);
        assert_eq!(s.security_protocol, SecurityProtocol::Plaintext);
    }

    #[test]
    fn unknown_override_is_an_error_not_localhost() {
        let err = Profile::select(
            &Config::default(),
            &Overrides {
                cluster: Some("prod".into()),
                brokers: None,
            },
        );
        assert!(matches!(err, Err(ProfileError::UnknownCluster(_))));
    }

    #[test]
    fn ssl_without_tls_block_uses_tls() {
        let s = spec(
            "current-cluster: a\nclusters: [{name: a, brokers: [x:9093], security-protocol: SSL}]",
        )
        .unwrap();
        assert!(s.tls.is_some(), "audit S1");
    }

    #[test]
    fn scram_is_not_downgraded_without_protocol() {
        let s = spec(
            "current-cluster: a\nclusters: [{name: a, brokers: [x:9092], SASL: {mechanism: SCRAM-SHA-512, username: u, password: p}}]",
        )
        .unwrap();
        assert_eq!(s.security_protocol, SecurityProtocol::SaslPlaintext);
        assert_eq!(s.sasl.unwrap().mechanism(), "SCRAM-SHA-512", "audit S2");
    }

    #[test]
    fn inconsistent_protocol_and_sasl_are_rejected() {
        assert!(spec("current-cluster: a\nclusters: [{name: a, brokers: [x], security-protocol: SASL_SSL}]").is_err());
        assert!(spec(
            "current-cluster: a\nclusters: [{name: a, brokers: [x], security-protocol: SSL, SASL: {username: u, password: p}}]"
        )
        .is_err());
    }

    #[test]
    fn eventhubs_style_sasl_ssl_plain() {
        let s = spec(
            "current-cluster: a\nclusters: [{name: a, brokers: [x:9093], security-protocol: SASL_SSL, SASL: {mechanism: PLAIN, username: u, password: p}}]",
        )
        .unwrap();
        assert_eq!(s.security_protocol, SecurityProtocol::SaslSsl);
        assert!(s.tls.is_some());
    }

    #[test]
    fn brokers_override() {
        let o = Overrides {
            cluster: None,
            brokers: Some(vec!["b:1".into()]),
        };
        let p = Profile::select(&Config::default(), &o).unwrap();
        assert_eq!(p.cluster.brokers, vec!["b:1"]);
    }
}
