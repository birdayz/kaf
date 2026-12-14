//! Turning a configured cluster plus overrides into connection parameters.

use kaf_client::{
    AwsIamSpec, ConnectSpec, OidcSpec, PemIdentity, SaslSpec, SecurityProtocol, TlsSpec,
};

use std::sync::Arc;

use kaf_client::token::{Token, TokenError, TokenSource};

use crate::config::{Cluster, Config, ProviderConfig};
use crate::secret::{self, SecretError};
use crate::via::Via;

/// Loads a `k8s-secret:` reference of a TLS setting into memory; `None` for
/// file paths.
type PemReader<'a> = dyn Fn(&str) -> Result<Option<Vec<u8>>, SecretError> + 'a;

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
    /// `--via`: replaces the cluster's tunnel (`direct` disables it).
    pub via: Option<String>,
    /// Schema Registry URL (`--schema-registry` / `KAF_SCHEMA_REGISTRY`).
    pub schema_registry: Option<String>,
}

/// Resolves `provider:NAME` token references to the provider's token source.
type Tokens<'a> = dyn Fn(&str) -> Result<Arc<dyn TokenSource>, ProfileError> + 'a;

/// The cluster selected for this invocation.
#[derive(Debug, Clone)]
pub struct Profile {
    /// Name from the config, or `None` for the built-in local default.
    pub name: Option<String>,
    pub cluster: Cluster,
    /// The config's providers, for `provider:NAME` references (RFC 0011).
    pub providers: Vec<ProviderConfig>,
}

/// Stands in for a token source while validating: never asked for a token.
struct Unresolved;

impl TokenSource for Unresolved {
    fn token(&self) -> futures::future::BoxFuture<'_, Result<Token, TokenError>> {
        Box::pin(async { Err(TokenError("not resolved while validating".into())) })
    }
}

impl Profile {
    /// `cluster` of `config`, with the config's providers.
    pub fn of(cluster: &Cluster, config: &Config) -> Self {
        Self {
            name: Some(cluster.name.clone()),
            cluster: cluster.clone(),
            providers: config.providers.clone(),
        }
    }

    /// The token source of the provider a `provider:NAME` reference names.
    pub fn token_source(&self, value: &str) -> Result<Arc<dyn TokenSource>, ProfileError> {
        let fail = |message: String| ProfileError::Invalid {
            cluster: self.display_name().to_string(),
            message,
        };
        let name = match secret::provider_reference(value) {
            Some(Ok(n)) => n,
            Some(Err(source)) => {
                return Err(ProfileError::Secret {
                    cluster: self.display_name().to_string(),
                    source,
                });
            }
            None => return Err(fail(format!("{value:?} is not a provider:NAME reference"))),
        };
        let cfg = self
            .providers
            .iter()
            .find(|p| p.name == name)
            .ok_or_else(|| {
                fail(format!(
                    "provider:{name}: {}; add it with `kaf provider add` or change the reference",
                    crate::provider::Error::NotConfigured(name.to_string())
                ))
            })?;
        crate::provider::token_source_of(&crate::provider::Registry::builtin(), cfg)
            .map_err(|e| fail(e.to_string()))
    }

    /// Resolution order: --cluster → current-cluster → `localhost:9092`.
    /// --brokers replaces the brokers of whichever cluster was selected.
    pub fn select(config: &Config, o: &Overrides) -> Result<Self, ProfileError> {
        let mut profile = match &o.cluster {
            Some(name) => {
                let c = config
                    .cluster(name)
                    .ok_or_else(|| ProfileError::UnknownCluster(name.clone()))?;
                Self::of(c, config)
            }
            None => match config.cluster(&config.current_cluster) {
                Some(c) => Self::of(c, config),
                None => Self {
                    name: None,
                    cluster: Cluster {
                        brokers: vec![DEFAULT_BROKER.into()],
                        ..Default::default()
                    },
                    providers: config.providers.clone(),
                },
            },
        };
        if let Some(b) = &o.brokers {
            profile.cluster.brokers = b.clone();
        }
        if let Some(v) = &o.via {
            profile.cluster.via = Some(v.clone());
        }
        if let Some(url) = &o.schema_registry {
            profile.cluster.schema_registry_url = url.clone();
        }
        Ok(profile)
    }

    /// The tunnel for broker connections (RFC 0007); `None` = direct.
    pub fn via(&self) -> Result<Option<Via>, ProfileError> {
        match self.cluster.via.as_deref() {
            None => Ok(None),
            Some(v) => match v.parse::<Via>() {
                Ok(Via::Direct) => Ok(None),
                Ok(via) => Ok(Some(via)),
                Err(e) => Err(ProfileError::Invalid {
                    cluster: self.display_name().to_string(),
                    message: e.to_string(),
                }),
            },
        }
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
        // k8s-secret: references are read in the tunnel's kube context.
        let kube_context = self
            .via()?
            .and_then(|v| v.kube_context().map(str::to_string));
        let ctx = kube_context.as_deref();
        self.build_spec(
            &|v| secret::resolve_in(v, ctx),
            &|f| secret::read_pem(f, ctx),
            &|v| self.token_source(v),
        )
    }

    /// Checks that the cluster entry is complete and consistent without
    /// resolving secrets (no commands run, no keychain access).
    pub fn validate(&self) -> Result<(), ProfileError> {
        // k8s-secret: references are not read: they stay "in memory" markers.
        self.build_spec(
            &|v| Ok(v.to_string()),
            &|f| Ok(f.starts_with("k8s-secret:").then(Vec::new)),
            &|v| match secret::provider_reference(v) {
                Some(Err(source)) => Err(ProfileError::Secret {
                    cluster: self.display_name().to_string(),
                    source,
                }),
                _ => Ok(Arc::new(Unresolved)),
            },
        )
        .map(drop)
    }

    /// `resolve` resolves secret values; `read_pem` loads `k8s-secret:`
    /// references of TLS settings into memory (`None` for file paths).
    fn build_spec(
        &self,
        resolve: &dyn Fn(&str) -> Result<String, SecretError>,
        read_pem: &PemReader<'_>,
        tokens: &Tokens<'_>,
    ) -> Result<ConnectSpec, ProfileError> {
        let c = &self.cluster;
        let invalid = |message: String| ProfileError::Invalid {
            cluster: self.display_name().to_string(),
            message,
        };
        self.via()?;
        let secret_err = |source| ProfileError::Secret {
            cluster: self.display_name().to_string(),
            source,
        };
        let secret = |v: &str| resolve(v).map_err(secret_err);

        if c.brokers.is_empty() {
            return Err(invalid("no brokers configured".into()));
        }

        let mechanism = c
            .sasl
            .as_ref()
            .map(|s| s.mechanism.to_ascii_uppercase())
            .unwrap_or_default();
        let has_sasl = c.sasl.is_some();
        let has_tls = c.tls.is_some();
        let protocol = match c.security_protocol.to_ascii_uppercase().as_str() {
            "" => match (has_sasl, has_tls) {
                // MSK IAM only exists over TLS.
                (true, _) if mechanism == "AWS_MSK_IAM" => SecurityProtocol::SaslSsl,
                (true, true) => SecurityProtocol::SaslSsl,
                (true, false) => SecurityProtocol::SaslPlaintext,
                (false, true) => SecurityProtocol::Ssl,
                (false, false) => SecurityProtocol::Plaintext,
            },
            "PLAINTEXT" => SecurityProtocol::Plaintext,
            "SSL" => SecurityProtocol::Ssl,
            "SASL_PLAINTEXT" => SecurityProtocol::SaslPlaintext,
            "SASL_SSL" => SecurityProtocol::SaslSsl,
            other => {
                return Err(invalid(format!(
                    "unknown security-protocol {other:?}; expected PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL"
                )));
            }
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
            let (cafile, clientfile, clientkeyfile) =
                (opt(t.cafile), opt(t.clientfile), opt(t.clientkeyfile));
            if clientfile.is_some() != clientkeyfile.is_some() {
                return Err(invalid(
                    "TLS client authentication needs both clientfile and clientkeyfile".into(),
                ));
            }
            let mut spec = TlsSpec {
                insecure: t.insecure,
                ..Default::default()
            };
            // `k8s-secret:` references are loaded into memory (no files, so
            // private keys never touch the disk); anything else is a path.
            if let Some(f) = cafile {
                match read_pem(&f).map_err(secret_err)? {
                    Some(pem) => spec.ca_pem = Some(pem),
                    None => spec.ca_file = Some(f),
                }
            }
            if let (Some(cert), Some(key)) = (clientfile, clientkeyfile) {
                let is_ref = |s: &str| s.starts_with("k8s-secret:");
                if is_ref(&cert) != is_ref(&key) {
                    return Err(invalid(
                        "TLS clientfile and clientkeyfile must both be files or both be k8s-secret: references".into(),
                    ));
                }
                match (
                    read_pem(&cert).map_err(secret_err)?,
                    read_pem(&key).map_err(secret_err)?,
                ) {
                    (Some(c), Some(k)) => spec.client_identity = Some(PemIdentity::new(c, k)),
                    (None, None) => {
                        spec.client_cert_file = Some(cert);
                        spec.client_key_file = Some(key);
                    }
                    _ => {
                        return Err(invalid(
                            "TLS clientfile and clientkeyfile must both be files or both be k8s-secret: references".into(),
                        ));
                    }
                }
            }
            Some(spec)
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
                let extensions = || {
                    s.extensions
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect::<Vec<_>>()
                };
                Some(match mechanism.as_str() {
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
                    "OAUTHBEARER" if secret::provider_reference(&s.token).is_some() => {
                        SaslSpec::OAuthBearerProvider {
                            source: tokens(&s.token)?,
                            extensions: extensions(),
                        }
                    }
                    "OAUTHBEARER" if !s.token.is_empty() => SaslSpec::OAuthBearerToken {
                        token: secret(&s.token)?,
                        extensions: extensions(),
                    },
                    "OAUTHBEARER" => {
                        if s.token_url.is_empty()
                            || s.client_id.is_empty()
                            || s.client_secret.is_empty()
                        {
                            return Err(invalid(
                                "SASL OAUTHBEARER needs either a token or clientID, clientSecret and tokenURL"
                                    .into(),
                            ));
                        }
                        if !s.token_url.starts_with("https://") {
                            // The URL is not echoed: it may carry credentials.
                            return Err(invalid("SASL tokenURL must be an https:// URL".into()));
                        }
                        SaslSpec::OAuthBearerOidc(OidcSpec {
                            token_url: s.token_url.clone(),
                            client_id: s.client_id.clone(),
                            client_secret: secret(&s.client_secret)?,
                            scopes: s.scopes.clone(),
                            audience: Some(s.audience.clone()).filter(|a| !a.is_empty()),
                            extensions: extensions(),
                        })
                    }
                    "AWS_MSK_IAM" => {
                        if protocol != SecurityProtocol::SaslSsl {
                            return Err(invalid(format!(
                                "AWS_MSK_IAM needs security-protocol SASL_SSL, not {protocol}"
                            )));
                        }
                        let aws = c.aws.clone().unwrap_or_default();
                        let nonempty = |v: Option<String>| v.filter(|s| !s.is_empty());
                        SaslSpec::AwsMskIam(AwsIamSpec {
                            profile: nonempty(aws.profile),
                            region: nonempty(aws.region)
                                .or_else(|| c.brokers.iter().find_map(|b| msk_region(b))),
                        })
                    }
                    other => {
                        return Err(invalid(format!(
                            "unsupported SASL mechanism {other:?}; expected PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, OAUTHBEARER or AWS_MSK_IAM"
                        )));
                    }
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
            // Set by the front end once the via route is started.
            proxy: None,
        })
    }
}

fn mech_name(m: &str) -> &str {
    if m.is_empty() { "PLAIN" } else { m }
}

/// AWS region from an MSK broker address, e.g.
/// `b-1.orders.abc123.c2.kafka.eu-west-1.amazonaws.com:9098` or
/// `boot-x.c2.kafka-serverless.us-east-1.amazonaws.com:9098` → the region.
pub fn msk_region(broker: &str) -> Option<String> {
    let host = broker.rsplit_once(':').map_or(broker, |(h, _)| h);
    let labels: Vec<&str> = host.split('.').collect();
    labels.windows(3).find_map(|w| {
        (matches!(w[0], "kafka" | "kafka-serverless")
            && w[2] == "amazonaws"
            && w[1].split('-').count() >= 3)
            .then(|| w[1].to_string())
    })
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
                ..Default::default()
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
            brokers: Some(vec!["b:1".into()]),
            ..Default::default()
        };
        let p = Profile::select(&Config::default(), &o).unwrap();
        assert_eq!(p.cluster.brokers, vec!["b:1"]);
    }

    fn one(cluster: &str) -> String {
        format!("current-cluster: a\nclusters:\n- name: a\n{cluster}")
    }

    #[test]
    fn oauth_client_credentials_kaf_0_2_shape() {
        let s = spec(&one(
            "  brokers: [x:9093]\n  security-protocol: SASL_SSL\n  SASL:\n    mechanism: OAUTHBEARER\n    clientID: cid\n    clientSecret: env:KAF_TEST_OAUTH_SECRET_UNSET\n    tokenURL: https://idp/token\n    scopes: [s1, s2]\n    extensions: {logicalCluster: lkc-1}\n",
        ));
        // Secret references are resolved for client secrets too.
        assert!(matches!(
            s,
            Err(ProfileError::Secret {
                source: SecretError::MissingEnv(_),
                ..
            })
        ));
        let s = spec(&one(
            "  brokers: [x:9093]\n  security-protocol: SASL_SSL\n  SASL:\n    mechanism: OAUTHBEARER\n    clientID: cid\n    clientSecret: shh\n    tokenURL: https://idp/token\n    scopes: [s1, s2]\n    extensions: {logicalCluster: lkc-1}\n    audience: cloudv2-production.redpanda.cloud\n",
        ))
        .unwrap();
        let Some(SaslSpec::OAuthBearerOidc(o)) = s.sasl else {
            panic!("expected OIDC")
        };
        assert_eq!(
            (
                o.token_url.as_str(),
                o.client_id.as_str(),
                o.client_secret.as_str()
            ),
            ("https://idp/token", "cid", "shh")
        );
        assert_eq!(o.scopes, vec!["s1", "s2"]);
        assert_eq!(
            o.audience.as_deref(),
            Some("cloudv2-production.redpanda.cloud")
        );
        assert_eq!(
            o.extensions,
            vec![("logicalCluster".into(), "lkc-1".into())]
        );
    }

    /// audit S4: a provider token is a source asked per connection, never a
    /// string frozen into the spec.
    #[cfg(feature = "redpanda-cloud")]
    #[test]
    fn provider_tokens_become_a_token_source_for_kafka_and_the_registry() {
        let yaml = "providers:\n- {name: acme, type: redpanda-cloud, org-id: org-1}\ncurrent-cluster: a\nclusters:\n- name: a\n  brokers: [x:9092]\n  security-protocol: SASL_SSL\n  SASL: {mechanism: OAUTHBEARER, token: 'provider:acme'}\n  schema-registry-url: https://sr\n  schema-registry: {auth: bearer, token: 'provider:acme'}\n";
        let p = Profile::select(&cfg(yaml), &Overrides::default()).unwrap();
        let s = p.connect_spec().unwrap();
        assert!(matches!(s.sasl, Some(SaslSpec::OAuthBearerProvider { .. })));
        assert_eq!(s.security_protocol, SecurityProtocol::SaslSsl);
        let registry = p.schema_registry_config().unwrap().unwrap();
        assert!(
            matches!(
                registry.auth,
                kaf_codec::registry::RegistryAuth::BearerSource(_)
            ),
            "asked per request, never a token fixed at startup: {:?}",
            registry.auth
        );
        p.validate().unwrap();
    }

    #[test]
    fn oauth_static_token_and_incomplete_settings() {
        let s = spec(&one(
            "  brokers: [x]\n  SASL: {mechanism: OAUTHBEARER, token: t0k}\n",
        ))
        .unwrap();
        assert!(matches!(s.sasl, Some(SaslSpec::OAuthBearerToken { .. })));
        assert_eq!(s.security_protocol, SecurityProtocol::SaslPlaintext);
        // RFC 0011: a provider token is never sent as the literal reference.
        let provider = one("  brokers: [x]
  SASL: {mechanism: OAUTHBEARER, token: 'provider:acme'}
");
        let err = spec(&provider).unwrap_err().to_string();
        assert!(
            err.contains("provider \"acme\" is not configured") && err.contains("kaf provider add"),
            "{err}"
        );
        let k8s = format!("providers:\n- {{name: acme, type: k8s}}\n{provider}");
        let err = spec(&k8s).unwrap_err().to_string();
        assert!(err.contains("acme") && err.contains("k8s"), "{err}");
        Profile::select(&cfg(&provider), &Overrides::default())
            .unwrap()
            .validate()
            .unwrap();
        assert!(
            spec(&one(
                "  brokers: [x]\n  SASL: {mechanism: OAUTHBEARER, clientID: c}\n"
            ))
            .is_err()
        );
        // kaf 0.2's example has a typo'd URL: reported, not sent anywhere.
        let err = spec(&one(
            "  brokers: [x]\n  SASL: {mechanism: OAUTHBEARER, clientID: c, clientSecret: s, tokenURL: 'https//t'}\n",
        ))
        .err()
        .unwrap();
        assert!(err.to_string().contains("https://"), "{err}");
        // The offending URL (which may hold userinfo or a query secret) is never
        // part of the error.
        let err = spec(&one(
            "  brokers: [x]\n  SASL: {mechanism: OAUTHBEARER, clientID: c, clientSecret: s, tokenURL: 'http://u:hunter2@idp/t?client_secret=s3cr3t'}\n",
        ))
        .err()
        .unwrap()
        .to_string();
        assert!(!err.contains("hunter2") && !err.contains("s3cr3t"), "{err}");
    }

    #[test]
    fn msk_iam_region_profile_and_protocol() {
        // kaf 0.2 example: explicit SASL_SSL, region from the environment.
        let s = spec(&one(
            "  brokers: [localhost:9092]\n  SASL: {mechanism: AWS_MSK_IAM}\n  TLS: null\n  security-protocol: SASL_SSL\n",
        ))
        .unwrap();
        let Some(SaslSpec::AwsMskIam(a)) = s.sasl else {
            panic!("expected MSK IAM")
        };
        assert_eq!(a, AwsIamSpec::default());
        assert!(s.tls.is_some());

        // Region from the hostname, profile from the config; SASL_SSL implied.
        let s = spec(&one(
            "  brokers: [b-1.orders.abc.c2.kafka.eu-west-1.amazonaws.com:9098]\n  SASL: {mechanism: AWS_MSK_IAM}\n  aws: {profile: data-prod}\n",
        ))
        .unwrap();
        assert_eq!(s.security_protocol, SecurityProtocol::SaslSsl);
        let Some(SaslSpec::AwsMskIam(a)) = s.sasl else {
            panic!("expected MSK IAM")
        };
        assert_eq!(a.profile.as_deref(), Some("data-prod"));
        assert_eq!(a.region.as_deref(), Some("eu-west-1"));

        // Configured region wins over the hostname.
        let s = spec(&one(
            "  brokers: [b-1.x.kafka.eu-west-1.amazonaws.com:9098]\n  SASL: {mechanism: AWS_MSK_IAM}\n  aws: {region: us-east-2}\n",
        ))
        .unwrap();
        let Some(SaslSpec::AwsMskIam(a)) = s.sasl else {
            panic!()
        };
        assert_eq!(a.region.as_deref(), Some("us-east-2"));

        assert!(spec(&one(
            "  brokers: [x]\n  security-protocol: SASL_PLAINTEXT\n  SASL: {mechanism: AWS_MSK_IAM}\n"
        ))
        .is_err());
    }

    #[test]
    fn msk_region_from_hostnames() {
        let cases = [
            (
                "b-1.orders.abc123.c2.kafka.eu-west-1.amazonaws.com:9098",
                Some("eu-west-1"),
            ),
            (
                "b-2-public.orders.abc.c3.kafka.us-east-1.amazonaws.com:9198",
                Some("us-east-1"),
            ),
            (
                "boot-abc.c2.kafka-serverless.ap-southeast-2.amazonaws.com:9098",
                Some("ap-southeast-2"),
            ),
            (
                "b-1.x.y.c1.kafka.cn-north-1.amazonaws.com.cn:9098",
                Some("cn-north-1"),
            ),
            ("localhost:9092", None),
            ("pkc-abc.eu-central-1.aws.confluent.cloud:9092", None),
            ("kafka.example.amazonaws.com", None),
        ];
        for (host, want) in cases {
            assert_eq!(msk_region(host).as_deref(), want, "{host}");
        }
    }

    #[test]
    fn mtls_with_sasl_ssl() {
        let s = spec(&one(
            "  brokers: [x:9093]\n  security-protocol: SASL_SSL\n  SASL: {mechanism: SCRAM-SHA-256, username: u, password: p}\n  TLS: {cafile: /ca.pem, clientfile: /c.pem, clientkeyfile: /c.key}\n",
        ))
        .unwrap();
        let t = s.tls.unwrap();
        assert_eq!(t.client_cert_file.as_deref(), Some("/c.pem"), "audit S3");
        assert_eq!(t.client_key_file.as_deref(), Some("/c.key"));
        assert!(spec(&one("  brokers: [x]\n  TLS: {clientfile: /c.pem}\n")).is_err());
    }

    #[test]
    fn k8s_secret_tls_references_stay_in_memory() {
        let tls = "  brokers: [x:9093]\n  security-protocol: SSL\n  via: k8s://c/ns\n  TLS: {cafile: 'k8s-secret:ns/ca#ca.crt', clientfile: 'k8s-secret:ns/u#user.crt', clientkeyfile: 'k8s-secret:ns/u#user.key'}\n";
        let p = Profile::select(&cfg(&one(tls)), &Overrides::default()).unwrap();
        // Valid without contacting the cluster.
        p.validate().unwrap();
        // Mixing a file and a reference is ambiguous.
        let mixed = one(
            "  brokers: [x:9093]\n  security-protocol: SSL\n  TLS: {clientfile: 'k8s-secret:ns/u#user.crt', clientkeyfile: /key.pem}\n",
        );
        let err = Profile::select(&cfg(&mixed), &Overrides::default())
            .unwrap()
            .connect_spec()
            .unwrap_err();
        assert!(err.to_string().contains("both be files or both"), "{err}");
        // A malformed reference is reported before any cluster is contacted.
        let bad = one(
            "  brokers: [x:9093]\n  security-protocol: SSL\n  TLS: {cafile: 'k8s-secret:oops'}\n",
        );
        let err = Profile::select(&cfg(&bad), &Overrides::default())
            .unwrap()
            .connect_spec()
            .unwrap_err();
        assert!(
            err.to_string()
                .contains("k8s-secret:<namespace>/<name>#<key>"),
            "{err}"
        );
    }

    #[test]
    fn validate_does_not_resolve_secrets() {
        let c = cfg(&one(
            "  brokers: [x]\n  SASL: {mechanism: PLAIN, username: u, password: 'cmd:exit 1'}\n",
        ));
        let p = Profile::select(&c, &Overrides::default()).unwrap();
        p.validate().unwrap();
        assert!(p.connect_spec().is_err());
        let bad = cfg(&one("  brokers: [x]\n  SASL: {mechanism: GSSAPI}\n"));
        let err = Profile::select(&bad, &Overrides::default())
            .unwrap()
            .validate()
            .unwrap_err();
        assert!(err.to_string().contains("GSSAPI"));
    }

    #[test]
    fn via_from_config_and_flag() {
        let yaml = "current-cluster: a\nclusters: [{name: a, brokers: [kafka-0.kafka.ns.svc:9092], via: 'k8s://kind-dev/ns'}]";
        let p = Profile::select(&cfg(yaml), &Overrides::default()).unwrap();
        assert_eq!(
            p.via().unwrap(),
            Some(Via::K8s {
                context: Some("kind-dev".into()),
                namespace: Some("ns".into())
            })
        );
        assert!(p.connect_spec().unwrap().proxy.is_none());

        let direct = Overrides {
            via: Some("direct".into()),
            ..Default::default()
        };
        assert_eq!(
            Profile::select(&cfg(yaml), &direct).unwrap().via().unwrap(),
            None
        );

        let bad = Overrides {
            via: Some("http://x".into()),
            ..Default::default()
        };
        let err = Profile::select(&cfg(yaml), &bad)
            .unwrap()
            .connect_spec()
            .unwrap_err();
        assert!(err.to_string().contains("invalid via"), "{err}");
    }
}
