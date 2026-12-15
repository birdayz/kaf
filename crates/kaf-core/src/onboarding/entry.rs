//! Entries from explicit settings: auth flags (`config add-cluster`,
//! `config add generic`) and a client.properties file with overrides
//! (`config add confluent --from`).

use crate::config::{Aws, Cluster, Sasl, Tls};

use super::{Imported, OnboardingError, Provider, from_properties, parse_properties};

/// Authentication settings as given on the command line; unset fields are
/// derived from the others.
#[derive(Clone, Default)]
pub struct AuthInput {
    pub security_protocol: Option<String>,
    pub sasl_mechanism: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub token: Option<String>,
    pub client_id: Option<String>,
    pub client_secret: Option<String>,
    pub token_url: Option<String>,
    /// OAuth audience of the client credentials token request.
    pub audience: Option<String>,
    pub scopes: Vec<String>,
    pub ca_file: Option<String>,
    pub client_cert: Option<String>,
    pub client_key: Option<String>,
    pub insecure: bool,
    pub aws_profile: Option<String>,
    pub aws_region: Option<String>,
}

impl std::fmt::Debug for AuthInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AuthInput")
            .field("security_protocol", &self.security_protocol)
            .field("sasl_mechanism", &self.sasl_mechanism)
            .field("username", &self.username)
            .field("client_id", &self.client_id)
            .finish_non_exhaustive()
    }
}

impl AuthInput {
    /// Applies the settings to a cluster entry.
    pub fn apply(self, c: &mut Cluster) {
        let tls = Tls {
            cafile: self.ca_file.unwrap_or_default(),
            clientfile: self.client_cert.unwrap_or_default(),
            clientkeyfile: self.client_key.unwrap_or_default(),
            insecure: self.insecure,
            ..Default::default()
        };
        if !tls.cafile.is_empty()
            || !tls.clientfile.is_empty()
            || !tls.clientkeyfile.is_empty()
            || tls.insecure
        {
            c.tls = Some(tls);
        }
        let aws = self.aws_profile.is_some() || self.aws_region.is_some();
        let oauth = self.client_id.is_some() || self.token_url.is_some() || self.token.is_some();
        let mechanism = match self.sasl_mechanism {
            Some(m) => Some(m.to_ascii_uppercase()),
            None if oauth => Some("OAUTHBEARER".into()),
            None if self.username.is_some() => Some("PLAIN".into()),
            None if aws => Some("AWS_MSK_IAM".into()),
            None => None,
        };
        if let Some(mechanism) = mechanism {
            c.sasl = Some(Sasl {
                mechanism,
                username: self.username.unwrap_or_default(),
                password: self.password.unwrap_or_default(),
                token: self.token.unwrap_or_default(),
                client_id: self.client_id.unwrap_or_default(),
                client_secret: self.client_secret.unwrap_or_default(),
                token_url: self.token_url.unwrap_or_default(),
                audience: self.audience.unwrap_or_default(),
                scopes: self.scopes,
                ..Default::default()
            });
        }
        if aws {
            c.aws = Some(Aws {
                profile: self.aws_profile,
                region: self.aws_region,
                ..Default::default()
            });
        }
        let msk_iam = c
            .sasl
            .as_ref()
            .is_some_and(|s| s.mechanism == "AWS_MSK_IAM");
        c.security_protocol = match self.security_protocol {
            Some(p) => p.to_ascii_uppercase(),
            // Written explicitly (RFC 0002), with the same inference as for
            // configs without it; MSK IAM only exists over TLS.
            None => match (c.sasl.is_some(), c.tls.is_some()) {
                (true, _) if msk_iam => "SASL_SSL",
                (true, true) => "SASL_SSL",
                (true, false) => "SASL_PLAINTEXT",
                (false, true) => "SSL",
                (false, false) => "",
            }
            .into(),
        };
    }
}

/// Settings that override a Confluent Cloud client.properties file, e.g. to
/// fill in its `{{ CLUSTER_API_KEY }}` placeholders.
#[derive(Clone, Default)]
pub struct ConfluentOverrides {
    pub bootstrap: Vec<String>,
    pub api_key: Option<String>,
    pub api_secret: Option<String>,
    pub sr_url: Option<String>,
    pub sr_api_key: Option<String>,
    pub sr_api_secret: Option<String>,
}

impl std::fmt::Debug for ConfluentOverrides {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConfluentOverrides")
            .field("bootstrap", &self.bootstrap)
            .field("sr_url", &self.sr_url)
            .finish_non_exhaustive()
    }
}

/// A Confluent Cloud entry from client.properties text, with `o` applied on top.
pub fn confluent_from_properties(
    name: &str,
    text: &str,
    o: ConfluentOverrides,
) -> Result<Imported, OnboardingError> {
    let Imported {
        cluster: mut c,
        warnings,
    } = from_properties(name, &parse_properties(text))?;
    c.provider = Some(Provider::Confluent.as_str().into());
    if !o.bootstrap.is_empty() {
        c.brokers = o.bootstrap;
    }
    if o.api_key.is_some() || o.api_secret.is_some() {
        let s = c.sasl.get_or_insert_with(|| Sasl {
            mechanism: "PLAIN".into(),
            ..Default::default()
        });
        if let Some(k) = o.api_key {
            s.username = k;
        }
        if let Some(v) = o.api_secret {
            s.password = v;
        }
        if c.security_protocol.is_empty() || c.security_protocol == "PLAINTEXT" {
            c.security_protocol = "SASL_SSL".into();
        }
    }
    if let Some(u) = o.sr_url {
        c.schema_registry_url = u;
    }
    if o.sr_api_key.is_some() || o.sr_api_secret.is_some() {
        let sr = c
            .schema_registry_credentials
            .get_or_insert_with(Default::default);
        if let Some(k) = o.sr_api_key {
            sr.username = k;
        }
        if let Some(v) = o.sr_api_secret {
            sr.password = v;
        }
    }
    Ok(Imported {
        cluster: c,
        warnings,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn applied(a: AuthInput) -> Cluster {
        let mut c = Cluster::default();
        a.apply(&mut c);
        c
    }

    #[test]
    fn auth_settings_derive_mechanism_and_protocol() {
        let some = |s: &str| Some(s.to_string());
        let c = applied(AuthInput::default());
        assert!(c.sasl.is_none() && c.tls.is_none() && c.security_protocol.is_empty());
        let c = applied(AuthInput {
            username: some("u"),
            ..Default::default()
        });
        assert_eq!(c.sasl.unwrap().mechanism, "PLAIN");
        assert_eq!(c.security_protocol, "SASL_PLAINTEXT");
        let c = applied(AuthInput {
            token_url: some("https://idp/token"),
            ca_file: some("/ca.pem"),
            ..Default::default()
        });
        assert_eq!(c.sasl.unwrap().mechanism, "OAUTHBEARER");
        assert_eq!(c.security_protocol, "SASL_SSL");
        let c = applied(AuthInput {
            aws_region: some("eu-west-1"),
            ..Default::default()
        });
        assert_eq!(c.sasl.unwrap().mechanism, "AWS_MSK_IAM");
        assert_eq!(c.security_protocol, "SASL_SSL");
        let c = applied(AuthInput {
            insecure: true,
            security_protocol: some("ssl"),
            ..Default::default()
        });
        assert!(c.tls.unwrap().insecure);
        assert_eq!(c.security_protocol, "SSL");
    }

    #[test]
    fn overrides_fill_in_a_properties_file() {
        let text = "bootstrap.servers=pkc-1.eu-central-1.aws.confluent.cloud:9092\nschema.registry.url=https://psrc-1\n";
        let i = confluent_from_properties(
            "prod",
            text,
            ConfluentOverrides {
                api_key: Some("K".into()),
                api_secret: Some("S".into()),
                sr_api_key: Some("SK".into()),
                ..Default::default()
            },
        )
        .unwrap();
        let c = i.cluster;
        assert_eq!(c.provider.as_deref(), Some("confluent"));
        assert_eq!(c.security_protocol, "SASL_SSL");
        let s = c.sasl.unwrap();
        assert_eq!(
            (
                s.mechanism.as_str(),
                s.username.as_str(),
                s.password.as_str()
            ),
            ("PLAIN", "K", "S")
        );
        assert_eq!(c.schema_registry_url, "https://psrc-1");
        assert_eq!(c.schema_registry_credentials.unwrap().username, "SK");
    }
}
