//! Schema Registry settings of a cluster profile (RFC 0005).

use std::path::PathBuf;
use std::sync::Arc;

use kaf_codec::registry::{RegistryAuth, RegistryClient, RegistryConfig, RegistryTls};
use kaf_codec::{EncoderOptions, SubjectStrategy};

use crate::profile::{Profile, ProfileError};
use crate::secret;

impl Profile {
    /// Registry connection settings with secrets resolved, or `None` when the
    /// cluster has no `schema-registry-url`.
    pub fn schema_registry_config(&self) -> Result<Option<RegistryConfig>, ProfileError> {
        let c = &self.cluster;
        if c.schema_registry_url.trim().is_empty() {
            return Ok(None);
        }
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
        let block = c.schema_registry.clone().unwrap_or_default();
        let mut cfg = RegistryConfig::new(&c.schema_registry_url);
        if let Some(ctx) = &block.context {
            cfg.context = kaf_codec::subject::normalize_context(ctx);
        }
        let creds = c.schema_registry_credentials.as_ref();
        cfg.auth = match block
            .auth
            .as_deref()
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            None | Some("basic") => match creds {
                Some(cr) if !cr.username.is_empty() => RegistryAuth::Basic {
                    username: cr.username.clone(),
                    password: secret(&cr.password)?,
                },
                Some(_) => {
                    return Err(invalid(
                        "schema-registry-credentials needs a username".into(),
                    ));
                }
                None if block.auth.is_some() => {
                    return Err(invalid(
                        "schema-registry.auth is basic but schema-registry-credentials is missing"
                            .into(),
                    ));
                }
                None => RegistryAuth::None,
            },
            Some("bearer") => {
                let token = block
                    .token
                    .as_deref()
                    .or(creds.map(|c| c.password.as_str()))
                    .filter(|t| !t.is_empty())
                    .ok_or_else(|| {
                        invalid("schema-registry.auth bearer needs schema-registry.token".into())
                    })?;
                RegistryAuth::Bearer {
                    token: secret(token)?,
                    logical_cluster: block.logical_cluster.clone(),
                    identity_pool: block.identity_pool.clone(),
                }
            }
            Some("oauth") => {
                return Err(invalid(
                    "schema-registry.auth oauth (client credentials) is not implemented yet; use bearer with a token, or basic".into(),
                ));
            }
            Some(other) => {
                return Err(invalid(format!(
                    "unknown schema-registry.auth {other:?}; expected basic, bearer or oauth"
                )));
            }
        };
        if let Some(t) = &block.tls {
            let opt = |s: &str| (!s.is_empty()).then(|| PathBuf::from(s));
            cfg.tls = RegistryTls {
                ca_file: opt(&t.cafile),
                cert_file: opt(&t.clientfile),
                key_file: opt(&t.clientkeyfile),
                insecure: t.insecure,
            };
        }
        Ok(Some(cfg))
    }

    /// A registry client, or `None` when none is configured.
    pub fn schema_registry(&self) -> Result<Option<Arc<RegistryClient>>, ProfileError> {
        match self.schema_registry_config()? {
            None => Ok(None),
            Some(cfg) => RegistryClient::new(cfg)
                .map(|c| Some(Arc::new(c)))
                .map_err(|e| ProfileError::Invalid {
                    cluster: self.display_name().to_string(),
                    message: e.to_string(),
                }),
        }
    }

    /// Encoder defaults from the cluster config (subject strategy, context).
    pub fn encoder_options(&self) -> Result<EncoderOptions, ProfileError> {
        let block = self.cluster.schema_registry.clone().unwrap_or_default();
        let strategy = match &block.subject_strategy {
            Some(s) => s
                .parse::<SubjectStrategy>()
                .map_err(|message| ProfileError::Invalid {
                    cluster: self.display_name().to_string(),
                    message: format!("schema-registry.subject-strategy: {message}"),
                })?,
            None => SubjectStrategy::Topic,
        };
        Ok(EncoderOptions {
            strategy,
            context: block.context.clone(),
            ..Default::default()
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::config::Config;
    use crate::profile::{Overrides, Profile};
    use kaf_codec::RegistryAuth;

    fn profile(yaml: &str, o: &Overrides) -> Profile {
        Profile::select(&Config::parse(yaml).unwrap(), o).unwrap()
    }

    #[test]
    fn none_without_url_and_override_wins() {
        let p = profile("", &Overrides::default());
        assert!(p.schema_registry_config().unwrap().is_none());
        let o = Overrides {
            schema_registry: Some("http://sr:8081".into()),
            ..Default::default()
        };
        let cfg = profile("", &o).schema_registry_config().unwrap().unwrap();
        assert_eq!(cfg.urls, ["http://sr:8081"]);
        assert!(matches!(cfg.auth, RegistryAuth::None));
    }

    #[test]
    fn kaf_0_2_credentials_are_basic_auth() {
        let p = profile(
            "current-cluster: a\nclusters: [{name: a, brokers: [x], schema-registry-url: 'https://sr', schema-registry-credentials: {username: u, password: p}}]",
            &Overrides::default(),
        );
        let cfg = p.schema_registry_config().unwrap().unwrap();
        assert!(
            matches!(cfg.auth, RegistryAuth::Basic { ref username, ref password } if username == "u" && password == "p")
        );
        assert_eq!(cfg.context, ".");
    }

    #[test]
    fn block_bearer_context_tls_strategy() {
        let p = profile(
            "current-cluster: a\nclusters: [{name: a, brokers: [x], schema-registry-url: 'https://sr',
              schema-registry: {context: billing, auth: bearer, token: t0k, logical-cluster: lsrc-1,
                                tls: {cafile: /ca.pem}, subject-strategy: record}}]",
            &Overrides::default(),
        );
        let cfg = p.schema_registry_config().unwrap().unwrap();
        assert_eq!(cfg.context, ".billing");
        assert!(
            matches!(cfg.auth, RegistryAuth::Bearer { ref token, ref logical_cluster, .. }
            if token == "t0k" && logical_cluster.as_deref() == Some("lsrc-1"))
        );
        assert_eq!(cfg.tls.ca_file.unwrap().to_str(), Some("/ca.pem"));
        assert_eq!(
            p.encoder_options().unwrap().strategy,
            kaf_codec::SubjectStrategy::Record
        );
    }

    #[test]
    fn invalid_auth_settings() {
        for yaml in [
            "current-cluster: a\nclusters: [{name: a, brokers: [x], schema-registry-url: 'http://sr', schema-registry: {auth: oauth}}]",
            "current-cluster: a\nclusters: [{name: a, brokers: [x], schema-registry-url: 'http://sr', schema-registry: {auth: bearer}}]",
            "current-cluster: a\nclusters: [{name: a, brokers: [x], schema-registry-url: 'http://sr', schema-registry: {auth: magic}}]",
            "current-cluster: a\nclusters: [{name: a, brokers: [x], schema-registry-url: 'http://sr', schema-registry: {auth: basic}}]",
        ] {
            assert!(
                profile(yaml, &Overrides::default())
                    .schema_registry_config()
                    .is_err(),
                "{yaml}"
            );
        }
    }
}
