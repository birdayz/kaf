//! Schema Registry settings of a cluster profile (RFC 0005).

use std::path::PathBuf;
use std::sync::Arc;

use kaf_codec::registry::{
    OAuthConfig, RegistryAuth, RegistryClient, RegistryConfig, RegistryProxy, RegistryTls,
};
use kaf_codec::{EncoderOptions, SubjectStrategy};
use serde_json::{Value, json};

use crate::profile::{Profile, ProfileError};
use crate::secret;
use crate::via::Route;

/// Confluent may return decrypted property values to an authorized caller.
/// Keep values marked sensitive out of the frontend models and output, without
/// modifying the registry cache or the serialized backup used by import.
pub fn display_metadata(metadata: &Value) -> Value {
    let mut out = json!({});
    if let Some(tags) = metadata.get("tags").and_then(Value::as_object) {
        out["tags"] = Value::Object(tags.clone());
    }
    if let Some(properties) = metadata.get("properties").and_then(Value::as_object) {
        let sensitive = metadata.get("sensitive");
        let names = sensitive.and_then(Value::as_array).and_then(|names| {
            names
                .iter()
                .map(Value::as_str)
                .collect::<Option<std::collections::HashSet<_>>>()
        });
        let mut visible = json!({});
        for (key, value) in properties {
            let private =
                sensitive.is_some() && names.as_ref().is_none_or(|s| s.contains(key.as_str()));
            visible[key] = if private || !value.is_string() {
                json!("<redacted>")
            } else {
                value.clone()
            };
        }
        out["properties"] = visible;
    }
    out
}

/// Show what rules apply without copying expressions, parameters, actions or
/// documentation (which may contain secrets) into UI state or diagnostics.
pub fn display_rules(rules: &Value) -> Value {
    let mut out = json!({});
    for group in ["domainRules", "migrationRules", "encodingRules"] {
        if let Some(list) = rules.get(group).and_then(Value::as_array) {
            out[group] = Value::Array(
                list.iter()
                    .map(|rule| {
                        let mut summary = json!({});
                        for key in ["name", "kind", "type", "mode", "tags", "disabled"] {
                            if let Some(value) = rule.get(key) {
                                summary[key] = value.clone();
                            }
                        }
                        summary
                    })
                    .collect(),
            );
        }
    }
    out
}

impl Profile {
    fn registry_context(&self) -> Result<Option<String>, ProfileError> {
        self.cluster
            .schema_registry
            .as_ref()
            .and_then(|block| block.context.as_deref())
            .map(kaf_codec::subject::parse_context)
            .transpose()
            .map_err(|message| ProfileError::Invalid {
                cluster: self.display_name().to_string(),
                message: format!("schema-registry.context: {message}"),
            })
    }

    /// Registry connection settings with secrets resolved, or `None` when the
    /// cluster has no `schema-registry-url`.
    pub fn schema_registry_config(&self) -> Result<Option<RegistryConfig>, ProfileError> {
        self.schema_registry_config_via(None)
    }

    /// [`Profile::schema_registry_config`] reaching the registry through
    /// `route` (the cluster's `via` tunnel, RFC 0007), if given.
    pub fn schema_registry_config_via(
        &self,
        route: Option<&Route>,
    ) -> Result<Option<RegistryConfig>, ProfileError> {
        self.registry_settings(route, secret::resolve_in)
    }

    fn registry_settings(
        &self,
        route: Option<&Route>,
        resolve: impl Fn(&str, Option<&str>) -> Result<String, secret::SecretError>,
    ) -> Result<Option<RegistryConfig>, ProfileError> {
        let c = &self.cluster;
        if c.schema_registry_url.trim().is_empty() {
            return Ok(None);
        }
        let invalid = |message: String| ProfileError::Invalid {
            cluster: self.display_name().to_string(),
            message,
        };
        // k8s-secret: references are read in the tunnel's kube context, like the
        // Kafka secrets and the CA, never the current one.
        let kube_context = self
            .via()?
            .and_then(|v| v.kube_context().map(str::to_string));
        let secret = |v: &str| {
            resolve(v, kube_context.as_deref()).map_err(|source| ProfileError::Secret {
                cluster: self.display_name().to_string(),
                source,
            })
        };
        let block = c.schema_registry.clone().unwrap_or_default();
        let mut cfg = RegistryConfig::new(&c.schema_registry_url);
        cfg.proxy = route.and_then(Route::proxy).map(|p| RegistryProxy {
            address: p.address,
            credentials: p.credentials,
        });
        if let Some(ctx) = self.registry_context()? {
            cfg.context = ctx;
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
                if secret::provider_reference(token).is_some() {
                    let source = self.token_source(token)?;
                    RegistryAuth::BearerSource(kaf_codec::BearerSource::new(move || {
                        let source = std::sync::Arc::clone(&source);
                        Box::pin(async move {
                            source
                                .token()
                                .await
                                .map(|t| t.secret().to_string())
                                .map_err(|e| e.0)
                        })
                    }))
                } else {
                    RegistryAuth::Bearer {
                        token: secret(token)?,
                        logical_cluster: block.logical_cluster.clone(),
                        identity_pool: block.identity_pool.clone(),
                    }
                }
            }
            Some("oauth") => {
                let need = |v: &Option<String>, key: &str| {
                    v.as_deref()
                        .filter(|s| !s.is_empty())
                        .map(str::to_string)
                        .ok_or_else(|| {
                            invalid(format!(
                                "schema-registry.auth oauth needs schema-registry.{key}"
                            ))
                        })
                };
                let token_url = need(&block.token_url, "token-url")?;
                if !token_url.starts_with("http://") && !token_url.starts_with("https://") {
                    return Err(invalid(
                        "schema-registry.token-url must start with http:// or https://".into(),
                    ));
                }
                RegistryAuth::OAuth(OAuthConfig {
                    token_url,
                    client_id: need(&block.client_id, "client-id")?,
                    client_secret: secret(&need(&block.client_secret, "client-secret")?)?,
                    scope: block.scope.clone().filter(|s| !s.is_empty()),
                    logical_cluster: block.logical_cluster.clone(),
                    identity_pool: block.identity_pool.clone(),
                })
            }
            Some(other) => {
                return Err(invalid(format!(
                    "unknown schema-registry.auth {other:?}; expected basic, bearer or oauth"
                )));
            }
        };
        if let Some(t) = &block.tls {
            let opt = |s: &str| (!s.is_empty()).then(|| PathBuf::from(s));
            // A k8s-secret: CA is read into memory in the tunnel's kube context.
            let ca_pem =
                secret::read_pem(&t.cafile, kube_context.as_deref()).map_err(|source| {
                    ProfileError::Secret {
                        cluster: self.display_name().to_string(),
                        source,
                    }
                })?;
            cfg.tls = RegistryTls {
                ca_file: if ca_pem.is_some() {
                    None
                } else {
                    opt(&t.cafile)
                },
                ca_pem,
                cert_file: opt(&t.clientfile),
                key_file: opt(&t.clientkeyfile),
                insecure: t.insecure,
            };
        }
        Ok(Some(cfg))
    }

    /// A registry client, or `None` when none is configured.
    pub fn schema_registry(&self) -> Result<Option<Arc<RegistryClient>>, ProfileError> {
        self.schema_registry_via(None)
    }

    /// [`Profile::schema_registry`] through the cluster's tunnel (`route`).
    pub fn schema_registry_via(
        &self,
        route: Option<&Route>,
    ) -> Result<Option<Arc<RegistryClient>>, ProfileError> {
        match self.schema_registry_config_via(route)? {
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
            context: self.registry_context()?,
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
    fn displays_only_public_contract_data() {
        use super::{display_metadata, display_rules, json};
        let mut metadata = json!({"tags":{"record.address":["HOME"]},
            "sensitive":["api"], "properties":{"api":"private", "owner":"shop"}, "extra":"private"});
        assert_eq!(
            display_metadata(&metadata),
            json!({"tags":{"record.address":["HOME"]},
            "properties":{"api":"<redacted>", "owner":"shop"}})
        );
        assert_eq!(metadata["properties"]["api"], "private");
        metadata["sensitive"] = json!([true]);
        assert_eq!(
            display_metadata(&metadata)["properties"]["owner"],
            "<redacted>"
        );
        let rules = json!({"domainRules":[{"type":"ENCRYPT","tags":["HOME"],"params":{"key":"private"}}],
            "migrationRules":[{"name":"upgrade","expr":"private"}], "encodingRules":[{"disabled":true,"doc":"private"}]});
        assert_eq!(
            display_rules(&rules),
            json!({"domainRules":[{"type":"ENCRYPT","tags":["HOME"]}],
            "migrationRules":[{"name":"upgrade"}], "encodingRules":[{"disabled":true}]})
        );
    }

    /// Check all auth paths without accessing a developer's real kubeconfig.
    #[test]
    fn k8s_secrets_are_read_in_the_via_context() {
        let secret = "k8s-secret:ns/sr#password";
        for auth in [
            format!("schema-registry-credentials: {{username: u, password: '{secret}'}}"),
            format!("schema-registry: {{auth: bearer, token: '{secret}'}}"),
            format!(
                "schema-registry: {{auth: oauth, token-url: 'https://idp/t', client-id: c, client-secret: '{secret}'}}"
            ),
        ] {
            let p = profile(
                &format!(
                    "current-cluster: a\nclusters: [{{name: a, brokers: [x], via: 'k8s://chosen/ns', schema-registry-url: 'https://sr', {auth}}}]"
                ),
                &Overrides::default(),
            );
            let calls = std::cell::Cell::new(0);
            p.registry_settings(None, |reference, context| {
                assert_eq!(reference, secret);
                assert_eq!(context, Some("chosen"));
                calls.set(calls.get() + 1);
                Ok("resolved".into())
            })
            .unwrap()
            .unwrap();
            assert_eq!(calls.get(), 1, "{auth}");
        }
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
    fn registry_and_encoder_reject_ambiguous_configured_contexts() {
        for raw in [
            "",
            " ",
            " .billing",
            ".billing ",
            ":. :",
            ":..billing:",
            ":.billing :",
            ":billing:",
        ] {
            let p = profile(
                &format!(
                    "current-cluster: a\nclusters: [{{name: a, brokers: [x], schema-registry-url: 'https://sr', schema-registry: {{context: '{raw}'}}}}]"
                ),
                &Overrides::default(),
            );
            assert!(
                p.schema_registry_config()
                    .unwrap_err()
                    .to_string()
                    .contains("schema-registry.context")
            );
            assert!(p.encoder_options().is_err());
        }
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
    fn oauth_client_credentials() {
        let p = profile(
            "current-cluster: a\nclusters: [{name: a, brokers: [x], schema-registry-url: 'https://sr',
              schema-registry: {auth: oauth, client-id: cid, client-secret: 'env:KAF_TEST_SURELY_UNSET_SR', token-url: 'https://idp/token',
                                scope: 'sr', logical-cluster: lsrc-1, identity-pool: pool-1}}]",
            &Overrides::default(),
        );
        // Secret references are resolved when the config is built.
        assert!(p.schema_registry_config().is_err());
        let p = profile(
            "current-cluster: a\nclusters: [{name: a, brokers: [x], schema-registry-url: 'https://sr',
              schema-registry: {auth: oauth, client-id: cid, client-secret: s3, token-url: 'https://idp/token',
                                scope: 'sr', logical-cluster: lsrc-1, identity-pool: pool-1}}]",
            &Overrides::default(),
        );
        let cfg = p.schema_registry_config().unwrap().unwrap();
        match cfg.auth {
            RegistryAuth::OAuth(o) => {
                assert_eq!(
                    (o.client_id.as_str(), o.client_secret.as_str()),
                    ("cid", "s3")
                );
                assert_eq!(o.token_url, "https://idp/token");
                assert_eq!(o.scope.as_deref(), Some("sr"));
                assert_eq!(o.identity_pool.as_deref(), Some("pool-1"));
            }
            other => panic!("{other:?}"),
        }
        assert!(!format!("{:?}", RegistryAuth::None).contains("s3"));
    }

    #[test]
    fn invalid_token_url_is_not_echoed() {
        let p = profile(
            "current-cluster: a\nclusters: [{name: a, brokers: [x], schema-registry-url: 'https://sr', schema-registry: {auth: oauth, token-url: 'https//idp?key=hidden'}}]",
            &Overrides::default(),
        );
        let err = p.schema_registry_config().unwrap_err().to_string();
        assert!(
            err.contains("token-url") && !err.contains("hidden"),
            "{err}"
        );
    }

    #[test]
    fn invalid_auth_settings() {
        for yaml in [
            "current-cluster: a\nclusters: [{name: a, brokers: [x], schema-registry-url: 'http://sr', schema-registry: {auth: oauth}}]",
            "current-cluster: a\nclusters: [{name: a, brokers: [x], schema-registry-url: 'http://sr', schema-registry: {auth: oauth, client-id: c, client-secret: s, token-url: 'ftp://t'}}]",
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
