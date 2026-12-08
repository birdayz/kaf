//! Mapping [`ConnectSpec`] security settings to the engine's auth config.

use krafka::auth::oidc::{ClientCredentials, OidcTokenProvider};
use krafka::auth::{AuthConfig, OAuthBearerToken, TlsConfig};

use crate::{
    AwsIamSpec, ConnectSpec, Error, OidcSpec, Result, SaslSpec, SecurityProtocol, TlsSpec,
};

/// Builds the engine auth config. Async because AWS credential sources are
/// loaded once up front (profiles, SSO cache).
pub(crate) async fn auth_config(spec: &ConnectSpec) -> Result<AuthConfig> {
    // TLS settings, including client certificates, apply to SASL_SSL as well
    // as SSL: mTLS and SASL together (audit S3).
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
        Some(SaslSpec::OAuthBearerToken { token, extensions }) => {
            let token = extensions
                .iter()
                .fold(OAuthBearerToken::new(token.clone()), |t, (k, v)| {
                    t.with_extension(k.clone(), v.clone())
                });
            Some(AuthConfig::sasl_oauthbearer_token(token))
        }
        Some(SaslSpec::OAuthBearerOidc(o)) => Some(oidc_auth(o, spec)?),
        Some(SaslSpec::AwsMskIam(a)) => {
            if spec.security_protocol != SecurityProtocol::SaslSsl {
                return Err(Error::Config(
                    "AWS_MSK_IAM needs security-protocol SASL_SSL".into(),
                ));
            }
            Some(msk_iam_auth(a).await?)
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
    match (&t.ca_pem, &t.ca_file) {
        (Some(pem), _) => c = c.with_ca_cert_pem(pem.clone()),
        (None, Some(ca)) => c = c.with_ca_cert(ca.clone()),
        (None, None) => c = c.with_native_roots(),
    }
    match (&t.client_identity, &t.client_cert_file, &t.client_key_file) {
        (Some(id), _, _) => {
            c = c.with_client_cert_pem(id.cert_chain.clone(), id.key_pem().to_vec());
        }
        (None, Some(cert), Some(key)) => c = c.with_client_cert(cert.clone(), key.clone()),
        (None, None, None) => {}
        _ => {
            return Err(Error::Config(
                "TLS client authentication needs both clientfile and clientkeyfile".into(),
            ));
        }
    }
    Ok(c)
}

/// OAUTHBEARER with the client credentials grant. krafka caches the token and
/// fetches a new one before it expires; every connection authenticates with a
/// fresh token, and brokers re-authenticate sessions (KIP-368) (audit S4).
fn oidc_auth(o: &OidcSpec, spec: &ConnectSpec) -> Result<AuthConfig> {
    let config_err = |m: String| Error::Config(format!("OAUTHBEARER: {m}"));
    if o.token_url.is_empty() || o.client_id.is_empty() {
        return Err(config_err(
            "client credentials need tokenURL, clientID and clientSecret".into(),
        ));
    }
    let mut b = OidcTokenProvider::builder(o.token_url.clone())
        .credentials(ClientCredentials::secret(
            o.client_id.clone(),
            o.client_secret.clone(),
        ))
        .request_timeout(spec.timeout.min(OIDC_REQUEST_TIMEOUT))
        .native_roots();
    if !o.scopes.is_empty() {
        b = b.scope(o.scopes.join(" "));
    }
    for (k, v) in &o.extensions {
        b = b.sasl_extension(k.clone(), v.clone());
    }
    let provider = b
        .build()
        .map_err(|e| config_err(format!("invalid token endpoint settings: {e}")))?;
    Ok(AuthConfig::sasl_oauthbearer_provider(provider))
}

const OIDC_REQUEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(10);

#[cfg(feature = "aws")]
async fn msk_iam_auth(a: &AwsIamSpec) -> Result<AuthConfig> {
    crate::aws::msk_iam_auth(a).await
}

/// Without the `aws` feature: static credentials from `AWS_ACCESS_KEY_ID`,
/// `AWS_SECRET_ACCESS_KEY` and `AWS_SESSION_TOKEN`, read per connection.
#[cfg(not(feature = "aws"))]
async fn msk_iam_auth(a: &AwsIamSpec) -> Result<AuthConfig> {
    use krafka::auth::AwsMskIamCredentials;

    if let Some(p) = &a.profile {
        return Err(Error::Config(format!(
            "AWS profile {p:?} needs kaf built with the \"aws\" feature; \
             without it, set AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY"
        )));
    }
    let region = a
        .region
        .clone()
        .or_else(|| std::env::var("AWS_REGION").ok())
        .or_else(|| std::env::var("AWS_DEFAULT_REGION").ok())
        .ok_or_else(|| {
            Error::Config(
                "cannot determine the AWS region for AWS_MSK_IAM; set `aws: {region: ...}` \
                 in the cluster config or AWS_REGION"
                    .into(),
            )
        })?;
    Ok(AuthConfig::aws_msk_iam_provider(move || {
        let region = region.clone();
        async move { AwsMskIamCredentials::from_env_with_region(region) }
    }))
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use krafka::auth::SaslMechanism;

    use super::*;

    fn spec(
        protocol: SecurityProtocol,
        sasl: Option<SaslSpec>,
        tls: Option<TlsSpec>,
    ) -> ConnectSpec {
        ConnectSpec {
            bootstrap: vec!["b:9092".into()],
            client_id: "kaf-test".into(),
            security_protocol: protocol,
            tls,
            sasl,
            timeout: Duration::from_secs(5),
            proxy: None,
        }
    }

    #[tokio::test]
    async fn mtls_and_sasl_together() {
        // audit S3: client certificates are used with SASL_SSL.
        let tls = TlsSpec {
            ca_file: Some("/ca.pem".into()),
            client_cert_file: Some("/client.pem".into()),
            client_key_file: Some("/client.key".into()),
            ..Default::default()
        };
        let auth = auth_config(&spec(
            SecurityProtocol::SaslSsl,
            Some(SaslSpec::ScramSha512 {
                username: "u".into(),
                password: "p".into(),
            }),
            Some(tls),
        ))
        .await
        .unwrap();
        assert_eq!(
            auth.security_protocol(),
            &krafka::auth::SecurityProtocol::SaslSsl
        );
        assert_eq!(auth.sasl_mechanism(), Some(&SaslMechanism::ScramSha512));
        let t = auth.tls_config().unwrap();
        assert_eq!(t.client_cert_path(), Some("/client.pem"));
        assert_eq!(t.client_key_path(), Some("/client.key"));
        assert_eq!(t.ca_cert_path(), Some("/ca.pem"));
    }

    #[tokio::test]
    async fn in_memory_pem_replaces_files() {
        let tls = TlsSpec {
            ca_pem: Some(b"CA PEM".to_vec()),
            client_identity: Some(crate::PemIdentity::new(b"CERT".to_vec(), b"KEY".to_vec())),
            ..Default::default()
        };
        let auth = auth_config(&spec(SecurityProtocol::Ssl, None, Some(tls.clone())))
            .await
            .unwrap();
        let t = auth.tls_config().unwrap();
        assert_eq!(t.ca_cert_path(), None);
        assert_eq!(t.client_cert_path(), None, "no file involved");
        // The key never appears in debug output.
        assert!(!format!("{tls:?}").contains("KEY"), "{tls:?}");
    }

    #[tokio::test]
    async fn half_a_client_certificate_is_rejected() {
        let tls = TlsSpec {
            client_cert_file: Some("/client.pem".into()),
            ..Default::default()
        };
        assert!(
            auth_config(&spec(SecurityProtocol::Ssl, None, Some(tls)))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn oauth_client_credentials_use_a_token_provider() {
        let o = OidcSpec {
            token_url: "https://idp.example.com/oauth2/token".into(),
            client_id: "id".into(),
            client_secret: "secret".into(),
            scopes: vec!["a".into(), "b".into()],
            extensions: vec![("logicalCluster".into(), "lkc-1".into())],
        };
        let auth = auth_config(&spec(
            SecurityProtocol::SaslSsl,
            Some(SaslSpec::OAuthBearerOidc(o)),
            None,
        ))
        .await
        .unwrap();
        assert_eq!(auth.sasl_mechanism(), Some(&SaslMechanism::OAuthBearer));
        assert!(
            auth.oauthbearer_token().is_none(),
            "token comes from the provider"
        );
        assert!(auth.requires_tls());
    }

    #[tokio::test]
    async fn oauth_rejects_plain_http_and_missing_fields() {
        for url in ["http://idp/token", "https//typo/token", ""] {
            let o = OidcSpec {
                token_url: url.into(),
                client_id: "id".into(),
                client_secret: "s".into(),
                ..Default::default()
            };
            let r = auth_config(&spec(
                SecurityProtocol::SaslSsl,
                Some(SaslSpec::OAuthBearerOidc(o)),
                None,
            ))
            .await;
            assert!(matches!(r, Err(Error::Config(_))), "{url}");
        }
    }

    #[tokio::test]
    async fn static_oauth_token_with_extensions() {
        let auth = auth_config(&spec(
            SecurityProtocol::SaslPlaintext,
            Some(SaslSpec::OAuthBearerToken {
                token: "t0k".into(),
                extensions: vec![("logicalCluster".into(), "lkc-1".into())],
            }),
            None,
        ))
        .await
        .unwrap();
        assert!(auth.oauthbearer_token().is_some());
        assert!(!auth.requires_tls());
    }

    #[tokio::test]
    async fn msk_iam_requires_sasl_ssl() {
        let r = auth_config(&spec(
            SecurityProtocol::SaslPlaintext,
            Some(SaslSpec::AwsMskIam(AwsIamSpec::default())),
            None,
        ))
        .await;
        assert!(matches!(r, Err(Error::Config(_))));
    }

    #[tokio::test]
    async fn msk_iam_with_region_builds_a_provider() {
        // No credentials are loaded until a connection needs them.
        let auth = auth_config(&spec(
            SecurityProtocol::SaslSsl,
            Some(SaslSpec::AwsMskIam(AwsIamSpec {
                profile: None,
                region: Some("eu-west-1".into()),
            })),
            None,
        ))
        .await
        .unwrap();
        assert_eq!(auth.sasl_mechanism(), Some(&SaslMechanism::AwsMskIam));
        assert!(auth.requires_tls());
        assert!(auth.tls_config().unwrap().use_native_roots());
    }
}
