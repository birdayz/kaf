//! Mapping [`ConnectSpec`] security settings to the engine's auth config.

use krafka::auth::oidc::{ClientCredentials, OidcTokenProvider};
use krafka::auth::{AuthConfig, CredentialProvider, OAuthBearerToken, TlsConfig};
use krafka::error::KrafkaError;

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
        Some(SaslSpec::OAuthBearerProvider { source, extensions }) => {
            Some(provider_auth(source.clone(), extensions.clone()))
        }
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
    Ok(AuthConfig::sasl_oauthbearer_provider(oidc_provider(
        o,
        spec.timeout.min(OIDC_REQUEST_TIMEOUT),
        TokenEndpointTrust::NativeRoots,
    )?))
}

enum TokenEndpointTrust {
    NativeRoots,
    #[cfg(test)]
    CaPem(&'static [u8]),
}

fn oidc_provider(
    o: &OidcSpec,
    request_timeout: std::time::Duration,
    trust: TokenEndpointTrust,
) -> Result<impl CredentialProvider<OAuthBearerToken> + 'static> {
    let config_err = |m: String| Error::Config(format!("OAUTHBEARER: {m}"));
    if o.token_url.is_empty() || o.client_id.is_empty() {
        return Err(config_err(
            "client credentials need tokenURL, clientID and clientSecret".into(),
        ));
    }
    let b = oidc_builder(o, request_timeout);
    let b = match trust {
        TokenEndpointTrust::NativeRoots => b.native_roots(),
        #[cfg(test)]
        TokenEndpointTrust::CaPem(pem) => b.ca_cert_pem(pem),
    };
    // Neither builder nor runtime errors may carry the token URL (it can hold
    // userinfo or a query with credentials) or the provider's response detail.
    let provider = b.build().map_err(|e| {
        config_err(format!(
            "invalid token endpoint settings: {}",
            sanitize_oidc_error(e, &o.token_url)
        ))
    })?;
    Ok(sanitized(provider, o.token_url.clone()))
}

fn oidc_builder(
    o: &OidcSpec,
    request_timeout: std::time::Duration,
) -> krafka::auth::oidc::OidcTokenProviderBuilder {
    let mut b = OidcTokenProvider::builder(o.token_url.clone())
        .credentials(ClientCredentials::secret(
            o.client_id.clone(),
            o.client_secret.clone(),
        ))
        .request_timeout(request_timeout);
    if !o.scopes.is_empty() {
        b = b.scope(o.scopes.join(" "));
    }
    if let Some(audience) = o.audience.as_deref().filter(|a| !a.is_empty()) {
        b = b.form_parameter("audience", audience);
    }
    for (k, v) in &o.extensions {
        b = b.sasl_extension(k.clone(), v.clone());
    }
    b
}

/// OAUTHBEARER with a token from `source` per connection; the token's expiry
/// lets the engine refuse a stale one instead of retrying with it (audit S4).
fn provider_auth(
    source: std::sync::Arc<dyn crate::token::TokenSource>,
    extensions: Vec<(String, String)>,
) -> AuthConfig {
    AuthConfig::sasl_oauthbearer_provider(move || {
        let source = std::sync::Arc::clone(&source);
        let extensions = extensions.clone();
        async move { provider_token(source.as_ref(), &extensions).await }
    })
}

/// One connection's token: asked from `source` every time, with the
/// extensions and the expiry as krafka's epoch-ms lifetime.
async fn provider_token(
    source: &dyn crate::token::TokenSource,
    extensions: &[(String, String)],
) -> Result<OAuthBearerToken, KrafkaError> {
    let t = source.token().await.map_err(|e| KrafkaError::auth(e.0))?;
    let mut token = extensions
        .iter()
        .fold(OAuthBearerToken::new(t.secret()), |tok, (k, v)| {
            tok.with_extension(k.clone(), v.clone())
        });
    if let Some(exp) = t.expires_at {
        token = token.with_lifetime_ms(exp.as_millisecond());
    }
    Ok(token)
}

/// Wraps the token provider so every failure is rewritten by
/// [`sanitize_oidc_error`].
fn sanitized(
    provider: impl CredentialProvider<OAuthBearerToken> + 'static,
    token_url: String,
) -> impl CredentialProvider<OAuthBearerToken> {
    let provider = std::sync::Arc::new(provider);
    move || {
        let provider = std::sync::Arc::clone(&provider);
        let token_url = token_url.clone();
        async move {
            provider
                .credentials()
                .await
                .map_err(|e| sanitize_oidc_error(e, &token_url))
        }
    }
}

/// An actionable error for a failed OIDC token request that names no URL and
/// repeats no response body: the identity provider may reflect credentials in
/// error details. Keeps the kind of failure (HTTP status, timeout, transport,
/// TLS, bad response) and the host-level message of transport errors.
fn sanitize_oidc_error(e: KrafkaError, token_url: &str) -> KrafkaError {
    let text = match &e {
        KrafkaError::Auth { message, .. } | KrafkaError::Config { message } => message.clone(),
        KrafkaError::Timeout { .. } => {
            return KrafkaError::timeout("OAuth token request to the token endpoint");
        }
        other => other.to_string(),
    };
    if let Some(status) = http_status(&text) {
        let hint = match status {
            400 | 401 | 403 => {
                " (check clientID, clientSecret, scopes, tokenURL and, if required by the provider, audience)"
            }
            404 => " (check tokenURL)",
            _ => "",
        };
        return KrafkaError::auth(format!("token endpoint returned HTTP {status}{hint}"));
    }
    if text.contains("not a valid OAuth token response") {
        return KrafkaError::auth(
            "token endpoint returned a body that is not a valid OAuth token response \
             (is tokenURL an OAuth2 token endpoint?)",
        );
    }
    let text = scrub_urls(&text, token_url);
    match e {
        KrafkaError::Config { .. } => KrafkaError::config(text),
        KrafkaError::Network(io) => KrafkaError::network(std::io::Error::new(io.kind(), text)),
        _ => KrafkaError::auth(text),
    }
}

/// `NNN` of "... returned HTTP NNN ...".
fn http_status(text: &str) -> Option<u16> {
    let rest = text.split("returned HTTP ").nth(1)?;
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    digits.parse().ok()
}

/// Replaces the token URL and anything else that looks like a URL
/// (`scheme://...`), so no userinfo, path or query survives.
fn scrub_urls(text: &str, token_url: &str) -> String {
    let mut out = if token_url.is_empty() {
        text.to_string()
    } else {
        text.replace(token_url, "<token endpoint>")
    };
    while let Some(i) = out.find("://") {
        let start = out[..i]
            .rfind(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '+' | '-' | '.')))
            .map_or(0, |p| p + 1);
        let end = out[i..]
            .find(|c: char| c.is_whitespace() || matches!(c, '\'' | '"' | ')' | ','))
            .map_or(out.len(), |p| i + p);
        // Sentence punctuation after the URL is not part of it.
        let end = i + out[i..end].trim_end_matches(['.', ':', ';']).len();
        out.replace_range(start..end, "<url>");
    }
    out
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
            ..Default::default()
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

    /// audit S4: every connection asks the provider for its current token.
    #[tokio::test]
    async fn provider_tokens_are_asked_per_connection() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Counting(AtomicUsize);
        impl crate::token::TokenSource for Counting {
            fn token(
                &self,
            ) -> futures::future::BoxFuture<'_, Result<crate::token::Token, crate::token::TokenError>>
            {
                let n = self.0.fetch_add(1, Ordering::SeqCst);
                Box::pin(async move {
                    if n == 2 {
                        return Err(crate::token::TokenError(
                            "provider \"acme\": run `rpk cloud login`".into(),
                        ));
                    }
                    let exp = jiff::Timestamp::from_second(4_000_000_000 + n as i64).ok();
                    Ok(crate::token::Token::new(format!("tok-{n}"), exp))
                })
            }
        }
        let source = Counting(AtomicUsize::new(0));
        let ext = vec![("logicalCluster".to_string(), "lkc-1".to_string())];
        let first = format!("{:?}", provider_token(&source, &ext).await.unwrap());
        let second = format!("{:?}", provider_token(&source, &ext).await.unwrap());
        assert_eq!(source.0.load(Ordering::SeqCst), 2);
        assert!(
            first.contains("lkc-1") && first.contains("4000000000000"),
            "{first}"
        );
        assert!(
            second.contains("4000000001000"),
            "a new token each time: {second}"
        );
        let err = provider_token(&source, &ext).await.unwrap_err().to_string();
        assert!(err.contains("rpk cloud login"), "{err}");

        let auth = auth_config(&spec(
            SecurityProtocol::SaslSsl,
            Some(SaslSpec::OAuthBearerProvider {
                source: std::sync::Arc::new(Counting(AtomicUsize::new(0))),
                extensions: vec![],
            }),
            None,
        ))
        .await
        .unwrap();
        assert_eq!(auth.sasl_mechanism(), Some(&SaslMechanism::OAuthBearer));
        assert!(
            auth.oauthbearer_token().is_none(),
            "no token fixed at startup"
        );
    }

    fn krafka_testdata(name: &str) -> String {
        format!(
            "{}/../../vendor/krafka/src/auth/testdata/{name}",
            env!("CARGO_MANIFEST_DIR")
        )
    }

    /// One HTTPS token endpoint that captures the form body it receives.
    ///
    /// Every wait is bounded; a client that never connects, never finishes the
    /// handshake or never sends the request fails the test instead of hanging.
    ///
    /// The provider is named explicitly: a workspace build can link both rustls
    /// backends (the AWS SDK brings aws-lc-rs next to ring), and the process
    /// default would then panic on an ambiguous choice.
    #[allow(deprecated)]
    async fn capture_token_request() -> (
        String,
        tokio::sync::oneshot::Receiver<std::result::Result<String, String>>,
    ) {
        use rustls::pki_types::pem::PemObject;
        use rustls::pki_types::{CertificateDer, PrivateKeyDer};

        let certs = CertificateDer::pem_file_iter(krafka_testdata("server.pem"))
            .unwrap()
            .collect::<std::result::Result<Vec<_>, _>>()
            .unwrap();
        let key = PrivateKeyDer::from_pem_file(krafka_testdata("server.key")).unwrap();
        let config = rustls::ServerConfig::builder_with_provider(
            rustls::crypto::ring::default_provider().into(),
        )
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(config));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            tx.send(capture_form(&acceptor, &listener).await).ok();
        });
        (format!("https://127.0.0.1:{port}/token"), rx)
    }

    async fn capture_form(
        acceptor: &tokio_rustls::TlsAcceptor,
        listener: &tokio::net::TcpListener,
    ) -> std::result::Result<String, String> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let request = async {
            let (tcp, _) = listener.accept().await.map_err(|e| e.to_string())?;
            let mut tls = acceptor.accept(tcp).await.map_err(|e| e.to_string())?;
            let mut request = Vec::new();
            let mut buf = [0u8; 4096];
            let (body_start, len) = loop {
                let n = tls.read(&mut buf).await.map_err(|e| e.to_string())?;
                if n == 0 {
                    return Err("connection closed before the request headers".into());
                }
                request.extend_from_slice(&buf[..n]);
                if let Some(end) = request.windows(4).position(|w| w == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&request[..end]);
                    let len = head
                        .lines()
                        .find_map(|l| {
                            let (name, value) = l.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().ok())?
                        })
                        .ok_or("no Content-Length header")?;
                    break (end + 4, len);
                }
            };
            while request.len() < body_start + len {
                let n = tls.read(&mut buf).await.map_err(|e| e.to_string())?;
                if n == 0 {
                    return Err("connection closed before the request body".into());
                }
                request.extend_from_slice(&buf[..n]);
            }
            let form = String::from_utf8(request[body_start..body_start + len].to_vec())
                .map_err(|e| e.to_string())?;
            let body = r#"{"access_token":"tok","expires_in":60}"#;
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            tls.write_all(response.as_bytes())
                .await
                .map_err(|e| e.to_string())?;
            Ok::<_, String>(form)
        };
        tokio::time::timeout(Duration::from_secs(10), request)
            .await
            .map_err(|_| "timed out waiting for the token request".to_string())?
    }

    fn form_fields(form: &str) -> Vec<(String, String)> {
        let decode = |v: &str| {
            let v = v.replace('+', " ");
            let bytes = v.as_bytes();
            let mut out = Vec::with_capacity(bytes.len());
            let mut i = 0;
            while i < bytes.len() {
                if bytes[i] == b'%'
                    && i + 2 < bytes.len()
                    && let Ok(hex) = u8::from_str_radix(&v[i + 1..i + 3], 16)
                {
                    out.push(hex);
                    i += 3;
                } else {
                    out.push(bytes[i]);
                    i += 1;
                }
            }
            String::from_utf8(out).unwrap()
        };
        form.split('&')
            .filter_map(|pair| pair.split_once('='))
            .map(|(k, v)| (decode(k), decode(v)))
            .collect()
    }

    fn one(fields: &[(String, String)], key: &str) -> String {
        let values: Vec<_> = fields
            .iter()
            .filter(|(k, _)| k == key)
            .map(|(_, v)| v.as_str())
            .collect();
        assert_eq!(values.len(), 1, "expected exactly one {key:?}: {fields:?}");
        values[0].into()
    }

    async fn token_request_form(o: OidcSpec) -> Vec<(String, String)> {
        let (endpoint, request) = capture_token_request().await;
        let o = OidcSpec {
            token_url: endpoint,
            ..o
        };
        let provider = oidc_provider(
            &o,
            Duration::from_secs(5),
            TokenEndpointTrust::CaPem(include_bytes!(
                "../../../vendor/krafka/src/auth/testdata/ca.pem"
            )),
        )
        .unwrap();
        provider.credentials().await.unwrap();
        let form = request.await.unwrap().unwrap();
        form_fields(&form)
    }

    #[tokio::test]
    async fn oauth_audience_is_a_token_request_form_parameter() {
        let fields = token_request_form(OidcSpec {
            client_id: "id".into(),
            client_secret: "secret".into(),
            scopes: vec!["kafka".into()],
            audience: Some("cloudv2-production.redpanda.cloud".into()),
            extensions: vec![("logicalCluster".into(), "lkc-1".into())],
            ..Default::default()
        })
        .await;
        assert_eq!(one(&fields, "grant_type"), "client_credentials");
        assert_eq!(
            one(&fields, "audience"),
            "cloudv2-production.redpanda.cloud"
        );
        assert_eq!(one(&fields, "scope"), "kafka");
        // SASL extensions are for Kafka, not the identity provider.
        assert!(
            !fields.iter().any(|(k, _)| k == "logicalCluster"),
            "{fields:?}"
        );
    }

    #[tokio::test]
    async fn oauth_without_audience_omits_the_form_parameter() {
        for audience in [None, Some(String::new())] {
            let fields = token_request_form(OidcSpec {
                client_id: "id".into(),
                client_secret: "secret".into(),
                audience,
                ..Default::default()
            })
            .await;
            assert!(!fields.iter().any(|(k, _)| k == "audience"), "{fields:?}");
        }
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

    const SECRET_URL: &str = "https://client:hunter2@idp.example.com/token?client_secret=s3cr3t";

    async fn failing_with(message: &str) -> String {
        let msg = message.to_string();
        let p = sanitized(
            move || {
                let msg = msg.clone();
                async move { Err::<OAuthBearerToken, _>(KrafkaError::auth(msg)) }
            },
            SECRET_URL.into(),
        );
        p.credentials().await.unwrap_err().to_string()
    }

    #[tokio::test]
    async fn token_errors_name_no_url_and_no_response_detail() {
        // HTTP failure: only the status survives, not the URL or the body detail.
        let e = failing_with(&format!(
            "token endpoint {SECRET_URL} returned HTTP 401: invalid_client (client_secret=s3cr3t)"
        ))
        .await;
        assert!(e.contains("HTTP 401"), "{e}");
        assert!(e.contains("audience"), "{e}");
        for leaked in [
            "hunter2",
            "s3cr3t",
            "idp.example.com",
            "invalid_client",
            "https://",
        ] {
            assert!(!e.contains(leaked), "{leaked} in {e}");
        }
        // Garbage body: fixed text.
        let e = failing_with(&format!(
            "token endpoint {SECRET_URL} returned a body that is not a valid OAuth token response: expected value"
        ))
        .await;
        assert!(e.contains("not a valid OAuth token response"), "{e}");
        assert!(!e.contains("hunter2") && !e.contains("s3cr3t"), "{e}");
        // Transport/TLS errors keep their kind and host, minus any URL.
        let e = failing_with(&format!(
            "token endpoint {SECRET_URL}: TLS handshake with idp.example.com failed: invalid certificate"
        ))
        .await;
        assert!(
            e.contains("TLS handshake with idp.example.com failed"),
            "{e}"
        );
        assert!(!e.contains("hunter2") && !e.contains("s3cr3t"), "{e}");
    }

    #[test]
    fn scrub_removes_urls_in_any_form() {
        let t = scrub_urls(
            "bad 'https://u:p@h/x?y=1' and http://other/z, also ftp://a.b/c.",
            "",
        );
        assert_eq!(t, "bad '<url>' and <url>, also <url>.");
        assert_eq!(
            scrub_urls("endpoint idp/token?k=v failed", "idp/token?k=v"),
            "endpoint <token endpoint> failed"
        );
    }

    #[test]
    fn timeouts_and_network_errors_keep_their_kind() {
        let t = sanitize_oidc_error(KrafkaError::timeout("HTTP request timed out"), SECRET_URL);
        assert!(matches!(t, KrafkaError::Timeout { .. }), "{t:?}");
        let n = sanitize_oidc_error(
            KrafkaError::network(std::io::Error::other(format!("dial {SECRET_URL} refused"))),
            SECRET_URL,
        );
        assert!(matches!(n, KrafkaError::Network(_)), "{n:?}");
        assert!(!n.to_string().contains("hunter2"), "{n}");
    }

    #[tokio::test]
    async fn builder_errors_do_not_echo_the_url() {
        for url in [
            "http://u:hunter2@idp.example.com/token?client_secret=s3cr3t",
            "idp.example.com/token?client_secret=s3cr3t",
        ] {
            let o = OidcSpec {
                token_url: url.into(),
                client_id: "id".into(),
                client_secret: "s".into(),
                ..Default::default()
            };
            let err = auth_config(&spec(
                SecurityProtocol::SaslSsl,
                Some(SaslSpec::OAuthBearerOidc(o)),
                None,
            ))
            .await
            .expect_err("rejected")
            .to_string();
            assert!(!err.contains("hunter2") && !err.contains("s3cr3t"), "{err}");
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
