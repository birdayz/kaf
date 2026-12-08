//! AWS_MSK_IAM with the AWS SDK credential chain (cargo feature `aws`).

use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use aws_config::{BehaviorVersion, Region};
use aws_credential_types::Credentials;
use aws_credential_types::provider::{ProvideCredentials, SharedCredentialsProvider};
use krafka::auth::{AuthConfig, AwsMskIamCredentials};
use krafka::error::KrafkaError;

use crate::{AwsIamSpec, Error, Result};

/// Credentials are reused until this long before they expire.
const REFRESH_BEFORE_EXPIRY: Duration = Duration::from_secs(300);

/// Loads the AWS config once (profile, region, SSO cache) and returns an auth
/// config whose credential provider is asked on every new connection. Unlike
/// kaf 0.2, temporary credentials (SSO, assumed roles, IMDS) are refreshed, so
/// long sessions survive token expiry (audit S4).
pub(crate) async fn msk_iam_auth(a: &AwsIamSpec) -> Result<AuthConfig> {
    // The SDK's default HTTPS client is rustls on aws-lc-rs; kaf uses ring everywhere.
    let http = aws_smithy_http_client::Builder::new()
        .tls_provider(aws_smithy_http_client::tls::Provider::Rustls(
            aws_smithy_http_client::tls::rustls_provider::CryptoMode::Ring,
        ))
        .build_https();
    let mut loader = aws_config::defaults(BehaviorVersion::latest()).http_client(http);
    if let Some(p) = &a.profile {
        loader = loader.profile_name(p);
    }
    if let Some(r) = &a.region {
        loader = loader.region(Region::new(r.clone()));
    }
    let sdk = loader.load().await;
    let region = sdk.region().map(|r| r.to_string()).ok_or_else(|| {
        Error::Config(
            "cannot determine the AWS region for AWS_MSK_IAM; set `aws: {region: ...}` in the \
             cluster config, AWS_REGION, or a region in your AWS profile"
                .into(),
        )
    })?;
    let provider = sdk.credentials_provider().ok_or_else(|| {
        Error::Config("no AWS credential provider is available for AWS_MSK_IAM".into())
    })?;
    let source = Arc::new(CachedCredentials {
        provider,
        profile: a.profile.clone(),
        cached: Mutex::new(None),
    });
    Ok(AuthConfig::aws_msk_iam_provider(move || {
        let source = Arc::clone(&source);
        let region = region.clone();
        async move { source.get(region).await }
    }))
}

struct CachedCredentials {
    provider: SharedCredentialsProvider,
    profile: Option<String>,
    cached: Mutex<Option<Credentials>>,
}

impl CachedCredentials {
    async fn get(&self, region: String) -> krafka::Result<AwsMskIamCredentials> {
        let fresh = |c: &Credentials| {
            c.expiry().is_none_or(|exp| {
                exp.duration_since(SystemTime::now())
                    .is_ok_and(|left| left > REFRESH_BEFORE_EXPIRY)
            })
        };
        let cached = self
            .cached
            .lock()
            .ok()
            .and_then(|g| g.as_ref().filter(|c| fresh(c)).cloned());
        let creds = match cached {
            Some(c) => c,
            None => {
                let c = self.provider.provide_credentials().await.map_err(|e| {
                    let profile = self
                        .profile
                        .as_deref()
                        .map(|p| format!(" (profile {p:?})"))
                        .unwrap_or_default();
                    KrafkaError::config(format!(
                        "cannot load AWS credentials{profile}: {e}; check \
                         `aws sts get-caller-identity`, or run `aws sso login`"
                    ))
                })?;
                if let Ok(mut g) = self.cached.lock() {
                    *g = Some(c.clone());
                }
                c
            }
        };
        let mut out =
            AwsMskIamCredentials::new(creds.access_key_id(), creds.secret_access_key(), region);
        if let Some(t) = creds.session_token() {
            out = out.with_session_token(t);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The SDK config loads with the ring-based HTTP client (no aws-lc-rs in
    /// the binary) and an explicit region needs no network.
    #[tokio::test]
    async fn msk_iam_auth_builds_with_explicit_region() {
        let spec = AwsIamSpec {
            profile: None,
            region: Some("eu-central-1".into()),
        };
        assert!(msk_iam_auth(&spec).await.is_ok());
    }
}
