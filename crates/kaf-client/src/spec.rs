use std::fmt;
use std::time::Duration;

/// Everything needed to open a connection, with secrets already resolved.
#[derive(Clone)]
pub struct ConnectSpec {
    pub bootstrap: Vec<String>,
    pub client_id: String,
    pub security_protocol: SecurityProtocol,
    pub tls: Option<TlsSpec>,
    pub sasl: Option<SaslSpec>,
    pub timeout: Duration,
    /// SOCKS5 proxy for every broker connection (RFC 0007 tunnels).
    pub proxy: Option<ProxySpec>,
}

/// A SOCKS5 proxy; broker hostnames are resolved by the proxy.
#[derive(Clone)]
pub struct ProxySpec {
    /// `host:port`.
    pub address: String,
    /// Username and password, if the proxy requires them.
    pub credentials: Option<(String, String)>,
}

impl fmt::Debug for ProxySpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxySpec")
            .field("address", &self.address)
            .field(
                "credentials",
                &self.credentials.as_ref().map(|_| "REDACTED"),
            )
            .finish()
    }
}

impl fmt::Debug for ConnectSpec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectSpec")
            .field("bootstrap", &self.bootstrap)
            .field("security_protocol", &self.security_protocol)
            .field("tls", &self.tls)
            .field("sasl", &self.sasl.as_ref().map(SaslSpec::mechanism))
            .field("proxy", &self.proxy)
            .finish_non_exhaustive()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SecurityProtocol {
    Plaintext,
    Ssl,
    SaslPlaintext,
    SaslSsl,
}

impl SecurityProtocol {
    pub fn uses_tls(self) -> bool {
        matches!(self, Self::Ssl | Self::SaslSsl)
    }

    pub fn uses_sasl(self) -> bool {
        matches!(self, Self::SaslPlaintext | Self::SaslSsl)
    }
}

impl SecurityProtocol {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Plaintext => "PLAINTEXT",
            Self::Ssl => "SSL",
            Self::SaslPlaintext => "SASL_PLAINTEXT",
            Self::SaslSsl => "SASL_SSL",
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct TlsSpec {
    pub ca_file: Option<String>,
    pub client_cert_file: Option<String>,
    pub client_key_file: Option<String>,
    /// CA bundle held in memory (e.g. from a `k8s-secret:` reference); used
    /// instead of `ca_file` when set.
    pub ca_pem: Option<Vec<u8>>,
    /// Client certificate chain and key held in memory; used instead of the
    /// `client_*_file` paths when set, so private keys never touch the disk.
    pub client_identity: Option<PemIdentity>,
    pub insecure: bool,
}

/// A PEM client certificate chain and private key in memory. The key is
/// redacted from `Debug` and wiped when dropped.
#[derive(Clone)]
pub struct PemIdentity {
    pub cert_chain: Vec<u8>,
    key: zeroize::Zeroizing<Vec<u8>>,
}

impl PemIdentity {
    pub fn new(cert_chain: Vec<u8>, key: Vec<u8>) -> Self {
        Self {
            cert_chain,
            key: zeroize::Zeroizing::new(key),
        }
    }

    /// The private key PEM.
    pub fn key_pem(&self) -> &[u8] {
        &self.key
    }
}

impl fmt::Debug for PemIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PemIdentity")
            .field(
                "cert_chain",
                &format_args!("{} bytes", self.cert_chain.len()),
            )
            .field("key", &"REDACTED")
            .finish()
    }
}

/// SASL mechanism with resolved credentials. Intentionally not `Debug`.
#[derive(Clone)]
pub enum SaslSpec {
    Plain {
        username: String,
        password: String,
    },
    ScramSha256 {
        username: String,
        password: String,
    },
    ScramSha512 {
        username: String,
        password: String,
    },
    /// OAUTHBEARER with a static token (expires; no refresh possible).
    OAuthBearerToken {
        token: String,
        /// SASL extensions sent with the token (e.g. Confluent's `logicalCluster`).
        extensions: Vec<(String, String)>,
    },
    /// OAUTHBEARER with tokens from an OAuth 2.0 client credentials grant
    /// (KIP-768). Tokens are fetched per connection and refreshed before they
    /// expire (audit S4).
    OAuthBearerOidc(OidcSpec),
    /// OAUTHBEARER with tokens from `source` (a provider's login, RFC 0011),
    /// asked for per connection (audit S4).
    OAuthBearerProvider {
        source: std::sync::Arc<dyn crate::token::TokenSource>,
        extensions: Vec<(String, String)>,
    },
    /// AWS_MSK_IAM: SigV4-signed authentication with AWS credentials, fetched
    /// per connection so temporary credentials keep working (audit S4).
    AwsMskIam(AwsIamSpec),
}

impl SaslSpec {
    pub fn mechanism(&self) -> &'static str {
        match self {
            Self::Plain { .. } => "PLAIN",
            Self::ScramSha256 { .. } => "SCRAM-SHA-256",
            Self::ScramSha512 { .. } => "SCRAM-SHA-512",
            Self::OAuthBearerToken { .. }
            | Self::OAuthBearerOidc(_)
            | Self::OAuthBearerProvider { .. } => "OAUTHBEARER",
            Self::AwsMskIam(_) => "AWS_MSK_IAM",
        }
    }
}

/// OAuth 2.0 client credentials for OAUTHBEARER. Intentionally not `Debug`.
#[derive(Clone, Default)]
pub struct OidcSpec {
    /// Token endpoint; must be `https://`.
    pub token_url: String,
    pub client_id: String,
    pub client_secret: String,
    /// Requested scopes, sent space-separated.
    pub scopes: Vec<String>,
    /// OAuth 2.0 audience sent as a form parameter of the token request.
    pub audience: Option<String>,
    /// SASL extensions sent to Kafka with every token.
    pub extensions: Vec<(String, String)>,
}

/// Where AWS_MSK_IAM gets its credentials and region.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AwsIamSpec {
    /// Named profile from `~/.aws/config`; default credential chain when `None`.
    pub profile: Option<String>,
    /// Region to sign for; from the AWS config chain (`AWS_REGION`, profile) when `None`.
    pub region: Option<String>,
}
