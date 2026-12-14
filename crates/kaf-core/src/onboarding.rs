//! Cloud onboarding (RFC 0002 "Onboarding"): building cluster entries for
//! managed services, importing `client.properties`, Confluent Cloud and rpk
//! configs, moving secrets into the OS keychain, and adding the entry to the
//! config ([`add`], [`check`]).
//!
//! Nothing here prompts or prints; front ends collect the input and report the
//! outcome.

mod add;
mod entry;

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::Deserialize;

pub use add::{
    AddError, AddFailure, AddOptions, AddReport, Added, BeforeSave, CHECK_TIMEOUT, CheckError,
    Checked, Connected, ImportEntry, ImportFailure, ImportReport, Saved, Skip, add, add_checked,
    check, detect_registry, import, import_checked, validate,
};
pub use entry::{AuthInput, ConfluentOverrides, confluent_from_properties};

use crate::config::{Aws, Cluster, Credentials, Sasl, SchemaRegistry, Tls};
use crate::secret::{self, KeyringRef, SecretError};

#[derive(Debug, thiserror::Error)]
pub enum OnboardingError {
    #[error("{0}")]
    Invalid(String),
    #[error("{what} still contains the placeholder {placeholder}; fill in the real value{hint}")]
    Placeholder {
        what: String,
        placeholder: String,
        hint: String,
    },
    #[error("invalid rpk config: {0}")]
    Rpk(String),
    #[error(transparent)]
    Secret(#[from] SecretError),
}

fn invalid(m: impl Into<String>) -> OnboardingError {
    OnboardingError::Invalid(m.into())
}

/// Managed services kaf knows how to set up.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Provider {
    Confluent,
    Redpanda,
    Msk,
    EventHubs,
    Generic,
}

impl Provider {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Confluent => "confluent",
            Self::Redpanda => "redpanda",
            Self::Msk => "msk",
            Self::EventHubs => "eventhubs",
            Self::Generic => "generic",
        }
    }

    /// Best guess from bootstrap hostnames.
    pub fn guess(brokers: &[String]) -> Self {
        let any = |f: &dyn Fn(&str) -> bool| brokers.iter().any(|b| f(&b.to_ascii_lowercase()));
        if any(&|b| b.contains(".confluent.cloud")) {
            Self::Confluent
        } else if any(&|b| b.contains(".servicebus.")) {
            Self::EventHubs
        } else if any(&|b| crate::profile::msk_region(b).is_some()) {
            Self::Msk
        } else if any(&|b| b.contains("redpanda")) {
            Self::Redpanda
        } else {
            Self::Generic
        }
    }
}

fn split_brokers(s: &str) -> Vec<String> {
    s.split(',')
        .map(str::trim)
        .filter(|b| !b.is_empty())
        .map(String::from)
        .collect()
}

fn require_brokers(brokers: &[String]) -> Result<(), OnboardingError> {
    if brokers.is_empty() {
        return Err(invalid("no bootstrap servers given"));
    }
    if let Some(b) = brokers.iter().find(|b| !b.contains(':')) {
        return Err(invalid(format!(
            "bootstrap server {b:?} has no port; use HOST:PORT"
        )));
    }
    Ok(())
}

fn sasl(mechanism: &str, username: &str, password: &str) -> Sasl {
    Sasl {
        mechanism: mechanism.into(),
        username: username.into(),
        password: password.into(),
        ..Default::default()
    }
}

// ---------------------------------------------------------------------------
// Providers

/// Confluent Cloud: SASL_SSL, PLAIN with an API key, OS trust store.
#[derive(Default, Clone)]
pub struct ConfluentInput {
    pub bootstrap: Vec<String>,
    pub api_key: String,
    pub api_secret: String,
    pub sr_url: Option<String>,
    pub sr_api_key: Option<String>,
    pub sr_api_secret: Option<String>,
}

impl std::fmt::Debug for ConfluentInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConfluentInput")
            .field("bootstrap", &self.bootstrap)
            .field("sr_url", &self.sr_url)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for RedpandaInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedpandaInput")
            .field("bootstrap", &self.bootstrap)
            .field("user", &self.user)
            .field("mechanism", &self.mechanism)
            .field("sr_url", &self.sr_url)
            .finish_non_exhaustive()
    }
}

pub fn confluent(name: &str, i: ConfluentInput) -> Result<Cluster, OnboardingError> {
    require_brokers(&i.bootstrap)?;
    if i.api_key.is_empty() || i.api_secret.is_empty() {
        return Err(invalid(
            "Confluent Cloud needs an API key and secret (--api-key, --api-secret); create one with `confluent api-key create --resource lkc-...`",
        ));
    }
    let sr_credentials = match (i.sr_api_key, i.sr_api_secret) {
        (Some(username), Some(password)) => Some(Credentials { username, password }),
        (None, None) => None,
        _ => {
            return Err(invalid(
                "Schema Registry needs both --sr-api-key and --sr-api-secret",
            ));
        }
    };
    Ok(Cluster {
        name: name.into(),
        provider: Some(Provider::Confluent.as_str().into()),
        brokers: i.bootstrap,
        security_protocol: "SASL_SSL".into(),
        sasl: Some(sasl("PLAIN", &i.api_key, &i.api_secret)),
        schema_registry_url: i.sr_url.unwrap_or_default(),
        schema_registry_credentials: sr_credentials,
        ..Default::default()
    })
}

/// Redpanda Cloud: SASL_SSL with SCRAM (SHA-256 by default). Schema Registry
/// uses the same users, so it gets the Kafka credentials.
#[derive(Default, Clone)]
pub struct RedpandaInput {
    pub bootstrap: Vec<String>,
    pub user: String,
    pub password: String,
    pub mechanism: Option<String>,
    pub sr_url: Option<String>,
}

pub fn redpanda(name: &str, i: RedpandaInput) -> Result<Cluster, OnboardingError> {
    require_brokers(&i.bootstrap)?;
    if i.user.is_empty() || i.password.is_empty() {
        return Err(invalid(
            "Redpanda Cloud needs a SASL user and password (--user, --password); create one under Security → Users",
        ));
    }
    let mechanism = i
        .mechanism
        .map(|m| m.to_ascii_uppercase())
        .unwrap_or_else(|| "SCRAM-SHA-256".into());
    if !matches!(
        mechanism.as_str(),
        "SCRAM-SHA-256" | "SCRAM-SHA-512" | "PLAIN"
    ) {
        return Err(invalid(format!(
            "unsupported mechanism {mechanism:?} for Redpanda; use SCRAM-SHA-256 or SCRAM-SHA-512"
        )));
    }
    let sr_url = i.sr_url.unwrap_or_default();
    let sr_credentials = (!sr_url.is_empty()).then(|| Credentials {
        username: i.user.clone(),
        password: i.password.clone(),
    });
    Ok(Cluster {
        name: name.into(),
        provider: Some(Provider::Redpanda.as_str().into()),
        brokers: i.bootstrap,
        security_protocol: "SASL_SSL".into(),
        sasl: Some(sasl(&mechanism, &i.user, &i.password)),
        schema_registry_url: sr_url,
        schema_registry_credentials: sr_credentials,
        ..Default::default()
    })
}

/// How a client authenticates to MSK.
#[derive(Debug, Clone)]
pub enum MskAuth {
    /// AWS_MSK_IAM over SASL_SSL (port 9098, public 9198).
    Iam,
    /// SASL/SCRAM-SHA-512 with credentials from Secrets Manager (9096 / 9196).
    Scram { user: String, password: String },
    /// Mutual TLS (9094 / 9194).
    Tls {
        ca_file: Option<String>,
        cert_file: String,
        key_file: String,
    },
}

impl MskAuth {
    fn ports(&self) -> [u16; 2] {
        match self {
            Self::Iam => [9098, 9198],
            Self::Scram { .. } => [9096, 9196],
            Self::Tls { .. } => [9094, 9194],
        }
    }

    pub fn name(&self) -> &'static str {
        match self {
            Self::Iam => "iam",
            Self::Scram { .. } => "scram",
            Self::Tls { .. } => "tls",
        }
    }
}

#[derive(Debug, Clone)]
pub struct MskInput {
    pub bootstrap: Vec<String>,
    pub auth: MskAuth,
    pub profile: Option<String>,
    pub region: Option<String>,
}

pub fn msk(name: &str, i: MskInput) -> Result<Cluster, OnboardingError> {
    require_brokers(&i.bootstrap)?;
    let mut c = Cluster {
        name: name.into(),
        provider: Some(Provider::Msk.as_str().into()),
        brokers: i.bootstrap,
        ..Default::default()
    };
    match i.auth {
        MskAuth::Iam => {
            c.security_protocol = "SASL_SSL".into();
            c.sasl = Some(Sasl {
                mechanism: "AWS_MSK_IAM".into(),
                ..Default::default()
            });
            if i.profile.is_some() || i.region.is_some() {
                c.aws = Some(Aws {
                    profile: i.profile,
                    region: i.region,
                    ..Default::default()
                });
            }
        }
        MskAuth::Scram { user, password } => {
            if user.is_empty() || password.is_empty() {
                return Err(invalid("MSK SCRAM needs --user and --password"));
            }
            c.security_protocol = "SASL_SSL".into();
            // MSK supports only SHA-512.
            c.sasl = Some(sasl("SCRAM-SHA-512", &user, &password));
        }
        MskAuth::Tls {
            ca_file,
            cert_file,
            key_file,
        } => {
            c.security_protocol = "SSL".into();
            c.tls = Some(Tls {
                cafile: ca_file.unwrap_or_default(),
                clientfile: cert_file,
                clientkeyfile: key_file,
                ..Default::default()
            });
        }
    }
    Ok(c)
}

/// A hint when MSK brokers use a port of a different auth mode, the most
/// common onboarding mistake.
pub fn msk_port_hint(auth: &MskAuth, brokers: &[String]) -> Option<String> {
    let expected = auth.ports();
    let wrong: Vec<&String> = brokers
        .iter()
        .filter(|b| {
            b.rsplit_once(':')
                .and_then(|(_, p)| p.parse::<u16>().ok())
                .is_some_and(|p| !expected.contains(&p))
        })
        .collect();
    (!wrong.is_empty()).then(|| {
        format!(
            "MSK {} authentication uses port {} ({} with public access), but {} uses another port; \
             get the right endpoint with `aws kafka get-bootstrap-brokers --cluster-arn ARN`",
            auth.name(),
            expected[0],
            expected[1],
            wrong[0]
        )
    })
}

/// Azure Event Hubs (Kafka endpoint): SASL_SSL, PLAIN with the connection
/// string as password, port 9093.
pub fn eventhubs(name: &str, connection_string: &str) -> Result<Cluster, OnboardingError> {
    let host = connection_string
        .split(';')
        .find_map(|kv| {
            let (k, v) = kv.split_once('=')?;
            k.trim().eq_ignore_ascii_case("Endpoint").then_some(v.trim())
        })
        .and_then(|e| e.strip_prefix("sb://"))
        .map(|h| h.trim_end_matches('/'))
        .filter(|h| !h.is_empty() && !h.contains('/'))
        .ok_or_else(|| {
            invalid(
                "cannot find Endpoint=sb://NAMESPACE.servicebus.windows.net/ in the connection string; copy it from Shared access policies in the Azure portal",
            )
        })?;
    Ok(Cluster {
        name: name.into(),
        provider: Some(Provider::EventHubs.as_str().into()),
        brokers: vec![format!("{host}:9093")],
        security_protocol: "SASL_SSL".into(),
        sasl: Some(sasl("PLAIN", "$ConnectionString", connection_string)),
        ..Default::default()
    })
}

// ---------------------------------------------------------------------------
// client.properties

/// Parses Java `.properties` text: `key=value`, `key: value` or `key value`,
/// `#`/`!` comments, backslash line continuations and escapes.
pub fn parse_properties(text: &str) -> BTreeMap<String, String> {
    let mut out = BTreeMap::new();
    let mut logical = String::new();
    for raw in text.lines() {
        let line = raw.trim_start();
        if logical.is_empty() && (line.is_empty() || line.starts_with('#') || line.starts_with('!'))
        {
            continue;
        }
        // An odd number of trailing backslashes continues the line.
        let trailing = line.chars().rev().take_while(|c| *c == '\\').count();
        if trailing % 2 == 1 {
            logical.push_str(&line[..line.len() - 1]);
            continue;
        }
        logical.push_str(line);
        if let Some((k, v)) = split_property(&logical) {
            out.insert(unescape(&k), unescape(v.trim_start()));
        }
        logical.clear();
    }
    if let Some((k, v)) = split_property(&logical) {
        out.insert(unescape(&k), unescape(v.trim_start()));
    }
    out
}

fn split_property(line: &str) -> Option<(String, &str)> {
    let line = line.trim_end();
    if line.is_empty() {
        return None;
    }
    let mut key = String::new();
    let mut escaped = false;
    for (i, c) in line.char_indices() {
        if escaped {
            key.push('\\');
            key.push(c);
            escaped = false;
            continue;
        }
        match c {
            '\\' => escaped = true,
            '=' | ':' => return Some((key, &line[i + 1..])),
            c if c.is_whitespace() => {
                let rest = line[i..].trim_start();
                let rest = rest
                    .strip_prefix('=')
                    .or_else(|| rest.strip_prefix(':'))
                    .unwrap_or(rest);
                return Some((key, rest));
            }
            c => key.push(c),
        }
    }
    Some((key, ""))
}

fn unescape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('n') => out.push('\n'),
            Some('t') => out.push('\t'),
            Some('r') => out.push('\r'),
            Some(o) => out.push(o),
            None => {}
        }
    }
    out
}

/// A JAAS login module line, e.g.
/// `org.apache...PlainLoginModule required username="k" password="s";`.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Jaas {
    pub module: String,
    pub options: BTreeMap<String, String>,
}

pub fn parse_jaas(s: &str) -> Jaas {
    let s = s.trim().trim_end_matches(';').trim();
    let mut parts = s.splitn(2, char::is_whitespace);
    let module = parts.next().unwrap_or_default().to_string();
    let mut rest = parts.next().unwrap_or_default().trim_start();
    // Control flag.
    for flag in ["required", "requisite", "sufficient", "optional"] {
        if let Some(r) = rest.strip_prefix(flag) {
            rest = r;
            break;
        }
    }
    let mut options = BTreeMap::new();
    let mut chars = rest.chars().peekable();
    loop {
        while chars.next_if(|c| c.is_whitespace()).is_some() {}
        let key: String =
            std::iter::from_fn(|| chars.next_if(|c| *c != '=' && !c.is_whitespace())).collect();
        if key.is_empty() {
            break;
        }
        while chars.next_if(|c| c.is_whitespace()).is_some() {}
        if chars.next_if_eq(&'=').is_none() {
            break;
        }
        while chars.next_if(|c| c.is_whitespace()).is_some() {}
        let value = match chars.peek().copied() {
            Some(q @ ('"' | '\'')) => {
                chars.next();
                let mut v = String::new();
                while let Some(c) = chars.next() {
                    match c {
                        '\\' => v.extend(chars.next()),
                        c if c == q => break,
                        c => v.push(c),
                    }
                }
                v
            }
            _ => {
                std::iter::from_fn(|| chars.next_if(|c| !c.is_whitespace() && *c != ';')).collect()
            }
        };
        options.insert(key, value);
    }
    Jaas { module, options }
}

/// A cluster built from an import, with notes about settings kaf could not map.
#[derive(Debug)]
pub struct Imported {
    pub cluster: Cluster,
    pub warnings: Vec<String>,
}

/// Maps Kafka client properties (Java or librdkafka keys) to a cluster entry.
pub fn from_properties(
    name: &str,
    props: &BTreeMap<String, String>,
) -> Result<Imported, OnboardingError> {
    let get = |k: &str| props.get(k).map(|v| v.trim()).filter(|v| !v.is_empty());
    let mut warnings = Vec::new();
    let brokers = get("bootstrap.servers")
        .or_else(|| get("metadata.broker.list"))
        .map(split_brokers)
        .ok_or_else(|| invalid("no bootstrap.servers in the properties"))?;
    let protocol = get("security.protocol")
        .unwrap_or("PLAINTEXT")
        .to_ascii_uppercase();
    let mechanism = get("sasl.mechanism")
        .or_else(|| get("sasl.mechanisms"))
        .unwrap_or("GSSAPI")
        .to_ascii_uppercase();
    let jaas = get("sasl.jaas.config").map(parse_jaas).unwrap_or_default();
    let opt = |k: &str| jaas.options.get(k).cloned();

    let sasl = if protocol.starts_with("SASL_") {
        let mut s = Sasl {
            mechanism: mechanism.clone(),
            ..Default::default()
        };
        match mechanism.as_str() {
            "PLAIN" | "SCRAM-SHA-256" | "SCRAM-SHA-512" => {
                s.username = opt("username")
                    .or_else(|| get("sasl.username").map(String::from))
                    .unwrap_or_default();
                s.password = opt("password")
                    .or_else(|| get("sasl.password").map(String::from))
                    .unwrap_or_default();
            }
            "OAUTHBEARER" => {
                s.client_id = opt("clientId")
                    .or_else(|| get("sasl.oauthbearer.client.id").map(String::from))
                    .unwrap_or_default();
                s.client_secret = opt("clientSecret")
                    .or_else(|| get("sasl.oauthbearer.client.secret").map(String::from))
                    .unwrap_or_default();
                s.token_url = get("sasl.oauthbearer.token.endpoint.url")
                    .unwrap_or_default()
                    .into();
                s.scopes = opt("scope")
                    .or_else(|| get("sasl.oauthbearer.scope").map(String::from))
                    .map(|v| {
                        v.split([' ', ','])
                            .filter(|x| !x.is_empty())
                            .map(String::from)
                            .collect()
                    })
                    .unwrap_or_default();
                for (k, v) in &jaas.options {
                    if let Some(ext) = k.strip_prefix("extension_") {
                        s.extensions.insert(ext.into(), v.clone());
                    }
                }
                for kv in get("sasl.oauthbearer.extensions")
                    .unwrap_or_default()
                    .split(',')
                {
                    if let Some((k, v)) = kv.split_once('=') {
                        s.extensions.insert(k.trim().into(), v.trim().into());
                    }
                }
            }
            "AWS_MSK_IAM" => {}
            "GSSAPI" => {
                return Err(invalid(
                    "SASL GSSAPI (Kerberos) is not supported; set sasl.mechanism to PLAIN, SCRAM-SHA-256/512, OAUTHBEARER or AWS_MSK_IAM",
                ));
            }
            other => return Err(invalid(format!("unsupported sasl.mechanism {other:?}"))),
        }
        Some(s)
    } else {
        None
    };

    let mut aws = None;
    if mechanism == "AWS_MSK_IAM" {
        let profile = opt("awsProfileName");
        if profile.is_some() {
            aws = Some(Aws {
                profile,
                ..Default::default()
            });
        }
        if get("sasl.client.callback.handler.class").is_none() && jaas.module.is_empty() {
            warnings.push(
                "AWS_MSK_IAM without sasl.jaas.config: using the default AWS credential chain"
                    .into(),
            );
        }
    }

    let mut tls = Tls::default();
    if let Some(ca) = get("ssl.ca.location") {
        tls.cafile = ca.into();
    }
    if let Some(ts) = get("ssl.truststore.location") {
        if get("ssl.truststore.type").is_some_and(|t| t.eq_ignore_ascii_case("PEM")) {
            tls.cafile = ts.into();
        } else {
            warnings.push(format!(
                "ssl.truststore.location {ts} is a JKS/PKCS12 store, which kaf cannot read; export the CA as PEM and set TLS.cafile"
            ));
        }
    }
    if let Some(c) = get("ssl.certificate.location") {
        tls.clientfile = c.into();
    }
    if let Some(k) = get("ssl.key.location") {
        tls.clientkeyfile = k.into();
    }
    if let Some(ks) = get("ssl.keystore.location") {
        warnings.push(format!(
            "ssl.keystore.location {ks} is not supported; export the client certificate and key as PEM and set TLS.clientfile/clientkeyfile"
        ));
    }
    if get("enable.ssl.certificate.verification").is_some_and(|v| v.eq_ignore_ascii_case("false")) {
        tls.insecure = true;
        warnings.push(
            "certificate verification is disabled (enable.ssl.certificate.verification=false)"
                .into(),
        );
    }
    let has_tls = !tls.cafile.is_empty() || !tls.clientfile.is_empty() || tls.insecure;

    let sr_url = get("schema.registry.url").unwrap_or_default().to_string();
    let sr_credentials = get("basic.auth.user.info")
        .or_else(|| get("schema.registry.basic.auth.user.info"))
        .and_then(|info| info.split_once(':'))
        .map(|(u, p)| Credentials {
            username: u.into(),
            password: p.into(),
        });

    let provider = Provider::guess(&brokers);
    let cluster = Cluster {
        name: name.into(),
        provider: Some(provider.as_str().into()),
        brokers,
        security_protocol: protocol,
        sasl,
        tls: has_tls.then_some(tls),
        schema_registry_url: sr_url,
        schema_registry_credentials: sr_credentials,
        aws,
        ..Default::default()
    };
    Ok(Imported { cluster, warnings })
}

/// Fails if a cluster still has template placeholders such as
/// `{{ CLUSTER_API_KEY }}` from the Confluent Cloud console.
pub fn check_placeholders(c: &Cluster, hint: &str) -> Result<(), OnboardingError> {
    let mut fields: Vec<(&str, &str)> = c
        .brokers
        .iter()
        .map(|b| ("bootstrap server", b.as_str()))
        .collect();
    if let Some(s) = &c.sasl {
        fields.extend([
            ("SASL username", s.username.as_str()),
            ("SASL password", s.password.as_str()),
            ("OAuth client ID", s.client_id.as_str()),
            ("OAuth client secret", s.client_secret.as_str()),
        ]);
    }
    fields.push(("Schema Registry URL", c.schema_registry_url.as_str()));
    if let Some(sr) = &c.schema_registry_credentials {
        fields.extend([
            ("Schema Registry key", sr.username.as_str()),
            ("Schema Registry secret", sr.password.as_str()),
        ]);
    }
    for (what, value) in fields {
        if let Some(start) = value.find("{{") {
            let end = value[start..]
                .find("}}")
                .map_or(value.len(), |e| start + e + 2);
            return Err(OnboardingError::Placeholder {
                what: what.into(),
                placeholder: value[start..end].into(),
                hint: hint.into(),
            });
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Imports

/// kaf 0.2's Confluent Cloud import source: `~/.ccloud/config`.
pub fn ccloud_config_path() -> Option<PathBuf> {
    dirs::home_dir().map(|h| h.join(".ccloud").join("config"))
}

/// Name of the cluster `config import ccloud` creates (kaf 0.2 compatible).
pub const CCLOUD_CLUSTER: &str = "ccloud";

pub fn import_ccloud(text: &str) -> Result<Imported, OnboardingError> {
    let mut props = parse_properties(text);
    if !props.contains_key("sasl.jaas.config") && !props.contains_key("sasl.username") {
        return Err(invalid(
            "no sasl.jaas.config in the Confluent Cloud config; is this a client config from the Confluent Cloud console?",
        ));
    }
    // Older ccloud configs omit these; Confluent Cloud is always SASL_SSL/PLAIN.
    props
        .entry("security.protocol".into())
        .or_insert_with(|| "SASL_SSL".into());
    if !props.contains_key("sasl.mechanisms") {
        props
            .entry("sasl.mechanism".into())
            .or_insert_with(|| "PLAIN".into());
    }
    let mut imported = from_properties(CCLOUD_CLUSTER, &props)?;
    imported.cluster.provider = Some(Provider::Confluent.as_str().into());
    Ok(imported)
}

/// rpk's config: `rpk.yaml` in the OS config dir (rpk ≥ 23.2).
pub fn rpk_config_path() -> Option<PathBuf> {
    dirs::config_dir().map(|d| d.join("rpk").join("rpk.yaml"))
}

#[derive(Debug, Deserialize)]
struct RpkYaml {
    #[serde(default)]
    current_profile: String,
    #[serde(default)]
    current_cloud_auth_org_id: String,
    #[serde(default, rename = "cloud_auth", alias = "cloud_auths")]
    cloud_auths: Vec<RpkCloudAuth>,
    #[serde(default)]
    profiles: Vec<RpkProfile>,
}

/// An rpk Cloud login's identity (never its token).
#[derive(Debug, Deserialize)]
struct RpkCloudAuth {
    #[serde(default)]
    organization: String,
    #[serde(default)]
    org_id: String,
}

#[derive(Debug, Deserialize)]
struct RpkProfile {
    name: String,
    #[serde(default)]
    from_cloud: bool,
    #[serde(default)]
    cloud_cluster: Option<RpkCloudCluster>,
    #[serde(default)]
    kafka_api: RpkKafkaApi,
    #[serde(default)]
    schema_registry: Option<RpkHttpApi>,
}

/// Where an rpk Cloud profile came from (`rpk profile create --from-cloud`).
#[derive(Debug, Default, Deserialize)]
#[cfg_attr(not(feature = "redpanda-cloud"), allow(dead_code))]
struct RpkCloudCluster {
    #[serde(default)]
    cluster_id: String,
    #[serde(default)]
    auth_org_id: String,
    /// rpk's `TYPE_SERVERLESS`, `TYPE_DEDICATED` or `TYPE_BYOC`; empty in profiles
    /// older than rpk's cluster types.
    #[serde(default)]
    cluster_type: String,
}

#[derive(Debug, Default, Deserialize)]
struct RpkKafkaApi {
    #[serde(default)]
    brokers: Vec<String>,
    #[serde(default)]
    tls: Option<RpkTls>,
    #[serde(default)]
    sasl: Option<RpkSasl>,
}

#[derive(Debug, Default, Deserialize)]
struct RpkHttpApi {
    #[serde(default)]
    addresses: Vec<String>,
    #[serde(default)]
    tls: Option<RpkTls>,
    #[serde(default)]
    basic_auth: Option<RpkSasl>,
}

#[derive(Debug, Default, Deserialize)]
struct RpkTls {
    #[serde(default)]
    ca_file: String,
    #[serde(default)]
    cert_file: String,
    #[serde(default)]
    key_file: String,
    #[serde(default)]
    insecure_skip_verify: bool,
}

#[derive(Debug, Default, Deserialize)]
struct RpkSasl {
    #[serde(default)]
    user: String,
    #[serde(default)]
    password: String,
    #[serde(default)]
    mechanism: String,
}

/// The profiles of an rpk.yaml: all of them, or only `profile`. The current rpk
/// profile comes first.
pub fn import_rpk(text: &str, profile: Option<&str>) -> Result<Vec<Imported>, OnboardingError> {
    import_rpk_with(text, profile, &[])
}

/// Like [`import_rpk`]; serverless Cloud profiles (`CLOUD-OIDC`) of an org
/// that a redpanda-cloud provider in `providers` covers authenticate with
/// that provider's login (`provider:NAME`, RFC 0011).
pub fn import_rpk_with(
    text: &str,
    profile: Option<&str>,
    providers: &[crate::config::ProviderConfig],
) -> Result<Vec<Imported>, OnboardingError> {
    let y: RpkYaml =
        serde_yaml_ng::from_str(text).map_err(|e| OnboardingError::Rpk(e.to_string()))?;
    let mut profiles: Vec<&RpkProfile> = y
        .profiles
        .iter()
        .filter(|p| profile.is_none_or(|want| p.name == want))
        .collect();
    if profiles.is_empty() {
        let names: Vec<&str> = y.profiles.iter().map(|p| p.name.as_str()).collect();
        return Err(match profile {
            Some(p) => invalid(format!(
                "rpk profile {p:?} not found; available: {}",
                if names.is_empty() {
                    "none".into()
                } else {
                    names.join(", ")
                }
            )),
            None => invalid("rpk.yaml has no profiles; create one with `rpk profile create`"),
        });
    }
    profiles.sort_by_key(|p| p.name != y.current_profile);
    let current_org = y.current_cloud_auth_org_id.as_str();
    profiles
        .into_iter()
        .map(|p| rpk_profile(p, providers, current_org, &y.cloud_auths))
        .collect()
}

/// The stopgap token of serverless profiles without a redpanda-cloud
/// provider: rpk's current Cloud login.
const RPK_CLOUD_TOKEN: &str = "cmd:rpk cloud auth token";

fn rpk_tls(t: &RpkTls) -> Tls {
    Tls {
        cafile: t.ca_file.clone(),
        clientfile: t.cert_file.clone(),
        clientkeyfile: t.key_file.clone(),
        insecure: t.insecure_skip_verify,
        ..Default::default()
    }
}

fn rpk_org_label(auths: &[RpkCloudAuth], org_id: &str) -> String {
    match auths
        .iter()
        .find(|a| a.org_id == org_id)
        .map(|a| a.organization.as_str())
        .filter(|name| !name.is_empty())
    {
        Some(name) => format!("{name} ({org_id})"),
        None => org_id.to_string(),
    }
}

/// A serverless rpk Cloud profile: `CLOUD-OIDC` and rpk's `TYPE_SERVERLESS`
/// (or no type, in profiles older than rpk's cluster types).
fn rpk_serverless(p: &RpkProfile) -> bool {
    let oidc = p
        .kafka_api
        .sasl
        .as_ref()
        .is_some_and(|s| s.mechanism.eq_ignore_ascii_case("CLOUD-OIDC"));
    let typ = p
        .cloud_cluster
        .as_ref()
        .map_or("", |c| c.cluster_type.as_str());
    oidc && (typ.is_empty() || typ.eq_ignore_ascii_case("TYPE_SERVERLESS"))
}

/// The redpanda-cloud provider for an rpk Cloud profile's org, for a
/// `CLOUD-OIDC` profile.
#[cfg(feature = "redpanda-cloud")]
fn cloud_login<'a>(
    p: &RpkProfile,
    providers: &'a [crate::config::ProviderConfig],
) -> Option<&'a crate::config::ProviderConfig> {
    let org = p.cloud_cluster.as_ref()?.auth_org_id.as_str();
    if !rpk_serverless(p) || org.is_empty() {
        return None;
    }
    providers.iter().find(|q| {
        q.type_id == "redpanda-cloud"
            && q.settings.get("org-id").and_then(|v| v.as_str()) == Some(org)
    })
}

/// A serverless Cloud profile with the provider's Cloud token for Kafka and
/// the registry, linked to the provider like `clusters import`.
#[cfg(feature = "redpanda-cloud")]
fn cloud_oidc_entry(
    p: &RpkProfile,
    q: &crate::config::ProviderConfig,
    tls: Option<Tls>,
    warnings: &mut Vec<String>,
) -> Cluster {
    let id = p
        .cloud_cluster
        .as_ref()
        .map(|c| c.cluster_id.as_str())
        .filter(|id| !id.is_empty());
    let mut c =
        crate::provider::redpanda::serverless_entry(crate::provider::redpanda::Serverless {
            provider: &q.name,
            name: &p.name,
            brokers: p.kafka_api.brokers.clone(),
            registry: None,
            id,
            network: None,
        });
    c.tls = tls;
    let token = format!("{}{}", crate::secret::PROVIDER_PREFIX, q.name);
    if let Some((url, block)) = rpk_serverless_registry(p, &token, warnings) {
        c.schema_registry_url = url;
        c.schema_registry = block;
    }
    c
}

/// The Schema Registry of a serverless rpk profile, with `token` as its bearer
/// token. A bare address is HTTPS, and the Cloud token never goes over plain http.
fn rpk_serverless_registry(
    p: &RpkProfile,
    token: &str,
    warnings: &mut Vec<String>,
) -> Option<(String, Option<SchemaRegistry>)> {
    let sr = p.schema_registry.as_ref()?;
    let addr = sr.addresses.first()?;
    let url = if addr.contains("://") {
        addr.clone()
    } else {
        format!("https://{addr}")
    };
    if !url.to_ascii_lowercase().starts_with("https://") {
        warnings.push(format!(
            "rpk profile {:?}: Schema Registry {url} is not HTTPS, so kaf does not send the Cloud token to it; switch the profile's registry to https:// and import again",
            p.name
        ));
        return Some((url, None));
    }
    let block = SchemaRegistry {
        auth: Some("bearer".into()),
        token: Some(token.into()),
        tls: sr.tls.as_ref().map(rpk_tls),
        ..Default::default()
    };
    Some((url, Some(block)))
}

fn rpk_profile(
    p: &RpkProfile,
    providers: &[crate::config::ProviderConfig],
    current_org: &str,
    auths: &[RpkCloudAuth],
) -> Result<Imported, OnboardingError> {
    let mut warnings = Vec::new();
    let k = &p.kafka_api;
    if k.brokers.is_empty() {
        return Err(invalid(format!(
            "rpk profile {:?} has no kafka_api.brokers",
            p.name
        )));
    }
    let tls = k.tls.as_ref().map(rpk_tls);
    #[cfg(feature = "redpanda-cloud")]
    if let Some(q) = cloud_login(p, providers) {
        let cluster = cloud_oidc_entry(p, q, tls, &mut warnings);
        return Ok(Imported { cluster, warnings });
    }
    #[cfg(not(feature = "redpanda-cloud"))]
    let _ = providers;
    let serverless = rpk_serverless(p);
    let sasl = if serverless {
        Some(Sasl {
            mechanism: "OAUTHBEARER".into(),
            token: RPK_CLOUD_TOKEN.into(),
            ..Default::default()
        })
    } else {
        k.sasl.as_ref().filter(|s| !s.user.is_empty()).map(|s| {
            sasl(
                &if s.mechanism.is_empty() {
                    "SCRAM-SHA-256".into()
                } else {
                    s.mechanism.to_ascii_uppercase()
                },
                &s.user,
                &s.password,
            )
        })
    };
    if serverless {
        let mut note = format!(
            "rpk profile {:?} uses OAUTHBEARER with rpk's current Cloud login token ({RPK_CLOUD_TOKEN}); the token expires (re-run `rpk cloud login`) and must belong to the profile's org",
            p.name
        );
        let profile_org = p
            .cloud_cluster
            .as_ref()
            .map_or("", |c| c.auth_org_id.as_str());
        if !profile_org.is_empty() && profile_org != current_org {
            let profile_label = rpk_org_label(auths, profile_org);
            if current_org.is_empty() {
                note.push_str(&format!(
                    "; this profile belongs to org {profile_label}, but rpk has no current Cloud login"
                ));
            } else {
                note.push_str(&format!(
                    "; this profile belongs to org {profile_label}, but rpk's current Cloud login is for org {}",
                    rpk_org_label(auths, current_org),
                ));
            }
        }
        if cfg!(feature = "redpanda-cloud") {
            note.push_str(
                "; add the org with `kaf provider add redpanda-cloud` and import again, so the entry uses that org's login and refreshes it per connection",
            );
        }
        warnings.push(note);
    } else if sasl.is_none() && p.from_cloud {
        warnings.push(format!(
            "rpk profile {:?} has no SASL user (rpk authenticates with your Redpanda Cloud login); add one with `kaf config edit` or `kaf config add redpanda`",
            p.name
        ));
    }
    let protocol = if serverless {
        "SASL_SSL"
    } else {
        match (sasl.is_some(), tls.is_some()) {
            (true, true) => "SASL_SSL",
            (true, false) => "SASL_PLAINTEXT",
            (false, true) => "SSL",
            (false, false) => "PLAINTEXT",
        }
    };
    let (sr_url, sr_credentials, schema_registry) = match &p.schema_registry {
        _ if serverless => rpk_serverless_registry(p, RPK_CLOUD_TOKEN, &mut warnings)
            .map_or((String::new(), None, None), |(url, block)| {
                (url, None, block)
            }),
        Some(sr) if !sr.addresses.is_empty() => {
            let addr = &sr.addresses[0];
            let url = if addr.contains("://") {
                addr.clone()
            } else if sr.tls.is_some() {
                format!("https://{addr}")
            } else {
                format!("http://{addr}")
            };
            let creds = sr
                .basic_auth
                .as_ref()
                .filter(|a| !a.user.is_empty())
                .or(k.sasl.as_ref().filter(|s| !s.user.is_empty()))
                .map(|a| Credentials {
                    username: a.user.clone(),
                    password: a.password.clone(),
                });
            (url, creds, None)
        }
        _ => (String::new(), None, None),
    };
    Ok(Imported {
        cluster: Cluster {
            name: p.name.clone(),
            provider: Some(Provider::Redpanda.as_str().into()),
            brokers: k.brokers.clone(),
            security_protocol: protocol.into(),
            sasl,
            tls,
            schema_registry_url: sr_url,
            schema_registry_credentials: sr_credentials,
            schema_registry,
            ..Default::default()
        },
        warnings,
    })
}

// ---------------------------------------------------------------------------
// Secret storage

/// Where onboarding puts secrets (RFC 0002 open question 4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum SecretStore {
    /// OS keychain when available, otherwise inline in the (0600) config file.
    #[default]
    Auto,
    Keyring,
    Inline,
}

/// What happened to a cluster's secrets.
#[derive(Debug, PartialEq, Eq)]
pub enum Stored {
    /// No inline secrets to store.
    Nothing,
    /// `n` secrets moved to the OS keychain.
    Keyring(usize),
    /// Kept inline, as requested.
    Inline,
    /// Kept inline because the keychain is unavailable (with the reason).
    InlineFallback(String),
}

fn secret_fields(c: &mut Cluster) -> Vec<(&'static str, &mut String)> {
    let mut v = Vec::new();
    if let Some(s) = &mut c.sasl {
        v.push(("sasl", &mut s.password));
        v.push(("sasl-client-secret", &mut s.client_secret));
        v.push(("sasl-token", &mut s.token));
    }
    if let Some(sr) = &mut c.schema_registry_credentials {
        v.push(("schema-registry", &mut sr.password));
    }
    v
}

/// Moves the cluster's inline secrets into the OS keychain as
/// `keyring:kaf/NAME/FIELD` references, according to `store`. Values that are
/// already references (`env:`, `cmd:`, ...) are left alone.
pub fn store_secrets(c: &mut Cluster, store: SecretStore) -> Result<Stored, OnboardingError> {
    let (stored, undo) = store_secrets_undoable(c, store)?;
    undo.keep();
    Ok(stored)
}

/// What a keychain entry holds now, `None` when there is none. Other read
/// errors are errors: an undo must not delete what it could not read.
fn current(r: &KeyringRef) -> Result<Option<String>, secret::SecretError> {
    match secret::resolve(&r.reference()) {
        Ok(v) => Ok(Some(v)),
        Err(secret::SecretError::KeyringNotFound(_)) => Ok(None),
        Err(e) => Err(e),
    }
}

/// Keychain writes that are put back when dropped, unless kept: earlier
/// values return, new ones are deleted. A save that fails or is refused
/// leaves the keychain as it was.
#[must_use = "dropping it undoes the keychain writes"]
#[derive(Debug, Default)]
pub struct SecretUndo(Vec<(KeyringRef, Option<String>)>);

impl SecretUndo {
    /// The change was saved: keep the new values.
    pub fn keep(mut self) {
        self.0.clear();
    }

    fn extend(&mut self, mut other: Self) {
        self.0.append(&mut other.0);
    }
}

impl Drop for SecretUndo {
    fn drop(&mut self) {
        for (r, previous) in self.0.drain(..).rev() {
            let _ = match previous {
                Some(v) => secret::keyring_store(&r, &v).map(drop),
                None => secret::keyring_delete(&r).map(drop),
            };
        }
    }
}

/// [`store_secrets`] that can be undone: drop the [`SecretUndo`] when the
/// entry is not saved after all. Each entry's earlier value is read right
/// before it is written.
pub fn store_secrets_undoable(
    c: &mut Cluster,
    store: SecretStore,
) -> Result<(Stored, SecretUndo), OnboardingError> {
    let name = c.name.clone();
    let mut fields: Vec<_> = secret_fields(c)
        .into_iter()
        .filter(|(_, v)| !v.is_empty() && !secret::is_reference(v))
        .collect();
    if fields.is_empty() {
        return Ok((Stored::Nothing, SecretUndo::default()));
    }
    if store == SecretStore::Inline {
        return Ok((Stored::Inline, SecretUndo::default()));
    }
    let mut undo = SecretUndo::default();
    let mut originals = Vec::new();
    let mut failed = None;
    for (field, value) in &mut fields {
        let r = KeyringRef::for_cluster(&name, field);
        let written = current(&r)
            .and_then(|previous| secret::keyring_store(&r, value).map(|re| (previous, re)));
        match written {
            Ok((previous, reference)) => {
                undo.0.push((r, previous));
                originals.push(std::mem::replace(*value, reference));
            }
            Err(e) => {
                failed = Some(e);
                break;
            }
        }
    }
    let Some(e) = failed else {
        return Ok((Stored::Keyring(undo.0.len()), undo));
    };
    // All inline or all keychain: what was stored so far goes back.
    drop(undo);
    for ((_, v), original) in fields.iter_mut().zip(originals) {
        **v = original;
    }
    match store {
        SecretStore::Keyring => Err(e.into()),
        _ => Ok((Stored::InlineFallback(e.to_string()), SecretUndo::default())),
    }
}

/// Moves the keychain secrets kaf stored for an entry named `old`
/// (`keyring:kaf/OLD/FIELD`) to `kaf/NEW/FIELD` and rewrites the references
/// in `c`, so a renamed entry keeps owning them. Returns `(old, new)` pairs:
/// delete the old ones once the config is saved. On error the keychain is as
/// before. To undo the copies when the save fails, use [`replace_cluster`].
pub fn rename_secrets(
    c: &mut Cluster,
    old: &str,
    new: &str,
) -> Result<Vec<(KeyringRef, KeyringRef)>, OnboardingError> {
    let (moved, undo) = rename_secrets_undoable(c, old, new)?;
    undo.keep();
    Ok(moved)
}

/// [`rename_secrets`] whose copies are undone (the targets' earlier values
/// come back) unless kept.
fn rename_secrets_undoable(
    c: &mut Cluster,
    old: &str,
    new: &str,
) -> Result<(Vec<(KeyringRef, KeyringRef)>, SecretUndo), OnboardingError> {
    let prefix = format!("{old}/");
    let mut work = c.clone();
    let mut moved: Vec<(KeyringRef, KeyringRef)> = Vec::new();
    let mut undo = SecretUndo::default();
    for (_, v) in secret_fields(&mut work) {
        let Some(r) = KeyringRef::from_value(v) else {
            continue;
        };
        let Some(field) = r
            .account
            .strip_prefix(&prefix)
            .filter(|_| r.service == secret::KEYRING_SERVICE)
        else {
            continue;
        };
        let target = KeyringRef::for_cluster(new, field);
        let previous = secret::resolve(&r.reference()).and_then(|s| {
            let previous = current(&target)?;
            secret::keyring_store(&target, &s).map(|_| previous)
        })?;
        undo.0.push((target.clone(), previous));
        *v = target.reference();
        moved.push((r, target));
    }
    *c = work;
    Ok((moved, undo))
}

/// What [`replace_cluster`] did besides saving.
#[derive(Debug, Default)]
pub struct Replaced {
    /// Keychain secrets moved to the new name.
    pub moved: usize,
    /// Old keychain entries that could not be deleted, with the reason.
    pub leftover: Vec<(KeyringRef, String)>,
}

/// Replaces the entry `old` with `cluster` and saves. A new name takes the
/// current cluster and the keychain secrets kaf stored under the old name
/// along ([`rename_secrets`]). On failure the config, the file and the
/// keychain are as before.
pub fn replace_cluster(
    config: &mut crate::config::Config,
    at: &crate::config::ConfigPath,
    old: &str,
    cluster: Cluster,
) -> Result<Replaced, AddError> {
    replace_cluster_checked(config, at, old, cluster, &|| Ok(()))
}

/// [`replace_cluster`] that asks `before_save` first; its error undoes the
/// keychain moves like a failed save.
pub fn replace_cluster_checked(
    config: &mut crate::config::Config,
    at: &crate::config::ConfigPath,
    old: &str,
    mut cluster: Cluster,
    before_save: add::BeforeSave<'_>,
) -> Result<Replaced, AddError> {
    let pos = config
        .clusters
        .iter()
        .position(|c| c.name == old)
        .ok_or_else(|| crate::config::ConfigError::UnknownCluster(old.to_string()))?;
    let new = cluster.name.clone();
    let mut next = config.clone();
    let (moved, undo) = if new == old {
        (Vec::new(), SecretUndo::default())
    } else {
        next.rename_cluster(old, &new)?;
        // Before the keychain changes: a refusal leaves it alone.
        before_save()?;
        rename_secrets_undoable(&mut cluster, old, &new)?
    };
    next.clusters[pos] = cluster;
    before_save().and_then(|()| next.save(at))?;
    undo.keep();
    *config = next;
    let leftover = moved
        .iter()
        .filter_map(|(o, _)| {
            secret::keyring_delete(o)
                .err()
                .map(|e| (o.clone(), e.to_string()))
        })
        .collect();
    Ok(Replaced {
        moved: moved.len(),
        leftover,
    })
}

/// Keychain entries kaf created for this cluster (`keyring:kaf/NAME/...`).
pub fn owned_keyring_refs(c: &Cluster) -> Vec<KeyringRef> {
    let mut c = c.clone();
    let prefix = format!("{}/", c.name);
    secret_fields(&mut c)
        .into_iter()
        .filter_map(|(_, v)| KeyringRef::from_value(v))
        .filter(|r| r.service == secret::KEYRING_SERVICE && r.account.starts_with(&prefix))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::profile::{Overrides, Profile};

    #[test]
    fn renaming_moves_only_owned_secrets_and_fails_without_a_keychain() {
        let mut c = Cluster {
            name: "a".into(),
            sasl: Some(Sasl {
                password: "env:PW".into(),
                token: "keyring:other/a/sasl-token".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let before = format!("{c:?}");
        assert!(rename_secrets(&mut c, "a", "b").unwrap().is_empty());
        assert_eq!(format!("{c:?}"), before);
        // Without a keychain (or without the secret) the copy fails and the
        // entry keeps its references.
        c.sasl.as_mut().unwrap().password = "keyring:kaf/a/sasl".into();
        let unchanged = c.sasl.as_ref().unwrap().password.clone();
        let e = rename_secrets(&mut c, "a", "b-kaf-test-none")
            .unwrap_err()
            .to_string();
        assert!(e.contains("kaf/a/sasl"), "{e}");
        assert_eq!(c.sasl.as_ref().unwrap().password, unchanged);
    }

    fn owned(name: &str) -> Cluster {
        Cluster {
            name: name.into(),
            brokers: vec!["x:1".into()],
            security_protocol: "SASL_PLAINTEXT".into(),
            sasl: Some(Sasl {
                mechanism: "PLAIN".into(),
                username: "u".into(),
                password: format!("keyring:kaf/{name}/sasl"),
                ..Default::default()
            }),
            schema_registry_credentials: Some(Credentials {
                username: "s".into(),
                password: format!("keyring:kaf/{name}/schema-registry"),
            }),
            ..Default::default()
        }
    }

    fn seeded(name: &str) {
        for (field, v) in [("sasl", "pw1"), ("schema-registry", "pw2")] {
            secret::keyring_store(&KeyringRef::for_cluster(name, field), v).unwrap();
        }
    }

    #[test]
    fn replace_cluster_moves_owned_secrets_with_the_name() {
        secret::memory::with(|| {
            seeded("a");
            let dir = tempfile::tempdir().unwrap();
            let at = crate::config::ConfigPath {
                path: dir.path().join("config"),
                explicit: true,
            };
            let mut config = crate::config::Config::default();
            config.add_cluster(owned("a")).unwrap();
            config
                .add_cluster(Cluster {
                    name: "z".into(),
                    ..Default::default()
                })
                .unwrap();
            config.use_cluster("a").unwrap();
            let mut c = owned("a");
            c.name = "b".into();
            let r = replace_cluster(&mut config, &at, "a", c).unwrap();
            assert_eq!((r.moved, r.leftover.len()), (2, 0));
            assert_eq!(
                secret::memory::accounts("kaf"),
                ["b/sasl", "b/schema-registry"]
            );
            let b = config.cluster("b").unwrap();
            assert_eq!(b.sasl.as_ref().unwrap().password, "keyring:kaf/b/sasl");
            assert_eq!(
                secret::resolve(&b.sasl.as_ref().unwrap().password).unwrap(),
                "pw1"
            );
            assert_eq!(
                b.schema_registry_credentials.as_ref().unwrap().password,
                "keyring:kaf/b/schema-registry"
            );
            assert_eq!(config.current_cluster, "b");
            assert_eq!(config.clusters[0].name, "b");
            let saved = crate::config::Config::load(&at).unwrap();
            assert_eq!(
                saved.cluster("b").unwrap().sasl.as_ref().unwrap().password,
                "keyring:kaf/b/sasl"
            );
            // Same name: nothing moves.
            let r = replace_cluster(&mut config, &at, "b", owned("b")).unwrap();
            assert_eq!(r.moved, 0);
            assert!(matches!(
                replace_cluster(&mut config, &at, "nope", owned("x")),
                Err(AddError::Config(_))
            ));
            let mut taken = owned("b");
            taken.name = "z".into();
            assert!(matches!(
                replace_cluster(&mut config, &at, "b", taken),
                Err(AddError::Config(_))
            ));
            assert_eq!(
                secret::memory::accounts("kaf"),
                ["b/sasl", "b/schema-registry"]
            );
        });
    }

    #[test]
    fn a_failed_save_or_copy_leaves_the_keychain_as_it_was() {
        secret::memory::with(|| {
            seeded("a");
            let dir = tempfile::tempdir().unwrap();
            let target = dir.path().join("config");
            std::fs::create_dir(&target).unwrap();
            let at = crate::config::ConfigPath {
                path: target,
                explicit: true,
            };
            let mut config = crate::config::Config::default();
            config.add_cluster(owned("a")).unwrap();
            let mut c = owned("a");
            c.name = "b".into();
            assert!(matches!(
                replace_cluster(&mut config, &at, "a", c),
                Err(AddError::Config(_))
            ));
            assert_eq!(
                secret::memory::accounts("kaf"),
                ["a/sasl", "a/schema-registry"]
            );
            assert!(config.cluster("a").is_some());

            // The second secret is missing: the first copy is rolled back.
            secret::keyring_delete(&KeyringRef::for_cluster("a", "schema-registry")).unwrap();
            let mut c = owned("a");
            let e = rename_secrets(&mut c, "a", "b").unwrap_err().to_string();
            assert!(e.contains("kaf/a/schema-registry"), "{e}");
            assert_eq!(secret::memory::accounts("kaf"), ["a/sasl"]);
            assert_eq!(c.sasl.as_ref().unwrap().password, "keyring:kaf/a/sasl");
        });
    }

    fn validate(c: &Cluster) {
        let mut cfg = crate::config::Config::default();
        cfg.add_cluster(c.clone()).unwrap();
        Profile::select(
            &cfg,
            &Overrides {
                cluster: Some(c.name.clone()),
                ..Default::default()
            },
        )
        .unwrap()
        .validate()
        .unwrap();
    }

    const CONSOLE_PROPERTIES: &str = r#"
# Required connection configs for Kafka producer, consumer, and admin
bootstrap.servers=pkc-abc12.eu-central-1.aws.confluent.cloud:9092
security.protocol=SASL_SSL
sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username='KEY123' password='se=cr;et';
sasl.mechanism=PLAIN
# Required for correctness in Apache Kafka clients prior to 2.6
client.dns.lookup=use_all_dns_ips

# Best practice for higher availability in Apache Kafka clients prior to 3.0
session.timeout.ms=45000

# Required connection configs for Confluent Cloud Schema Registry
schema.registry.url=https://psrc-xyz.eu-central-1.aws.confluent.cloud
basic.auth.credentials.source=USER_INFO
basic.auth.user.info=SRKEY:SRSECRET
"#;

    #[test]
    fn properties_syntax() {
        let p = parse_properties(
            "# c\n! c\na=1\nb : 2\nc 3\nlong = one \\\n    two\nesc\\=key=v\\tx\nempty=\n",
        );
        assert_eq!(p["a"], "1");
        assert_eq!(p["b"], "2");
        assert_eq!(p["c"], "3");
        assert_eq!(p["long"], "one two");
        assert_eq!(p["esc=key"], "v\tx");
        assert_eq!(p["empty"], "");
    }

    #[test]
    fn jaas_options() {
        let j = parse_jaas(
            r#"org.apache.kafka.common.security.plain.PlainLoginModule required username="a b" password='p"w' extension_logicalCluster=lkc-1;"#,
        );
        assert_eq!(
            j.module,
            "org.apache.kafka.common.security.plain.PlainLoginModule"
        );
        assert_eq!(j.options["username"], "a b");
        assert_eq!(j.options["password"], "p\"w");
        assert_eq!(j.options["extension_logicalCluster"], "lkc-1");
    }

    #[test]
    fn confluent_console_properties() {
        let i = from_properties("prod", &parse_properties(CONSOLE_PROPERTIES)).unwrap();
        let c = &i.cluster;
        assert_eq!(c.provider.as_deref(), Some("confluent"));
        assert_eq!(
            c.brokers,
            vec!["pkc-abc12.eu-central-1.aws.confluent.cloud:9092"]
        );
        assert_eq!(c.security_protocol, "SASL_SSL");
        let s = c.sasl.as_ref().unwrap();
        assert_eq!(
            (
                s.mechanism.as_str(),
                s.username.as_str(),
                s.password.as_str()
            ),
            ("PLAIN", "KEY123", "se=cr;et")
        );
        assert_eq!(
            c.schema_registry_url,
            "https://psrc-xyz.eu-central-1.aws.confluent.cloud"
        );
        let sr = c.schema_registry_credentials.as_ref().unwrap();
        assert_eq!(
            (sr.username.as_str(), sr.password.as_str()),
            ("SRKEY", "SRSECRET")
        );
        assert!(i.warnings.is_empty());
        validate(c);
    }

    #[test]
    fn placeholders_are_reported() {
        let text = CONSOLE_PROPERTIES.replace("KEY123", "{{ CLUSTER_API_KEY }}");
        let i = from_properties("prod", &parse_properties(&text)).unwrap();
        let err = check_placeholders(&i.cluster, "").unwrap_err();
        assert!(err.to_string().contains("{{ CLUSTER_API_KEY }}"), "{err}");
        let ok = from_properties("prod", &parse_properties(CONSOLE_PROPERTIES)).unwrap();
        check_placeholders(&ok.cluster, "").unwrap();
    }

    #[test]
    fn librdkafka_oauth_and_tls_properties() {
        let p = parse_properties(
            "bootstrap.servers=a:9093,b:9093\nsecurity.protocol=sasl_ssl\nsasl.mechanisms=OAUTHBEARER\nsasl.oauthbearer.method=oidc\nsasl.oauthbearer.client.id=cid\nsasl.oauthbearer.client.secret=cs\nsasl.oauthbearer.token.endpoint.url=https://idp/token\nsasl.oauthbearer.scope=kafka\nsasl.oauthbearer.extensions=logicalCluster=lkc-1,identityPoolId=pool-2\nssl.ca.location=/ca.pem\nssl.certificate.location=/c.pem\nssl.key.location=/c.key\n",
        );
        let i = from_properties("o", &p).unwrap();
        let s = i.cluster.sasl.as_ref().unwrap();
        assert_eq!(
            (
                s.client_id.as_str(),
                s.client_secret.as_str(),
                s.token_url.as_str()
            ),
            ("cid", "cs", "https://idp/token")
        );
        assert_eq!(s.scopes, vec!["kafka"]);
        assert_eq!(s.extensions["identityPoolId"], "pool-2");
        let t = i.cluster.tls.as_ref().unwrap();
        assert_eq!(
            (t.cafile.as_str(), t.clientfile.as_str()),
            ("/ca.pem", "/c.pem")
        );
        assert_eq!(i.cluster.brokers.len(), 2);
        validate(&i.cluster);
    }

    #[test]
    fn unsupported_properties_warn_or_fail() {
        let p = parse_properties(
            "bootstrap.servers=a:9093\nsecurity.protocol=SSL\nssl.truststore.location=/t.jks\n",
        );
        let i = from_properties("j", &p).unwrap();
        assert_eq!(i.warnings.len(), 1);
        let p = parse_properties("bootstrap.servers=a:9093\nsecurity.protocol=SASL_PLAINTEXT\n");
        assert!(
            from_properties("k", &p)
                .unwrap_err()
                .to_string()
                .contains("GSSAPI")
        );
        assert!(from_properties("x", &BTreeMap::new()).is_err());
    }

    #[test]
    fn ccloud_import_kaf_0_2_file() {
        let text = "bootstrap.servers=pkc-1.us-west-2.aws.confluent.cloud:9092\nsasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username=\"K\" password=\"S\";\nssl.endpoint.identification.algorithm=https\nsasl.mechanism=PLAIN\n";
        let i = import_ccloud(text).unwrap();
        assert_eq!(i.cluster.name, CCLOUD_CLUSTER);
        assert_eq!(i.cluster.security_protocol, "SASL_SSL");
        assert_eq!(i.cluster.sasl.as_ref().unwrap().username, "K");
        validate(&i.cluster);

        // Importing twice updates one entry (audit S7).
        let mut cfg = crate::config::Config::default();
        assert!(!cfg.upsert_cluster(import_ccloud(text).unwrap().cluster));
        assert!(cfg.upsert_cluster(import_ccloud(text).unwrap().cluster));
        assert_eq!(cfg.clusters.len(), 1);
        assert!(import_ccloud("bootstrap.servers=x:1\n").is_err());
    }

    const RPK_YAML: &str = r#"
version: 6
globals: {prompt: ""}
current_profile: cloud
current_cloud_auth_org_id: org-a
cloud_auth:
  - name: sso
    organization: Acme
    org_id: org-a
    kind: sso
    auth_token: cloud-token-must-not-leak
  - name: other
    organization: Other Org
    org_id: org-b
    kind: sso
profiles:
  - name: local
    kafka_api:
      brokers: [127.0.0.1:19092]
    schema_registry:
      addresses: [127.0.0.1:18081]
  - name: cloud
    from_cloud: true
    kafka_api:
      brokers: [seed-1.abc.fmc.prd.cloud.redpanda.com:9092]
      tls: {}
      sasl: {user: alice, password: pw, mechanism: scram-sha-512}
    schema_registry:
      addresses: [https://schema-registry-1.abc.fmc.prd.cloud.redpanda.com:30081]
      tls: {}
  - name: serverless
    from_cloud: true
    cloud_cluster:
      auth_org_id: org-a
      cluster_type: TYPE_SERVERLESS
    kafka_api:
      brokers: [x.any.us-east-1.mpx.prd.cloud.redpanda.com:9092]
      tls: {}
      sasl: {mechanism: CLOUD-OIDC}
    schema_registry:
      addresses: [x.any.us-east-1.mpx.prd.cloud.redpanda.com:30081]
      tls: {}
"#;

    fn rpk_cloud_yaml(current_org: &str) -> String {
        format!(
            r#"version: 6
current_profile: sls
current_cloud_auth_org_id: {current_org}
cloud_auth:
  - name: sso
    organization: Acme
    org_id: org-a
    kind: sso
  - name: other
    organization: Other Org
    org_id: org-b
    kind: sso
profiles:
  - name: sls
    from_cloud: true
    cloud_cluster: {{auth_org_id: org-b, cluster_type: TYPE_SERVERLESS}}
    kafka_api:
      brokers: [x.any.us-east-1.mpx.prd.cloud.redpanda.com:9092]
      tls: {{}}
      sasl: {{mechanism: CLOUD-OIDC}}
    schema_registry:
      addresses: [sr.example.com:30081]
      tls: {{}}
      basic_auth: {{user: not-cloud, password: not-a-cloud-token}}
  - name: dedicated-no-user
    from_cloud: true
    cloud_cluster: {{auth_org_id: org-a}}
    kafka_api:
      brokers: [seed-1.abc.fmc.prd.cloud.redpanda.com:9092]
      tls: {{}}
"#
        )
    }

    #[test]
    fn rpk_profiles() {
        let all = import_rpk(RPK_YAML, None).unwrap();
        let names: Vec<&str> = all.iter().map(|i| i.cluster.name.as_str()).collect();
        assert_eq!(names, vec!["cloud", "local", "serverless"], "current first");
        let cloud = &all[0].cluster;
        assert_eq!(cloud.security_protocol, "SASL_SSL");
        let s = cloud.sasl.as_ref().unwrap();
        assert_eq!(
            (s.mechanism.as_str(), s.username.as_str()),
            ("SCRAM-SHA-512", "alice")
        );
        assert_eq!(
            cloud.schema_registry_credentials.as_ref().unwrap().username,
            "alice",
            "SR defaults to Kafka creds"
        );
        validate(cloud);
        let local = &all[1].cluster;
        assert_eq!(local.security_protocol, "PLAINTEXT");
        assert_eq!(local.schema_registry_url, "http://127.0.0.1:18081");
        validate(local);
        let sls = &all[2];
        assert_eq!(sls.cluster.security_protocol, "SASL_SSL");
        let s = sls.cluster.sasl.as_ref().unwrap();
        assert_eq!(s.mechanism, "OAUTHBEARER");
        assert_eq!(s.username, "");
        assert_eq!(s.token, RPK_CLOUD_TOKEN);
        let sr = sls.cluster.schema_registry.as_ref().unwrap();
        assert_eq!(sr.auth.as_deref(), Some("bearer"));
        assert_eq!(sr.token.as_deref(), Some(RPK_CLOUD_TOKEN));
        assert!(sls.cluster.schema_registry_credentials.is_none());
        assert_eq!(sls.warnings.len(), 1);
        assert!(sls.warnings[0].contains("expires"));
        assert!(sls.warnings[0].contains("profile's org"));
        assert_eq!(
            sls.warnings[0].contains("kaf provider add redpanda-cloud"),
            cfg!(feature = "redpanda-cloud"),
            "without a provider for the org, the stopgap says how to get one: {}",
            sls.warnings[0]
        );
        assert!(
            !sls.warnings[0].contains("belongs to org"),
            "the profile's org is rpk's current login: {}",
            sls.warnings[0]
        );
        assert!(!sls.warnings[0].contains("cloud-token-must-not-leak"));
        assert!(!format!("{sls:?}").contains("cloud-token-must-not-leak"));
        assert!(!format!("{:?}", sls.cluster).contains("cloud-token-must-not-leak"));
        validate(&sls.cluster);

        assert_eq!(import_rpk(RPK_YAML, Some("local")).unwrap().len(), 1);
        let err = import_rpk(RPK_YAML, Some("nope")).unwrap_err().to_string();
        assert!(err.contains("local, cloud, serverless"), "{err}");
        assert!(import_rpk("profiles: 3", None).is_err());
    }

    #[test]
    fn rpk_serverless_warns_about_org_mismatch_and_dedicated_stays_unchanged() {
        let all = import_rpk(&rpk_cloud_yaml("org-a"), None).unwrap();
        let sls = &all[0];
        assert_eq!(sls.cluster.name, "sls");
        assert_eq!(sls.cluster.sasl.as_ref().unwrap().token, RPK_CLOUD_TOKEN);
        assert_eq!(sls.cluster.security_protocol, "SASL_SSL");
        assert_eq!(
            sls.cluster.schema_registry_url,
            "https://sr.example.com:30081"
        );
        assert!(sls.cluster.schema_registry_credentials.is_none());
        let sr = sls.cluster.schema_registry.as_ref().unwrap();
        assert_eq!(sr.auth.as_deref(), Some("bearer"));
        assert_eq!(sr.token.as_deref(), Some(RPK_CLOUD_TOKEN));
        assert_eq!(sls.warnings.len(), 1);
        let warning = &sls.warnings[0];
        assert!(
            warning.contains("this profile belongs to org Other Org (org-b)"),
            "{warning}"
        );
        assert!(
            warning.contains("rpk's current Cloud login is for org Acme (org-a)"),
            "{warning}"
        );

        let dedicated = &all[1];
        assert_eq!(dedicated.cluster.name, "dedicated-no-user");
        assert!(dedicated.cluster.sasl.is_none());
        assert_eq!(dedicated.cluster.security_protocol, "SSL");
        assert_eq!(dedicated.warnings.len(), 1);
        assert!(
            dedicated.warnings[0].contains("has no SASL user"),
            "{}",
            dedicated.warnings[0]
        );

        let no_current = import_rpk(&rpk_cloud_yaml(""), None).unwrap();
        assert_eq!(no_current[0].warnings.len(), 1);
        assert!(
            no_current[0].warnings[0]
                .contains("belongs to org Other Org (org-b), but rpk has no current Cloud login"),
            "{}",
            no_current[0].warnings[0]
        );
    }

    #[test]
    fn rpk_serverless_stopgap_forces_tls_and_keeps_the_token_off_plain_http() {
        let yaml = r#"
current_cloud_auth_org_id: org-a
cloud_auth:
  - {name: unnamed, org_id: org-z, organization: ""}
profiles:
  - name: no-tls
    cloud_cluster: {auth_org_id: org-z, cluster_type: TYPE_SERVERLESS}
    kafka_api:
      brokers: [x.example:9092]
      sasl: {mechanism: CLOUD-OIDC}
    schema_registry:
      addresses: [sr.example:30081]
      tls: {ca_file: /etc/ca.pem, cert_file: /etc/c.pem, key_file: /etc/k.pem, insecure_skip_verify: true}
  - name: plain-sr
    cloud_cluster: {auth_org_id: org-a, cluster_type: TYPE_SERVERLESS}
    kafka_api:
      brokers: [x.example:9092]
      sasl: {mechanism: CLOUD-OIDC}
    schema_registry:
      addresses: [sr.example:30082, http://sr.example:8081]
  - name: plain-sr-url
    cloud_cluster: {auth_org_id: org-a, cluster_type: TYPE_SERVERLESS}
    kafka_api:
      brokers: [x.example:9092]
      sasl: {mechanism: CLOUD-OIDC}
    schema_registry:
      addresses: [HTTP://sr.example:8081]
"#;
        let all = import_rpk(yaml, None).unwrap();
        let c = &all[0].cluster;
        assert_eq!(
            c.security_protocol, "SASL_SSL",
            "Cloud listeners are TLS-only"
        );
        assert!(c.tls.is_none());
        assert_eq!(c.schema_registry_url, "https://sr.example:30081");
        let tls = c.schema_registry.as_ref().unwrap().tls.as_ref().unwrap();
        assert_eq!(
            (
                tls.cafile.as_str(),
                tls.clientfile.as_str(),
                tls.clientkeyfile.as_str(),
                tls.insecure
            ),
            ("/etc/ca.pem", "/etc/c.pem", "/etc/k.pem", true)
        );
        assert!(
            all[0].warnings[0].contains("belongs to org org-z, but"),
            "an org with an empty name is shown by id: {}",
            all[0].warnings[0]
        );
        validate(c);

        let bare = &all[1].cluster;
        assert_eq!(bare.schema_registry_url, "https://sr.example:30082");
        assert_eq!(
            bare.schema_registry.as_ref().unwrap().token.as_deref(),
            Some(RPK_CLOUD_TOKEN),
            "a bare address without a tls block is HTTPS"
        );

        let plain = &all[2];
        assert_eq!(plain.cluster.schema_registry_url, "HTTP://sr.example:8081");
        assert!(
            plain.cluster.schema_registry.is_none()
                && plain.cluster.schema_registry_credentials.is_none(),
            "no Cloud token over plain http"
        );
        assert_eq!(plain.warnings.len(), 2, "{:?}", plain.warnings);
        assert!(
            plain.warnings[1].contains("not HTTPS") && plain.warnings[1].contains("import again"),
            "{}",
            plain.warnings[1]
        );
    }

    #[test]
    #[cfg(feature = "redpanda-cloud")]
    fn rpk_cloud_oidc_profiles_use_the_provider_of_their_org() {
        let yaml = r#"
profiles:
  - name: sandbox
    from_cloud: true
    cloud_cluster: {cluster_id: s1, auth_org_id: org-acme, cluster_type: TYPE_SERVERLESS}
    kafka_api:
      brokers: [s1.serverless.example:9092]
      tls: {}
      sasl: {mechanism: CLOUD-OIDC}
    schema_registry:
      addresses: [sr-s1.example]
"#;
        let provider = |org: &str| crate::config::ProviderConfig {
            name: "acme".into(),
            type_id: "redpanda-cloud".into(),
            settings: serde_yaml_ng::from_str(&format!("{{org-id: {org}}}")).unwrap(),
        };
        // Without a provider for the org: the rpk-token stopgap, not linked.
        for none in [vec![], vec![provider("org-other")]] {
            let got = import_rpk_with(yaml, None, &none).unwrap();
            let c = &got[0].cluster;
            assert_eq!(c.sasl.as_ref().unwrap().token, RPK_CLOUD_TOKEN);
            assert!(c.source.is_none(), "another org's provider is not used");
        }

        let dedicated = yaml.replace(
            "cluster_type: TYPE_SERVERLESS",
            "cluster_type: TYPE_DEDICATED",
        );
        let d = import_rpk_with(&dedicated, None, &[provider("org-acme")]).unwrap();
        assert!(
            d[0].cluster.sasl.is_none() && d[0].cluster.source.is_none(),
            "a dedicated cluster's listeners reject the Cloud token: not linked"
        );
        assert!(
            d[0].warnings[0].contains("kaf config add redpanda"),
            "{:?}",
            d[0].warnings
        );
        let untyped = yaml.replace(", cluster_type: TYPE_SERVERLESS", "");
        let u = import_rpk_with(&untyped, None, &[provider("org-acme")]).unwrap();
        assert_eq!(
            u[0].cluster.sasl.as_ref().unwrap().token,
            "provider:acme",
            "profiles from before rpk's cluster types"
        );
        assert!(u[0].cluster.source.is_some());

        let with_tls = yaml.replace(
            "addresses: [sr-s1.example]",
            "addresses: [sr-s1.example]\n      tls: {ca_file: /etc/ca.pem}",
        );
        let t = import_rpk_with(&with_tls, None, &[provider("org-acme")]).unwrap();
        let sr = t[0].cluster.schema_registry.as_ref().unwrap();
        assert_eq!(
            (
                sr.token.as_deref(),
                sr.tls.as_ref().map(|t| t.cafile.as_str())
            ),
            (Some("provider:acme"), Some("/etc/ca.pem"))
        );
        let plain = yaml.replace("[sr-s1.example]", "[http://sr-s1.example]");
        let h = import_rpk_with(&plain, None, &[provider("org-acme")]).unwrap();
        assert_eq!(h[0].cluster.schema_registry_url, "http://sr-s1.example");
        assert!(
            h[0].cluster.schema_registry.is_none(),
            "no Cloud token over plain http"
        );
        assert_eq!(h[0].cluster.sasl.as_ref().unwrap().token, "provider:acme");
        assert!(
            h[0].warnings[0].contains("not HTTPS"),
            "{:?}",
            h[0].warnings
        );

        let got = import_rpk_with(yaml, None, &[provider("org-acme")]).unwrap();
        assert!(got[0].warnings.is_empty(), "{:?}", got[0].warnings);
        let c = &got[0].cluster;
        assert_eq!(c.security_protocol, "SASL_SSL");
        assert_eq!(c.provider.as_deref(), Some("redpanda"));
        let s = c.sasl.as_ref().unwrap();
        assert_eq!(
            (s.mechanism.as_str(), s.token.as_str()),
            ("OAUTHBEARER", "provider:acme")
        );
        assert_eq!(c.schema_registry_url, "https://sr-s1.example");
        let sr = c.schema_registry.as_ref().unwrap();
        assert_eq!(sr.token.as_deref(), Some("provider:acme"));
        let src = c.source.as_ref().unwrap();
        assert_eq!(
            (src.provider.as_str(), src.id.as_str(), src.kind.as_str()),
            ("acme", "s1", "serverless")
        );
        validate(c);
    }

    #[test]
    fn providers() {
        let c = confluent(
            "cc",
            ConfluentInput {
                bootstrap: vec!["pkc-1.confluent.cloud:9092".into()],
                api_key: "k".into(),
                api_secret: "s".into(),
                sr_url: Some("https://sr".into()),
                sr_api_key: Some("sk".into()),
                sr_api_secret: Some("ss".into()),
            },
        )
        .unwrap();
        assert_eq!(c.security_protocol, "SASL_SSL");
        validate(&c);
        assert!(
            confluent(
                "cc",
                ConfluentInput {
                    bootstrap: vec!["a:1".into()],
                    ..Default::default()
                }
            )
            .is_err()
        );

        let r = redpanda(
            "rp",
            RedpandaInput {
                bootstrap: vec!["seed:9092".into()],
                user: "u".into(),
                password: "p".into(),
                mechanism: None,
                sr_url: Some("https://sr".into()),
            },
        )
        .unwrap();
        assert_eq!(r.sasl.as_ref().unwrap().mechanism, "SCRAM-SHA-256");
        assert_eq!(
            r.schema_registry_credentials.as_ref().unwrap().password,
            "p"
        );
        validate(&r);

        let m = msk(
            "m",
            MskInput {
                bootstrap: vec!["b-1.x.c2.kafka.eu-west-1.amazonaws.com:9098".into()],
                auth: MskAuth::Iam,
                profile: Some("prod".into()),
                region: None,
            },
        )
        .unwrap();
        assert_eq!(m.sasl.as_ref().unwrap().mechanism, "AWS_MSK_IAM");
        assert_eq!(m.aws.as_ref().unwrap().profile.as_deref(), Some("prod"));
        validate(&m);
        assert!(msk_port_hint(&MskAuth::Iam, &m.brokers).is_none());
        assert!(
            msk_port_hint(&MskAuth::Iam, &["b-1:9092".into()])
                .unwrap()
                .contains("9098")
        );

        let e = eventhubs(
            "eh",
            "Endpoint=sb://myns.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=abc=",
        )
        .unwrap();
        assert_eq!(e.brokers, vec!["myns.servicebus.windows.net:9093"]);
        assert_eq!(e.sasl.as_ref().unwrap().username, "$ConnectionString");
        validate(&e);
        assert!(eventhubs("eh", "garbage").is_err());
        assert!(
            redpanda(
                "x",
                RedpandaInput {
                    bootstrap: vec!["nohost".into()],
                    user: "u".into(),
                    password: "p".into(),
                    ..Default::default()
                }
            )
            .is_err()
        );
    }

    #[test]
    fn secrets_inline_and_references() {
        let mut c = redpanda(
            "auth-rp",
            RedpandaInput {
                bootstrap: vec!["a:1".into()],
                user: "u".into(),
                password: "env:PW".into(),
                ..Default::default()
            },
        )
        .unwrap();
        // References are never moved.
        assert_eq!(
            store_secrets(&mut c, SecretStore::Keyring).unwrap(),
            Stored::Nothing
        );
        c.sasl.as_mut().unwrap().password = "pw".into();
        assert_eq!(
            store_secrets(&mut c, SecretStore::Inline).unwrap(),
            Stored::Inline
        );
        assert_eq!(c.sasl.as_ref().unwrap().password, "pw");
        c.sasl.as_mut().unwrap().password = "keyring:kaf/auth-rp/sasl".into();
        c.schema_registry_credentials = Some(Credentials {
            username: "u".into(),
            password: "keyring:other/x".into(),
        });
        let owned = owned_keyring_refs(&c);
        assert_eq!(owned, vec![KeyringRef::for_cluster("auth-rp", "sasl")]);
    }
}
