//! The doctor's result: a list of steps with status, timing and hints.
//! Everything here is `Serialize` and free of secrets (`kaf doctor -o json`
//! is meant to be pasted into support tickets).

use std::net::{IpAddr, SocketAddr};
use std::time::{Duration, Instant};

use serde::Serialize;

/// Outcome of one step. Ordered by severity.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    /// Not applicable (e.g. TLS on a plaintext cluster).
    Skip,
    Ok,
    Warn,
    Fail,
}

/// The checks doctor runs, in order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Check {
    Config,
    Provider,
    Tunnel,
    Dns,
    Tcp,
    Tls,
    ApiVersions,
    SaslHandshake,
    SaslAuthenticate,
    Metadata,
    AdvertisedListeners,
    Client,
    DescribeTopics,
    ListGroups,
    RegistryNet,
    Registry,
}

impl Check {
    /// Short human label.
    pub fn label(self) -> &'static str {
        match self {
            Self::Config => "Config",
            Self::Provider => "Provider",
            Self::Tunnel => "Tunnel",
            Self::Dns => "DNS",
            Self::Tcp => "TCP",
            Self::Tls => "TLS",
            Self::ApiVersions => "ApiVersions",
            Self::SaslHandshake => "SASL handshake",
            Self::SaslAuthenticate => "SASL auth",
            Self::Metadata => "Metadata",
            Self::AdvertisedListeners => "Advertised",
            Self::Client => "kaf client",
            Self::DescribeTopics => "Topics",
            Self::ListGroups => "Groups",
            Self::RegistryNet => "Registry net",
            Self::Registry => "Registry",
        }
    }

    /// Identifier used in machine output (`-o name`, tsv).
    pub fn id(self) -> &'static str {
        match self {
            Self::Config => "config",
            Self::Provider => "provider",
            Self::Tunnel => "tunnel",
            Self::Dns => "dns",
            Self::Tcp => "tcp",
            Self::Tls => "tls",
            Self::ApiVersions => "api_versions",
            Self::SaslHandshake => "sasl_handshake",
            Self::SaslAuthenticate => "sasl_authenticate",
            Self::Metadata => "metadata",
            Self::AdvertisedListeners => "advertised_listeners",
            Self::Client => "client",
            Self::DescribeTopics => "describe_topics",
            Self::ListGroups => "list_groups",
            Self::RegistryNet => "registry_net",
            Self::Registry => "registry",
        }
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct Step {
    pub check: Check,
    /// Bootstrap server the step ran against; `None` for cluster-wide steps.
    pub target: Option<String>,
    pub status: Status,
    pub duration_ms: Option<f64>,
    pub summary: String,
    /// Further human-readable lines (certificate chain, broker list, ...).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub details: Vec<String>,
    /// What to try when the step did not pass.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<StepData>,
}

impl Step {
    pub(crate) fn detail(mut self, line: impl Into<String>) -> Self {
        self.details.push(line.into());
        self
    }

    pub(crate) fn hint(mut self, hint: impl Into<String>) -> Self {
        self.hint = Some(hint.into());
        self
    }

    pub(crate) fn maybe_hint(mut self, hint: Option<String>) -> Self {
        self.hint = hint;
        self
    }

    pub(crate) fn data(mut self, data: StepData) -> Self {
        self.data = Some(data);
        self
    }
}

/// A step that has started; finishing it records the elapsed time.
pub(crate) struct Pending {
    check: Check,
    target: Option<String>,
    started: Instant,
}

impl Pending {
    pub(crate) fn new(check: Check, target: Option<&str>) -> Self {
        Self {
            check,
            target: target.map(str::to_string),
            started: Instant::now(),
        }
    }

    fn finish(self, status: Status, summary: String, timed: bool) -> Step {
        Step {
            check: self.check,
            target: self.target,
            status,
            duration_ms: timed.then(|| millis(self.started.elapsed())),
            summary,
            details: Vec::new(),
            hint: None,
            data: None,
        }
    }

    pub(crate) fn ok(self, summary: impl Into<String>) -> Step {
        self.finish(Status::Ok, summary.into(), true)
    }
    pub(crate) fn warn(self, summary: impl Into<String>) -> Step {
        self.finish(Status::Warn, summary.into(), true)
    }
    pub(crate) fn fail(self, summary: impl Into<String>) -> Step {
        self.finish(Status::Fail, summary.into(), true)
    }
    pub(crate) fn skip(self, summary: impl Into<String>) -> Step {
        self.finish(Status::Skip, summary.into(), false)
    }
    pub(crate) fn with_status(self, status: Status, summary: impl Into<String>) -> Step {
        self.finish(status, summary.into(), status != Status::Skip)
    }
}

pub(crate) fn millis(d: Duration) -> f64 {
    (d.as_secs_f64() * 10_000.0).round() / 10.0
}

/// Structured data of a step, for `-o json`.
#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
pub enum StepData {
    Dns { addresses: Vec<IpAddr> },
    Tcp { address: SocketAddr },
    Tls(TlsInfo),
    ApiVersions(BrokerApis),
    Sasl { mechanisms: Vec<String> },
    Metadata(MetadataInfo),
    Listeners { brokers: Vec<ListenerCheck> },
    Count { count: usize },
    Registry(RegistryInfo),
}

/// What the Schema Registry told us.
#[derive(Clone, Debug, Serialize)]
pub struct RegistryInfo {
    /// Base URL without credentials.
    pub url: String,
    /// Global mode (READWRITE, READONLY, IMPORT), if the registry has the endpoint.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    /// Subjects visible to the configured credentials.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub subjects: Option<usize>,
    /// Contexts; `None` when the registry has no contexts endpoint.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contexts: Option<Vec<String>>,
    /// Context kaf uses for schema ID lookups.
    pub context: String,
    /// Whether `GET /schemas/guids/{guid}` exists (GUID schema IDs, RFC 0005).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub guid_support: Option<bool>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub schema_types: Vec<String>,
    pub auth: String,
}

#[derive(Clone, Debug, Serialize)]
pub struct TlsInfo {
    /// Server name sent as SNI and verified against the certificate.
    pub server_name: String,
    pub version: Option<String>,
    pub cipher_suite: Option<String>,
    /// Whether the chain verified against the configured trust roots.
    pub verified: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub verify_error: Option<String>,
    /// Whether the leaf certificate's SANs cover `server_name`.
    pub name_matches: bool,
    pub client_certificate: bool,
    /// Leaf first.
    pub chain: Vec<CertInfo>,
}

#[derive(Clone, Debug, Serialize)]
pub struct CertInfo {
    pub subject: String,
    pub issuer: String,
    pub subject_alt_names: Vec<String>,
    /// RFC 3339, UTC.
    pub not_before: String,
    pub not_after: String,
    pub days_left: i64,
    pub self_signed: bool,
}

#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Flavor {
    ApacheKafka,
    Redpanda,
    ConfluentCloud,
    AmazonMsk,
    AzureEventHubs,
    /// Speaks Kafka; vendor not recognizable.
    Kafka,
}

impl Flavor {
    pub fn label(&self) -> &'static str {
        match self {
            Self::ApacheKafka => "Apache Kafka",
            Self::Redpanda => "Redpanda",
            Self::ConfluentCloud => "Confluent Cloud",
            Self::AmazonMsk => "Amazon MSK",
            Self::AzureEventHubs => "Azure Event Hubs",
            Self::Kafka => "Kafka-compatible broker",
        }
    }
}

/// What the broker told us in ApiVersions, plus what we derived from it.
#[derive(Clone, Debug, Serialize)]
pub struct BrokerApis {
    pub flavor: Flavor,
    /// Human hint such as "4.1" (Apache Kafka release inferred from
    /// `metadata.version`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version_hint: Option<String>,
    /// `Some(true)` when the broker reports KRaft feature levels.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kraft: Option<bool>,
    /// Version of ApiVersions that was used.
    pub api_versions_version: i16,
    /// What identified the flavor (vendor API key, cluster ID, admin API ...).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub evidence: Vec<String>,
    pub apis: Vec<ApiRange>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub features: Vec<FeatureLevel>,
}

impl BrokerApis {
    pub fn range(&self, key: i16) -> Option<&ApiRange> {
        self.apis.iter().find(|a| a.key == key)
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct ApiRange {
    pub key: i16,
    pub name: String,
    pub min: i16,
    pub max: i16,
}

#[derive(Clone, Debug, Serialize)]
pub struct FeatureLevel {
    pub name: String,
    /// Highest level this broker supports.
    pub supported_max: i16,
    /// Level enabled cluster-wide, if finalized.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub finalized: Option<i16>,
}

#[derive(Clone, Debug, Serialize)]
pub struct MetadataInfo {
    pub cluster_id: Option<String>,
    pub controller_id: i32,
    pub brokers: Vec<BrokerAddr>,
}

#[derive(Clone, Debug, Serialize)]
pub struct BrokerAddr {
    pub id: i32,
    pub host: String,
    pub port: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rack: Option<String>,
}

impl BrokerAddr {
    pub fn address(&self) -> String {
        crate::target::join_host_port(&self.host, self.port)
    }
}

/// Reachability of one advertised broker address from this machine.
#[derive(Clone, Debug, Serialize)]
pub struct ListenerCheck {
    pub id: i32,
    pub address: String,
    pub status: Status,
    pub resolved: Vec<IpAddr>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// The connection settings doctor used, without secrets.
#[derive(Clone, Debug, Serialize)]
pub struct Settings {
    pub cluster: String,
    pub bootstrap: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub security_protocol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sasl_mechanism: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tls: Option<TlsSettings>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    /// The cluster's `via` tunnel (RFC 0007), if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub via: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct TlsSettings {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ca_file: Option<String>,
    pub client_certificate: bool,
    pub insecure: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct Report {
    pub kaf_version: String,
    pub settings: Settings,
    /// Worst status of all steps. A failing bootstrap server counts as a
    /// warning when another bootstrap server works.
    pub status: Status,
    pub duration_ms: f64,
    pub steps: Vec<Step>,
    /// Whether at least one bootstrap server passed every per-server check.
    #[serde(skip)]
    pub(crate) bootstrap_ok: bool,
}

impl Report {
    /// Status of `step` as counted for the overall result.
    pub fn effective(&self, step: &Step) -> Status {
        effective(step, self.bootstrap_ok)
    }

    /// Number of steps with effective `status`.
    pub fn count(&self, status: Status) -> usize {
        self.steps
            .iter()
            .filter(|s| self.effective(s) == status)
            .count()
    }
}

pub(crate) fn overall(steps: &[Step], bootstrap_ok: bool) -> Status {
    steps
        .iter()
        .map(|s| effective(s, bootstrap_ok))
        .max()
        .unwrap_or(Status::Ok)
        .max(Status::Ok)
}

/// Bootstrap-level failures are warnings when another bootstrap server works:
/// clients only need one of them.
fn effective(step: &Step, bootstrap_ok: bool) -> Status {
    if bootstrap_ok && step.target.is_some() && step.status == Status::Fail {
        Status::Warn
    } else {
        step.status
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn step(target: Option<&str>, status: Status) -> Step {
        Pending::new(Check::Tcp, target).with_status(status, "")
    }

    #[test]
    fn failing_bootstrap_is_a_warning_when_another_works() {
        let steps = vec![
            step(Some("a:9092"), Status::Fail),
            step(Some("b:9092"), Status::Ok),
            step(None, Status::Ok),
        ];
        assert_eq!(overall(&steps, true), Status::Warn);
        assert_eq!(overall(&steps, false), Status::Fail);
    }

    #[test]
    fn cluster_failures_always_fail_and_skips_count_as_ok() {
        assert_eq!(overall(&[step(None, Status::Fail)], true), Status::Fail);
        assert_eq!(overall(&[step(None, Status::Skip)], true), Status::Ok);
    }
}
