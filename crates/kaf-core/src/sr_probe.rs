//! Finding a Schema Registry for a cluster that has none configured
//! (RFC 0005 "Defaults by provider", RFC 0002 onboarding).
//!
//! Self-hosted Redpanda (and Confluent Platform) serve the registry on port 8081
//! of the broker hosts. [`detect`] probes those endpoints in parallel within a
//! short deadline and verifies a hit by its response shape. Cloud services
//! (Confluent Cloud, Redpanda Cloud, MSK, Event Hubs) have registry URLs that
//! cannot be derived from the brokers and are skipped.
//!
//! Pure logic ([`candidates`], [`skip_reason`]) is separate from the network
//! part so it can be unit tested.

use std::time::{Duration, Instant};

use kaf_codec::registry::{RegistryClient, RegistryConfig, RegistryError};

use crate::config::Cluster;
use crate::profile::Profile;

/// Total time budget of one detection.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_millis(1500);
/// Registry ports tried by default (Redpanda and Confluent Platform).
pub const DEFAULT_PORTS: [u16; 1] = [8081];

/// Settings of a detection. The ports are configurable so tests can point the
/// probe at a registry published on another port.
#[derive(Debug, Clone)]
pub struct ProbeOptions {
    pub ports: Vec<u16>,
    pub timeout: Duration,
    /// Also ask the brokers for their advertised hosts (needs a connection).
    pub advertised_hosts: bool,
}

impl Default for ProbeOptions {
    fn default() -> Self {
        Self {
            ports: DEFAULT_PORTS.to_vec(),
            timeout: DEFAULT_TIMEOUT,
            advertised_hosts: true,
        }
    }
}

/// How the detected registry authenticates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DetectedAuth {
    /// Anonymous access works.
    None,
    /// It answers like a registry but refuses anonymous access: the user has to
    /// supply credentials. The probe never sends any (the Kafka SASL
    /// password must not go to an endpoint that is only guessed from a host name,
    /// often over plain http).
    Required,
}

/// A verified Schema Registry.
#[derive(Debug, Clone)]
pub struct Detected {
    pub url: String,
    pub auth: DetectedAuth,
}

impl Detected {
    /// Writes the detected URL into the cluster entry.
    pub fn apply(&self, cluster: &mut Cluster) {
        cluster.schema_registry_url = self.url.clone();
    }
}

/// Why probing makes no sense for this cluster, if so.
pub fn skip_reason(cluster: &Cluster) -> Option<&'static str> {
    if !cluster.schema_registry_url.trim().is_empty() {
        return Some("a Schema Registry URL is already configured");
    }
    if cluster.via.is_some() {
        return Some("the cluster is reached through a tunnel (via)");
    }
    match cluster.provider.as_deref() {
        Some("confluent") => return Some("Confluent Cloud registry URLs cannot be derived"),
        Some("msk") => return Some("Amazon MSK has no Schema Registry"),
        Some("eventhubs") => return Some("Azure Event Hubs uses its own schema registry"),
        _ => {}
    }
    if !cluster.brokers.is_empty() && cluster.brokers.iter().all(|b| is_cloud_host(&host_of(b))) {
        return Some("managed cloud brokers: the registry URL cannot be derived");
    }
    None
}

/// Managed services whose registry lives elsewhere than on the brokers.
fn is_cloud_host(host: &str) -> bool {
    let h = host.to_ascii_lowercase();
    [
        ".confluent.cloud",
        ".redpanda.com",
        ".servicebus.windows.net",
        ".servicebus.chinacloudapi.cn",
        ".amazonaws.com",
        ".amazonaws.com.cn",
    ]
    .iter()
    .any(|s| h.ends_with(s))
}

/// Host part of `host:port` or `[v6]:port`; a bare IPv6 address (as brokers
/// advertise them in Metadata, without brackets) is returned unchanged.
fn host_of(broker: &str) -> String {
    let b = broker.trim();
    let b = b.split("://").last().unwrap_or(b);
    if let Some(rest) = b.strip_prefix('[') {
        return rest.split(']').next().unwrap_or(rest).to_string();
    }
    if b.parse::<std::net::Ipv6Addr>().is_ok() || b.matches(':').count() > 1 {
        return b.to_string();
    }
    match b.rsplit_once(':') {
        Some((h, p)) if p.chars().all(|c| c.is_ascii_digit()) => h.to_string(),
        _ => b.to_string(),
    }
}

/// True when brokers are reached over TLS, so the registry most likely is too.
fn uses_tls(cluster: &Cluster) -> bool {
    match cluster.security_protocol.to_ascii_uppercase().as_str() {
        "SSL" | "SASL_SSL" => true,
        "" => cluster.tls.is_some(),
        _ => false,
    }
}

/// Registry URLs to try, most likely first: the bootstrap hosts, then
/// `extra_hosts` (advertised broker hosts), each on every port, with the
/// scheme matching the cluster's TLS setting. Cloud hosts are left out.
pub fn candidates(cluster: &Cluster, extra_hosts: &[String], ports: &[u16]) -> Vec<String> {
    let scheme = if uses_tls(cluster) { "https" } else { "http" };
    let mut hosts: Vec<String> = Vec::new();
    for h in cluster
        .brokers
        .iter()
        .map(|b| host_of(b))
        .chain(extra_hosts.iter().map(|h| host_of(h)))
    {
        if !h.is_empty() && !is_cloud_host(&h) && !hosts.contains(&h) {
            hosts.push(h);
        }
    }
    let mut urls = Vec::new();
    for port in ports {
        for h in &hosts {
            let host = if h.contains(':') {
                format!("[{h}]")
            } else {
                h.clone()
            };
            urls.push(format!("{scheme}://{host}:{port}"));
        }
    }
    urls
}

/// Looks for a Schema Registry next to the cluster's brokers. `None` when
/// probing is skipped (see [`skip_reason`]) or nothing registry-shaped answers
/// within the time budget.
pub async fn detect(cluster: &Cluster, opts: &ProbeOptions) -> Option<Detected> {
    if skip_reason(cluster).is_some() {
        return None;
    }
    let deadline = Instant::now() + opts.timeout;
    let from_bootstrap = probe_all(cluster, candidates(cluster, &[], &opts.ports), deadline);
    let from_advertised = async {
        if !opts.advertised_hosts {
            return None;
        }
        let hosts = advertised_hosts(cluster, deadline).await;
        let known = candidates(cluster, &[], &opts.ports);
        let new: Vec<String> = candidates(cluster, &hosts, &opts.ports)
            .into_iter()
            .filter(|u| !known.contains(u))
            .collect();
        probe_all(cluster, new, deadline).await
    };
    let (a, b) = futures::join!(from_bootstrap, from_advertised);
    best(a.into_iter().chain(b))
}

/// Probes all URLs in parallel. An anonymously reachable registry wins over one
/// that wants credentials; otherwise the first in list order.
async fn probe_all(cluster: &Cluster, urls: Vec<String>, deadline: Instant) -> Option<Detected> {
    let probes = urls.iter().map(|u| probe_url(cluster, u, deadline));
    best(
        futures::future::join_all(probes)
            .await
            .into_iter()
            .flatten(),
    )
}

fn best(hits: impl IntoIterator<Item = Detected>) -> Option<Detected> {
    let mut first = None;
    for h in hits {
        if h.auth == DetectedAuth::None {
            return Some(h);
        }
        first.get_or_insert(h);
    }
    first
}

#[derive(Debug, PartialEq, Eq)]
enum Verdict {
    Registry,
    AuthRequired,
    NotARegistry,
}

async fn probe_url(cluster: &Cluster, url: &str, deadline: Instant) -> Option<Detected> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return None;
    }
    let anonymous = tokio::time::timeout(remaining, verdict(cluster, url, remaining))
        .await
        .unwrap_or(Verdict::NotARegistry);
    let auth = match anonymous {
        Verdict::Registry => DetectedAuth::None,
        Verdict::AuthRequired => DetectedAuth::Required,
        Verdict::NotARegistry => return None,
    };
    Some(Detected {
        url: url.into(),
        auth,
    })
}

/// True for a 401/403 whose body is a registry error (`error_code` 401xx /
/// 403xx). Any other web server behind basic auth also answers 401/403 and must
/// not be taken for a registry.
fn is_registry_auth_error(e: &RegistryError) -> bool {
    match (e.status(), e.error_code()) {
        (Some(401), Some(c)) => (40100..40200).contains(&c),
        (Some(403), Some(c)) => (40300..40400).contains(&c),
        _ => false,
    }
}

/// Asks `GET /mode` (and `/subjects`) and judges by the answer: only a
/// registry returns `{"mode": ...}` or a JSON array of subjects.
async fn verdict(cluster: &Cluster, url: &str, timeout: Duration) -> Verdict {
    let mut cfg = RegistryConfig::new(url);
    cfg.timeout = timeout;
    cfg.retries = 0;
    if let Some(t) = &cluster.tls {
        cfg.tls.insecure = t.insecure;
        if !t.cafile.is_empty() {
            cfg.tls.ca_file = Some(t.cafile.clone().into());
        }
    }
    let Ok(client) = RegistryClient::new(cfg) else {
        return Verdict::NotARegistry;
    };
    match client.mode(None, false).await {
        Ok(_) => return Verdict::Registry,
        Err(e) if is_registry_auth_error(&e) => return Verdict::AuthRequired,
        Err(_) => {}
    }
    match client.subjects(None, false).await {
        Ok(_) => Verdict::Registry,
        Err(e) if is_registry_auth_error(&e) => Verdict::AuthRequired,
        Err(_) => Verdict::NotARegistry,
    }
}

/// Hosts the brokers advertise, via a short-lived connection; empty when the
/// cluster can't be reached in time (the bootstrap hosts are probed anyway).
async fn advertised_hosts(cluster: &Cluster, deadline: Instant) -> Vec<String> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    if remaining.is_zero() {
        return Vec::new();
    }
    let profile = Profile {
        name: Some(cluster.name.clone()),
        cluster: cluster.clone(),
        providers: Vec::new(),
    };
    let Ok(mut spec) = profile.connect_spec() else {
        return Vec::new();
    };
    spec.timeout = remaining;
    let lookup = async {
        let client = kaf_client::Client::connect(&spec).await.ok()?;
        let info = client.describe_cluster().await.ok()?;
        Some(info.brokers.into_iter().map(|b| b.host).collect::<Vec<_>>())
    };
    tokio::time::timeout(remaining, lookup)
        .await
        .ok()
        .flatten()
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Tls;

    fn cluster(brokers: &[&str]) -> Cluster {
        Cluster {
            name: "t".into(),
            brokers: brokers.iter().map(|b| b.to_string()).collect(),
            ..Default::default()
        }
    }

    #[test]
    fn candidates_follow_bootstrap_hosts_and_scheme() {
        let c = cluster(&["rp-1.example.com:9092", "rp-2.example.com:9092"]);
        assert_eq!(
            candidates(&c, &[], &[8081]),
            [
                "http://rp-1.example.com:8081",
                "http://rp-2.example.com:8081"
            ]
        );
        let mut tls = cluster(&["rp:9093"]);
        tls.security_protocol = "SASL_SSL".into();
        assert_eq!(candidates(&tls, &[], &[8081]), ["https://rp:8081"]);
        let mut implied = cluster(&["rp:9093"]);
        implied.tls = Some(Tls::default());
        assert_eq!(candidates(&implied, &[], &[8081]), ["https://rp:8081"]);
        let mut sasl = cluster(&["rp:9092"]);
        sasl.security_protocol = "SASL_PLAINTEXT".into();
        assert_eq!(candidates(&sasl, &[], &[8081]), ["http://rp:8081"]);
    }

    #[test]
    fn candidates_dedupe_add_advertised_hosts_and_ports() {
        let c = cluster(&["localhost:9092", "localhost:9093"]);
        let extra = vec![
            "broker-0.internal:9092".to_string(),
            "localhost".to_string(),
        ];
        assert_eq!(
            candidates(&c, &extra, &[8081, 18081]),
            [
                "http://localhost:8081",
                "http://broker-0.internal:8081",
                "http://localhost:18081",
                "http://broker-0.internal:18081"
            ]
        );
    }

    #[test]
    fn candidates_ipv6_and_bare_hosts() {
        let c = cluster(&["[::1]:9092", "kafka"]);
        assert_eq!(
            candidates(&c, &[], &[8081]),
            ["http://[::1]:8081", "http://kafka:8081"]
        );
    }

    #[test]
    fn cloud_hosts_have_no_candidates() {
        let c = cluster(&[
            "pkc-1.eu-central-1.aws.confluent.cloud:9092",
            "seed-1.abc.fmc.prd.cloud.redpanda.com:9092",
            "b-1.x.c2.kafka.eu-west-1.amazonaws.com:9098",
            "ns.servicebus.windows.net:9093",
        ]);
        assert!(candidates(&c, &[], &[8081]).is_empty());
        assert!(skip_reason(&c).is_some());
    }

    #[test]
    fn skip_reasons() {
        assert!(skip_reason(&cluster(&["localhost:9092"])).is_none());
        let mut c = cluster(&["localhost:9092"]);
        c.schema_registry_url = "http://sr".into();
        assert!(skip_reason(&c).unwrap().contains("already"));
        for provider in ["confluent", "msk", "eventhubs"] {
            let mut c = cluster(&["localhost:9092"]);
            c.provider = Some(provider.into());
            assert!(skip_reason(&c).is_some(), "{provider}");
        }
        let mut c = cluster(&["localhost:9092"]);
        c.via = Some("ssh://bastion".into());
        assert!(skip_reason(&c).is_some());
        // Self-hosted Redpanda is probed.
        let mut c = cluster(&["redpanda-0.corp.example:9092"]);
        c.provider = Some("redpanda".into());
        assert!(skip_reason(&c).is_none());
    }

    #[test]
    fn unbracketed_ipv6_advertised_hosts_become_candidates() {
        let c = cluster(&["kafka:9092"]);
        let extra = vec!["fd00::5".to_string(), "::1".to_string()];
        assert_eq!(
            candidates(&c, &extra, &[8081]),
            [
                "http://kafka:8081",
                "http://[fd00::5]:8081",
                "http://[::1]:8081"
            ]
        );
    }

    #[test]
    fn best_prefers_an_anonymous_registry() {
        let hit = |u: &str, auth| Detected {
            url: u.into(),
            auth,
        };
        let got = best([
            hit("http://a", DetectedAuth::Required),
            hit("http://b", DetectedAuth::None),
        ])
        .unwrap();
        assert_eq!(got.url, "http://b");
        let got = best([
            hit("http://a", DetectedAuth::Required),
            hit("http://c", DetectedAuth::Required),
        ])
        .unwrap();
        assert_eq!(got.url, "http://a");
        assert!(best([]).is_none());
    }

    #[test]
    fn host_parsing() {
        for (b, h) in [
            ("a:9092", "a"),
            ("a", "a"),
            ("[fe80::1]:9092", "fe80::1"),
            ("PLAINTEXT://a:9092", "a"),
            ("::1", "::1"),
            ("fd00::5", "fd00::5"),
        ] {
            assert_eq!(host_of(b), h, "{b}");
        }
    }
}
