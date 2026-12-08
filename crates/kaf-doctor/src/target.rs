//! Bootstrap addresses and what their host names tell us.

use std::net::IpAddr;

pub(crate) const DEFAULT_PORT: u16 = 9092;

/// A bootstrap server as configured.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Target {
    /// As written in the config, used as the display name.
    pub raw: String,
    pub host: String,
    pub port: u16,
    /// The config had no port; `DEFAULT_PORT` was assumed.
    pub port_assumed: bool,
}

impl Target {
    pub(crate) fn parse(raw: &str) -> Result<Self, String> {
        let s = raw.trim();
        let s = s
            .split_once("://")
            .map_or(s, |(_, rest)| rest)
            .trim_end_matches('/');
        if s.is_empty() {
            return Err("empty broker address".into());
        }
        let (host, port) = if let Some(rest) = s.strip_prefix('[') {
            let (host, after) = rest
                .split_once(']')
                .ok_or_else(|| format!("{raw:?}: missing ']' in IPv6 address"))?;
            match after.strip_prefix(':') {
                Some(p) => (host, Some(p)),
                None if after.is_empty() => (host, None),
                None => return Err(format!("{raw:?}: unexpected {after:?} after IPv6 address")),
            }
        } else {
            match s.rsplit_once(':') {
                // A bare IPv6 address without brackets has several colons.
                Some((h, _)) if h.contains(':') => (s, None),
                Some((h, p)) => (h, Some(p)),
                None => (s, None),
            }
        };
        if host.is_empty() {
            return Err(format!("{raw:?}: missing host"));
        }
        let port = match port {
            Some(p) => Some(
                p.parse::<u16>()
                    .ok()
                    .filter(|&p| p > 0)
                    .ok_or_else(|| format!("{raw:?}: invalid port {p:?}"))?,
            ),
            None => None,
        };
        Ok(Self {
            raw: raw.trim().to_string(),
            host: host.to_string(),
            port: port.unwrap_or(DEFAULT_PORT),
            port_assumed: port.is_none(),
        })
    }

    pub(crate) fn ip(&self) -> Option<IpAddr> {
        self.host.parse().ok()
    }
}

pub(crate) fn join_host_port(host: &str, port: i32) -> String {
    if host.contains(':') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

/// Where a cluster is hosted, from the configured `provider` or host names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Provider {
    Confluent,
    Redpanda,
    Msk,
    EventHubs,
}

impl Provider {
    pub(crate) fn from_config(provider: &str) -> Option<Self> {
        match provider.to_ascii_lowercase().as_str() {
            "confluent" => Some(Self::Confluent),
            "redpanda" => Some(Self::Redpanda),
            "msk" => Some(Self::Msk),
            "eventhubs" => Some(Self::EventHubs),
            _ => None,
        }
    }

    pub(crate) fn from_host(host: &str) -> Option<Self> {
        let h = host.to_ascii_lowercase();
        if h.ends_with(".confluent.cloud") {
            Some(Self::Confluent)
        } else if h.ends_with(".redpanda.com") {
            Some(Self::Redpanda)
        } else if h.ends_with(".amazonaws.com") && h.contains(".kafka") {
            Some(Self::Msk)
        } else if h.ends_with(".servicebus.windows.net") {
            Some(Self::EventHubs)
        } else {
            None
        }
    }

    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Confluent => "Confluent Cloud",
            Self::Redpanda => "Redpanda Cloud",
            Self::Msk => "Amazon MSK",
            Self::EventHubs => "Azure Event Hubs",
        }
    }
}

/// What kind of name a host is, for hints about where it resolves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HostKind {
    Loopback,
    /// RFC 1918 / CGNAT / unique-local address.
    PrivateIp,
    PublicIp,
    /// `svc.cluster.local` and friends: only resolvable inside Kubernetes.
    Kubernetes,
    /// A name without dots other than `localhost`: a Docker container or
    /// compose service name, a pod hostname, a machine on the LAN.
    SingleLabel,
    Fqdn,
}

pub(crate) fn host_kind(host: &str) -> HostKind {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return if ip.is_loopback() {
            HostKind::Loopback
        } else if is_private(ip) {
            HostKind::PrivateIp
        } else {
            HostKind::PublicIp
        };
    }
    let h = host.trim_end_matches('.').to_ascii_lowercase();
    if h == "localhost" || h.ends_with(".localhost") {
        HostKind::Loopback
    } else if h.ends_with(".svc")
        || h.contains(".svc.")
        || h.ends_with(".cluster.local")
        || h.ends_with(".pod")
    {
        HostKind::Kubernetes
    } else if !h.contains('.') {
        HostKind::SingleLabel
    } else {
        HostKind::Fqdn
    }
}

pub(crate) fn is_private(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let o = v4.octets();
            v4.is_private() || v4.is_link_local() || (o[0] == 100 && (64..128).contains(&o[1]))
        }
        IpAddr::V6(v6) => {
            let s = v6.segments()[0];
            (s & 0xfe00) == 0xfc00 || (s & 0xffc0) == 0xfe80
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_addresses() {
        let t = Target::parse("localhost:9092").unwrap();
        assert_eq!(
            (t.host.as_str(), t.port, t.port_assumed),
            ("localhost", 9092, false)
        );
        let t = Target::parse("broker").unwrap();
        assert_eq!(
            (t.host.as_str(), t.port, t.port_assumed),
            ("broker", 9092, true)
        );
        let t = Target::parse("[::1]:19092").unwrap();
        assert_eq!((t.host.as_str(), t.port), ("::1", 19092));
        let t = Target::parse("::1").unwrap();
        assert_eq!((t.host.as_str(), t.port), ("::1", 9092));
        let t = Target::parse("SASL_SSL://b-1.x.kafka.eu-west-1.amazonaws.com:9096").unwrap();
        assert_eq!(t.host, "b-1.x.kafka.eu-west-1.amazonaws.com");
        assert!(Target::parse("host:abc").is_err());
        assert!(Target::parse("host:0").is_err());
        assert!(Target::parse(":9092").is_err());
        assert!(Target::parse("").is_err());
    }

    #[test]
    fn classifies_hosts() {
        assert_eq!(host_kind("localhost"), HostKind::Loopback);
        assert_eq!(host_kind("127.0.0.1"), HostKind::Loopback);
        assert_eq!(host_kind("10.1.2.3"), HostKind::PrivateIp);
        assert_eq!(host_kind("100.64.0.1"), HostKind::PrivateIp);
        assert_eq!(host_kind("fd00::1"), HostKind::PrivateIp);
        assert_eq!(host_kind("8.8.8.8"), HostKind::PublicIp);
        assert_eq!(host_kind("kafka"), HostKind::SingleLabel);
        assert_eq!(
            host_kind("my-cluster-kafka-0.my-cluster-kafka-brokers.kafka.svc"),
            HostKind::Kubernetes
        );
        assert_eq!(
            host_kind("redpanda-0.redpanda.redpanda.svc.cluster.local."),
            HostKind::Kubernetes
        );
        assert_eq!(host_kind("broker.example.com"), HostKind::Fqdn);
    }

    #[test]
    fn detects_providers() {
        assert_eq!(
            Provider::from_host("pkc-abc12.eu-central-1.aws.confluent.cloud"),
            Some(Provider::Confluent)
        );
        assert_eq!(
            Provider::from_host("b-1.orders.abc123.c2.kafka.eu-west-1.amazonaws.com"),
            Some(Provider::Msk)
        );
        assert_eq!(
            Provider::from_host("boot-abc.c2.kafka-serverless.eu-west-1.amazonaws.com"),
            Some(Provider::Msk)
        );
        assert_eq!(
            Provider::from_host("seed-1234.byoc.prd.cloud.redpanda.com"),
            Some(Provider::Redpanda)
        );
        assert_eq!(
            Provider::from_host("ns.servicebus.windows.net"),
            Some(Provider::EventHubs)
        );
        assert_eq!(Provider::from_host("s3.amazonaws.com"), None);
        assert_eq!(Provider::from_config("MSK"), Some(Provider::Msk));
    }
}
