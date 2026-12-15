//! Redpanda Cloud's discovery result, shaped like RFC 0011's `Discovered` (path,
//! state, listeners with bootstrap/TLS/network, registry, console) so the
//! provider layer converts it to the kaf-core type without knowing the Cloud API.
//! kaf supports serverless clusters only: their Kafka listeners take the Cloud
//! token (SASL OAUTHBEARER), dedicated and BYOC listeners don't.

use serde::Serialize;

use crate::ServerlessCluster;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum State {
    Ready,
    Creating,
    Upgrading,
    Deleting,
    Failed,
    Suspended,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Network {
    Public,
    Private,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Listener {
    pub network: Network,
    pub bootstrap: Vec<String>,
    pub tls: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HttpEndpoint {
    pub network: Network,
    pub url: String,
}

/// A serverless cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Discovered {
    pub id: String,
    /// `[resource group name, cluster name]`.
    pub path: Vec<String>,
    pub state: State,
    pub region: Option<String>,
    pub listeners: Vec<Listener>,
    pub schema_registry: Vec<HttpEndpoint>,
    pub console_url: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Discovery {
    pub clusters: Vec<Discovered>,
    pub warnings: Vec<String>,
}

fn non_empty(s: &str) -> Option<String> {
    (!s.is_empty()).then(|| s.to_string())
}

fn state(s: &str) -> State {
    match s {
        "STATE_READY" => State::Ready,
        "STATE_CREATING" | "STATE_PLACING" => State::Creating,
        "STATE_UPGRADING" => State::Upgrading,
        "STATE_DELETING" => State::Deleting,
        "STATE_FAILED" => State::Failed,
        "STATE_SUSPENDED" => State::Suspended,
        _ => State::Unknown,
    }
}

impl Discovered {
    pub fn from_serverless(c: &ServerlessCluster, resource_group: &str) -> Discovered {
        let net = c.networking_config.clone().unwrap_or_default();
        // Unspecified means public on, private off (`ServerlessNetworkingConfig`).
        let public = net.public != "STATE_DISABLED";
        let private = net.private == "STATE_ENABLED";
        let kafka = c.kafka_api.clone().unwrap_or_default();
        let mut listeners = Vec::new();
        for (on, network, brokers) in [
            (public, Network::Public, kafka.seed_brokers),
            (private, Network::Private, kafka.private_seed_brokers),
        ] {
            if on && !brokers.is_empty() {
                listeners.push(Listener {
                    network,
                    bootstrap: brokers,
                    tls: true,
                });
            }
        }
        let sr = c.schema_registry.clone().unwrap_or_default();
        let schema_registry = [
            (public, Network::Public, sr.url),
            (private, Network::Private, sr.private_url),
        ]
        .into_iter()
        .filter(|(on, _, url)| *on && !url.is_empty())
        .map(|(_, network, url)| HttpEndpoint { network, url })
        .collect();
        Discovered {
            id: c.id.clone(),
            path: vec![resource_group.to_string(), c.name.clone()],
            state: state(&c.state),
            region: non_empty(&c.serverless_region),
            listeners,
            schema_registry,
            console_url: non_empty(&c.console_url),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serverless_listeners_follow_the_networking_config() {
        let base = r#""id":"s1","name":"sandbox","state":"STATE_READY","serverlessRegion":"pro-us-east-1",
            "kafkaApi":{"seedBrokers":["pub:9092"],"privateSeedBrokers":["priv:9092"]},
            "schemaRegistry":{"url":"https://sr","privateUrl":"https://psr"},"consoleUrl":"https://console""#;
        let sl = |net: &str| -> Discovered {
            let c: ServerlessCluster = serde_json::from_str(&format!("{{{base}{net}}}")).unwrap();
            Discovered::from_serverless(&c, "default")
        };
        let networks = |d: &Discovered| -> (Vec<Network>, Vec<Network>) {
            (
                d.listeners.iter().map(|l| l.network).collect(),
                d.schema_registry.iter().map(|s| s.network).collect(),
            )
        };

        let d = sl("");
        assert_eq!(d.region.as_deref(), Some("pro-us-east-1"));
        assert_eq!(networks(&d), (vec![Network::Public], vec![Network::Public]));
        assert_eq!(d.console_url.as_deref(), Some("https://console"));

        let both =
            sl(r#","networkingConfig":{"public":"STATE_ENABLED","private":"STATE_ENABLED"}"#);
        assert_eq!(
            networks(&both),
            (
                vec![Network::Public, Network::Private],
                vec![Network::Public, Network::Private]
            )
        );
        assert_eq!(both.listeners[1].bootstrap, ["priv:9092"]);
        assert_eq!(both.schema_registry[1].url, "https://psr");

        let private =
            sl(r#","networkingConfig":{"public":"STATE_DISABLED","private":"STATE_ENABLED"}"#);
        assert_eq!(
            networks(&private),
            (vec![Network::Private], vec![Network::Private])
        );
    }
}
