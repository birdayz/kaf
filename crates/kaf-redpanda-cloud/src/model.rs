//! Redpanda Cloud's discovery result, shaped like RFC 0011's `Discovered` (path,
//! kind, state, listeners with bootstrap/auth/TLS/network, registry, console) so the
//! provider layer converts it to the kaf-core type without knowing the Cloud API.

use serde::Serialize;

use crate::{Cluster, ServerlessCluster};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Kind {
    Dedicated,
    Byoc,
    Serverless,
}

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

/// How a client authenticates on a listener or endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Auth {
    Scram,
    CloudLogin,
    Mtls,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Listener {
    pub network: Network,
    pub bootstrap: Vec<String>,
    pub auth: Vec<Auth>,
    pub tls: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HttpEndpoint {
    pub network: Network,
    pub url: String,
    pub auth: Vec<Auth>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Discovered {
    pub id: String,
    /// `[resource group name, cluster name]`.
    pub path: Vec<String>,
    pub kind: Kind,
    pub state: State,
    pub cloud_provider: Option<String>,
    pub region: Option<String>,
    pub listeners: Vec<Listener>,
    pub schema_registry: Vec<HttpEndpoint>,
    pub dataplane_api: Vec<HttpEndpoint>,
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
        "STATE_CREATING" | "STATE_CREATING_AGENT" | "STATE_PLACING" => State::Creating,
        "STATE_UPGRADING" => State::Upgrading,
        "STATE_DELETING" | "STATE_DELETING_AGENT" => State::Deleting,
        "STATE_FAILED" => State::Failed,
        "STATE_SUSPENDED" => State::Suspended,
        _ => State::Unknown,
    }
}

fn cloud_provider(s: &str) -> Option<String> {
    match s {
        "" | "CLOUD_PROVIDER_UNSPECIFIED" => None,
        s => Some(
            s.strip_prefix("CLOUD_PROVIDER_")
                .unwrap_or(s)
                .to_ascii_lowercase(),
        ),
    }
}

impl Discovered {
    pub fn from_cluster(c: &Cluster, resource_group: &str) -> Discovered {
        let network = match c.connection_type.as_str() {
            "CONNECTION_TYPE_PRIVATE" => Network::Private,
            _ => Network::Public,
        };
        let kafka = c.kafka_api.clone().unwrap_or_default();
        // protojson omits false booleans: a present but empty `sasl` is disabled,
        // a missing one predates the field and means SASL (the Cloud default).
        let mut auth = Vec::new();
        if kafka.sasl.as_ref().is_none_or(|s| s.enabled) {
            auth.push(Auth::Scram);
        }
        if kafka.mtls.as_ref().is_some_and(|m| m.enabled) {
            auth.push(Auth::Mtls);
        }
        let listeners = if kafka.seed_brokers.is_empty() {
            vec![]
        } else {
            vec![Listener {
                network,
                bootstrap: kafka.seed_brokers,
                auth,
                tls: true,
            }]
        };
        let schema_registry = c
            .schema_registry
            .iter()
            .filter(|sr| !sr.url.is_empty())
            .map(|sr| {
                let mut auth = Vec::new();
                if sr.sasl.as_ref().is_none_or(|s| s.enabled) {
                    auth.push(Auth::Scram);
                }
                if sr.mtls.as_ref().is_some_and(|m| m.enabled) {
                    auth.push(Auth::Mtls);
                }
                HttpEndpoint {
                    network,
                    url: sr.url.clone(),
                    auth,
                }
            })
            .collect();
        let dataplane_api = c
            .dataplane_api
            .iter()
            .filter(|d| !d.url.is_empty())
            .map(|d| HttpEndpoint {
                network,
                url: d.url.clone(),
                auth: vec![Auth::CloudLogin],
            })
            .collect();
        Discovered {
            id: c.id.clone(),
            path: vec![resource_group.to_string(), c.name.clone()],
            kind: match c.cluster_type.as_str() {
                "TYPE_BYOC" => Kind::Byoc,
                _ => Kind::Dedicated,
            },
            state: state(&c.state),
            cloud_provider: cloud_provider(&c.cloud_provider),
            region: non_empty(&c.region),
            listeners,
            schema_registry,
            dataplane_api,
            console_url: c.redpanda_console.as_ref().and_then(|u| non_empty(&u.url)),
        }
    }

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
                    auth: vec![Auth::CloudLogin],
                    tls: true,
                });
            }
        }
        let urls = |u: &Option<crate::ServerlessUrls>| {
            let u = u.clone().unwrap_or_default();
            [
                (public, Network::Public, u.url),
                (private, Network::Private, u.private_url),
            ]
            .into_iter()
            .filter(|(on, _, url)| *on && !url.is_empty())
            .map(|(_, network, url)| HttpEndpoint {
                network,
                url,
                auth: vec![Auth::CloudLogin],
            })
            .collect::<Vec<_>>()
        };
        Discovered {
            id: c.id.clone(),
            path: vec![resource_group.to_string(), c.name.clone()],
            kind: Kind::Serverless,
            state: state(&c.state),
            cloud_provider: None,
            region: non_empty(&c.serverless_region),
            listeners,
            schema_registry: urls(&c.schema_registry),
            dataplane_api: urls(&c.dataplane_api),
            console_url: non_empty(&c.console_url),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cluster(json: &str) -> Cluster {
        serde_json::from_str(json).unwrap()
    }

    #[test]
    fn dedicated_with_mtls_on_a_private_network() {
        let c = cluster(
            r#"{"id":"c1","name":"orders","state":"STATE_READY","type":"TYPE_BYOC",
            "connectionType":"CONNECTION_TYPE_PRIVATE","cloudProvider":"CLOUD_PROVIDER_GCP","region":"europe-west1",
            "kafkaApi":{"seedBrokers":["seed.example:9092"],"mtls":{"enabled":true},"sasl":{"enabled":true}},
            "schemaRegistry":{"url":"https://sr.example","mtls":{"enabled":true},"sasl":{}},
            "dataplaneApi":{"url":"https://api.example"},"redpandaConsole":{"url":"https://console.example"}}"#,
        );
        let d = Discovered::from_cluster(&c, "default");
        assert_eq!(
            d,
            Discovered {
                id: "c1".into(),
                path: vec!["default".into(), "orders".into()],
                kind: Kind::Byoc,
                state: State::Ready,
                cloud_provider: Some("gcp".into()),
                region: Some("europe-west1".into()),
                listeners: vec![Listener {
                    network: Network::Private,
                    bootstrap: vec!["seed.example:9092".into()],
                    auth: vec![Auth::Scram, Auth::Mtls],
                    tls: true,
                }],
                schema_registry: vec![HttpEndpoint {
                    network: Network::Private,
                    url: "https://sr.example".into(),
                    auth: vec![Auth::Mtls],
                }],
                dataplane_api: vec![HttpEndpoint {
                    network: Network::Private,
                    url: "https://api.example".into(),
                    auth: vec![Auth::CloudLogin],
                }],
                console_url: Some("https://console.example".into()),
            }
        );
        let json = serde_json::to_value(&d).unwrap();
        assert_eq!(json["kind"], "byoc");
        assert_eq!(json["listeners"][0]["auth"][1], "mtls");
    }

    #[test]
    fn dedicated_defaults_to_scram_on_a_public_network() {
        let c = cluster(
            r#"{"id":"c2","name":"n","state":"STATE_CREATING_AGENT","type":"TYPE_DEDICATED",
            "kafkaApi":{"seedBrokers":["b:9092"]}}"#,
        );
        let d = Discovered::from_cluster(&c, "rg");
        assert_eq!(d.kind, Kind::Dedicated);
        assert_eq!(d.state, State::Creating);
        assert_eq!(d.listeners[0].network, Network::Public);
        assert_eq!(d.listeners[0].auth, [Auth::Scram]);
        assert!(d.schema_registry.is_empty() && d.console_url.is_none());

        let d = Discovered::from_cluster(&cluster(r#"{"state":"STATE_NEW_THING"}"#), "rg");
        assert_eq!(d.state, State::Unknown);
        assert!(d.listeners.is_empty() && d.cloud_provider.is_none());
    }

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
        assert_eq!(d.kind, Kind::Serverless);
        assert_eq!(d.region.as_deref(), Some("pro-us-east-1"));
        assert_eq!(networks(&d), (vec![Network::Public], vec![Network::Public]));
        assert_eq!(d.listeners[0].auth, [Auth::CloudLogin]);
        assert_eq!(d.schema_registry[0].auth, [Auth::CloudLogin]);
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
