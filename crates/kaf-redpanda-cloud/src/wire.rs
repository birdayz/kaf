//! The few Control Plane fields kaf reads. Connect JSON uses lowerCamelCase names;
//! the snake_case aliases accept proto names as well. Enums stay strings so a new
//! server value never fails a listing.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Organization {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ResourceGroup {
    pub id: String,
    pub name: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Enabled {
    pub enabled: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct UrlField {
    pub url: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ClusterKafkaApi {
    #[serde(alias = "seed_brokers")]
    pub seed_brokers: Vec<String>,
    pub mtls: Option<Enabled>,
    pub sasl: Option<Enabled>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct SchemaRegistryStatus {
    pub url: String,
    pub mtls: Option<Enabled>,
    pub sasl: Option<Enabled>,
}

/// A dedicated or BYOC cluster (`controlplane.v1.Cluster`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct Cluster {
    pub id: String,
    pub name: String,
    #[serde(alias = "resource_group_id")]
    pub resource_group_id: String,
    pub state: String,
    #[serde(rename = "type")]
    pub cluster_type: String,
    #[serde(alias = "connection_type")]
    pub connection_type: String,
    #[serde(alias = "cloud_provider")]
    pub cloud_provider: String,
    pub region: String,
    #[serde(alias = "kafka_api")]
    pub kafka_api: Option<ClusterKafkaApi>,
    #[serde(alias = "schema_registry")]
    pub schema_registry: Option<SchemaRegistryStatus>,
    #[serde(alias = "dataplane_api")]
    pub dataplane_api: Option<UrlField>,
    #[serde(alias = "redpanda_console")]
    pub redpanda_console: Option<UrlField>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ServerlessKafkaApi {
    #[serde(alias = "seed_brokers")]
    pub seed_brokers: Vec<String>,
    #[serde(alias = "private_seed_brokers")]
    pub private_seed_brokers: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ServerlessUrls {
    pub url: String,
    #[serde(alias = "private_url")]
    pub private_url: String,
}

/// `STATE_ENABLED`, `STATE_DISABLED` or unspecified per network.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct NetworkingConfig {
    pub private: String,
    pub public: String,
}

/// `controlplane.v1.ServerlessCluster`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub struct ServerlessCluster {
    pub id: String,
    pub name: String,
    #[serde(alias = "resource_group_id")]
    pub resource_group_id: String,
    pub state: String,
    #[serde(alias = "serverless_region")]
    pub serverless_region: String,
    #[serde(alias = "kafka_api")]
    pub kafka_api: Option<ServerlessKafkaApi>,
    #[serde(alias = "schema_registry")]
    pub schema_registry: Option<ServerlessUrls>,
    #[serde(alias = "dataplane_api")]
    pub dataplane_api: Option<ServerlessUrls>,
    #[serde(alias = "console_url")]
    pub console_url: String,
    #[serde(alias = "networking_config")]
    pub networking_config: Option<NetworkingConfig>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct GetCurrentOrganizationResponse {
    pub organization: Option<Organization>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct ListResourceGroupsResponse {
    #[serde(alias = "resource_groups")]
    pub resource_groups: Vec<ResourceGroup>,
    #[serde(alias = "next_page_token")]
    pub next_page_token: String,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct ListClustersResponse {
    pub clusters: Vec<Cluster>,
    #[serde(alias = "next_page_token")]
    pub next_page_token: String,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct ListServerlessClustersResponse {
    #[serde(alias = "serverless_clusters")]
    pub serverless_clusters: Vec<ServerlessCluster>,
    #[serde(alias = "next_page_token")]
    pub next_page_token: String,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct GetClusterResponse {
    pub cluster: Option<Cluster>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, rename_all = "camelCase")]
pub(crate) struct GetServerlessClusterResponse {
    #[serde(alias = "serverless_cluster")]
    pub serverless_cluster: Option<ServerlessCluster>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct PageRequest<'a> {
    pub page_size: i32,
    #[serde(skip_serializing_if = "str::is_empty")]
    pub page_token: &'a str,
}

#[derive(Serialize)]
pub(crate) struct IdRequest<'a> {
    pub id: &'a str,
}

#[derive(Serialize)]
pub(crate) struct Empty {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn camel_and_snake_case_decode_the_same() {
        let camel = r#"{"id":"c1","name":"orders","resourceGroupId":"rg","state":"STATE_READY",
            "type":"TYPE_BYOC","connectionType":"CONNECTION_TYPE_PRIVATE","cloudProvider":"CLOUD_PROVIDER_AWS",
            "region":"eu-west-1","kafkaApi":{"seedBrokers":["b:9092"],"mtls":{"enabled":true},"sasl":{}},
            "schemaRegistry":{"url":"https://sr"},"dataplaneApi":{"url":"https://dp"},
            "redpandaConsole":{"url":"https://console"},"zones":["a"],"createdAt":"2026-01-01T00:00:00Z"}"#;
        let snake = r#"{"id":"c1","name":"orders","resource_group_id":"rg","state":"STATE_READY",
            "type":"TYPE_BYOC","connection_type":"CONNECTION_TYPE_PRIVATE","cloud_provider":"CLOUD_PROVIDER_AWS",
            "region":"eu-west-1","kafka_api":{"seed_brokers":["b:9092"],"mtls":{"enabled":true},"sasl":{}},
            "schema_registry":{"url":"https://sr"},"dataplane_api":{"url":"https://dp"},
            "redpanda_console":{"url":"https://console"}}"#;
        let a: Cluster = serde_json::from_str(camel).unwrap();
        let b: Cluster = serde_json::from_str(snake).unwrap();
        assert_eq!(a, b);
        let k = a.kafka_api.unwrap();
        assert_eq!(k.seed_brokers, ["b:9092"]);
        assert_eq!(k.mtls, Some(Enabled { enabled: true }));
        assert_eq!(k.sasl, Some(Enabled { enabled: false }));

        let camel = r#"{"id":"s1","kafkaApi":{"seedBrokers":["p:9092"],"privateSeedBrokers":["q:9092"]},
            "schemaRegistry":{"url":"https://sr","privateUrl":"https://psr"},"consoleUrl":"https://c",
            "networkingConfig":{"public":"STATE_ENABLED","private":"STATE_DISABLED"},"serverlessRegion":"pro-us-east-1"}"#;
        let snake = r#"{"id":"s1","kafka_api":{"seed_brokers":["p:9092"],"private_seed_brokers":["q:9092"]},
            "schema_registry":{"url":"https://sr","private_url":"https://psr"},"console_url":"https://c",
            "networking_config":{"public":"STATE_ENABLED","private":"STATE_DISABLED"},"serverless_region":"pro-us-east-1"}"#;
        let a: ServerlessCluster = serde_json::from_str(camel).unwrap();
        assert_eq!(a, serde_json::from_str::<ServerlessCluster>(snake).unwrap());
        assert_eq!(a.kafka_api.unwrap().private_seed_brokers, ["q:9092"]);
    }

    #[test]
    fn requests_use_connect_json_names() {
        let r = PageRequest {
            page_size: 100,
            page_token: "",
        };
        assert_eq!(serde_json::to_string(&r).unwrap(), r#"{"pageSize":100}"#);
        let r = PageRequest {
            page_size: 5,
            page_token: "t",
        };
        assert_eq!(
            serde_json::to_string(&r).unwrap(),
            r#"{"pageSize":5,"pageToken":"t"}"#
        );
    }
}
