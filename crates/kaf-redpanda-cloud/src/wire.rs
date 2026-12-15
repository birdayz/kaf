//! The few Control Plane fields kaf reads. The REST gateway uses snake_case proto
//! names; the lowerCamelCase aliases accept protojson as well. Enums stay strings so
//! a new server value never fails a listing.

use serde::Deserialize;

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
pub(crate) struct ListServerlessClustersResponse {
    #[serde(alias = "serverless_clusters")]
    pub serverless_clusters: Vec<ServerlessCluster>,
    #[serde(alias = "next_page_token")]
    pub next_page_token: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn camel_and_snake_case_decode_the_same() {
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
}
