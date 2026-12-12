use serde::Serialize;

#[derive(Clone, Debug, Serialize)]
pub struct ClusterInfo {
    pub cluster_id: String,
    pub controller_id: i32,
    pub brokers: Vec<BrokerInfo>,
}

#[derive(Clone, Debug, Serialize)]
pub struct BrokerInfo {
    pub id: i32,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
    pub is_controller: bool,
    pub is_fenced: bool,
}

#[derive(Clone, Debug, Serialize)]
pub struct TopicSummary {
    pub name: String,
    pub partitions: i32,
    /// Highest replica count across partitions.
    pub replication_factor: i32,
    /// True when partitions have different replica counts.
    pub uneven_replication: bool,
    pub is_internal: bool,
}
