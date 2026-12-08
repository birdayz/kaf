use krafka::admin::DescribeClusterOptions;

use crate::{BrokerInfo, Client, ClusterInfo, Error, Result};

impl Client {
    /// Cluster ID, controller and brokers, ordered by broker ID.
    pub async fn describe_cluster(&self) -> Result<ClusterInfo> {
        let c = self
            .admin
            .describe_cluster(DescribeClusterOptions::default())
            .await
            .map_err(Error::from_krafka)?;
        let mut brokers: Vec<BrokerInfo> = c
            .brokers
            .into_iter()
            .map(|b| BrokerInfo {
                id: b.id,
                host: b.host,
                port: b.port,
                rack: b.rack,
                is_controller: b.id == c.controller_id,
                is_fenced: b.is_fenced,
            })
            .collect();
        brokers.sort_by_key(|b| b.id);
        Ok(ClusterInfo {
            cluster_id: c.cluster_id,
            controller_id: c.controller_id,
            brokers,
        })
    }
}
