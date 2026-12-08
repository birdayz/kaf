use krafka::admin::{ConfigResource, DescribeClusterOptions, DescribeConfigsOptions};

use crate::{BrokerInfo, Client, ClusterInfo, Error, Result, TopicConfig};

impl Client {
    /// All config entries of broker `id`, ordered by name (`kaf node describe`).
    /// Sensitive values come back without a value.
    pub async fn broker_configs(&self, id: i32) -> Result<Vec<TopicConfig>> {
        let resource = ConfigResource::broker(id);
        let mut res = self
            .admin
            .describe_configs([resource.clone()], DescribeConfigsOptions::default())
            .await
            .map_err(Error::from_krafka)?;
        let entries = match res.remove(&resource) {
            Some(Ok(entries)) => entries,
            Some(Err(e)) => return Err(Error::from_krafka(e)),
            None => return Err(Error::Other(format!("broker {id} returned no configs"))),
        };
        let mut configs: Vec<TopicConfig> =
            entries.into_iter().map(TopicConfig::from_entry).collect();
        configs.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(configs)
    }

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
