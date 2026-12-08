use krafka::admin::{ConfigResource, DescribeClusterOptions, DescribeConfigsOptions};
use krafka::error::{KrafkaError, ProtocolErrorKind};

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
        let c = match self
            .admin
            .describe_cluster(DescribeClusterOptions::default())
            .await
        {
            Ok(c) => c,
            // Brokers without DescribeCluster (KIP-700, Kafka 2.8+; Redpanda
            // 23.x and older) still answer Metadata, which has the same data.
            Err(KrafkaError::Protocol {
                kind: ProtocolErrorKind::UnknownApiVersion,
                ..
            }) => return self.cluster_from_metadata().await,
            Err(e) => return Err(Error::from_krafka(e)),
        };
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

    /// Cluster ID, controller and brokers from a Metadata response, for
    /// brokers that lack DescribeCluster.
    ///
    /// krafka's public API exposes no broker list, so this reads the metadata
    /// cache through its `internal` feature (krafka is pinned to one exact
    /// version). Upstream draft: docs/upstream/krafka-describe-cluster-fallback.md.
    async fn cluster_from_metadata(&self) -> Result<ClusterInfo> {
        let md = krafka::__private::kafka_metadata(&self.kafka);
        md.force_refresh(None).await.map_err(Error::from_krafka)?;
        let controller_id = md.controller().map_or(-1, |b| b.id());
        let brokers = md
            .brokers()
            .into_iter()
            .map(|b| BrokerInfo {
                id: b.id(),
                host: b.host().to_string(),
                port: b.port(),
                rack: b.rack().map(str::to_string),
                is_controller: b.id() == controller_id,
                is_fenced: false,
            })
            .collect();
        Ok(ClusterInfo {
            cluster_id: md.cluster_id().unwrap_or_default(),
            controller_id,
            brokers,
        })
    }
}
