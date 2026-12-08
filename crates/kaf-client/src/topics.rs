use std::collections::BTreeSet;

use krafka::admin::{DescribeTopicsOptions, ListTopicsOptions};

use crate::{Client, Error, Result, TopicSummary};

impl Client {
    /// Topics with partition and replica counts, ordered by name. Uses metadata
    /// only, so it needs no DescribeConfigs permission (kaf 0.2 audit T5).
    pub async fn list_topics(&self, include_internal: bool) -> Result<Vec<TopicSummary>> {
        let names = self
            .admin
            .list_topics(ListTopicsOptions::default().include_internal(include_internal))
            .await
            .map_err(Error::from_krafka)?;
        if names.is_empty() {
            return Ok(Vec::new());
        }
        let described = self
            .admin
            .describe_topics(
                names.iter().map(String::as_str),
                DescribeTopicsOptions::default(),
            )
            .await
            .map_err(Error::from_krafka)?;
        let mut topics = Vec::with_capacity(described.len());
        for (name, result) in described {
            // A topic deleted between list and describe is simply skipped.
            let Ok(t) = result else { continue };
            let replica_counts: BTreeSet<usize> =
                t.partitions.iter().map(|p| p.replicas.len()).collect();
            topics.push(TopicSummary {
                name,
                partitions: t.partitions.len() as i32,
                replication_factor: replica_counts.last().copied().unwrap_or(0) as i32,
                uneven_replication: replica_counts.len() > 1,
                is_internal: t.is_internal,
            });
        }
        topics.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(topics)
    }

    /// Number of partitions of `topic`.
    pub async fn partition_count(&self, topic: &str) -> Result<i32> {
        let mut described = self
            .admin
            .describe_topics([topic], DescribeTopicsOptions::default())
            .await
            .map_err(Error::from_krafka)?;
        match described.remove(topic) {
            Some(Ok(t)) => Ok(t.partitions.len() as i32),
            Some(Err(e)) => Err(Error::from_krafka(e)),
            None => Err(Error::TopicNotFound(topic.to_string())),
        }
    }
}
