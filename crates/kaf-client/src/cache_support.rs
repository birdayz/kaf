//! What the record cache needs to know about a cluster and its logs (RFC 0010):
//! cluster and topic identity, and leader-epoch validation.

use krafka::admin::{DescribeTopicsOptions, OffsetForLeaderEpochOptions, TopicPartition};

use crate::{Client, Error, Result};

/// A topic's identity for cache directories.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TopicIdentity {
    /// The topic UUID (URL-safe base64, as in Kafka tools); `None` on
    /// clusters older than Kafka 2.8.
    pub topic_id: Option<String>,
    pub partitions: i32,
}

/// Where a leader epoch ends, from `OffsetForLeaderEpoch`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EpochEnd {
    /// The epoch the answer is about: the requested one, or the largest epoch
    /// below it when the log was truncated and that epoch no longer exists.
    pub epoch: i32,
    /// Exclusive end offset of that epoch.
    pub end_offset: i64,
}

impl Client {
    /// The cluster ID (stable across restarts, different for a rebuilt
    /// cluster).
    pub async fn cluster_id(&self) -> Result<String> {
        Ok(self.describe_cluster().await?.cluster_id)
    }

    /// Topic UUID and partition count in one metadata call.
    pub async fn topic_identity(&self, topic: &str) -> Result<TopicIdentity> {
        let mut described = self
            .admin
            .describe_topics([topic], DescribeTopicsOptions::default())
            .await
            .map_err(Error::from_krafka)?;
        match described.remove(topic) {
            Some(Ok(t)) => Ok(TopicIdentity {
                topic_id: (t.topic_id != [0; 16]).then(|| crate::topics::base64url(&t.topic_id)),
                partitions: i32::try_from(t.partitions.len()).unwrap_or(i32::MAX),
            }),
            Some(Err(e)) => Err(Error::from_krafka(e)),
            None => Err(Error::TopicNotFound(topic.to_string())),
        }
    }

    /// Asks each partition's leader where the given leader epochs end, the
    /// way consumers detect log truncation (KIP-101/320). One entry per
    /// requested partition; a partition that failed carries its own error.
    pub async fn epoch_end_offsets(
        &self,
        topic: &str,
        epochs: &[(i32, i32)],
    ) -> Result<Vec<(i32, Result<EpochEnd>)>> {
        let answers = self
            .admin
            .offset_for_leader_epoch(
                epochs
                    .iter()
                    .map(|&(p, e)| (TopicPartition::new(topic, p), e)),
                OffsetForLeaderEpochOptions::default(),
            )
            .await
            .map_err(Error::from_krafka)?;
        let mut out: Vec<(i32, Result<EpochEnd>)> = answers
            .into_iter()
            .map(|(tp, r)| {
                (
                    tp.partition,
                    r.map(|e| EpochEnd {
                        epoch: e.leader_epoch,
                        end_offset: e.end_offset,
                    })
                    .map_err(Error::from_krafka),
                )
            })
            .collect();
        out.sort_by_key(|(p, _)| *p);
        Ok(out)
    }
}
