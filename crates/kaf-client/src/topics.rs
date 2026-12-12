//! Topic administration: list, describe, create, delete, configs, partitions,
//! reassignments and record deletion.
//!
//! Types for these operations live here rather than in `types.rs`; they are
//! re-exported from the crate root.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::Ordering;
use std::time::Duration;

use krafka::admin::{
    AlterPartitionReassignmentsOptions, ConfigEntry, ConfigOp, ConfigResource,
    CreatePartitionsOptions, CreateTopicsOptions, DeleteRecordsOptions, DeleteTopicsOptions,
    DescribeConfigsOptions, DescribeLogDirsOptions, DescribeTopicsOptions,
    IncrementalAlterConfigsOptions, ListOffsetsOptions, ListTopicsOptions, NewTopic, OffsetSpec,
    TopicPartition,
};
use krafka::error::{ErrorCode, KrafkaError};
use serde::Serialize;

use crate::{Client, Error, Result, TopicSummary};

/// Partitions per ListOffsets request in [`Client::topic_watermark_sums`].
const WATERMARK_BATCH_PARTITIONS: usize = 2000;
/// Concurrent ListOffsets request pairs in [`Client::topic_watermark_sums`].
const WATERMARK_REQUESTS: usize = 4;

/// Groups topics into batches of about `max` partitions (a topic is never
/// split; one larger than `max` gets its own batch).
fn batch_by_partitions(topics: &[(String, i32)], max: usize) -> Vec<Vec<(String, i32)>> {
    let mut batches: Vec<Vec<(String, i32)>> = Vec::new();
    let mut size = 0usize;
    for (name, n) in topics {
        let n_usize = (*n).max(0) as usize;
        if batches.is_empty() || (size + n_usize > max && size > 0) {
            batches.push(Vec::new());
            size = 0;
        }
        if let Some(b) = batches.last_mut() {
            b.push((name.clone(), *n));
        }
        size += n_usize;
    }
    batches
}

/// A listing may reuse a fetch of all topics made this recently.
const FRESH_METADATA: Duration = Duration::from_secs(1);

/// How long a timestamp lookup may retry on brokers without MaxTimestamp.
const LEGACY_TIMESTAMP_LOOKUP: Duration = Duration::from_secs(3);

/// Full description of one topic (`kaf topic describe`).
#[derive(Clone, Debug, Serialize)]
pub struct TopicDetail {
    pub name: String,
    /// Topic ID in Kafka's base64url notation; `None` when the broker has none.
    pub topic_id: Option<String>,
    pub is_internal: bool,
    /// Highest replica count across partitions.
    pub replication_factor: i32,
    pub partitions: Vec<PartitionDetail>,
    /// Sum of `high_watermark - low_watermark` over all partitions. Approximate:
    /// compaction, transaction markers and aborted records make the real count
    /// lower (kaf 0.2 audit T6).
    pub approximate_records: i64,
    /// Sum of the leader replicas' log sizes; `None` when log dirs could not be
    /// described (see `size_unavailable`).
    pub size_bytes: Option<i64>,
    /// Why sizes are missing, e.g. no DescribeLogDirs permission.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub size_unavailable: Option<String>,
    /// Every config entry the broker reported, ordered by name.
    pub configs: Vec<TopicConfig>,
    /// Why configs are missing, e.g. no DescribeConfigs permission.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub configs_unavailable: Option<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct PartitionDetail {
    pub partition: i32,
    /// `None` while the partition has no leader.
    pub leader: Option<i32>,
    pub leader_epoch: Option<i32>,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub offline_replicas: Vec<i32>,
    /// Log start offset; `None` if the leader could not be asked.
    pub low_watermark: Option<i64>,
    pub high_watermark: Option<i64>,
    /// Log size of the leader replica in bytes.
    pub size_bytes: Option<i64>,
}

impl PartitionDetail {
    /// Fewer in-sync replicas than replicas, or no leader.
    pub fn is_under_replicated(&self) -> bool {
        self.leader.is_none() || self.isr.len() < self.replicas.len()
    }
}

/// One configuration entry of a topic.
#[derive(Clone, Debug, Serialize)]
pub struct TopicConfig {
    pub name: String,
    /// `None` for sensitive values (the broker never returns them) or when unset.
    pub value: Option<String>,
    pub source: ConfigSource,
    pub is_default: bool,
    pub is_sensitive: bool,
    pub read_only: bool,
}

/// Where a config value comes from (DescribeConfigs `ConfigSource`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigSource {
    /// Set on the topic (an override).
    Topic,
    /// Dynamic config of one broker.
    DynamicBroker,
    /// Dynamic cluster-wide broker default.
    DynamicDefaultBroker,
    /// `server.properties` of the broker.
    StaticBroker,
    /// Kafka's built-in default.
    Default,
    Unknown,
}

impl ConfigSource {
    fn from_wire(source: i8, is_default: bool) -> Self {
        match source {
            1 => Self::Topic,
            2 => Self::DynamicBroker,
            3 => Self::DynamicDefaultBroker,
            4 => Self::StaticBroker,
            5 => Self::Default,
            // DescribeConfigs v0 has no source, only the default flag.
            _ if is_default => Self::Default,
            _ => Self::Unknown,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Topic => "topic",
            Self::DynamicBroker => "dynamic_broker",
            Self::DynamicDefaultBroker => "dynamic_default_broker",
            Self::StaticBroker => "static_broker",
            Self::Default => "default",
            Self::Unknown => "unknown",
        }
    }
}

impl TopicConfig {
    pub(crate) fn from_entry(e: ConfigEntry) -> Self {
        let source = ConfigSource::from_wire(e.config_source, e.is_default);
        Self {
            value: if e.is_sensitive { None } else { e.value },
            name: e.name,
            is_default: e.is_default || source == ConfigSource::Default,
            source,
            is_sensitive: e.is_sensitive,
            read_only: e.read_only,
        }
    }
}

/// A topic to create. `-1` for partitions or replication factor means the
/// broker default (kaf 0.2 audit T4).
#[derive(Clone, Debug)]
pub struct NewTopicSpec {
    pub name: String,
    pub partitions: i32,
    pub replication_factor: i16,
    pub configs: Vec<(String, String)>,
}

/// One incremental config change (IncrementalAlterConfigs; audit T1, T2).
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum ConfigChange {
    Set { name: String, value: String },
    Delete { name: String },
}

impl ConfigChange {
    pub fn name(&self) -> &str {
        match self {
            Self::Set { name, .. } | Self::Delete { name } => name,
        }
    }

    fn to_op(&self) -> ConfigOp {
        match self {
            Self::Set { name, value } => ConfigOp::set(name, value),
            Self::Delete { name } => ConfigOp::delete(name),
        }
    }
}

/// How long to wait for a config change to show in DescribeConfigs.
const CONFIG_SETTLE: std::time::Duration = std::time::Duration::from_secs(2);
/// How long to wait for a created topic to show up in metadata with leaders.
const TOPIC_SETTLE: std::time::Duration = std::time::Duration::from_secs(5);
const SETTLE_POLL: std::time::Duration = std::time::Duration::from_millis(100);

/// The result of [`Client::alter_topic_configs_and_wait`]: the topic's configs
/// before the change and from the settled state after it.
#[derive(Clone, Debug, Serialize)]
pub struct ConfigAlteration {
    /// `None` when the configs cannot be read (e.g. no DescribeConfigs ACL).
    pub before: Option<Vec<TopicConfig>>,
    /// The configs once every change was visible, or the last read when it
    /// timed out; `None` for a dry run or when they cannot be read.
    pub after: Option<Vec<TopicConfig>>,
    /// Every change was visible in `after` (always true for a dry run).
    pub settled: bool,
}

/// Whether every change in `changes` is reflected in `configs`: a SET shows the
/// value as a topic override (sensitive values are never returned, so only the
/// override is checked), a DELETE leaves no topic override.
pub fn changes_visible(configs: &[TopicConfig], changes: &[ConfigChange]) -> bool {
    changes.iter().all(|c| {
        let e = configs.iter().find(|e| e.name == c.name());
        match c {
            ConfigChange::Set { value, .. } => e.is_some_and(|e| {
                e.source == ConfigSource::Topic
                    && (e.is_sensitive || e.value.as_ref() == Some(value))
            }),
            ConfigChange::Delete { .. } => e.is_none_or(|e| e.source != ConfigSource::Topic),
        }
    })
}

/// Low and high watermark of one partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct Watermarks {
    pub low: i64,
    pub high: i64,
}

impl Client {
    /// Topics with partition and replica counts, ordered by name. Uses metadata
    /// only, so it needs no DescribeConfigs permission (kaf 0.2 audit T5).
    pub async fn list_topics(&self, include_internal: bool) -> Result<Vec<TopicSummary>> {
        let options = ListTopicsOptions::default().include_internal(include_internal);
        // Right after connect the metadata is as current as a new fetch, and a
        // new fetch waits 100 ms for krafka's backoff: reuse it, unless this
        // client changed the topics since.
        let names = if self.topics_changed.swap(false, Ordering::Relaxed) {
            self.admin.list_topics(options).await
        } else {
            self.admin.list_topics_recent(options, FRESH_METADATA).await
        }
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

    /// Partition counts of several topics with one metadata request (a
    /// request per topic costs a round trip each: 5000 topics at 50 ms is
    /// four minutes). One result per input topic, in order; unknown topics
    /// are `TopicNotFound`.
    pub async fn partition_counts(&self, topics: &[&str]) -> Result<Vec<Result<i32>>> {
        if topics.is_empty() {
            return Ok(Vec::new());
        }
        let mut described = self
            .admin
            .describe_topics(topics.iter().copied(), DescribeTopicsOptions::default())
            .await
            .map_err(Error::from_krafka)?;
        Ok(topics
            .iter()
            .map(|&name| match described.remove(name) {
                Some(Ok(t)) => Ok(t.partitions.len() as i32),
                Some(Err(e)) => Err(topic_error(name, e)),
                None => Err(Error::TopicNotFound(name.to_string())),
            })
            .collect())
    }

    /// Summed (low, high) watermarks of many topics at once, for list views.
    /// Partitions of all topics go into a few large ListOffsets requests
    /// (the engine splits each by partition leader) instead of two requests
    /// per topic; at most [`WATERMARK_REQUESTS`] run concurrently. A topic
    /// with an unreadable partition is left out of the result.
    pub async fn topic_watermark_sums(
        &self,
        topics: &[(String, i32)],
    ) -> Result<HashMap<String, Watermarks>> {
        use futures::StreamExt;
        let batches = batch_by_partitions(topics, WATERMARK_BATCH_PARTITIONS);
        // Futures are built before streaming them (see `groups_lag`).
        let fetches: Vec<_> = batches
            .iter()
            .map(|batch| self.watermark_batch(batch))
            .collect();
        let mut out = HashMap::with_capacity(topics.len());
        let mut results = futures::stream::iter(fetches).buffer_unordered(WATERMARK_REQUESTS);
        while let Some(r) = results.next().await {
            out.extend(r?);
        }
        Ok(out)
    }

    async fn watermark_batch(
        &self,
        batch: &[(String, i32)],
    ) -> Result<HashMap<String, Watermarks>> {
        let tps = |spec: OffsetSpec| {
            batch.iter().flat_map(move |(t, n)| {
                (0..*n).map(move |p| (TopicPartition::new(t.as_str(), p), spec))
            })
        };
        let (low, high) = futures::join!(
            self.admin
                .list_offsets(tps(OffsetSpec::Earliest), ListOffsetsOptions::default()),
            self.admin
                .list_offsets(tps(OffsetSpec::Latest), ListOffsetsOptions::default()),
        );
        let (low, high) = (
            low.map_err(Error::from_krafka)?,
            high.map_err(Error::from_krafka)?,
        );
        let mut sums: HashMap<&str, Option<Watermarks>> = batch
            .iter()
            .map(|(t, _)| (t.as_str(), Some(Watermarks { low: 0, high: 0 })))
            .collect();
        for (tp, r) in &low {
            let slot = sums.get_mut(tp.topic.as_str());
            match (slot, r) {
                (Some(Some(w)), Ok(o)) => w.low += o.offset.max(0),
                (Some(s), _) => *s = None,
                (None, _) => {}
            }
        }
        for (tp, r) in &high {
            let slot = sums.get_mut(tp.topic.as_str());
            match (slot, r) {
                (Some(Some(w)), Ok(o)) => w.high += o.offset.max(0),
                (Some(s), _) => *s = None,
                (None, _) => {}
            }
        }
        // A topic the broker did not answer for in full is unreadable.
        let expected: HashMap<&str, usize> = batch
            .iter()
            .map(|(t, n)| (t.as_str(), *n as usize))
            .collect();
        let mut seen: HashMap<&str, usize> = HashMap::new();
        for tp in low.keys() {
            *seen.entry(tp.topic.as_str()).or_default() += 1;
        }
        Ok(sums
            .into_iter()
            .filter(|(t, _)| seen.get(t).copied().unwrap_or(0) == expected[t])
            .filter_map(|(t, w)| Some((t.to_string(), w?)))
            .collect())
    }

    /// Number of partitions of `topic`.
    pub async fn partition_count(&self, topic: &str) -> Result<i32> {
        Ok(self.describe_partitions(topic).await?.len() as i32)
    }

    /// Partitions of `topic` with leader, replicas and ISR (metadata only;
    /// watermarks and sizes are `None`).
    pub async fn describe_partitions(&self, topic: &str) -> Result<Vec<PartitionDetail>> {
        Ok(self.topic_metadata(topic).await?.2)
    }

    /// (topic id, is internal, partitions) from metadata.
    async fn topic_metadata(
        &self,
        topic: &str,
    ) -> Result<(Option<String>, bool, Vec<PartitionDetail>)> {
        let mut described = self
            .admin
            .describe_topics([topic], DescribeTopicsOptions::default())
            .await
            .map_err(Error::from_krafka)?;
        let t = match described.remove(topic) {
            Some(Ok(t)) => t,
            Some(Err(e)) => return Err(topic_error(topic, e)),
            None => return Err(Error::TopicNotFound(topic.to_string())),
        };
        let id = (t.topic_id != [0; 16]).then(|| base64url(&t.topic_id));
        let partitions = t
            .partitions
            .into_iter()
            .map(|p| PartitionDetail {
                partition: p.partition,
                leader: p.leader,
                leader_epoch: p.leader_epoch,
                replicas: p.replicas,
                isr: p.isr,
                offline_replicas: p.offline_replicas,
                low_watermark: None,
                high_watermark: None,
                size_bytes: None,
            })
            .collect();
        Ok((id, t.is_internal, partitions))
    }

    /// Everything about one topic: partitions, watermarks, sizes and configs.
    /// Sizes and configs degrade to `None` with a reason when the principal
    /// lacks permission; watermarks are `None` for partitions without a
    /// reachable leader.
    pub async fn describe_topic(&self, topic: &str) -> Result<TopicDetail> {
        let (topic_id, is_internal, mut partitions) = self.topic_metadata(topic).await?;
        let ids: Vec<i32> = partitions.iter().map(|p| p.partition).collect();
        let brokers: BTreeSet<i32> = partitions
            .iter()
            .flat_map(|p| p.replicas.iter().copied())
            .collect();

        let (marks, sizes, configs) = futures::join!(
            self.watermarks(topic, &ids),
            self.leader_sizes(topic, &partitions, brokers),
            self.topic_configs(topic),
        );

        let marks = marks?;
        for p in &mut partitions {
            if let Some(Ok(w)) = marks.get(&p.partition) {
                p.low_watermark = Some(w.low);
                p.high_watermark = Some(w.high);
            }
        }
        let approximate_records = partitions
            .iter()
            .filter_map(|p| Some(p.high_watermark? - p.low_watermark?))
            .sum();

        let (size_bytes, size_unavailable) = match sizes {
            Ok(sizes) => {
                for p in &mut partitions {
                    p.size_bytes = sizes.get(&p.partition).copied();
                }
                (Some(sizes.values().sum()), None)
            }
            Err(e) => (None, Some(e.to_string())),
        };
        let (configs, configs_unavailable) = match configs {
            Ok(c) => (c, None),
            Err(e) => (Vec::new(), Some(e.to_string())),
        };
        let replication_factor = partitions
            .iter()
            .map(|p| p.replicas.len())
            .max()
            .unwrap_or(0) as i32;
        Ok(TopicDetail {
            name: topic.to_string(),
            topic_id,
            is_internal,
            replication_factor,
            partitions,
            approximate_records,
            size_bytes,
            size_unavailable,
            configs,
            configs_unavailable,
        })
    }

    /// All config entries of `topic`, ordered by name.
    pub async fn topic_configs(&self, topic: &str) -> Result<Vec<TopicConfig>> {
        let resource = ConfigResource::topic(topic);
        let mut res = self
            .admin
            .describe_configs([resource.clone()], DescribeConfigsOptions::default())
            .await
            .map_err(Error::from_krafka)?;
        let entries = match res.remove(&resource) {
            Some(Ok(entries)) => entries,
            Some(Err(e)) => return Err(topic_error(topic, e)),
            None => return Err(Error::TopicNotFound(topic.to_string())),
        };
        let mut configs: Vec<TopicConfig> =
            entries.into_iter().map(TopicConfig::from_entry).collect();
        configs.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(configs)
    }

    /// Low and high watermarks per partition. Partitions whose leader could not
    /// answer carry their own error.
    pub async fn watermarks(
        &self,
        topic: &str,
        partitions: &[i32],
    ) -> Result<BTreeMap<i32, Result<Watermarks>>> {
        let (low, high) = futures::join!(
            self.list_offsets(topic, partitions, OffsetSpec::Earliest),
            self.list_offsets(topic, partitions, OffsetSpec::Latest),
        );
        let (mut low, mut high) = (low?, high?);
        Ok(partitions
            .iter()
            .map(|&p| {
                let w = match (low.remove(&p), high.remove(&p)) {
                    (Some(Ok(low)), Some(Ok(high))) => Ok(Watermarks { low, high }),
                    (Some(Err(e)), _) | (_, Some(Err(e))) => Err(e),
                    _ => Err(Error::Other(format!("no offsets returned for {topic}/{p}"))),
                };
                (p, w)
            })
            .collect())
    }

    /// The first offset with a timestamp at or after `timestamp_ms` per
    /// partition. A timestamp after the last record resolves to the high
    /// watermark (ListOffsets semantics; kaf 0.2 audit G3).
    pub async fn offsets_for_timestamp(
        &self,
        topic: &str,
        partitions: &[i32],
        timestamp_ms: i64,
    ) -> Result<BTreeMap<i32, Result<i64>>> {
        // krafka 0.33 treats "no record at or after this time" (offset -1) as
        // the retriable OFFSET_NOT_AVAILABLE and retries until the deadline,
        // so a plain lookup past the end (or on an empty partition) takes the
        // whole timeout. Answer those cases from the watermarks and the
        // partition's max timestamp (KIP-734) and only look up the rest.
        let marks = self.watermarks(topic, partitions).await?;
        let mut out = BTreeMap::new();
        let mut non_empty = Vec::new();
        for &p in partitions {
            match marks.get(&p) {
                Some(Ok(w)) if w.low >= w.high => {
                    out.insert(p, Ok(w.high));
                }
                Some(Ok(_)) => non_empty.push(p),
                Some(Err(e)) => {
                    out.insert(p, Err(e.clone()));
                }
                None => {
                    out.insert(p, Err(Error::Other(format!("no offsets for {topic}/{p}"))));
                }
            }
        }
        let max = self
            .list_offsets_raw(topic, &non_empty, OffsetSpec::MaxTimestamp, None)
            .await?;
        let mut lookup = Vec::new();
        // Brokers before Kafka 3.0 cannot answer MaxTimestamp (ListOffsets v7).
        let mut lookup_legacy = Vec::new();
        for p in non_empty {
            match max.get(&p) {
                Some(Ok((_, Some(max_ts)))) if *max_ts < timestamp_ms => {
                    if let Some(Ok(w)) = marks.get(&p) {
                        out.insert(p, Ok(w.high));
                    }
                }
                // Older brokers (no MaxTimestamp) fall back to the plain lookup,
                // which krafka retries on "no such offset" until its deadline.
                Some(Err(_)) => lookup_legacy.push(p),
                _ => lookup.push(p),
            }
        }
        let mut at = self
            .list_offsets_raw(topic, &lookup, OffsetSpec::Timestamp(timestamp_ms), None)
            .await?;
        // Bounded: a timestamp past the end of a partition would otherwise take
        // the whole operation timeout; its last error is "no such offset".
        at.extend(
            self.list_offsets_raw(
                topic,
                &lookup_legacy,
                OffsetSpec::Timestamp(timestamp_ms),
                Some(LEGACY_TIMESTAMP_LOOKUP),
            )
            .await?,
        );
        lookup.extend(lookup_legacy);
        for p in lookup {
            let r = match at.remove(&p) {
                Some(Ok((o, _))) => Ok(o),
                Some(Err(KrafkaError::Broker {
                    code: ErrorCode::OffsetNotAvailable,
                    ..
                })) => match marks.get(&p) {
                    Some(Ok(w)) => Ok(w.high),
                    _ => Err(Error::Other(format!("no end offset for {topic}/{p}"))),
                },
                Some(Err(e)) => Err(Error::from_krafka(e)),
                None => Err(Error::Other(format!("no offset returned for {topic}/{p}"))),
            };
            out.insert(p, r);
        }
        Ok(out)
    }

    async fn list_offsets(
        &self,
        topic: &str,
        partitions: &[i32],
        spec: OffsetSpec,
    ) -> Result<HashMap<i32, Result<i64>>> {
        Ok(self
            .list_offsets_raw(topic, partitions, spec, None)
            .await?
            .into_iter()
            .map(|(p, r)| (p, r.map(|(o, _)| o).map_err(Error::from_krafka)))
            .collect())
    }

    async fn list_offsets_raw(
        &self,
        topic: &str,
        partitions: &[i32],
        spec: OffsetSpec,
        timeout: Option<Duration>,
    ) -> Result<HashMap<i32, std::result::Result<(i64, Option<i64>), KrafkaError>>> {
        if partitions.is_empty() {
            return Ok(HashMap::new());
        }
        let mut options = ListOffsetsOptions::default();
        if let Some(t) = timeout {
            options = options.timeout(t);
        }
        let res = self
            .admin
            .list_offsets(
                partitions
                    .iter()
                    .map(|&p| (TopicPartition::new(topic, p), spec)),
                options,
            )
            .await
            .map_err(Error::from_krafka)?;
        Ok(res
            .into_iter()
            .map(|(tp, r)| (tp.partition, r.map(|o| (o.offset, o.timestamp))))
            .collect())
    }

    /// Log size of each partition's leader replica (DescribeLogDirs).
    async fn leader_sizes(
        &self,
        topic: &str,
        partitions: &[PartitionDetail],
        brokers: BTreeSet<i32>,
    ) -> Result<HashMap<i32, i64>> {
        if partitions.is_empty() {
            return Ok(HashMap::new());
        }
        let tps: Vec<TopicPartition> = partitions
            .iter()
            .map(|p| TopicPartition::new(topic, p.partition))
            .collect();
        let res = self
            .admin
            .describe_log_dirs(brokers, DescribeLogDirsOptions::default().partitions(tps))
            .await
            .map_err(Error::from_krafka)?;
        // (partition, broker) -> size of the current (non-future) replica.
        let mut replica_sizes: HashMap<(i32, i32), i64> = HashMap::new();
        let mut first_error = None;
        for (broker, dirs) in res {
            let dirs = match dirs {
                Ok(d) => d,
                Err(e) => {
                    first_error.get_or_insert(e);
                    continue;
                }
            };
            for dir in dirs.into_values().flatten() {
                for (tp, r) in dir.replicas {
                    if tp.topic == topic && !r.is_future {
                        replica_sizes.insert((tp.partition, broker), r.size);
                    }
                }
            }
        }
        if replica_sizes.is_empty()
            && let Some(e) = first_error
        {
            return Err(Error::from_krafka(e));
        }
        Ok(partitions
            .iter()
            .filter_map(|p| {
                let size = match p.leader {
                    Some(l) => replica_sizes.get(&(p.partition, l)).copied(),
                    None => None,
                }
                .or_else(|| {
                    p.replicas
                        .iter()
                        .filter_map(|&b| replica_sizes.get(&(p.partition, b)).copied())
                        .max()
                })?;
                Some((p.partition, size))
            })
            .collect())
    }

    /// Applies config changes and waits until they are visible.
    ///
    /// Brokers apply config changes asynchronously (KRaft metadata log), so a
    /// describe right after the alter can still show the old value. This reads
    /// the configs first (so "topic not found" is clear and the old values are
    /// known), alters, then polls for up to 2 s until every change shows. With
    /// `validate_only` nothing is changed and nothing is awaited. Without
    /// DescribeConfigs permission the change still goes ahead and the result
    /// has no `before`/`after`.
    pub async fn alter_topic_configs_and_wait(
        &self,
        topic: &str,
        changes: &[ConfigChange],
        validate_only: bool,
    ) -> Result<ConfigAlteration> {
        let before = self.readable_configs(topic).await?;
        self.alter_topic_configs(topic, changes, validate_only)
            .await?;
        if validate_only {
            return Ok(ConfigAlteration {
                before,
                after: None,
                settled: true,
            });
        }
        let deadline = tokio::time::Instant::now() + CONFIG_SETTLE;
        let mut after = self.readable_configs(topic).await?;
        loop {
            match &after {
                // Unreadable: nothing to wait for.
                None => {
                    return Ok(ConfigAlteration {
                        before,
                        after,
                        settled: false,
                    });
                }
                Some(c) if changes_visible(c, changes) => {
                    return Ok(ConfigAlteration {
                        before,
                        after,
                        settled: true,
                    });
                }
                Some(_) if tokio::time::Instant::now() >= deadline => {
                    return Ok(ConfigAlteration {
                        before,
                        after,
                        settled: false,
                    });
                }
                Some(_) => {
                    tokio::time::sleep(SETTLE_POLL).await;
                    after = self.readable_configs(topic).await?;
                }
            }
        }
    }

    /// The topic's configs, or `None` when they cannot be read for a reason
    /// other than the topic not existing.
    async fn readable_configs(&self, topic: &str) -> Result<Option<Vec<TopicConfig>>> {
        match self.topic_configs(topic).await {
            Ok(c) => Ok(Some(c)),
            Err(e @ Error::TopicNotFound(_)) => Err(e),
            Err(Error::Broker { code: 3, .. }) => Err(Error::TopicNotFound(topic.to_string())),
            Err(_) => Ok(None),
        }
    }

    /// Creates a topic and waits (up to 5 s) until metadata lists it with a
    /// leader for every partition, so `create && produce` in a script cannot
    /// race the controller. Returns whether it became visible in time; the
    /// topic exists either way. With `validate_only` nothing is created or
    /// awaited.
    pub async fn create_topic_and_wait(
        &self,
        spec: &NewTopicSpec,
        validate_only: bool,
    ) -> Result<bool> {
        self.create_topic(spec, validate_only).await?;
        if validate_only {
            return Ok(true);
        }
        let deadline = tokio::time::Instant::now() + TOPIC_SETTLE;
        loop {
            // Not found yet, or leaders not elected yet: keep polling.
            if let Ok(parts) = self.describe_partitions(&spec.name).await
                && !parts.is_empty()
                && parts.iter().all(|p| p.leader.is_some())
            {
                return Ok(true);
            }
            if tokio::time::Instant::now() >= deadline {
                return Ok(false);
            }
            tokio::time::sleep(SETTLE_POLL).await;
        }
    }

    /// Creates one topic. With `validate_only` the broker checks the request
    /// without creating anything.
    pub async fn create_topic(&self, spec: &NewTopicSpec, validate_only: bool) -> Result<()> {
        if !validate_only {
            self.topics_changed.store(true, Ordering::Relaxed);
        }
        match self.create_topic_once(spec, validate_only).await {
            // Brokers before Kafka 2.4 (KIP-464) reject -1 ("use the broker
            // default"): look the defaults up and ask for them explicitly.
            Err(Error::Broker { code: 37 | 38, .. })
                if spec.partitions < 1 || spec.replication_factor < 1 =>
            {
                let (partitions, replicas) = self.broker_topic_defaults().await?;
                let spec = NewTopicSpec {
                    partitions: if spec.partitions < 1 {
                        partitions
                    } else {
                        spec.partitions
                    },
                    replication_factor: if spec.replication_factor < 1 {
                        replicas
                    } else {
                        spec.replication_factor
                    },
                    ..spec.clone()
                };
                self.create_topic_once(&spec, validate_only).await
            }
            r => r,
        }
    }

    /// `num.partitions` and `default.replication.factor` of the first broker.
    async fn broker_topic_defaults(&self) -> Result<(i32, i16)> {
        let broker = self
            .describe_cluster()
            .await?
            .brokers
            .first()
            .map(|b| b.id)
            .ok_or_else(|| Error::Other("the cluster reports no brokers".into()))?;
        let resource = ConfigResource::broker(broker);
        let mut res = self
            .admin
            .describe_configs([resource.clone()], DescribeConfigsOptions::default())
            .await
            .map_err(Error::from_krafka)?;
        let entries = res
            .remove(&resource)
            .ok_or_else(|| Error::Other(format!("no configs returned for broker {broker}")))?
            .map_err(Error::from_krafka)?;
        let get = |name: &str| {
            entries
                .iter()
                .find(|e| e.name == name)
                .and_then(|e| e.value.as_deref())
                .and_then(|v| v.parse::<i64>().ok())
        };
        let partitions = get("num.partitions").unwrap_or(1);
        let replicas = get("default.replication.factor").unwrap_or(1);
        Ok((
            i32::try_from(partitions).unwrap_or(1),
            i16::try_from(replicas).unwrap_or(1),
        ))
    }

    async fn create_topic_once(&self, spec: &NewTopicSpec, validate_only: bool) -> Result<()> {
        let mut topic = NewTopic::new(&spec.name, spec.partitions, spec.replication_factor)
            .map_err(|e| Error::Config(e.to_string()))?;
        for (k, v) in &spec.configs {
            topic = topic.with_config(k, v);
        }
        let mut res = self
            .admin
            .create_topics(
                [topic],
                CreateTopicsOptions::default().validate_only(validate_only),
            )
            .await
            .map_err(Error::from_krafka)?;
        match res.remove(&spec.name) {
            Some(r) => r.map_err(Error::from_krafka),
            None => Err(Error::Other(format!(
                "broker returned no result for topic {}",
                spec.name
            ))),
        }
    }

    /// Waits (briefly, best effort) until the brokers' metadata no longer has
    /// `topics`. The controller commits before the brokers have applied a
    /// change, so without this a `kaf topics` right after `kaf topic delete`
    /// could still show the topic (kaf used to hide that race behind a 100 ms
    /// metadata backoff; `create_topic_and_wait` covers creation).
    async fn wait_until_gone(&self, mut topics: Vec<String>) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            if let Ok(described) = self
                .admin
                .describe_topics(topics.iter(), DescribeTopicsOptions::default())
                .await
            {
                topics.retain(|t| matches!(described.get(t), Some(Ok(_))));
            }
            if topics.is_empty() || tokio::time::Instant::now() >= deadline {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Like [`wait_until_gone`](Self::wait_until_gone), for a topic that
    /// should now have `total` partitions.
    async fn wait_for_partition_count(&self, topic: &str, total: i32) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
        loop {
            let ready = self
                .admin
                .describe_topics([topic], DescribeTopicsOptions::default())
                .await
                .is_ok_and(
                    |m| matches!(m.get(topic), Some(Ok(t)) if t.partitions.len() as i32 >= total),
                );
            if ready || tokio::time::Instant::now() >= deadline {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Deletes topics. Returns a result per topic, in the given order.
    pub async fn delete_topics(&self, names: &[String]) -> Result<Vec<(String, Result<()>)>> {
        self.topics_changed.store(true, Ordering::Relaxed);
        let mut res = self
            .admin
            .delete_topics(names, DeleteTopicsOptions::default())
            .await
            .map_err(Error::from_krafka)?;
        let results: Vec<(String, Result<()>)> = names
            .iter()
            .map(|n| {
                let r = match res.remove(n) {
                    Some(r) => r.map_err(|e| topic_error(n, e)),
                    None => Err(Error::Other(format!("broker returned no result for {n}"))),
                };
                (n.clone(), r)
            })
            .collect();
        let deleted: Vec<String> = results
            .iter()
            .filter(|(_, r)| r.is_ok())
            .map(|(n, _)| n.clone())
            .collect();
        self.wait_until_gone(deleted).await;
        Ok(results)
    }

    /// Applies incremental config changes to a topic (IncrementalAlterConfigs).
    /// Keys not named are left untouched (kaf 0.2 audit T1, T2).
    pub async fn alter_topic_configs(
        &self,
        topic: &str,
        changes: &[ConfigChange],
        validate_only: bool,
    ) -> Result<()> {
        let resource = ConfigResource::topic(topic);
        let mut res = self
            .admin
            .incremental_alter_configs(
                [(
                    resource.clone(),
                    changes.iter().map(ConfigChange::to_op).collect(),
                )],
                IncrementalAlterConfigsOptions::default().validate_only(validate_only),
            )
            .await
            .map_err(Error::from_krafka)?;
        match res.remove(&resource) {
            Some(r) => r.map_err(|e| topic_error(topic, e)),
            None => Err(Error::Other(format!(
                "broker returned no result for topic {topic}"
            ))),
        }
    }

    /// Raises the partition count of `topic` to `total`. With
    /// `assignments` (one replica list per new partition, first = preferred
    /// leader) the new partitions are then moved onto those brokers.
    ///
    /// The engine cannot send assignments in CreatePartitions, so placement is
    /// a reassignment right after creation; the new partitions are empty, so
    /// the move copies no data.
    pub async fn create_partitions(
        &self,
        topic: &str,
        total: i32,
        assignments: Option<&[Vec<i32>]>,
        validate_only: bool,
    ) -> Result<()> {
        let current = self.partition_count(topic).await?;
        if let Some(a) = assignments
            && a.len() as i32 != total - current
        {
            return Err(Error::Config(format!(
                "{} assignments given, but going from {current} to {total} partitions creates {} new ones",
                a.len(),
                total - current
            )));
        }
        let mut res = self
            .admin
            .create_partitions(
                [(topic, total)],
                CreatePartitionsOptions::default().validate_only(validate_only),
            )
            .await
            .map_err(Error::from_krafka)?;
        match res.remove(topic) {
            Some(r) => r.map_err(|e| topic_error(topic, e))?,
            None => {
                return Err(Error::Other(format!(
                    "broker returned no result for topic {topic}"
                )));
            }
        }
        if validate_only {
            return Ok(());
        }
        self.wait_for_partition_count(topic, total).await;
        let Some(assignments) = assignments else {
            return Ok(());
        };
        let targets: Vec<(i32, Vec<i32>)> = assignments
            .iter()
            .enumerate()
            .map(|(i, r)| (current + i as i32, r.clone()))
            .collect();
        for (p, r) in self.reassign_partitions(topic, &targets).await? {
            r.map_err(|e| {
                Error::Other(format!(
                    "partitions were added, but placing partition {p} failed: {e}"
                ))
            })?;
        }
        Ok(())
    }

    /// Starts reassignments: each partition moves to the given replica list
    /// (first = preferred leader). Returns a result per partition.
    pub async fn reassign_partitions(
        &self,
        topic: &str,
        targets: &[(i32, Vec<i32>)],
    ) -> Result<Vec<(i32, Result<()>)>> {
        let mut res = self
            .admin
            .alter_partition_reassignments(
                targets
                    .iter()
                    .map(|(p, r)| (TopicPartition::new(topic, *p), Some(r.clone()))),
                AlterPartitionReassignmentsOptions::default(),
            )
            .await
            .map_err(Error::from_krafka)?;
        Ok(targets
            .iter()
            .map(|(p, _)| {
                let r = match res.remove(&TopicPartition::new(topic, *p)) {
                    Some(r) => r.map_err(Error::from_krafka),
                    None => Err(Error::Other(format!("no result for {topic}/{p}"))),
                };
                (*p, r)
            })
            .collect())
    }

    /// Deletes all records below the given offsets (DeleteRecords). Returns the
    /// new low watermark per partition.
    pub async fn delete_records(
        &self,
        topic: &str,
        before: &[(i32, i64)],
    ) -> Result<Vec<(i32, Result<i64>)>> {
        let mut res = self
            .admin
            .delete_records(
                before
                    .iter()
                    .map(|&(p, o)| (TopicPartition::new(topic, p), o)),
                DeleteRecordsOptions::default(),
            )
            .await
            .map_err(Error::from_krafka)?;
        Ok(before
            .iter()
            .map(|&(p, _)| {
                let r = match res.remove(&TopicPartition::new(topic, p)) {
                    Some(r) => r.map_err(Error::from_krafka),
                    None => Err(Error::Other(format!("no result for {topic}/{p}"))),
                };
                (p, r)
            })
            .collect())
    }
}

/// Maps "unknown topic" errors to [`Error::TopicNotFound`].
fn topic_error(topic: &str, e: KrafkaError) -> Error {
    match e {
        KrafkaError::Broker {
            code: ErrorCode::UnknownTopicOrPartition,
            ..
        } => Error::TopicNotFound(topic.to_string()),
        e => Error::from_krafka(e),
    }
}

/// Kafka's textual topic ID: URL-safe base64 without padding (`Uuid.toString`).
pub(crate) fn base64url(bytes: &[u8]) -> String {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            chunk.get(1).copied().unwrap_or(0),
            chunk.get(2).copied().unwrap_or(0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        let chars = chunk.len() + 1;
        for i in 0..chars {
            out.push(A[((n >> (18 - 6 * i)) & 63) as usize] as char);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    #[test]
    fn changes_visible_matches_sets_and_deletes() {
        use super::*;
        let cfg = |name: &str, value: &str, source| TopicConfig {
            name: name.into(),
            value: Some(value.into()),
            source,
            is_default: source == ConfigSource::Default,
            is_sensitive: false,
            read_only: false,
        };
        let set = |n: &str, v: &str| ConfigChange::Set {
            name: n.into(),
            value: v.into(),
        };
        let del = |n: &str| ConfigChange::Delete { name: n.into() };
        let configs = vec![
            cfg("retention.ms", "1000", ConfigSource::Topic),
            cfg("segment.bytes", "1073741824", ConfigSource::Default),
        ];
        assert!(changes_visible(&configs, &[set("retention.ms", "1000")]));
        assert!(
            !changes_visible(&configs, &[set("retention.ms", "2000")]),
            "old value"
        );
        assert!(
            !changes_visible(&configs, &[set("segment.bytes", "1073741824")]),
            "default is not an override"
        );
        assert!(
            changes_visible(&configs, &[del("segment.bytes")]),
            "no override to remove"
        );
        assert!(
            !changes_visible(&configs, &[del("retention.ms")]),
            "override still there"
        );
        assert!(!changes_visible(&configs, &[set("missing", "1")]));
        assert!(changes_visible(&configs, &[]));
        let mut sensitive = cfg("ssl.key", "", ConfigSource::Topic);
        sensitive.value = None;
        sensitive.is_sensitive = true;
        assert!(
            changes_visible(&[sensitive], &[set("ssl.key", "secret")]),
            "sensitive values are never returned"
        );
    }

    use super::*;

    #[test]
    fn topic_id_matches_kafka_format() {
        // Uuid.toString of 0x00..0x0f: AAECAwQFBgcICQoLDA0ODw
        let id: Vec<u8> = (0u8..16).collect();
        assert_eq!(base64url(&id), "AAECAwQFBgcICQoLDA0ODw");
        assert_eq!(base64url(&[0xfb, 0xff]), "-_8");
    }

    #[test]
    fn watermark_batches_keep_topics_whole_and_bounded() {
        let topics: Vec<(String, i32)> = (0..10).map(|i| (format!("t{i}"), 300)).collect();
        let batches = batch_by_partitions(&topics, 1000);
        assert_eq!(
            batches.iter().map(Vec::len).collect::<Vec<_>>(),
            [3, 3, 3, 1]
        );
        let flat: Vec<_> = batches.into_iter().flatten().collect();
        assert_eq!(flat, topics);
        // A topic over the limit is alone in its batch; nothing is dropped.
        let wide = vec![("a".into(), 1), ("w".into(), 5000), ("b".into(), 1)];
        let batches = batch_by_partitions(&wide, 1000);
        assert_eq!(batches.iter().map(Vec::len).collect::<Vec<_>>(), [1, 1, 1]);
        assert!(batch_by_partitions(&[], 1000).is_empty());
    }

    #[test]
    fn config_source_mapping() {
        assert_eq!(ConfigSource::from_wire(1, false), ConfigSource::Topic);
        assert_eq!(ConfigSource::from_wire(5, true), ConfigSource::Default);
        assert_eq!(ConfigSource::from_wire(-1, true), ConfigSource::Default);
        assert_eq!(ConfigSource::from_wire(0, false), ConfigSource::Unknown);
    }
}
