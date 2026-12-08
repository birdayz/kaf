//! Topic tools.

use std::collections::BTreeMap;

use kaf_core::partition::Partitioner;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::cluster::plural;
use super::{Ctx, Output, yes};
use crate::access::Tier;
use crate::error::ToolError;
use crate::util;

// ---------------------------------------------------------------- list_topics

#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ListTopicsArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    /// Name filter: a glob with * and ? matching the whole name (e.g. "orders-*"),
    /// or plain text matching any part of the name, case-insensitively.
    #[serde(default)]
    pub filter: Option<String>,
    /// Include internal topics such as __consumer_offsets.
    #[serde(default)]
    pub include_internal: bool,
    /// Maximum topics to return (default 200, max 1000).
    #[serde(default)]
    #[schemars(range(min = 1, max = 1000))]
    pub limit: Option<u32>,
    /// next_cursor from a previous call, to get the next page.
    #[serde(default)]
    pub cursor: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ListTopicsOutput {
    pub cluster: String,
    pub topics: Vec<TopicEntry>,
    /// Topics matching the filter, across all pages.
    pub total: usize,
    /// True when more topics follow; pass next_cursor as cursor to get them.
    pub truncated: bool,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct TopicEntry {
    pub name: String,
    pub partitions: i32,
    /// Highest replica count across partitions.
    pub replication_factor: i32,
    /// True when partitions have different replica counts.
    pub uneven_replication: bool,
    pub internal: bool,
}

impl Output for ListTopicsOutput {
    fn summary(&self) -> String {
        let shown = self.topics.len();
        let mut s = format!(
            "{} topic{} on {}",
            self.total,
            plural(self.total),
            self.cluster
        );
        if self.truncated || shown < self.total {
            s.push_str(&format!(", showing {shown}"));
        }
        if self.truncated {
            s.push_str(" (more: pass next_cursor as cursor)");
        }
        if shown > 0 {
            let names: Vec<&str> = self
                .topics
                .iter()
                .take(10)
                .map(|t| t.name.as_str())
                .collect();
            s.push_str(": ");
            s.push_str(&names.join(", "));
            if shown > names.len() {
                s.push_str(", …");
            }
        }
        s
    }
}

pub async fn list_topics(ctx: &Ctx, args: ListTopicsArgs) -> Result<ListTopicsOutput, ToolError> {
    let (c, client) = ctx.client(args.cluster.as_deref(), Tier::Read).await?;
    let mut topics = client
        .list_topics(args.include_internal)
        .await
        .map_err(|e| ToolError::from_client(e, &c.name))?;
    if let Some(f) = args.filter.as_deref().filter(|f| !f.is_empty()) {
        topics.retain(|t| util::matches_filter(f, &t.name));
    }
    // Already sorted by name (kaf-client contract); pages rely on it.
    let page = util::paginate(
        topics,
        |t| &t.name,
        args.cursor.as_deref(),
        util::limit(args.limit, 200, 1000),
    );
    Ok(ListTopicsOutput {
        cluster: c.name.clone(),
        truncated: page.next_cursor.is_some(),
        next_cursor: page.next_cursor,
        total: page.total,
        topics: page
            .items
            .into_iter()
            .map(|t| TopicEntry {
                name: t.name,
                partitions: t.partitions,
                replication_factor: t.replication_factor,
                uneven_replication: t.uneven_replication,
                internal: t.is_internal,
            })
            .collect(),
    })
}

// ------------------------------------------------------------- partition_for

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PartitionForArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    pub topic: String,
    /// The record key as UTF-8 text.
    pub key: String,
    /// Only this partitioner (default: all): java (also franz-go, Kafka Streams),
    /// librdkafka, librdkafka-murmur2, sarama or sarama-reference.
    #[serde(default)]
    pub partitioner: Option<String>,
    /// Partition count to assume instead of asking the cluster.
    #[serde(default)]
    #[schemars(range(min = 1))]
    pub partitions: Option<i32>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct PartitionForOutput {
    pub cluster: String,
    pub topic: String,
    pub partitions: i32,
    pub key: String,
    /// The cluster's configured default partitioner (java unless configured).
    pub default_partitioner: String,
    pub placements: Vec<Placement>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Placement {
    pub partitioner: String,
    pub partition: i32,
    /// This is the cluster's default partitioner.
    pub default: bool,
}

impl Output for PartitionForOutput {
    fn summary(&self) -> String {
        let main = self
            .placements
            .iter()
            .find(|p| p.default)
            .or_else(|| self.placements.first());
        let others: Vec<String> = self
            .placements
            .iter()
            .filter(|p| !p.default)
            .map(|p| format!("{} {}", p.partitioner, p.partition))
            .collect();
        let mut s = match main {
            Some(p) => format!(
                "key {:?} → partition {} of {} on {} ({}{})",
                self.key,
                p.partition,
                self.partitions,
                self.topic,
                p.partitioner,
                if p.default { ", cluster default" } else { "" }
            ),
            None => format!("{}: no partitioner", self.topic),
        };
        if main.is_some_and(|p| p.default) && !others.is_empty() {
            s.push_str(&format!("; other clients: {}", others.join(", ")));
        }
        s
    }
}

pub async fn partition_for(
    ctx: &Ctx,
    args: PartitionForArgs,
) -> Result<PartitionForOutput, ToolError> {
    let only: Option<Partitioner> = args
        .partitioner
        .as_deref()
        .map(str::parse::<Partitioner>)
        .transpose()
        .map_err(|e| ToolError::invalid(e.to_string()))?;
    let (cluster, n) = match args.partitions {
        Some(n) if n > 0 => (ctx.cluster(args.cluster.as_deref(), Tier::Read)?, n),
        Some(n) => {
            return Err(ToolError::invalid(format!(
                "partitions must be positive, got {n}"
            )));
        }
        None => {
            let (c, client) = ctx.client(args.cluster.as_deref(), Tier::Read).await?;
            let n = client
                .partition_count(&args.topic)
                .await
                .map_err(|e| ToolError::from_client(e, &c.name))?;
            (c, n)
        }
    };
    let default: Partitioner = match &cluster.profile.cluster.partitioner {
        Some(p) => p.parse().map_err(|e| {
            ToolError::invalid(format!("cluster {}: {e}", cluster.name))
                .hint("the kaf config names an unknown partitioner; ask the user to fix it")
        })?,
        None => Partitioner::Java,
    };
    let chosen: Vec<Partitioner> = match only {
        Some(p) => vec![p],
        None => Partitioner::ALL.to_vec(),
    };
    Ok(PartitionForOutput {
        cluster: cluster.name.clone(),
        topic: args.topic,
        partitions: n,
        default_partitioner: default.name().to_string(),
        placements: chosen
            .iter()
            .map(|&p| Placement {
                partitioner: p.name().to_string(),
                partition: p.partition(args.key.as_bytes(), n),
                default: p == default,
            })
            .collect(),
        key: args.key,
    })
}

// ------------------------------------------------------------ describe_topic

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DescribeTopicArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    pub topic: String,
    /// Also return configs that are at their default value.
    #[serde(default)]
    pub include_default_configs: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct DescribeTopicOutput {
    pub cluster: String,
    pub name: String,
    pub internal: bool,
    pub partitions: Vec<PartitionDetail>,
    /// Sum of (high - low watermark): approximate, compaction and transaction
    /// markers make the real count lower.
    pub approx_records: i64,
    /// Total size on disk across replicas' leaders, if the broker reports it.
    pub size_bytes: Option<u64>,
    pub configs: Vec<ConfigEntry>,
    pub groups: Vec<GroupLag>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct PartitionDetail {
    pub partition: i32,
    /// -1 when the partition has no leader.
    pub leader: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub low_watermark: i64,
    pub high_watermark: i64,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ConfigEntry {
    pub name: String,
    /// Null for sensitive configs (masked by the broker) or when unset.
    pub value: Option<String>,
    /// dynamic_topic, dynamic_broker, static_broker, default, ...
    pub source: String,
    pub sensitive: bool,
    pub read_only: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct GroupLag {
    pub group: String,
    /// Stable, Empty, PreparingRebalance, CompletingRebalance, Dead, ...
    pub state: String,
    /// Sum over partitions; uncommitted partitions count from the log start.
    pub lag: i64,
}

impl Output for DescribeTopicOutput {
    fn summary(&self) -> String {
        let under = self
            .partitions
            .iter()
            .filter(|p| p.isr.len() < p.replicas.len())
            .count();
        format!(
            "{}: {} partition{}, ≈{} records, {} consumer group{}{}",
            self.name,
            self.partitions.len(),
            plural(self.partitions.len()),
            self.approx_records,
            self.groups.len(),
            plural(self.groups.len()),
            if under > 0 {
                format!(", {under} under-replicated")
            } else {
                String::new()
            }
        )
    }
}

pub async fn describe_topic(
    ctx: &Ctx,
    args: DescribeTopicArgs,
) -> Result<DescribeTopicOutput, ToolError> {
    ctx.cluster(args.cluster.as_deref(), Tier::Read)?;
    // Adapter: client.describe_topic(&args.topic, args.include_default_configs)
    Err(ToolError::unavailable(
        "describe_topic",
        "kaf topic describe",
    ))
}

// ---------------------------------------------------------------- topic_lag

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TopicLagArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    pub topic: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct TopicLagOutput {
    pub cluster: String,
    pub topic: String,
    pub groups: Vec<GroupLag>,
}

impl Output for TopicLagOutput {
    fn summary(&self) -> String {
        let total: i64 = self.groups.iter().map(|g| g.lag).sum();
        format!(
            "{}: {} group{}, total lag {total}",
            self.topic,
            self.groups.len(),
            plural(self.groups.len())
        )
    }
}

pub async fn topic_lag(ctx: &Ctx, args: TopicLagArgs) -> Result<TopicLagOutput, ToolError> {
    ctx.cluster(args.cluster.as_deref(), Tier::Read)?;
    // Adapter: client.topic_lag(&args.topic)
    Err(ToolError::unavailable("topic_lag", "kaf topic lag"))
}

// ------------------------------------------------------------- create_topic

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CreateTopicArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    pub name: String,
    /// Number of partitions (default: the broker's num.partitions).
    #[serde(default)]
    #[schemars(range(min = 1))]
    pub partitions: Option<i32>,
    /// Replication factor (default: the broker's default.replication.factor).
    #[serde(default)]
    #[schemars(range(min = 1))]
    pub replication_factor: Option<i16>,
    /// Topic configs, e.g. {"cleanup.policy": "compact", "retention.ms": "86400000"}.
    #[serde(default)]
    pub configs: BTreeMap<String, String>,
    /// Only validate the request on the broker; create nothing.
    #[serde(default)]
    pub dry_run: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct CreateTopicOutput {
    pub cluster: String,
    pub name: String,
    pub partitions: i32,
    pub replication_factor: i16,
    pub configs: BTreeMap<String, String>,
    pub dry_run: bool,
    /// False for dry runs.
    pub created: bool,
}

impl Output for CreateTopicOutput {
    fn summary(&self) -> String {
        format!(
            "{} topic {} ({} partitions, RF {})",
            if self.created {
                "created"
            } else {
                "would create"
            },
            self.name,
            self.partitions,
            self.replication_factor
        )
    }
}

pub async fn create_topic(
    ctx: &Ctx,
    args: CreateTopicArgs,
) -> Result<CreateTopicOutput, ToolError> {
    ctx.cluster(args.cluster.as_deref(), Tier::Write)?;
    // Adapter: client.create_topic(name, partitions, rf, configs, validate_only)
    Err(ToolError::unavailable("create_topic", "kaf topic create"))
}

// ------------------------------------------------------- alter_topic_config

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct AlterTopicConfigArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    pub topic: String,
    /// Configs to set, e.g. {"retention.ms": "604800000"}.
    #[serde(default)]
    pub set: BTreeMap<String, String>,
    /// Configs to delete, so they fall back to the broker default.
    #[serde(default)]
    pub delete: Vec<String>,
    /// Return the before/after without changing anything.
    #[serde(default)]
    pub dry_run: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct AlterTopicConfigOutput {
    pub cluster: String,
    pub topic: String,
    pub changes: Vec<ConfigChange>,
    pub dry_run: bool,
    pub applied: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ConfigChange {
    pub name: String,
    /// Null when unset or sensitive.
    pub before: Option<String>,
    /// Null for deletions (back to default) or sensitive values.
    pub after: Option<String>,
}

impl Output for AlterTopicConfigOutput {
    fn summary(&self) -> String {
        format!(
            "{} {} config{} of {}",
            if self.applied {
                "changed"
            } else {
                "would change"
            },
            self.changes.len(),
            plural(self.changes.len()),
            self.topic
        )
    }
}

pub async fn alter_topic_config(
    ctx: &Ctx,
    args: AlterTopicConfigArgs,
) -> Result<AlterTopicConfigOutput, ToolError> {
    if args.set.is_empty() && args.delete.is_empty() {
        return Err(ToolError::invalid(
            "nothing to change: pass set and/or delete",
        ));
    }
    if let Some(k) = args.delete.iter().find(|k| args.set.contains_key(*k)) {
        return Err(ToolError::invalid(format!("{k} is in both set and delete")));
    }
    ctx.cluster(args.cluster.as_deref(), Tier::Write)?;
    // Adapter: client.alter_topic_config(topic, set, delete, validate_only),
    // IncrementalAlterConfigs (kaf 0.2 audit T1, T2).
    Err(ToolError::unavailable(
        "alter_topic_config",
        "kaf topic set-config",
    ))
}

// ------------------------------------------------------------- delete_topic

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeleteTopicArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    pub topic: String,
    /// Only report what would be deleted. Set to false to delete.
    #[serde(default = "yes")]
    pub dry_run: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct DeleteTopicOutput {
    pub cluster: String,
    pub topic: String,
    pub partitions: i32,
    pub approx_records: i64,
    pub dry_run: bool,
    pub deleted: bool,
}

impl Output for DeleteTopicOutput {
    fn summary(&self) -> String {
        format!(
            "{} topic {} ({} partitions, ≈{} records){}",
            if self.deleted {
                "deleted"
            } else {
                "would delete"
            },
            self.topic,
            self.partitions,
            self.approx_records,
            if self.dry_run {
                "; call again with dry_run=false to delete"
            } else {
                ""
            }
        )
    }
}

pub async fn delete_topic(
    ctx: &Ctx,
    args: DeleteTopicArgs,
) -> Result<DeleteTopicOutput, ToolError> {
    ctx.cluster(args.cluster.as_deref(), Tier::Admin)?;
    // Adapter: plan from client.describe_topic, then client.delete_topic.
    Err(ToolError::unavailable("delete_topic", "kaf topic delete"))
}

// ----------------------------------------------------------- delete_records

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeleteRecordsArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    pub topic: String,
    /// Partitions to truncate (default: all).
    #[serde(default)]
    pub partitions: Option<Vec<i32>>,
    /// Delete records before this point: an offset (e.g. "1500", applied to
    /// every selected partition), an RFC 3339 timestamp, or "latest" (everything).
    pub before: String,
    /// Only return the plan. Set to false to delete.
    #[serde(default = "yes")]
    pub dry_run: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct DeleteRecordsOutput {
    pub cluster: String,
    pub topic: String,
    pub partitions: Vec<TruncatePlan>,
    pub dry_run: bool,
    pub applied: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct TruncatePlan {
    pub partition: i32,
    pub low_watermark: i64,
    pub new_low_watermark: i64,
    pub records_deleted: i64,
}

impl Output for DeleteRecordsOutput {
    fn summary(&self) -> String {
        let n: i64 = self.partitions.iter().map(|p| p.records_deleted).sum();
        format!(
            "{} ≈{n} records from {} partition{} of {}",
            if self.applied {
                "deleted"
            } else {
                "would delete"
            },
            self.partitions.len(),
            plural(self.partitions.len()),
            self.topic
        )
    }
}

pub async fn delete_records(
    ctx: &Ctx,
    args: DeleteRecordsArgs,
) -> Result<DeleteRecordsOutput, ToolError> {
    ctx.cluster(args.cluster.as_deref(), Tier::Admin)?;
    // Adapter: client.plan_delete_records / client.delete_records.
    Err(ToolError::unavailable(
        "delete_records",
        "kaf topic truncate",
    ))
}
