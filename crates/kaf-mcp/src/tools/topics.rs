//! Topic tools.

use std::collections::BTreeMap;

use kaf_core::client::{ConfigChange, LagBasis, NewTopicSpec};
use kaf_core::partition::Partitioner;
use kaf_core::topics::{self as topic_ops, TruncateBefore};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::cluster::plural;
use super::{Ctx, Output, yes};
use crate::access::Tier;
use crate::error::{ErrorKind, ToolError};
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
    /// `null` when the client picks a random partition (empty key with librdkafka).
    pub partition: Option<i32>,
    /// This is the cluster's default partitioner.
    pub default: bool,
}

/// A partition, or "random" when the client picks one (empty librdkafka key).
fn show(partition: Option<i32>) -> String {
    partition.map_or_else(|| "random".to_string(), |p| p.to_string())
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
            .map(|p| format!("{} {}", p.partitioner, show(p.partition)))
            .collect();
        let mut s = match main {
            Some(p) => format!(
                "key {:?} → partition {} of {} on {} ({}{})",
                self.key,
                show(p.partition),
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
                partition: p.partition_of(args.key.as_bytes(), n),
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
    /// Partitions per page (default 200, max 1000); topics can have thousands.
    #[serde(default)]
    pub limit: Option<u32>,
    /// next_cursor from a previous call (a partition number): partitions after it.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// Consumer groups listed by describe_topic (the most behind first).
const MAX_GROUPS: usize = 100;

#[derive(Debug, Serialize, JsonSchema)]
pub struct DescribeTopicOutput {
    pub cluster: String,
    pub name: String,
    pub topic_id: Option<String>,
    pub internal: bool,
    pub replication_factor: i32,
    /// One page, ordered by partition; see next_cursor.
    pub partitions: Vec<PartitionInfo>,
    pub partitions_total: usize,
    /// True when more partitions follow; pass next_cursor as cursor to get them.
    pub truncated: bool,
    pub next_cursor: Option<String>,
    /// Under-replicated partitions over all pages.
    pub under_replicated_partitions: usize,
    /// Sum of (high - low watermark): approximate, compaction and transaction
    /// markers make the real count lower.
    pub approx_records: i64,
    /// Sum of the leader replicas' log sizes; null when unavailable.
    pub size_bytes: Option<i64>,
    /// Configs overridden on the topic or broker (all with include_default_configs).
    /// Sensitive values are null.
    pub configs: Vec<ConfigEntry>,
    /// Consumer groups with offsets on the topic and their lag, the most
    /// behind first, at most 100 (see groups_total); null when they could not
    /// be read (see warnings).
    pub groups: Option<Vec<GroupLag>>,
    pub groups_total: usize,
    /// Sum of lag over all groups, not just the listed ones.
    pub groups_total_lag: i64,
    /// Parts that could not be read (e.g. missing permissions), with reasons.
    pub warnings: Vec<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct PartitionInfo {
    pub partition: i32,
    /// Null while the partition has no leader.
    pub leader: Option<i32>,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub under_replicated: bool,
    pub low_watermark: Option<i64>,
    pub high_watermark: Option<i64>,
    pub size_bytes: Option<i64>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ConfigEntry {
    pub name: String,
    /// Null for sensitive configs (masked by the broker) or when unset.
    pub value: Option<String>,
    /// topic, dynamic_broker, dynamic_default_broker, static_broker, default, unknown.
    pub source: String,
    pub sensitive: bool,
    pub read_only: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct GroupLag {
    pub group: String,
    /// Stable, Empty, PreparingRebalance, CompletingRebalance, Dead, ...
    pub state: Option<String>,
    /// Members with partitions of the topic assigned.
    pub members: usize,
    /// Partitions with a committed offset.
    pub committed_partitions: usize,
    /// Sum over partitions against the last stable offset; uncommitted
    /// partitions count from the log start.
    pub lag: i64,
}

impl From<kaf_core::client::TopicGroupLag> for GroupLag {
    fn from(g: kaf_core::client::TopicGroupLag) -> Self {
        Self {
            group: g.group,
            state: g.state,
            members: g.members,
            committed_partitions: g.committed_partitions,
            lag: g.lag,
        }
    }
}

impl Output for DescribeTopicOutput {
    fn summary(&self) -> String {
        let under = self.under_replicated_partitions;
        let mut s = format!(
            "{}: {} partition{}{}, RF {}, ≈{} records",
            self.name,
            self.partitions_total,
            plural(self.partitions_total),
            if self.truncated {
                format!(
                    " (showing {}; more: pass next_cursor as cursor)",
                    self.partitions.len()
                )
            } else {
                String::new()
            },
            self.replication_factor,
            self.approx_records,
        );
        if let Some(b) = self.size_bytes {
            s.push_str(&format!(", {b} bytes"));
        }
        if under > 0 {
            s.push_str(&format!(", {under} under-replicated"));
        }
        let overrides: Vec<String> = self
            .configs
            .iter()
            .filter(|c| c.source == "topic")
            .map(|c| format!("{}={}", c.name, c.value.as_deref().unwrap_or("(hidden)")))
            .collect();
        if !overrides.is_empty() {
            s.push_str(&format!("; overrides: {}", overrides.join(", ")));
        }
        if self.groups.is_some() {
            s.push_str(&format!(
                "; {} consumer group{}, total lag {}",
                self.groups_total,
                plural(self.groups_total),
                self.groups_total_lag
            ));
        }
        s
    }
}

pub async fn describe_topic(
    ctx: &Ctx,
    args: DescribeTopicArgs,
) -> Result<DescribeTopicOutput, ToolError> {
    let (c, client) = ctx.client(args.cluster.as_deref(), Tier::Read).await?;
    let t = client
        .describe_topic(&args.topic)
        .await
        .map_err(|e| ToolError::from_client(e, &c.name))?;
    let mut warnings = Vec::new();
    let (mut groups_total, mut groups_total_lag) = (0, 0);
    let groups = match client.topic_lag(&args.topic, LagBasis::default()).await {
        Ok(l) => {
            warnings.extend(l.failures);
            let mut groups: Vec<GroupLag> = l.groups.into_iter().map(GroupLag::from).collect();
            groups_total = groups.len();
            groups_total_lag = groups.iter().map(|g| g.lag).sum();
            groups.sort_by(|a, b| b.lag.cmp(&a.lag).then_with(|| a.group.cmp(&b.group)));
            groups.truncate(MAX_GROUPS);
            Some(groups)
        }
        Err(e) => {
            warnings.push(format!("consumer groups unavailable: {e}"));
            None
        }
    };
    if let Some(w) = t.size_unavailable {
        warnings.push(format!("sizes unavailable: {w}"));
    }
    if let Some(w) = t.configs_unavailable {
        warnings.push(format!("configs unavailable: {w}"));
    }
    let partitions_total = t.partitions.len();
    let under_replicated_partitions = t
        .partitions
        .iter()
        .filter(|p| p.is_under_replicated())
        .count();
    let after: Option<i32> = args.cursor.as_deref().and_then(|c| c.parse().ok());
    let limit = util::limit(args.limit, 200, 1000);
    let mut page: Vec<_> = t
        .partitions
        .into_iter()
        .filter(|p| after.is_none_or(|a| p.partition > a))
        .collect();
    let next_cursor = (page.len() > limit).then(|| {
        page.truncate(limit);
        page.last().map_or(0, |p| p.partition).to_string()
    });
    Ok(DescribeTopicOutput {
        cluster: c.name.clone(),
        topic_id: t.topic_id,
        internal: t.is_internal,
        replication_factor: t.replication_factor,
        partitions_total,
        truncated: next_cursor.is_some(),
        next_cursor,
        under_replicated_partitions,
        groups_total,
        groups_total_lag,
        partitions: page
            .into_iter()
            .map(|p| PartitionInfo {
                under_replicated: p.is_under_replicated(),
                partition: p.partition,
                leader: p.leader,
                replicas: p.replicas,
                isr: p.isr,
                low_watermark: p.low_watermark,
                high_watermark: p.high_watermark,
                size_bytes: p.size_bytes,
            })
            .collect(),
        approx_records: t.approximate_records,
        size_bytes: t.size_bytes,
        configs: t
            .configs
            .into_iter()
            .filter(|c| args.include_default_configs || !c.is_default)
            .map(|c| ConfigEntry {
                source: c.source.as_str().to_string(),
                name: c.name,
                value: c.value,
                sensitive: c.is_sensitive,
                read_only: c.read_only,
            })
            .collect(),
        groups,
        warnings,
        name: t.name,
    })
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
    /// Brokers or groups that could not be queried; their groups are missing.
    pub warnings: Vec<String>,
}

impl Output for TopicLagOutput {
    fn summary(&self) -> String {
        let list: Vec<String> = self
            .groups
            .iter()
            .map(|g| {
                format!(
                    "{} ({}, lag {})",
                    g.group,
                    g.state.as_deref().unwrap_or("unknown"),
                    g.lag
                )
            })
            .collect();
        format!(
            "{}: {} group{}{}{}",
            self.topic,
            self.groups.len(),
            plural(self.groups.len()),
            if list.is_empty() {
                String::new()
            } else {
                format!(": {}", list.join(", "))
            },
            if self.warnings.is_empty() {
                String::new()
            } else {
                format!(" ({} warnings)", self.warnings.len())
            }
        )
    }
}

pub async fn topic_lag(ctx: &Ctx, args: TopicLagArgs) -> Result<TopicLagOutput, ToolError> {
    let (c, client) = ctx.client(args.cluster.as_deref(), Tier::Read).await?;
    let l = client
        .topic_lag(&args.topic, LagBasis::default())
        .await
        .map_err(|e| ToolError::from_client(e, &c.name))?;
    Ok(TopicLagOutput {
        cluster: c.name.clone(),
        topic: l.topic,
        groups: l.groups.into_iter().map(GroupLag::from).collect(),
        warnings: l.failures,
    })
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
    /// Null when left to the broker default and not yet known (dry runs).
    pub partitions: Option<i32>,
    pub replication_factor: Option<i32>,
    pub configs: BTreeMap<String, String>,
    pub dry_run: bool,
    /// False for dry runs.
    pub created: bool,
}

impl Output for CreateTopicOutput {
    fn summary(&self) -> String {
        let n = |v: Option<i32>| v.map_or_else(|| "broker default".to_string(), |v| v.to_string());
        format!(
            "{} topic {} ({} partitions, RF {})",
            if self.created {
                "created"
            } else {
                "validated (dry run): would create"
            },
            self.name,
            n(self.partitions),
            n(self.replication_factor)
        )
    }
}

pub async fn create_topic(
    ctx: &Ctx,
    args: CreateTopicArgs,
) -> Result<CreateTopicOutput, ToolError> {
    if args.partitions.is_some_and(|p| p < 1) {
        return Err(ToolError::invalid("partitions must be at least 1"));
    }
    if args.replication_factor.is_some_and(|r| r < 1) {
        return Err(ToolError::invalid("replication_factor must be at least 1"));
    }
    for (k, v) in &args.configs {
        kaf_core::topics::parse_config_pair(&format!("{k}={v}"))
            .map_err(|e| ToolError::from_topic_op(e, ""))?;
    }
    let (c, client) = ctx.client(args.cluster.as_deref(), Tier::Write).await?;
    let spec = NewTopicSpec {
        name: args.name.clone(),
        partitions: args.partitions.unwrap_or(-1),
        replication_factor: args.replication_factor.unwrap_or(-1),
        configs: args.configs.clone().into_iter().collect(),
    };
    // Waits until metadata lists the topic, so a following produce works.
    client
        .create_topic_and_wait(&spec, args.dry_run)
        .await
        .map_err(|e| ToolError::from_client(e, &c.name))?;
    let (mut partitions, mut rf) = (args.partitions, args.replication_factor.map(i32::from));
    if !args.dry_run
        && let Ok(parts) = client.describe_partitions(&args.name).await
    {
        // Report what the broker actually chose for defaults (best effort:
        // metadata may lag right after creation).
        partitions = Some(parts.len() as i32);
        rf = parts.iter().map(|p| p.replicas.len() as i32).max();
    }
    Ok(CreateTopicOutput {
        cluster: c.name.clone(),
        name: args.name,
        partitions,
        replication_factor: rf,
        configs: args.configs,
        dry_run: args.dry_run,
        created: !args.dry_run,
    })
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
    /// Validate on the broker and return the before/after without changing anything.
    #[serde(default)]
    pub dry_run: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct AlterTopicConfigOutput {
    pub cluster: String,
    pub topic: String,
    pub changes: Vec<ConfigDiff>,
    pub dry_run: bool,
    pub applied: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ConfigDiff {
    pub name: String,
    /// "set" or "delete".
    pub op: String,
    /// Effective value before; null when unset or sensitive.
    pub before: Option<String>,
    /// Effective value after (for deletions: the default, once applied); null
    /// when sensitive or not known for dry runs.
    pub after: Option<String>,
}

impl Output for AlterTopicConfigOutput {
    fn summary(&self) -> String {
        let show = |v: &Option<String>| v.clone().unwrap_or_else(|| "∅".into());
        let list: Vec<String> = self
            .changes
            .iter()
            .map(|c| format!("{}: {} → {}", c.name, show(&c.before), show(&c.after)))
            .collect();
        format!(
            "{} {}: {}",
            if self.applied {
                "changed"
            } else {
                "would change (dry run)"
            },
            self.topic,
            list.join("; ")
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
    let invalid = |e| ToolError::from_topic_op(e, "");
    let mut changes = Vec::new();
    for (k, v) in &args.set {
        let (name, value) = topic_ops::parse_config_pair(&format!("{k}={v}")).map_err(invalid)?;
        changes.push(ConfigChange::Set { name, value });
    }
    if !args.delete.is_empty() {
        changes.extend(topic_ops::delete_changes(
            topic_ops::parse_config_names(&args.delete).map_err(invalid)?,
        ));
    }
    let (c, client) = ctx.client(args.cluster.as_deref(), Tier::Write).await?;
    let err = |e| ToolError::from_client(e, &c.name);
    let value_of = |configs: &[kaf_core::client::TopicConfig], name: &str| {
        configs
            .iter()
            .find(|t| t.name == name)
            .and_then(|t| t.value.clone())
    };
    // Reads before, alters, and waits until the change is visible.
    let altered = client
        .alter_topic_configs_and_wait(&args.topic, &changes, args.dry_run)
        .await
        .map_err(err)?;
    let before = altered.before.unwrap_or_default();
    let after = altered.after;
    let diffs = changes
        .iter()
        .map(|ch| {
            let name = ch.name().to_string();
            let sensitive = before.iter().any(|t| t.name == name && t.is_sensitive);
            let after = match (&after, ch) {
                _ if sensitive => None,
                (Some(a), _) => value_of(a, &name),
                (None, ConfigChange::Set { value, .. }) => Some(value.clone()),
                (None, ConfigChange::Delete { .. }) => None,
            };
            ConfigDiff {
                op: match ch {
                    ConfigChange::Set { .. } => "set",
                    ConfigChange::Delete { .. } => "delete",
                }
                .to_string(),
                before: value_of(&before, &name),
                after,
                name,
            }
        })
        .collect();
    Ok(AlterTopicConfigOutput {
        cluster: c.name.clone(),
        topic: args.topic,
        changes: diffs,
        dry_run: args.dry_run,
        applied: !args.dry_run,
    })
}

// ------------------------------------------------------------- delete_topic

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeleteTopicArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    /// Exact topic name (no globs).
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
    if kaf_core::topics::is_glob(&args.topic) {
        return Err(
            ToolError::invalid("delete_topic takes one exact topic name, not a glob")
                .hint("call list_topics with the pattern as filter and delete topics one by one"),
        );
    }
    let (c, client) = ctx.client(args.cluster.as_deref(), Tier::Admin).await?;
    let err = |e| ToolError::from_client(e, &c.name);
    let topics = client.list_topics(true).await.map_err(err)?;
    let Some(t) = topics.iter().find(|t| t.name == args.topic) else {
        return Err(err(kaf_core::client::Error::TopicNotFound(args.topic)));
    };
    if t.is_internal {
        return Err(ToolError::new(
            ErrorKind::Forbidden,
            format!("{} is an internal topic; kaf mcp never deletes it", t.name),
        ));
    }
    let ids: Vec<i32> = (0..t.partitions).collect();
    let approx_records = client
        .watermarks(&t.name, &ids)
        .await
        .map(|m| {
            m.values()
                .filter_map(|w| w.as_ref().ok())
                .map(|w| w.high - w.low)
                .sum()
        })
        .unwrap_or(0);
    if !args.dry_run {
        for (_, r) in client
            .delete_topics(std::slice::from_ref(&t.name))
            .await
            .map_err(err)?
        {
            r.map_err(err)?;
        }
    }
    Ok(DeleteTopicOutput {
        cluster: c.name.clone(),
        topic: t.name.clone(),
        partitions: t.partitions,
        approx_records,
        dry_run: args.dry_run,
        deleted: !args.dry_run,
    })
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
    /// Delete records before this point: an offset ("1500", applied to every
    /// selected partition), an RFC 3339 timestamp, a time ago ("-7d"), or
    /// "end" (everything).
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
    pub high_watermark: i64,
    /// Log start offset after deletion.
    pub new_low_watermark: i64,
    pub records_deleted: i64,
    /// Set when applying failed for this partition.
    pub error: Option<String>,
}

impl Output for DeleteRecordsOutput {
    fn summary(&self) -> String {
        let n: i64 = self.partitions.iter().map(|p| p.records_deleted).sum();
        let failed = self.partitions.iter().filter(|p| p.error.is_some()).count();
        format!(
            "{} ≈{n} records from {} partition{} of {}{}",
            if self.applied {
                "deleted"
            } else {
                "would delete"
            },
            self.partitions.len(),
            plural(self.partitions.len()),
            self.topic,
            if failed > 0 {
                format!("; {failed} partitions failed")
            } else if self.dry_run {
                "; call again with dry_run=false to delete".to_string()
            } else {
                String::new()
            }
        )
    }
}

/// An explicit empty partition list must not mean "all partitions" (kaf-core
/// treats an empty slice that way): omit the argument for all of them.
fn check_partitions(partitions: Option<&[i32]>) -> Result<(), ToolError> {
    if partitions.is_some_and(<[i32]>::is_empty) {
        return Err(
            ToolError::invalid("partitions must name at least one partition")
                .hint("omit partitions to truncate every partition of the topic"),
        );
    }
    Ok(())
}

pub async fn delete_records(
    ctx: &Ctx,
    args: DeleteRecordsArgs,
) -> Result<DeleteRecordsOutput, ToolError> {
    check_partitions(args.partitions.as_deref())?;
    let before = TruncateBefore::parse(&args.before, topic_ops::now_ms())
        .map_err(|e| ToolError::from_topic_op(e, ""))?;
    let (c, client) = ctx.client(args.cluster.as_deref(), Tier::Admin).await?;
    let err = |e| ToolError::from_topic_op(e, &c.name);
    let plan = topic_ops::plan_truncate(
        &client,
        &args.topic,
        args.partitions.as_deref().unwrap_or(&[]),
        before,
    )
    .await
    .map_err(err)?;
    let outcomes = if args.dry_run {
        Vec::new()
    } else {
        topic_ops::apply_truncate(&client, &plan)
            .await
            .map_err(err)?
    };
    Ok(DeleteRecordsOutput {
        cluster: c.name.clone(),
        partitions: plan
            .partitions
            .iter()
            .map(|p| TruncatePlan {
                partition: p.partition,
                low_watermark: p.low_watermark,
                high_watermark: p.high_watermark,
                new_low_watermark: p.delete_before,
                records_deleted: p.records_deleted,
                error: outcomes
                    .iter()
                    .find(|o| o.partition == p.partition)
                    .and_then(|o| o.error.clone()),
            })
            .collect(),
        topic: plan.topic,
        dry_run: args.dry_run,
        applied: !args.dry_run,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_partition_list_is_not_all_partitions() {
        assert!(check_partitions(None).is_ok());
        assert!(check_partitions(Some(&[0, 2])).is_ok());
        let e = check_partitions(Some(&[])).unwrap_err();
        assert_eq!(e.kind, ErrorKind::InvalidArgument);
        assert!(e.hint.is_some());
    }
}
