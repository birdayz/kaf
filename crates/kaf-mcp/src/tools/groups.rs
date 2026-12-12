//! Consumer group tools.

use std::collections::BTreeSet;

use kaf_core::client::{Client, GroupDescription, LagBasis, OffsetTarget};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::cluster::plural;
use super::{Ctx, Output, yes};
use crate::access::Tier;
use crate::error::{ErrorKind, ToolError};
use crate::util;

// --------------------------------------------------------------- list_groups

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ListGroupsArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    /// Name filter: a glob with * and ? matching the whole name, or plain text
    /// matching any part of the name, case-insensitively.
    #[serde(default)]
    pub filter: Option<String>,
    /// Also compute each group's total lag (slower on large clusters).
    #[serde(default)]
    pub with_lag: bool,
    /// Maximum groups to return (default 200, max 1000).
    #[serde(default)]
    #[schemars(range(min = 1, max = 1000))]
    pub limit: Option<u32>,
    /// next_cursor from a previous call, to get the next page.
    #[serde(default)]
    pub cursor: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ListGroupsOutput {
    pub cluster: String,
    pub groups: Vec<GroupEntry>,
    pub total: usize,
    pub truncated: bool,
    pub next_cursor: Option<String>,
    /// Brokers or groups that could not be queried; their data is missing.
    pub warnings: Vec<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct GroupEntry {
    pub name: String,
    /// Stable, Empty, PreparingRebalance, CompletingRebalance, Dead, ...
    pub state: Option<String>,
    /// classic, consumer (KIP-848), share, streams, ...
    pub group_type: String,
    /// Classic protocol type: consumer, connect, ...; null when unknown (as in
    /// describe_group).
    pub protocol_type: Option<String>,
    /// Null when the group could not be described.
    pub members: Option<usize>,
    /// Total lag (last stable offset based), when with_lag is set.
    pub lag: Option<i64>,
}

impl Output for ListGroupsOutput {
    fn summary(&self) -> String {
        let mut s = format!(
            "{} consumer group{} on {}",
            self.total,
            plural(self.total),
            self.cluster
        );
        if self.truncated {
            s.push_str(&format!(
                ", showing {} (more: pass next_cursor as cursor)",
                self.groups.len()
            ));
        }
        let names: Vec<String> = self
            .groups
            .iter()
            .take(10)
            .map(|g| match (&g.state, g.lag) {
                (Some(st), Some(l)) => format!("{} ({st}, lag {l})", g.name),
                (Some(st), None) => format!("{} ({st})", g.name),
                (None, _) => g.name.clone(),
            })
            .collect();
        if !names.is_empty() {
            s.push_str(": ");
            s.push_str(&names.join(", "));
            if self.groups.len() > names.len() {
                s.push_str(", …");
            }
        }
        if !self.warnings.is_empty() {
            s.push_str(&format!(" ({} warnings)", self.warnings.len()));
        }
        s
    }
}

pub async fn list_groups(ctx: &Ctx, args: ListGroupsArgs) -> Result<ListGroupsOutput, ToolError> {
    let (c, client) = ctx.client(args.cluster.as_deref(), Tier::Read).await?;
    let err = |e| ToolError::from_client(e, &c.name);
    let listings = client.list_groups().await.map_err(err)?;
    let mut warnings: Vec<String> = listings
        .failures
        .iter()
        .map(|f| format!("broker {}: {}", f.broker, f.error))
        .collect();
    let mut groups = listings.groups;
    if let Some(f) = args.filter.as_deref().filter(|f| !f.is_empty()) {
        groups.retain(|g| util::matches_filter(f, &g.name));
    }
    groups.sort_by(|a, b| a.name.cmp(&b.name));
    let page = util::paginate(
        groups,
        |g| &g.name,
        args.cursor.as_deref(),
        util::limit(args.limit, 200, 1000),
    );
    // Describe only the page: member counts (and lag) stay bounded.
    let names: Vec<String> = page.items.iter().map(|g| g.name.clone()).collect();
    let described = client.describe_groups(&names).await.map_err(err)?;
    let ok: Vec<GroupDescription> = described
        .iter()
        .filter_map(|d| d.as_ref().ok().cloned())
        .collect();
    let mut lags = Vec::new();
    if args.with_lag {
        let all = client
            .groups_lag(&ok, LagBasis::default())
            .await
            .map_err(err)?;
        for (d, l) in ok.iter().zip(all) {
            match l {
                Ok(l) => lags.push(l),
                Err(e) => warnings.push(format!("lag of {}: {e}", d.name)),
            }
        }
    }
    let lag_of = |name: &str| lags.iter().find(|l| l.group == name).map(|l| l.total_lag);
    for (name, d) in names.iter().zip(&described) {
        if let Err(e) = d {
            warnings.push(format!("group {name}: {e}"));
        }
    }
    let groups = page
        .items
        .into_iter()
        .zip(described)
        .map(|(g, d)| {
            let d = d.ok();
            GroupEntry {
                lag: lag_of(&g.name),
                state: g.state.or_else(|| d.as_ref().map(|d| d.state.clone())),
                members: d.as_ref().map(|d| d.members.len()),
                name: g.name,
                group_type: g.group_type,
                protocol_type: protocol_type(g.protocol_type),
            }
        })
        .collect();
    Ok(ListGroupsOutput {
        cluster: c.name.clone(),
        groups,
        total: page.total,
        truncated: page.next_cursor.is_some(),
        next_cursor: page.next_cursor,
        warnings,
    })
}

// ------------------------------------------------------------ describe_group

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DescribeGroupArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    pub group: String,
    /// Only offsets of these topics (default: all topics the group has offsets for).
    #[serde(default)]
    pub topics: Option<Vec<String>>,
    /// Partition offsets per page (default 200, max 1000). Groups can span
    /// thousands of partitions; page with next_cursor.
    #[serde(default)]
    pub limit: Option<u32>,
    /// next_cursor from a previous call, to get the next page of offsets.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// ListGroups reports "" for groups without a protocol type; describe_group
/// reports null. Both tools say null.
fn protocol_type(raw: String) -> Option<String> {
    Some(raw).filter(|p| !p.is_empty())
}

/// Members listed per call; `members_total` has the real number.
const MAX_MEMBERS: usize = 100;

#[derive(Debug, Serialize, JsonSchema)]
pub struct DescribeGroupOutput {
    pub cluster: String,
    pub group: String,
    pub state: String,
    /// classic or consumer (KIP-848).
    pub group_type: String,
    /// Classic groups: consumer, connect, ...
    pub protocol_type: Option<String>,
    /// Partition assignment strategy, e.g. range, cooperative-sticky, uniform.
    pub assignor: Option<String>,
    /// At most 100; see members_total.
    pub members: Vec<Member>,
    pub members_total: usize,
    /// Per partition, ordered by topic and partition: one page, see next_cursor.
    pub offsets: Vec<PartitionOffset>,
    /// Partitions the group has offsets for or is assigned.
    pub offsets_total: usize,
    /// True when more offsets follow; pass next_cursor as cursor to get them.
    pub truncated: bool,
    pub next_cursor: Option<String>,
    /// Partitions with lag, over all pages.
    pub lagging_partitions: usize,
    /// Sum of partition lags over all pages, against the last stable offset.
    pub total_lag: i64,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Member {
    pub member_id: String,
    pub instance_id: Option<String>,
    pub client_id: String,
    pub host: String,
    /// Null when the group's protocol can't be decoded (e.g. Kafka Connect).
    pub assignments: Option<Vec<Assignment>>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Assignment {
    pub topic: String,
    pub partitions: Vec<i32>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct PartitionOffset {
    pub topic: String,
    pub partition: i32,
    /// Null when the group has no committed offset for this partition.
    pub committed: Option<i64>,
    pub log_start: Option<i64>,
    pub high_watermark: Option<i64>,
    /// Last stable offset (below the high watermark while a transaction is open).
    pub last_stable: Option<i64>,
    /// End offset minus committed; without a commit, end minus log start.
    pub lag: Option<i64>,
    /// Member currently assigned this partition, if any.
    pub member_id: Option<String>,
    pub error: Option<String>,
}

impl Output for DescribeGroupOutput {
    fn summary(&self) -> String {
        let worst = self
            .offsets
            .iter()
            .filter(|o| o.lag.is_some_and(|l| l > 0))
            .max_by_key(|o| o.lag);
        format!(
            "group {} is {} with {} member{}, total lag {} over {} partition{}{}{}",
            self.group,
            self.state,
            self.members_total,
            plural(self.members_total),
            self.total_lag,
            self.offsets_total,
            plural(self.offsets_total),
            if self.truncated {
                format!(
                    ", showing {} (more: pass next_cursor as cursor)",
                    self.offsets.len()
                )
            } else {
                String::new()
            },
            worst
                .map(|o| format!(
                    "; most behind: {}/{} ({})",
                    o.topic,
                    o.partition,
                    o.lag.unwrap_or(0)
                ))
                .unwrap_or_default()
        )
    }
}

pub async fn describe_group(
    ctx: &Ctx,
    args: DescribeGroupArgs,
) -> Result<DescribeGroupOutput, ToolError> {
    let (c, client) = ctx.client(args.cluster.as_deref(), Tier::Read).await?;
    let err = |e| ToolError::from_client(e, &c.name);
    let d = client.describe_group(&args.group).await.map_err(err)?;
    let lag = client
        .group_lag(
            &d,
            args.topics.as_deref().unwrap_or(&[]),
            LagBasis::default(),
        )
        .await
        .map_err(err)?;
    let (offsets, next_cursor) = page_offsets(
        lag.partitions,
        args.cursor.as_deref(),
        util::limit(args.limit, 200, 1000),
    );
    let members_total = d.members.len();
    Ok(DescribeGroupOutput {
        cluster: c.name.clone(),
        group: d.name,
        state: d.state,
        group_type: d.group_type,
        protocol_type: d.protocol_type,
        assignor: d.assignor,
        members_total,
        members: d
            .members
            .into_iter()
            .take(MAX_MEMBERS)
            .map(|m| Member {
                member_id: m.member_id,
                instance_id: m.instance_id,
                client_id: m.client_id,
                host: m.client_host,
                assignments: m.assignment.map(|a| {
                    a.into_iter()
                        .map(|t| Assignment {
                            topic: t.topic,
                            partitions: t.partitions,
                        })
                        .collect()
                }),
            })
            .collect(),
        total_lag: lag.total_lag,
        offsets_total: offsets.total,
        lagging_partitions: offsets.lagging,
        truncated: next_cursor.is_some(),
        next_cursor,
        offsets: offsets
            .items
            .into_iter()
            .map(|p| PartitionOffset {
                topic: p.topic,
                partition: p.partition,
                committed: p.committed,
                log_start: p.log_start,
                high_watermark: p.high_watermark,
                last_stable: p.last_stable,
                lag: p.lag,
                member_id: p.member_id,
                error: p.error,
            })
            .collect(),
    })
}

/// One page of partition offsets plus totals over all pages.
struct OffsetPage {
    items: Vec<kaf_core::client::PartitionLag>,
    total: usize,
    lagging: usize,
}

/// Cursor of a partition offset: `topic:partition` (topic names have no colon).
fn offset_cursor(topic: &str, partition: i32) -> String {
    format!("{topic}:{partition}")
}

fn parse_offset_cursor(cursor: &str) -> Option<(&str, i32)> {
    let (t, p) = cursor.rsplit_once(':')?;
    Some((t, p.parse().ok()?))
}

/// Pages `partitions` (sorted by topic, partition) after `cursor`.
fn page_offsets(
    partitions: Vec<kaf_core::client::PartitionLag>,
    cursor: Option<&str>,
    limit: usize,
) -> (OffsetPage, Option<String>) {
    let total = partitions.len();
    let lagging = partitions
        .iter()
        .filter(|p| p.lag.is_some_and(|l| l > 0))
        .count();
    let after = cursor.and_then(parse_offset_cursor);
    let mut items: Vec<_> = partitions
        .into_iter()
        .filter(|p| after.is_none_or(|(t, n)| (p.topic.as_str(), p.partition) > (t, n)))
        .collect();
    let next_cursor = if items.len() > limit {
        items.truncate(limit);
        items.last().map(|p| offset_cursor(&p.topic, p.partition))
    } else {
        None
    };
    (
        OffsetPage {
            items,
            total,
            lagging,
        },
        next_cursor,
    )
}

// ------------------------------------------------------- reset_group_offsets

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ResetGroupOffsetsArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    pub group: String,
    /// Topics whose offsets to move.
    #[schemars(length(min = 1))]
    pub topics: Vec<String>,
    /// Only these partitions (default: all partitions of the topics).
    #[serde(default)]
    pub partitions: Option<Vec<i32>>,
    /// Target: "earliest", "latest", an offset ("1500"), a relative shift
    /// ("+100" / "-100"), an RFC 3339 timestamp ("2026-01-31T12:00:00Z") or a
    /// time ago ("-1h", "-30m", "-7d"); times resolve to the first offset at or
    /// after them, the end offset if none.
    pub to: String,
    /// Only return the plan. Set to false to apply it.
    #[serde(default = "yes")]
    pub dry_run: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ResetGroupOffsetsOutput {
    pub cluster: String,
    pub group: String,
    /// Null when the group does not exist yet (applying creates it).
    pub state: Option<String>,
    pub dry_run: bool,
    pub applied: bool,
    pub partitions: Vec<OffsetMove>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct OffsetMove {
    pub topic: String,
    pub partition: i32,
    /// Null when nothing was committed.
    pub current: Option<i64>,
    pub new: i64,
    pub log_start: i64,
    pub end: i64,
    /// The target was outside the log and was moved to the nearest end.
    pub clamped: bool,
    /// Set when applying failed for this partition.
    pub error: Option<String>,
}

impl Output for ResetGroupOffsetsOutput {
    fn summary(&self) -> String {
        let moved = self
            .partitions
            .iter()
            .filter(|p| p.current != Some(p.new))
            .count();
        let failed = self.partitions.iter().filter(|p| p.error.is_some()).count();
        format!(
            "{} {moved} of {} partition offset{} of group {}{}",
            if self.applied { "moved" } else { "would move" },
            self.partitions.len(),
            plural(self.partitions.len()),
            self.group,
            if failed > 0 {
                format!("; {failed} failed")
            } else if self.dry_run {
                "; call again with dry_run=false to apply".to_string()
            } else {
                String::new()
            }
        )
    }
}

/// `(topic, partition)` pairs: the given partitions of each topic, or all.
async fn partitions_of(
    client: &Client,
    topics: &[String],
    only: Option<&[i32]>,
) -> Result<Vec<(String, i32)>, kaf_core::client::Error> {
    let mut out = Vec::new();
    for t in topics {
        match only {
            Some(ps) => out.extend(ps.iter().map(|&p| (t.clone(), p))),
            None => {
                let n = client.partition_count(t).await?;
                out.extend((0..n).map(|p| (t.clone(), p)));
            }
        }
    }
    Ok(out)
}

pub async fn reset_group_offsets(
    ctx: &Ctx,
    args: ResetGroupOffsetsArgs,
) -> Result<ResetGroupOffsetsOutput, ToolError> {
    if args.topics.is_empty() {
        return Err(ToolError::invalid("topics must name at least one topic"));
    }
    let target = parse_target(&args.to)?;
    let (c, client) = ctx.client(args.cluster.as_deref(), Tier::Write).await?;
    let err = |e| ToolError::from_client(e, &c.name);
    let tps = partitions_of(&client, &args.topics, args.partitions.as_deref())
        .await
        .map_err(err)?;
    let targets: Vec<(String, i32, OffsetTarget)> =
        tps.into_iter().map(|(t, p)| (t, p, target)).collect();
    let plan = client
        .plan_offset_commit(&args.group, &targets)
        .await
        .map_err(err)?;
    let outcomes = if args.dry_run {
        Vec::new()
    } else {
        client.apply_offset_commit(&plan).await.map_err(err)?
    };
    Ok(ResetGroupOffsetsOutput {
        cluster: c.name.clone(),
        group: plan.group,
        state: plan.state,
        dry_run: args.dry_run,
        applied: !args.dry_run,
        partitions: plan
            .offsets
            .into_iter()
            .map(|o| OffsetMove {
                error: outcomes
                    .iter()
                    .find(|x| x.topic == o.topic && x.partition == o.partition)
                    .and_then(|x| x.error.clone()),
                topic: o.topic,
                partition: o.partition,
                current: o.current,
                new: o.new,
                log_start: o.log_start,
                end: o.end,
                clamped: o.clamped,
            })
            .collect(),
    })
}

/// Parses `to` with kaf-client's offset target grammar (same as `kaf group commit`).
pub(crate) fn parse_target(s: &str) -> Result<OffsetTarget, ToolError> {
    s.parse::<OffsetTarget>().map_err(|e| {
        ToolError::invalid(e.to_string()).hint(
            "use earliest, latest, an offset like 1500, a shift like +100 or -100, \
             an RFC 3339 timestamp like 2026-01-31T12:00:00Z or a time ago like -1h",
        )
    })
}

// -------------------------------------------------------------- delete_group

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeleteGroupArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    pub group: String,
    /// Only report what would be deleted. Set to false to delete.
    #[serde(default = "yes")]
    pub dry_run: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct DeleteGroupOutput {
    pub cluster: String,
    pub group: String,
    pub state: String,
    pub members: usize,
    /// Topics the group has committed offsets for.
    pub topics: Vec<String>,
    pub dry_run: bool,
    pub deleted: bool,
}

impl Output for DeleteGroupOutput {
    fn summary(&self) -> String {
        format!(
            "{} group {} ({}, offsets on {} topic{}){}",
            if self.deleted {
                "deleted"
            } else {
                "would delete"
            },
            self.group,
            self.state,
            self.topics.len(),
            plural(self.topics.len()),
            if self.dry_run {
                "; call again with dry_run=false to delete"
            } else {
                ""
            }
        )
    }
}

fn require_empty(d: &GroupDescription) -> Result<(), ToolError> {
    if d.is_empty() {
        return Ok(());
    }
    Err(ToolError::new(
        ErrorKind::Kafka,
        format!(
            "group {} has {} active member{} (state {})",
            d.name,
            d.members.len(),
            plural(d.members.len()),
            d.state
        ),
    )
    .hint("its consumers must be stopped first; ask the user"))
}

pub async fn delete_group(
    ctx: &Ctx,
    args: DeleteGroupArgs,
) -> Result<DeleteGroupOutput, ToolError> {
    let (c, client) = ctx.client(args.cluster.as_deref(), Tier::Admin).await?;
    let err = |e| ToolError::from_client(e, &c.name);
    let d = client.describe_group(&args.group).await.map_err(err)?;
    require_empty(&d)?;
    let topics: BTreeSet<String> = client
        .committed_offsets(&args.group, None)
        .await
        .map_err(err)?
        .into_iter()
        .map(|o| o.topic)
        .collect();
    if !args.dry_run {
        client.delete_group(&args.group).await.map_err(err)?;
    }
    Ok(DeleteGroupOutput {
        cluster: c.name.clone(),
        group: d.name,
        state: d.state,
        members: d.members.len(),
        topics: topics.into_iter().collect(),
        dry_run: args.dry_run,
        deleted: !args.dry_run,
    })
}

// ------------------------------------------------------ delete_group_offsets

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeleteGroupOffsetsArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    pub group: String,
    pub topic: String,
    /// Only these partitions (default: all partitions of the topic).
    #[serde(default)]
    pub partitions: Option<Vec<i32>>,
    /// Only report what would be deleted. Set to false to delete.
    #[serde(default = "yes")]
    pub dry_run: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct DeleteGroupOffsetsOutput {
    pub cluster: String,
    pub group: String,
    pub topic: String,
    /// Partitions with a committed offset (the ones affected).
    pub partitions: Vec<DeletedOffset>,
    pub dry_run: bool,
    pub deleted: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct DeletedOffset {
    pub partition: i32,
    pub committed: i64,
    /// Set when deleting failed for this partition.
    pub error: Option<String>,
}

impl Output for DeleteGroupOffsetsOutput {
    fn summary(&self) -> String {
        format!(
            "{} offsets of group {} on {} partition{} of {}",
            if self.deleted {
                "deleted"
            } else {
                "would delete"
            },
            self.group,
            self.partitions.len(),
            plural(self.partitions.len()),
            self.topic
        )
    }
}

pub async fn delete_group_offsets(
    ctx: &Ctx,
    args: DeleteGroupOffsetsArgs,
) -> Result<DeleteGroupOffsetsOutput, ToolError> {
    let (c, client) = ctx.client(args.cluster.as_deref(), Tier::Admin).await?;
    let err = |e| ToolError::from_client(e, &c.name);
    let tps = partitions_of(
        &client,
        std::slice::from_ref(&args.topic),
        args.partitions.as_deref(),
    )
    .await
    .map_err(err)?;
    client
        .validate_partitions(tps.iter().map(|(t, p)| (t.as_str(), *p)))
        .await
        .map_err(err)?;
    let committed: Vec<(i32, i64)> = client
        .committed_offsets(&args.group, Some(&tps))
        .await
        .map_err(err)?
        .into_iter()
        .filter_map(|o| Some((o.partition, o.offset?)))
        .collect();
    let outcomes = if args.dry_run || committed.is_empty() {
        Vec::new()
    } else {
        let targets: Vec<(String, i32)> = committed
            .iter()
            .map(|(p, _)| (args.topic.clone(), *p))
            .collect();
        client
            .delete_committed_offsets(&args.group, &targets)
            .await
            .map_err(err)?
    };
    Ok(DeleteGroupOffsetsOutput {
        cluster: c.name.clone(),
        partitions: committed
            .into_iter()
            .map(|(partition, offset)| DeletedOffset {
                partition,
                committed: offset,
                error: outcomes
                    .iter()
                    .find(|o| o.partition == partition)
                    .and_then(|o| o.error.clone()),
            })
            .collect(),
        group: args.group,
        topic: args.topic,
        dry_run: args.dry_run,
        deleted: !args.dry_run,
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn empty_protocol_type_is_null_like_describe_group() {
        assert_eq!(super::protocol_type(String::new()), None);
        assert_eq!(
            super::protocol_type("consumer".into()),
            Some("consumer".into())
        );
    }

    use super::*;

    fn lag(topic: &str, partition: i32, lag: i64) -> kaf_core::client::PartitionLag {
        kaf_core::client::PartitionLag {
            topic: topic.into(),
            partition,
            committed: Some(0),
            metadata: None,
            log_start: Some(0),
            high_watermark: Some(lag),
            last_stable: Some(lag),
            lag: Some(lag),
            member_id: None,
            error: None,
        }
    }

    #[test]
    fn offsets_page_through_thousands_of_partitions() {
        let all: Vec<_> = (0..13_000)
            .map(|i| lag(&format!("t{:02}", i / 1000), i % 1000, i64::from(i % 2)))
            .collect();
        let (mut seen, mut cursor, mut pages) = (0, None::<String>, 0);
        loop {
            let (page, next) = page_offsets(all.clone(), cursor.as_deref(), 1000);
            assert_eq!(page.total, 13_000);
            assert_eq!(page.lagging, 6500, "totals cover every page");
            seen += page.items.len();
            pages += 1;
            match next {
                Some(c) => cursor = Some(c),
                None => break,
            }
        }
        assert_eq!((seen, pages), (13_000, 13));
        assert_eq!(parse_offset_cursor("a.b-c:12"), Some(("a.b-c", 12)));
        assert_eq!(parse_offset_cursor("nope"), None);
    }

    #[test]
    fn reset_targets() {
        assert_eq!(parse_target("earliest").unwrap(), OffsetTarget::Earliest);
        assert_eq!(parse_target("1500").unwrap(), OffsetTarget::Exact(1500));
        assert_eq!(parse_target("-10").unwrap(), OffsetTarget::Shift(-10));
        assert!(matches!(
            parse_target("-1h").unwrap(),
            OffsetTarget::Timestamp(_)
        ));
        for bad in ["", "soon", "+x", "12abc"] {
            let e = parse_target(bad).unwrap_err();
            assert!(e.hint.is_some(), "{bad}");
        }
    }
}
