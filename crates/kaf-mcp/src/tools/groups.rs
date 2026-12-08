//! Consumer group tools.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::cluster::plural;
use super::{Ctx, Output, yes};
use crate::access::Tier;
use crate::error::ToolError;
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
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct GroupEntry {
    pub name: String,
    /// Stable, Empty, PreparingRebalance, CompletingRebalance, Dead, ...
    pub state: String,
    /// consumer, connect, streams, share, ... (empty if unknown)
    pub protocol_type: String,
    pub members: i32,
    /// Total lag, when with_lag is set.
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
        s
    }
}

pub async fn list_groups(ctx: &Ctx, args: ListGroupsArgs) -> Result<ListGroupsOutput, ToolError> {
    let _limit = util::limit(args.limit, 200, 1000);
    ctx.cluster(args.cluster.as_deref(), Tier::Read)?;
    // Adapter: client.list_groups(with_lag), then filter + util::paginate like list_topics.
    Err(ToolError::unavailable("list_groups", "kaf groups"))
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
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct DescribeGroupOutput {
    pub cluster: String,
    pub group: String,
    pub state: String,
    pub protocol_type: String,
    /// Assignment strategy, e.g. range, cooperative-sticky.
    pub protocol: String,
    pub coordinator: Option<i32>,
    pub members: Vec<Member>,
    pub offsets: Vec<PartitionOffset>,
    pub total_lag: i64,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Member {
    pub member_id: String,
    pub client_id: String,
    pub host: String,
    pub assignments: Vec<Assignment>,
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
    pub log_start: i64,
    pub log_end: i64,
    /// log_end - committed; for uncommitted partitions log_end - log_start.
    pub lag: i64,
    /// Member currently assigned this partition, if any.
    pub member_id: Option<String>,
}

impl Output for DescribeGroupOutput {
    fn summary(&self) -> String {
        format!(
            "group {} is {} with {} member{}, total lag {} over {} partition{}",
            self.group,
            self.state,
            self.members.len(),
            plural(self.members.len()),
            self.total_lag,
            self.offsets.len(),
            plural(self.offsets.len())
        )
    }
}

pub async fn describe_group(
    ctx: &Ctx,
    args: DescribeGroupArgs,
) -> Result<DescribeGroupOutput, ToolError> {
    ctx.cluster(args.cluster.as_deref(), Tier::Read)?;
    // Adapter: client.describe_group(&args.group, topics) with lag (audit G5, G9).
    Err(ToolError::unavailable(
        "describe_group",
        "kaf group describe",
    ))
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
    /// ("+100" / "-100"), or an RFC 3339 timestamp ("2026-01-31T12:00:00Z";
    /// first offset at or after it, the end offset if none).
    pub to: String,
    /// Only return the plan. Set to false to apply it.
    #[serde(default = "yes")]
    pub dry_run: bool,
}

/// Parsed `to` of reset_group_offsets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResetTarget {
    Earliest,
    Latest,
    Offset(i64),
    Shift(i64),
    /// Milliseconds since the epoch.
    Timestamp(i64),
}

impl ResetTarget {
    pub fn parse(s: &str) -> Result<Self, ToolError> {
        let s = s.trim();
        let bad = || {
            ToolError::invalid(format!("invalid target {s:?}")).hint(
                "use earliest, latest, an offset like 1500, a shift like +100 or -100, \
                 or an RFC 3339 timestamp like 2026-01-31T12:00:00Z",
            )
        };
        match s.to_ascii_lowercase().as_str() {
            "earliest" | "oldest" | "beginning" => return Ok(Self::Earliest),
            "latest" | "newest" | "end" => return Ok(Self::Latest),
            _ => {}
        }
        if let Some(rest) = s.strip_prefix(['+', '-']) {
            let n: i64 = rest.parse().map_err(|_| bad())?;
            return Ok(Self::Shift(if s.starts_with('-') { -n } else { n }));
        }
        if s.bytes().all(|b| b.is_ascii_digit()) && !s.is_empty() {
            return s.parse().map(Self::Offset).map_err(|_| bad());
        }
        parse_rfc3339_millis(s).map(Self::Timestamp).ok_or_else(bad)
    }
}

/// Parses `YYYY-MM-DDTHH:MM:SS[.fff][Z|±HH:MM]` to epoch milliseconds.
pub(crate) fn parse_rfc3339_millis(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    let num = |r: std::ops::Range<usize>| -> Option<i64> {
        let t = s.get(r)?;
        t.bytes()
            .all(|c| c.is_ascii_digit())
            .then(|| t.parse().ok())?
    };
    if b.len() < 20 || b[4] != b'-' || b[7] != b'-' || !matches!(b[10], b'T' | b't' | b' ') {
        return None;
    }
    if b[13] != b':' || b[16] != b':' {
        return None;
    }
    let (y, mo, d) = (num(0..4)?, num(5..7)?, num(8..10)?);
    let (h, mi, sec) = (num(11..13)?, num(14..16)?, num(17..19)?);
    if !(1..=12).contains(&mo) || !(1..=31).contains(&d) || h > 23 || mi > 59 || sec > 60 {
        return None;
    }
    let mut i = 19;
    let mut millis = 0;
    if b[i] == b'.' {
        let start = i + 1;
        i = start;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        if i == start {
            return None;
        }
        let frac = &s[start..i.min(start + 3)];
        millis = frac.parse::<i64>().ok()? * 10_i64.pow(3 - frac.len() as u32);
    }
    let offset_min = match &s[i..] {
        "Z" | "z" => 0,
        tz if tz.len() == 6
            && matches!(tz.as_bytes()[0], b'+' | b'-')
            && tz.as_bytes()[3] == b':' =>
        {
            let m = num(i + 1..i + 3)? * 60 + num(i + 4..i + 6)?;
            if tz.starts_with('-') { -m } else { m }
        }
        _ => return None,
    };
    let days = days_from_civil(y, mo as u32, d as u32);
    let secs = days * 86_400 + h * 3600 + mi * 60 + sec - offset_min * 60;
    Some(secs * 1000 + millis)
}

fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let mp = i64::from((m + 9) % 12);
    let doy = (153 * mp + 2) / 5 + i64::from(d) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ResetGroupOffsetsOutput {
    pub cluster: String,
    pub group: String,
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
    pub log_end: i64,
}

impl Output for ResetGroupOffsetsOutput {
    fn summary(&self) -> String {
        let moved = self
            .partitions
            .iter()
            .filter(|p| p.current != Some(p.new))
            .count();
        format!(
            "{} {moved} of {} partition offset{} of group {}{}",
            if self.applied { "moved" } else { "would move" },
            self.partitions.len(),
            plural(self.partitions.len()),
            self.group,
            if self.dry_run {
                "; call again with dry_run=false to apply"
            } else {
                ""
            }
        )
    }
}

pub async fn reset_group_offsets(
    ctx: &Ctx,
    args: ResetGroupOffsetsArgs,
) -> Result<ResetGroupOffsetsOutput, ToolError> {
    if args.topics.is_empty() {
        return Err(ToolError::invalid("topics must name at least one topic"));
    }
    let _target = ResetTarget::parse(&args.to)?;
    ctx.cluster(args.cluster.as_deref(), Tier::Write)?;
    // Adapter: client.plan_offset_reset(group, topics, partitions, target), then
    // client.apply_offset_reset(&plan) unless dry_run (admin OffsetCommit, audit G1-G3).
    Err(ToolError::unavailable(
        "reset_group_offsets",
        "kaf group commit",
    ))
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
    pub members: i32,
    /// Topics the group has committed offsets for.
    pub topics: Vec<String>,
    pub dry_run: bool,
    pub deleted: bool,
}

impl Output for DeleteGroupOutput {
    fn summary(&self) -> String {
        format!(
            "{} group {} ({}, offsets on {} topic{})",
            if self.deleted {
                "deleted"
            } else {
                "would delete"
            },
            self.group,
            self.state,
            self.topics.len(),
            plural(self.topics.len())
        )
    }
}

pub async fn delete_group(
    ctx: &Ctx,
    args: DeleteGroupArgs,
) -> Result<DeleteGroupOutput, ToolError> {
    ctx.cluster(args.cluster.as_deref(), Tier::Admin)?;
    // Adapter: plan from client.describe_group, then client.delete_group (audit G4).
    Err(ToolError::unavailable("delete_group", "kaf group delete"))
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
    pub partitions: Vec<i32>,
    pub dry_run: bool,
    pub deleted: bool,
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
    ctx.cluster(args.cluster.as_deref(), Tier::Admin)?;
    // Adapter: client.delete_group_offsets(group, topic, partitions).
    Err(ToolError::unavailable(
        "delete_group_offsets",
        "kaf group delete-offsets",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reset_targets() {
        use ResetTarget::*;
        assert_eq!(ResetTarget::parse("earliest").unwrap(), Earliest);
        assert_eq!(ResetTarget::parse("Latest").unwrap(), Latest);
        assert_eq!(ResetTarget::parse("1500").unwrap(), Offset(1500));
        assert_eq!(ResetTarget::parse("+10").unwrap(), Shift(10));
        assert_eq!(ResetTarget::parse("-10").unwrap(), Shift(-10));
        assert_eq!(
            ResetTarget::parse("1970-01-01T00:00:01Z").unwrap(),
            Timestamp(1000)
        );
        for bad in ["", "soon", "+x", "12abc", "2026-13-01T00:00:00Z"] {
            let e = ResetTarget::parse(bad).unwrap_err();
            assert!(e.hint.is_some(), "{bad}");
        }
    }

    #[test]
    fn rfc3339() {
        assert_eq!(
            parse_rfc3339_millis("2000-02-29T00:00:00Z"),
            Some(951_782_400_000)
        );
        assert_eq!(
            parse_rfc3339_millis("2026-11-18T11:06:40.123Z"),
            Some(1_795_000_000_123)
        );
        assert_eq!(
            parse_rfc3339_millis("2026-11-18T13:06:40.1+02:00"),
            Some(1_795_000_000_100)
        );
        assert_eq!(
            parse_rfc3339_millis("2026-11-19T07:46:40"),
            None,
            "needs a zone"
        );
        assert_eq!(parse_rfc3339_millis("2026-11-19"), None);
        // Round trip with the formatter.
        let ms = 1_234_567_890_123;
        assert_eq!(
            parse_rfc3339_millis(&util::rfc3339_from_millis(ms)),
            Some(ms)
        );
    }
}
