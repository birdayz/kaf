//! Live data: kaf-client results mapped to view models.

use std::collections::{BTreeSet, HashMap};

use futures::{StreamExt, stream};
use kaf_core::client::{self, Client, LagBasis};

use crate::model::{
    ConfigRow, ConsumerRow, GroupDetail, GroupOffsetRow, GroupRow, GroupState, MemberRow, NodeRow,
    NodesView, PartitionRow, RecordRow, TopicDetail, TopicRow,
};

/// Concurrent ListOffsets fan-out for topic watermarks.
const CONCURRENCY: usize = 32;
/// Above this many topics the list skips watermarks (records, throughput) to
/// stay cheap on big clusters; topic detail still shows them.
pub const MAX_WATERMARK_TOPICS: usize = 2000;

pub async fn topics(c: &Client) -> client::Result<Vec<TopicRow>> {
    let list = c.list_topics(true).await?;
    let with_marks = list.len() <= MAX_WATERMARK_TOPICS;
    let marks: HashMap<String, (u64, u64)> = if with_marks {
        let wanted: Vec<(String, i32)> = list
            .iter()
            .map(|t| (t.name.clone(), t.partitions))
            .collect();
        let found: Vec<Option<(String, (u64, u64))>> = stream::iter(wanted)
            .map(|(name, n)| watermark_sums(c, name, n))
            .buffer_unordered(CONCURRENCY)
            .collect()
            .await;
        found.into_iter().flatten().collect()
    } else {
        HashMap::new()
    };
    Ok(list
        .into_iter()
        .map(|t| {
            let m = marks.get(&t.name);
            TopicRow {
                records: m.map(|(l, h)| h.saturating_sub(*l)),
                high_watermark_sum: m.map(|(_, h)| *h),
                name: t.name,
                partitions: t.partitions,
                replication_factor: t.replication_factor,
                uneven_replication: t.uneven_replication,
                internal: t.is_internal,
                ..TopicRow::default()
            }
        })
        .collect())
}

/// Summed (low, high) watermarks; `None` if any partition can't be read.
async fn watermark_sums(c: &Client, name: String, partitions: i32) -> Option<(String, (u64, u64))> {
    let ids: Vec<i32> = (0..partitions).collect();
    let m = c.watermarks(&name, &ids).await.ok()?;
    let mut low = 0u64;
    let mut high = 0u64;
    for w in m.values() {
        let w = w.as_ref().ok()?;
        low += w.low.max(0) as u64;
        high += w.high.max(0) as u64;
    }
    Some((name, (low, high)))
}

pub async fn nodes(c: &Client) -> client::Result<NodesView> {
    let ci = c.describe_cluster().await?;
    Ok(NodesView {
        cluster_id: ci.cluster_id,
        controller_id: ci.controller_id,
        nodes: ci
            .brokers
            .into_iter()
            .map(|b| NodeRow {
                id: b.id,
                host: b.host,
                port: b.port,
                rack: b.rack,
                is_controller: b.is_controller,
                is_fenced: b.is_fenced,
                leaders: None,
                replicas: None,
            })
            .collect(),
    })
}

/// `classic` groups show their embedded protocol (`consumer`, `connect`).
fn kind(group_type: &str, protocol_type: Option<&str>) -> String {
    match (group_type, protocol_type) {
        ("classic", Some(p)) if !p.is_empty() && p != "consumer" => p.to_string(),
        (t, _) => t.to_string(),
    }
}

pub async fn groups(c: &Client) -> client::Result<Vec<GroupRow>> {
    let listings = c.list_groups().await?;
    let names: Vec<String> = listings
        .groups
        .iter()
        .filter(|g| g.group_type != "share")
        .map(|g| g.name.clone())
        .collect();
    let described = c.describe_groups(&names).await?;
    let ok: Vec<client::GroupDescription> = described
        .iter()
        .filter_map(|d| d.as_ref().ok().cloned())
        .collect();
    let lags = c.groups_lag(&ok, LagBasis::default()).await?;
    let lag_by_name: HashMap<String, client::GroupLag> = lags
        .into_iter()
        .filter_map(Result::ok)
        .map(|l| (l.group.clone(), l))
        .collect();
    let desc_by_name: HashMap<&str, &client::GroupDescription> =
        ok.iter().map(|d| (d.name.as_str(), d)).collect();
    Ok(listings
        .groups
        .iter()
        .map(|g| {
            let d = desc_by_name.get(g.name.as_str());
            let lag = lag_by_name.get(&g.name);
            let topics: BTreeSet<&str> = lag
                .map(|l| l.partitions.iter().map(|p| p.topic.as_str()).collect())
                .unwrap_or_default();
            GroupRow {
                name: g.name.clone(),
                state: GroupState::parse(
                    d.map(|d| d.state.as_str())
                        .or(g.state.as_deref())
                        .unwrap_or("Unknown"),
                ),
                kind: kind(&g.group_type, Some(&g.protocol_type)),
                members: d.map_or(0, |d| d.members.len() as u32),
                topics: topics.len() as u32,
                lag: lag.map(|l| l.total_lag),
                lag_history: Vec::new(),
            }
        })
        .collect())
}

pub async fn topic(c: &Client, name: &str) -> client::Result<TopicDetail> {
    let (detail, lag) = futures::join!(
        c.describe_topic(name),
        c.topic_lag(name, LagBasis::default())
    );
    let d = detail?;
    // Consumers are a bonus: a missing permission must not hide the topic.
    let consumers = lag
        .map(|l| {
            l.groups
                .into_iter()
                .map(|g| ConsumerRow {
                    group: g.group,
                    state: GroupState::parse(g.state.as_deref().unwrap_or("Unknown")),
                    members: g.members as u32,
                    lag: g.lag,
                })
                .collect()
        })
        .unwrap_or_default();
    Ok(TopicDetail {
        name: d.name,
        partitions: d
            .partitions
            .into_iter()
            .map(|p| PartitionRow {
                id: p.partition,
                leader: p.leader,
                replicas: p.replicas,
                isr: p.isr,
                low: p.low_watermark.unwrap_or(0),
                high: p.high_watermark.unwrap_or(0),
                size_bytes: p.size_bytes.map(|b| b.max(0) as u64),
            })
            .collect(),
        configs: d
            .configs
            .into_iter()
            .map(|c| ConfigRow {
                name: c.name,
                value: c.value,
                is_default: c.is_default,
                sensitive: c.is_sensitive,
                source: c.source.as_str().replace('_', " "),
            })
            .collect(),
        consumers,
    })
}

pub async fn group(c: &Client, name: &str) -> client::Result<GroupDetail> {
    let d = c.describe_group(name).await?;
    let lag = c.group_lag(&d, &[], LagBasis::default()).await?;
    let client_of: HashMap<&str, &str> = d
        .members
        .iter()
        .map(|m| (m.member_id.as_str(), m.client_id.as_str()))
        .collect();
    Ok(GroupDetail {
        name: d.name.clone(),
        state: GroupState::parse(&d.state),
        kind: kind(&d.group_type, d.protocol_type.as_deref()),
        assignor: d.assignor.clone(),
        coordinator: None,
        offsets: lag
            .partitions
            .iter()
            .map(|p| GroupOffsetRow {
                topic: p.topic.clone(),
                partition: p.partition,
                committed: p.committed,
                log_start: p.log_start.unwrap_or(0),
                end: p.last_stable.or(p.high_watermark).unwrap_or(0),
                lag: p.lag,
                member: p
                    .member_id
                    .as_deref()
                    .map(|m| client_of.get(m).copied().unwrap_or(m).to_string()),
            })
            .collect(),
        members: d
            .members
            .iter()
            .map(|m| MemberRow {
                member_id: m.member_id.clone(),
                client_id: m.client_id.clone(),
                host: m.client_host.clone(),
                assignment: m
                    .assignment
                    .iter()
                    .flatten()
                    .map(|tp| (tp.topic.clone(), tp.partitions.clone()))
                    .collect(),
            })
            .collect(),
        lag_history: Vec::new(),
    })
}

/// Text for the browser; binary keys/values show a hex preview instead of
/// mangled characters (RFC 0009: bytes are never mangled).
fn text(b: Option<&[u8]>) -> Option<String> {
    let b = b?;
    Some(match std::str::from_utf8(b) {
        Ok(s) => s.to_string(),
        Err(_) => {
            let head = &b[..b.len().min(24)];
            let hex: Vec<String> = head.iter().map(|x| format!("{x:02x}")).collect();
            format!(
                "⟨binary, {} B⟩ {}{}",
                b.len(),
                hex.join(" "),
                if b.len() > head.len() { " …" } else { "" }
            )
        }
    })
}

pub fn record(r: client::records::ConsumedRecord) -> RecordRow {
    RecordRow {
        partition: r.partition,
        offset: r.offset,
        timestamp_ms: r.timestamp,
        key: text(r.key.as_deref()),
        value: text(r.value.as_deref()),
        headers: r
            .headers
            .into_iter()
            .map(|h| (h.key, text(h.value.as_deref())))
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn binary_is_previewed_not_mangled() {
        assert_eq!(super::text(Some(b"hi")).as_deref(), Some("hi"));
        assert_eq!(
            super::text(Some(&[0xff, 0x00])).as_deref(),
            Some("⟨binary, 2 B⟩ ff 00")
        );
        assert_eq!(super::text(None), None);
    }

    #[test]
    fn group_kinds() {
        assert_eq!(super::kind("classic", Some("connect")), "connect");
        assert_eq!(super::kind("classic", Some("consumer")), "classic");
        assert_eq!(super::kind("consumer", None), "consumer");
    }
}
