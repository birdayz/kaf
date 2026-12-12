//! Consumer groups: list, describe, committed offsets, lag, admin offset
//! commits and deletes (RFC 0002 "Groups", audit G1–G9).

mod target;

use std::collections::{BTreeMap, BTreeSet, HashMap};

use futures::{StreamExt, stream};
use krafka::admin::{
    ConsumerGroupDescription, DeleteConsumerGroupsOptions, DescribeConsumerGroupsOptions,
    DescribeShareGroupsOptions, DescribeStreamsGroupsOptions, GroupOffset,
    ListConsumerGroupOffsetsOptions, ListConsumerGroupsOptions, ListOffsetsOptions, ListedOffset,
    OffsetSpec, TopicPartition,
};
use krafka::error::{ErrorCode, KrafkaError};
use serde::Serialize;

pub use target::OffsetTarget;

use crate::{Client, Error, Result};

/// Concurrent OffsetFetch requests when looking at many groups.
/// Requests are multiplexed on one connection per broker, so a high number
/// only costs memory. 16 made listing lag of thousands of groups take one
/// round trip per 16 groups (QA report C3).
const FETCH_CONCURRENCY: usize = 128;

/// `(topic, partition)`, ordered by topic then partition.
type Tp = (String, i32);

fn krafka_tp((topic, partition): &Tp) -> TopicPartition {
    TopicPartition::new(topic.clone(), *partition)
}

fn kaf_tp(tp: &TopicPartition) -> Tp {
    (tp.topic.clone(), tp.partition)
}

// ---------------------------------------------------------------------------
// Types

/// A group as listed by its coordinator.
#[derive(Clone, Debug, Serialize)]
pub struct GroupListing {
    pub name: String,
    /// `Stable`, `Empty`, ...; `None` on brokers older than ListGroups v4.
    pub state: Option<String>,
    /// `classic`, `consumer` (KIP-848), `share`, `streams`, ...
    pub group_type: String,
    /// Classic protocol type: `consumer`, `connect`, ... (may be empty).
    pub protocol_type: String,
    /// Broker ID of the group coordinator.
    pub coordinator: i32,
}

/// A broker whose part of a fan-out request failed. Its groups are missing
/// from the result; front ends must say so.
#[derive(Clone, Debug, Serialize)]
pub struct BrokerFailure {
    pub broker: i32,
    pub error: String,
}

/// Groups from every broker, plus the brokers that failed to answer.
#[derive(Clone, Debug, Serialize)]
pub struct GroupListings {
    pub groups: Vec<GroupListing>,
    pub failures: Vec<BrokerFailure>,
}

#[derive(Clone, Debug, Serialize)]
pub struct GroupDescription {
    pub name: String,
    pub state: String,
    /// `classic`, `consumer` (KIP-848), ...
    pub group_type: String,
    /// Classic groups: the embedded protocol type (`consumer`, `connect`, ...).
    pub protocol_type: Option<String>,
    /// Classic: partition assignment strategy; KIP-848: server-side assignor.
    pub assignor: Option<String>,
    /// KIP-848 groups only.
    pub group_epoch: Option<i32>,
    pub members: Vec<GroupMember>,
    /// Kafka Streams groups (KIP-1071): topology and tasks per member.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub streams: Option<StreamsInfo>,
}

/// What a streams group (KIP-1071) knows beyond plain membership.
#[derive(Clone, Debug, Serialize)]
pub struct StreamsInfo {
    pub topology_epoch: Option<i32>,
    pub subtopologies: Vec<StreamsSubtopology>,
    pub members: Vec<StreamsMemberTasks>,
}

#[derive(Clone, Debug, Serialize)]
pub struct StreamsSubtopology {
    pub id: String,
    pub source_topics: Vec<String>,
}

/// Tasks of one member, as `subtopology_partition` (e.g. `0_3`).
#[derive(Clone, Debug, Serialize)]
pub struct StreamsMemberTasks {
    pub member_id: String,
    pub process_id: String,
    pub active: Vec<String>,
    pub standby: Vec<String>,
    pub warmup: Vec<String>,
}

#[derive(Clone, Debug, Serialize)]
pub struct GroupMember {
    pub member_id: String,
    pub instance_id: Option<String>,
    pub client_id: String,
    pub client_host: String,
    pub rack: Option<String>,
    /// `None` when the protocol isn't the consumer protocol (audit G9).
    pub subscribed_topics: Option<Vec<String>>,
    /// Current assignment. `None` when it can't be decoded because the group
    /// uses another embedded protocol, e.g. Kafka Connect (audit G9).
    pub assignment: Option<Vec<TopicPartitions>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct TopicPartitions {
    pub topic: String,
    pub partitions: Vec<i32>,
}

impl GroupDescription {
    /// True when the group has no active members, so its offsets may be
    /// changed administratively.
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// True when members use a protocol whose assignment kaf can't decode.
    pub fn has_opaque_assignments(&self) -> bool {
        self.members.iter().any(|m| m.assignment.is_none())
    }

    /// Assigned partitions → member ID.
    fn assigned(&self) -> BTreeMap<Tp, String> {
        let mut out = BTreeMap::new();
        for m in &self.members {
            for tps in m.assignment.iter().flatten() {
                for &p in &tps.partitions {
                    out.insert((tps.topic.clone(), p), m.member_id.clone());
                }
            }
        }
        out
    }
}

/// What lag is measured against (audit G6).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LagBasis {
    /// Last stable offset: what a `read_committed` consumer can reach. Equal
    /// to the high watermark unless a transaction is open, so this is the
    /// right default for transactional and plain topics alike.
    #[default]
    LastStable,
    /// High watermark: what a `read_uncommitted` consumer can reach.
    HighWatermark,
}

/// Committed offset and lag of one partition.
#[derive(Clone, Debug, Serialize)]
pub struct PartitionLag {
    pub topic: String,
    pub partition: i32,
    /// `None` = the group has no commit for this partition (audit G5).
    pub committed: Option<i64>,
    /// Metadata stored with the commit.
    pub metadata: Option<String>,
    pub log_start: Option<i64>,
    pub high_watermark: Option<i64>,
    pub last_stable: Option<i64>,
    /// End offset minus committed offset; without a commit, end offset minus
    /// log start (what the group would read from the beginning, audit G5).
    /// `None` only when offsets could not be fetched (see `error`).
    pub lag: Option<i64>,
    /// Member the partition is assigned to.
    pub member_id: Option<String>,
    pub error: Option<String>,
}

impl PartitionLag {
    /// True when a transaction is open on the partition (LSO < HWM).
    pub fn open_transaction(&self) -> bool {
        matches!((self.last_stable, self.high_watermark), (Some(l), Some(h)) if l < h)
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct GroupLag {
    pub group: String,
    pub basis: LagBasis,
    /// Sum of partition lags. The only meaningful total (audit G7).
    pub total_lag: i64,
    pub partitions: Vec<PartitionLag>,
}

/// One group's lag on one topic (`kaf topic lag`).
#[derive(Clone, Debug, Serialize)]
pub struct TopicGroupLag {
    pub group: String,
    pub state: Option<String>,
    /// Members with partitions of the topic assigned.
    pub members: usize,
    /// Partitions with a committed offset.
    pub committed_partitions: usize,
    pub lag: i64,
    pub partitions: Vec<PartitionLag>,
}

#[derive(Clone, Debug, Serialize)]
pub struct TopicLag {
    pub topic: String,
    pub basis: LagBasis,
    pub groups: Vec<TopicGroupLag>,
    /// Brokers or groups that could not be queried; their groups are missing.
    pub failures: Vec<String>,
}

/// A proposed offset change; apply with [`Client::apply_offset_commit`].
#[derive(Clone, Debug, Serialize)]
pub struct OffsetPlan {
    pub group: String,
    /// `None` when the group doesn't exist yet (the commit creates it).
    pub state: Option<String>,
    pub offsets: Vec<PlannedOffset>,
}

#[derive(Clone, Debug, Serialize)]
pub struct PlannedOffset {
    pub topic: String,
    pub partition: i32,
    pub target: OffsetTarget,
    pub current: Option<i64>,
    pub new: i64,
    /// `new - current`; `None` without a current commit.
    pub delta: Option<i64>,
    pub log_start: i64,
    pub end: i64,
    /// The target was outside [log start, end] and was moved to the nearest bound.
    pub clamped: bool,
}

/// Result of a per-partition mutation.
#[derive(Clone, Debug, Serialize)]
pub struct PartitionOutcome {
    pub topic: String,
    pub partition: i32,
    pub error: Option<String>,
}

/// A committed offset.
#[derive(Clone, Debug, Serialize)]
pub struct CommittedOffset {
    pub topic: String,
    pub partition: i32,
    pub offset: Option<i64>,
    pub metadata: Option<String>,
}

// ---------------------------------------------------------------------------
// Operations

impl Client {
    /// Lists groups on every broker (each broker knows only the groups it
    /// coordinates). Brokers that fail are reported in `failures`.
    pub async fn list_groups(&self) -> Result<GroupListings> {
        let per_broker = self
            .admin
            .list_consumer_groups(ListConsumerGroupsOptions::default())
            .await
            .map_err(Error::from_krafka)?;
        let mut brokers: Vec<_> = per_broker.into_iter().collect();
        brokers.sort_by_key(|(id, _)| *id);
        let mut seen = BTreeSet::new();
        let mut groups = Vec::new();
        let mut failures = Vec::new();
        for (broker, result) in brokers {
            match result {
                Ok(listings) => {
                    for g in listings {
                        // During a coordinator move a group can show up twice.
                        if !seen.insert(g.group_id.clone()) {
                            continue;
                        }
                        let group_type = match &g.group_type {
                            Some(t) => t.to_string(),
                            // ListGroups < v5: only classic groups exist there.
                            None => "classic".to_string(),
                        };
                        groups.push(GroupListing {
                            name: g.group_id,
                            state: g.state,
                            group_type,
                            protocol_type: g.protocol_type,
                            coordinator: broker,
                        });
                    }
                }
                Err(e) => failures.push(BrokerFailure {
                    broker,
                    error: Error::from_krafka(e).to_string(),
                }),
            }
        }
        groups.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(GroupListings { groups, failures })
    }

    /// Describes groups at their coordinators: KIP-848 groups with
    /// ConsumerGroupDescribe, classic groups with DescribeGroups (audit G9).
    /// One result per name, in input order.
    pub async fn describe_groups(&self, names: &[String]) -> Result<Vec<Result<GroupDescription>>> {
        if names.is_empty() {
            return Ok(Vec::new());
        }
        let mut described = self
            .admin
            .describe_consumer_groups(names, DescribeConsumerGroupsOptions::default())
            .await
            .map_err(Error::from_krafka)?;
        Ok(names
            .iter()
            .map(|name| match described.remove(name) {
                Some(Ok(d)) => Ok(description(d)),
                Some(Err(e)) => Err(group_error(name, e)),
                None => Err(Error::Other(format!("no answer for group {name}"))),
            })
            .collect())
    }

    /// Describes listed groups by their type: classic and KIP-848 consumer
    /// groups, share groups (KIP-932) and streams groups (KIP-1071) each use
    /// their own protocol (audit G9). One result per listing, in order.
    pub async fn describe_listed(
        &self,
        listed: &[GroupListing],
    ) -> Result<Vec<Result<GroupDescription>>> {
        let names_of = |t: &str| -> Vec<String> {
            listed
                .iter()
                .filter(|g| g.group_type == t)
                .map(|g| g.name.clone())
                .collect()
        };
        let (share, streams) = (names_of("share"), names_of("streams"));
        let other: Vec<String> = listed
            .iter()
            .filter(|g| !matches!(g.group_type.as_str(), "share" | "streams"))
            .map(|g| g.name.clone())
            .collect();
        let mut results: HashMap<String, Result<GroupDescription>> = HashMap::new();
        if !share.is_empty() {
            let mut r = self
                .admin
                .describe_share_groups(&share, DescribeShareGroupsOptions::default())
                .await
                .map_err(Error::from_krafka)?;
            for n in &share {
                let v = match r.remove(n) {
                    Some(Ok(d)) => Ok(share_description(d)),
                    Some(Err(e)) => Err(group_error(n, e)),
                    None => Err(no_group_answer(n)),
                };
                results.insert(n.clone(), v);
            }
        }
        if !streams.is_empty() {
            let mut r = self
                .admin
                .describe_streams_groups(&streams, DescribeStreamsGroupsOptions::default())
                .await
                .map_err(Error::from_krafka)?;
            for n in &streams {
                let v = match r.remove(n) {
                    Some(Ok(d)) => Ok(streams_description(d)),
                    Some(Err(e)) => Err(group_error(n, e)),
                    None => Err(no_group_answer(n)),
                };
                results.insert(n.clone(), v);
            }
        }
        for (n, d) in other.iter().zip(self.describe_groups(&other).await?) {
            results.insert(n.clone(), d);
        }
        Ok(listed
            .iter()
            .map(|g| {
                results
                    .remove(&g.name)
                    .unwrap_or_else(|| Err(no_group_answer(&g.name)))
            })
            .collect())
    }

    /// Lag of a share group (KIP-932): its share-partition start offset
    /// plays the committed offset; the broker reports the lag itself (Kafka
    /// 4.3+), otherwise it is computed from the end offset.
    pub async fn share_group_lag(&self, group: &str, basis: LagBasis) -> Result<GroupLag> {
        let offsets = self
            .admin
            .describe_share_group_offsets(group, Default::default())
            .await
            .map_err(|e| group_error(group, e))?;
        let tps: Vec<Tp> = offsets.keys().map(kaf_tp).collect();
        let ends = self.partition_ends(tps.iter()).await?;
        let mut rows = BTreeMap::new();
        let mut reported: HashMap<Tp, Option<i64>> = HashMap::new();
        for (tp, r) in offsets {
            let key = kaf_tp(&tp);
            let (row, lag) = match r {
                Ok(o) => (
                    Row {
                        committed: Ok(Some(o.start_offset)),
                        metadata: None,
                        member: None,
                    },
                    o.lag,
                ),
                Err(e) => (
                    Row {
                        committed: Err(Error::from_krafka(e)),
                        metadata: None,
                        member: None,
                    },
                    None,
                ),
            };
            reported.insert(key.clone(), lag);
            rows.insert(key, row);
        }
        let mut lag = build_lag(group, basis, rows, &ends);
        // Prefer the coordinator's own number: in-flight records can make
        // "end - start" too high.
        for p in &mut lag.partitions {
            if let Some(Some(l)) = reported.get(&(p.topic.clone(), p.partition)) {
                p.lag = Some(*l);
            }
        }
        lag.total_lag = lag.partitions.iter().filter_map(|p| p.lag).sum();
        Ok(lag)
    }

    /// Describes one group. Unknown (`Dead`) groups are `GroupNotFound`.
    pub async fn describe_group(&self, name: &str) -> Result<GroupDescription> {
        // Share and streams groups have their own describe APIs, so the type
        // comes first (a unknown name falls through to the classic path).
        let listed = self
            .list_groups()
            .await?
            .groups
            .into_iter()
            .find(|g| g.name == name);
        let d = match listed {
            Some(g) => self.describe_listed(&[g]).await?.pop(),
            None => self.describe_groups(&[name.to_string()]).await?.pop(),
        }
        .unwrap_or_else(|| Err(Error::GroupNotFound(name.to_string())))?;
        // Older brokers answer DescribeGroups for unknown groups with "Dead".
        if d.state.eq_ignore_ascii_case("dead") && d.members.is_empty() {
            return Err(Error::GroupNotFound(name.to_string()));
        }
        Ok(d)
    }

    /// Deletes a group. Kafka refuses groups with active members
    /// (`NON_EMPTY_GROUP`).
    pub async fn delete_group(&self, name: &str) -> Result<()> {
        let mut res = self
            .admin
            .delete_consumer_groups([name], DeleteConsumerGroupsOptions::default())
            .await
            .map_err(Error::from_krafka)?;
        match res.remove(name) {
            Some(Ok(())) => Ok(()),
            Some(Err(e)) => Err(group_error(name, e)),
            None => Err(Error::Other(format!("no answer for group {name}"))),
        }
    }

    /// Committed offsets of a group, ordered by topic and partition. With
    /// `partitions`, exactly those (offset `None` where nothing is committed);
    /// otherwise every partition the group has committed.
    pub async fn committed_offsets(
        &self,
        group: &str,
        partitions: Option<&[(String, i32)]>,
    ) -> Result<Vec<CommittedOffset>> {
        let committed = self.fetch_committed(group, partitions).await?;
        let mut out: Vec<CommittedOffset> = committed
            .into_iter()
            .map(|((topic, partition), r)| {
                let c = r?;
                Ok(CommittedOffset {
                    topic,
                    partition,
                    offset: c.offset,
                    metadata: c.metadata,
                })
            })
            .collect::<Result<_>>()?;
        out.sort_by(|a, b| (&a.topic, a.partition).cmp(&(&b.topic, b.partition)));
        Ok(out)
    }

    /// Lag of one group on every partition it has committed or is assigned,
    /// optionally limited to `topics`.
    pub async fn group_lag(
        &self,
        group: &GroupDescription,
        topics: &[String],
        basis: LagBasis,
    ) -> Result<GroupLag> {
        let committed = self.fetch_committed(&group.name, None).await?;
        let mut rows = lag_rows(&committed, &group.assigned());
        if !topics.is_empty() {
            rows.retain(|(t, _), _| topics.contains(t));
        }
        let ends = self.partition_ends(rows.keys()).await?;
        Ok(build_lag(&group.name, basis, rows, &ends))
    }

    /// Lag of several groups (`kaf groups --lag`); end offsets are fetched
    /// once for all of them. One result per group, in input order.
    pub async fn groups_lag(
        &self,
        groups: &[GroupDescription],
        basis: LagBasis,
    ) -> Result<Vec<Result<GroupLag>>> {
        // Futures are built before streaming them: a closure returning a
        // borrowing future makes the whole future non-Send (rustc's
        // higher-ranked lifetime limitation), so multi-threaded front ends
        // (kaf mcp) could not await it.
        let fetches: Vec<_> = groups
            .iter()
            .map(|g| self.fetch_committed(&g.name, None))
            .collect();
        let committed: Vec<_> = stream::iter(fetches)
            .buffered(FETCH_CONCURRENCY)
            .collect()
            .await;
        let rows: Vec<Result<BTreeMap<Tp, Row>>> = groups
            .iter()
            .zip(committed)
            .map(|(g, c)| c.map(|c| lag_rows(&c, &g.assigned())))
            .collect();
        let all: BTreeSet<Tp> = rows
            .iter()
            .flatten()
            .flat_map(|r| r.keys().cloned())
            .collect();
        let ends = self.partition_ends(all.iter()).await?;
        Ok(groups
            .iter()
            .zip(rows)
            .map(|(g, r)| r.map(|r| build_lag(&g.name, basis, r, &ends)))
            .collect())
    }

    /// Lag of every group with committed offsets on, or members assigned to,
    /// `topic`, including groups without active members (audit G8).
    pub async fn topic_lag(&self, topic: &str, basis: LagBasis) -> Result<TopicLag> {
        let count = self.partitions_of(topic).await?;
        let partitions: Vec<Tp> = (0..count).map(|p| (topic.to_string(), p)).collect();
        let listings = self.list_groups().await?;
        let mut failures: Vec<String> = listings
            .failures
            .iter()
            .map(|f| format!("broker {}: {}", f.broker, f.error))
            .collect();
        // Share groups keep their offsets elsewhere (KIP-932).
        let listed: Vec<&GroupListing> = listings
            .groups
            .iter()
            .filter(|g| g.group_type != "share")
            .collect();
        let names: Vec<String> = listed.iter().map(|g| g.name.clone()).collect();
        let descriptions = self
            .describe_listed(&listed.iter().map(|g| (*g).clone()).collect::<Vec<_>>())
            .await?;
        // Built up front so the future stays Send (see groups_lag). Fetch
        // everything each group has committed instead of naming the topic's
        // partitions: with thousands of groups and a 2000-partition topic the
        // named request is 5000 x 2000 entries to encode, decode and keep
        // (28 s and 2 GB on the scale fixture); a group's own commits are
        // few. `rows.retain` below narrows to the topic.
        let fetches: Vec<_> = names
            .iter()
            .map(|g| self.fetch_committed(g, None))
            .collect();
        let committed: Vec<_> = stream::iter(fetches)
            .buffered(FETCH_CONCURRENCY)
            .collect()
            .await;
        let ends = self.partition_ends(partitions.iter()).await?;
        let mut groups = Vec::new();
        for ((name, description), committed) in names.iter().zip(descriptions).zip(committed) {
            let committed = match committed {
                Ok(c) => c,
                Err(e) => {
                    failures.push(format!("group {name}: {e}"));
                    continue;
                }
            };
            let (state, assigned) = match &description {
                Ok(d) => (Some(d.state.clone()), d.assigned()),
                Err(_) => (None, BTreeMap::new()),
            };
            let mut rows = lag_rows(&committed, &assigned);
            rows.retain(|(t, _), _| t == topic);
            let committed_partitions = rows
                .values()
                .filter(|r| matches!(r.committed, Ok(Some(_))))
                .count();
            let members: BTreeSet<&String> =
                rows.values().filter_map(|r| r.member.as_ref()).collect();
            let members = members.len();
            if committed_partitions == 0 && members == 0 {
                continue;
            }
            let lag = build_lag(name, basis, rows, &ends);
            groups.push(TopicGroupLag {
                group: name.clone(),
                state,
                members,
                committed_partitions,
                lag: lag.total_lag,
                partitions: lag.partitions,
            });
        }
        Ok(TopicLag {
            topic: topic.to_string(),
            basis,
            groups,
            failures,
        })
    }

    /// Resolves `targets` into a commit plan. Fails when the group has active
    /// members (Kafka only accepts admin commits for empty groups, and joining
    /// the group to commit would rebalance its consumers: audit G1), or when a
    /// partition doesn't exist.
    pub async fn plan_offset_commit(
        &self,
        group: &str,
        targets: &[(String, i32, OffsetTarget)],
    ) -> Result<OffsetPlan> {
        if targets.is_empty() {
            return Err(Error::Config("no partitions to commit".into()));
        }
        reject_duplicate_targets(targets)?;
        let state = self.empty_group_state(group).await?;
        self.validate_partitions(targets.iter().map(|(t, p, _)| (t.as_str(), *p)))
            .await?;
        let tps: Vec<Tp> = targets.iter().map(|(t, p, _)| (t.clone(), *p)).collect();
        let committed = if state.is_some() {
            self.fetch_committed(group, Some(&tps)).await?
        } else {
            HashMap::new()
        };
        let ends = self.partition_ends(tps.iter()).await?;
        // Timestamp lookups go through offsets_for_timestamp, which answers
        // "past the end" itself instead of retrying until the deadline (krafka
        // treats it as retriable) and resolves it to the end offset (audit G3).
        let mut by_time: HashMap<Tp, Result<i64>> = HashMap::new();
        let mut groups: BTreeMap<(String, i64), Vec<i32>> = BTreeMap::new();
        for (t, p, target) in targets {
            if let OffsetTarget::Timestamp(ms) = target {
                groups.entry((t.clone(), *ms)).or_default().push(*p);
            }
        }
        for ((topic, ms), partitions) in groups {
            for (p, r) in self.offsets_for_timestamp(&topic, &partitions, ms).await? {
                by_time.insert((topic.clone(), p), r);
            }
        }

        let mut offsets = Vec::with_capacity(targets.len());
        for (topic, partition, target) in targets {
            let key = (topic.clone(), *partition);
            let current = match committed.get(&key) {
                Some(Ok(c)) => c.offset,
                Some(Err(e)) => return Err(e.clone()),
                None => None,
            };
            let end = ends.get(&key).ok_or_else(|| no_answer(&key))?;
            let log_start = end.log_start.clone()?;
            let hwm = end.high_watermark.clone()?;
            let at_time = match by_time.remove(&key) {
                Some(Err(e)) => return Err(e),
                Some(Ok(offset)) => Some(Some(offset)),
                None => None,
            };
            let (new, clamped) = resolve(*target, current, log_start, hwm, at_time)
                .map_err(|why| Error::Config(format!("{topic}/{partition}: {why}")))?;
            offsets.push(PlannedOffset {
                topic: topic.clone(),
                partition: *partition,
                target: *target,
                current,
                new,
                delta: current.map(|c| new - c),
                log_start,
                end: hwm,
                clamped,
            });
        }
        offsets.sort_by(|a, b| (&a.topic, a.partition).cmp(&(&b.topic, b.partition)));
        Ok(OffsetPlan {
            group: group.to_string(),
            state,
            offsets,
        })
    }

    /// Commits a plan with an admin OffsetCommit (generation -1, no member),
    /// the way Kafka's own tooling does; the group is never joined (audit
    /// G1). Re-checks that the group is still empty.
    pub async fn apply_offset_commit(&self, plan: &OffsetPlan) -> Result<Vec<PartitionOutcome>> {
        self.empty_group_state(&plan.group).await?;
        let res = self
            .admin
            .alter_consumer_group_offsets(
                plan.group.clone(),
                plan.offsets
                    .iter()
                    .map(|o| (TopicPartition::new(o.topic.clone(), o.partition), o.new)),
                Default::default(),
            )
            .await
            .map_err(Error::from_krafka)?;
        Ok(outcomes(
            plan.offsets.iter().map(|o| (o.topic.clone(), o.partition)),
            res,
        ))
    }

    /// Deletes committed offsets (OffsetDelete). Kafka refuses partitions of
    /// topics the group is subscribed to (`GROUP_SUBSCRIBED_TO_TOPIC`).
    pub async fn delete_committed_offsets(
        &self,
        group: &str,
        partitions: &[(String, i32)],
    ) -> Result<Vec<PartitionOutcome>> {
        let res = self
            .admin
            .delete_consumer_group_offsets(
                group,
                partitions.iter().map(krafka_tp),
                Default::default(),
            )
            .await
            .map_err(|e| group_error(group, e))?;
        Ok(outcomes(partitions.iter().cloned(), res))
    }

    // -- helpers ------------------------------------------------------------

    /// `Some(state)` for an existing empty group, `None` for a group that
    /// doesn't exist; an error when the group has members.
    async fn empty_group_state(&self, group: &str) -> Result<Option<String>> {
        match self.describe_group(group).await {
            Ok(d) if d.is_empty() => Ok(Some(d.state)),
            Ok(d) => Err(Error::Broker {
                code: ErrorCode::NonEmptyGroup.to_i16(),
                name: "NON_EMPTY_GROUP".into(),
                message: format!(
                    "group {group} has {} active member{} (state {}); offsets can only be \
                     changed while the group is empty. Stop its consumers first",
                    d.members.len(),
                    if d.members.len() == 1 { "" } else { "s" },
                    d.state
                ),
            }),
            Err(Error::GroupNotFound(_)) => Ok(None),
            Err(e) => Err(e),
        }
    }

    /// Fails with a clear message when a topic or partition doesn't exist.
    pub async fn validate_partitions<'a>(
        &self,
        tps: impl Iterator<Item = (&'a str, i32)>,
    ) -> Result<()> {
        let mut by_topic: BTreeMap<&str, Vec<i32>> = BTreeMap::new();
        for (t, p) in tps {
            by_topic.entry(t).or_default().push(p);
        }
        let names: Vec<&str> = by_topic.keys().copied().collect();
        let counts = self.partition_counts(&names).await?;
        for ((topic, partitions), count) in by_topic.into_iter().zip(counts) {
            let count = count?;
            if let Some(bad) = partitions.iter().find(|&&p| p < 0 || p >= count) {
                return Err(Error::Config(format!(
                    "topic {topic} has {count} partition{} (0..{}); partition {bad} does not exist",
                    if count == 1 { "" } else { "s" },
                    count - 1
                )));
            }
        }
        Ok(())
    }

    /// Partition count, with unknown topics as `TopicNotFound`.
    async fn partitions_of(&self, topic: &str) -> Result<i32> {
        self.partition_count(topic)
            .await
            .map_err(|e| match e.kafka_code() {
                Some(c) if c == ErrorCode::UnknownTopicOrPartition.to_i16() => {
                    Error::TopicNotFound(topic.to_string())
                }
                _ => e,
            })
    }

    async fn fetch_committed(&self, group: &str, partitions: Option<&[Tp]>) -> Result<Committed> {
        let mut options = ListConsumerGroupOffsetsOptions::default();
        if let Some(p) = partitions {
            options = options.partitions(p.iter().map(krafka_tp).collect());
        }
        let fetched = self
            .admin
            .list_consumer_group_offsets(group, options)
            .await
            .map_err(|e| group_error(group, e))?;
        Ok(fetched
            .into_iter()
            .map(|(tp, r)| {
                let commit = r.map_err(Error::from_krafka).map(|o: GroupOffset| Commit {
                    offset: o.offset,
                    metadata: o.metadata.filter(|m| !m.is_empty()),
                });
                (kaf_tp(&tp), commit)
            })
            .collect())
    }

    /// Log start, high watermark and last stable offset, fetched concurrently.
    async fn partition_ends<'a>(
        &self,
        tps: impl Iterator<Item = &'a Tp>,
    ) -> Result<HashMap<Tp, Ends>> {
        // A partition asked for twice would have its answer consumed by the
        // first lookup and fail the second (F52).
        let tps: Vec<TopicPartition> = tps
            .collect::<BTreeSet<_>>()
            .into_iter()
            .map(krafka_tp)
            .collect();
        if tps.is_empty() {
            return Ok(HashMap::new());
        }
        let specs = |spec: OffsetSpec| tps.iter().map(move |tp| (tp.clone(), spec));
        let (earliest, hwm, lso) = futures::future::join3(
            self.admin
                .list_offsets(specs(OffsetSpec::Earliest), ListOffsetsOptions::default()),
            self.admin
                .list_offsets(specs(OffsetSpec::Latest), ListOffsetsOptions::default()),
            self.admin.list_offsets(
                specs(OffsetSpec::Latest),
                ListOffsetsOptions::default().read_committed(true),
            ),
        )
        .await;
        let (mut earliest, mut hwm, mut lso) = (
            earliest.map_err(Error::from_krafka)?,
            hwm.map_err(Error::from_krafka)?,
            lso.map_err(Error::from_krafka)?,
        );
        let pick = |m: &mut HashMap<TopicPartition, krafka::Result<ListedOffset>>,
                    tp: &TopicPartition| match m.remove(tp) {
            Some(Ok(o)) => Ok(o.offset),
            Some(Err(e)) => Err(Error::from_krafka(e)),
            None => Err(no_answer(&kaf_tp(tp))),
        };
        Ok(tps
            .iter()
            .map(|tp| {
                (
                    kaf_tp(tp),
                    Ends {
                        log_start: pick(&mut earliest, tp),
                        high_watermark: pick(&mut hwm, tp),
                        last_stable: pick(&mut lso, tp),
                    },
                )
            })
            .collect())
    }
}

/// A partition may be targeted once: two targets for it would be ambiguous
/// (`-t t -t t`, or `--offset-map '{"0":5,"00":6}'`).
fn reject_duplicate_targets(targets: &[(String, i32, OffsetTarget)]) -> Result<()> {
    let mut seen = BTreeSet::new();
    for (t, p, _) in targets {
        if !seen.insert((t.as_str(), *p)) {
            return Err(Error::Config(format!(
                "partition {t}/{p} is listed more than once; give each partition one target"
            )));
        }
    }
    Ok(())
}

fn no_answer((t, p): &Tp) -> Error {
    Error::Other(format!("no offsets returned for {t}/{p}"))
}

/// Maps group-level Kafka errors to kaf errors.
fn no_group_answer(group: &str) -> Error {
    Error::Other(format!("no answer for group {group}"))
}

fn share_description(d: krafka::admin::ShareGroupDescription) -> GroupDescription {
    GroupDescription {
        name: d.group_id,
        state: d.group_state,
        group_type: "share".into(),
        protocol_type: None,
        assignor: Some(d.assignor_name).filter(|a| !a.is_empty()),
        group_epoch: Some(d.group_epoch),
        streams: None,
        members: d
            .members
            .into_iter()
            .map(|m| GroupMember {
                member_id: m.member_id,
                instance_id: None,
                client_id: m.client_id,
                client_host: m.client_host,
                rack: m.rack_id,
                subscribed_topics: Some(m.subscribed_topic_names),
                assignment: Some(
                    m.assignment
                        .into_iter()
                        .map(|a| TopicPartitions {
                            topic: a.topic_name,
                            partitions: a.partitions,
                        })
                        .collect(),
                ),
            })
            .collect(),
    }
}

fn streams_description(d: krafka::admin::DescribedStreamsGroup) -> GroupDescription {
    let tasks = |ids: Vec<krafka::admin::StreamsTaskIds>| -> Vec<String> {
        ids.into_iter()
            .flat_map(|t| {
                let id = t.subtopology_id;
                t.partitions.into_iter().map(move |p| format!("{id}_{p}"))
            })
            .collect()
    };
    let topology = d.topology;
    let info = StreamsInfo {
        topology_epoch: topology.as_ref().map(|t| t.epoch),
        subtopologies: topology
            .and_then(|t| t.subtopologies)
            .unwrap_or_default()
            .into_iter()
            .map(|s| StreamsSubtopology {
                id: s.subtopology_id,
                source_topics: s.source_topics,
            })
            .collect(),
        members: d
            .members
            .iter()
            .map(|m| StreamsMemberTasks {
                member_id: m.member_id.clone(),
                process_id: m.process_id.clone(),
                active: tasks(m.assignment.active_tasks.clone()),
                standby: tasks(m.assignment.standby_tasks.clone()),
                warmup: tasks(m.assignment.warmup_tasks.clone()),
            })
            .collect(),
    };
    GroupDescription {
        name: d.group_id,
        state: d.group_state,
        group_type: "streams".into(),
        protocol_type: None,
        assignor: None,
        group_epoch: Some(d.group_epoch),
        streams: Some(info),
        members: d
            .members
            .into_iter()
            .map(|m| GroupMember {
                member_id: m.member_id,
                instance_id: m.instance_id,
                client_id: m.client_id,
                client_host: m.client_host,
                rack: m.rack_id,
                subscribed_topics: None,
                // Streams assigns tasks, not partitions; see `streams`.
                assignment: None,
            })
            .collect(),
    }
}

fn group_error(group: &str, e: KrafkaError) -> Error {
    match e {
        KrafkaError::Broker {
            code: ErrorCode::GroupIdNotFound,
            ..
        } => Error::GroupNotFound(group.to_string()),
        e => Error::from_krafka(e),
    }
}

fn outcomes(
    requested: impl Iterator<Item = Tp>,
    mut res: HashMap<TopicPartition, krafka::Result<()>>,
) -> Vec<PartitionOutcome> {
    let mut out: Vec<PartitionOutcome> = requested
        .map(|(topic, partition)| {
            let error = match res.remove(&TopicPartition::new(topic.clone(), partition)) {
                Some(Ok(())) => None,
                Some(Err(e)) => Some(Error::from_krafka(e).to_string()),
                None => Some("the broker did not answer for this partition".to_string()),
            };
            PartitionOutcome {
                topic,
                partition,
                error,
            }
        })
        .collect();
    out.sort_by(|a, b| (&a.topic, a.partition).cmp(&(&b.topic, b.partition)));
    out
}

fn description(d: ConsumerGroupDescription) -> GroupDescription {
    GroupDescription {
        name: d.group_id,
        state: d.state,
        group_type: d.group_type.to_string(),
        protocol_type: d.protocol_type.filter(|p| !p.is_empty()),
        assignor: d.assignor.filter(|a| !a.is_empty()),
        group_epoch: d.group_epoch,
        streams: None,
        members: d
            .members
            .into_iter()
            .map(|m| GroupMember {
                member_id: m.member_id,
                instance_id: m.instance_id,
                client_id: m.client_id,
                client_host: m.client_host,
                rack: m.rack_id,
                subscribed_topics: m.subscribed_topic_names,
                assignment: m.assignment.map(|a| {
                    let mut by_topic: BTreeMap<String, Vec<i32>> = BTreeMap::new();
                    for tpa in a {
                        by_topic
                            .entry(tpa.topic_name)
                            .or_default()
                            .extend(tpa.partitions);
                    }
                    by_topic
                        .into_iter()
                        .map(|(topic, mut partitions)| {
                            partitions.sort_unstable();
                            partitions.dedup();
                            TopicPartitions { topic, partitions }
                        })
                        .collect()
                }),
            })
            .collect(),
    }
}

// ---------------------------------------------------------------------------
// Pure logic

/// Start, high watermark and last stable offset of one partition.
#[derive(Clone, Debug)]
struct Ends {
    log_start: Result<i64>,
    high_watermark: Result<i64>,
    last_stable: Result<i64>,
}

/// A committed offset as fetched, before end offsets are known.
#[derive(Clone, Debug)]
struct Commit {
    /// `None` = nothing committed.
    offset: Option<i64>,
    metadata: Option<String>,
}

/// Committed offsets of one group, per partition.
type Committed = HashMap<Tp, Result<Commit>>;

/// What a group has on one partition, before end offsets are known.
#[derive(Clone, Debug)]
struct Row {
    committed: Result<Option<i64>>,
    metadata: Option<String>,
    member: Option<String>,
}

/// Partitions the group has committed or is assigned (audit G5: assigned but
/// never committed partitions are included).
fn lag_rows(committed: &Committed, assigned: &BTreeMap<Tp, String>) -> BTreeMap<Tp, Row> {
    let mut rows: BTreeMap<Tp, Row> = BTreeMap::new();
    for (tp, c) in committed {
        let (committed, metadata) = match c {
            Ok(c) => (Ok(c.offset), c.metadata.clone()),
            Err(e) => (Err(e.clone()), None),
        };
        // A filtered fetch reports uncommitted partitions too; keep those
        // only when assigned.
        if matches!(committed, Ok(None)) && !assigned.contains_key(tp) {
            continue;
        }
        rows.insert(
            tp.clone(),
            Row {
                committed,
                metadata,
                member: None,
            },
        );
    }
    for (tp, member) in assigned {
        rows.entry(tp.clone())
            .or_insert_with(|| Row {
                committed: Ok(None),
                metadata: None,
                member: None,
            })
            .member = Some(member.clone());
    }
    rows
}

fn build_lag(
    group: &str,
    basis: LagBasis,
    rows: BTreeMap<Tp, Row>,
    ends: &HashMap<Tp, Ends>,
) -> GroupLag {
    let partitions: Vec<PartitionLag> = rows
        .into_iter()
        .map(|(tp, row)| {
            let missing = Err(no_answer(&tp));
            let e = ends.get(&tp);
            let get = |f: fn(&Ends) -> &Result<i64>| e.map_or(&missing, f).clone();
            let (log_start, hwm, lso) = (
                get(|e| &e.log_start),
                get(|e| &e.high_watermark),
                get(|e| &e.last_stable),
            );
            let end = match basis {
                LagBasis::HighWatermark => hwm.clone(),
                // Fall back to the HWM where a broker can't answer read_committed.
                LagBasis::LastStable => lso.clone().or_else(|_| hwm.clone()),
            };
            let lag = match &row.committed {
                Ok(Some(c)) => end.clone().map(|end| (end - c).max(0)),
                Ok(None) => end
                    .clone()
                    .and_then(|end| log_start.clone().map(|s| (end - s).max(0))),
                Err(e) => Err(e.clone()),
            };
            let error = lag.as_ref().err().map(ToString::to_string);
            PartitionLag {
                topic: tp.0,
                partition: tp.1,
                committed: row.committed.unwrap_or(None),
                metadata: row.metadata,
                log_start: log_start.ok(),
                high_watermark: hwm.ok(),
                last_stable: lso.ok(),
                lag: lag.ok(),
                member_id: row.member,
                error,
            }
        })
        .collect();
    GroupLag {
        group: group.to_string(),
        basis,
        total_lag: partitions.iter().filter_map(|p| p.lag).sum(),
        partitions,
    }
}

/// Resolves a target to an offset within [log_start, end]. `at_time` is the
/// ListOffsets answer for timestamp targets: `Some(None)` = no record at or
/// after the timestamp, which means the end offset (audit G3).
fn resolve(
    target: OffsetTarget,
    current: Option<i64>,
    log_start: i64,
    end: i64,
    at_time: Option<Option<i64>>,
) -> std::result::Result<(i64, bool), String> {
    let wanted = match target {
        OffsetTarget::Earliest => log_start,
        OffsetTarget::Latest => end,
        OffsetTarget::Exact(o) => o,
        OffsetTarget::Timestamp(_) => at_time.flatten().unwrap_or(end),
        OffsetTarget::Shift(n) => match current {
            Some(c) => c.saturating_add(n),
            None => {
                return Err(format!(
                    "no committed offset to shift by {n:+}; use an absolute target \
                     (earliest, latest, an offset or a time)"
                ));
            }
        },
    };
    let new = wanted.clamp(log_start, end.max(log_start));
    Ok((new, new != wanted))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ends(start: i64, hwm: i64, lso: i64) -> Ends {
        Ends {
            log_start: Ok(start),
            high_watermark: Ok(hwm),
            last_stable: Ok(lso),
        }
    }

    fn committed(entries: &[(&str, i32, Option<i64>)]) -> Committed {
        entries
            .iter()
            .map(|&(t, p, o)| {
                let c = Commit {
                    offset: o,
                    metadata: None,
                };
                ((t.to_string(), p), Ok(c))
            })
            .collect()
    }

    #[test]
    fn uncommitted_partitions_lag_from_log_start_not_hwm_plus_one() {
        // audit G5: partition 1 is assigned but never committed.
        let c = committed(&[("t", 0, Some(40))]);
        let assigned = BTreeMap::from([(("t".to_string(), 1), "m1".to_string())]);
        let rows = lag_rows(&c, &assigned);
        let e = HashMap::from([
            (("t".to_string(), 0), ends(0, 100, 100)),
            (("t".to_string(), 1), ends(30, 100, 100)),
        ]);
        let lag = build_lag("g", LagBasis::LastStable, rows, &e);
        assert_eq!(lag.partitions.len(), 2);
        assert_eq!(lag.partitions[0].lag, Some(60));
        assert_eq!(lag.partitions[1].committed, None);
        assert_eq!(lag.partitions[1].lag, Some(70));
        assert_eq!(lag.partitions[1].member_id.as_deref(), Some("m1"));
        assert_eq!(lag.total_lag, 130, "total is lag only, never offsets (G7)");
    }

    #[test]
    fn filtered_fetch_drops_unassigned_uncommitted_partitions() {
        let c = committed(&[("t", 0, Some(5)), ("t", 1, None)]);
        let rows = lag_rows(&c, &BTreeMap::new());
        assert_eq!(rows.keys().collect::<Vec<_>>(), vec![&("t".to_string(), 0)]);
    }

    #[test]
    fn lag_basis_lso_vs_hwm() {
        // audit G6: an open transaction holds the LSO below the HWM.
        let c = committed(&[("t", 0, Some(90))]);
        let e = HashMap::from([(("t".to_string(), 0), ends(0, 100, 90))]);
        let lso = build_lag(
            "g",
            LagBasis::LastStable,
            lag_rows(&c, &BTreeMap::new()),
            &e,
        );
        assert_eq!(lso.total_lag, 0);
        assert!(lso.partitions[0].open_transaction());
        let hwm = build_lag(
            "g",
            LagBasis::HighWatermark,
            lag_rows(&c, &BTreeMap::new()),
            &e,
        );
        assert_eq!(hwm.total_lag, 10);
    }

    #[test]
    fn lso_falls_back_to_hwm_and_errors_are_reported() {
        let c = committed(&[("t", 0, Some(1)), ("t", 1, Some(1))]);
        let mut e = HashMap::from([(
            ("t".to_string(), 0),
            Ends {
                log_start: Ok(0),
                high_watermark: Ok(10),
                last_stable: Err(Error::Other("nope".into())),
            },
        )]);
        e.insert(
            ("t".to_string(), 1),
            Ends {
                log_start: Ok(0),
                high_watermark: Err(Error::Other("leader not available".into())),
                last_stable: Err(Error::Other("leader not available".into())),
            },
        );
        let lag = build_lag(
            "g",
            LagBasis::LastStable,
            lag_rows(&c, &BTreeMap::new()),
            &e,
        );
        assert_eq!(lag.partitions[0].lag, Some(9));
        assert_eq!(lag.partitions[1].lag, None);
        assert!(
            lag.partitions[1]
                .error
                .as_deref()
                .unwrap()
                .contains("leader")
        );
        assert_eq!(lag.total_lag, 9);
    }

    #[test]
    fn duplicate_targets_are_rejected_clearly() {
        let t = |p, o| ("t".to_string(), p, OffsetTarget::Exact(o));
        assert!(reject_duplicate_targets(&[t(0, 1), t(1, 1)]).is_ok());
        let err = reject_duplicate_targets(&[t(0, 1), t(1, 1), t(0, 2)]).unwrap_err();
        assert!(
            err.to_string().contains("t/0 is listed more than once"),
            "{err}"
        );
        // Same partition number in another topic is fine.
        let other = ("u".to_string(), 0, OffsetTarget::Latest);
        assert!(reject_duplicate_targets(&[t(0, 1), other]).is_ok());
    }

    #[test]
    fn resolve_targets() {
        use OffsetTarget::*;
        assert_eq!(resolve(Earliest, Some(5), 2, 10, None), Ok((2, false)));
        assert_eq!(resolve(Latest, None, 2, 10, None), Ok((10, false)));
        assert_eq!(resolve(Exact(7), None, 2, 10, None), Ok((7, false)));
        assert_eq!(resolve(Exact(70), None, 2, 10, None), Ok((10, true)));
        assert_eq!(resolve(Exact(0), None, 2, 10, None), Ok((2, true)));
        assert_eq!(resolve(Shift(3), Some(5), 2, 10, None), Ok((8, false)));
        assert_eq!(resolve(Shift(-10), Some(5), 2, 10, None), Ok((2, true)));
        assert!(resolve(Shift(1), None, 2, 10, None).is_err());
        assert_eq!(
            resolve(Timestamp(1), None, 2, 10, Some(Some(4))),
            Ok((4, false))
        );
        // audit G3: timestamp after the last record resolves to the end.
        assert_eq!(
            resolve(Timestamp(1), None, 2, 10, Some(None)),
            Ok((10, false))
        );
    }
}
