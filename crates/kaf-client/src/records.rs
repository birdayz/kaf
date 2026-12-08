//! Reading records (RFC 0002 "Consume / produce / query", audit C1-C5).
//!
//! Two modes:
//!
//! - **No group** (the default): partitions are assigned directly and never
//!   join a consumer group, so production consumers are never rebalanced
//!   (audit C5).
//! - **Group** (`kaf consume -g`): a real group member; offsets are committed
//!   only when asked to.
//!
//! Without `follow`, the end offset of every partition (high watermark, or the
//! last stable offset with `read_committed`) is snapshotted at start. A
//! partition is done when its *position* reaches that offset, not when a
//! particular record is seen, so logs ending in transaction markers, aborted
//! batches or compacted gaps terminate (audit C1).

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use bytes::Bytes;
use krafka::admin::{
    DescribeConsumerGroupsOptions, ListOffsetsOptions, OffsetSpec as AdminOffsetSpec,
    TopicPartition,
};
use krafka::consumer::{
    AutoOffsetReset, Consumer, ConsumerRecord, IsolationLevel, OffsetAndMetadata,
};
use serde::Serialize;

use crate::{Client, Error, Result};

/// A record header. Kafka allows duplicate keys and null values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Header {
    pub key: String,
    pub value: Option<Bytes>,
}

impl Header {
    pub fn new(key: impl Into<String>, value: Option<Bytes>) -> Self {
        Self {
            key: key.into(),
            value,
        }
    }
}

/// Whether a timestamp was set by the producer or by the broker.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TimestampType {
    #[default]
    Create,
    LogAppend,
}

/// A record read from Kafka, bytes untouched.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ConsumedRecord {
    pub topic: String,
    pub partition: i32,
    pub offset: i64,
    /// Milliseconds since the Unix epoch.
    pub timestamp: i64,
    pub timestamp_type: TimestampType,
    pub headers: Vec<Header>,
    /// `None` is a null key, `Some(empty)` an empty one.
    pub key: Option<Bytes>,
    /// `None` is a null value (tombstone), `Some(empty)` an empty one.
    pub value: Option<Bytes>,
}

impl ConsumedRecord {
    fn from_krafka(r: ConsumerRecord) -> Self {
        Self {
            topic: r.topic.to_string(),
            partition: r.partition,
            offset: r.offset,
            timestamp: r.timestamp,
            timestamp_type: match r.timestamp_type {
                krafka::TimestampType::LogAppendTime => TimestampType::LogAppend,
                _ => TimestampType::Create,
            },
            headers: r
                .headers
                .into_iter()
                .map(|(key, value)| Header { key, value })
                .collect(),
            key: r.key,
            value: r.value,
        }
    }
}

/// Where a partition starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StartOffset {
    /// Log start (kaf 0.2 `oldest`).
    Earliest,
    /// End of the log: only new records (kaf 0.2 `newest`).
    Latest,
    /// An absolute offset, clamped to the partition's `[low, end]`.
    Offset(i64),
    /// The first record at or after this time (milliseconds since the epoch);
    /// the end of the log when no record is that new.
    Timestamp(i64),
    /// The last N offsets of each partition (`--tail`). With compaction or
    /// transactions this yields fewer than N records (audit C6).
    Tail(i64),
}

/// What to read without a group.
#[derive(Clone, Debug)]
pub struct ConsumeOptions {
    pub topic: String,
    /// Partitions to read; `None` reads all.
    pub partitions: Option<Vec<i32>>,
    pub start: StartOffset,
    /// Keep reading new records instead of stopping at the end snapshot.
    pub follow: bool,
    /// Skip aborted transactions; the end snapshot is the last stable offset.
    pub read_committed: bool,
}

/// What to read as a member of a consumer group.
#[derive(Clone, Debug)]
pub struct GroupConsumeOptions {
    pub group: String,
    pub topic: String,
    /// Where partitions without a committed offset start: `Earliest` or
    /// `Latest`.
    pub reset: StartOffset,
    pub follow: bool,
    pub read_committed: bool,
}

/// Offsets of one partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct PartitionOffsets {
    pub partition: i32,
    /// Log start offset.
    pub low: i64,
    /// High watermark, or the last stable offset with read_committed.
    pub high: i64,
}

/// The read plan of one partition, as resolved at start.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub struct PartitionRange {
    pub partition: i32,
    pub low: i64,
    /// First offset to read (`None` for group members: the committed offset).
    pub start: Option<i64>,
    /// End snapshot; `None` when following.
    pub end: Option<i64>,
}

#[derive(Debug)]
struct PartitionState {
    end: Option<i64>,
    done: bool,
}

/// Records of one topic, in batches. Not following, it ends (`Ok(None)`)
/// once every partition reached its end snapshot.
pub struct RecordStream {
    consumer: Consumer,
    topic: String,
    partitions: BTreeMap<i32, PartitionState>,
    ranges: Vec<PartitionRange>,
    follow: bool,
    group: Option<String>,
    poll_timeout: Duration,
}

const POLL_TIMEOUT: Duration = Duration::from_millis(500);

impl Client {
    /// Low and high (or last stable, with `read_committed`) offsets of
    /// `partitions` of `topic` (all partitions when `None`), by partition.
    pub async fn partition_offsets(
        &self,
        topic: &str,
        partitions: Option<&[i32]>,
        read_committed: bool,
    ) -> Result<Vec<PartitionOffsets>> {
        let count = self.partition_count(topic).await?;
        let wanted: Vec<i32> = match partitions {
            Some(ps) => {
                if let Some(bad) = ps.iter().find(|&&p| p < 0 || p >= count) {
                    return Err(Error::Config(format!(
                        "partition {bad} does not exist: {topic} has {count} partitions (0..{})",
                        count - 1
                    )));
                }
                let mut ps = ps.to_vec();
                ps.sort_unstable();
                ps.dedup();
                ps
            }
            None => (0..count).collect(),
        };
        let lows = self
            .list_offsets_isolated(topic, &wanted, AdminOffsetSpec::Earliest, false)
            .await?;
        let highs = self
            .list_offsets_isolated(topic, &wanted, AdminOffsetSpec::Latest, read_committed)
            .await?;
        Ok(wanted
            .iter()
            .map(|&p| PartitionOffsets {
                partition: p,
                low: lows.get(&p).copied().unwrap_or(0),
                high: highs.get(&p).copied().unwrap_or(0),
            })
            .collect())
    }

    /// ListOffsets with an isolation level (LSO as "latest" with read_committed).
    async fn list_offsets_isolated(
        &self,
        topic: &str,
        partitions: &[i32],
        spec: AdminOffsetSpec,
        read_committed: bool,
    ) -> Result<HashMap<i32, i64>> {
        let listed = self
            .admin
            .list_offsets(
                partitions
                    .iter()
                    .map(|&p| (TopicPartition::new(topic, p), spec)),
                ListOffsetsOptions::default().read_committed(read_committed),
            )
            .await
            .map_err(Error::from_krafka)?;
        let mut out = HashMap::with_capacity(listed.len());
        for (tp, result) in listed {
            let offset = result.map_err(Error::from_krafka)?.offset;
            out.insert(tp.partition, offset);
        }
        Ok(out)
    }

    /// Reads `opts.topic` without joining a group.
    pub async fn consume(&self, opts: &ConsumeOptions) -> Result<RecordStream> {
        let ranges = self.plan_consume(opts).await?;
        self.open_stream(&opts.topic, ranges, opts.follow, opts.read_committed)
            .await
    }

    /// Resolves where each partition starts and ends for `opts` (offsets,
    /// timestamps, tails, end snapshots) without reading anything. The record
    /// cache serves what it has of these ranges and fetches the rest.
    pub async fn plan_consume(&self, opts: &ConsumeOptions) -> Result<Vec<PartitionRange>> {
        let offsets = self
            .partition_offsets(&opts.topic, opts.partitions.as_deref(), opts.read_committed)
            .await?;
        let wanted: Vec<i32> = offsets.iter().map(|o| o.partition).collect();
        let at_time = match opts.start {
            StartOffset::Timestamp(ts) => Some(
                self.offsets_for_timestamp(&opts.topic, &wanted, ts)
                    .await?
                    .into_iter()
                    .map(|(p, r)| r.map(|o| (p, o)))
                    .collect::<Result<HashMap<i32, i64>>>()?,
            ),
            _ => None,
        };

        let mut ranges = Vec::with_capacity(offsets.len());
        for o in &offsets {
            let start = match opts.start {
                StartOffset::Earliest => o.low,
                StartOffset::Latest => o.high,
                StartOffset::Offset(n) => n.clamp(o.low, o.high.max(o.low)),
                // -1: no record that new, so start at the end (audit G3).
                StartOffset::Timestamp(_) => at_time
                    .as_ref()
                    .and_then(|m| m.get(&o.partition))
                    .copied()
                    .filter(|&off| off >= 0)
                    .map_or(o.high, |off| off.min(o.high)),
                StartOffset::Tail(n) => o.high.saturating_sub(n.max(0)).max(o.low),
            };
            ranges.push(PartitionRange {
                partition: o.partition,
                low: o.low,
                start: Some(start),
                end: (!opts.follow).then_some(o.high),
            });
        }
        Ok(ranges)
    }

    /// Reads explicit `[start, end)` offset ranges of `topic` without a
    /// group (`group peek`). Ranges are clamped to each partition's log and
    /// to the end snapshot, so a range past the end terminates (audit C3).
    pub async fn consume_ranges(
        &self,
        topic: &str,
        wanted: &[(i32, i64, i64)],
        read_committed: bool,
    ) -> Result<RecordStream> {
        let partitions: Vec<i32> = wanted.iter().map(|w| w.0).collect();
        let offsets = self
            .partition_offsets(topic, Some(&partitions), read_committed)
            .await?;
        let mut ranges = Vec::with_capacity(offsets.len());
        for o in &offsets {
            let Some(&(_, start, end)) = wanted.iter().find(|w| w.0 == o.partition) else {
                continue;
            };
            let high = o.high.max(o.low);
            ranges.push(PartitionRange {
                partition: o.partition,
                low: o.low,
                start: Some(start.clamp(o.low, high)),
                end: Some(end.clamp(o.low, high)),
            });
        }
        self.open_stream(topic, ranges, false, read_committed).await
    }

    /// Opens a group-less stream over resolved `ranges` (see
    /// [`plan_consume`](Self::plan_consume)).
    pub async fn open_stream(
        &self,
        topic: &str,
        ranges: Vec<PartitionRange>,
        follow: bool,
        read_committed: bool,
    ) -> Result<RecordStream> {
        let consumer = self
            .kafka
            .consumer_without_group()
            .auto_offset_reset(AutoOffsetReset::Earliest)
            .isolation_level(isolation(read_committed))
            .build()
            .await
            .map_err(Error::from_krafka)?;

        let mut partitions = BTreeMap::new();
        let mut assign = Vec::new();
        for r in &ranges {
            // Nothing to read below the snapshot: done without fetching (C1).
            let done = matches!((r.start, r.end), (Some(s), Some(e)) if s >= e);
            partitions.insert(r.partition, PartitionState { end: r.end, done });
            if !done {
                assign.push(r.partition);
            }
        }
        if !assign.is_empty() {
            consumer
                .assign(topic, assign.clone())
                .await
                .map_err(Error::from_krafka)?;
            for r in ranges.iter().filter(|r| assign.contains(&r.partition)) {
                if let Some(start) = r.start {
                    consumer
                        .seek(topic, r.partition, start)
                        .await
                        .map_err(Error::from_krafka)?;
                }
            }
        }
        Ok(RecordStream {
            consumer,
            topic: topic.to_string(),
            partitions,
            ranges,
            follow,
            group: None,
            poll_timeout: POLL_TIMEOUT,
        })
    }

    /// Number of members currently in `group` (0 for an unknown or empty
    /// group). Used to refuse joining a live group by accident (audit C5).
    pub async fn group_member_count(&self, group: &str) -> Result<usize> {
        let mut described = self
            .admin
            .describe_consumer_groups([group], DescribeConsumerGroupsOptions::default())
            .await
            .map_err(Error::from_krafka)?;
        match described.remove(group) {
            Some(Ok(g)) => Ok(g.members.len()),
            Some(Err(e)) => match Error::from_krafka(e) {
                // GROUP_ID_NOT_FOUND: nobody is in it.
                Error::Broker { code: 69, .. } => Ok(0),
                e => Err(e),
            },
            None => Ok(0),
        }
    }

    /// Reads `opts.topic` as a member of `opts.group`. Offsets are never
    /// committed automatically; see [`RecordStream::commit`].
    pub async fn consume_group(&self, opts: &GroupConsumeOptions) -> Result<RecordStream> {
        let offsets = self
            .partition_offsets(&opts.topic, None, opts.read_committed)
            .await?;
        let reset = match opts.reset {
            StartOffset::Earliest => AutoOffsetReset::Earliest,
            StartOffset::Latest => AutoOffsetReset::Latest,
            other => {
                return Err(Error::Config(format!(
                    "a group member starts at its committed offsets; {other:?} is not supported with a group"
                )));
            }
        };
        let consumer = self
            .kafka
            .consumer(opts.group.clone())
            .auto_offset_reset(reset)
            .enable_auto_commit(false)
            .isolation_level(isolation(opts.read_committed))
            .build()
            .await
            .map_err(Error::from_krafka)?;
        consumer
            .subscribe([opts.topic.as_str()])
            .await
            .map_err(Error::from_krafka)?;
        let ranges: Vec<PartitionRange> = offsets
            .iter()
            .map(|o| PartitionRange {
                partition: o.partition,
                low: o.low,
                start: None,
                end: (!opts.follow).then_some(o.high),
            })
            .collect();
        let partitions = ranges
            .iter()
            .map(|r| {
                (
                    r.partition,
                    PartitionState {
                        end: r.end,
                        done: false,
                    },
                )
            })
            .collect();
        Ok(RecordStream {
            consumer,
            topic: opts.topic.clone(),
            partitions,
            ranges,
            follow: opts.follow,
            group: Some(opts.group.clone()),
            poll_timeout: POLL_TIMEOUT,
        })
    }
}

fn isolation(read_committed: bool) -> IsolationLevel {
    if read_committed {
        IsolationLevel::ReadCommitted
    } else {
        IsolationLevel::ReadUncommitted
    }
}

impl RecordStream {
    /// The read plan resolved at start, by partition.
    pub fn ranges(&self) -> &[PartitionRange] {
        &self.ranges
    }

    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// The next offset the stream will read, per assigned partition. After a
    /// batch, `[previous position, position)` is exactly what the broker
    /// answered for that partition, including offsets without a record
    /// (compaction gaps, transaction markers, aborted batches), which is what
    /// the record cache marks as covered (RFC 0010 "Extents").
    pub async fn positions(&self) -> BTreeMap<i32, i64> {
        let mut out = BTreeMap::new();
        let assigned: std::collections::HashSet<i32> = self
            .consumer
            .assignment()
            .await
            .get(&self.topic)
            .map(|ps| ps.iter().copied().collect())
            .unwrap_or_default();
        for &p in self.partitions.keys().filter(|p| assigned.contains(p)) {
            if let Some(pos) = self.consumer.position(&self.topic, p).await {
                out.insert(p, pos);
            }
        }
        out
    }

    /// The next batch of records in offset order per partition; may be
    /// empty while waiting. `Ok(None)` once every partition is done (never
    /// when following).
    pub async fn next_batch(&mut self) -> Result<Option<Vec<ConsumedRecord>>> {
        Ok(self
            .next_batch_with_epochs()
            .await?
            .map(|b| b.into_iter().map(|(r, _)| r).collect()))
    }

    /// Like [`next_batch`](Self::next_batch), with each record's leader
    /// epoch (what the record cache stores for truncation checks, RFC 0010);
    /// `None` for old message formats.
    pub async fn next_batch_with_epochs(
        &mut self,
    ) -> Result<Option<Vec<(ConsumedRecord, Option<i32>)>>> {
        if self.is_finished().await {
            return Ok(None);
        }
        let polled = self
            .consumer
            .poll(self.poll_timeout)
            .await
            .map_err(Error::from_krafka)?;
        let mut out = Vec::with_capacity(polled.len());
        for r in polled {
            let state = self.partitions.get(&r.partition);
            let keep = match state {
                Some(s) => !s.done && s.end.is_none_or(|end| r.offset < end),
                None => self.follow,
            };
            if keep {
                let epoch = r.leader_epoch.filter(|&e| e >= 0);
                out.push((ConsumedRecord::from_krafka(r), epoch));
            }
        }
        self.update_done().await;
        Ok(Some(out))
    }

    /// Stops reading `partition` (e.g. its per-partition limit is reached).
    pub async fn finish_partition(&mut self, partition: i32) {
        if let Some(s) = self.partitions.get_mut(&partition)
            && !s.done
        {
            s.done = true;
            self.consumer.pause(&self.topic, &[partition]).await;
            // A paused partition keeps its fetched-but-undelivered records,
            // and once those fill the engine's buffer cap it stops fetching
            // for every partition and polls return at once, empty: a
            // multi-partition `consume -l N` spun at 100% CPU forever.
            // Seeking to the current position drops the buffer.
            if let Some(pos) = self.consumer.position(&self.topic, partition).await {
                let _ = self.consumer.seek(&self.topic, partition, pos).await;
            }
        }
    }

    /// Commits "next offset to read" per partition for the group.
    pub async fn commit(&self, offsets: &[(i32, i64)]) -> Result<()> {
        if self.group.is_none() {
            return Err(Error::Config(
                "offsets can only be committed when consuming with a group".into(),
            ));
        }
        if offsets.is_empty() {
            return Ok(());
        }
        self.consumer
            .commit_offsets(offsets.iter().map(|&(p, o)| {
                (
                    TopicPartition::new(self.topic.clone(), p),
                    OffsetAndMetadata::new(o),
                )
            }))
            .await
            .map_err(Error::from_krafka)
    }

    /// Leaves the group (if any) and releases connections.
    pub async fn close(self) -> Result<()> {
        self.consumer.close().await.map_err(Error::from_krafka)
    }

    async fn is_finished(&self) -> bool {
        if self.group.is_some() {
            // A member is done when every partition it owns is done. Before
            // the first join it owns nothing yet; after it, an empty
            // assignment (another member owns every partition) means there
            // is nothing to read, not something to wait for.
            let joined = self
                .consumer
                .group_metadata()
                .await
                .is_some_and(|m| m.generation_id() > 0);
            if !joined {
                return false;
            }
            let assignment = self.consumer.assignment().await;
            let owned = assignment
                .get(&self.topic)
                .map(Vec::as_slice)
                .unwrap_or(&[]);
            return owned
                .iter()
                .all(|p| self.partitions.get(p).is_none_or(|s| s.done));
        }
        // Following, partitions are only done when finished explicitly
        // (per-partition limits).
        self.partitions.values().all(|s| s.done)
    }

    async fn update_done(&mut self) {
        if self.follow {
            return;
        }
        // One snapshot of the assignment per poll: asking per partition
        // cloned it P times and searched it linearly, O(P^2) per poll
        // (2000 partitions: partition-check took 7 s).
        let assigned: std::collections::HashSet<i32> = self
            .consumer
            .assignment()
            .await
            .get(&self.topic)
            .map(|ps| ps.iter().copied().collect())
            .unwrap_or_default();
        let mut finished = Vec::new();
        for (&p, s) in &self.partitions {
            if s.done {
                continue;
            }
            let Some(end) = s.end else { continue };
            // The position moves past control records and aborted batches,
            // so this terminates where "saw offset end-1" would hang (C1).
            if assigned.contains(&p)
                && let Some(pos) = self.consumer.position(&self.topic, p).await
                && pos >= end
            {
                finished.push(p);
            }
        }
        for p in finished {
            self.finish_partition(p).await;
        }
    }
}
