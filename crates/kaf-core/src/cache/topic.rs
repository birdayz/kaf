//! `CachedTopic`: cache-first access to one topic's records (RFC 0010
//! "Access layer"): reads are served from the local cache, missing ranges are
//! fetched from Kafka in chunks and written through.

use std::collections::HashSet;
use std::ops::Range;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use kaf_cache::{
    FrameView, Isolation, NewHeader, NewRecord, PartitionCache, RecordCache, TimestampKind,
};
use kaf_client::records::{ConsumedRecord, Header, PartitionOffsets, TimestampType};
use kaf_client::{Bytes, Client, Result};

/// Missing ranges are fetched rounded up to this many offsets (RFC 0010
/// "Extents": whole missing sub-ranges, rounded up to fetch-size boundaries).
pub const FETCH_CHUNK: i64 = 2048;
/// A single fetch stops after this many bytes; the caller loops for the rest.
const FETCH_MAX_BYTES: usize = 32 << 20;

/// Counters of what a [`CachedTopic`] served from where.
#[derive(Debug, Default)]
pub struct CacheStats {
    /// Records served from the local cache.
    pub cached_records: AtomicU64,
    /// Records fetched from the broker.
    pub fetched_records: AtomicU64,
    /// Broker fetches started (a stream opened).
    pub broker_fetches: AtomicU64,
    /// Payload bytes fetched from the broker.
    pub fetched_bytes: AtomicU64,
}

impl CacheStats {
    pub fn snapshot(&self) -> StatsSnapshot {
        StatsSnapshot {
            cached_records: self.cached_records.load(Ordering::Relaxed),
            fetched_records: self.fetched_records.load(Ordering::Relaxed),
            broker_fetches: self.broker_fetches.load(Ordering::Relaxed),
            fetched_bytes: self.fetched_bytes.load(Ordering::Relaxed),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StatsSnapshot {
    pub cached_records: u64,
    pub fetched_records: u64,
    pub broker_fetches: u64,
    pub fetched_bytes: u64,
}

impl StatsSnapshot {
    /// Where records read between this snapshot and `later` came from.
    pub fn source_until(&self, later: &StatsSnapshot) -> &'static str {
        if later.broker_fetches > self.broker_fetches {
            "broker"
        } else {
            "cache"
        }
    }
}

/// Cache-first reader of one topic. Cheap to share behind an `Arc`.
pub struct CachedTopic {
    client: Arc<Client>,
    cache: Option<RecordCache>,
    topic: String,
    cluster_id: String,
    topic_id: String,
    partitions: i32,
    read_committed: bool,
    /// `cleanup.policy` includes `compact`: cached ranges may hold records the
    /// broker has since compacted away.
    compacted: bool,
    validated: Mutex<HashSet<i32>>,
    stats: CacheStats,
}

impl std::fmt::Debug for CachedTopic {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CachedTopic")
            .field("topic", &self.topic)
            .field("cached", &self.cache.is_some())
            .finish()
    }
}

impl CachedTopic {
    /// Opens `topic`. `cache` `None` (or a cluster without topic IDs, which
    /// cannot tell a recreated topic from the old one) reads straight from
    /// the broker and never touches the disk.
    pub async fn open(
        client: Arc<Client>,
        cache: Option<RecordCache>,
        topic: &str,
        read_committed: bool,
    ) -> Result<Self> {
        let ident = client.topic_identity(topic).await?;
        let mut cache = cache;
        let (cluster_id, topic_id) = match (&cache, ident.topic_id) {
            (Some(c), Some(id)) => {
                let cluster_id = client.cluster_id().await?;
                // Best effort: usage listings show the topic name.
                let _ = c.touch_topic(&cluster_id, &id, topic, ident.partitions);
                (cluster_id, id)
            }
            _ => {
                cache = None;
                (String::new(), String::new())
            }
        };
        // Unknown (no permission to describe configs) counts as not compacted.
        let compacted = cache.is_some()
            && client.topic_configs(topic).await.is_ok_and(|cfgs| {
                cfgs.iter().any(|c| {
                    c.name == "cleanup.policy"
                        && c.value.as_deref().is_some_and(|v| v.contains("compact"))
                })
            });
        Ok(Self {
            client,
            cache,
            compacted,
            topic: topic.to_string(),
            cluster_id,
            topic_id,
            partitions: ident.partitions,
            read_committed,
            validated: Mutex::new(HashSet::new()),
            stats: CacheStats::default(),
        })
    }

    pub fn topic(&self) -> &str {
        &self.topic
    }

    pub fn client(&self) -> &Arc<Client> {
        &self.client
    }

    pub fn partition_count(&self) -> i32 {
        self.partitions
    }

    /// Whether records are cached on disk (false: pass-through).
    pub fn is_cached(&self) -> bool {
        self.cache.is_some()
    }

    /// Whether the topic is log-compacted (its cache is refetched per session).
    pub fn is_compacted(&self) -> bool {
        self.compacted
    }

    pub fn read_committed(&self) -> bool {
        self.read_committed
    }

    pub fn stats(&self) -> &CacheStats {
        &self.stats
    }

    pub(crate) fn part(&self, partition: i32) -> Option<PartitionCache> {
        let cache = self.cache.as_ref()?;
        let iso = if self.read_committed {
            Isolation::ReadCommitted
        } else {
            Isolation::ReadUncommitted
        };
        cache
            .partition(&self.cluster_id, &self.topic_id, partition, iso)
            .ok()
    }

    /// Live log start and end offsets of every partition.
    pub async fn offsets(&self) -> Result<Vec<PartitionOffsets>> {
        self.client
            .partition_offsets(&self.topic, None, self.read_committed)
            .await
    }

    /// Checks the newest cached leader epoch of `partition` with the broker
    /// (once per session, RFC 0010 "Correctness") and drops the extents past a
    /// log truncation. Anything that cannot be checked is kept: the broker
    /// may not support the API, and the cache never fails a read.
    pub async fn validate(&self, partition: i32) {
        let first = self
            .validated
            .lock()
            .map(|mut v| v.insert(partition))
            .unwrap_or(false);
        if !first {
            return;
        }
        let Some(part) = self.part(partition) else {
            return;
        };
        if self.compacted {
            // Compaction removes records without changing offsets, so cached
            // ranges from earlier sessions cannot be trusted. Re-fetch (once
            // per session); cheaper diffing is future work (RFC 0010).
            let _ = part.forget(0..i64::MAX);
            return;
        }
        let Some(newest) = part.newest_epoch() else {
            return;
        };
        let Ok(answers) = self
            .client
            .epoch_end_offsets(&self.topic, &[(partition, newest.epoch)])
            .await
        else {
            return;
        };
        let Some((_, Ok(end))) = answers.into_iter().next() else {
            return;
        };
        if let Some(cut) = divergence(
            newest.epoch,
            newest.first_offset,
            newest.cached_end,
            end.epoch,
            end.end_offset,
        ) {
            let _ = part.truncate_from(cut);
        }
    }

    /// Records of `partition` in `range`, from the cache where possible,
    /// otherwise fetched (and cached). Offsets below the log start are only
    /// returned when cached (the caller marks them "deleted from broker").
    pub async fn read(
        &self,
        partition: i32,
        range: Range<i64>,
        bounds: &PartitionOffsets,
    ) -> Result<Vec<ConsumedRecord>> {
        self.validate(partition).await;
        let part = self.part(partition);
        let end = range.end.min(bounds.high);
        let mut cursor = range.start;
        let mut out = Vec::new();
        // Set when the cache cannot be repaired: the rest comes from the broker.
        let mut bypass = false;
        while cursor < end {
            if let (Some(part), false) = (&part, bypass) {
                let covered = part.extents();
                if let Some(e) = covered.containing(cursor) {
                    let to = e.end.min(end);
                    let mut it = part.range(cursor..to);
                    let mut recs: Vec<ConsumedRecord> = it
                        .by_ref()
                        .map(|r| to_consumed(&self.topic, partition, &r.view()))
                        .collect();
                    let lost = it.unavailable().to_vec();
                    if let Some(first) = lost.first() {
                        // Covered but unreadable (a segment vanished, a torn
                        // or corrupt tail): serve what precedes it, forget
                        // the rest so it is fetched from the broker (and
                        // written back) below, never skipped.
                        recs.retain(|r| r.offset < first.start);
                        cursor = first.start.max(cursor);
                        bypass = !forget_all(part, &lost);
                    } else {
                        cursor = to;
                    }
                    self.stats
                        .cached_records
                        .fetch_add(recs.len() as u64, Ordering::Relaxed);
                    out.extend(recs);
                    continue;
                }
                // Missing: up to the next covered offset, or the end.
                let next_covered = covered.iter().map(|e| e.start).find(|&s| s > cursor);
                // Below the log start there is nothing to fetch.
                if cursor < bounds.low {
                    cursor = next_covered.unwrap_or(end).min(bounds.low).max(cursor + 1);
                    continue;
                }
                let miss_end = next_covered.unwrap_or(end).min(end);
                let fetch_end = round_up(miss_end, FETCH_CHUNK)
                    .min(bounds.high)
                    .min(next_covered.unwrap_or(i64::MAX));
                let (recs, to) = self.fetch(partition, cursor, fetch_end).await?;
                out.extend(recs.into_iter().filter(|r| r.offset < end));
                if to <= cursor {
                    break;
                }
                cursor = to.min(end);
            } else {
                let from = cursor.max(bounds.low);
                if from >= end {
                    break;
                }
                let (recs, to) = self.fetch(partition, from, end).await?;
                out.extend(recs);
                if to <= from {
                    break;
                }
                cursor = to;
            }
        }
        Ok(out)
    }

    /// Fetches `[from, to)` of `partition` from the broker, writing what
    /// arrives through to the cache. Returns the records and the offset the
    /// fetch reached (`< to` when it stopped at the byte limit or the log end).
    pub(crate) async fn fetch(
        &self,
        partition: i32,
        from: i64,
        to: i64,
    ) -> Result<(Vec<ConsumedRecord>, i64)> {
        self.stats.broker_fetches.fetch_add(1, Ordering::Relaxed);
        let mut stream = self
            .client
            .consume_ranges(&self.topic, &[(partition, from, to)], self.read_committed)
            .await?;
        let part = self.part(partition);
        let mut out = Vec::new();
        let mut reached = from;
        let mut bytes = 0usize;
        loop {
            let Some(batch) = stream.next_batch_with_epochs().await? else {
                break;
            };
            let pos = stream
                .positions()
                .await
                .get(&partition)
                .copied()
                .unwrap_or(to)
                .min(to);
            for (r, _) in &batch {
                bytes += r.key.as_ref().map_or(0, Bytes::len)
                    + r.value.as_ref().map_or(0, Bytes::len)
                    + 32;
            }
            if pos > reached {
                self.write_through(&part, partition, reached..pos, &batch)
                    .await;
                reached = pos;
            }
            out.extend(batch.into_iter().map(|(r, _)| r));
            if reached >= to || bytes >= FETCH_MAX_BYTES {
                break;
            }
        }
        let _ = stream.close().await;
        self.stats
            .fetched_records
            .fetch_add(out.len() as u64, Ordering::Relaxed);
        self.stats
            .fetched_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        Ok((out, reached))
    }

    pub(crate) async fn write_through(
        &self,
        part: &Option<PartitionCache>,
        partition: i32,
        range: Range<i64>,
        batch: &[(ConsumedRecord, Option<i32>)],
    ) {
        let Some(part) = part.clone() else { return };
        let owned: Vec<(ConsumedRecord, Option<i32>)> = batch.to_vec();
        let _ = tokio::task::spawn_blocking(move || {
            let _ = append_records(&part, range, &owned);
        })
        .await;
        let _ = partition;
    }
}

/// Writes the batches of a live (follow) stream through to the cache, so
/// what the TUI tails is browsable later without refetching.
pub struct LiveWriter {
    topic: Arc<CachedTopic>,
    /// Per partition: everything below this offset is already covered.
    covered: std::collections::BTreeMap<i32, i64>,
}

impl LiveWriter {
    /// `starts`: the offset each partition's stream starts at.
    pub fn new(topic: Arc<CachedTopic>, starts: impl IntoIterator<Item = (i32, i64)>) -> Self {
        Self {
            topic,
            covered: starts.into_iter().collect(),
        }
    }

    /// Stores `batch` and extends coverage to `positions` (the stream's next
    /// offset per partition, see `RecordStream::positions`).
    pub async fn push(
        &mut self,
        batch: &[(ConsumedRecord, Option<i32>)],
        positions: &std::collections::BTreeMap<i32, i64>,
    ) {
        for (&p, &pos) in positions {
            let from = self.covered.get(&p).copied().unwrap_or(pos);
            if pos <= from {
                continue;
            }
            let recs: Vec<(ConsumedRecord, Option<i32>)> = batch
                .iter()
                .filter(|(r, _)| r.partition == p && r.offset >= from && r.offset < pos)
                .cloned()
                .collect();
            let part = self.topic.part(p);
            self.topic.write_through(&part, p, from..pos, &recs).await;
            self.covered.insert(p, pos);
        }
    }
}

/// Progress of [`CachedTopic::warm`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WarmProgress {
    /// Offsets to fetch in total (what was missing).
    pub total: i64,
    /// Offsets fetched so far.
    pub done: i64,
    pub records: u64,
}

impl CachedTopic {
    /// Prefetches `ranges` (per partition `[start, end)`) into the cache in
    /// big parallel chunks, for fast offline-ish browsing (`kaf cache warm`).
    /// Only missing sub-ranges are fetched. Returns the final progress.
    pub async fn warm(
        &self,
        ranges: &[(i32, Range<i64>)],
        parallel: usize,
        progress: &(dyn Fn(WarmProgress) + Sync),
    ) -> Result<WarmProgress> {
        use futures::StreamExt;
        const WARM_CHUNK: i64 = 50_000;
        let mut jobs: Vec<(i32, i64, i64)> = Vec::new();
        for (p, r) in ranges {
            self.validate(*p).await;
            let missing = match self.part(*p) {
                Some(part) => part.missing(r.clone()),
                None => vec![r.clone()],
            };
            for m in missing {
                let mut at = m.start;
                while at < m.end {
                    let to = (at + WARM_CHUNK).min(m.end);
                    jobs.push((*p, at, to));
                    at = to;
                }
            }
        }
        let total: i64 = jobs.iter().map(|j| j.2 - j.1).sum();
        let mut state = WarmProgress {
            total,
            ..WarmProgress::default()
        };
        progress(state);
        let mut results = futures::stream::iter(jobs)
            .map(|(p, a, b)| async move {
                let mut at = a;
                let mut records = 0u64;
                while at < b {
                    let (recs, reached) = self.fetch(p, at, b).await?;
                    records += recs.len() as u64;
                    if reached <= at {
                        break;
                    }
                    at = reached;
                }
                Ok::<_, kaf_client::Error>((b - a, records))
            })
            .buffer_unordered(parallel.max(1));
        while let Some(r) = results.next().await {
            let (offsets, records) = r?;
            state.done += offsets;
            state.records += records;
            progress(state);
        }
        Ok(state)
    }
}

/// Where the cached log diverged from the broker's, if it did: the offset
/// from which cached data must be dropped.
///
/// The newest cached epoch is `cached_epoch`, first seen at `cached_first`, and
/// cached data of that epoch reaches `cached_end`. The broker answered that epoch `end_epoch` ends at
/// `end_offset` (the end of the largest older epoch if `cached_epoch` is
/// unknown to it, because the log was truncated).
pub fn divergence(
    cached_epoch: i32,
    cached_first: i64,
    cached_end: i64,
    end_epoch: i32,
    end_offset: i64,
) -> Option<i64> {
    if end_epoch < 0 || end_offset < 0 {
        // The broker does not know this epoch at all (it is newer than the
        // leader's history): nothing proves our records of it are real.
        return Some(cached_first);
    }
    if end_epoch == cached_epoch {
        // Same epoch: valid as long as the broker's log reaches our data.
        (end_offset < cached_end).then_some(end_offset)
    } else {
        // The epoch we cached is gone (log truncated, new leader): everything
        // from where the surviving history ends is suspect.
        Some(end_offset.min(cached_end))
    }
}

/// Forgets coverage the cache claims but could not read, so that the offsets
/// are fetched again. `false` if that failed (the cache cannot be repaired).
pub(crate) fn forget_all(part: &PartitionCache, ranges: &[Range<i64>]) -> bool {
    let mut repaired = true;
    for r in ranges {
        repaired &= part.forget(r.clone()).is_ok();
    }
    repaired
}

fn round_up(v: i64, to: i64) -> i64 {
    (v + to - 1) / to * to
}

/// Converts a stored frame back into a client record.
pub(crate) fn to_consumed(topic: &str, partition: i32, f: &FrameView<'_>) -> ConsumedRecord {
    ConsumedRecord {
        topic: topic.to_string(),
        partition,
        offset: f.offset(),
        timestamp: f.timestamp(),
        timestamp_type: match f.timestamp_kind() {
            TimestampKind::LogAppend => TimestampType::LogAppend,
            TimestampKind::Create => TimestampType::Create,
        },
        headers: f
            .headers()
            .map(|h| Header {
                key: String::from_utf8_lossy(h.key).into_owned(),
                value: h.value.map(Bytes::copy_from_slice),
            })
            .collect(),
        key: f.key().map(Bytes::copy_from_slice),
        value: f.value().map(Bytes::copy_from_slice),
    }
}

/// Writes fetched records and the offset range they cover to `part`.
pub fn append_records(
    part: &PartitionCache,
    range: Range<i64>,
    records: &[(ConsumedRecord, Option<i32>)],
) -> kaf_cache::Result<kaf_cache::AppendStats> {
    let headers: Vec<Vec<NewHeader<'_>>> = records
        .iter()
        .map(|(r, _)| {
            r.headers
                .iter()
                .map(|h| NewHeader {
                    key: h.key.as_bytes(),
                    value: h.value.as_deref(),
                })
                .collect()
        })
        .collect();
    let new: Vec<NewRecord<'_>> = records
        .iter()
        .zip(&headers)
        .map(|((r, epoch), h)| NewRecord {
            offset: r.offset,
            timestamp: r.timestamp,
            timestamp_kind: match r.timestamp_type {
                TimestampType::LogAppend => TimestampKind::LogAppend,
                TimestampType::Create => TimestampKind::Create,
            },
            leader_epoch: epoch.unwrap_or(-1),
            producer_id: -1,
            flags: 0,
            key: r.key.as_deref(),
            value: r.value.as_deref(),
            headers: h,
        })
        .collect();
    part.append(range, &new)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn divergence_rules() {
        // Same epoch, broker log reaches our data: fine.
        assert_eq!(divergence(5, 50, 100, 5, 100), None);
        assert_eq!(divergence(5, 50, 100, 5, 150), None);
        // Same epoch but the broker's log is shorter (unclean truncation).
        assert_eq!(divergence(5, 50, 100, 5, 80), Some(80));
        // Epoch 5 vanished: the broker says the newest older epoch ends at 60.
        assert_eq!(divergence(5, 50, 100, 3, 60), Some(60));
        // ...even when that end is past what we cached (cut at our end).
        assert_eq!(divergence(5, 50, 100, 3, 200), Some(100));
        // Unknown epoch (newer than the broker's history): drop it all.
        assert_eq!(divergence(5, 50, 100, -1, -1), Some(50));
    }

    #[test]
    fn rounding() {
        assert_eq!(round_up(1, 2048), 2048);
        assert_eq!(round_up(2048, 2048), 2048);
        assert_eq!(round_up(2049, 2048), 4096);
    }
}
