//! Drop-in replacement for [`RecordStream`] that serves what the cache has
//! and fetches the rest (RFC 0010 "Front-end integration": `consume`,
//! `query`, `group peek` read through the cache, output never changes).
//!
//! Partitions take turns, one batch each (each in offset order), the way a
//! consumer's polls interleave them; Kafka does not define an order across
//! partitions either.

use std::sync::Arc;

use kaf_cache::RecordCache;
use kaf_client::records::{
    ConsumeOptions, ConsumedRecord, PartitionOffsets, PartitionRange, RecordStream,
};
use kaf_client::{Client, Result};

use super::topic::{CachedTopic, to_consumed};

/// Records per batch served from the cache.
const BATCH: usize = 2000;
/// Offsets fetched per step when the cache has nothing.
const FETCH_STEP: i64 = 8192;

struct PState {
    partition: i32,
    next: i64,
    end: i64,
    done: bool,
    bounds: PartitionOffsets,
}

/// A bounded read of `[start, end)` per partition through the cache.
pub struct CachedStream {
    topic: Arc<CachedTopic>,
    ranges: Vec<PartitionRange>,
    states: Vec<PState>,
    /// Only records with this key (answered from the key index where cached).
    key: Option<Vec<u8>>,
    /// Where the round-robin over partitions continues.
    rr: usize,
}

impl CachedStream {
    fn new(
        topic: Arc<CachedTopic>,
        ranges: Vec<PartitionRange>,
        bounds: Vec<PartitionOffsets>,
    ) -> Self {
        let states = ranges
            .iter()
            .filter_map(|r| {
                let b = bounds.iter().find(|b| b.partition == r.partition)?;
                let (start, end) = (r.start?, r.end?);
                Some(PState {
                    partition: r.partition,
                    next: start,
                    end,
                    done: start >= end,
                    bounds: *b,
                })
            })
            .collect();
        Self {
            topic,
            ranges,
            states,
            key: None,
            rr: 0,
        }
    }

    /// Restricts the stream to records with exactly `key`: cached ranges are
    /// answered through the key index instead of being read whole.
    pub fn with_key(mut self, key: Vec<u8>) -> Self {
        self.key = Some(key);
        self
    }

    pub fn topic_handle(&self) -> &Arc<CachedTopic> {
        &self.topic
    }

    async fn next(&mut self) -> Result<Option<Vec<ConsumedRecord>>> {
        loop {
            // Partitions take turns, a batch each, like a consumer's polls
            // interleave them (and `head` sees every partition early).
            let n = self.states.len();
            let Some(i) = (0..n)
                .map(|k| (self.rr + k) % n.max(1))
                .find(|&i| !self.states[i].done)
            else {
                return Ok(None);
            };
            self.rr = i + 1;
            let (partition, next, end, bounds) = {
                let s = &self.states[i];
                (s.partition, s.next, s.end, s.bounds)
            };
            self.topic.validate(partition).await;
            let part = self.topic.part(partition);
            let extents = part.as_ref().map(|p| p.extents());
            let covered_to = extents
                .as_ref()
                .and_then(|e| e.containing(next))
                .map(|e| e.end.min(end));
            let (batch, new_next) = if let (Some(p), Some(to)) = (&part, covered_to) {
                let p = p.clone();
                let key = self.key.clone();
                let topic = self.topic.topic().to_string();
                let local = tokio::task::spawn_blocking(move || {
                    local_batch(&p, next..to, key.as_deref(), &topic, partition)
                })
                .await
                .map_err(|e| kaf_client::Error::Other(e.to_string()))?;
                self.topic
                    .stats()
                    .cached_records
                    .fetch_add(local.0.len() as u64, std::sync::atomic::Ordering::Relaxed);
                local
            } else {
                let next_cov = extents
                    .as_ref()
                    .and_then(|e| e.iter().map(|e| e.start).find(|&s| s > next));
                let to = ((next / FETCH_STEP + 1) * FETCH_STEP)
                    .min(end)
                    .min(next_cov.unwrap_or(i64::MAX));
                if next < bounds.low {
                    // Deleted from the broker and not cached: nothing to read.
                    (Vec::new(), to.max(bounds.low.min(end)))
                } else {
                    let (mut recs, reached) = self.topic.fetch(partition, next, to).await?;
                    if let Some(k) = &self.key {
                        recs.retain(|r| r.key.as_deref() == Some(k.as_slice()));
                    }
                    // No progress (log shorter than the snapshot): done.
                    (recs, if reached <= next { end } else { reached })
                }
            };
            let s = &mut self.states[i];
            s.next = if new_next > s.next { new_next } else { s.end };
            if s.next >= s.end {
                s.done = true;
            }
            if !batch.is_empty() {
                return Ok(Some(batch));
            }
        }
    }
}

/// Records of `range` from the cache: at most `BATCH`, or every record with
/// `key`. Returns them and the offset to continue from.
fn local_batch(
    part: &kaf_cache::PartitionCache,
    range: std::ops::Range<i64>,
    key: Option<&[u8]>,
    topic: &str,
    partition: i32,
) -> (Vec<ConsumedRecord>, i64) {
    if let Some(key) = key {
        let recs = part
            .find_key(key, range.clone())
            .into_iter()
            .filter_map(|o| part.get(o))
            .map(|r| to_consumed(topic, partition, &r.view()))
            .collect();
        return (recs, range.end);
    }
    let mut out = Vec::new();
    let mut next = range.end;
    for r in part.range(range.clone()) {
        if out.len() >= BATCH {
            next = r.offset();
            break;
        }
        out.push(to_consumed(topic, partition, &r.view()));
    }
    (out, next)
}

/// A stream of records: from the broker alone, or through the cache.
pub enum RecordSource {
    Plain(Box<RecordStream>),
    Cached(CachedStream),
}

impl RecordSource {
    pub fn ranges(&self) -> &[PartitionRange] {
        match self {
            Self::Plain(s) => s.ranges(),
            Self::Cached(s) => &s.ranges,
        }
    }

    pub fn topic(&self) -> &str {
        match self {
            Self::Plain(s) => s.topic(),
            Self::Cached(s) => s.topic.topic(),
        }
    }

    /// Where the records of this read came from so far: `"cache"` when no
    /// broker fetch was needed (MCP `source`, RFC 0010), else `"broker"`
    /// (partly or fully).
    pub fn source(&self) -> &'static str {
        match self {
            Self::Plain(_) => "broker",
            Self::Cached(s) if s.topic.stats().snapshot().broker_fetches == 0 => "cache",
            Self::Cached(_) => "broker",
        }
    }

    /// Whether this read goes through the cache.
    pub fn is_cached(&self) -> bool {
        matches!(self, Self::Cached(_))
    }

    pub async fn next_batch(&mut self) -> Result<Option<Vec<ConsumedRecord>>> {
        match self {
            Self::Plain(s) => s.next_batch().await,
            Self::Cached(s) => s.next().await,
        }
    }

    pub async fn finish_partition(&mut self, partition: i32) {
        match self {
            Self::Plain(s) => s.finish_partition(partition).await,
            Self::Cached(s) => {
                if let Some(st) = s.states.iter_mut().find(|st| st.partition == partition) {
                    st.done = true;
                }
            }
        }
    }

    pub async fn commit(&self, offsets: &[(i32, i64)]) -> Result<()> {
        match self {
            Self::Plain(s) => s.commit(offsets).await,
            Self::Cached(_) => Err(kaf_client::Error::Config(
                "offsets can only be committed when consuming with a group".into(),
            )),
        }
    }

    pub async fn close(self) -> Result<()> {
        match self {
            Self::Plain(s) => (*s).close().await,
            Self::Cached(_) => Ok(()),
        }
    }

    /// Restricts a cached stream to one key (no-op for plain streams, whose
    /// consumer applies the filter anyway).
    pub fn with_key(self, key: &[u8]) -> Self {
        match self {
            Self::Cached(s) => Self::Cached(s.with_key(key.to_vec())),
            plain => plain,
        }
    }
}

/// `Client::consume` through the cache. Following (`follow`) is unbounded and
/// stays on the plain stream.
pub async fn cached_consume(
    client: &Arc<Client>,
    cache: Option<RecordCache>,
    opts: &ConsumeOptions,
) -> Result<RecordSource> {
    if opts.follow || cache.is_none() {
        return Ok(RecordSource::Plain(Box::new(client.consume(opts).await?)));
    }
    let ranges = client.plan_consume(opts).await?;
    let topic =
        Arc::new(CachedTopic::open(client.clone(), cache, &opts.topic, opts.read_committed).await?);
    if !topic.is_cached() {
        return Ok(RecordSource::Plain(Box::new(
            client
                .open_stream(&opts.topic, ranges, false, opts.read_committed)
                .await?,
        )));
    }
    let bounds = client
        .partition_offsets(&opts.topic, opts.partitions.as_deref(), opts.read_committed)
        .await?;
    Ok(RecordSource::Cached(CachedStream::new(
        topic, ranges, bounds,
    )))
}

/// `Client::consume_ranges` (`group peek`) through the cache.
pub async fn cached_ranges(
    client: &Arc<Client>,
    cache: Option<RecordCache>,
    topic: &str,
    wanted: &[(i32, i64, i64)],
    read_committed: bool,
) -> Result<RecordSource> {
    if cache.is_none() {
        return Ok(RecordSource::Plain(Box::new(
            client.consume_ranges(topic, wanted, read_committed).await?,
        )));
    }
    let partitions: Vec<i32> = wanted.iter().map(|w| w.0).collect();
    let bounds = client
        .partition_offsets(topic, Some(&partitions), read_committed)
        .await?;
    let ct = Arc::new(CachedTopic::open(client.clone(), cache, topic, read_committed).await?);
    if !ct.is_cached() {
        return Ok(RecordSource::Plain(Box::new(
            client.consume_ranges(topic, wanted, read_committed).await?,
        )));
    }
    let mut ranges = Vec::new();
    for o in &bounds {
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
    Ok(RecordSource::Cached(CachedStream::new(ct, ranges, bounds)))
}
