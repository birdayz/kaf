//! Cache-first search over a whole topic (RFC 0010 "Front-end integration"):
//! cached ranges are scanned in place (key index, `memmem`, regex), the rest
//! is fetched in large chunks and matched on the fly. Matches and progress
//! stream out as they are found.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use kaf_cache::{Field, Matcher};
use kaf_client::records::{ConsumedRecord, PartitionOffsets};
use kaf_client::{Error, Result};
use tokio::sync::mpsc;

use super::topic::{CachedTopic, forget_all, to_consumed};

/// Offsets examined per step (and per progress event).
const SEARCH_CHUNK: i64 = 50_000;
/// Partitions searched at the same time.
const PARALLEL_PARTITIONS: usize = 12;

/// What to look for.
#[derive(Clone)]
pub enum SearchPattern {
    /// Records with exactly this key (uses the key index on cached data).
    Key(Vec<u8>),
    /// Records whose key/value contains these bytes.
    Substring { needle: Vec<u8>, field: Field },
    Regex {
        re: regex::bytes::Regex,
        field: Field,
    },
    /// Any condition over a decoded record (headers, decoded values, ...).
    /// Cached data is converted record by record, so this is slower.
    Predicate(Arc<dyn Fn(&ConsumedRecord) -> bool + Send + Sync>),
}

impl SearchPattern {
    fn matcher(&self) -> Option<Matcher> {
        match self {
            Self::Key(_) => None,
            Self::Substring { needle, field } => Some(Matcher::substring(needle, *field)),
            Self::Regex { re, field } => Some(Matcher::regex(re.clone(), *field)),
            Self::Predicate(p) => {
                let p = p.clone();
                Some(Matcher::predicate(move |f| p(&to_consumed("", 0, f))))
            }
        }
    }

    /// Whether an in-memory record (fetched from the broker) matches.
    pub fn matches(&self, r: &ConsumedRecord) -> bool {
        let field_bytes = |field: Field| -> [Option<&[u8]>; 2] {
            match field {
                Field::Key => [r.key.as_deref(), None],
                Field::Value => [r.value.as_deref(), None],
                Field::KeyOrValue => [r.key.as_deref(), r.value.as_deref()],
            }
        };
        match self {
            Self::Key(k) => r.key.as_deref() == Some(k.as_slice()),
            Self::Substring { needle, field } => field_bytes(*field)
                .into_iter()
                .flatten()
                .any(|b| memchr::memmem::find(b, needle).is_some()),
            Self::Regex { re, field } => field_bytes(*field)
                .into_iter()
                .flatten()
                .any(|b| re.is_match(b)),
            Self::Predicate(p) => p(r),
        }
    }
}

/// Which way to search from the start offsets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Direction {
    /// Ascending offsets from each partition's start position to its end.
    Forward,
    /// Descending: the newest matches first.
    Backward,
}

pub struct SearchSpec {
    pub pattern: SearchPattern,
    pub direction: Direction,
    /// Partitions to search (all when empty).
    pub partitions: Vec<i32>,
    /// Per-partition position to search from, by partition: forward searches
    /// start there (inclusive), backward ones end just before it. `None` is
    /// the log start / end.
    pub from: std::collections::BTreeMap<i32, i64>,
    /// Per-partition far end of the range (exclusive for forward searches,
    /// inclusive lower bound for backward ones); a partition without an entry
    /// is searched to its end. Lets callers search in rounds.
    pub until: std::collections::BTreeMap<i32, i64>,
    /// Stop after this many matches in total, or in each partition when
    /// `per_partition` is set.
    pub limit: usize,
    /// Count `limit` per partition instead of across all of them, so a
    /// partition with many early hits cannot starve the others (a merged
    /// "nearest match" needs the first hit of every partition).
    pub per_partition: bool,
}

/// Progress of one partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SearchProgress {
    pub partition: i32,
    /// Offsets of this partition examined so far.
    pub done: i64,
    /// Offsets of this partition to examine.
    pub total: i64,
    /// Of those done, how many came from the cache (the rest was fetched).
    pub from_cache: i64,
}

#[derive(Debug)]
pub enum SearchEvent {
    Match(ConsumedRecord),
    Progress(SearchProgress),
    /// All partitions finished (or the limit was reached).
    Done,
    Error(String),
}

impl CachedTopic {
    /// Starts a search; events arrive on the returned channel. Dropping the
    /// receiver cancels the search.
    pub fn search(self: &Arc<Self>, spec: SearchSpec) -> mpsc::Receiver<SearchEvent> {
        let (tx, rx) = mpsc::channel(256);
        let this = self.clone();
        tokio::spawn(async move {
            if let Err(e) = this.run_search(spec, &tx).await {
                let _ = tx.send(SearchEvent::Error(e.to_string())).await;
            }
            let _ = tx.send(SearchEvent::Done).await;
        });
        rx
    }

    async fn run_search(
        self: &Arc<Self>,
        spec: SearchSpec,
        tx: &mpsc::Sender<SearchEvent>,
    ) -> Result<()> {
        let bounds = self.offsets().await?;
        let wanted: Vec<PartitionOffsets> = bounds
            .into_iter()
            .filter(|b| spec.partitions.is_empty() || spec.partitions.contains(&b.partition))
            .collect();
        let found = Arc::new(AtomicUsize::new(0));
        let spec = Arc::new(spec);
        let sem = Arc::new(tokio::sync::Semaphore::new(PARALLEL_PARTITIONS));
        let mut tasks = Vec::new();
        for b in wanted {
            let this = self.clone();
            let spec = spec.clone();
            let tx = tx.clone();
            let found = found.clone();
            let sem = sem.clone();
            tasks.push(tokio::spawn(async move {
                let Ok(_permit) = sem.acquire().await else {
                    return Ok(());
                };
                this.search_partition(&spec, b, &tx, &found).await
            }));
        }
        let mut first_err = None;
        for t in tasks {
            match t.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => first_err = first_err.or(Some(e)),
                Err(e) => first_err = first_err.or(Some(Error::Other(e.to_string()))),
            }
        }
        first_err.map_or(Ok(()), Err)
    }

    async fn search_partition(
        &self,
        spec: &SearchSpec,
        b: PartitionOffsets,
        tx: &mpsc::Sender<SearchEvent>,
        found: &AtomicUsize,
    ) -> Result<()> {
        self.validate(b.partition).await;
        let (mut lo, mut hi) = match (spec.direction, spec.from.get(&b.partition)) {
            (Direction::Forward, Some(&f)) => (f.clamp(b.low, b.high), b.high),
            (Direction::Backward, Some(&f)) => (b.low, f.clamp(b.low, b.high)),
            _ => (b.low, b.high),
        };
        if let Some(&u) = spec.until.get(&b.partition) {
            match spec.direction {
                Direction::Forward => hi = hi.min(u.max(lo)),
                Direction::Backward => lo = lo.max(u.min(hi)),
            }
        }
        let total = hi - lo;
        let mut done = 0i64;
        let mut from_cache = 0i64;
        // Chunks in search order.
        let mut chunks: Vec<Range<i64>> = Vec::new();
        let mut at = lo;
        while at < hi {
            let end = (at + SEARCH_CHUNK).min(hi);
            chunks.push(at..end);
            at = end;
        }
        if spec.direction == Direction::Backward {
            chunks.reverse();
        }
        let part = self.part(b.partition);
        let matcher = spec.pattern.matcher();
        // Matches sent by this partition.
        let mut mine = 0usize;
        for chunk in chunks {
            let used = if spec.per_partition {
                mine
            } else {
                found.load(Ordering::Relaxed)
            };
            if used >= spec.limit || tx.is_closed() {
                return Ok(());
            }
            let mut hits: Vec<ConsumedRecord> = Vec::new();
            let mut cursor = chunk.start;
            while cursor < chunk.end {
                let covered = part.as_ref().and_then(|p| {
                    let e = p.extents();
                    e.containing(cursor).map(|e| e.end)
                });
                if let (Some(p), Some(cov_end)) = (&part, covered) {
                    let to = cov_end.min(chunk.end);
                    let p = p.clone();
                    let pattern = spec.pattern.clone();
                    let matcher = matcher.clone();
                    let topic = self.topic().to_string();
                    let partition = b.partition;
                    let range = cursor..to;
                    let (local, lost) = tokio::task::spawn_blocking(move || {
                        local_matches(&p, range, &pattern, matcher.as_ref(), &topic, partition)
                    })
                    .await
                    .map_err(|e| Error::Other(e.to_string()))?;
                    hits.extend(local);
                    // Covered but unreadable (forgotten by `local_matches`):
                    // search those offsets on the broker, never skip them.
                    let mut lost_len = 0;
                    for u in lost {
                        lost_len += u.end - u.start;
                        let mut at = u.start;
                        while at < u.end {
                            let (recs, reached) = self.fetch(b.partition, at, u.end).await?;
                            hits.extend(recs.into_iter().filter(|r| spec.pattern.matches(r)));
                            if reached <= at {
                                break;
                            }
                            at = reached;
                        }
                    }
                    from_cache += to - cursor - lost_len;
                    cursor = to;
                } else {
                    let next_cov = part
                        .as_ref()
                        .and_then(|p| p.extents().iter().map(|e| e.start).find(|&s| s > cursor));
                    let to = next_cov.unwrap_or(chunk.end).min(chunk.end);
                    let (recs, reached) = self.fetch(b.partition, cursor, to).await?;
                    hits.extend(recs.into_iter().filter(|r| spec.pattern.matches(r)));
                    if reached <= cursor {
                        break;
                    }
                    cursor = reached;
                }
            }
            hits.sort_by_key(|r| r.offset);
            if spec.direction == Direction::Backward {
                hits.reverse();
            }
            for h in hits {
                let used = if spec.per_partition {
                    mine
                } else {
                    found.fetch_add(1, Ordering::Relaxed)
                };
                if used >= spec.limit {
                    return Ok(());
                }
                mine += 1;
                if tx.send(SearchEvent::Match(h)).await.is_err() {
                    return Ok(());
                }
            }
            done += chunk.end - chunk.start;
            let _ = tx
                .send(SearchEvent::Progress(SearchProgress {
                    partition: b.partition,
                    done,
                    total,
                    from_cache,
                }))
                .await;
        }
        Ok(())
    }
}

fn local_matches(
    part: &kaf_cache::PartitionCache,
    range: Range<i64>,
    pattern: &SearchPattern,
    matcher: Option<&Matcher>,
    topic: &str,
    partition: i32,
) -> (Vec<ConsumedRecord>, Vec<Range<i64>>) {
    let (offsets, mut lost): (Vec<i64>, Vec<Range<i64>>) = match (pattern, matcher) {
        (SearchPattern::Key(k), _) => {
            let found = part.try_find_key(k, range);
            (found.offsets, found.unavailable)
        }
        (_, Some(m)) => {
            let mut it = part.scan(range, m);
            let offsets = it.by_ref().collect();
            (offsets, it.unavailable().to_vec())
        }
        _ => (Vec::new(), Vec::new()),
    };
    let mut hits = Vec::new();
    for o in offsets {
        match part.get(o) {
            Some(r) => hits.push(to_consumed(topic, partition, &r.view())),
            // Matched but not readable: unknown, search it on the broker.
            None => lost.push(o..o + 1),
        }
    }
    lost.sort_by_key(|r| r.start);
    // Coverage the cache cannot back is forgotten so the fetch repairs it.
    let _ = forget_all(part, &lost);
    (hits, lost)
}
