//! A virtual window over a whole topic (RFC 0010 "Front-end integration",
//! RFC 0003 "Messages"): the browse model holds a screenful of rows plus a
//! position, never the topic. Scrolling anywhere, jumping to an offset, a time
//! or a scrollbar fraction, and find next/previous over the whole topic all go
//! through the cache-first reader, so memory is independent of topic size.

use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::sync::Arc;

use kaf_client::Result;
use kaf_client::records::{ConsumedRecord, PartitionOffsets};

use super::search::{Direction, SearchEvent, SearchPattern, SearchSpec};
use super::topic::CachedTopic;
use super::window::MergeCursor;

/// What the window shows.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ViewMode {
    /// All selected partitions merged by timestamp.
    Merged,
    /// One partition in offset order.
    Partition(i32),
}

/// A small LRU for decoded rows (Schema Registry decoding is CPU-bound; the
/// raw records are re-read from the cache page cache for free).
#[derive(Debug)]
pub struct RowCache<K, V> {
    map: HashMap<K, V>,
    order: VecDeque<K>,
    capacity: usize,
}

impl<K: Hash + Eq + Clone, V> RowCache<K, V> {
    pub fn new(capacity: usize) -> Self {
        Self {
            map: HashMap::new(),
            order: VecDeque::new(),
            capacity: capacity.max(1),
        }
    }

    pub fn len(&self) -> usize {
        self.map.len()
    }

    pub fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    pub fn get(&mut self, k: &K) -> Option<&V> {
        if self.map.contains_key(k) {
            if let Some(i) = self.order.iter().position(|x| x == k) {
                self.order.remove(i);
            }
            self.order.push_back(k.clone());
        }
        self.map.get(k)
    }

    pub fn insert(&mut self, k: K, v: V) {
        if self.map.insert(k.clone(), v).is_some()
            && let Some(i) = self.order.iter().position(|x| *x == k)
        {
            self.order.remove(i);
        }
        self.order.push_back(k);
        while self.map.len() > self.capacity {
            if let Some(old) = self.order.pop_front() {
                self.map.remove(&old);
            }
        }
    }
}

/// What a window load produced (the TUI's viewport).
#[derive(Clone, Debug)]
pub struct WindowLoad {
    pub rows: Vec<ConsumedRecord>,
    /// Index in `rows` of the row the load was about (the jump target).
    pub anchor: usize,
    /// Number of records before `rows[0]` in the topic (scrollbar).
    pub rank: i64,
    /// Records in the topic (offsets; compaction gaps count).
    pub total: i64,
    pub at_start: bool,
    pub at_end: bool,
}

/// The window: `rows` are the records on screen, `top` and `bottom` the
/// positions just before the first and after the last of them.
pub struct ViewWindow {
    topic: Arc<CachedTopic>,
    bounds: Vec<PartitionOffsets>,
    mode: ViewMode,
    size: usize,
    top: MergeCursor,
    bottom: MergeCursor,
    rows: Vec<ConsumedRecord>,
    span: Option<(i64, i64)>,
    /// Restricts the merged view to these partitions (`None`: all).
    partitions: Option<Vec<i32>>,
}

impl ViewWindow {
    /// Opens a window of `size` rows at the newest records.
    pub async fn open_tail(topic: Arc<CachedTopic>, mode: ViewMode, size: usize) -> Result<Self> {
        let mut w = Self::open(topic, mode, None, size).await?;
        w.go_end().await?;
        Ok(w)
    }

    /// Opens a window without loading rows. `partitions` restricts the
    /// merged view to a subset (the TUI's partition picker).
    pub async fn open(
        topic: Arc<CachedTopic>,
        mode: ViewMode,
        partitions: Option<Vec<i32>>,
        size: usize,
    ) -> Result<Self> {
        let bounds = Self::bounds_for(&topic, mode, partitions.as_deref()).await?;
        let end = MergeCursor::at_end(&bounds);
        Ok(Self {
            topic,
            mode,
            size: size.max(1),
            top: end.clone(),
            bottom: end,
            rows: Vec::new(),
            bounds,
            span: None,
            partitions,
        })
    }

    async fn bounds_for(
        topic: &CachedTopic,
        mode: ViewMode,
        partitions: Option<&[i32]>,
    ) -> Result<Vec<PartitionOffsets>> {
        let all = topic.offsets().await?;
        Ok(match mode {
            ViewMode::Merged => all
                .into_iter()
                .filter(|b| partitions.is_none_or(|p| p.contains(&b.partition)))
                .collect(),
            ViewMode::Partition(p) => all.into_iter().filter(|b| b.partition == p).collect(),
        })
    }

    pub fn rows(&self) -> &[ConsumedRecord] {
        &self.rows
    }

    pub fn topic(&self) -> &Arc<CachedTopic> {
        &self.topic
    }

    pub fn bounds(&self) -> &[PartitionOffsets] {
        &self.bounds
    }

    pub fn set_size(&mut self, size: usize) {
        self.size = size.max(1);
    }

    /// Whether the window shows the newest records (a live tail follows).
    pub fn at_end(&self) -> bool {
        self.bottom
            .next
            .iter()
            .zip(&self.bounds)
            .all(|(n, b)| *n >= b.high)
    }

    /// Total records the topic holds (offsets; compaction gaps count).
    pub fn total(&self) -> i64 {
        self.bounds.iter().map(|b| (b.high - b.low).max(0)).sum()
    }

    /// Re-reads the log boundaries (retention, records the live stream has not
    /// delivered) without loading any rows.
    pub async fn refresh_bounds(&mut self) -> Result<()> {
        self.bounds = Self::bounds_for(&self.topic, self.mode, self.partitions.as_deref()).await?;
        self.span = None;
        Ok(())
    }

    /// Re-reads the log boundaries (new records, retention). If the window is
    /// at the end it moves with it; returns how many offsets arrived.
    pub async fn refresh(&mut self) -> Result<i64> {
        let was_end = self.at_end();
        let before = self.total();
        self.bounds = Self::bounds_for(&self.topic, self.mode, self.partitions.as_deref()).await?;
        self.span = None;
        if was_end {
            self.go_end().await?;
        }
        Ok(self.total() - before)
    }

    async fn load_forward(&mut self, from: MergeCursor) -> Result<()> {
        let (rows, bottom) = if let ViewMode::Partition(_) = self.mode {
            let b = self.bounds.first().copied();
            match b {
                Some(b) => {
                    let start = from.next.first().copied().unwrap_or(b.high);
                    let rows = self
                        .topic
                        .forward(b.partition, start, self.size, &b)
                        .await?;
                    let next = rows.last().map_or(start, |r| r.offset + 1);
                    (rows, MergeCursor { next: vec![next] })
                }
                None => (Vec::new(), from.clone()),
            }
        } else {
            self.topic
                .merged_forward(&from, self.size, &self.bounds)
                .await?
        };
        self.top = from;
        self.bottom = bottom;
        self.rows = rows;
        Ok(())
    }

    async fn load_backward(&mut self, before: MergeCursor) -> Result<()> {
        let (rows, top) = if let ViewMode::Partition(_) = self.mode {
            match self.bounds.first().copied() {
                Some(b) => {
                    let end = before.next.first().copied().unwrap_or(b.high);
                    let rows = self.topic.backward(b.partition, end, self.size, &b).await?;
                    let first = rows.first().map_or(end, |r| r.offset);
                    (rows, MergeCursor { next: vec![first] })
                }
                None => (Vec::new(), before.clone()),
            }
        } else {
            self.topic
                .merged_backward(&before, self.size, &self.bounds)
                .await?
        };
        self.bottom = before;
        self.top = top;
        self.rows = rows;
        Ok(())
    }

    pub async fn go_start(&mut self) -> Result<()> {
        let at = MergeCursor::at_start(&self.bounds);
        self.load_forward(at).await
    }

    pub async fn go_end(&mut self) -> Result<()> {
        let at = MergeCursor::at_end(&self.bounds);
        self.load_backward(at).await
    }

    /// Moves the window by `rows` (negative: up). Returns whether it moved.
    pub async fn scroll(&mut self, rows: i64) -> Result<bool> {
        let n = usize::try_from(rows.unsigned_abs()).unwrap_or(usize::MAX);
        let before = self.rows.first().map(|r| (r.partition, r.offset));
        if rows > 0 {
            // New window: starts `n` rows below the old top.
            let from = self.top.clone();
            let (skipped, mid) = self.advance(&from, n).await?;
            let _ = skipped;
            self.load_forward(mid).await?;
            // Scrolled past the end: keep the last full screen.
            if self.rows.len() < self.size && self.at_end() {
                self.go_end().await?;
            }
        } else if rows < 0 {
            let top = self.top.clone();
            let (_, mid) = self.retreat(&top, n).await?;
            self.load_forward(mid).await?;
        }
        Ok(before != self.rows.first().map(|r| (r.partition, r.offset)))
    }

    /// The cursor `n` rows after `from`.
    async fn advance(&self, from: &MergeCursor, n: usize) -> Result<(usize, MergeCursor)> {
        let mut cur = from.clone();
        let mut left = n;
        while left > 0 {
            let step = left.min(2000);
            let (got, next) = match self.mode {
                ViewMode::Merged => self.topic.merged_forward(&cur, step, &self.bounds).await?,
                ViewMode::Partition(_) => {
                    let Some(b) = self.bounds.first().copied() else {
                        break;
                    };
                    let start = cur.next.first().copied().unwrap_or(b.high);
                    let rows = self.topic.forward(b.partition, start, step, &b).await?;
                    let n = rows.last().map_or(start, |r| r.offset + 1);
                    (rows, MergeCursor { next: vec![n] })
                }
            };
            if got.is_empty() {
                break;
            }
            left -= got.len();
            cur = next;
        }
        Ok((n - left, cur))
    }

    async fn retreat(&self, from: &MergeCursor, n: usize) -> Result<(usize, MergeCursor)> {
        let mut cur = from.clone();
        let mut left = n;
        while left > 0 {
            let step = left.min(2000);
            let (got, next) = match self.mode {
                ViewMode::Merged => self.topic.merged_backward(&cur, step, &self.bounds).await?,
                ViewMode::Partition(_) => {
                    let Some(b) = self.bounds.first().copied() else {
                        break;
                    };
                    let end = cur.next.first().copied().unwrap_or(b.high);
                    let rows = self.topic.backward(b.partition, end, step, &b).await?;
                    let f = rows.first().map_or(end, |r| r.offset);
                    (rows, MergeCursor { next: vec![f] })
                }
            };
            if got.is_empty() {
                break;
            }
            left -= got.len();
            cur = next;
        }
        Ok((n - left, cur))
    }

    /// Shows records starting at the first one at or after `ts` (ms).
    pub async fn jump_time(&mut self, ts: i64) -> Result<()> {
        let at = self.topic.seek_time(ts, &self.bounds).await?;
        self.load_forward(at).await
    }

    /// Shows records starting at `offset` of `partition`. In the merged
    /// view the other partitions line up by that record's timestamp.
    pub async fn jump_offset(&mut self, partition: i32, offset: i64) -> Result<()> {
        match self.mode {
            ViewMode::Partition(_) => {
                let b = self
                    .bounds
                    .first()
                    .map_or(0, |b| offset.clamp(b.low, b.high));
                self.load_forward(MergeCursor { next: vec![b] }).await
            }
            ViewMode::Merged => {
                let Some(b) = self
                    .bounds
                    .iter()
                    .find(|b| b.partition == partition)
                    .copied()
                else {
                    return Ok(());
                };
                let o = offset.clamp(b.low, b.high);
                let recs = self.topic.forward(partition, o, 1, &b).await?;
                match recs.first() {
                    Some(r) => {
                        let mut at = self.topic.seek_time(r.timestamp, &self.bounds).await?;
                        // The chosen partition starts exactly at the record.
                        if let Some(i) = self.bounds.iter().position(|x| x.partition == partition) {
                            at.next[i] = o;
                        }
                        self.load_forward(at).await
                    }
                    None => self.go_end().await,
                }
            }
        }
    }

    /// Scrollbar drag: `f` in `0.0..=1.0` is a fraction of the offsets
    /// (one partition) or of the time span (merged).
    pub async fn jump_fraction(&mut self, f: f64) -> Result<()> {
        let f = f.clamp(0.0, 1.0);
        match self.mode {
            ViewMode::Partition(_) => {
                let Some(b) = self.bounds.first().copied() else {
                    return Ok(());
                };
                let o = b.low + ((b.high - b.low) as f64 * f) as i64;
                self.load_forward(MergeCursor { next: vec![o] }).await
            }
            ViewMode::Merged => {
                if self.span.is_none() {
                    self.span = self.topic.time_span(&self.bounds).await?;
                }
                match self.span {
                    Some((lo, hi)) => self.jump_time(lo + ((hi - lo) as f64 * f) as i64).await,
                    None => Ok(()),
                }
            }
        }
    }

    /// Where the window is, as a scrollbar fraction (offsets or time).
    pub fn fraction(&self) -> f64 {
        match (self.mode, self.rows.first()) {
            (ViewMode::Partition(_), Some(r)) => self.bounds.first().map_or(0.0, |b| {
                (r.offset - b.low) as f64 / ((b.high - b.low).max(1)) as f64
            }),
            (ViewMode::Merged, Some(r)) => match self.span {
                Some((lo, hi)) if hi > lo => {
                    ((r.timestamp - lo) as f64 / (hi - lo) as f64).clamp(0.0, 1.0)
                }
                _ => 0.0,
            },
            _ => 0.0,
        }
    }

    /// Records before the position, in the window's mode, oldest first, and
    /// the position of the first of them.
    async fn step_backward(
        &self,
        at: &MergeCursor,
        n: usize,
    ) -> Result<(Vec<ConsumedRecord>, MergeCursor)> {
        match (self.mode, self.bounds.first().copied()) {
            (ViewMode::Partition(_), Some(b)) => {
                let end = at.next.first().copied().unwrap_or(b.high);
                let rows = self.topic.backward(b.partition, end, n, &b).await?;
                let first = rows.first().map_or(end, |r| r.offset);
                Ok((rows, MergeCursor { next: vec![first] }))
            }
            (ViewMode::Partition(_), None) => Ok((Vec::new(), at.clone())),
            (ViewMode::Merged, _) => self.topic.merged_backward(at, n, &self.bounds).await,
        }
    }

    async fn step_forward(
        &self,
        at: &MergeCursor,
        n: usize,
    ) -> Result<(Vec<ConsumedRecord>, MergeCursor)> {
        match (self.mode, self.bounds.first().copied()) {
            (ViewMode::Partition(_), Some(b)) => {
                let start = at.next.first().copied().unwrap_or(b.high);
                let rows = self.topic.forward(b.partition, start, n, &b).await?;
                let next = rows.last().map_or(start, |r| r.offset + 1);
                Ok((rows, MergeCursor { next: vec![next] }))
            }
            (ViewMode::Partition(_), None) => Ok((Vec::new(), at.clone())),
            (ViewMode::Merged, _) => self.topic.merged_forward(at, n, &self.bounds).await,
        }
    }

    /// The position of the record at `offset` of `partition` (the next
    /// existing record at or after it).
    async fn cursor_at(&self, partition: i32, offset: i64) -> Result<MergeCursor> {
        match self.mode {
            ViewMode::Partition(_) => {
                let b = self
                    .bounds
                    .first()
                    .map_or(0, |b| offset.clamp(b.low, b.high));
                Ok(MergeCursor { next: vec![b] })
            }
            ViewMode::Merged => {
                let Some(i) = self.bounds.iter().position(|b| b.partition == partition) else {
                    return Ok(MergeCursor::at_end(&self.bounds));
                };
                let b = self.bounds[i];
                let o = offset.clamp(b.low, b.high);
                match self.topic.forward(partition, o, 1, &b).await?.first() {
                    Some(r) => {
                        let mut at = self.topic.seek_time(r.timestamp, &self.bounds).await?;
                        at.next[i] = o;
                        Ok(at)
                    }
                    None => Ok(MergeCursor::at_end(&self.bounds)),
                }
            }
        }
    }

    /// Number of records before `at` in the view: the scrollbar position.
    fn rank_of(&self, at: &MergeCursor) -> i64 {
        self.bounds
            .iter()
            .zip(&at.next)
            .map(|(b, &n)| (n.clamp(b.low, b.high) - b.low).max(0))
            .sum()
    }

    async fn load_at(
        &mut self,
        at: MergeCursor,
        before: usize,
        after: usize,
    ) -> Result<WindowLoad> {
        let (mut rows, top) = self.step_backward(&at, before).await?;
        let (after_rows, bottom) = self.step_forward(&at, after).await?;
        let anchor = rows.len();
        rows.extend(after_rows);
        self.top = top;
        self.bottom = bottom;
        self.rows = rows.clone();
        Ok(WindowLoad {
            rank: self.rank_of(&self.top),
            total: self.total(),
            at_start: self
                .top
                .next
                .iter()
                .zip(&self.bounds)
                .all(|(n, b)| *n <= b.low),
            at_end: self.at_end(),
            anchor: anchor.min(rows.len().saturating_sub(1)),
            rows,
        })
    }

    /// `before` records before and `after` from the record at `offset` of
    /// `partition` on (RFC 0010 browse model: the TUI holds only this).
    pub async fn load_around(
        &mut self,
        partition: i32,
        offset: i64,
        before: usize,
        after: usize,
    ) -> Result<WindowLoad> {
        let at = self.cursor_at(partition, offset).await?;
        self.load_at(at, before, after).await
    }

    /// The first records of the topic.
    pub async fn load_start(&mut self, after: usize) -> Result<WindowLoad> {
        let at = MergeCursor::at_start(&self.bounds);
        self.load_at(at, 0, after).await
    }

    /// The newest records; `anchor` is the last row.
    pub async fn load_end(&mut self, before: usize) -> Result<WindowLoad> {
        let at = MergeCursor::at_end(&self.bounds);
        let mut l = self.load_at(at, before, 0).await?;
        l.anchor = l.rows.len().saturating_sub(1);
        Ok(l)
    }

    /// Records around the first record at or after `ts` (ms).
    pub async fn load_time(&mut self, ts: i64, before: usize, after: usize) -> Result<WindowLoad> {
        let at = self.topic.seek_time(ts, &self.bounds).await?;
        self.load_at(at, before, after).await
    }

    /// Records around the `f`-th fraction (0..=1) of the topic's records, by
    /// rank: what dragging a scrollbar means. In the merged view the time
    /// whose rank is that fraction is found by bisection (a few time seeks).
    pub async fn load_rank(&mut self, f: f64, before: usize, after: usize) -> Result<WindowLoad> {
        let f = f.clamp(0.0, 1.0);
        let total = self.total();
        let target = (total as f64 * f) as i64;
        let at = match self.mode {
            ViewMode::Partition(_) => MergeCursor {
                next: self
                    .bounds
                    .first()
                    .map_or_else(Vec::new, |b| vec![b.low + target]),
            },
            ViewMode::Merged => {
                if self.span.is_none() {
                    self.span = self.topic.time_span(&self.bounds).await?;
                }
                let Some((lo, hi)) = self.span else {
                    return self.load_start(after).await;
                };
                let (mut a, mut b) = (lo, hi + 1);
                let tolerance = i64::try_from(after / 4).unwrap_or(1).max(1);
                let mut best = self.topic.seek_time((a + b) / 2, &self.bounds).await?;
                for _ in 0..18 {
                    let mid = a + (b - a) / 2;
                    let c = self.topic.seek_time(mid, &self.bounds).await?;
                    let r = self.rank_of(&c);
                    best = c;
                    if (r - target).abs() <= tolerance || b - a <= 1 {
                        break;
                    }
                    if r < target {
                        a = mid;
                    } else {
                        b = mid;
                    }
                }
                best
            }
        };
        self.load_at(at, before, after).await
    }

    /// Takes records of a live stream: when the window shows the end they
    /// are returned (to append to what is on screen) and the position
    /// advances; otherwise only the topic's size grows. Records the window
    /// already holds (offset below the end position) are dropped.
    pub fn accept_live(&mut self, recs: Vec<ConsumedRecord>) -> Vec<ConsumedRecord> {
        let at_end = self.at_end();
        let mut out = Vec::new();
        for r in recs {
            let Some(i) = self.bounds.iter().position(|b| b.partition == r.partition) else {
                continue;
            };
            if at_end && r.offset >= self.bottom.next[i] {
                self.bottom.next[i] = r.offset + 1;
                out.push(r.clone());
            }
            if r.offset + 1 > self.bounds[i].high {
                self.bounds[i].high = r.offset + 1;
            }
        }
        out
    }

    /// Finds the next (or previous) record matching `pattern` after the
    /// window's last row (before its first row) anywhere in the topic, and
    /// moves the window to show it first. Returns the record, if any.
    pub async fn find(
        &mut self,
        pattern: SearchPattern,
        direction: Direction,
    ) -> Result<Option<ConsumedRecord>> {
        let anchor = match direction {
            Direction::Forward => self.bottom.clone(),
            Direction::Backward => self.top.clone(),
        };
        let from = self
            .bounds
            .iter()
            .zip(&anchor.next)
            .map(|(b, &n)| (b.partition, n))
            .collect();
        let spec = SearchSpec {
            pattern,
            direction,
            partitions: self.bounds.iter().map(|b| b.partition).collect(),
            from,
            // One candidate per partition is enough to pick the nearest.
            limit: self.bounds.len().max(1),
        };
        let mut rx = self.topic.search(spec);
        let mut hits = Vec::new();
        while let Some(e) = rx.recv().await {
            match e {
                SearchEvent::Match(r) => hits.push(r),
                SearchEvent::Done => break,
                SearchEvent::Error(e) => return Err(kaf_client::Error::Other(e)),
                SearchEvent::Progress(_) => {}
            }
        }
        // Per partition the first hit in search order is its nearest; the
        // overall nearest is the earliest (or latest) by merged order.
        let key = |r: &ConsumedRecord| (r.timestamp, r.partition, r.offset);
        let best = match direction {
            Direction::Forward => hits.into_iter().min_by_key(key),
            Direction::Backward => hits.into_iter().max_by_key(key),
        };
        if let Some(r) = &best {
            self.jump_offset(r.partition, r.offset).await?;
        }
        Ok(best)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_cache_evicts_least_recently_used() {
        let mut c = RowCache::new(2);
        c.insert(1, "a");
        c.insert(2, "b");
        assert_eq!(c.get(&1), Some(&"a"));
        c.insert(3, "c");
        assert_eq!(c.get(&2), None, "2 was the least recently used");
        assert_eq!(c.get(&1), Some(&"a"));
        assert_eq!(c.len(), 2);
    }
}
