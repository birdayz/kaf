//! Windows over a topic: around an offset in one partition, or time-merged
//! across partitions (RFC 0010 "Access layer": `CachedTopic::window`).

use std::cmp::Reverse;
use std::collections::BinaryHeap;

use kaf_client::Result;
use kaf_client::records::{ConsumedRecord, PartitionOffsets};

use super::topic::CachedTopic;

/// A position in the time-merged view: per partition, the offset of the first
/// record **not** before the position (one past the last record shown above
/// it, going forward).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MergeCursor {
    pub next: Vec<i64>,
}

impl MergeCursor {
    /// The start of every partition.
    pub fn at_start(bounds: &[PartitionOffsets]) -> Self {
        Self {
            next: bounds.iter().map(|b| b.low).collect(),
        }
    }

    /// The end of every partition.
    pub fn at_end(bounds: &[PartitionOffsets]) -> Self {
        Self {
            next: bounds.iter().map(|b| b.high).collect(),
        }
    }
}

type HeapKey = (i64, i32, i64);

/// Records to read from each partition first when merging `n` records of
/// `partitions`: twice the even share.
fn initial_share(n: usize, partitions: usize) -> usize {
    (n.div_ceil(partitions.max(1)) * 2).clamp(8, n.max(8))
}

/// Order of the merged view: timestamp, then partition, then offset.
fn key(r: &ConsumedRecord) -> (i64, i32, i64) {
    (r.timestamp, r.partition, r.offset)
}

impl CachedTopic {
    /// Up to `n` records of `partition` starting at `from` (ascending).
    pub async fn forward(
        &self,
        partition: i32,
        from: i64,
        n: usize,
        bounds: &PartitionOffsets,
    ) -> Result<Vec<ConsumedRecord>> {
        let mut out: Vec<ConsumedRecord> = Vec::new();
        let mut cursor = from;
        let step = (n as i64 * 2).max(256);
        while out.len() < n && cursor < bounds.high {
            let end = (cursor + step).min(bounds.high);
            out.extend(self.read(partition, cursor..end, bounds).await?);
            cursor = end;
        }
        out.truncate(n);
        Ok(out)
    }

    /// Up to `n` records of `partition` strictly before `before`, in ascending
    /// order (the last one is the newest).
    pub async fn backward(
        &self,
        partition: i32,
        before: i64,
        n: usize,
        bounds: &PartitionOffsets,
    ) -> Result<Vec<ConsumedRecord>> {
        let mut out: Vec<ConsumedRecord> = Vec::new();
        let mut end = before.min(bounds.high);
        let step = (n as i64 * 2).max(256);
        while out.len() < n && end > bounds.low {
            let start = (end - step).max(bounds.low);
            let mut recs = self.read(partition, start..end, bounds).await?;
            recs.append(&mut out);
            out = recs;
            end = start;
        }
        let excess = out.len().saturating_sub(n);
        out.drain(..excess);
        Ok(out)
    }

    /// The next `n` records of the time-merged view at `cursor`, and the
    /// cursor after them.
    ///
    /// Only about `n / partitions` records per partition are read at first
    /// (twice the even share); a partition whose list runs out before `n`
    /// records are merged has its list doubled and the merge redone, so
    /// skewed topics stay exact and even ones read a fraction of the data.
    pub async fn merged_forward(
        &self,
        cursor: &MergeCursor,
        n: usize,
        bounds: &[PartitionOffsets],
    ) -> Result<(Vec<ConsumedRecord>, MergeCursor)> {
        let p = bounds.len();
        let mut want = vec![initial_share(n, p); p];
        let mut lists: Vec<Vec<ConsumedRecord>> = vec![Vec::new(); p];
        let mut complete = vec![false; p];
        loop {
            let todo: Vec<usize> = (0..p)
                .filter(|&i| !complete[i] && lists[i].len() < want[i])
                .collect();
            let fetched = futures::future::try_join_all(todo.iter().map(|&i| {
                let b = bounds[i];
                let from = cursor.next.get(i).copied().unwrap_or(b.high);
                let n = want[i];
                async move { self.forward(b.partition, from, n, &b).await }
            }))
            .await?;
            for (&i, list) in todo.iter().zip(fetched) {
                complete[i] = list.len() < want[i];
                lists[i] = list;
            }
            let mut heap: BinaryHeap<Reverse<(HeapKey, usize, usize)>> = BinaryHeap::new();
            for (i, l) in lists.iter().enumerate() {
                if let Some(r) = l.first() {
                    heap.push(Reverse((key(r), i, 0)));
                }
            }
            let mut next = cursor.next.clone();
            next.resize(p, 0);
            let mut out = Vec::with_capacity(n);
            let mut blocked = None;
            while out.len() < n {
                let Some(Reverse((_, i, j))) = heap.pop() else {
                    break;
                };
                let r = lists[i][j].clone();
                next[i] = r.offset + 1;
                out.push(r);
                match lists[i].get(j + 1) {
                    Some(r) => heap.push(Reverse((key(r), i, j + 1))),
                    // The list ran out but the partition has more: what
                    // follows is unknown, so stop here and read more.
                    None if !complete[i] => {
                        blocked = Some(i);
                        break;
                    }
                    None => {}
                }
            }
            match blocked {
                Some(i) if out.len() < n => want[i] *= 2,
                _ => return Ok((out, MergeCursor { next })),
            }
        }
    }

    /// The `n` records of the time-merged view before `cursor` (ascending),
    /// and the cursor at the first of them. Reads lists adaptively like
    /// [`merged_forward`](Self::merged_forward).
    pub async fn merged_backward(
        &self,
        cursor: &MergeCursor,
        n: usize,
        bounds: &[PartitionOffsets],
    ) -> Result<(Vec<ConsumedRecord>, MergeCursor)> {
        let p = bounds.len();
        let mut want = vec![initial_share(n, p); p];
        let mut lists: Vec<Vec<ConsumedRecord>> = vec![Vec::new(); p];
        let mut complete = vec![false; p];
        loop {
            let todo: Vec<usize> = (0..p)
                .filter(|&i| !complete[i] && lists[i].len() < want[i])
                .collect();
            let fetched = futures::future::try_join_all(todo.iter().map(|&i| {
                let b = bounds[i];
                let before = cursor.next.get(i).copied().unwrap_or(b.high);
                let n = want[i];
                async move { self.backward(b.partition, before, n, &b).await }
            }))
            .await?;
            for (&i, list) in todo.iter().zip(fetched) {
                complete[i] = list.len() < want[i];
                lists[i] = list;
            }
            let mut heap: BinaryHeap<(HeapKey, usize, usize)> = BinaryHeap::new();
            for (i, l) in lists.iter().enumerate() {
                if let Some(r) = l.last() {
                    heap.push((key(r), i, l.len() - 1));
                }
            }
            let mut next = cursor.next.clone();
            next.resize(p, 0);
            let mut out = Vec::with_capacity(n);
            let mut blocked = None;
            while out.len() < n {
                let Some((_, i, j)) = heap.pop() else { break };
                let r = lists[i][j].clone();
                next[i] = r.offset;
                out.push(r);
                if j > 0 {
                    heap.push((key(&lists[i][j - 1]), i, j - 1));
                } else if !complete[i] {
                    blocked = Some(i);
                    break;
                }
            }
            match blocked {
                Some(i) if out.len() < n => want[i] *= 2,
                _ => {
                    out.reverse();
                    return Ok((out, MergeCursor { next }));
                }
            }
        }
    }

    /// The first offset with a timestamp at or after `ts` in each partition
    /// (the end of the partition when none is that new). Fully cached
    /// partitions answer from their timestamp indexes; the rest go to the
    /// broker in one ListOffsets round.
    pub async fn seek_time(&self, ts: i64, bounds: &[PartitionOffsets]) -> Result<MergeCursor> {
        let mut next = vec![None; bounds.len()];
        let mut ask = Vec::new();
        for (i, b) in bounds.iter().enumerate() {
            let local = self.part(b.partition).and_then(|p| {
                if !p.covers(b.low..b.high) {
                    return None;
                }
                match p.try_seek_time(ts, b.low..b.high) {
                    Ok(o) => Some(o.unwrap_or(b.high)),
                    // A covered segment cannot be read: unknown, ask the
                    // broker (and forget the claim so it is fetched again).
                    Err(lost) => {
                        let _ = p.forget(lost);
                        None
                    }
                }
            });
            match local {
                Some(o) => next[i] = Some(o),
                None => ask.push(b.partition),
            }
        }
        if !ask.is_empty() {
            let mut found = self
                .client()
                .offsets_for_timestamp(self.topic(), &ask, ts)
                .await?;
            for (i, b) in bounds.iter().enumerate() {
                if next[i].is_none() {
                    let o = found.remove(&b.partition).transpose()?.unwrap_or(b.high);
                    next[i] = Some(o.clamp(b.low, b.high));
                }
            }
        }
        Ok(MergeCursor {
            next: next
                .into_iter()
                .zip(bounds)
                .map(|(o, b)| o.unwrap_or(b.high))
                .collect(),
        })
    }

    /// Oldest and newest record timestamps across `bounds` (milliseconds),
    /// for mapping a scrollbar fraction to a time.
    pub async fn time_span(&self, bounds: &[PartitionOffsets]) -> Result<Option<(i64, i64)>> {
        let mut lo = i64::MAX;
        let mut hi = i64::MIN;
        for b in bounds.iter().filter(|b| b.high > b.low) {
            if let Some(r) = self.forward(b.partition, b.low, 1, b).await?.first() {
                lo = lo.min(r.timestamp);
            }
            if let Some(r) = self.backward(b.partition, b.high, 1, b).await?.last() {
                hi = hi.max(r.timestamp);
            }
        }
        Ok((lo <= hi).then_some((lo, hi)))
    }
}
