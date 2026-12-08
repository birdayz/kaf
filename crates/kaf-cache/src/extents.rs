//! Extents: which offset ranges of a partition the cache holds (RFC 0010
//! "Extents").
//!
//! An extent `[start, end)` says "every record Kafka had in this range when it
//! was fetched is in the segments". Offsets inside an extent without a record
//! are compacted-away or transaction-marker gaps. Extents are kept sorted,
//! disjoint and merged when they touch. Each carries the **leader epochs**
//! observed (`(epoch, first offset seen with it)`), which validation uses to
//! detect log truncation.

use std::ops::Range;

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Extent {
    pub start: i64,
    pub end: i64,
    /// `(epoch, first offset with that epoch)`, ascending, consecutive epochs
    /// differ. Empty when the records carried no epoch.
    #[serde(default, rename = "ep")]
    pub epochs: Vec<(i32, i64)>,
}

impl Extent {
    pub fn range(&self) -> Range<i64> {
        self.start..self.end
    }
}

/// Sorted, disjoint, merged extents.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Extents {
    #[serde(default)]
    extents: Vec<Extent>,
}

impl Extents {
    pub fn iter(&self) -> impl Iterator<Item = &Extent> {
        self.extents.iter()
    }

    pub fn is_empty(&self) -> bool {
        self.extents.is_empty()
    }

    pub fn len(&self) -> usize {
        self.extents.len()
    }

    /// Whether `r` is entirely inside one extent (an empty range is covered).
    pub fn covers(&self, r: &Range<i64>) -> bool {
        r.start >= r.end || self.containing(r.start).is_some_and(|e| e.end >= r.end)
    }

    /// The extent containing `offset`.
    pub fn containing(&self, offset: i64) -> Option<&Extent> {
        let i = self.extents.partition_point(|e| e.end <= offset);
        self.extents.get(i).filter(|e| e.start <= offset)
    }

    /// The covered sub-ranges of `r`, ascending.
    pub fn covered(&self, r: &Range<i64>) -> Vec<Range<i64>> {
        let mut out = Vec::new();
        let first = self.extents.partition_point(|e| e.end <= r.start);
        for e in &self.extents[first..] {
            if e.start >= r.end {
                break;
            }
            out.push(e.start.max(r.start)..e.end.min(r.end));
        }
        out
    }

    /// The uncovered sub-ranges of `r`, ascending: what has to be fetched.
    pub fn missing(&self, r: &Range<i64>) -> Vec<Range<i64>> {
        let mut out = Vec::new();
        if r.start >= r.end {
            return out;
        }
        let mut at = r.start;
        for c in self.covered(r) {
            if c.start > at {
                out.push(at..c.start);
            }
            at = c.end;
        }
        if at < r.end {
            out.push(at..r.end);
        }
        out
    }

    /// Adds `[start, end)` with the epochs seen in it, merging neighbors.
    pub fn insert(&mut self, start: i64, end: i64, epochs: Vec<(i32, i64)>) {
        if start >= end {
            return;
        }
        let first = self.extents.partition_point(|e| e.end < start);
        let mut last = first;
        while last < self.extents.len() && self.extents[last].start <= end {
            last += 1;
        }
        let mut parts: Vec<Extent> = self.extents.drain(first..last).collect();
        parts.push(Extent { start, end, epochs });
        parts.sort_by_key(|e| e.start);
        let mut out = Extent {
            start: parts.iter().map(|e| e.start).min().unwrap_or(start),
            end: parts.iter().map(|e| e.end).max().unwrap_or(end),
            epochs: Vec::new(),
        };
        for p in parts {
            for (epoch, from) in p.epochs {
                push_epoch(&mut out.epochs, epoch, from);
            }
        }
        self.extents.insert(first, out);
    }

    /// Removes `r` from the coverage, splitting extents as needed.
    pub fn cut(&mut self, r: &Range<i64>) {
        if r.start >= r.end {
            return;
        }
        let mut out = Vec::with_capacity(self.extents.len() + 1);
        for e in self.extents.drain(..) {
            if e.end <= r.start || e.start >= r.end {
                out.push(e);
                continue;
            }
            if e.start < r.start {
                out.push(Extent {
                    start: e.start,
                    end: r.start,
                    epochs: e
                        .epochs
                        .iter()
                        .copied()
                        .filter(|&(_, f)| f < r.start)
                        .collect(),
                });
            }
            if e.end > r.end {
                // The epoch in force at the cut end carries over.
                let mut epochs: Vec<(i32, i64)> = Vec::new();
                if let Some(&(epoch, _)) = e.epochs.iter().rev().find(|&&(_, f)| f <= r.end) {
                    let from = e
                        .epochs
                        .iter()
                        .find(|&&(ep, f)| ep == epoch && f >= r.end)
                        .map_or(r.end, |&(_, f)| f);
                    epochs.push((epoch, from.max(r.end)));
                }
                for &(epoch, from) in e.epochs.iter().filter(|&&(_, f)| f > r.end) {
                    push_epoch(&mut epochs, epoch, from);
                }
                out.push(Extent {
                    start: r.end,
                    end: e.end,
                    epochs,
                });
            }
        }
        self.extents = out;
    }

    /// The newest epoch seen in cached records, with the first offset at
    /// which it was seen and the end of the extent that holds it.
    pub fn newest_epoch(&self) -> Option<NewestEpoch> {
        self.extents.iter().rev().find_map(|e| {
            e.epochs.last().map(|&(epoch, first_offset)| NewestEpoch {
                epoch,
                first_offset,
                cached_end: e.end,
            })
        })
    }

    /// Every distinct `(epoch, first offset)`, ascending by offset.
    pub fn all_epochs(&self) -> Vec<(i32, i64)> {
        let mut out = Vec::new();
        for e in &self.extents {
            for &(ep, from) in &e.epochs {
                push_epoch(&mut out, ep, from);
            }
        }
        out
    }

    /// Lowest and highest covered offsets (`[low, high)`).
    pub fn bounds(&self) -> Option<Range<i64>> {
        Some(self.extents.first()?.start..self.extents.last()?.end)
    }

    /// Total number of offsets covered.
    pub fn covered_offsets(&self) -> i64 {
        self.extents.iter().map(|e| e.end - e.start).sum()
    }
}

/// See [`Extents::newest_epoch`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NewestEpoch {
    pub epoch: i32,
    pub first_offset: i64,
    /// Exclusive end of the cached range that contains records of this epoch.
    pub cached_end: i64,
}

pub(crate) fn push_epoch(epochs: &mut Vec<(i32, i64)>, epoch: i32, from: i64) {
    if epoch < 0 {
        return;
    }
    if epochs.last().is_some_and(|&(e, _)| e == epoch) {
        return;
    }
    epochs.push((epoch, from));
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn insert_merges_touching_and_overlapping() {
        let mut x = Extents::default();
        x.insert(10, 20, vec![(1, 10)]);
        x.insert(30, 40, vec![(2, 30)]);
        assert_eq!(x.len(), 2);
        x.insert(20, 30, vec![(1, 25)]);
        assert_eq!(x.len(), 1);
        let e = x.iter().next().unwrap();
        assert_eq!((e.start, e.end), (10, 40));
        assert_eq!(e.epochs, vec![(1, 10), (2, 30)]);
        x.insert(0, 15, vec![]);
        assert_eq!(x.bounds(), Some(0..40));
    }

    #[test]
    fn missing_and_covered_partition_the_range() {
        let mut x = Extents::default();
        x.insert(10, 20, vec![]);
        x.insert(30, 40, vec![]);
        assert_eq!(x.missing(&(0..50)), vec![0..10, 20..30, 40..50]);
        assert_eq!(x.covered(&(15..35)), vec![15..20, 30..35]);
        assert!(x.covers(&(12..18)));
        assert!(!x.covers(&(12..32)));
        assert!(x.covers(&(5..5)));
        assert_eq!(x.missing(&(12..18)), Vec::<Range<i64>>::new());
    }

    #[test]
    fn cut_splits_and_keeps_epochs() {
        let mut x = Extents::default();
        x.insert(0, 100, vec![(1, 0), (2, 50), (3, 80)]);
        x.cut(&(40..60));
        let v: Vec<_> = x.iter().cloned().collect();
        assert_eq!(v.len(), 2);
        assert_eq!(v[0].epochs, vec![(1, 0)]);
        assert_eq!((v[1].start, v[1].end), (60, 100));
        assert_eq!(v[1].epochs, vec![(2, 60), (3, 80)]);
        x.cut(&(0..1000));
        assert!(x.is_empty());
    }

    #[test]
    fn newest_epoch_is_from_the_last_extent_with_epochs() {
        let mut x = Extents::default();
        x.insert(0, 10, vec![(4, 0)]);
        x.insert(20, 30, vec![]);
        let n = x.newest_epoch().unwrap();
        assert_eq!((n.epoch, n.first_offset, n.cached_end), (4, 0, 10));
    }

    #[test]
    fn randomized_against_a_bitmap_model() {
        let mut rng = fastrand::Rng::with_seed(7);
        for _ in 0..200 {
            let mut x = Extents::default();
            let mut model = [false; 200];
            for _ in 0..30 {
                let a = rng.i64(0..200);
                let b = rng.i64(a..=200);
                if rng.bool() {
                    x.insert(a, b, vec![]);
                    model[a as usize..b as usize].fill(true);
                } else {
                    x.cut(&(a..b));
                    model[a as usize..b as usize].fill(false);
                }
            }
            for (i, &m) in model.iter().enumerate() {
                assert_eq!(x.containing(i as i64).is_some(), m, "offset {i}");
            }
            // Sorted, disjoint, and merged (never touching).
            let v: Vec<_> = x.iter().collect();
            assert!(v.windows(2).all(|w| w[0].end < w[1].start));
            let all = x.missing(&(0..200));
            let miss: i64 = all.iter().map(|r| r.end - r.start).sum();
            assert_eq!(miss + x.covered_offsets(), 200);
        }
    }
}
