//! Live-view helpers shared by the interactive front ends (RFC 0003 "Shared
//! browse model"): rates from monotonically growing counters (watermarks,
//! committed offsets) and bounded histories for sparklines and charts.

use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::time::Instant;

use crate::record::format::DecodedRecord;

/// How many records a [`RecordBuffer`] keeps by default (RFC 0003).
pub const DEFAULT_RECORD_CAPACITY: usize = 100_000;

/// Where new records go in a [`RecordBuffer`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum RecordOrder {
    /// Arrival order: what a live tail shows; cheap.
    #[default]
    Arrival,
    /// Sorted by record timestamp across partitions (ties keep arrival
    /// order), so a multi-partition topic reads chronologically.
    Timestamp,
}

/// Bounded buffer of the records a front end shows, with stable identities.
///
/// Fed by background fetch tasks; the oldest records are dropped when it is
/// full. Every record gets a **sequence number** that never changes and is
/// never reused, so selections, bookmarks and "load older" survive drops and
/// sorted insertions. Indexes (`0..len`) are positions in the current order.
#[derive(Debug)]
pub struct RecordBuffer {
    items: VecDeque<(u64, DecodedRecord)>,
    capacity: usize,
    order: RecordOrder,
    next_seq: u64,
    oldest_seq: u64,
    received: u64,
    dropped: u64,
    version: u64,
}

impl Default for RecordBuffer {
    fn default() -> Self {
        Self::new(DEFAULT_RECORD_CAPACITY, RecordOrder::Arrival)
    }
}

impl RecordBuffer {
    pub fn new(capacity: usize, order: RecordOrder) -> Self {
        Self {
            items: VecDeque::new(),
            capacity: capacity.max(1),
            order,
            // Room below for `prepend` (history paging): sequence numbers
            // of older records count down from the oldest one.
            next_seq: 1 << 40,
            oldest_seq: 1 << 40,
            received: 0,
            dropped: 0,
            version: 0,
        }
    }

    pub fn len(&self) -> usize {
        self.items.len()
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub fn order(&self) -> RecordOrder {
        self.order
    }

    /// Total records ever pushed (since the last [`clear`](Self::clear)).
    pub fn received(&self) -> u64 {
        self.received
    }

    /// Records dropped because the buffer was full.
    pub fn dropped(&self) -> u64 {
        self.dropped
    }

    /// Changes whenever the contents change; lets views cache derived lists.
    pub fn version(&self) -> u64 {
        self.version
    }

    pub fn get(&self, index: usize) -> Option<&DecodedRecord> {
        self.items.get(index).map(|(_, r)| r)
    }

    /// Stable sequence number of the record at `index`.
    pub fn seq(&self, index: usize) -> Option<u64> {
        self.items.get(index).map(|(s, _)| *s)
    }

    /// Current position of the record with sequence number `seq`.
    pub fn index_of(&self, seq: u64) -> Option<usize> {
        // Arrival order keeps sequence numbers ascending but not contiguous
        // (timestamp-order drops can remove middle ones): binary search.
        // Timestamp order may not be sorted by seq, so search linearly from
        // the end (recent records are likeliest).
        if self.order == RecordOrder::Arrival {
            return self.items.binary_search_by_key(&seq, |(s, _)| *s).ok();
        }
        self.items.iter().rposition(|(s, _)| *s == seq)
    }

    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &DecodedRecord> {
        self.items.iter().map(|(_, r)| r)
    }

    /// Switches the order. Going to `Timestamp` sorts what is there.
    pub fn set_order(&mut self, order: RecordOrder) {
        if self.order == order {
            return;
        }
        self.order = order;
        if order == RecordOrder::Timestamp {
            self.items
                .make_contiguous()
                .sort_by_key(|(seq, r)| (r.record.timestamp, *seq));
        } else {
            self.items.make_contiguous().sort_by_key(|(seq, _)| *seq);
        }
        self.version += 1;
    }

    /// Adds records; returns how many old records were dropped from the front.
    pub fn extend(&mut self, records: impl IntoIterator<Item = DecodedRecord>) -> usize {
        let mut changed = false;
        for r in records {
            changed = true;
            let seq = self.next_seq;
            self.next_seq += 1;
            self.received += 1;
            match self.order {
                RecordOrder::Arrival => self.items.push_back((seq, r)),
                RecordOrder::Timestamp => {
                    let ts = r.record.timestamp;
                    // After every record with a timestamp <= ts (stable).
                    let at = self
                        .items
                        .partition_point(|(_, x)| x.record.timestamp <= ts);
                    self.items.insert(at, (seq, r));
                }
            }
        }
        let excess = self.items.len().saturating_sub(self.capacity);
        if excess > 0 {
            self.items.drain(..excess);
            self.dropped += excess as u64;
        }
        if changed {
            self.version += 1;
        }
        excess
    }

    /// Adds records older than everything in the buffer (history paging,
    /// RFC 0010), given oldest first. They get sequence numbers just below the
    /// current oldest, so existing numbers stay valid. When the buffer is
    /// full the newest records are dropped to make room. Timestamp order
    /// inserts them where they sort. Returns how many were added.
    pub fn prepend(&mut self, records: impl IntoIterator<Item = DecodedRecord>) -> usize {
        let rows: Vec<DecodedRecord> = records.into_iter().collect();
        let n = rows.len();
        if n == 0 {
            return 0;
        }
        if self.order == RecordOrder::Timestamp {
            self.extend(rows);
            return n;
        }
        // Neither the append nor prepend counter can reuse the identity of
        // a dropped record: a bookmark could otherwise refer to new content.
        for r in rows.into_iter().rev() {
            self.oldest_seq -= 1;
            self.items.push_front((self.oldest_seq, r));
        }
        self.received += n as u64;
        let excess = self.items.len().saturating_sub(self.capacity);
        if excess > 0 {
            let keep = self.items.len() - excess;
            self.items.truncate(keep);
            self.dropped += excess as u64;
        }
        self.version += 1;
        n
    }

    pub fn clear(&mut self) {
        self.items.clear();
        self.received = 0;
        self.dropped = 0;
        self.version += 1;
    }
}

/// A bounded series of samples, oldest first.
#[derive(Clone, Debug, Default)]
pub struct History {
    values: VecDeque<f64>,
    capacity: usize,
}

impl History {
    pub fn new(capacity: usize) -> Self {
        Self {
            values: VecDeque::with_capacity(capacity),
            capacity: capacity.max(1),
        }
    }

    pub fn push(&mut self, v: f64) {
        if self.values.len() == self.capacity {
            self.values.pop_front();
        }
        self.values.push_back(v);
    }

    pub fn last(&self) -> Option<f64> {
        self.values.back().copied()
    }

    pub fn to_vec(&self) -> Vec<f64> {
        self.values.iter().copied().collect()
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }
}

/// Per-second rates of counters such as the summed high watermarks of a
/// topic (records/s) or the committed offsets of a group (records consumed/s).
///
/// A counter that goes backwards (topic recreated, offsets reset) starts a new
/// series instead of producing a negative rate.
#[derive(Debug)]
pub struct Rates<K> {
    series: HashMap<K, Series>,
    capacity: usize,
}

#[derive(Debug)]
struct Series {
    last_at: Instant,
    last_total: u64,
    history: History,
}

impl<K: Eq + Hash + Clone> Rates<K> {
    /// Keeps the last `capacity` rates per key.
    pub fn new(capacity: usize) -> Self {
        Self {
            series: HashMap::new(),
            capacity,
        }
    }

    /// Records counter `total` for `key` at `at`; returns the rate since the
    /// previous observation, or `None` for the first one.
    pub fn observe(&mut self, key: &K, at: Instant, total: u64) -> Option<f64> {
        let capacity = self.capacity;
        let s = self.series.entry(key.clone()).or_insert_with(|| Series {
            last_at: at,
            last_total: total,
            history: History::new(capacity),
        });
        let secs = at.saturating_duration_since(s.last_at).as_secs_f64();
        if total < s.last_total {
            *s = Series {
                last_at: at,
                last_total: total,
                history: History::new(capacity),
            };
            return None;
        }
        if secs <= 0.0 {
            return None;
        }
        let rate = (total - s.last_total) as f64 / secs;
        s.last_at = at;
        s.last_total = total;
        s.history.push(rate);
        Some(rate)
    }

    /// Latest rate for `key`.
    pub fn rate(&self, key: &K) -> Option<f64> {
        self.series.get(key)?.history.last()
    }

    /// Rate history for `key`, oldest first.
    pub fn history(&self, key: &K) -> Vec<f64> {
        self.series
            .get(key)
            .map(|s| s.history.to_vec())
            .unwrap_or_default()
    }

    /// Forgets keys that no longer exist (deleted topics).
    pub fn retain(&mut self, keep: impl Fn(&K) -> bool) {
        self.series.retain(|k, _| keep(k));
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::record::Record;

    fn rec(partition: i32, offset: i64, ts: i64) -> DecodedRecord {
        DecodedRecord::plain(Record {
            topic: "t".into(),
            partition,
            offset,
            timestamp: ts,
            timestamp_type: Default::default(),
            headers: Vec::new(),
            key: None,
            value: None,
        })
    }

    #[test]
    fn buffer_drops_oldest_and_keeps_stable_seqs() {
        let mut b = RecordBuffer::new(3, RecordOrder::Arrival);
        assert_eq!(b.extend((0..2).map(|i| rec(0, i, i))), 0);
        let seq1 = b.seq(1).unwrap();
        assert_eq!(b.extend((2..5).map(|i| rec(0, i, i))), 2);
        assert_eq!(b.len(), 3);
        assert_eq!(b.dropped(), 2);
        assert_eq!(b.received(), 5);
        assert_eq!(b.get(0).unwrap().record.offset, 2);
        assert_eq!(b.index_of(seq1), None, "dropped records are gone");
        let seq4 = b.seq(2).unwrap();
        assert_eq!(b.index_of(seq4), Some(2));
    }

    #[test]
    fn index_of_survives_gaps_left_by_timestamp_order_drops() {
        let mut b = RecordBuffer::new(3, RecordOrder::Timestamp);
        b.extend([rec(0, 0, 50), rec(0, 1, 10), rec(0, 2, 60), rec(0, 3, 70)]);
        // The second arrival had the lowest timestamp and was dropped.
        b.set_order(RecordOrder::Arrival);
        let seqs: Vec<u64> = (0..b.len()).map(|i| b.seq(i).unwrap()).collect();
        let first = seqs[0];
        assert_eq!(seqs, [first, first + 2, first + 3]);
        for (i, s) in seqs.iter().enumerate() {
            assert_eq!(b.index_of(*s), Some(i));
        }
        assert_eq!(b.index_of(first + 1), None);
    }

    #[test]
    fn prepend_adds_older_records_with_stable_sequence_numbers() {
        let mut b = RecordBuffer::new(5, RecordOrder::Arrival);
        b.extend((10..13).map(|i| rec(0, i, i)));
        let seq = b.seq(1).unwrap();
        let dropped = b.seq(2).unwrap();
        assert_eq!(b.prepend((7..10).map(|i| rec(0, i, i))), 3);
        let offsets: Vec<i64> = b.iter().map(|r| r.record.offset).collect();
        assert_eq!(offsets, [7, 8, 9, 10, 11], "newest dropped at capacity");
        assert_eq!(b.get(b.index_of(seq).unwrap()).unwrap().record.offset, 11);
        let oldest = b.seq(0).unwrap();
        b.extend([rec(0, 13, 13)]);
        assert_eq!(b.index_of(dropped), None);
        b.prepend([rec(0, 6, 6)]);
        assert_eq!(b.index_of(oldest), None);
        assert_eq!(b.index_of(seq), Some(4));
    }

    #[test]
    fn timestamp_order_merges_partitions_stably() {
        let mut b = RecordBuffer::new(100, RecordOrder::Timestamp);
        b.extend([rec(0, 0, 30), rec(0, 1, 50)]);
        b.extend([rec(1, 0, 10), rec(1, 1, 30), rec(1, 2, 60)]);
        let got: Vec<(i32, i64)> = b
            .iter()
            .map(|r| (r.record.partition, r.record.timestamp))
            .collect();
        assert_eq!(
            got,
            [(1, 10), (0, 30), (1, 30), (0, 50), (1, 60)],
            "ties keep arrival order"
        );
        let seq = b.seq(3).unwrap();
        b.extend([rec(2, 0, 5)]);
        assert_eq!(b.index_of(seq), Some(4), "seq survives insertion before it");
    }

    #[test]
    fn switching_order_resorts_and_bumps_version() {
        let mut b = RecordBuffer::new(10, RecordOrder::Arrival);
        b.extend([rec(0, 0, 20), rec(1, 0, 10)]);
        let v = b.version();
        b.set_order(RecordOrder::Timestamp);
        assert!(b.version() > v);
        assert_eq!(b.get(0).unwrap().record.timestamp, 10);
        b.set_order(RecordOrder::Arrival);
        assert_eq!(b.get(0).unwrap().record.timestamp, 20);
        b.clear();
        assert!(b.is_empty());
        assert_eq!(b.received(), 0);
    }

    #[test]
    fn history_is_bounded() {
        let mut h = History::new(3);
        for v in 0..5 {
            h.push(f64::from(v));
        }
        assert_eq!(h.to_vec(), vec![2.0, 3.0, 4.0]);
        assert_eq!(h.last(), Some(4.0));
    }

    #[test]
    fn rates_from_counter_deltas() {
        let t0 = Instant::now();
        let mut r = Rates::new(10);
        let k = "orders".to_string();
        assert_eq!(r.observe(&k, t0, 1000), None);
        assert_eq!(r.observe(&k, t0 + Duration::from_secs(2), 1100), Some(50.0));
        assert_eq!(r.observe(&k, t0 + Duration::from_secs(3), 1100), Some(0.0));
        assert_eq!(r.history(&k), vec![50.0, 0.0]);
        assert_eq!(r.rate(&k), Some(0.0));
    }

    #[test]
    fn counter_reset_starts_over() {
        let t0 = Instant::now();
        let mut r = Rates::new(10);
        let k = 1;
        r.observe(&k, t0, 500);
        r.observe(&k, t0 + Duration::from_secs(1), 600);
        assert_eq!(r.observe(&k, t0 + Duration::from_secs(2), 10), None);
        assert!(r.history(&k).is_empty());
        assert_eq!(r.observe(&k, t0 + Duration::from_secs(3), 20), Some(10.0));
    }

    #[test]
    fn same_instant_is_ignored_and_retain_forgets() {
        let t0 = Instant::now();
        let mut r = Rates::new(4);
        r.observe(&"a", t0, 1);
        assert_eq!(r.observe(&"a", t0, 5), None);
        r.retain(|k| *k != "a");
        assert_eq!(r.rate(&"a"), None);
    }
}
