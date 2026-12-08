//! Live-view helpers shared by the interactive front ends (RFC 0003 "Shared
//! browse model"): rates from monotonically growing counters (watermarks,
//! committed offsets) and bounded histories for sparklines and charts.

use std::collections::{HashMap, VecDeque};
use std::hash::Hash;
use std::time::Instant;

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
