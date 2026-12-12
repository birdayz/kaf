//! Which partitioner explains where keys landed (RFC 0006 "Verification").

use serde::Serialize;

use crate::partition::Partitioner;

/// Share of keyed records at or above which a partitioner counts as the
/// explanation.
pub const EXPLAINS: f64 = 0.9;

/// Tally of observed (key, partition) pairs against every known partitioner.
#[derive(Clone, Debug)]
pub struct PlacementCheck {
    partitions: i32,
    keyed: u64,
    unkeyed: u64,
    matches: Vec<u64>,
}

/// One partitioner's agreement with the observed placement.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Agreement {
    pub partitioner: &'static str,
    pub matches: u64,
    /// Percentage of keyed records, 0-100.
    pub percent: f64,
}

/// The outcome of a check.
#[derive(Clone, Debug, Serialize)]
pub struct PlacementReport {
    pub partitions: i32,
    pub keyed: u64,
    pub unkeyed: u64,
    /// Best first; ties keep the order of [`Partitioner::ALL`].
    pub agreement: Vec<Agreement>,
    /// Partitioners that explain at least [`EXPLAINS`] of keyed records, all
    /// with the best score (e.g. `java` and `librdkafka-murmur2` hash
    /// identically).
    pub explained_by: Vec<&'static str>,
}

impl PlacementCheck {
    /// `partitions` is the topic's current partition count.
    pub fn new(partitions: i32) -> Self {
        Self {
            partitions: partitions.max(1),
            keyed: 0,
            unkeyed: 0,
            matches: vec![0; Partitioner::ALL.len()],
        }
    }

    /// Adds one record; `key` is `None` for a null key.
    pub fn observe(&mut self, key: Option<&[u8]>, partition: i32) {
        let Some(key) = key else {
            self.unkeyed += 1;
            return;
        };
        self.keyed += 1;
        for (m, p) in self.matches.iter_mut().zip(Partitioner::ALL) {
            // A random choice (empty librdkafka key) is consistent with any partition.
            if p.partition_of(key, self.partitions)
                .is_none_or(|expected| expected == partition)
            {
                *m += 1;
            }
        }
    }

    pub fn report(&self) -> PlacementReport {
        let pct = |m: u64| {
            if self.keyed == 0 {
                0.0
            } else {
                (m as f64 * 1000.0 / self.keyed as f64).round() / 10.0
            }
        };
        let mut agreement: Vec<Agreement> = Partitioner::ALL
            .iter()
            .zip(&self.matches)
            .map(|(p, &m)| Agreement {
                partitioner: p.name(),
                matches: m,
                percent: pct(m),
            })
            .collect();
        agreement.sort_by_key(|a| std::cmp::Reverse(a.matches)); // stable
        let best = agreement.first().map_or(0, |a| a.matches);
        let explained_by =
            if self.keyed > 0 && self.partitions > 1 && best as f64 / self.keyed as f64 >= EXPLAINS
            {
                agreement
                    .iter()
                    .filter(|a| a.matches == best)
                    .map(|a| a.partitioner)
                    .collect()
            } else {
                Vec::new()
            };
        PlacementReport {
            partitions: self.partitions,
            keyed: self.keyed,
            unkeyed: self.unkeyed,
            agreement,
            explained_by,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys() -> Vec<Vec<u8>> {
        (0..200)
            .map(|i| format!("customer-{i}").into_bytes())
            .collect()
    }

    #[test]
    fn identifies_the_writer() {
        for writer in [
            Partitioner::Librdkafka,
            Partitioner::Sarama,
            Partitioner::Java,
        ] {
            let mut c = PlacementCheck::new(12);
            for k in keys() {
                c.observe(Some(&k), writer.partition(&k, 12));
            }
            for _ in 0..4 {
                c.observe(None, 3);
            }
            let r = c.report();
            assert_eq!((r.keyed, r.unkeyed), (200, 4));
            assert!(r.explained_by.contains(&writer.name()), "{writer}: {r:?}");
            assert_eq!(r.agreement[0].percent, 100.0);
        }
    }

    #[test]
    fn empty_keys_do_not_count_against_librdkafka() {
        let mut c = PlacementCheck::new(12);
        for p in 0..12 {
            c.observe(Some(b""), p);
        }
        let r = c.report();
        let lib = r.agreement.iter().find(|a| a.partitioner == "librdkafka");
        assert_eq!(lib.map(|a| a.matches), Some(12));
    }

    #[test]
    fn java_and_murmur2_random_tie() {
        let mut c = PlacementCheck::new(8);
        for k in keys() {
            c.observe(Some(&k), Partitioner::Java.partition(&k, 8));
        }
        assert_eq!(c.report().explained_by, ["java", "librdkafka-murmur2"]);
    }

    #[test]
    fn nothing_explains_arbitrary_placement() {
        let mut c = PlacementCheck::new(12);
        for (i, k) in keys().iter().enumerate() {
            // Round-robin placement, ignoring the key.
            c.observe(Some(k), (i % 12) as i32);
        }
        let r = c.report();
        assert!(r.explained_by.is_empty(), "{r:?}");
        assert!(r.agreement[0].percent < 30.0);
    }

    #[test]
    fn single_partition_and_empty_are_inconclusive() {
        let mut c = PlacementCheck::new(1);
        c.observe(Some(b"k"), 0);
        assert!(c.report().explained_by.is_empty());
        assert!(PlacementCheck::new(4).report().explained_by.is_empty());
    }

    #[test]
    fn tolerates_some_misplaced_records() {
        let mut c = PlacementCheck::new(12);
        for (i, k) in keys().iter().enumerate() {
            let p = Partitioner::Librdkafka.partition(k, 12);
            c.observe(Some(k), if i % 20 == 0 { (p + 1) % 12 } else { p });
        }
        let r = c.report();
        assert_eq!(r.explained_by, ["librdkafka"]);
        assert_eq!(r.agreement[0].percent, 95.0);
    }
}
