//! Produce partitioning strategies (RFC 0006 "Partitioners").
//!
//! Keyed records hash like the client being mimicked; keyless records follow
//! that client's keyless strategy. `java` is left to the engine's built-in
//! partitioner, which is murmur2 plus KIP-794 uniform sticky, exactly the
//! Java client's behavior.

use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use kaf_client::RecordPartitioner;

use crate::partition::{Partitioner, UnknownPartitioner};

/// How `kaf produce` picks partitions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Strategy {
    /// Hash keys like a client; keyless records per that client.
    Hash(Partitioner),
    /// Ignore keys, cycle through partitions.
    RoundRobin,
    /// Ignore keys, random partition per record.
    Random,
    /// Ignore keys, stay on one partition for a while, then move on.
    Sticky,
}

impl Default for Strategy {
    fn default() -> Self {
        Self::Hash(Partitioner::Java)
    }
}

impl fmt::Display for Strategy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Hash(p) => p.fmt(f),
            Self::RoundRobin => f.write_str("round-robin"),
            Self::Random => f.write_str("random"),
            Self::Sticky => f.write_str("sticky"),
        }
    }
}

impl FromStr for Strategy {
    type Err = UnknownPartitioner;

    /// Also accepts kaf 0.2's `jvm`, `rand`, `rr` and `hash`.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(match s.to_ascii_lowercase().as_str() {
            "round-robin" | "roundrobin" | "rr" => Self::RoundRobin,
            "random" | "rand" => Self::Random,
            "sticky" => Self::Sticky,
            _ => Self::Hash(s.parse().map_err(|_| {
                UnknownPartitioner(format!(
                    "{s}\"; expected one of: java, librdkafka, librdkafka-murmur2, sarama, sarama-reference, round-robin, random, sticky (\"",
                ))
            })?),
        })
    }
}

/// Records sent to one partition before `sticky` moves on.
const STICKY_RECORDS: usize = 1000;

#[derive(Clone, Copy, Debug)]
enum Keyless {
    Random,
    RoundRobin,
    Sticky,
}

struct Impl {
    hash: Option<Partitioner>,
    keyless: Keyless,
    counter: AtomicUsize,
    sticky: Mutex<Option<(i32, usize)>>,
}

impl RecordPartitioner for Impl {
    fn partition(&self, key: Option<&[u8]>, partitions: i32) -> i32 {
        let n = partitions.max(1);
        if let (Some(p), Some(key)) = (self.hash, key) {
            // librdkafka sends empty keys to a random partition; fall through.
            if let Some(partition) = p.partition_of(key, n) {
                return partition;
            }
        }
        match self.keyless {
            Keyless::Random => fastrand::i32(0..n),
            Keyless::RoundRobin => {
                (self.counter.fetch_add(1, Ordering::Relaxed) % n as usize) as i32
            }
            Keyless::Sticky => {
                let mut s = self.sticky.lock().unwrap_or_else(|e| e.into_inner());
                match &mut *s {
                    Some((p, count)) if *count < STICKY_RECORDS && *p < n => {
                        *count += 1;
                        *p
                    }
                    other => {
                        let prev = other.map(|(p, _)| p);
                        let mut next = fastrand::i32(0..n);
                        if n > 1 && Some(next) == prev {
                            next = (next + 1) % n;
                        }
                        *other = Some((next, 1));
                        next
                    }
                }
            }
        }
    }
}

impl Strategy {
    /// The partitioner to hand to the producer; `None` means the engine's
    /// built-in (Java-identical) one.
    pub fn record_partitioner(self) -> Option<Arc<dyn RecordPartitioner>> {
        let (hash, keyless) = match self {
            Self::Hash(Partitioner::Java) => return None,
            // librdkafka and sarama pick a random partition for null keys.
            Self::Hash(p) => (Some(p), Keyless::Random),
            Self::RoundRobin => (None, Keyless::RoundRobin),
            Self::Random => (None, Keyless::Random),
            Self::Sticky => (None, Keyless::Sticky),
        };
        Some(Arc::new(Impl {
            hash,
            keyless,
            counter: AtomicUsize::new(0),
            sticky: Mutex::new(None),
        }))
    }

    /// The partition a key maps to, for key-routed lookups; `None` when this
    /// strategy ignores keys.
    pub fn partition_for_key(self, key: &[u8], partitions: i32) -> Option<i32> {
        match self {
            // None for an empty librdkafka key: it lands anywhere.
            Self::Hash(p) => p.partition_of(key, partitions.max(1)),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn parses_names_and_kaf_02_aliases() {
        assert_eq!(
            "jvm".parse::<Strategy>().unwrap(),
            Strategy::Hash(Partitioner::Java)
        );
        assert_eq!(
            "hash".parse::<Strategy>().unwrap(),
            Strategy::Hash(Partitioner::Sarama)
        );
        assert_eq!("rr".parse::<Strategy>().unwrap(), Strategy::RoundRobin);
        assert_eq!("rand".parse::<Strategy>().unwrap(), Strategy::Random);
        assert_eq!("sticky".parse::<Strategy>().unwrap(), Strategy::Sticky);
        let e = "nope".parse::<Strategy>().unwrap_err().to_string();
        assert!(e.contains("round-robin"), "{e}");
    }

    #[test]
    fn java_uses_builtin() {
        assert!(Strategy::default().record_partitioner().is_none());
    }

    #[test]
    fn keyed_records_hash_like_the_client() {
        let p = Strategy::Hash(Partitioner::Librdkafka)
            .record_partitioner()
            .unwrap();
        for key in [&b"a"[..], b"customer-42"] {
            assert_eq!(
                p.partition(Some(key), 12),
                Partitioner::Librdkafka.partition(key, 12)
            );
        }
    }

    #[test]
    fn librdkafka_empty_key_is_random_and_unroutable() {
        let s = Strategy::Hash(Partitioner::Librdkafka);
        let p = s.record_partitioner().unwrap();
        let seen: HashSet<i32> = (0..200).map(|_| p.partition(Some(b""), 4)).collect();
        assert_eq!(seen.len(), 4);
        assert_eq!(s.partition_for_key(b"", 4), None);
        assert!(s.partition_for_key(b"k", 4).is_some());
        // Other clients hash the empty key.
        let sarama = Strategy::Hash(Partitioner::Sarama);
        assert_eq!(
            sarama.partition_for_key(b"", 4),
            Some(Partitioner::Sarama.partition(b"", 4))
        );
        let sp = sarama.record_partitioner().unwrap();
        assert!(
            (0..50).all(|_| sp.partition(Some(b""), 4) == Partitioner::Sarama.partition(b"", 4))
        );
    }

    #[test]
    fn keyless_records_spread() {
        // audit P1: keyless records must not all land on one partition.
        for s in [
            Strategy::Hash(Partitioner::Sarama),
            Strategy::Random,
            Strategy::RoundRobin,
        ] {
            let p = s.record_partitioner().unwrap();
            let seen: HashSet<i32> = (0..200).map(|_| p.partition(None, 4)).collect();
            assert_eq!(seen.len(), 4, "{s}");
        }
        let rr = Strategy::RoundRobin.record_partitioner().unwrap();
        assert_eq!(
            (0..6).map(|_| rr.partition(None, 3)).collect::<Vec<_>>(),
            [0, 1, 2, 0, 1, 2]
        );
        let sticky = Strategy::Sticky.record_partitioner().unwrap();
        let first = sticky.partition(Some(b"k"), 4);
        assert!((1..STICKY_RECORDS).all(|_| sticky.partition(Some(b"x"), 4) == first));
        assert_ne!(sticky.partition(None, 4), first);
    }
}
