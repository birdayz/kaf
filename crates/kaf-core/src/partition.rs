//! Partitioners of common Kafka clients (RFC 0006).
//!
//! Which partition a key lands on is decided by the producer, so kaf can mimic
//! the client that wrote the data.

use std::fmt;
use std::str::FromStr;

/// Key-hashing strategies of real clients. Keyless records are handled by the
/// producer (sticky / random / round robin) and are not covered here.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Partitioner {
    /// Java client, Kafka Streams, franz-go default: `(murmur2(key) & 0x7fffffff) % n`.
    Java,
    /// librdkafka default (`consistent_random`): `crc32(key) % n`, unsigned.
    /// Used by confluent-kafka-{go,python,dotnet}, kcat, node-rdkafka.
    Librdkafka,
    /// librdkafka `murmur2_random`, identical placement to Java for keyed records.
    LibrdkafkaMurmur2,
    /// sarama default and kaf 0.2: FNV-1a 32 with sarama's sign handling.
    Sarama,
    /// sarama `NewReferenceHashPartitioner`: FNV-1a 32, Java-style abs.
    SaramaReference,
}

impl Partitioner {
    pub const ALL: [Partitioner; 5] = [
        Self::Java,
        Self::Librdkafka,
        Self::LibrdkafkaMurmur2,
        Self::Sarama,
        Self::SaramaReference,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::Java => "java",
            Self::Librdkafka => "librdkafka",
            Self::LibrdkafkaMurmur2 => "librdkafka-murmur2",
            Self::Sarama => "sarama",
            Self::SaramaReference => "sarama-reference",
        }
    }

    /// Whether this client sends records with an empty (not null) key to a
    /// random partition. librdkafka's `consistent_random` hashes only
    /// non-empty keys (`rd_kafka_msg_partitioner_consistent_random`:
    /// `if (keylen == 0) return random`); the others hash the empty key.
    pub fn randomizes_empty_key(self) -> bool {
        self == Self::Librdkafka
    }

    /// Like [`partition`](Self::partition), but `None` when the client picks
    /// a random partition for this key (an empty key with librdkafka).
    pub fn partition_of(self, key: &[u8], partitions: i32) -> Option<i32> {
        if key.is_empty() && self.randomizes_empty_key() {
            return None;
        }
        Some(self.partition(key, partitions))
    }

    /// Partition for a key by its hash. `partitions` must be positive. For an
    /// empty key with librdkafka this is crc32("") and not what that client
    /// does (random): use [`partition_of`](Self::partition_of) when mimicking.
    pub fn partition(self, key: &[u8], partitions: i32) -> i32 {
        assert!(partitions > 0, "partition count must be positive");
        match self {
            Self::Java | Self::LibrdkafkaMurmur2 => {
                (murmur2(key) & 0x7fff_ffff) as i32 % partitions
            }
            Self::Librdkafka => (crc32fast::hash(key) % partitions as u32) as i32,
            Self::Sarama => {
                let p = (fnv1a32(key) as i32) % partitions;
                if p < 0 { -p } else { p }
            }
            Self::SaramaReference => (fnv1a32(key) as i32 & 0x7fff_ffff) % partitions,
        }
    }
}

impl fmt::Display for Partitioner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

#[derive(Debug, thiserror::Error)]
#[error(
    "unknown partitioner {0:?}; expected one of: java, librdkafka, librdkafka-murmur2, sarama, sarama-reference"
)]
pub struct UnknownPartitioner(pub String);

impl FromStr for Partitioner {
    type Err = UnknownPartitioner;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ok(match s.to_ascii_lowercase().as_str() {
            "java" | "jvm" | "murmur2" | "franz-go" | "kafka-streams" => Self::Java,
            "librdkafka" | "crc32" | "consistent_random" | "consistent-random" => Self::Librdkafka,
            "librdkafka-murmur2" | "murmur2_random" => Self::LibrdkafkaMurmur2,
            "sarama" | "fnv" | "hash" | "kaf-0.2" => Self::Sarama,
            "sarama-reference" => Self::SaramaReference,
            _ => return Err(UnknownPartitioner(s.to_string())),
        })
    }
}

/// Kafka's murmur2 (`org.apache.kafka.common.utils.Utils.murmur2`).
pub fn murmur2(data: &[u8]) -> u32 {
    const SEED: u32 = 0x9747_b28c;
    const M: u32 = 0x5bd1_e995;
    const R: u32 = 24;
    let len = data.len();
    let mut h = SEED ^ len as u32;
    let (chunks, rest) = data.as_chunks::<4>();
    for c in chunks {
        let mut k = u32::from_le_bytes(*c);
        k = k.wrapping_mul(M);
        k ^= k >> R;
        k = k.wrapping_mul(M);
        h = h.wrapping_mul(M);
        h ^= k;
    }
    if rest.len() >= 3 {
        h ^= (rest[2] as u32) << 16;
    }
    if rest.len() >= 2 {
        h ^= (rest[1] as u32) << 8;
    }
    if !rest.is_empty() {
        h ^= rest[0] as u32;
        h = h.wrapping_mul(M);
    }
    h ^= h >> 13;
    h = h.wrapping_mul(M);
    h ^= h >> 15;
    h
}

fn fnv1a32(data: &[u8]) -> u32 {
    data.iter().fold(0x811c_9dc5u32, |h, b| {
        (h ^ *b as u32).wrapping_mul(0x0100_0193)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn librdkafka_randomizes_only_empty_keys() {
        assert_eq!(Partitioner::Librdkafka.partition_of(b"", 12), None);
        assert!(Partitioner::Librdkafka.partition_of(b"a", 12).is_some());
        for p in [
            Partitioner::Java,
            Partitioner::LibrdkafkaMurmur2,
            Partitioner::Sarama,
            Partitioner::SaramaReference,
        ] {
            assert_eq!(p.partition_of(b"", 12), Some(p.partition(b"", 12)), "{p}");
        }
    }

    #[test]
    fn murmur2_matches_kafka_utils_test_vectors() {
        // org.apache.kafka.common.utils.UtilsTest#testMurmur2
        let cases: [(&[u8], i32); 6] = [
            (b"21", -973932308),
            (b"foobar", -790332482),
            (b"a-little-bit-long-string", -985981536),
            (b"a-little-bit-longer-string", -1486304829),
            (
                b"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8",
                -58897971,
            ),
            (b"abc", 479470107),
        ];
        for (key, want) in cases {
            assert_eq!(
                murmur2(key) as i32,
                want,
                "{}",
                String::from_utf8_lossy(key)
            );
        }
    }

    #[test]
    fn murmur2_agrees_with_krafka() {
        for len in 0..64usize {
            let key: Vec<u8> = (0..len as u8)
                .map(|b| b.wrapping_mul(37).wrapping_add(11))
                .collect();
            assert_eq!(murmur2(&key), krafka::producer::murmur2(&key), "len {len}");
        }
    }

    #[test]
    fn fnv_and_crc_reference_values() {
        assert_eq!(fnv1a32(b""), 0x811c_9dc5);
        assert_eq!(fnv1a32(b"a"), 0xe40c_292c);
        assert_eq!(fnv1a32(b"foobar"), 0xbf9c_f968);
        assert_eq!(crc32fast::hash(b"123456789"), 0xcbf4_3926);
    }

    #[test]
    fn sarama_sign_handling() {
        // fnv1a32("") as i32 is negative: sarama negates the remainder,
        // reference/Java style masks the sign bit first.
        let h = fnv1a32(b"") as i32;
        assert!(h < 0);
        assert_eq!(Partitioner::Sarama.partition(b"", 7), (h % 7).abs());
        assert_eq!(
            Partitioner::SaramaReference.partition(b"", 7),
            (h & 0x7fff_ffff) % 7
        );
    }

    #[test]
    fn partitions_in_range_and_aliases() {
        for p in Partitioner::ALL {
            for n in 1..20 {
                for key in [&b""[..], b"k", b"customer-42", &[0xff; 9]] {
                    let got = p.partition(key, n);
                    assert!((0..n).contains(&got), "{p} {n}");
                }
            }
        }
        assert_eq!("jvm".parse::<Partitioner>().unwrap(), Partitioner::Java);
        assert_eq!("hash".parse::<Partitioner>().unwrap(), Partitioner::Sarama);
        assert!("nope".parse::<Partitioner>().is_err());
    }
}
