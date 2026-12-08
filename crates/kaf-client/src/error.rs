use std::fmt;

/// Errors from the Kafka client facade. Broker error codes are preserved so
/// front ends can give specific hints.
#[derive(Debug, Clone, thiserror::Error)]
pub enum Error {
    /// Invalid connection or operation parameters (caught before any I/O).
    #[error("{0}")]
    Config(String),
    #[error("topic {0} not found")]
    TopicNotFound(String),
    #[error("consumer group {0} not found")]
    GroupNotFound(String),
    /// The broker answered with a Kafka error code.
    #[error("{name}: {message}")]
    Broker {
        code: i16,
        name: String,
        message: String,
    },
    /// Authentication or TLS failure.
    #[error("authentication failed: {0}")]
    Auth(String),
    /// Connection-level failure (DNS, TCP, broker unreachable).
    #[error("network error: {0}")]
    Network(String),
    #[error("timed out: {0}")]
    Timeout(String),
    /// Anything else from the engine.
    #[error("{0}")]
    Other(String),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    /// Kafka error code, if the broker returned one.
    pub fn kafka_code(&self) -> Option<i16> {
        match self {
            Self::Broker { code, .. } => Some(*code),
            _ => None,
        }
    }

    pub(crate) fn from_krafka(e: krafka::error::KrafkaError) -> Self {
        use krafka::error::KrafkaError as K;
        match e {
            K::Broker { code, message, .. } => Self::Broker {
                code: code.to_i16(),
                name: screaming_snake(&format!("{code:?}")),
                message,
            },
            K::Auth { message, source } => Self::Auth(match source {
                Some(s) => format!("{message}: {s}"),
                None => message,
            }),
            K::Network(io) => Self::Network(io.to_string()),
            K::Timeout { operation } => Self::Timeout(operation),
            K::Protocol {
                kind: krafka::error::ProtocolErrorKind::UnknownApiVersion,
                message,
            } => Self::Other(unsupported_message(&message)),
            other => Self::Other(other.to_string()),
        }
    }
}

/// Kafka release that introduced (the versions krafka needs of) an API, for
/// "needs Kafka X.Y+" errors. Measured against docs/broker-compat.md.
const API_SINCE: &[(&str, &str)] = &[
    ("DescribeCluster", "2.8"),
    ("JoinGroup", "2.2"),
    ("SyncGroup", "2.3"),
    ("Heartbeat", "2.3"),
    ("LeaveGroup", "2.3"),
    ("DescribeTopicPartitions", "3.7"),
    ("ConsumerGroupDescribe", "4.0"),
    ("ConsumerGroupHeartbeat", "4.0"),
    ("OffsetDelete", "2.4"),
    ("AlterPartitionReassignments", "2.4"),
    ("ListPartitionReassignments", "2.4"),
    ("IncrementalAlterConfigs", "2.3"),
    ("ElectLeaders", "2.2"),
    ("DeleteRecords", "0.11"),
    ("DescribeLogDirs", "1.0"),
    ("CreatePartitions", "1.0"),
    ("DeleteGroups", "1.1"),
    ("DescribeProducers", "2.8"),
    ("ListTransactions", "3.0"),
    ("DescribeTransactions", "3.0"),
    ("ListOffsets", "3.0"),
];

/// A readable form of krafka's "broker X supports no Y version in v0..=vN" /
/// "Z needs ListOffsets vN, the broker negotiated vM": name the missing API
/// and the Kafka release that has it.
fn unsupported_message(raw: &str) -> String {
    let after = |marker: &str| {
        raw.split_once(marker)
            .and_then(|(_, rest)| rest.split_whitespace().next())
    };
    let api = after("supports no ")
        .or_else(|| after(" needs "))
        .or_else(|| after("does not support "));
    let Some(api) = api else {
        return format!("the broker does not support this request: {raw}");
    };
    match API_SINCE.iter().find(|(name, _)| *name == api) {
        Some((_, since)) => format!(
            "the broker does not support the {api} API (needs Kafka {since}+ or a newer Redpanda); {raw}"
        ),
        None => {
            format!("the broker does not support the {api} API in a version kaf can use; {raw}")
        }
    }
}

/// `TopicAlreadyExists` → `TOPIC_ALREADY_EXISTS`, the name Kafka uses in docs.
fn screaming_snake(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 8);
    for (i, c) in s.chars().enumerate() {
        if c.is_uppercase() && i > 0 {
            out.push('_');
        }
        out.push(c.to_ascii_uppercase());
    }
    out
}

impl fmt::Display for crate::SecurityProtocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn unsupported_api_names_the_kafka_release() {
        let m = super::unsupported_message(
            "broker localhost:9196 supports no DeleteRecords version in v0..=v2",
        );
        assert!(m.contains("DeleteRecords API (needs Kafka 0.11+"), "{m}");
        let m = super::unsupported_message(
            "MaxTimestamp needs ListOffsets v7, the broker negotiated v5",
        );
        assert!(m.contains("MaxTimestamp"), "{m}");
        let m = super::unsupported_message("broker does not support JoinGroup v4-v9");
        assert!(m.contains("JoinGroup API (needs Kafka 2.2+"), "{m}");
        assert!(super::unsupported_message("garbled").contains("garbled"));
    }

    #[test]
    fn snake() {
        assert_eq!(
            super::screaming_snake("TopicAlreadyExists"),
            "TOPIC_ALREADY_EXISTS"
        );
        assert_eq!(super::screaming_snake("None"), "NONE");
    }
}
