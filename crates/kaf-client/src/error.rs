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
            other => Self::Other(other.to_string()),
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
    fn snake() {
        assert_eq!(
            super::screaming_snake("TopicAlreadyExists"),
            "TOPIC_ALREADY_EXISTS"
        );
        assert_eq!(super::screaming_snake("None"), "NONE");
    }
}
