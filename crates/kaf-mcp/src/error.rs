//! Tool errors: returned to the agent as `isError: true` results with a hint,
//! never as protocol errors, so the agent can recover (RFC 0004).

use std::fmt;

use kaf_core::client::Error as ClientError;
use kaf_core::codec::CodecError;
use kaf_core::codec::registry::RegistryError;
use kaf_core::topics::TopicOpError;
use serde::Serialize;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorKind {
    /// Arguments failed validation.
    InvalidArgument,
    /// Topic, group, subject or cluster does not exist.
    NotFound,
    /// The tool or cluster is above the effective access tier.
    Forbidden,
    /// The operation is not available in this build yet.
    Unavailable,
    /// The deadline passed.
    Timeout,
    /// Could not reach the cluster.
    Connection,
    /// Authentication or authorization failed.
    Auth,
    /// The broker returned a Kafka error code.
    Kafka,
    /// The Schema Registry rejected the request.
    Registry,
    /// The result would exceed the response size cap.
    TooLarge,
    Internal,
}

/// An error a tool reports to the agent. Messages never contain secrets.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct ToolError {
    pub kind: ErrorKind,
    pub message: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub hint: Option<String>,
}

impl ToolError {
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
            hint: None,
        }
    }

    pub fn hint(mut self, hint: impl Into<String>) -> Self {
        self.hint = Some(hint.into());
        self
    }

    pub fn invalid(message: impl Into<String>) -> Self {
        Self::new(ErrorKind::InvalidArgument, message)
    }

    /// Text shown to the agent: the message plus the hint on its own line.
    pub fn text(&self) -> String {
        match &self.hint {
            Some(h) => format!("{}\nhint: {h}", self.message),
            None => self.message.clone(),
        }
    }

    /// Converts a client error, adding context (`what` failed on which cluster).
    pub fn from_client(e: ClientError, cluster: &str) -> Self {
        let msg = |s: String| format!("cluster {cluster}: {s}");
        match &e {
            ClientError::Config(_) => Self::invalid(msg(e.to_string())),
            ClientError::TopicNotFound(_) => Self::new(ErrorKind::NotFound, msg(e.to_string()))
                .hint("call list_topics to see the topics that exist"),
            ClientError::GroupNotFound(_) => Self::new(ErrorKind::NotFound, msg(e.to_string()))
                .hint("call list_groups to see the consumer groups that exist"),
            ClientError::Broker { code, name, .. } => {
                let kind = match *code {
                    // UNKNOWN_TOPIC_OR_PARTITION, GROUP_ID_NOT_FOUND
                    3 | 69 => ErrorKind::NotFound,
                    // TOPIC/GROUP/CLUSTER_AUTHORIZATION_FAILED, SASL failures
                    29..=31 | 58 => ErrorKind::Auth,
                    _ => ErrorKind::Kafka,
                };
                let err = Self::new(kind, msg(e.to_string()));
                match kind {
                    ErrorKind::NotFound => err.hint("check the name with list_topics or list_groups"),
                    ErrorKind::Auth => err.hint(format!(
                        "the credentials configured for {cluster} lack permission ({name}); \
                         ask the user to check ACLs"
                    )),
                    _ => err,
                }
            }
            ClientError::Auth(_) => Self::new(ErrorKind::Auth, msg(e.to_string())).hint(format!(
                "the user should check the credentials in the kaf config or run `kaf doctor -c {cluster}`"
            )),
            ClientError::Network(_) => Self::new(ErrorKind::Connection, msg(e.to_string()))
                .hint(format!(
                    "the cluster may be down or unreachable; call diagnose or ask the user to run `kaf doctor -c {cluster}`"
                )),
            ClientError::Timeout(_) => Self::new(ErrorKind::Timeout, msg(e.to_string()))
                .hint("the cluster is slow or unreachable; retry once, then call diagnose"),
            ClientError::Other(_) => Self::new(ErrorKind::Kafka, msg(e.to_string())),
        }
    }
}

impl ToolError {
    /// Converts an error of a kaf-core topic operation.
    pub fn from_topic_op(e: TopicOpError, cluster: &str) -> Self {
        match e {
            TopicOpError::Invalid(m) => Self::invalid(m),
            TopicOpError::NotFound(_) => {
                Self::new(ErrorKind::NotFound, format!("cluster {cluster}: {e}"))
                    .hint("call list_topics to see the topics that exist")
            }
            TopicOpError::Client(c) => Self::from_client(c, cluster),
        }
    }
}

impl ToolError {
    /// Converts a Schema Registry error.
    pub fn from_registry(e: RegistryError, cluster: &str) -> Self {
        let msg = format!("cluster {cluster}: {e}");
        match &e {
            _ if e.is_not_found() => {
                let hint = match e.error_code() {
                    Some(40401) => "no such subject; call list_schemas to see the subjects",
                    Some(40402) => "no such version; call get_schema without a version for the latest",
                    _ => "not found in the Schema Registry; call list_schemas",
                };
                Self::new(ErrorKind::NotFound, msg).hint(hint)
            }
            _ if e.is_auth() => Self::new(ErrorKind::Auth, msg).hint(
                "the Schema Registry credentials in the kaf config lack permission; ask the user",
            ),
            RegistryError::Api { status: 409, .. } => Self::new(ErrorKind::Registry, msg).hint(
                "the schema is incompatible with the subject's compatibility level; call check_compatibility for the reasons",
            ),
            RegistryError::Api { status: 422, .. } => Self::invalid(msg)
                .hint("the registry says the schema is invalid; check its syntax and schema_type"),
            RegistryError::Transport { .. } => Self::new(ErrorKind::Connection, msg).hint(
                "the Schema Registry is unreachable; ask the user to check schema-registry-url, or call diagnose (kaf doctor checks the registry's DNS, TCP and TLS too)",
            ),
            _ => Self::new(ErrorKind::Registry, msg),
        }
    }

    /// Converts an encode/decode error.
    pub fn from_codec(e: CodecError, cluster: &str) -> Self {
        match e {
            CodecError::Registry(r) => Self::from_registry(r, cluster),
            other => Self::invalid(other.to_string())
                .hint("values and keys given to a schema must be JSON documents that match it"),
        }
    }
}

impl fmt::Display for ToolError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text())
    }
}

impl std::error::Error for ToolError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_has_hint_line() {
        let e = ToolError::invalid("bad").hint("do this");
        assert_eq!(e.text(), "bad\nhint: do this");
    }

    #[test]
    fn client_errors_keep_kind_and_hint() {
        let e = ToolError::from_client(ClientError::TopicNotFound("x".into()), "prod");
        assert_eq!(e.kind, ErrorKind::NotFound);
        assert!(e.message.contains("prod") && e.message.contains('x'));
        assert!(e.hint.unwrap().contains("list_topics"));

        let e = ToolError::from_client(ClientError::Network("refused".into()), "prod");
        assert_eq!(e.kind, ErrorKind::Connection);
        assert!(e.hint.unwrap().contains("diagnose"));

        let e = ToolError::from_client(
            ClientError::Broker {
                code: 29,
                name: "TOPIC_AUTHORIZATION_FAILED".into(),
                message: "denied".into(),
            },
            "prod",
        );
        assert_eq!(e.kind, ErrorKind::Auth);
    }

    #[test]
    fn registry_transport_hint_points_at_diagnose() {
        let e = ToolError::from_registry(
            RegistryError::Transport {
                url: "http://sr:8081".into(),
                message: "refused".into(),
            },
            "prod",
        );
        assert_eq!(e.kind, ErrorKind::Connection);
        let hint = e.hint.unwrap();
        assert!(hint.contains("diagnose"), "{hint}");
        assert!(!hint.contains("does not cover"), "{hint}");
    }
}
