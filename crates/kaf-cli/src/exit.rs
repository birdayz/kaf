//! Process exit codes (RFC 0001 "Runtime, errors, logging"): 0 ok, 1 error,
//! 2 usage (clap), 3 not found, 4 authentication or authorization, 5 partial
//! failure (audit X2: kaf 0.2 always exited 1).

use kaf_core::client::Error as ClientError;
use kaf_core::codec::registry::RegistryError;

/// A command printed a partial result and then failed (exit code 5).
#[derive(Debug)]
pub struct PartialFailure(pub String);

impl std::fmt::Display for PartialFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for PartialFailure {}

pub const ERROR: u8 = 1;
pub const NOT_FOUND: u8 = 3;
pub const AUTH: u8 = 4;
pub const PARTIAL: u8 = 5;

// Kafka error codes that mean "not found" or "not allowed".
const UNKNOWN_TOPIC_OR_PARTITION: i16 = 3;
const TOPIC_AUTHORIZATION_FAILED: i16 = 29;
const GROUP_AUTHORIZATION_FAILED: i16 = 30;
const CLUSTER_AUTHORIZATION_FAILED: i16 = 31;
const SASL_AUTHENTICATION_FAILED: i16 = 58;
const TRANSACTIONAL_ID_AUTHORIZATION_FAILED: i16 = 53;
const GROUP_ID_NOT_FOUND: i16 = 69;
const UNKNOWN_TOPIC_ID: i16 = 100;

/// An error whose message was extended with a hint but whose exit code must
/// stay that of the original (see [`with_message`]).
#[derive(Debug)]
struct Coded {
    message: String,
    code: u8,
}

impl std::fmt::Display for Coded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Coded {}

/// Replaces the message of `e` (typically with `"{e}; try ..."`) and keeps its
/// exit code.
pub fn with_message(e: impl Into<anyhow::Error>, message: String) -> anyhow::Error {
    let code = code(&e.into());
    anyhow::Error::new(Coded { message, code })
}

/// The message printed for an error: its chain joined with ": " (like anyhow's
/// `{:#}`), without a cause that is identical to the message so far or already its complete
/// trailing ": cause" (an incidental substring is kept). Errors whose Display
/// embeds their `#[source]` (`#[error("...: {source}")]`) would otherwise print
/// the cause twice. The typed chain itself is untouched, so [`code`] still sees it.
pub fn chain_message(e: &anyhow::Error) -> String {
    let mut msg = String::new();
    for cause in e.chain() {
        let text = cause.to_string();
        if msg.is_empty() {
            msg = text;
        } else if msg != text && !msg.ends_with(&format!(": {text}")) {
            msg.push_str(": ");
            msg.push_str(&text);
        }
    }
    msg
}

/// The exit code for an error, from the first typed cause in its chain.
pub fn code(e: &anyhow::Error) -> u8 {
    for cause in e.chain() {
        if let Some(c) = cause.downcast_ref::<Coded>() {
            return c.code;
        }
        if cause.downcast_ref::<PartialFailure>().is_some() {
            return PARTIAL;
        }
        if let Some(c) = cause.downcast_ref::<ClientError>() {
            return match c {
                ClientError::TopicNotFound(_) | ClientError::GroupNotFound(_) => NOT_FOUND,
                ClientError::Auth(_) => AUTH,
                ClientError::Broker { code, .. } => match *code {
                    UNKNOWN_TOPIC_OR_PARTITION | GROUP_ID_NOT_FOUND | UNKNOWN_TOPIC_ID => NOT_FOUND,
                    TOPIC_AUTHORIZATION_FAILED
                    | GROUP_AUTHORIZATION_FAILED
                    | CLUSTER_AUTHORIZATION_FAILED
                    | TRANSACTIONAL_ID_AUTHORIZATION_FAILED
                    | SASL_AUTHENTICATION_FAILED => AUTH,
                    _ => ERROR,
                },
                _ => ERROR,
            };
        }
        // Includes a dependency GET required to verify a normalized writer.
        if let Some(status) = cause
            .downcast_ref::<RegistryError>()
            .and_then(RegistryError::status)
        {
            return match status {
                404 => NOT_FOUND,
                401 | 403 => AUTH,
                _ => ERROR,
            };
        }
    }
    ERROR
}

#[cfg(test)]
mod tests {
    use super::*;

    fn broker(code: i16) -> anyhow::Error {
        ClientError::Broker {
            code,
            name: "X".into(),
            message: "m".into(),
        }
        .into()
    }

    #[test]
    fn codes() {
        assert_eq!(code(&anyhow::anyhow!("plain")), ERROR);
        assert_eq!(
            code(&ClientError::TopicNotFound("t".into()).into()),
            NOT_FOUND
        );
        assert_eq!(
            code(&ClientError::GroupNotFound("g".into()).into()),
            NOT_FOUND
        );
        assert_eq!(code(&ClientError::Auth("bad".into()).into()), AUTH);
        assert_eq!(code(&broker(3)), NOT_FOUND);
        assert_eq!(code(&broker(29)), AUTH);
        assert_eq!(code(&broker(36)), ERROR);
        assert_eq!(code(&ClientError::Network("down".into()).into()), ERROR);
        assert_eq!(
            code(&anyhow::Error::new(PartialFailure("x".into()))),
            PARTIAL
        );
    }

    #[test]
    fn embedded_source_is_printed_once() {
        use kaf_core::profile::ProfileError;
        use kaf_core::secret::SecretError;
        let e = anyhow::Error::new(ProfileError::Secret {
            cluster: "a".into(),
            source: SecretError::Command {
                reason: "exit status: 23".into(),
            },
        });
        let msg = chain_message(&e);
        assert_eq!(
            msg,
            "cluster \"a\": secret command failed: exit status: 23; check the cmd: reference in the cluster config"
        );
        assert_eq!(code(&e), ERROR);
        // Unrelated context and distinct causes are kept, in order.
        let e = e.context("loading profile");
        assert!(chain_message(&e).starts_with("loading profile: cluster \"a\": secret"));
        let e = anyhow::Error::new(ClientError::Auth("bad".into())).context("while listing");
        assert_eq!(
            chain_message(&e),
            format!("while listing: {}", ClientError::Auth("bad".into()))
        );
        assert_eq!(code(&e), AUTH);
    }

    #[test]
    fn incidental_substrings_are_kept() {
        // "disk" occurs inside the outer text but is not its trailing ": disk".
        let e = anyhow::Error::new(std::io::Error::other("disk")).context("disk full on node 1");
        assert_eq!(chain_message(&e), "disk full on node 1: disk");
        // An identical cause is dropped.
        let e = anyhow::Error::new(std::io::Error::other("boom")).context("boom");
        assert_eq!(chain_message(&e), "boom");
    }

    #[test]
    fn hinted_errors_keep_their_code() {
        let e = with_message(
            ClientError::TopicNotFound("t".into()),
            "topic t not found\nhint: x".into(),
        );
        assert_eq!(code(&e), NOT_FOUND);
        assert_eq!(e.to_string(), "topic t not found\nhint: x");
    }

    #[test]
    fn context_does_not_hide_the_cause() {
        let e = anyhow::Error::new(ClientError::Auth("bad".into())).context("while listing");
        assert_eq!(code(&e), AUTH);
        let e = anyhow::Error::new(RegistryError::Api {
            status: 404,
            code: Some(40401),
            message: "m".into(),
            url: "u".into(),
        });
        assert_eq!(code(&e), NOT_FOUND);
    }
}
