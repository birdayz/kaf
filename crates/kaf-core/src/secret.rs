//! Secret references in config values.
//!
//! A secret value may be stored inline (kaf 0.2 compatible) or as a reference:
//! `env:NAME` reads an environment variable, `cmd:COMMAND` runs a command and
//! uses its trimmed stdout (e.g. `cmd:op read op://vault/kafka/password`).
//! `keyring:` and `k8s-secret:` are reserved (RFC 0002, RFC 0007).

use std::process::Command;

#[derive(Debug, thiserror::Error)]
pub enum SecretError {
    #[error("environment variable {0} is not set")]
    MissingEnv(String),
    #[error("secret command {cmd:?} failed: {reason}")]
    Command { cmd: String, reason: String },
    #[error("secret references of type {0:?} are not supported yet")]
    Unsupported(String),
}

pub fn resolve(value: &str) -> Result<String, SecretError> {
    if let Some(name) = value.strip_prefix("env:") {
        return std::env::var(name).map_err(|_| SecretError::MissingEnv(name.to_string()));
    }
    if let Some(cmd) = value.strip_prefix("cmd:") {
        return run(cmd);
    }
    for reserved in ["keyring:", "k8s-secret:"] {
        if value.starts_with(reserved) {
            return Err(SecretError::Unsupported(
                reserved.trim_end_matches(':').to_string(),
            ));
        }
    }
    Ok(value.to_string())
}

fn run(cmd: &str) -> Result<String, SecretError> {
    let fail = |reason: String| SecretError::Command {
        cmd: cmd.to_string(),
        reason,
    };
    #[cfg(unix)]
    let out = Command::new("sh").arg("-c").arg(cmd).output();
    #[cfg(not(unix))]
    let out = Command::new("cmd").arg("/C").arg(cmd).output();
    let out = out.map_err(|e| fail(e.to_string()))?;
    if !out.status.success() {
        return Err(fail(format!(
            "{}: {}",
            out.status,
            String::from_utf8_lossy(&out.stderr).trim()
        )));
    }
    String::from_utf8(out.stdout)
        .map(|s| s.trim_end_matches(['\n', '\r']).to_string())
        .map_err(|_| fail("output is not UTF-8".into()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inline_and_references() {
        assert_eq!(resolve("plain").unwrap(), "plain");
        assert!(matches!(
            resolve("env:KAF_TEST_SURELY_UNSET_VAR"),
            Err(SecretError::MissingEnv(_))
        ));
        assert!(matches!(
            resolve("keyring:kaf/x"),
            Err(SecretError::Unsupported(_))
        ));
        #[cfg(unix)]
        {
            assert_eq!(resolve("cmd:printf 's3cret\\n'").unwrap(), "s3cret");
            assert!(resolve("cmd:exit 3").is_err());
        }
    }
}
