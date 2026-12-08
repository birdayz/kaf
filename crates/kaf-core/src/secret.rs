//! Secret references in config values.
//!
//! A secret value may be stored inline (kaf 0.2 compatible) or as a reference:
//!
//! - `env:NAME` reads an environment variable;
//! - `cmd:COMMAND` runs a command and uses its trimmed stdout
//!   (e.g. `cmd:op read op://vault/kafka/password`);
//! - `keyring:SERVICE/ACCOUNT` reads the OS keychain (macOS Keychain, Windows
//!   Credential Manager, Secret Service on Linux). kaf stores onboarding secrets
//!   as `keyring:kaf/CLUSTER/FIELD`;
//! - `k8s-secret:NAMESPACE/NAME#KEY` reads a key of a Kubernetes Secret at
//!   connect time (RFC 0007).

use std::process::Command;

/// Service name of secrets kaf writes to the keychain.
pub const KEYRING_SERVICE: &str = "kaf";

const REFERENCE_PREFIXES: [&str; 4] = ["env:", "cmd:", "keyring:", "k8s-secret:"];

#[derive(Debug, thiserror::Error)]
pub enum SecretError {
    #[error("environment variable {0} is not set")]
    MissingEnv(String),
    #[error("secret command {cmd:?} failed: {reason}")]
    Command { cmd: String, reason: String },
    #[error("secret references of type {0:?} are not supported yet")]
    Unsupported(String),
    #[error(
        "invalid keyring reference {0:?}; expected keyring:SERVICE/ACCOUNT, e.g. keyring:kaf/prod/sasl"
    )]
    InvalidKeyringRef(String),
    #[error(
        "no secret stored in the OS keychain for keyring:{0}; add it again with `kaf config add` or use an env: or cmd: reference"
    )]
    KeyringNotFound(String),
    #[error(
        "OS keychain unavailable for keyring:{reference}: {reason}; on headless systems use env:NAME or cmd:COMMAND references, or store the secret inline"
    )]
    KeyringUnavailable { reference: String, reason: String },
    #[error("{0}")]
    K8s(String),
}

/// True for values that point to a secret instead of containing it.
pub fn is_reference(value: &str) -> bool {
    REFERENCE_PREFIXES.iter().any(|p| value.starts_with(p))
}

pub fn resolve(value: &str) -> Result<String, SecretError> {
    resolve_in(value, None)
}

/// Like [`resolve`]; `k8s-secret:` references are read in `kube_context`
/// (`None` = the current kube context).
pub fn resolve_in(value: &str, kube_context: Option<&str>) -> Result<String, SecretError> {
    if value.starts_with(K8S_PREFIX) {
        let bytes = read_k8s(value, kube_context)?;
        return String::from_utf8(bytes)
            .map(|s| s.trim_end_matches(['\n', '\r']).to_string())
            .map_err(|_| SecretError::K8s(format!("{value} is not UTF-8 text")));
    }
    resolve_plain(value)
}

const K8S_PREFIX: &str = "k8s-secret:";

fn read_k8s(value: &str, kube_context: Option<&str>) -> Result<Vec<u8>, SecretError> {
    let r: kaf_k8s::SecretKeyRef = value.parse().map_err(SecretError::K8s)?;
    kaf_k8s::secret::read_blocking(kube_context, &r).map_err(|e| SecretError::K8s(e.to_string()))
}

/// Resolves a config value that names a *file* (e.g. `TLS.cafile`). A
/// `k8s-secret:` reference is fetched and written to kaf's cache directory
/// (`<cache>/kaf/k8s/`, mode 0600) so file-based TLS settings can use it;
/// anything else is a path and returned unchanged.
pub fn resolve_file(value: &str, kube_context: Option<&str>) -> Result<String, SecretError> {
    if !value.starts_with(K8S_PREFIX) {
        return Ok(value.to_string());
    }
    let bytes = read_k8s(value, kube_context)?;
    let r: kaf_k8s::SecretKeyRef = value.parse().map_err(SecretError::K8s)?;
    let dir = dirs::cache_dir()
        .unwrap_or_else(std::env::temp_dir)
        .join("kaf")
        .join("k8s");
    let path = dir.join(format!(
        "{}-{}_{}_{}",
        kube_context
            .unwrap_or("current")
            .replace(['/', ':', '\\'], "_"),
        r.namespace,
        r.name,
        r.key
    ));
    write_private(&dir, &path, &bytes)
        .map_err(|e| SecretError::K8s(format!("cannot write {}: {e}", path.display())))?;
    Ok(path.to_string_lossy().into_owned())
}

fn write_private(
    dir: &std::path::Path,
    path: &std::path::Path,
    bytes: &[u8],
) -> std::io::Result<()> {
    std::fs::create_dir_all(dir)?;
    let tmp = path.with_extension("tmp");
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
        let _ = std::fs::DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(dir);
        opts.mode(0o600);
    }
    std::io::Write::write_all(&mut opts.open(&tmp)?, bytes)?;
    std::fs::rename(tmp, path)
}

fn resolve_plain(value: &str) -> Result<String, SecretError> {
    if let Some(name) = value.strip_prefix("env:") {
        return std::env::var(name).map_err(|_| SecretError::MissingEnv(name.to_string()));
    }
    if let Some(cmd) = value.strip_prefix("cmd:") {
        return run(cmd);
    }
    if let Some(r) = value.strip_prefix("keyring:") {
        return keyring_get(&KeyringRef::parse(r)?);
    }
    Ok(value.to_string())
}

/// A keychain entry: `keyring:SERVICE/ACCOUNT`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyringRef {
    pub service: String,
    pub account: String,
}

impl KeyringRef {
    /// Entry kaf uses for a secret of a cluster, e.g. `kaf` / `prod/sasl`.
    pub fn for_cluster(cluster: &str, field: &str) -> Self {
        Self {
            service: KEYRING_SERVICE.into(),
            account: format!("{cluster}/{field}"),
        }
    }

    /// Parses the part after `keyring:`. The service ends at the first `/`.
    pub fn parse(s: &str) -> Result<Self, SecretError> {
        match s.split_once('/') {
            Some((service, account)) if !service.is_empty() && !account.is_empty() => Ok(Self {
                service: service.into(),
                account: account.into(),
            }),
            _ => Err(SecretError::InvalidKeyringRef(format!("keyring:{s}"))),
        }
    }

    /// Parses a full config value; `None` if it isn't a keyring reference.
    pub fn from_value(value: &str) -> Option<Self> {
        value
            .strip_prefix("keyring:")
            .and_then(|r| Self::parse(r).ok())
    }

    /// The config value referring to this entry.
    pub fn reference(&self) -> String {
        format!("keyring:{}/{}", self.service, self.account)
    }

    fn display(&self) -> String {
        format!("{}/{}", self.service, self.account)
    }
}

#[cfg(feature = "keyring")]
mod os {
    use super::{KeyringRef, SecretError};

    fn entry(r: &KeyringRef) -> Result<keyring::Entry, SecretError> {
        keyring::Entry::new(&r.service, &r.account).map_err(|e| unavailable(r, e))
    }

    fn unavailable(r: &KeyringRef, e: keyring::Error) -> SecretError {
        SecretError::KeyringUnavailable {
            reference: r.display(),
            reason: e.to_string(),
        }
    }

    pub fn get(r: &KeyringRef) -> Result<String, SecretError> {
        match entry(r)?.get_password() {
            Ok(s) => Ok(s),
            Err(keyring::Error::NoEntry) => Err(SecretError::KeyringNotFound(r.display())),
            Err(e) => Err(unavailable(r, e)),
        }
    }

    pub fn set(r: &KeyringRef, secret: &str) -> Result<(), SecretError> {
        entry(r)?
            .set_password(secret)
            .map_err(|e| unavailable(r, e))
    }

    pub fn delete(r: &KeyringRef) -> Result<bool, SecretError> {
        match entry(r)?.delete_credential() {
            Ok(()) => Ok(true),
            Err(keyring::Error::NoEntry) => Ok(false),
            Err(e) => Err(unavailable(r, e)),
        }
    }
}

#[cfg(not(feature = "keyring"))]
mod os {
    use super::{KeyringRef, SecretError};

    fn disabled(r: &KeyringRef) -> SecretError {
        SecretError::KeyringUnavailable {
            reference: r.display(),
            reason: "kaf was built without keychain support (cargo feature \"keyring\")".into(),
        }
    }

    pub fn get(r: &KeyringRef) -> Result<String, SecretError> {
        Err(disabled(r))
    }

    pub fn set(r: &KeyringRef, _secret: &str) -> Result<(), SecretError> {
        Err(disabled(r))
    }

    pub fn delete(r: &KeyringRef) -> Result<bool, SecretError> {
        Err(disabled(r))
    }
}

fn keyring_get(r: &KeyringRef) -> Result<String, SecretError> {
    os::get(r)
}

/// Stores a secret in the OS keychain and returns the reference to put in the
/// config.
pub fn keyring_store(r: &KeyringRef, secret: &str) -> Result<String, SecretError> {
    os::set(r, secret)?;
    Ok(r.reference())
}

/// Deletes a keychain entry; `Ok(false)` if there was none.
pub fn keyring_delete(r: &KeyringRef) -> Result<bool, SecretError> {
    os::delete(r)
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
            resolve("keyring:nope"),
            Err(SecretError::InvalidKeyringRef(_))
        ));
        // Malformed k8s references fail before touching any cluster.
        let err = resolve("k8s-secret:no-key").unwrap_err().to_string();
        assert!(err.contains("k8s-secret:<namespace>/<name>#<key>"), "{err}");
        assert_eq!(resolve_file("/etc/ca.pem", None).unwrap(), "/etc/ca.pem");
        #[cfg(unix)]
        {
            assert_eq!(resolve("cmd:printf 's3cret\\n'").unwrap(), "s3cret");
            assert!(resolve("cmd:exit 3").is_err());
        }
    }

    #[test]
    fn keyring_refs() {
        let r = KeyringRef::for_cluster("prod", "sasl");
        assert_eq!(r.reference(), "keyring:kaf/prod/sasl");
        assert_eq!(KeyringRef::from_value(&r.reference()), Some(r));
        let nested = KeyringRef::parse("svc/a/b/c").unwrap();
        assert_eq!(
            (nested.service.as_str(), nested.account.as_str()),
            ("svc", "a/b/c")
        );
        for bad in ["", "svc", "/acct", "svc/"] {
            assert!(KeyringRef::parse(bad).is_err(), "{bad}");
        }
        assert!(is_reference("env:X") && is_reference("keyring:a/b") && !is_reference("pw"));
    }

    /// Talks to the real OS keychain; run with `--ignored` on a desktop.
    #[test]
    #[ignore = "needs an OS keychain"]
    #[cfg(feature = "keyring")]
    fn keyring_round_trip() {
        let r = KeyringRef::for_cluster("auth-kaf-test", "sasl");
        let reference = keyring_store(&r, "s3cret").unwrap();
        assert_eq!(resolve(&reference).unwrap(), "s3cret");
        assert!(keyring_delete(&r).unwrap());
        assert!(matches!(
            resolve(&reference),
            Err(SecretError::KeyringNotFound(_))
        ));
        assert!(!keyring_delete(&r).unwrap());
    }
}
