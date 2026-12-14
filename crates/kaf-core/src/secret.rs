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
//!   connect time (RFC 0007). TLS settings (`cafile`, `clientfile`,
//!   `clientkeyfile`) accept it too and hold the PEM in memory only;
//! - `provider:NAME` is a token of the provider instance `NAME` (RFC 0011),
//!   resolved through its token source ([`crate::provider::resolve_token`]).

use std::process::Command;

/// Service name of secrets kaf writes to the keychain.
pub const KEYRING_SERVICE: &str = "kaf";

/// Prefix of `provider:NAME` references.
pub const PROVIDER_PREFIX: &str = "provider:";

const REFERENCE_PREFIXES: [&str; 5] = ["env:", "cmd:", "keyring:", "k8s-secret:", PROVIDER_PREFIX];

#[derive(Debug, thiserror::Error)]
pub enum SecretError {
    #[error("environment variable {0} is not set")]
    MissingEnv(String),
    #[error("secret command failed: {reason}; check the cmd: reference in the cluster config")]
    Command { reason: String },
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
    #[error(
        "provider:{0} is a provider token, which this setting can't use yet; use an env:, cmd: or keyring: reference"
    )]
    ProviderToken(String),
    #[error("invalid provider reference {0:?}; expected provider:NAME, e.g. provider:acme")]
    InvalidProviderRef(String),
}

/// True for values that point to a secret instead of containing it.
pub fn is_reference(value: &str) -> bool {
    REFERENCE_PREFIXES.iter().any(|p| value.starts_with(p))
}

/// The provider name of a `provider:NAME` reference; `None` for other values.
pub fn provider_reference(value: &str) -> Option<Result<&str, SecretError>> {
    value.strip_prefix(PROVIDER_PREFIX).map(|name| {
        if name.trim().is_empty() || name.trim() != name {
            Err(SecretError::InvalidProviderRef(value.to_string()))
        } else {
            Ok(name)
        }
    })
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

/// For a `k8s-secret:` reference, the bytes of the Secret key (certificates
/// and keys in PEM form), read in `kube_context`; `None` for anything else,
/// which is a file path. Nothing is written to disk.
pub fn read_pem(value: &str, kube_context: Option<&str>) -> Result<Option<Vec<u8>>, SecretError> {
    value
        .starts_with(K8S_PREFIX)
        .then(|| read_k8s(value, kube_context))
        .transpose()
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
    // Never sent as the literal value: the provider resolves it per connection.
    if let Some(name) = provider_reference(value) {
        return Err(SecretError::ProviderToken(name?.to_string()));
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
    #[cfg(any(test, feature = "test-keyring"))]
    if let Some(v) = memory::get(r) {
        return v;
    }
    os::get(r)
}

/// An in-memory keychain for unit tests, per thread and opt-in (feature
/// `test-keyring` for the tests of other crates).
#[cfg(any(test, feature = "test-keyring"))]
#[doc(hidden)]
pub mod memory {
    use std::cell::{Cell, RefCell};
    use std::collections::BTreeMap;

    use super::{KeyringRef, SecretError};

    type Store = BTreeMap<(String, String), String>;

    thread_local! {
        static STORE: RefCell<Option<Store>> = const { RefCell::new(None) };
        static FAIL: Cell<Option<usize>> = const { Cell::new(None) };
        static FAIL_READ: Cell<Option<usize>> = const { Cell::new(None) };
    }

    /// Whether this call is the `n`th one counted by `counter`.
    fn due(counter: &'static std::thread::LocalKey<Cell<Option<usize>>>) -> bool {
        counter.with(|f| match f.get() {
            Some(1) => {
                f.set(None);
                true
            }
            Some(n) => {
                f.set(Some(n - 1));
                false
            }
            None => false,
        })
    }

    /// Makes the `n`th read from now fail, like a locked keychain.
    pub fn fail_read(n: usize) {
        FAIL_READ.with(|f| f.set(Some(n)));
    }

    /// Makes the `n`th write from now (1 = the next) fail, like a keychain
    /// that goes away midway.
    pub fn fail_write(n: usize) {
        FAIL.with(|f| f.set(Some(n)));
    }

    /// Runs `f` with an empty in-memory keychain on this thread.
    pub fn with<R>(f: impl FnOnce() -> R) -> R {
        STORE.with(|s| *s.borrow_mut() = Some(Store::new()));
        let r = f();
        STORE.with(|s| *s.borrow_mut() = None);
        r
    }

    fn key(r: &KeyringRef) -> (String, String) {
        (r.service.clone(), r.account.clone())
    }

    pub fn get(r: &KeyringRef) -> Option<Result<String, SecretError>> {
        let fail = due(&FAIL_READ);
        STORE.with(|s| {
            s.borrow().as_ref().map(|m| {
                if fail {
                    return Err(SecretError::KeyringUnavailable {
                        reference: r.display(),
                        reason: "test keychain locked".into(),
                    });
                }
                m.get(&key(r))
                    .cloned()
                    .ok_or_else(|| SecretError::KeyringNotFound(r.reference()))
            })
        })
    }

    pub fn set(r: &KeyringRef, secret: &str) -> Option<Result<(), SecretError>> {
        let fail = due(&FAIL);
        STORE.with(|s| {
            s.borrow_mut().as_mut().map(|m| {
                if fail {
                    return Err(SecretError::KeyringUnavailable {
                        reference: r.display(),
                        reason: "test keychain failure".into(),
                    });
                }
                m.insert(key(r), secret.to_string());
                Ok(())
            })
        })
    }

    pub fn delete(r: &KeyringRef) -> Option<bool> {
        STORE.with(|s| s.borrow_mut().as_mut().map(|m| m.remove(&key(r)).is_some()))
    }

    /// The accounts stored under `service`, sorted.
    pub fn accounts(service: &str) -> Vec<String> {
        STORE.with(|s| {
            s.borrow()
                .as_ref()
                .map(|m| {
                    m.keys()
                        .filter(|(sv, _)| sv == service)
                        .map(|(_, a)| a.clone())
                        .collect()
                })
                .unwrap_or_default()
        })
    }
}

/// Stores a secret in the OS keychain and returns the reference to put in the
/// config.
pub fn keyring_store(r: &KeyringRef, secret: &str) -> Result<String, SecretError> {
    #[cfg(any(test, feature = "test-keyring"))]
    if let Some(stored) = memory::set(r, secret) {
        return stored.map(|()| r.reference());
    }
    os::set(r, secret)?;
    Ok(r.reference())
}

/// Deletes a keychain entry; `Ok(false)` if there was none.
pub fn keyring_delete(r: &KeyringRef) -> Result<bool, SecretError> {
    #[cfg(any(test, feature = "test-keyring"))]
    if let Some(found) = memory::delete(r) {
        return Ok(found);
    }
    os::delete(r)
}

fn run(cmd: &str) -> Result<String, SecretError> {
    // Both the command line and its diagnostics may contain credentials.
    let fail = |reason: String| SecretError::Command { reason };
    #[cfg(unix)]
    let out = Command::new("sh").arg("-c").arg(cmd).output();
    #[cfg(not(unix))]
    let out = Command::new("cmd").arg("/C").arg(cmd).output();
    let out = out.map_err(|e| fail(e.to_string()))?;
    if !out.status.success() {
        return Err(fail(out.status.to_string()));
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
        assert_eq!(read_pem("/etc/ca.pem", None).unwrap(), None);
        assert!(read_pem("k8s-secret:bad", None).is_err());
        #[cfg(unix)]
        {
            assert_eq!(resolve("cmd:printf 's3cret\\n'").unwrap(), "s3cret");
            let err = resolve("cmd:echo hidden >&2; exit 3").unwrap_err();
            assert!(err.to_string().contains('3'));
            assert!(!format!("{err} {err:?}").contains("hidden"));
        }
    }

    /// RFC 0011: `provider:NAME` is a reference, never sent as the value.
    #[test]
    fn provider_references() {
        assert!(is_reference("provider:acme"));
        assert_eq!(
            provider_reference("provider:acme").unwrap().unwrap(),
            "acme"
        );
        assert!(provider_reference("env:X").is_none());
        for bad in ["provider:", "provider: acme", "provider:acme "] {
            assert!(
                matches!(
                    provider_reference(bad),
                    Some(Err(SecretError::InvalidProviderRef(_)))
                ),
                "{bad}"
            );
        }
        let err = resolve("provider:acme").unwrap_err();
        assert!(
            matches!(&err, SecretError::ProviderToken(n) if n == "acme"),
            "{err:?}"
        );
        assert!(err.to_string().contains("provider:acme"), "{err}");
        assert!(matches!(
            resolve_in("provider:", Some("ctx")),
            Err(SecretError::InvalidProviderRef(_))
        ));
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
