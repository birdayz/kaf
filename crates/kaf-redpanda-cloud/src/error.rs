use std::path::PathBuf;

use crate::AuthKind;

fn detail(m: &str) -> String {
    if m.is_empty() {
        String::new()
    } else {
        format!(": {m}")
    }
}

fn kind_suffix(k: &Option<AuthKind>) -> String {
    k.map(|k| format!(" ({})", k.as_str())).unwrap_or_default()
}

/// Errors say what failed and what to run next. None of them carries a token or
/// secret: server messages are scrubbed of the token that was sent.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(
        "SSO login is not supported yet: kaf has no Redpanda Cloud SSO client; log in with `rpk cloud login` and use the rpk login"
    )]
    SsoUnsupported,

    #[error(
        "cannot find the OS config directory to locate rpk.yaml; set HOME (or XDG_CONFIG_HOME), or give the rpk.yaml path"
    )]
    NoConfigDir,

    #[error("{} not found; run `rpk cloud login` first", path.display())]
    RpkConfigMissing { path: PathBuf },

    #[error(
        "rpk not found ({program}){}; install rpk and run `rpk cloud login`, or set KAF_RPK to rpk's path",
        fallback.as_ref().map(|f| format!(", and rpk.yaml has no usable login: {f}")).unwrap_or_default()
    )]
    RpkNotFound {
        program: String,
        /// Why rpk.yaml's saved login didn't do either.
        fallback: Option<String>,
    },

    #[error("`{program} cloud auth token` failed: {message}; run `rpk cloud login`")]
    RpkFailed { program: String, message: String },

    #[error("cannot read {}: {reason}; check its permissions", path.display())]
    RpkConfigUnreadable { path: PathBuf, reason: String },

    #[error("invalid rpk config {}: {reason}; fix the file or log in again with `rpk cloud login`", path.display())]
    RpkConfigInvalid { path: PathBuf, reason: String },

    #[error(
        "{} has no Redpanda Cloud login for org {org_id}{}; logged in: {}; run `rpk cloud login` and choose that organization",
        path.display(), kind_suffix(kind), if available.is_empty() { "none".to_string() } else { available.join(", ") }
    )]
    RpkOrgNotFound {
        path: PathBuf,
        org_id: String,
        kind: Option<AuthKind>,
        available: Vec<String>,
    },

    #[error("the Redpanda Cloud login for org {org_id} has expired; {hint}")]
    LoginExpired { org_id: String, hint: String },

    #[error("invalid Redpanda Cloud token: {reason}; {hint}")]
    InvalidToken { reason: String, hint: String },

    #[error("the Redpanda Cloud token is for audience {got}, not {want}; {hint}")]
    WrongAudience {
        got: String,
        want: String,
        hint: String,
    },

    #[error("logged in to org {got_name} ({got_id}), provider {provider} is org {want}; {hint}")]
    WrongOrg {
        provider: String,
        got_id: String,
        got_name: String,
        want: String,
        hint: String,
    },

    #[error(
        "Redpanda Cloud rejected the login (HTTP 401{}); {hint}",
        detail(message)
    )]
    Unauthenticated { message: String, hint: String },

    #[error("permission denied for {what}{}; {hint}", detail(message))]
    PermissionDenied {
        what: String,
        message: String,
        hint: String,
    },

    #[error(
        "{what} not found{}; check the ID, or whether it was deleted",
        detail(message)
    )]
    NotFound { what: String, message: String },

    #[error("Redpanda Cloud is unavailable for {what} ({detail}); try again later")]
    Unavailable { what: String, detail: String },

    #[error("{what} failed (HTTP {status}{}{}); try again, and report it if it persists", if code.is_empty() { String::new() } else { format!(" {code}") }, detail(message))]
    Api {
        what: String,
        status: u16,
        code: String,
        message: String,
    },

    #[error(
        "unexpected response for {what}: {reason}; check the API URL, and report it if it persists"
    )]
    Decode { what: String, reason: String },

    #[error("{what}: more than {max_pages} pages; listing stopped, report it")]
    TooManyPages { what: String, max_pages: usize },

    #[error("{what}: the server repeated a page token; listing stopped, report it")]
    PageLoop { what: String },

    #[error("{0}")]
    Config(String),
}
