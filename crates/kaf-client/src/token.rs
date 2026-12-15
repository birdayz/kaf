//! Tokens from a source that refreshes them, e.g. the Cloud login behind a
//! `provider:NAME` reference (RFC 0011): asked for per new connection and
//! registry request, so a token never outlives its expiry (audit S4).

use std::fmt;

use futures::future::BoxFuture;

/// A credential, e.g. an OAuth access token. Debug never shows it.
#[derive(Clone)]
pub struct Token {
    secret: String,
    pub expires_at: Option<jiff::Timestamp>,
}

impl Token {
    pub fn new(secret: impl Into<String>, expires_at: Option<jiff::Timestamp>) -> Self {
        Self {
            secret: secret.into(),
            expires_at,
        }
    }

    pub fn secret(&self) -> &str {
        &self.secret
    }
}

impl fmt::Debug for Token {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Token")
            .field("secret", &"<redacted>")
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// Why no token could be had; says what to run, never contains a token.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{0}")]
pub struct TokenError(pub String);

/// Yields a valid token per call, refreshing it before expiry (audit S4).
pub trait TokenSource: Send + Sync {
    fn token(&self) -> BoxFuture<'_, Result<Token, TokenError>>;
}
