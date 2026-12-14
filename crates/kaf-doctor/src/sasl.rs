//! SaslHandshake and SaslAuthenticate on a raw connection, so doctor can tell
//! a wrong mechanism from wrong credentials before the client tries.

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as B64;
use bytes::Bytes;
use hmac::{KeyInit, Mac};
use kaf_core::client::SaslSpec;
use kafka_protocol::messages::{SaslAuthenticateRequest, SaslHandshakeRequest};
use kafka_protocol::protocol::StrBytes;

use crate::wire::{Conn, WireError};

const ILLEGAL_SASL_STATE: i16 = 34;
const UNSUPPORTED_SASL_MECHANISM: i16 = 33;

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Handshake {
    /// The mechanism is enabled; authentication may follow.
    Accepted {
        mechanisms: Vec<String>,
    },
    /// The listener uses SASL but not this mechanism.
    Unsupported {
        mechanisms: Vec<String>,
    },
    /// The listener does not use SASL at all.
    NotSasl,
    Error(i16),
}

pub(crate) async fn handshake(conn: &mut Conn, mechanism: &str) -> Result<Handshake, WireError> {
    let req = SaslHandshakeRequest::default()
        .with_mechanism(StrBytes::from_string(mechanism.to_string()));
    let resp = conn.call(&req, 1).await?;
    let mechanisms = resp.mechanisms.iter().map(|m| m.to_string()).collect();
    Ok(match resp.error_code {
        0 => Handshake::Accepted { mechanisms },
        UNSUPPORTED_SASL_MECHANISM => Handshake::Unsupported { mechanisms },
        ILLEGAL_SASL_STATE => Handshake::NotSasl,
        code => Handshake::Error(code),
    })
}

#[derive(Debug)]
pub(crate) enum AuthError {
    /// The broker rejected the credentials.
    Rejected {
        code: i16,
        message: String,
    },
    /// Our side of the exchange failed (bad server message, mismatch).
    Protocol(String),
    Wire(WireError),
    /// The mechanism needs external token providers (OAuth client
    /// credentials, AWS SigV4); the kaf client step authenticates instead.
    Delegated,
    /// The provider behind a `provider:NAME` token had none to give.
    Token(String),
}

impl From<WireError> for AuthError {
    fn from(e: WireError) -> Self {
        Self::Wire(e)
    }
}

/// Authenticates with SaslAuthenticate (after a v1 handshake). Returns the
/// session lifetime the broker granted (0 = unlimited).
pub(crate) async fn authenticate(
    conn: &mut Conn,
    spec: &SaslSpec,
    version: i16,
) -> Result<i64, AuthError> {
    match spec {
        SaslSpec::Plain { username, password } => {
            let mut msg = Vec::with_capacity(username.len() + password.len() + 2);
            msg.push(0);
            msg.extend_from_slice(username.as_bytes());
            msg.push(0);
            msg.extend_from_slice(password.as_bytes());
            Ok(round(conn, msg, version).await?.1)
        }
        SaslSpec::OAuthBearerToken { token, extensions } => {
            bearer(conn, token, extensions, version).await
        }
        SaslSpec::OAuthBearerProvider { source, extensions } => {
            let token = provider_token(source.as_ref()).await?;
            bearer(conn, &token, extensions, version).await
        }
        SaslSpec::OAuthBearerOidc(_) | SaslSpec::AwsMskIam(_) => Err(AuthError::Delegated),
        SaslSpec::ScramSha256 { username, password } => {
            scram(conn, Hash::Sha256, username, password, version).await
        }
        SaslSpec::ScramSha512 { username, password } => {
            scram(conn, Hash::Sha512, username, password, version).await
        }
    }
}

/// The provider's current token, asked for this check (audit S4).
async fn provider_token(
    source: &dyn kaf_core::client::token::TokenSource,
) -> Result<String, AuthError> {
    let token = source.token().await.map_err(|e| AuthError::Token(e.0))?;
    Ok(token.secret().to_string())
}

/// RFC 7628 client response; KIP-342 extensions as key=value fields.
fn bearer_message(token: &str, extensions: &[(String, String)]) -> Vec<u8> {
    let mut msg = format!("n,,\x01auth=Bearer {token}\x01");
    for (k, v) in extensions {
        msg.push_str(&format!("{k}={v}\x01"));
    }
    msg.push('\x01');
    msg.into_bytes()
}

async fn bearer(
    conn: &mut Conn,
    token: &str,
    extensions: &[(String, String)],
    version: i16,
) -> Result<i64, AuthError> {
    Ok(round(conn, bearer_message(token, extensions), version)
        .await?
        .1)
}

async fn round(conn: &mut Conn, msg: Vec<u8>, version: i16) -> Result<(Bytes, i64), AuthError> {
    let req = SaslAuthenticateRequest::default().with_auth_bytes(Bytes::from(msg));
    let resp = conn.call(&req, version).await?;
    if resp.error_code != 0 {
        return Err(AuthError::Rejected {
            code: resp.error_code,
            message: resp
                .error_message
                .map(|m| m.to_string())
                .unwrap_or_default(),
        });
    }
    Ok((resp.auth_bytes, resp.session_lifetime_ms))
}

async fn scram(
    conn: &mut Conn,
    hash: Hash,
    username: &str,
    password: &str,
    version: i16,
) -> Result<i64, AuthError> {
    let mut nonce = [0u8; 24];
    getrandom::fill(&mut nonce).map_err(|e| AuthError::Protocol(e.to_string()))?;
    let mut client = Scram::new(hash, username, password, &B64.encode(nonce));
    let (server_first, _) = round(conn, client.client_first().into_bytes(), version).await?;
    let server_first = String::from_utf8(server_first.to_vec())
        .map_err(|_| AuthError::Protocol("server-first message is not UTF-8".into()))?;
    let client_final = client
        .client_final(&server_first)
        .map_err(AuthError::Protocol)?;
    let (server_final, lifetime) = round(conn, client_final.into_bytes(), version).await?;
    let server_final = String::from_utf8(server_final.to_vec())
        .map_err(|_| AuthError::Protocol("server-final message is not UTF-8".into()))?;
    client
        .verify_server_final(&server_final)
        .map_err(AuthError::Protocol)?;
    Ok(lifetime)
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Hash {
    Sha256,
    Sha512,
}

impl Hash {
    fn hmac(self, key: &[u8], data: &[u8]) -> Vec<u8> {
        match self {
            Self::Sha256 => mac::<hmac::Hmac<sha2::Sha256>>(key, data),
            Self::Sha512 => mac::<hmac::Hmac<sha2::Sha512>>(key, data),
        }
    }

    fn digest(self, data: &[u8]) -> Vec<u8> {
        use sha2::Digest;
        match self {
            Self::Sha256 => sha2::Sha256::digest(data).to_vec(),
            Self::Sha512 => sha2::Sha512::digest(data).to_vec(),
        }
    }

    fn salted_password(self, password: &[u8], salt: &[u8], iterations: u32) -> Vec<u8> {
        match self {
            Self::Sha256 => {
                let mut out = vec![0u8; 32];
                pbkdf2::pbkdf2_hmac::<sha2::Sha256>(password, salt, iterations, &mut out);
                out
            }
            Self::Sha512 => {
                let mut out = vec![0u8; 64];
                pbkdf2::pbkdf2_hmac::<sha2::Sha512>(password, salt, iterations, &mut out);
                out
            }
        }
    }
}

fn mac<M: Mac + KeyInit>(key: &[u8], data: &[u8]) -> Vec<u8> {
    // HMAC accepts keys of any length, so this cannot fail.
    match <M as KeyInit>::new_from_slice(key) {
        Ok(mut m) => {
            m.update(data);
            m.finalize().into_bytes().to_vec()
        }
        Err(_) => Vec::new(),
    }
}

/// Largest SCRAM iteration count accepted from a server. Kafka brokers cap it at
/// 16384; this leaves headroom for other implementations.
const MAX_SCRAM_ITERATIONS: u32 = 100_000;

/// Client side of SCRAM (RFC 5802), without channel binding.
pub(crate) struct Scram {
    hash: Hash,
    password: String,
    client_first_bare: String,
    client_nonce: String,
    server_signature: Option<Vec<u8>>,
}

impl Scram {
    pub(crate) fn new(hash: Hash, username: &str, password: &str, nonce: &str) -> Self {
        let user = username.replace('=', "=3D").replace(',', "=2C");
        Self {
            hash,
            password: password.to_string(),
            client_first_bare: format!("n={user},r={nonce}"),
            client_nonce: nonce.to_string(),
            server_signature: None,
        }
    }

    pub(crate) fn client_first(&self) -> String {
        format!("n,,{}", self.client_first_bare)
    }

    pub(crate) fn client_final(&mut self, server_first: &str) -> Result<String, String> {
        let attr = |name: char| {
            server_first.split(',').find_map(|kv| {
                kv.strip_prefix(name)
                    .and_then(|rest| rest.strip_prefix('='))
            })
        };
        if let Some(e) = attr('e') {
            return Err(format!("server error: {e}"));
        }
        let nonce = attr('r').ok_or("server-first message has no nonce")?;
        if !nonce.starts_with(&self.client_nonce) || nonce.len() <= self.client_nonce.len() {
            return Err("server nonce does not extend the client nonce".into());
        }
        let salt = B64
            .decode(attr('s').ok_or("server-first message has no salt")?)
            .map_err(|_| "server salt is not base64")?;
        let iterations: u32 = attr('i')
            .ok_or("server-first message has no iteration count")?
            .parse()
            .map_err(|_| "invalid iteration count")?;
        if iterations == 0 {
            return Err("invalid iteration count 0".into());
        }
        // PBKDF2 runs synchronously (a request timeout cannot preempt it), so
        // a hostile or broken endpoint must not choose an unbounded count.
        if iterations > MAX_SCRAM_ITERATIONS {
            return Err(format!(
                "server asks for {iterations} SCRAM iterations (more than the {MAX_SCRAM_ITERATIONS} kaf accepts; Kafka brokers use at most 16384): this is not a normal Kafka listener"
            ));
        }

        let h = self.hash;
        let salted = h.salted_password(self.password.as_bytes(), &salt, iterations);
        let client_key = h.hmac(&salted, b"Client Key");
        let stored_key = h.digest(&client_key);
        let without_proof = format!("c=biws,r={nonce}");
        let auth_message = format!("{},{server_first},{without_proof}", self.client_first_bare);
        let client_signature = h.hmac(&stored_key, auth_message.as_bytes());
        let proof: Vec<u8> = client_key
            .iter()
            .zip(&client_signature)
            .map(|(a, b)| a ^ b)
            .collect();
        let server_key = h.hmac(&salted, b"Server Key");
        self.server_signature = Some(h.hmac(&server_key, auth_message.as_bytes()));
        Ok(format!("{without_proof},p={}", B64.encode(proof)))
    }

    pub(crate) fn verify_server_final(&self, server_final: &str) -> Result<(), String> {
        if let Some(e) = server_final.strip_prefix("e=") {
            return Err(format!("server error: {e}"));
        }
        let v = server_final
            .split(',')
            .find_map(|kv| kv.strip_prefix("v="))
            .ok_or("server-final message has no signature")?;
        let v = B64
            .decode(v)
            .map_err(|_| "server signature is not base64")?;
        if Some(v) != self.server_signature {
            return Err(
                "server signature mismatch: the broker could not prove it knows the \
                        password (possible man-in-the-middle)"
                    .into(),
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn provider_tokens_are_asked_and_sent_as_bearer() {
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use kaf_core::client::token::{Token, TokenError, TokenSource};

        struct Rotating(AtomicUsize);
        impl TokenSource for Rotating {
            fn token(
                &self,
            ) -> Pin<Box<dyn Future<Output = Result<Token, TokenError>> + Send + '_>> {
                let n = self.0.fetch_add(1, Ordering::SeqCst);
                Box::pin(async move {
                    if n == 1 {
                        Err(TokenError(
                            "provider \"acme\": run `rpk cloud login`".into(),
                        ))
                    } else {
                        Ok(Token::new(format!("tok-{n}"), None))
                    }
                })
            }
        }
        let source = Rotating(AtomicUsize::new(0));
        let token = super::provider_token(&source).await.unwrap();
        let msg = super::bearer_message(&token, &[("logicalCluster".into(), "lkc-1".into())]);
        assert_eq!(
            msg,
            b"n,,\x01auth=Bearer tok-0\x01logicalCluster=lkc-1\x01\x01"
        );
        let Err(AuthError::Token(m)) = super::provider_token(&source).await else {
            panic!("a failing source is a token error")
        };
        assert!(m.contains("rpk cloud login"), "{m}");
        assert_eq!(
            super::provider_token(&source).await.unwrap(),
            "tok-2",
            "asked every time"
        );
    }

    use super::*;

    /// RFC 7677 section 3 test vector.
    #[test]
    fn scram_sha256_rfc7677() {
        let mut c = Scram::new(Hash::Sha256, "user", "pencil", "rOprNGfwEbeRWgbNEkqO");
        assert_eq!(c.client_first(), "n,,n=user,r=rOprNGfwEbeRWgbNEkqO");
        let server_first = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        assert_eq!(
            c.client_final(server_first).unwrap(),
            "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
        );
        c.verify_server_final("v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=")
            .unwrap();
        assert!(c.verify_server_final("v=AAAA").is_err());
    }

    #[test]
    fn scram_rejects_bad_server_messages() {
        let mut c = Scram::new(Hash::Sha512, "u,=x", "p", "abc");
        assert_eq!(c.client_first(), "n,,n=u=2C=3Dx,r=abc");
        assert!(
            c.client_final("r=zzz,s=AAAA,i=4096").is_err(),
            "foreign nonce"
        );
        assert!(c.client_final("e=invalid-proof").is_err());
        assert!(c.client_final("r=abcdef,s=AAAA,i=0").is_err());
        let e = c.client_final("r=abcdef,s=AAAA,i=4294967295").unwrap_err();
        assert!(e.contains("4294967295") && e.contains("100000"), "{e}");
        assert!(c.client_final("r=abcdef,s=AAAA,i=100001").is_err());
        assert!(c.client_final("r=abcdef,s=AAAA,i=4096").is_ok());
    }
}
