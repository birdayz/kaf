//! JWT claims without signature verification: kaf only needs to know when a token
//! expires and whom it is for. The Cloud API verifies the signature.

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use serde::{Deserialize, Serialize};

use crate::Secret;

/// A token is refreshed (or reported expired) this long before its `exp`, so it does
/// not run out between being handed out and reaching the broker or API.
pub const REFRESH_MARGIN_SECS: i64 = 60;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Claims {
    pub exp: Option<i64>,
    pub aud: Vec<String>,
    pub azp: Option<String>,
    pub sub: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum JwtError {
    #[error("not a JWT (expected three dot-separated parts)")]
    Shape,
    #[error("JWT payload is not base64url")]
    Base64,
    #[error("JWT payload is not a JSON object: {0}")]
    Json(String),
    #[error("JWT has no exp claim (non-expiring tokens are not accepted)")]
    NoExpiry,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum OneOrMany {
    One(String),
    Many(Vec<String>),
}

#[derive(Deserialize)]
struct RawClaims {
    #[serde(default)]
    exp: Option<serde_json::Number>,
    #[serde(default)]
    aud: Option<OneOrMany>,
    #[serde(default)]
    azp: Option<String>,
    #[serde(default)]
    sub: Option<String>,
}

impl Claims {
    pub fn parse(token: &str) -> Result<Claims, JwtError> {
        let mut parts = token.split('.');
        let (Some(_), Some(payload), Some(_), None) =
            (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return Err(JwtError::Shape);
        };
        let bytes = URL_SAFE_NO_PAD
            .decode(payload.trim_end_matches('='))
            .map_err(|_| JwtError::Base64)?;
        let raw: RawClaims =
            serde_json::from_slice(&bytes).map_err(|e| JwtError::Json(e.to_string()))?;
        Ok(Claims {
            exp: raw
                .exp
                .and_then(|n| n.as_i64().or_else(|| n.as_f64().map(|f| f.floor() as i64))),
            aud: match raw.aud {
                None => vec![],
                Some(OneOrMany::One(a)) => vec![a],
                Some(OneOrMany::Many(a)) => a,
            },
            azp: raw.azp,
            sub: raw.sub,
        })
    }
}

/// A Cloud access token and its expiry (unix seconds). `Debug` never shows it.
#[derive(Clone, Debug)]
pub struct Token {
    secret: Secret,
    expires_at: i64,
    claims: Claims,
}

impl Token {
    /// A JWT with an `exp` claim, as rpk stores them.
    pub fn from_jwt(raw: impl Into<String>) -> Result<Token, JwtError> {
        let secret = Secret::new(raw);
        let claims = Claims::parse(secret.expose())?;
        let expires_at = claims.exp.ok_or(JwtError::NoExpiry)?;
        Ok(Token {
            secret,
            expires_at,
            claims,
        })
    }

    /// An OAuth token response: the JWT's `exp` if it has one, else `expires_in`.
    pub(crate) fn from_response(
        raw: String,
        expires_in: Option<i64>,
        now: i64,
    ) -> Result<Token, JwtError> {
        let secret = Secret::new(raw);
        let claims = Claims::parse(secret.expose()).unwrap_or_default();
        let expires_at = claims
            .exp
            .or_else(|| expires_in.map(|s| now.saturating_add(s)))
            .ok_or(JwtError::NoExpiry)?;
        Ok(Token {
            secret,
            expires_at,
            claims,
        })
    }

    pub fn expose(&self) -> &str {
        self.secret.expose()
    }

    pub fn expires_at(&self) -> i64 {
        self.expires_at
    }

    pub fn claims(&self) -> &Claims {
        &self.claims
    }

    /// Valid for at least [`REFRESH_MARGIN_SECS`] more.
    pub fn usable_at(&self, now: i64) -> bool {
        self.expires_at > now.saturating_add(REFRESH_MARGIN_SECS)
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn jwt(claims: serde_json::Value) -> String {
        let enc = |v: &[u8]| URL_SAFE_NO_PAD.encode(v);
        format!(
            "{}.{}.{}",
            enc(br#"{"alg":"RS256","typ":"JWT"}"#),
            enc(claims.to_string().as_bytes()),
            enc(b"signature-not-checked")
        )
    }

    #[test]
    fn parses_exp_aud_and_azp() {
        let c = Claims::parse(&jwt(serde_json::json!({
            "exp": 1_700_000_000, "aud": ["a", "b"], "azp": "client", "sub": "u"
        })))
        .unwrap();
        assert_eq!(c.exp, Some(1_700_000_000));
        assert_eq!(c.aud, ["a", "b"]);
        assert_eq!(c.azp.as_deref(), Some("client"));
        assert_eq!(c.sub.as_deref(), Some("u"));

        let c = Claims::parse(&jwt(serde_json::json!({"exp": 17.9, "aud": "one"}))).unwrap();
        assert_eq!((c.exp, c.aud), (Some(17), vec!["one".to_string()]));
    }

    #[test]
    fn padded_payloads_are_accepted() {
        let t = jwt(serde_json::json!({"exp": 1}));
        let mut parts: Vec<String> = t.split('.').map(String::from).collect();
        while !parts[1].len().is_multiple_of(4) {
            parts[1].push('=');
        }
        assert_eq!(Claims::parse(&parts.join(".")).unwrap().exp, Some(1));
    }

    #[test]
    fn malformed_tokens_are_rejected_without_echoing_them() {
        for (t, want) in [
            ("secretvalue", JwtError::Shape),
            ("a.b", JwtError::Shape),
            ("a.b.c.d", JwtError::Shape),
            ("a.!!!.c", JwtError::Base64),
        ] {
            assert_eq!(Claims::parse(t).unwrap_err(), want);
        }
        let not_json = format!("x.{}.y", URL_SAFE_NO_PAD.encode("secretvalue"));
        let err = Claims::parse(&not_json).unwrap_err();
        assert!(matches!(err, JwtError::Json(_)));
        assert!(!err.to_string().contains("secretvalue"), "{err}");
    }

    #[test]
    fn expiry_needs_exp_and_honors_the_margin() {
        assert_eq!(
            Token::from_jwt(jwt(serde_json::json!({"aud": "x"}))).unwrap_err(),
            JwtError::NoExpiry
        );
        let t = Token::from_jwt(jwt(serde_json::json!({"exp": 1000}))).unwrap();
        assert_eq!(t.expires_at(), 1000);
        assert!(t.usable_at(1000 - REFRESH_MARGIN_SECS - 1));
        assert!(!t.usable_at(1000 - REFRESH_MARGIN_SECS));
        assert!(!t.usable_at(1000));
        assert!(!t.usable_at(5000));
        assert!(!t.usable_at(i64::MAX));
    }

    #[test]
    fn token_responses_fall_back_to_expires_in() {
        let t = Token::from_response(jwt(serde_json::json!({"exp": 500})), Some(10), 0).unwrap();
        assert_eq!(t.expires_at(), 500);
        let t = Token::from_response("opaque".into(), Some(3600), 100).unwrap();
        assert_eq!(t.expires_at(), 3700);
        assert_eq!(
            Token::from_response("opaque".into(), None, 100).unwrap_err(),
            JwtError::NoExpiry
        );
    }

    #[test]
    fn debug_hides_the_token() {
        let raw = jwt(serde_json::json!({"exp": 1000}));
        let t = Token::from_jwt(raw.clone()).unwrap();
        let shown = format!("{t:?}");
        assert!(!shown.contains(&raw), "{shown}");
        assert!(!shown.contains(raw.split('.').nth(1).unwrap()), "{shown}");
        assert!(shown.contains("***"), "{shown}");
    }
}
