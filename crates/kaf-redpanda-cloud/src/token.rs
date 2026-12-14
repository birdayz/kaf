use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde::Deserialize;

use crate::api;
use crate::{AuthKind, Endpoints, Error, Organization, RpkConfig, Secret, Token};

/// How a provider gets its Cloud token.
#[derive(Debug, Clone)]
pub enum Login {
    /// Reuse rpk's login for the configured org; `path` defaults to
    /// [`RpkConfig::default_path`]. `kind` pins rpk's login kind.
    Rpk {
        path: Option<PathBuf>,
        kind: Option<AuthKind>,
    },
    /// A service account (OAuth client credentials grant).
    ClientCredentials {
        client_id: String,
        client_secret: Secret,
    },
    /// Device-code SSO: needs a kaf OAuth client ID (RFC 0011), not available yet.
    Sso,
}

#[derive(Debug, Clone)]
pub struct Settings {
    /// The provider name, for "run `kaf provider login NAME`" hints.
    pub name: String,
    /// The org every token must belong to. `None` only while setting a provider
    /// up, to learn the org from [`CloudTokens::organization`].
    pub org_id: Option<String>,
    pub login: Login,
    pub endpoints: Endpoints,
}

/// Unix seconds.
pub type Clock = Arc<dyn Fn() -> i64 + Send + Sync>;

fn system_clock() -> Clock {
    Arc::new(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or_default()
    })
}

/// An HTTP client for the Cloud APIs: rustls, timeouts, no redirects (a bearer
/// token is never replayed to another location).
pub fn http_client() -> Result<reqwest::Client, Error> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(30))
        .connect_timeout(Duration::from_secs(10))
        .user_agent(concat!("kaf/", env!("CARGO_PKG_VERSION")))
        .build()
        .map_err(|e| {
            Error::Config(format!(
                "cannot build the HTTP client: {e}; check the system TLS setup, and report it if it persists"
            ))
        })
}

/// Hands out a valid Cloud token for one org: cached until
/// [`REFRESH_MARGIN_SECS`](crate::REFRESH_MARGIN_SECS) before expiry, then re-read
/// from rpk.yaml or minted again with client credentials (audit S4: never a token
/// fetched once and treated as static). Every new token is checked against the
/// configured org with `GetCurrentOrganization`.
#[derive(Clone)]
pub struct CloudTokens {
    inner: Arc<Inner>,
}

struct Inner {
    settings: Settings,
    http: reqwest::Client,
    clock: Clock,
    current: tokio::sync::Mutex<Option<Token>>,
    org: Mutex<Option<Organization>>,
}

impl fmt::Debug for CloudTokens {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloudTokens")
            .field("settings", &self.inner.settings)
            .finish_non_exhaustive()
    }
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    #[serde(default)]
    expires_in: Option<i64>,
}

impl CloudTokens {
    pub fn new(settings: Settings) -> Result<CloudTokens, Error> {
        Self::with(settings, http_client()?, system_clock())
    }

    pub fn with(
        settings: Settings,
        http: reqwest::Client,
        clock: Clock,
    ) -> Result<CloudTokens, Error> {
        if matches!(settings.login, Login::Sso) {
            return Err(Error::SsoUnsupported);
        }
        Ok(CloudTokens {
            inner: Arc::new(Inner {
                settings,
                http,
                clock,
                current: tokio::sync::Mutex::new(None),
                org: Mutex::new(None),
            }),
        })
    }

    pub fn settings(&self) -> &Settings {
        &self.inner.settings
    }

    pub(crate) fn http(&self) -> &reqwest::Client {
        &self.inner.http
    }

    /// What to run when the login is missing, expired or rejected.
    pub fn login_hint(&self) -> String {
        match &self.inner.settings.login {
            Login::Rpk { .. } => "run `rpk cloud login`".into(),
            _ => format!("run `kaf provider login {}`", self.inner.settings.name),
        }
    }

    /// A token valid for at least the refresh margin, for this org.
    pub async fn token(&self) -> Result<Token, Error> {
        let mut current = self.inner.current.lock().await;
        let now = (self.inner.clock)();
        if let Some(t) = current.as_ref().filter(|t| t.usable_at(now)) {
            return Ok(t.clone());
        }
        let t = self.acquire(now).await?;
        if !t.usable_at(now) {
            return Err(Error::InvalidToken {
                reason: format!(
                    "the new token expires at {} (unix), within the refresh margin; check the system clock",
                    t.expires_at()
                ),
                hint: self.login_hint(),
            });
        }
        self.check_audience(&t)?;
        let org = self.check_org(&t).await?;
        *self.inner.org.lock().unwrap() = Some(org);
        *current = Some(t.clone());
        Ok(t)
    }

    /// The org of the current token (fetches one if needed).
    pub async fn organization(&self) -> Result<Organization, Error> {
        self.token().await?;
        Ok(self
            .inner
            .org
            .lock()
            .unwrap()
            .clone()
            .expect("token() stores the org"))
    }

    /// Drop `rejected` (if still current) so the next [`token`](Self::token)
    /// re-reads or re-mints instead of handing it out again.
    pub(crate) async fn invalidate(&self, rejected: &Token) {
        let mut current = self.inner.current.lock().await;
        if current
            .as_ref()
            .is_some_and(|t| t.expose() == rejected.expose())
        {
            *current = None;
        }
    }

    async fn acquire(&self, now: i64) -> Result<Token, Error> {
        let s = &self.inner.settings;
        match &s.login {
            Login::ClientCredentials {
                client_id,
                client_secret,
            } => self.mint(client_id, client_secret, now).await,
            Login::Rpk { path, kind } => {
                let path = match path {
                    Some(p) => p.clone(),
                    None => RpkConfig::default_path().ok_or(Error::NoConfigDir)?,
                };
                let org_id = s.org_id.as_deref().ok_or_else(|| {
                    Error::Config(
                        "an rpk login is chosen by org ID; pick one from RpkConfig::logins".into(),
                    )
                })?;
                let cfg = RpkConfig::load(&path)?;
                let auth = cfg.select(org_id, *kind, now)?;
                if !auth.auth_token.is_empty() {
                    match Token::from_jwt(auth.auth_token.expose()) {
                        Ok(t) if t.usable_at(now) => return Ok(t),
                        Ok(_) => {}
                        Err(e) if !auth.has_client_credentials() => {
                            return Err(Error::InvalidToken {
                                reason: format!("{} in {}", e, path.display()),
                                hint: self.login_hint(),
                            });
                        }
                        Err(_) => {}
                    }
                }
                if auth.has_client_credentials() {
                    return self.mint(&auth.client_id, &auth.client_secret, now).await;
                }
                Err(Error::LoginExpired {
                    org_id: org_id.to_string(),
                    hint: self.login_hint(),
                })
            }
            Login::Sso => Err(Error::SsoUnsupported),
        }
    }

    async fn mint(&self, client_id: &str, secret: &Secret, now: i64) -> Result<Token, Error> {
        let e = &self.inner.settings.endpoints;
        let url = format!("{}/oauth/token", e.auth_url.trim_end_matches('/'));
        let form = [
            ("grant_type", "client_credentials"),
            ("client_id", client_id),
            ("client_secret", secret.expose()),
            ("audience", e.audience.as_str()),
        ];
        let unavailable = |detail: String| Error::Unavailable {
            what: "the token request".into(),
            detail,
        };
        let resp = self
            .inner
            .http
            .post(&url)
            .form(&form)
            .send()
            .await
            .map_err(|e| unavailable(api::transport_detail(e)))?;
        let status = resp.status().as_u16();
        let body = resp
            .bytes()
            .await
            .map_err(|e| unavailable(api::transport_detail(e)))?;
        if !(200..300).contains(&status) {
            let encoded = form_encode(secret.expose());
            let (_, message) = api::error_body(&body, &[secret.expose(), &encoded]);
            return Err(match status {
                400 | 401 | 403 => Error::ClientCredentialsRejected {
                    url,
                    status,
                    message,
                    hint: self.login_hint_for_credentials(),
                },
                _ => unavailable(format!("HTTP {status}")),
            });
        }
        let r: TokenResponse = serde_json::from_slice(&body).map_err(|e| Error::Decode {
            what: "the token request".into(),
            reason: e.to_string(),
        })?;
        Token::from_response(r.access_token, r.expires_in, now).map_err(|e| Error::InvalidToken {
            reason: e.to_string(),
            hint: self.login_hint_for_credentials(),
        })
    }

    fn login_hint_for_credentials(&self) -> String {
        match &self.inner.settings.login {
            Login::Rpk { .. } => {
                "rpk's saved client credentials no longer work; run `rpk cloud login`".into()
            }
            _ => format!(
                "check the client ID and secret, then run `kaf provider login {}`",
                self.inner.settings.name
            ),
        }
    }

    fn check_audience(&self, t: &Token) -> Result<(), Error> {
        let want = &self.inner.settings.endpoints.audience;
        let aud = &t.claims().aud;
        if aud.is_empty() || aud.iter().any(|a| a == want) {
            return Ok(());
        }
        Err(Error::WrongAudience {
            got: aud.join(", "),
            want: want.clone(),
            hint: self.login_hint(),
        })
    }

    async fn check_org(&self, t: &Token) -> Result<Organization, Error> {
        let s = &self.inner.settings;
        let what = "GetCurrentOrganization";
        let resp: crate::wire::GetCurrentOrganizationResponse = api::call(
            &self.inner.http,
            &s.endpoints.api_url,
            api::GET_CURRENT_ORGANIZATION,
            t,
            &crate::wire::Empty {},
            &[],
        )
        .await
        .map_err(|e| {
            api::to_error(
                e,
                what,
                &self.login_hint(),
                "the login cannot read its organization",
            )
        })?;
        let org = resp
            .organization
            .filter(|o| !o.id.is_empty())
            .ok_or_else(|| Error::Decode {
                what: what.into(),
                reason: "no organization in the response".into(),
            })?;
        if let Some(want) = &s.org_id
            && &org.id != want
        {
            return Err(Error::WrongOrg {
                provider: s.name.clone(),
                got_id: org.id,
                got_name: org.name,
                want: want.clone(),
                hint: self.login_hint(),
            });
        }
        Ok(org)
    }
}

/// `application/x-www-form-urlencoded` value encoding, to scrub a secret a server
/// echoes back from the form body.
fn form_encode(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'*' | b'-' | b'.' | b'_' => {
                out.push(b as char)
            }
            b' ' => out.push('+'),
            b => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    #[test]
    fn form_encoding_matches_reqwest() {
        assert_eq!(
            super::form_encode("a+b/c= d&é*-._"),
            "a%2Bb%2Fc%3D+d%26%C3%A9*-._"
        );
    }
}
