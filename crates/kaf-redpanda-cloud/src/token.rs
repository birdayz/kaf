use std::fmt;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::api;
use crate::{AuthKind, Endpoints, Error, Organization, RpkConfig, Secret, Token};

/// How a provider gets its Cloud token.
#[derive(Debug, Clone)]
pub enum Login {
    /// Reuse rpk's login for the configured org: `rpk cloud auth token` (rpk's
    /// public interface; `command` defaults to `$KAF_RPK`, else `rpk` from
    /// PATH), and when rpk's current login is another org (or expired), the
    /// org's entry in rpk.yaml (read only). `path` defaults to
    /// [`RpkConfig::default_path`]; `kind` pins rpk.yaml's login kind.
    Rpk {
        path: Option<PathBuf>,
        kind: Option<AuthKind>,
        command: Option<PathBuf>,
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
/// [`REFRESH_MARGIN_SECS`](crate::REFRESH_MARGIN_SECS) before expiry, then asked
/// from rpk again (audit S4: never a token fetched once and treated as static). Every new token is checked against the
/// configured org with `GET /v1/organizations/current`.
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
    /// The org of recently checked tokens: one `GetCurrentOrganization` per
    /// token, also when rpk hands out the same token again.
    checked: Mutex<Vec<(Secret, Organization)>>,
}

impl fmt::Debug for CloudTokens {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CloudTokens")
            .field("settings", &self.inner.settings)
            .finish_non_exhaustive()
    }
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
                checked: Mutex::new(Vec::new()),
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
            Login::Rpk { .. } => match &self.inner.settings.org_id {
                Some(org) => format!(
                    "run `rpk cloud login` (expired), or `rpk cloud auth use {org}` (rpk is logged in to another org)"
                ),
                None => "run `rpk cloud login`".into(),
            },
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
    /// asks rpk again instead of handing it out again.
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
            Login::Rpk {
                path,
                kind,
                command,
            } => {
                let org_id = s.org_id.as_deref().ok_or_else(|| {
                    Error::Config(
                        "an rpk login is chosen by org ID; pick one from RpkConfig::logins".into(),
                    )
                })?;
                // Without rpk (a desktop app started from a launcher often
                // lacks the user's PATH), rpk.yaml's saved login for the org.
                let (current, missing) = match rpk_command_token(command.as_deref()).await {
                    Ok(t) => (Some(t), None),
                    Err(Error::RpkNotFound { program, .. }) => (None, Some(program)),
                    Err(e) => return Err(e),
                };
                let mut other = None;
                if let Some(current) = current.filter(|t| t.usable_at(now)) {
                    self.check_audience(&current)?;
                    let org = self.org_of(&current).await?;
                    if org.id == org_id {
                        return Ok(current);
                    }
                    other = Some(org);
                }
                let hint = match (&other, &missing) {
                    (Some(o), _) => format!(
                        "rpk's current login is org {} ({}): run `rpk cloud auth use {org_id}` to switch rpk to this org, or `rpk cloud login` to log in to it",
                        o.name, o.id
                    ),
                    (None, Some(_)) => "run `rpk cloud login`".to_string(),
                    (None, None) => format!(
                        "rpk's current login has expired: run `rpk cloud login`, or `rpk cloud auth use {org_id}` if rpk is logged in to this org"
                    ),
                };
                let path = match path {
                    Some(p) => p.clone(),
                    None => RpkConfig::default_path().ok_or(Error::NoConfigDir)?,
                };
                let saved = self.rpk_yaml_token(&path, org_id, *kind, now, &hint).await;
                if let Some(program) = missing {
                    return saved.map_err(|e| Error::RpkNotFound {
                        program,
                        fallback: Some(e.to_string()),
                    });
                }
                match saved {
                    Err(Error::RpkConfigMissing { .. } | Error::RpkOrgNotFound { .. })
                        if other.is_some() =>
                    {
                        let o = other.expect("checked");
                        Err(Error::WrongOrg {
                            provider: s.name.clone(),
                            got_id: o.id,
                            got_name: o.name,
                            want: org_id.to_string(),
                            hint,
                        })
                    }
                    r => r,
                }
            }
            Login::Sso => Err(Error::SsoUnsupported),
        }
    }

    /// The org's login in rpk.yaml: its token, if still valid.
    async fn rpk_yaml_token(
        &self,
        path: &std::path::Path,
        org_id: &str,
        kind: Option<AuthKind>,
        now: i64,
        hint: &str,
    ) -> Result<Token, Error> {
        let cfg = RpkConfig::load(path)?;
        let auth = cfg.select(org_id, kind, now)?;
        if !auth.auth_token.is_empty() {
            match Token::from_jwt(auth.auth_token.expose()) {
                Ok(t) if t.usable_at(now) => return Ok(t),
                Ok(_) => {}
                Err(e) => {
                    return Err(Error::InvalidToken {
                        reason: format!("{} in {}", e, path.display()),
                        hint: hint.to_string(),
                    });
                }
            }
        }
        Err(Error::LoginExpired {
            org_id: org_id.to_string(),
            hint: hint.to_string(),
        })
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
        let org = self.org_of(t).await?;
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

    /// The org `t` belongs to; asked once per token.
    async fn org_of(&self, t: &Token) -> Result<Organization, Error> {
        if let Some((_, o)) = self
            .inner
            .checked
            .lock()
            .unwrap()
            .iter()
            .find(|(k, _)| k.expose() == t.expose())
        {
            return Ok(o.clone());
        }
        let org = self.fetch_org(t).await?;
        let mut checked = self.inner.checked.lock().unwrap();
        if checked.len() >= 4 {
            checked.remove(0);
        }
        checked.push((Secret::new(t.expose()), org.clone()));
        Ok(org)
    }

    async fn fetch_org(&self, t: &Token) -> Result<Organization, Error> {
        let s = &self.inner.settings;
        let what = "GetCurrentOrganization";
        let resp: crate::wire::GetCurrentOrganizationResponse = api::call(
            &self.inner.http,
            &s.endpoints.api_url,
            &api::Request::get(api::CURRENT_ORGANIZATION),
            t,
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
        Ok(org)
    }
}

/// How long `rpk cloud auth token` may take (it can refresh over the network).
const RPK_TIMEOUT: Duration = Duration::from_secs(30);

/// rpk's current token: `rpk cloud auth token` run as argv (no shell). stdout
/// is the token; on failure stderr is the error, with anything token-like cut.
async fn rpk_command_token(command: Option<&std::path::Path>) -> Result<Token, Error> {
    let program = match command {
        Some(p) => p.as_os_str().to_owned(),
        None => std::env::var_os("KAF_RPK").unwrap_or_else(|| "rpk".into()),
    };
    let shown = program.to_string_lossy().into_owned();
    let mut attempt = 0;
    let child = loop {
        let spawned = tokio::process::Command::new(&program)
            .args(["cloud", "auth", "token"])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .kill_on_drop(true)
            .spawn();
        match spawned {
            Ok(c) => break c,
            // A freshly written binary can be briefly busy while another
            // process forks; rpk being upgraded right now looks the same.
            Err(e) if e.kind() == std::io::ErrorKind::ExecutableFileBusy && attempt < 5 => {
                attempt += 1;
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                return Err(Error::RpkNotFound {
                    program: shown,
                    fallback: None,
                });
            }
            Err(e) => {
                return Err(Error::RpkFailed {
                    program: shown,
                    message: e.to_string(),
                });
            }
        }
    };
    let out = tokio::time::timeout(RPK_TIMEOUT, child.wait_with_output())
        .await
        .map_err(|_| Error::RpkFailed {
            program: shown.clone(),
            message: format!("no answer within {}s", RPK_TIMEOUT.as_secs()),
        })?
        .map_err(|e| Error::RpkFailed {
            program: shown.clone(),
            message: e.to_string(),
        })?;
    let stdout = Secret::new(String::from_utf8_lossy(&out.stdout).trim().to_string());
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        return Err(Error::RpkFailed {
            program: shown,
            message: scrub_tokens(stderr.trim(), stdout.expose()),
        });
    }
    Token::from_jwt(stdout.expose()).map_err(|e| Error::InvalidToken {
        reason: format!("`{shown} cloud auth token` printed no valid token ({e})"),
        hint: "run `rpk cloud login`".into(),
    })
}

/// `text` without `secret` and without JWT-like words, at most 300 chars.
fn scrub_tokens(text: &str, secret: &str) -> String {
    let text = if secret.is_empty() {
        text.to_string()
    } else {
        text.replace(secret, "…")
    };
    let mut out: String = text
        .split_inclusive(char::is_whitespace)
        .map(|w| {
            if w.trim_start().starts_with("eyJ") {
                "… "
            } else {
                w
            }
        })
        .collect();
    if out.chars().count() > 300 {
        out = out.chars().take(300).collect::<String>() + "…";
    }
    if out.is_empty() {
        "it exited with an error and said nothing".into()
    } else {
        out
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn rpk_errors_never_carry_tokens() {
        let s = super::scrub_tokens("bad token eyJhbGc.x.y given; also sekrit", "sekrit");
        assert_eq!(s, "bad token … given; also …");
        assert_eq!(
            super::scrub_tokens("", ""),
            "it exited with an error and said nothing"
        );
        assert!(super::scrub_tokens(&"x".repeat(400), "").ends_with('…'));
    }
}
