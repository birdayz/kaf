//! rpk's Redpanda Cloud logins (`cloud_auth` in `rpk.yaml`). kaf only reads this file.

use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::{Error, Secret, Token};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum AuthKind {
    Sso,
    ClientCredentials,
}

impl AuthKind {
    pub fn as_str(self) -> &'static str {
        match self {
            AuthKind::Sso => "sso",
            AuthKind::ClientCredentials => "client-credentials",
        }
    }

    fn parse(s: &str) -> Option<AuthKind> {
        match s {
            "sso" => Some(AuthKind::Sso),
            "client-credentials" => Some(AuthKind::ClientCredentials),
            _ => None,
        }
    }
}

/// One `cloud_auth` entry. rpk keys them by org ID plus login kind.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(default)]
pub struct CloudAuth {
    pub name: String,
    pub organization: String,
    pub org_id: String,
    kind: String,
    pub(crate) auth_token: Secret,
}

impl CloudAuth {
    pub fn kind(&self) -> Option<AuthKind> {
        AuthKind::parse(&self.kind)
    }

    fn token(&self) -> Option<Token> {
        Token::from_jwt(self.auth_token.expose()).ok()
    }
}

/// What `RpkConfig::logins` reports per entry: never a token.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RpkLogin {
    pub name: String,
    pub organization: String,
    pub org_id: String,
    pub kind: Option<AuthKind>,
    pub expires_at: Option<i64>,
}

#[derive(Deserialize, Default)]
#[serde(default)]
struct RpkYaml {
    /// rpk writes `cloud_auth`; `cloud_auths` is accepted too.
    #[serde(deserialize_with = "null_is_empty", alias = "cloud_auth")]
    cloud_auths: Vec<CloudAuth>,
    current_cloud_auth_org_id: String,
}

fn null_is_empty<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<CloudAuth>, D::Error> {
    Option::<Vec<CloudAuth>>::deserialize(d).map(Option::unwrap_or_default)
}

#[derive(Debug, Clone)]
pub struct RpkConfig {
    path: PathBuf,
    auths: Vec<CloudAuth>,
    current_org_id: String,
}

impl RpkConfig {
    /// `rpk.yaml` in the OS config dir, like rpk (≥ 23.2) and `kaf config import rpk`.
    pub fn default_path() -> Option<PathBuf> {
        dirs::config_dir().map(|d| d.join("rpk").join("rpk.yaml"))
    }

    pub fn load(path: &Path) -> Result<RpkConfig, Error> {
        let text = std::fs::read_to_string(path).map_err(|e| match e.kind() {
            std::io::ErrorKind::NotFound => Error::RpkConfigMissing {
                path: path.to_path_buf(),
            },
            _ => Error::RpkConfigUnreadable {
                path: path.to_path_buf(),
                reason: e.to_string(),
            },
        })?;
        Self::parse(path, &text)
    }

    pub fn parse(path: &Path, text: &str) -> Result<RpkConfig, Error> {
        let y: RpkYaml = serde_yaml_ng::from_str(text).map_err(|e| Error::RpkConfigInvalid {
            path: path.to_path_buf(),
            reason: scrub_quoted(&e.to_string()),
        })?;
        Ok(RpkConfig {
            path: path.to_path_buf(),
            auths: y.cloud_auths,
            current_org_id: y.current_cloud_auth_org_id,
        })
    }

    /// The org of rpk's current login (`rpk cloud login` sets it), if rpk
    /// has a login for it.
    pub fn current_org_id(&self) -> Option<&str> {
        let id = self.current_org_id.as_str();
        (!id.is_empty() && self.auths.iter().any(|a| a.org_id == id)).then_some(id)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn auths(&self) -> &[CloudAuth] {
        &self.auths
    }

    /// One entry per login, for suggestions and pickers.
    pub fn logins(&self) -> Vec<RpkLogin> {
        self.auths
            .iter()
            .map(|a| RpkLogin {
                name: a.name.clone(),
                organization: a.organization.clone(),
                org_id: a.org_id.clone(),
                kind: a.kind(),
                expires_at: a.token().map(|t| t.expires_at()),
            })
            .collect()
    }

    /// The login for `org_id` (and `kind`, if given). With several kinds for one
    /// org, a usable token wins, else the first.
    pub fn select(
        &self,
        org_id: &str,
        kind: Option<AuthKind>,
        now: i64,
    ) -> Result<&CloudAuth, Error> {
        let matches: Vec<&CloudAuth> = self
            .auths
            .iter()
            .filter(|a| a.org_id == org_id && kind.is_none_or(|k| a.kind() == Some(k)))
            .collect();
        matches
            .iter()
            .find(|a| a.token().is_some_and(|t| t.usable_at(now)))
            .or_else(|| matches.first())
            .copied()
            .ok_or_else(|| Error::RpkOrgNotFound {
                path: self.path.clone(),
                org_id: org_id.to_string(),
                kind,
                available: self
                    .auths
                    .iter()
                    .map(|a| {
                        format!(
                            "{} ({}, {})",
                            a.organization,
                            a.org_id,
                            if a.kind.is_empty() { "?" } else { &a.kind }
                        )
                    })
                    .collect(),
            })
    }
}

/// YAML errors can quote the offending value (Debug-escaped), which may be a token.
fn scrub_quoted(msg: &str) -> String {
    let mut out = String::with_capacity(msg.len());
    let mut quoted = false;
    let mut escaped = false;
    for c in msg.chars() {
        if quoted && escaped {
            escaped = false;
        } else if quoted && c == '\\' {
            escaped = true;
        } else if c == '"' {
            if !quoted {
                out.push_str("\"…");
            }
            quoted = !quoted;
            if !quoted {
                out.push('"');
            }
        } else if !quoted {
            out.push(c);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jwt::tests::jwt;

    fn yaml(now: i64) -> String {
        let valid = jwt(serde_json::json!({"exp": now + 3600}));
        let expired = jwt(serde_json::json!({"exp": now - 10}));
        format!(
            r#"
version: 7
current_profile: dev
current_cloud_auth_org_id: org-b
current_cloud_auth_kind: sso
cloud_auths:
  - name: org-a-sso Acme
    organization: Acme
    org_id: org-a
    kind: sso
    auth_token: {valid}
  - name: org-b-sso Beta
    organization: Beta
    org_id: org-b
    kind: sso
    auth_token: {expired}
  - name: org-b-client-credentials Beta
    organization: Beta
    org_id: org-b
    kind: client-credentials
    auth_token: {expired}
    client_id: cid
    client_secret: csecret
  - name: org-c-sso Gamma
    organization: Gamma
    org_id: org-c
    kind: sso
    auth_token: {expired}
profiles:
  - name: dev
    kafka_api:
      brokers: [localhost:9092]
"#
        )
    }

    fn cfg(now: i64) -> RpkConfig {
        RpkConfig::parse(Path::new("/x/rpk.yaml"), &yaml(now)).unwrap()
    }

    #[test]
    fn selects_by_org_id_not_the_current_login() {
        let c = cfg(1000);
        let a = c.select("org-a", None, 1000).unwrap();
        assert_eq!(
            (a.organization.as_str(), a.kind()),
            ("Acme", Some(AuthKind::Sso))
        );
        assert!(a.token().unwrap().usable_at(1000));
    }

    #[test]
    fn prefers_a_usable_token_else_the_first_match() {
        let c = cfg(1000);
        let b = c.select("org-b", None, 1000).unwrap();
        assert_eq!(
            b.kind(),
            Some(AuthKind::Sso),
            "every token expired: the first"
        );
        let cc = c
            .select("org-b", Some(AuthKind::ClientCredentials), 1000)
            .unwrap();
        assert_eq!(cc.kind(), Some(AuthKind::ClientCredentials));
        let text = yaml(1000);
        let valid = text
            .lines()
            .find_map(|l| l.trim().strip_prefix("auth_token: "))
            .unwrap()
            .to_string();
        let both = text.replacen(
            "kind: client-credentials\n    auth_token: ",
            &format!("kind: client-credentials\n    auth_token: {valid}\n    unused: "),
            1,
        );
        let c2 = RpkConfig::parse(Path::new("/x/rpk.yaml"), &both).unwrap();
        let usable = c2.select("org-b", None, 1000).unwrap();
        assert_eq!(
            usable.kind(),
            Some(AuthKind::ClientCredentials),
            "an entry of that kind is still usable by its auth_token"
        );
        let gamma = c.select("org-c", None, 1000).unwrap();
        assert!(!gamma.token().unwrap().usable_at(1000));
    }

    #[test]
    fn a_missing_org_lists_the_logged_in_ones() {
        let c = cfg(1000);
        let err = c.select("org-z", None, 1000).unwrap_err().to_string();
        assert!(err.contains("org-z"), "{err}");
        assert!(err.contains("Acme (org-a, sso)"), "{err}");
        assert!(err.contains("Beta (org-b, client-credentials)"), "{err}");
        assert!(err.contains("rpk cloud login"), "{err}");
        let err = c
            .select("org-a", Some(AuthKind::ClientCredentials), 1000)
            .unwrap_err()
            .to_string();
        assert!(err.contains("client-credentials"), "{err}");
    }

    #[test]
    fn logins_report_no_secrets() {
        let text = yaml(1000);
        let c = RpkConfig::parse(Path::new("/x/rpk.yaml"), &text).unwrap();
        let logins = c.logins();
        assert_eq!(logins.len(), 4);
        assert_eq!(logins[0].expires_at, Some(4600));
        let shown = format!(
            "{logins:?} {} {c:?}",
            serde_json::to_string(&logins).unwrap()
        );
        assert!(!shown.contains("csecret"), "{shown}");
        for a in c.auths() {
            assert!(!shown.contains(a.auth_token.expose()), "{shown}");
        }
    }

    #[test]
    fn reads_rpks_cloud_auth_key_and_current_org() {
        let c = cfg(1000);
        assert_eq!(c.current_org_id(), Some("org-b"));
        let rpk = yaml(1000).replace("cloud_auths:", "cloud_auth:");
        let r = RpkConfig::parse(Path::new("/x/rpk.yaml"), &rpk).unwrap();
        assert_eq!(r.auths().len(), 4, "rpk's own key");
        assert_eq!(r.current_org_id(), Some("org-b"));
        let gone = yaml(1000).replace(
            "current_cloud_auth_org_id: org-b",
            "current_cloud_auth_org_id: org-z",
        );
        let g = RpkConfig::parse(Path::new("/x/rpk.yaml"), &gone).unwrap();
        assert_eq!(g.current_org_id(), None, "a current org without a login");
    }

    #[test]
    fn empty_and_profile_only_files_have_no_logins() {
        for text in ["", "profiles: []\n", "cloud_auths: ~\n"] {
            let c = RpkConfig::parse(Path::new("rpk.yaml"), text).unwrap();
            assert!(c.auths().is_empty());
            assert!(matches!(
                c.select("org-a", None, 0),
                Err(Error::RpkOrgNotFound { .. })
            ));
        }
    }

    #[test]
    fn parse_errors_do_not_quote_values() {
        let text = "cloud_auths: \"eyJsecret\"\n";
        let err = RpkConfig::parse(Path::new("rpk.yaml"), text)
            .unwrap_err()
            .to_string();
        assert!(err.contains("invalid rpk config"), "{err}");
        assert!(!err.contains("eyJsecret"), "{err}");
        assert_eq!(scrub_quoted(r#"a "b" c "d"#), r#"a "…" c "…"#);
        assert_eq!(
            scrub_quoted(r#"string "x\"SECRET\\" end"#),
            r#"string "…" end"#
        );
    }

    #[test]
    fn a_missing_file_says_to_log_in_with_rpk() {
        let dir = tempfile::tempdir().unwrap();
        let err = RpkConfig::load(&dir.path().join("rpk.yaml"))
            .unwrap_err()
            .to_string();
        assert!(err.contains("rpk cloud login"), "{err}");
    }
}
