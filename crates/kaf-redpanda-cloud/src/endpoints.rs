pub const PROD_API_URL: &str = "https://api.redpanda.com";
pub const PROD_AUDIENCE: &str = "cloudv2-production.redpanda.cloud";

const API_URL_ENV: &str = "KAF_REDPANDA_API_URL";
const AUDIENCE_ENV: &str = "KAF_REDPANDA_AUDIENCE";

/// Where the Cloud API lives and which audience its tokens must carry.
/// Production by default; the hidden `KAF_REDPANDA_API_URL` and
/// `KAF_REDPANDA_AUDIENCE` overrides point kaf (and the live test) at a mock
/// server or a non-production Cloud.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Endpoints {
    pub api_url: String,
    pub audience: String,
}

impl Default for Endpoints {
    fn default() -> Self {
        Self {
            api_url: PROD_API_URL.into(),
            audience: PROD_AUDIENCE.into(),
        }
    }
}

impl Endpoints {
    pub fn from_env() -> Self {
        Self::with_overrides(|k| std::env::var(k).ok())
    }

    fn with_overrides(var: impl Fn(&str) -> Option<String>) -> Self {
        let mut e = Self::default();
        for (key, dst) in [
            (API_URL_ENV, &mut e.api_url),
            (AUDIENCE_ENV, &mut e.audience),
        ] {
            if let Some(v) = var(key).filter(|v| !v.is_empty()) {
                *dst = v;
            }
        }
        e
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn production_unless_overridden() {
        assert_eq!(Endpoints::with_overrides(|_| None), Endpoints::default());
        assert_eq!(Endpoints::default().api_url, "https://api.redpanda.com");
        let e = Endpoints::with_overrides(|k| match k {
            "KAF_REDPANDA_API_URL" => Some("http://127.0.0.1:1".into()),
            "KAF_REDPANDA_AUDIENCE" => Some(String::new()),
            _ => None,
        });
        assert_eq!(e.api_url, "http://127.0.0.1:1");
        assert_eq!(e.audience, PROD_AUDIENCE, "an empty override is ignored");
        let e = Endpoints::with_overrides(|k| (k == "KAF_REDPANDA_AUDIENCE").then(|| "aud".into()));
        assert_eq!(e.audience, "aud");
    }
}
