//! The `via` setting: how broker connections reach a cluster (RFC 0007).
//!
//! | `via` | connections |
//! |-------|-------------|
//! | unset, `direct` | direct TCP |
//! | `k8s://[context]/[namespace]` | Kubernetes port-forward to the broker pods |
//! | `ssh://[user@]host[:port]` | `ssh -W` through a bastion |
//! | `socks5://[user:pass@]host:port` | an external SOCKS5 proxy |

use std::fmt;
use std::str::FromStr;
use std::sync::Arc;

use kaf_client::ProxySpec;
use kaf_tunnel::{SshDialer, SshTarget, Tunnel};

#[derive(Clone, PartialEq, Eq, Hash)]
pub enum Via {
    Direct,
    K8s {
        /// `None` = the current kube context.
        context: Option<String>,
        /// `None` = the context's default namespace.
        namespace: Option<String>,
    },
    Ssh(SshTarget),
    Socks5 {
        address: String,
        credentials: Option<(String, String)>,
    },
}

/// Display a configured route without disclosing credentials, even when it
/// cannot be parsed. Never echo a malformed URL in a diagnostic.
pub fn redact_via(s: &str) -> String {
    match s.parse::<Via>() {
        Ok(v @ Via::Socks5 { .. }) => v.to_string(),
        Ok(_) => s.to_owned(),
        Err(_) => "[invalid via]".into(),
    }
}

impl fmt::Debug for Via {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ViaError {
    #[error("invalid via: {reason}")]
    Invalid { reason: String },
    #[error(transparent)]
    K8s(#[from] kaf_k8s::Error),
    #[error("{0}")]
    Setup(String),
    #[error("cannot start the tunnel listener: {0}")]
    Listener(#[from] std::io::Error),
}

const EXPECTED: &str =
    "expected k8s://[context]/[namespace], ssh://[user@]host[:port], socks5://host:port or direct";

impl FromStr for Via {
    type Err = ViaError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let invalid = |reason: String| ViaError::Invalid { reason };
        let s = s.trim();
        if matches!(s, "" | "direct" | "none") {
            return Ok(Self::Direct);
        }
        let Some((scheme, rest)) = s.split_once("://") else {
            return Err(invalid(EXPECTED.into()));
        };
        let opt = |v: &str| (!v.is_empty()).then(|| v.to_string());
        match scheme.to_ascii_lowercase().as_str() {
            "k8s" | "kubernetes" => {
                // Context names may contain "/" (EKS ARNs); namespaces can't,
                // so the namespace is whatever follows the last "/".
                let (context, namespace) = match rest.rsplit_once('/') {
                    Some((c, n)) => (opt(c), opt(n)),
                    None => (opt(rest), None),
                };
                Ok(Self::K8s { context, namespace })
            }
            "ssh"
                if rest
                    .rsplit_once('@')
                    .is_some_and(|(user, _)| user.contains(':')) =>
            {
                Err(invalid(
                    "ssh expects [user@]host[:port]; use an SSH key or agent, not a password"
                        .into(),
                ))
            }
            "ssh" => rest
                .trim_end_matches('/')
                .parse()
                .map(Self::Ssh)
                .map_err(invalid),
            "socks5" | "socks5h" => {
                let rest = rest.trim_end_matches('/');
                let (credentials, address) = match rest.rsplit_once('@') {
                    Some((cred, addr)) => {
                        let (u, p) = cred.split_once(':').unwrap_or((cred, ""));
                        (Some((u.to_string(), p.to_string())), addr)
                    }
                    None => (None, rest),
                };
                match address.rsplit_once(':') {
                    Some((host, port))
                        if !host.is_empty() && port.parse::<u16>().is_ok_and(|p| p != 0) =>
                    {
                        Ok(Self::Socks5 {
                            address: address.to_string(),
                            credentials,
                        })
                    }
                    _ => Err(invalid("socks5 needs host:port".into())),
                }
            }
            _ => Err(invalid(format!("unknown scheme; {EXPECTED}"))),
        }
    }
}

impl fmt::Display for Via {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Direct => f.write_str("direct"),
            Self::K8s { context, namespace } => write!(
                f,
                "k8s://{}/{}",
                context.as_deref().unwrap_or_default(),
                namespace.as_deref().unwrap_or_default()
            ),
            Self::Ssh(t) => write!(f, "ssh://{t}"),
            // Never print proxy passwords.
            Self::Socks5 {
                address,
                credentials,
            } => match credentials {
                Some((u, _)) => write!(f, "socks5://{u}:***@{address}"),
                None => write!(f, "socks5://{address}"),
            },
        }
    }
}

impl Via {
    /// The kube context used for `k8s-secret:` references of a cluster
    /// with this `via` (`None` = current context).
    pub fn kube_context(&self) -> Option<&str> {
        match self {
            Self::K8s { context, .. } => context.as_deref(),
            _ => None,
        }
    }
}

/// Tunnels shared by the Kafka and registry clients in one front end. Use the
/// parsed route as the key: Display masks passwords and cannot identify routes.
#[derive(Default)]
pub struct Routes(std::sync::Mutex<std::collections::HashMap<Via, Arc<Route>>>);

impl Routes {
    /// Starts a route on first use (no network I/O; see [`start_lazy`]).
    pub fn get(&self, via: &Via) -> Result<Arc<Route>, ViaError> {
        let mut routes = self
            .0
            .lock()
            .map_err(|_| ViaError::Setup("tunnel registry poisoned".into()))?;
        if let Some(route) = routes.get(via) {
            return Ok(route.clone());
        }
        let route = Arc::new(start_lazy(via)?);
        routes.insert(via.clone(), route.clone());
        Ok(route)
    }

    /// Most SOCKS5 errors hide the underlying failure. Include one if available.
    pub fn last_error(&self) -> Option<String> {
        self.0.lock().ok()?.values().find_map(|r| r.last_error())
    }
}

/// A started `via`: the proxy for the Kafka client plus the in-process
/// tunnel that serves it, if any. Keep it alive as long as the client.
#[derive(Default)]
pub struct Route {
    proxy: Option<ProxySpec>,
    tunnel: Option<Tunnel>,
    dialer: Option<Arc<dyn kaf_tunnel::Dialer>>,
    description: String,
}

impl fmt::Debug for Route {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Route")
            .field("description", &self.description)
            .field("tunnel", &self.tunnel)
            .finish_non_exhaustive()
    }
}

impl Route {
    /// The proxy to put into [`kaf_client::ConnectSpec::proxy`].
    pub fn proxy(&self) -> Option<ProxySpec> {
        self.proxy.clone()
    }

    /// The connection path, e.g. `Kubernetes port-forward (context dev, namespace kafka)`.
    pub fn description(&self) -> &str {
        &self.description
    }

    /// The last tunnel failure (the Kafka client only sees a SOCKS5 error code).
    pub fn last_error(&self) -> Option<String> {
        self.tunnel.as_ref().and_then(Tunnel::last_error)
    }

    pub fn is_tunneled(&self) -> bool {
        self.proxy.is_some()
    }

    /// Loads what the route needs (the kubeconfig for `k8s://`), reporting
    /// problems like an unknown kube context.
    pub async fn ready(&self) -> Result<(), ViaError> {
        match &self.dialer {
            Some(d) => d.ready().await.map_err(|e| ViaError::Setup(e.message)),
            None => Ok(()),
        }
    }

    /// Opens (and closes) one tunneled connection to `host:port` and says
    /// where it went, e.g. `pod kafka/my-cluster-kafka-0:9092`. `Ok(None)`
    /// when the route can't be checked from here (external SOCKS5 proxy).
    pub async fn probe(&self, host: &str, port: u16) -> Result<Option<String>, String> {
        let Some(d) = &self.dialer else {
            return Ok(None);
        };
        let target = d.route(host, port).await.map_err(|e| e.message)?;
        drop(d.dial(host, port).await.map_err(|e| e.message)?);
        Ok(Some(target))
    }
}

/// Starts what `via` needs and checks that it can work (for `k8s://`: loads
/// the kubeconfig and context), so setup errors surface before the first
/// connection. See [`start_lazy`].
pub async fn start(via: &Via) -> Result<Route, ViaError> {
    let route = start_lazy(via)?;
    route.ready().await?;
    Ok(route)
}

/// Starts what `via` needs without any network or kubeconfig access: for
/// `k8s://` and `ssh://` an in-process SOCKS5 listener on `127.0.0.1:<random>`
/// whose dialer connects on first use. Synchronous so settings (like the
/// Schema Registry client) can be built anywhere; must run inside a tokio
/// runtime.
pub fn start_lazy(via: &Via) -> Result<Route, ViaError> {
    let dialer: Arc<dyn kaf_tunnel::Dialer> = match via {
        Via::Direct => {
            return Ok(Route {
                description: "direct".into(),
                ..Default::default()
            });
        }
        Via::Socks5 {
            address,
            credentials,
        } => {
            return Ok(Route {
                proxy: Some(ProxySpec {
                    address: address.clone(),
                    credentials: credentials.clone(),
                }),
                tunnel: None,
                dialer: None,
                description: format!("SOCKS5 proxy {address}"),
            });
        }
        Via::K8s { context, namespace } => Arc::new(kaf_k8s::PortForwardDialer::lazy(
            context.clone(),
            namespace.clone(),
        )),
        Via::Ssh(target) => Arc::new(SshDialer::new(target.clone())),
    };
    let tunnel = Tunnel::spawn(dialer.clone())?;
    let creds = tunnel.credentials();
    Ok(Route {
        proxy: Some(ProxySpec {
            address: tunnel.address().to_string(),
            credentials: Some((creds.username.clone(), creds.password.clone())),
        }),
        description: tunnel.description().to_string(),
        tunnel: Some(tunnel),
        dialer: Some(dialer),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(s: &str) -> Via {
        s.parse().unwrap()
    }

    fn k8s(c: Option<&str>, n: Option<&str>) -> Via {
        Via::K8s {
            context: c.map(Into::into),
            namespace: n.map(Into::into),
        }
    }

    #[test]
    fn parses_k8s() {
        assert_eq!(
            v("k8s://prod-eu/kafka"),
            k8s(Some("prod-eu"), Some("kafka"))
        );
        assert_eq!(v("k8s://"), k8s(None, None));
        assert_eq!(v("k8s:///kafka"), k8s(None, Some("kafka")));
        assert_eq!(v("k8s://kind-dev/"), k8s(Some("kind-dev"), None));
        assert_eq!(v("k8s://kind-dev"), k8s(Some("kind-dev"), None));
        assert_eq!(
            v("k8s://arn:aws:eks:eu-west-1:123456789012:cluster/prod/kafka"),
            k8s(
                Some("arn:aws:eks:eu-west-1:123456789012:cluster/prod"),
                Some("kafka")
            )
        );
        assert_eq!(v("k8s://prod-eu/kafka").to_string(), "k8s://prod-eu/kafka");
        assert_eq!(v("k8s://").to_string(), "k8s:///");
    }

    #[test]
    fn passwords_never_leak() {
        let pw = "hunter2-secret";
        for bad in [
            format!("socks5://bob:{pw}@proxy"),
            format!("http://bob:{pw}@proxy:1080"),
            format!("ssh://bob:{pw}@proxy"),
            format!("socks5://bob:{pw}"),
            format!("socks5://bob:{pw}@proxy:0"),
            format!("socks5h://bob:{pw}@:1080"),
        ] {
            let e = bad.parse::<Via>().unwrap_err();
            assert!(!format!("{e} {e:?}").contains(pw), "{e}");
        }
        let via = v(&format!("socks5://bob:{pw}@proxy:1080"));
        assert!(!format!("{via:?} {via}").contains(pw));
        assert!(format!("{via:?}").contains("bob"));
        assert_eq!(
            redact_via(&format!("socks5://bob:{pw}@proxy:1080")),
            "socks5://bob:***@proxy:1080"
        );
        assert_eq!(redact_via("k8s://c/ns"), "k8s://c/ns");
    }

    #[test]
    fn route_key_distinguishes_passwords() {
        let a = v("socks5://bob:one@proxy:1080");
        let b = v("socks5://bob:two@proxy:1080");
        assert_eq!(a.to_string(), b.to_string());
        let routes = Routes::default();
        let first = routes.get(&a).unwrap();
        assert!(!Arc::ptr_eq(&first, &routes.get(&b).unwrap()));
        assert!(Arc::ptr_eq(&first, &routes.get(&a).unwrap()));
    }

    #[test]
    fn parses_ssh_and_socks5() {
        let Via::Ssh(t) = v("ssh://ec2-user@bastion.example.com:2222") else {
            panic!()
        };
        assert_eq!(
            (t.user.as_deref(), t.host.as_str(), t.port),
            (Some("ec2-user"), "bastion.example.com", Some(2222))
        );
        assert_eq!(v("ssh://bastion/").to_string(), "ssh://bastion");
        assert_eq!(
            v("socks5://localhost:1080"),
            Via::Socks5 {
                address: "localhost:1080".into(),
                credentials: None
            }
        );
        let s = v("socks5://me:s3cret@proxy:1080");
        assert_eq!(
            s.to_string(),
            "socks5://me:***@proxy:1080",
            "password never shown"
        );
        assert_eq!(v("direct"), Via::Direct);
        assert_eq!(v(""), Via::Direct);
    }

    #[test]
    fn rejects_garbage() {
        for bad in [
            "kubernetes",
            "http://proxy:8080",
            "socks5://proxy",
            "ssh://",
            "ssh://-oProxyCommand=x",
        ] {
            let err = bad.parse::<Via>().unwrap_err().to_string();
            assert!(err.contains("invalid via"), "{bad}: {err}");
        }
    }

    #[tokio::test]
    async fn ssh_route_starts_a_local_listener() {
        let r = start(&v("ssh://bastion")).await.unwrap();
        let p = r.proxy().unwrap();
        assert!(p.address.starts_with("127.0.0.1:"), "{}", p.address);
        assert!(p.credentials.is_some());
        assert_eq!(r.description(), "ssh via bastion");
        let direct = start(&Via::Direct).await.unwrap();
        assert!(!direct.is_tunneled());
    }
}
