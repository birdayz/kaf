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

#[derive(Clone, PartialEq, Eq)]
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

/// Masks the password of a `socks5://user:pass@host:port` value so it can be
/// shown or logged (other values are returned unchanged).
pub fn redact_via(s: &str) -> String {
    let t = s.trim();
    let Some((scheme, rest)) = t.split_once("://") else {
        return s.to_string();
    };
    if !matches!(scheme.to_ascii_lowercase().as_str(), "socks5" | "socks5h") {
        return s.to_string();
    }
    match rest.rsplit_once('@') {
        Some((cred, addr)) => {
            let user = cred.split_once(':').map_or(cred, |(u, _)| u);
            format!("{scheme}://{user}:***@{addr}")
        }
        None => s.to_string(),
    }
}

// Hand-written: the derived Debug would print the proxy password.
impl fmt::Debug for Via {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Direct => f.write_str("Direct"),
            Self::K8s { context, namespace } => f
                .debug_struct("K8s")
                .field("context", context)
                .field("namespace", namespace)
                .finish(),
            Self::Ssh(t) => f.debug_tuple("Ssh").field(t).finish(),
            Self::Socks5 {
                address,
                credentials,
            } => f
                .debug_struct("Socks5")
                .field("address", address)
                .field(
                    "credentials",
                    &credentials.as_ref().map(|(u, _)| (u, "***")),
                )
                .finish(),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ViaError {
    #[error("invalid via {value:?}: {reason}")]
    Invalid { value: String, reason: String },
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
        let invalid = |reason: String| ViaError::Invalid {
            // Never echo proxy passwords.
            value: redact_via(s),
            reason,
        };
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
            other => Err(invalid(format!("unknown scheme {other:?}; {EXPECTED}"))),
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
    /// Key to share a started route between profiles. Unlike `Display` it
    /// keeps the proxy password, so two proxies that differ only in the
    /// password never share a route. Never print it.
    pub fn route_key(&self) -> String {
        match self {
            Self::Socks5 {
                address,
                credentials: Some((u, p)),
            } => format!("socks5://{u}:{p}@{address}"),
            other => other.to_string(),
        }
    }

    /// The kube context used for `k8s-secret:` references of a cluster
    /// with this `via` (`None` = current context).
    pub fn kube_context(&self) -> Option<&str> {
        match self {
            Self::K8s { context, .. } => context.as_deref(),
            _ => None,
        }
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
        assert_ne!(a.route_key(), b.route_key());
        assert_eq!(a.route_key(), v("socks5://bob:one@proxy:1080").route_key());
        assert_eq!(v("k8s://c/ns").route_key(), "k8s://c/ns");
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
