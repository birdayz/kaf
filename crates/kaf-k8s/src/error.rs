use std::fmt;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The kubeconfig could not be loaded or the context does not exist.
    #[error("{0}")]
    Kubeconfig(String),
    /// A Kubernetes API call failed.
    #[error("cannot {action}: {}", ApiMessage(source))]
    Api {
        action: String,
        #[source]
        source: kube::Error,
    },
    #[error("{0}")]
    NotFound(String),
    #[error("{0}")]
    Invalid(String),
}

impl Error {
    pub(crate) fn api(action: impl Into<String>, source: kube::Error) -> Self {
        Self::Api {
            action: action.into(),
            source,
        }
    }

    /// HTTP status of a failed API call, if the server answered.
    pub fn status_code(&self) -> Option<u16> {
        match self {
            Self::Api { source, .. } => status_code(source),
            _ => None,
        }
    }

    pub fn is_forbidden(&self) -> bool {
        self.status_code() == Some(403)
    }

    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::NotFound(_)) || self.status_code() == Some(404)
    }
}

pub(crate) fn status_code(e: &kube::Error) -> Option<u16> {
    match e {
        kube::Error::Api(s) => Some(s.code),
        _ => None,
    }
}

/// A one-line explanation of a kube error with a hint.
pub(crate) struct ApiMessage<'a>(pub &'a kube::Error);

impl fmt::Display for ApiMessage<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {
            kube::Error::Api(s) if s.code == 403 => write!(
                f,
                "forbidden: {} (ask your cluster admin for this RBAC permission)",
                s.message
            ),
            kube::Error::Api(s) if s.code == 401 => write!(
                f,
                "unauthorized: {} (your kube credentials may have expired; try any kubectl command to refresh them)",
                s.message
            ),
            kube::Error::Api(s) if !s.message.is_empty() => write!(f, "{}", s.message),
            kube::Error::Api(s) => write!(f, "HTTP {} {}", s.code, s.reason),
            kube::Error::HyperError(_) | kube::Error::Service(_) => write!(
                f,
                "cannot reach the Kubernetes API server: {} (check the kube context and your network/VPN)",
                self.0
            ),
            other => write!(f, "{other}"),
        }
    }
}
