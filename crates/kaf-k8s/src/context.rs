use kube::config::{KubeConfigOptions, Kubeconfig, KubeconfigError};

use crate::{Error, Result};

/// The contexts of the user's kubeconfig.
#[derive(Clone, Debug, Default)]
pub struct KubeContexts {
    pub names: Vec<String>,
    pub current: Option<String>,
}

/// Lists the kube contexts of `$KUBECONFIG` / `~/.kube/config`.
pub fn contexts() -> Result<KubeContexts> {
    let kc = existing(Kubeconfig::read())?.ok_or_else(|| {
        Error::Kubeconfig("no kubeconfig found (looked at $KUBECONFIG and ~/.kube/config)".into())
    })?;
    Ok(KubeContexts {
        names: kc.contexts.iter().map(|c| c.name.clone()).collect(),
        current: kc.current_context,
    })
}

/// `None` when there is no kubeconfig at all (the in-cluster fallback is then
/// legitimate); a kubeconfig that exists but cannot be read or parsed is an
/// error naming the cause, never silently replaced by another identity.
fn existing(read: std::result::Result<Kubeconfig, KubeconfigError>) -> Result<Option<Kubeconfig>> {
    match read {
        Ok(kc) => Ok(Some(kc)),
        Err(KubeconfigError::FindPath) => Ok(None),
        Err(KubeconfigError::ReadConfig(e, _)) if e.kind() == std::io::ErrorKind::NotFound => {
            Ok(None)
        }
        Err(e) => Err(Error::Kubeconfig(format!(
            "cannot use the kubeconfig ($KUBECONFIG or ~/.kube/config): {e}"
        ))),
    }
}

/// A connection to the Kubernetes API of one kube context.
#[derive(Clone)]
pub struct KubeContext {
    client: kube::Client,
    /// The context name, if loaded from a kubeconfig (not in-cluster).
    context: Option<String>,
    /// The context's default namespace (`default` if unset).
    namespace: String,
}

impl std::fmt::Debug for KubeContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KubeContext")
            .field("context", &self.context)
            .field("namespace", &self.namespace)
            .finish_non_exhaustive()
    }
}

impl KubeContext {
    /// Loads `context` (or the current context) from `$KUBECONFIG` or
    /// `~/.kube/config`; without a kubeconfig, falls back to the in-cluster
    /// service account. `namespace` overrides the context's default namespace.
    pub async fn connect(context: Option<&str>, namespace: Option<&str>) -> Result<Self> {
        // With both ring and aws-lc-rs in the build (the AWS SDK brings the
        // latter), rustls can't pick a process default and kube's client
        // would panic. kaf uses ring; an already installed default is fine.
        #[allow(
            deprecated,
            reason = "ring's provider lacks post-quantum key exchange; same choice as kaf-doctor"
        )]
        let _ = rustls::crypto::ring::default_provider().install_default();
        let kubeconfig = existing(Kubeconfig::read())?;
        let (config, name) = match (context, &kubeconfig) {
            (Some(ctx), _) => {
                if let Some(kc) = &kubeconfig
                    && !kc.contexts.iter().any(|c| c.name == ctx)
                {
                    let names: Vec<&str> = kc.contexts.iter().map(|c| c.name.as_str()).collect();
                    return Err(Error::Kubeconfig(format!(
                        "kube context {ctx:?} not found; available: {}",
                        if names.is_empty() {
                            "none".to_string()
                        } else {
                            names.join(", ")
                        }
                    )));
                }
                let opts = KubeConfigOptions {
                    context: Some(ctx.to_string()),
                    ..Default::default()
                };
                let config = kube::Config::from_kubeconfig(&opts).await.map_err(|e| {
                    Error::Kubeconfig(format!("cannot load kube context {ctx:?}: {e}"))
                })?;
                (config, Some(ctx.to_string()))
            }
            (None, Some(kc)) => {
                let config = kube::Config::from_kubeconfig(&KubeConfigOptions::default())
                    .await
                    .map_err(|e| {
                        Error::Kubeconfig(format!("cannot load the current kube context: {e}"))
                    })?;
                (config, kc.current_context.clone())
            }
            (None, None) => {
                let config = kube::Config::incluster().map_err(|_| {
                    Error::Kubeconfig(
                        "no kubeconfig found (looked at $KUBECONFIG and ~/.kube/config) and not running in a pod".into(),
                    )
                })?;
                (config, None)
            }
        };
        let namespace = namespace
            .map(str::to_string)
            .unwrap_or_else(|| config.default_namespace.clone());
        let client =
            kube::Client::try_from(config).map_err(|e| client_error(e, name.as_deref()))?;
        Ok(Self {
            client,
            context: name,
            namespace,
        })
    }

    pub fn client(&self) -> &kube::Client {
        &self.client
    }

    /// The kube context name, or `None` for the in-cluster configuration.
    pub fn context(&self) -> Option<&str> {
        self.context.as_deref()
    }

    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    /// The API server's version (e.g. `v1.33.1+k3s1`): proves that the
    /// server is reachable and accepts the context's credentials.
    pub async fn server_version(&self) -> Result<String> {
        self.client
            .apiserver_version()
            .await
            .map(|info| info.git_version)
            .map_err(|e| Error::api("read the Kubernetes API server version", e))
    }

    /// Human description: `context kind-dev, namespace kafka`.
    pub fn describe(&self) -> String {
        format!(
            "context {}, namespace {}",
            self.context.as_deref().unwrap_or("in-cluster"),
            self.namespace
        )
    }
}

/// Readable errors for client creation. kube's exec-plugin errors embed the
/// raw `std::process::Output` debug representation; the plugin's own stderr
/// has already been shown to the user, so summarize instead.
fn client_error(e: kube::Error, context: Option<&str>) -> Error {
    use kube::client::AuthError;
    let ctx = context.map_or_else(
        || "the current context".to_string(),
        |c| format!("context {c:?}"),
    );
    match &e {
        kube::Error::Auth(AuthError::AuthExecRun { cmd, out }) => Error::Kubeconfig(format!(
            "authentication for kube {ctx} failed: {cmd} exited with {} (see its output above). \
             Log in with your cluster provider's CLI (e.g. `gcloud auth login`, `aws sso login`, `az login`) and retry.",
            out.status
        )),
        kube::Error::Auth(AuthError::AuthExecStart(io)) => Error::Kubeconfig(format!(
            "authentication for kube {ctx} needs an exec plugin that could not be started: {io}. \
             Is the plugin (e.g. gke-gcloud-auth-plugin, aws, kubelogin) installed and on PATH?"
        )),
        _ => Error::Kubeconfig(format!("cannot create Kubernetes client for {ctx}: {e}")),
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Error as IoError, ErrorKind};
    use std::path::PathBuf;

    use super::*;

    #[test]
    fn a_missing_kubeconfig_allows_the_in_cluster_fallback() {
        assert!(existing(Err(KubeconfigError::FindPath)).unwrap().is_none());
        let gone = KubeconfigError::ReadConfig(
            IoError::from(ErrorKind::NotFound),
            PathBuf::from("/nope/config"),
        );
        assert!(existing(Err(gone)).unwrap().is_none());
        assert!(existing(Ok(Kubeconfig::default())).unwrap().is_some());
    }

    #[test]
    fn an_unreadable_or_broken_kubeconfig_is_reported_not_replaced() {
        let denied = KubeconfigError::ReadConfig(
            IoError::from(ErrorKind::PermissionDenied),
            PathBuf::from("/home/me/.kube/config"),
        );
        let err = existing(Err(denied)).unwrap_err().to_string();
        assert!(err.contains("/home/me/.kube/config"), "{err}");
        assert!(err.contains("cannot use the kubeconfig"), "{err}");
        let err = existing(Err(KubeconfigError::KindMismatch))
            .unwrap_err()
            .to_string();
        assert!(err.contains("mismatching kind"), "{err}");
    }
}
