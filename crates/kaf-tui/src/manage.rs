//! The TUI's side of [`kaf_core::manage`]: its wording, its connectivity
//! check and the manager wired to the TUI's update channel.

use std::sync::{Arc, Mutex};

use futures::future::BoxFuture;
use kaf_core::config::{Cluster, Config, ConfigPath};
pub use kaf_core::manage::*;
use kaf_core::onboarding;
use tokio::runtime::Handle;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::task::JoinHandle;

use crate::source::{Envelope, Update};

/// The TUI's keys, as the hints name them.
pub const WORDS: Words = Words {
    app: "kaf ui",
    refresh: "press r",
    login: "P, then L",
    edit_provider: "P, then e",
    providers: "P",
    remove_cluster: "d removes it",
};

/// The built-in providers, the user's files and keychain, and [`Connect`].
pub fn env(at: ConfigPath) -> Env {
    Env::system(at, Arc::new(Connect), WORDS)
}

/// Connects like a session does, through the cluster's `via`.
pub struct Connect;

impl Check for Connect {
    fn check(
        &self,
        config: Arc<Config>,
        cluster: Cluster,
    ) -> BoxFuture<'static, Result<String, String>> {
        Box::pin(async move {
            // The tunnel has to outlive the client, until the check is done.
            let route = Arc::new(Mutex::new(None));
            let keep = route.clone();
            let checked = onboarding::check(
                &config,
                &cluster,
                onboarding::CHECK_TIMEOUT,
                |p| async move {
                    let (client, r) = crate::source::open_client(&p)
                        .await
                        .map_err(|f| f.message)?;
                    if let Ok(mut slot) = keep.lock() {
                        *slot = r;
                    }
                    Ok::<_, String>(client)
                },
            )
            .await;
            drop(route);
            check_summary(checked)
        })
    }
}

/// The manager, its events delivered as [`Update::Manage`]. Dropping it
/// stops its work.
pub struct Manager {
    inner: kaf_core::manage::Manager,
    forward: JoinHandle<()>,
}

impl Manager {
    pub fn spawn(
        rt: &Handle,
        env: Env,
        config: Arc<Config>,
        out: UnboundedSender<Envelope>,
    ) -> Self {
        let (tx, mut rx) = unbounded_channel();
        let forward = rt.spawn(async move {
            while let Some(e) = rx.recv().await {
                let update = Update::Manage(e);
                if out.send(Envelope { epoch: 0, update }).is_err() {
                    return;
                }
            }
        });
        Self {
            inner: kaf_core::manage::Manager::spawn(rt, env, config, tx),
            forward,
        }
    }

    pub fn send(&self, job: Job) {
        self.inner.send(job);
    }
}

impl Drop for Manager {
    fn drop(&mut self) {
        self.forward.abort();
    }
}
