//! Hold one registry response in a multi-thread Tokio test without timing sleeps.
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(10);

pub struct ResponseGate {
    started: Arc<Notify>,
    release: mpsc::Sender<()>,
}

impl ResponseGate {
    pub async fn started(&self) {
        tokio::time::timeout(WAIT, self.started.notified())
            .await
            .expect("registry request did not reach the response gate");
    }

    pub fn release(self) {
        self.release
            .send(())
            .expect("registry response stopped waiting");
    }
}

/// The fake calls the closure for matching requests. Only the first call
/// waits for release and returns true; concurrent requests pass through.
pub fn response_gate() -> (ResponseGate, impl Fn() -> bool) {
    let started = Arc::new(Notify::new());
    let signal = started.clone();
    let (release, held) = mpsc::channel();
    let gate = Mutex::new(Some(held));
    (ResponseGate { started, release }, move || {
        let Some(held) = gate.lock().unwrap().take() else {
            return false;
        };
        signal.notify_one();
        tokio::task::block_in_place(|| {
            held.recv_timeout(WAIT)
                .expect("registry response not released")
        });
        true
    })
}
