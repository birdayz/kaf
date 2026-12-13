//! Hold one registry response in a multi-thread Tokio test without timing sleeps.
use std::sync::{Arc, Mutex, mpsc};
use std::time::Duration;

use tokio::sync::Notify;

const WAIT: Duration = Duration::from_secs(10);

/// In a `start_paused` test, don't let an idle Tokio runtime skip over a
/// deadline while the kernel is still delivering loopback traffic. Advance
/// time explicitly after observing the event under test. The blocking task
/// times out independently so a missed notification cannot hang the suite.
pub async fn with_manual_time(test: impl Future<Output = ()>) {
    let (done, wait) = mpsc::channel();
    let guard = tokio::task::spawn_blocking(move || wait.recv_timeout(WAIT));
    tokio::time::timeout(WAIT, test)
        .await
        .expect("manual-clock test exceeded its virtual time budget");
    done.send(()).expect("loopback traffic stalled");
    guard.await.unwrap().unwrap();
}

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
