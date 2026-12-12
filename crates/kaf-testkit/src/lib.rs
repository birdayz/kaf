//! Test support for the integration suites that use the shared brokers.
//!
//! - [`unique`] makes resource names that carry their creation time
//!   (`prefix-<nanos since epoch>`), which is what [`sweep`] uses to find leftovers.
//! - [`Cleanup`] is a drop guard: topics, groups and Schema Registry subjects
//!   registered with it are deleted when it goes out of scope, also when the test
//!   panics (unwinding runs `Drop`). Declare it *first* in the test so it drops last.
//! - [`sweep`] removes resources of earlier runs that were killed or leaked.
//!
//! Everything is best effort and only prints to stderr: a failed cleanup must never
//! hide the result of the test.

pub mod registry;
mod sweep;

use std::sync::Mutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use krafka::admin::{DeleteConsumerGroupsOptions, DeleteTopicsOptions};

pub use sweep::{Candidate, Report, SweepOptions, TEST_PREFIXES, sweep};

/// The compatibility matrix pins these two rows to Redpanda 23.x. They
/// have no registry contexts or JSON Schema and differ from Kafka on
/// aborted records and OffsetDelete for groups created by admin commits.
/// Never infer that behavior from the presence of a second test broker.
pub fn redpanda_23() -> bool {
    matches!(
        std::env::var("KAF_TEST_BROKER_ROW").as_deref(),
        Ok("redpanda-23.1" | "redpanda-23.3")
    )
}

/// Nanoseconds since the epoch.
pub fn now_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default()
}

/// `prefix-<nanos>`: unique per call and sweepable by age.
pub fn unique(prefix: &str) -> String {
    format!("{prefix}-{}", now_nanos())
}

/// Deletes the registered resources on drop.
#[derive(Default)]
pub struct Cleanup {
    brokers: Option<String>,
    registry: Option<String>,
    topics: Mutex<Vec<String>>,
    groups: Mutex<Vec<String>>,
    subjects: Mutex<Vec<String>>,
}

impl Cleanup {
    /// For resources on `brokers` (`host:port[,host:port]`).
    pub fn new(brokers: &str) -> Self {
        let mut c = Self::default();
        c.brokers = Some(brokers.to_string());
        c
    }

    /// For suites that only use a Schema Registry.
    pub fn registry_only(url: &str) -> Self {
        let mut c = Self::default();
        c.registry = Some(url.trim_end_matches('/').to_string());
        c
    }

    /// Also deletes subjects (permanently) from the registry at `url`.
    pub fn with_registry(mut self, url: &str) -> Self {
        self.registry = Some(url.trim_end_matches('/').to_string());
        self
    }

    /// Registers a topic; returns its name for chaining.
    pub fn topic(&self, name: impl Into<String>) -> String {
        let name = name.into();
        push(&self.topics, name.clone());
        name
    }

    /// Registers a consumer group; returns its name.
    pub fn group(&self, name: impl Into<String>) -> String {
        let name = name.into();
        push(&self.groups, name.clone());
        name
    }

    /// Registers a Schema Registry subject; returns its name.
    pub fn subject(&self, name: impl Into<String>) -> String {
        let name = name.into();
        push(&self.subjects, name.clone());
        name
    }

    fn take(list: &Mutex<Vec<String>>) -> Vec<String> {
        match list.lock() {
            Ok(mut l) => std::mem::take(&mut *l),
            Err(p) => std::mem::take(&mut *p.into_inner()),
        }
    }
}

fn push(list: &Mutex<Vec<String>>, name: String) {
    match list.lock() {
        Ok(mut l) => l.push(name),
        Err(p) => p.into_inner().push(name),
    }
}

impl Drop for Cleanup {
    fn drop(&mut self) {
        let topics = Self::take(&self.topics);
        let groups = Self::take(&self.groups);
        let mut subjects = Self::take(&self.subjects);
        if self.registry.is_some() {
            // Default naming strategy: subjects of the topics themselves.
            for t in &topics {
                subjects.push(format!("{t}-value"));
                subjects.push(format!("{t}-key"));
            }
        }
        if topics.is_empty() && groups.is_empty() && subjects.is_empty() {
            // (Nothing registered.)
            return;
        }
        let brokers = self.brokers.clone();
        let registry = self.registry.clone();
        // A fresh thread with its own runtime: Drop may run inside a tokio
        // runtime (where block_on would panic) or outside of any.
        let work = std::thread::spawn(move || {
            let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                eprintln!("kaf-testkit: cannot start a runtime for cleanup");
                return;
            };
            rt.block_on(async {
                let deadline = Duration::from_secs(45);
                if let Some(b) = &brokers
                    && tokio::time::timeout(deadline, delete_kafka(b, &groups, &topics))
                        .await
                        .is_err()
                {
                    eprintln!("kaf-testkit: cleanup timed out; leftovers: {topics:?} {groups:?}");
                }
                if let Some(url) = &registry {
                    let _ = tokio::time::timeout(deadline, delete_subjects(url, &subjects)).await;
                }
            });
        });
        let _ = work.join();
    }
}

async fn delete_kafka(brokers: &str, groups: &[String], topics: &[String]) {
    let kafka = match krafka::Kafka::builder(brokers).connect().await {
        Ok(k) => k,
        Err(e) => {
            eprintln!("kaf-testkit: cleanup cannot connect to {brokers}: {e}");
            return;
        }
    };
    let admin = kafka.admin();
    // Groups first. A group with live members is refused (a killed consumer
    // stays a member until its session times out), so retry for a while.
    let mut pending: Vec<String> = groups.to_vec();
    for attempt in 0..25 {
        if pending.is_empty() {
            break;
        }
        if attempt > 0 {
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        match admin
            .delete_consumer_groups(pending.clone(), DeleteConsumerGroupsOptions::default())
            .await
        {
            Ok(res) => {
                pending.retain(|g| match res.get(g) {
                    Some(Err(e)) => !is_gone(&e.to_string()),
                    _ => false,
                });
            }
            Err(e) => {
                eprintln!("kaf-testkit: deleting groups failed: {e}");
                break;
            }
        }
    }
    if !topics.is_empty() {
        match admin
            .delete_topics(topics.to_vec(), DeleteTopicsOptions::default())
            .await
        {
            Ok(res) => {
                for (t, r) in res {
                    if let Err(e) = r
                        && !is_gone(&e.to_string())
                    {
                        eprintln!("kaf-testkit: cannot delete topic {t}: {e}");
                    }
                }
            }
            Err(e) => eprintln!("kaf-testkit: deleting topics failed: {e}"),
        }
    }
}

/// Errors that mean the resource does not exist (anymore).
fn is_gone(message: &str) -> bool {
    let m = message.to_ascii_lowercase();
    m.contains("unknown") || m.contains("not found") || m.contains("not_found")
}

async fn delete_subjects(registry: &str, subjects: &[String]) {
    let http = reqwest::Client::new();
    for s in subjects {
        // Soft delete first; permanent delete requires it.
        let url = format!("{registry}/subjects/{}", s.replace(':', "%3A"));
        for query in ["", "?permanent=true"] {
            let _ = http.delete(format!("{url}{query}")).send().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unique_names_carry_a_timestamp() {
        let a = unique("x");
        let b = unique("x");
        assert_ne!(a, b);
        assert!(a.starts_with("x-"));
        assert!(sweep::created_at(&a).is_some());
    }

    #[test]
    fn cleanup_without_resources_does_nothing() {
        // No broker contact: dropping an unused guard must be free.
        drop(Cleanup::new("localhost:1"));
    }

    #[test]
    fn registered_names_are_returned() {
        let c = Cleanup::default();
        assert_eq!(c.topic("t"), "t");
        assert_eq!(c.group("g"), "g");
        assert_eq!(c.subject("s"), "s");
        // Nothing to delete without brokers/registry configured: must not hang.
    }
}
