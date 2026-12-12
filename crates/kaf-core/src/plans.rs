//! Offset reset previews awaiting confirmation in interactive clients.

use std::collections::BTreeMap;
use std::sync::Mutex;

const MAX_PLANS: usize = 8;

/// Per-session store of unapplied plans. Each preview has a unique,
/// increasing id; clients must submit the id of the preview the user saw.
#[derive(Debug)]
pub struct PlanStore<T>(Mutex<BTreeMap<u64, T>>);

impl<T> Default for PlanStore<T> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

impl<T> PlanStore<T> {
    /// Forget abandoned previews by id, not completion order: a late answer
    /// must never displace a newer preview when the store is full.
    pub fn insert(&self, id: u64, plan: T) {
        let mut plans = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        plans.insert(id, plan);
        if plans.len() > MAX_PLANS {
            plans.pop_first();
        }
    }

    /// Consume exactly once. If expired, the user must preview again.
    pub fn take(&self, id: u64) -> Option<T> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_preview_up_to_the_cap_is_available_once() {
        let plans = PlanStore::default();
        for id in 1..=MAX_PLANS as u64 {
            plans.insert(id, format!("group-{id}"));
        }
        for id in 1..=MAX_PLANS as u64 {
            assert_eq!(plans.take(id).unwrap(), format!("group-{id}"));
            assert_eq!(plans.take(id), None);
        }
    }

    #[test]
    fn only_the_newest_previews_survive() {
        let plans = PlanStore::default();
        for id in 1..=20 {
            plans.insert(id, id * 10);
            assert!(plans.0.lock().unwrap().len() <= MAX_PLANS);
        }
        for id in 1..=20 {
            assert_eq!(
                plans.take(id),
                (id > 20 - MAX_PLANS as u64).then_some(id * 10)
            );
        }
    }

    #[test]
    fn a_late_answer_cannot_evict_a_newer_plan() {
        let plans = PlanStore::default();
        for id in 10..10 + MAX_PLANS as u64 {
            plans.insert(id, id);
        }
        plans.insert(3, 3);
        assert_eq!(plans.take(3), None);
        for id in 10..10 + MAX_PLANS as u64 {
            assert_eq!(plans.take(id), Some(id));
        }
    }
}
