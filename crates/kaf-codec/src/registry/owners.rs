//! An owner can disappear without its numeric writer changing. Track only
//! live decoder lists and owner requests, not every subject ever returned.

use super::*;

type PendingOwners = Mutex<HashMap<Arc<str>, PendingNumbers>>;

#[derive(Default)]
pub(super) struct OwnerLists {
    pub(super) revision: Arc<AtomicU64>,
    reads: Mutex<Reads>,
}

#[derive(Default)]
struct Reads {
    revision: u64,
    cached: Vec<Weak<Vec<SubjectVersionRef>>>,
    pending: Vec<Weak<PendingOwners>>,
}

impl OwnerLists {
    fn current(&self) -> std::sync::MutexGuard<'_, Reads> {
        let mut reads = lock(&self.reads);
        let revision = self.revision.load(Ordering::Acquire);
        if reads.revision != revision {
            *reads = Reads {
                revision,
                ..Default::default()
            };
        }
        reads
    }

    pub(super) fn begin(&self) -> (u64, Arc<PendingOwners>) {
        let mut reads = self.current();
        let pending = Arc::default();
        if reads.pending.len() == reads.pending.capacity() {
            reads.pending.retain(|watch| watch.strong_count() != 0);
        }
        reads.pending.push(Arc::downgrade(&pending));
        (reads.revision, pending)
    }

    // Hand off from in-flight to cached under one lock. Until the reply
    // arrives we don't even know which subjects its owners can belong to.
    pub(super) fn publish(
        &self,
        (revision, pending): (u64, Arc<PendingOwners>),
        refs: &Arc<Vec<SubjectVersionRef>>,
    ) -> bool {
        let mut reads = self.current();
        let omitted = lock(&pending);
        if revision != reads.revision
            || refs.iter().any(|r| {
                omitted
                    .get(r.subject.as_str())
                    .is_some_and(|numbers| !numbers.allows(r.version))
            })
        {
            return false;
        }
        if reads.cached.len() == reads.cached.capacity() {
            reads.cached.retain(|watch| watch.strong_count() != 0);
        }
        reads.cached.push(Arc::downgrade(refs));
        true
    }
}

impl VersionRequest {
    pub(super) fn removed_owners(&self, number: i32) -> bool {
        self.narrow_owners(|numbers| numbers.remove(number))
    }

    pub(super) fn list_owners(
        &self,
        versions: &VersionStore,
        active: &[i32],
        listed: &mut Option<Arc<HashSet<i32>>>,
    ) {
        // A newer GET can publish a version without rotating owner lists.
        // Keep its number for owners, not for older pending writer reads.
        let refreshed = versions.publication > self.publication;
        let mut owners = None;
        let allowed = if refreshed { &mut owners } else { listed };
        self.narrow_owners(|numbers| {
            numbers.retain(allowed.get_or_insert_with(|| {
                let mut set: HashSet<_> = active.iter().copied().collect();
                if refreshed {
                    set.extend(versions.entries.iter().filter_map(|(&n, slot)| {
                        (slot.publication > self.publication).then_some(n)
                    }));
                }
                Arc::new(set)
            }));
        });
    }

    fn narrow_owners(&self, mut narrow: impl FnMut(&mut PendingNumbers)) -> bool {
        let reads = self.owners.current();
        // A mutation may have retired every list that this request could
        // contradict. Do not narrow the refills in a newer generation.
        if reads.revision != self.owner_revision {
            return false;
        }
        let mut allowed = None;
        for list in reads.cached.iter().filter_map(Weak::upgrade) {
            for owner in list
                .iter()
                .filter(|r| r.subject == self.owner_name.as_ref())
            {
                let numbers = allowed.get_or_insert_with(|| {
                    let mut numbers = PendingNumbers::default();
                    narrow(&mut numbers);
                    numbers
                });
                if !numbers.allows(owner.version) {
                    self.owners.revision.fetch_add(1, Ordering::Release);
                    return true;
                }
            }
        }
        for watch in reads.pending.iter().filter_map(Weak::upgrade) {
            narrow(lock(&watch).entry(self.owner_name.clone()).or_default());
        }
        false
    }
}
