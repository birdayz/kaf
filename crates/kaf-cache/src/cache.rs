//! The cache root: layout, size budget, LRU segment eviction, usage reports
//! (RFC 0010 "Storage layout", "Size budget and eviction").
//!
//! ```text
//! <root>/<cluster-id>/<topic-id>/meta.json
//! <root>/<cluster-id>/<topic-id>/<partition>/{extents.idx,lock,access.json,<base>.seg,...}
//! <root>/<cluster-id>/<topic-id>/<partition>/committed/...   (read_committed store)
//! ```

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use serde::{Deserialize, Serialize};

use crate::error::{Error, IoContext, Result};
use crate::partition::{
    PartitionCache, Seg, evict_segment, list_segments, now_secs, read_extents, segment_bytes,
};
use crate::write::write_atomic;

/// Default global budget: 2 GiB (RFC 0010).
pub const DEFAULT_BUDGET: u64 = 2 << 30;

/// Which view of the log a store holds.
///
/// The stored records are exactly what the consumer returned at that
/// isolation level; a `read_committed` fetch omits aborted records, so the
/// two views are kept in separate stores instead of one mixed log. (RFC 0010
/// deviation: the Kafka client library does not expose aborted-transaction
/// ranges or control batches, so `read_committed` cannot be derived locally.)
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
pub enum Isolation {
    #[default]
    ReadUncommitted,
    ReadCommitted,
}

/// What `meta.json` of a topic directory holds.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicMeta {
    pub name: String,
    pub partitions: i32,
    /// Unix seconds.
    #[serde(default)]
    pub created: i64,
    /// Unix seconds.
    #[serde(default)]
    pub last_access: i64,
}

/// Cache use of one topic, from [`RecordCache::usage`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct TopicUsage {
    pub cluster_id: String,
    pub topic_id: String,
    pub topic: Option<String>,
    /// Partition directories holding data.
    pub partitions: usize,
    pub bytes: u64,
    pub segments: usize,
    /// Offsets covered by extents (records plus known gaps).
    pub offsets: i64,
    /// Unix seconds of the last access.
    pub last_access: i64,
}

/// Result of an eviction pass.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EvictionReport {
    pub segments: usize,
    pub bytes: u64,
}

/// State shared by every handle of one cache root in this process.
#[derive(Debug)]
pub(crate) struct Shared {
    root: PathBuf,
    budget: AtomicU64,
    written: AtomicU64,
    segment_limit: AtomicU64,
    evicting: AtomicBool,
    segs: Mutex<Vec<Weak<Seg>>>,
}

impl Shared {
    pub(crate) fn segment_limit(&self) -> u64 {
        self.segment_limit.load(Ordering::Relaxed)
    }

    pub(crate) fn register(&self, s: &Arc<Seg>) {
        if let Ok(mut v) = self.segs.lock() {
            if v.len() > 4096 {
                v.retain(|w| w.strong_count() > 0);
            }
            v.push(Arc::downgrade(s));
        }
    }

    /// Records that `bytes` were written; evicts when the budget is exceeded
    /// (checked every so often, not on every append).
    pub(crate) fn note_written(&self, bytes: u64, _dir: &Path) {
        if bytes == 0 {
            return;
        }
        let budget = self.budget.load(Ordering::Relaxed);
        let check_every = (budget / 16).clamp(1 << 20, 64 << 20);
        let total = self.written.fetch_add(bytes, Ordering::Relaxed) + bytes;
        if total >= check_every {
            self.written.store(0, Ordering::Relaxed);
            let _ = self.enforce();
        }
    }

    /// Merges the access times of `segs` into the store's `access.json`.
    pub(crate) fn flush_access(&self, dir: &Path, segs: &[Arc<Seg>]) {
        let touched: Vec<(i64, i64)> = segs
            .iter()
            .map(|s| (s.base, s.last_access.load(Ordering::Relaxed)))
            .filter(|&(_, t)| t > 0)
            .collect();
        if touched.is_empty() || !dir.is_dir() {
            return;
        }
        let mut table = read_access(dir);
        let mut changed = false;
        for (base, t) in touched {
            let e = table.entry(base.to_string()).or_insert(0);
            if *e < t {
                *e = t;
                changed = true;
            }
        }
        if changed && let Ok(json) = serde_json::to_vec(&table) {
            let _ = write_atomic(&dir.join("access.json"), &json);
        }
    }

    fn live_segs(&self) -> Vec<Arc<Seg>> {
        self.segs
            .lock()
            .map(|v| v.iter().filter_map(Weak::upgrade).collect())
            .unwrap_or_default()
    }

    /// Evicts least recently used segments until the cache is at 90% of its
    /// budget. Whole segments only; stores locked by a writer are skipped.
    pub(crate) fn enforce(&self) -> Result<EvictionReport> {
        let mut report = EvictionReport::default();
        let budget = self.budget.load(Ordering::Relaxed);
        if budget == u64::MAX || self.evicting.swap(true, Ordering::Acquire) {
            return Ok(report);
        }
        let result = (|| {
            let stores = list_stores(&self.root);
            let live = self.live_segs();
            let mut total = 0u64;
            let mut cands: Vec<(i64, PathBuf, i64, u64)> = Vec::new();
            for dir in &stores {
                let access = read_access(dir);
                for base in list_segments(dir) {
                    let bytes = segment_bytes(dir, base);
                    total += bytes;
                    let mut t = access.get(&base.to_string()).copied().unwrap_or(0);
                    t = t.max(
                        fs::metadata(dir.join(crate::segment::file_name(base, "seg")))
                            .and_then(|m| m.modified())
                            .ok()
                            .and_then(|m| m.duration_since(std::time::UNIX_EPOCH).ok())
                            .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(0)),
                    );
                    cands.push((t, dir.clone(), base, bytes));
                }
            }
            for s in &live {
                for c in cands.iter_mut() {
                    if c.2 == s.base && c.1 == s.dir_path() {
                        c.0 = c.0.max(s.last_access.load(Ordering::Relaxed));
                    }
                }
            }
            if total <= budget {
                return Ok(());
            }
            let target = budget / 10 * 9;
            cands.sort_by_key(|c| c.0);
            for (_, dir, base, _) in cands {
                if total <= target {
                    break;
                }
                if let Some(freed) = evict_segment(&dir, base)? {
                    total = total.saturating_sub(freed);
                    report.segments += 1;
                    report.bytes += freed;
                }
            }
            Ok::<(), Error>(())
        })();
        self.evicting.store(false, Ordering::Release);
        result?;
        Ok(report)
    }
}

fn read_access(dir: &Path) -> HashMap<String, i64> {
    fs::read(dir.join("access.json"))
        .ok()
        .and_then(|b| serde_json::from_slice(&b).ok())
        .unwrap_or_default()
}

/// Every store directory (one with segments or extents) under `root`.
fn list_stores(root: &Path) -> Vec<PathBuf> {
    let mut out = Vec::new();
    for cluster in subdirs(root) {
        for topic in subdirs(&cluster) {
            for part in subdirs(&topic) {
                if part.join("extents.idx").exists() || !list_segments(&part).is_empty() {
                    out.push(part.clone());
                }
                let committed = part.join("committed");
                if committed.is_dir() {
                    out.push(committed);
                }
            }
        }
    }
    out
}

fn subdirs(dir: &Path) -> Vec<PathBuf> {
    fs::read_dir(dir)
        .map(|rd| {
            rd.map_while(std::result::Result::ok)
                .filter(|e| e.file_type().is_ok_and(|t| t.is_dir()))
                .map(|e| e.path())
                .collect()
        })
        .unwrap_or_default()
}

/// Maps arbitrary IDs and names to a safe single path component.
fn component(s: &str) -> String {
    let mut out: String = s
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | '@' | '=') {
                c
            } else {
                '_'
            }
        })
        .collect();
    if out.is_empty() || out.chars().all(|c| c == '.') {
        out.insert(0, '_');
    }
    out
}

/// The record cache of a machine/user: shared, cheap to clone.
#[derive(Clone, Debug)]
pub struct RecordCache {
    shared: Arc<Shared>,
}

impl RecordCache {
    /// Opens (creating it, mode 0700) the cache at `root` with a size budget
    /// in bytes (`u64::MAX` for unlimited).
    pub fn open(root: impl Into<PathBuf>, budget: u64) -> Result<Self> {
        let root = root.into();
        let mut b = fs::DirBuilder::new();
        b.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            b.mode(0o700);
        }
        b.create(&root).at(&root)?;
        Ok(Self {
            shared: Arc::new(Shared {
                root,
                budget: AtomicU64::new(budget),
                written: AtomicU64::new(0),
                segment_limit: AtomicU64::new(crate::segment::SEGMENT_BYTES),
                evicting: AtomicBool::new(false),
                segs: Mutex::new(Vec::new()),
            }),
        })
    }

    pub fn root(&self) -> &Path {
        &self.shared.root
    }

    pub fn budget(&self) -> u64 {
        self.shared.budget.load(Ordering::Relaxed)
    }

    /// Overrides the segment roll size (64 MiB by default). Segments written
    /// earlier keep their size. Mostly for tests.
    pub fn set_segment_bytes(&self, bytes: u64) {
        self.shared
            .segment_limit
            .store(bytes.max(1), Ordering::Relaxed);
    }

    pub fn set_budget(&self, budget: u64) {
        self.shared.budget.store(budget, Ordering::Relaxed);
    }

    fn topic_dir(&self, cluster_id: &str, topic_id: &str) -> PathBuf {
        self.shared
            .root
            .join(component(cluster_id))
            .join(component(topic_id))
    }

    /// The cache of one partition. `topic_id` is the topic UUID (or
    /// `name@probe` for clusters without topic IDs); a recreated topic has a
    /// new one, so it never sees the old topic's records.
    pub fn partition(
        &self,
        cluster_id: &str,
        topic_id: &str,
        partition: i32,
        isolation: Isolation,
    ) -> Result<PartitionCache> {
        let mut dir = self
            .topic_dir(cluster_id, topic_id)
            .join(partition.to_string());
        if isolation == Isolation::ReadCommitted {
            dir.push("committed");
        }
        PartitionCache::open(dir, self.shared.clone())
    }

    /// Writes `meta.json` for a topic (name, partition count, last access).
    pub fn touch_topic(
        &self,
        cluster_id: &str,
        topic_id: &str,
        name: &str,
        partitions: i32,
    ) -> Result<()> {
        let dir = self.topic_dir(cluster_id, topic_id);
        let path = dir.join("meta.json");
        let now = now_secs();
        let prev: Option<TopicMeta> = fs::read(&path)
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok());
        let meta = TopicMeta {
            name: name.to_string(),
            partitions,
            created: prev.as_ref().map_or(now, |p| p.created),
            last_access: now,
        };
        if prev.as_ref().is_some_and(|p| {
            p.name == meta.name && p.partitions == meta.partitions && now - p.last_access < 60
        }) {
            return Ok(());
        }
        let mut b = fs::DirBuilder::new();
        b.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            b.mode(0o700);
        }
        b.create(&dir).at(&dir)?;
        let json = serde_json::to_vec_pretty(&meta)
            .map_err(|e| Error::Corrupt(format!("cannot encode meta: {e}")))?;
        write_atomic(&path, &json)
    }

    /// Cache use per cluster and topic.
    pub fn usage(&self) -> Result<Vec<TopicUsage>> {
        let mut out = Vec::new();
        for cluster in subdirs(&self.shared.root) {
            for topic in subdirs(&cluster) {
                let meta: Option<TopicMeta> = fs::read(topic.join("meta.json"))
                    .ok()
                    .and_then(|b| serde_json::from_slice(&b).ok());
                let mut u = TopicUsage {
                    cluster_id: file_name_of(&cluster),
                    topic_id: file_name_of(&topic),
                    topic: meta.as_ref().map(|m| m.name.clone()),
                    partitions: 0,
                    bytes: 0,
                    segments: 0,
                    offsets: 0,
                    last_access: meta.as_ref().map_or(0, |m| m.last_access),
                };
                for part in subdirs(&topic) {
                    let mut has = false;
                    for store in [part.clone(), part.join("committed")] {
                        let segs = list_segments(&store);
                        if segs.is_empty() {
                            continue;
                        }
                        has = true;
                        u.segments += segs.len();
                        u.bytes += segs.iter().map(|&b| segment_bytes(&store, b)).sum::<u64>();
                        if store == part {
                            u.offsets += read_extents(&store)
                                .map(|e| e.covered_offsets())
                                .unwrap_or(0);
                        }
                    }
                    u.partitions += usize::from(has);
                }
                out.push(u);
            }
        }
        out.sort_by(|a, b| (&a.cluster_id, &a.topic).cmp(&(&b.cluster_id, &b.topic)));
        Ok(out)
    }

    /// Total bytes of all cached segments and indexes.
    pub fn total_bytes(&self) -> u64 {
        list_stores(&self.shared.root)
            .iter()
            .map(|d| {
                list_segments(d)
                    .iter()
                    .map(|&b| segment_bytes(d, b))
                    .sum::<u64>()
            })
            .sum()
    }

    /// Runs eviction now (normally it runs as data is written).
    pub fn enforce_budget(&self) -> Result<EvictionReport> {
        self.shared.enforce()
    }

    /// Removes cached data: everything, one cluster's (`cluster` is the
    /// cluster ID), or one topic's (by name or topic ID). Returns bytes freed.
    pub fn clear(&self, cluster: Option<&str>, topic: Option<&str>) -> Result<u64> {
        let mut freed = 0;
        for cdir in subdirs(&self.shared.root) {
            if cluster.is_some_and(|c| file_name_of(&cdir) != component(c)) {
                continue;
            }
            for tdir in subdirs(&cdir) {
                if let Some(t) = topic {
                    let meta: Option<TopicMeta> = fs::read(tdir.join("meta.json"))
                        .ok()
                        .and_then(|b| serde_json::from_slice(&b).ok());
                    let by_name = meta.is_some_and(|m| m.name == t);
                    if !by_name && file_name_of(&tdir) != component(t) {
                        continue;
                    }
                }
                freed += tree_bytes(&tdir);
                fs::remove_dir_all(&tdir).at(&tdir)?;
            }
            if topic.is_none() {
                fs::remove_dir_all(&cdir).at(&cdir)?;
            } else if subdirs(&cdir).is_empty() {
                let _ = fs::remove_dir(&cdir);
            }
        }
        Ok(freed)
    }
}

fn file_name_of(p: &Path) -> String {
    p.file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default()
}

fn tree_bytes(dir: &Path) -> u64 {
    let mut total = 0;
    let Ok(rd) = fs::read_dir(dir) else { return 0 };
    for e in rd.map_while(std::result::Result::ok) {
        match e.metadata() {
            Ok(m) if m.is_dir() => total += tree_bytes(&e.path()),
            Ok(m) => total += m.len(),
            Err(_) => {}
        }
    }
    total
}

impl Seg {
    pub(crate) fn dir_path(&self) -> PathBuf {
        self.dir().to_path_buf()
    }
}
