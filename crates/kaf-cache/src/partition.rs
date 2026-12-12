//! One partition's cached records: reads, searches and write-through appends
//! (RFC 0010 "Access layer", "Concurrency").
//!
//! # Protocol
//!
//! - **Readers are lock-free.** They take a snapshot (parsed `extents.idx` plus
//!   the list of segments) and read only offsets the snapshot's extents cover.
//!   The snapshot is refreshed when `extents.idx` changes (a stat per call).
//! - **Writers** take an exclusive advisory lock on the partition's `lock` file,
//!   re-read `extents.idx`, write only what is missing (data, then indexes) and
//!   publish by atomically replacing `extents.idx`. Concurrent writers of the
//!   same range therefore never duplicate records.
//! - Files only grow or get unlinked (see `mmap.rs`).

use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::cache::Shared;
use crate::error::{Error, IoContext, Result};
use crate::extents::{Extents, NewestEpoch, push_epoch};
use crate::frame::{FrameView, Layout, NewRecord};
use crate::scan::{Matcher, scan_window};
use crate::segment::{FileId, Maps, file_name, key_hash, segment_id, set_private};
use crate::write::{SegWriter, write_atomic};

const EXTENTS_FILE: &str = "extents.idx";
const LOCK_FILE: &str = "lock";
/// Scan windows (bytes) between progress points.
const SCAN_WINDOW: usize = 4 << 20;

pub(crate) fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_secs()).unwrap_or(i64::MAX))
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Stamp {
    modified: Option<SystemTime>,
    len: u64,
    #[cfg(unix)]
    ino: u64,
}

fn stamp_of(path: &Path) -> Option<Stamp> {
    let m = fs::metadata(path).ok()?;
    #[cfg(unix)]
    let ino = {
        use std::os::unix::fs::MetadataExt;
        m.ino()
    };
    Some(Stamp {
        modified: m.modified().ok(),
        len: m.len(),
        #[cfg(unix)]
        ino,
    })
}

/// Outcome of [`Seg::refresh`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Refresh {
    Unchanged,
    Remapped,
    Failed,
}

/// A segment known to exist; its maps are opened on first use and reopened
/// when the files have grown.
///
/// A `Seg` is bound to one data file (`id`): if another writer replaces the
/// segment of the same base (`SegWriter::create` unlinks and recreates it),
/// the `Seg` never maps or serves the new file, and the next snapshot gets a
/// new `Seg` instead.
#[derive(Debug)]
pub(crate) struct Seg {
    pub base: i64,
    dir: PathBuf,
    id: Option<FileId>,
    maps: RwLock<Option<Arc<Maps>>>,
    pub last_access: AtomicI64,
}

impl Seg {
    fn new(dir: &Path, base: i64, id: Option<FileId>) -> Self {
        Self {
            base,
            dir: dir.to_path_buf(),
            id,
            maps: RwLock::new(None),
            last_access: AtomicI64::new(0),
        }
    }

    /// The maps of the segment this `Seg` was created for; `None` when the
    /// files cannot be opened or were replaced by another segment.
    pub(crate) fn maps(&self) -> Option<Arc<Maps>> {
        if let Ok(g) = self.maps.read()
            && let Some(m) = g.as_ref()
        {
            return Some(m.clone());
        }
        let opened = Maps::open(&self.dir, self.base).ok()?;
        if opened.id != self.id {
            return None;
        }
        let mut g = self.maps.write().ok()?;
        Some(g.get_or_insert(Arc::new(opened)).clone())
    }

    /// The maps, refreshed if a file has grown since they were opened (a
    /// segment resumed by an append keeps its `Seg` across snapshots).
    /// `None` when they cannot be (re)opened: the caller must not treat the
    /// segment as read.
    pub(crate) fn fresh_maps(&self) -> Option<Arc<Maps>> {
        match self.refresh() {
            Refresh::Failed => None,
            Refresh::Unchanged | Refresh::Remapped => self.maps(),
        }
    }

    // Another reader may have refreshed the shared maps while a cursor
    // was still traversing its old Arc. Compare against that cursor, not
    // just the last published length.
    fn resume(&self, held: &mut Arc<Maps>) -> Refresh {
        let Some(latest) = self.fresh_maps() else {
            return Refresh::Failed;
        };
        if latest.data.len() > held.data.len() {
            *held = latest;
            Refresh::Remapped
        } else {
            Refresh::Unchanged
        }
    }

    /// Reopens the maps if the data or an index file is longer than what is
    /// mapped (files only grow). Never switches to a replaced segment.
    /// `Failed` means files grew (or the segment was replaced) and the new
    /// state cannot be read, so the current map must not be taken for the
    /// whole segment.
    pub(crate) fn refresh(&self) -> Refresh {
        let Some(cur) = self.maps() else {
            return Refresh::Failed;
        };
        let grown = [
            ("seg", cur.data.len()),
            ("oix", cur.oix.len()),
            ("tix", cur.tix.len()),
            ("kix", cur.kix.len()),
        ]
        .into_iter()
        .any(|(ext, mapped)| {
            fs::metadata(self.dir.join(file_name(self.base, ext)))
                .is_ok_and(|m| m.len() > mapped as u64)
        });
        if !grown {
            return Refresh::Unchanged;
        }
        let Ok(new) = Maps::open(&self.dir, self.base) else {
            return Refresh::Failed;
        };
        if new.id != self.id {
            return Refresh::Failed;
        }
        if let Ok(mut g) = self.maps.write() {
            *g = Some(Arc::new(new));
            return Refresh::Remapped;
        }
        Refresh::Failed
    }

    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    fn touch(&self) {
        self.last_access.store(now_secs(), Ordering::Relaxed);
    }
}

#[derive(Debug, Default)]
pub(crate) struct Snap {
    stamp: Option<Stamp>,
    pub extents: Arc<Extents>,
    pub segs: Vec<Arc<Seg>>,
}

impl Snap {
    /// The segment that holds `offset` if anything does: the one with the
    /// greatest base `<= offset`.
    fn seg_for(&self, offset: i64) -> Option<(usize, &Arc<Seg>)> {
        let i = self.segs.partition_point(|s| s.base <= offset);
        let i = i.checked_sub(1)?;
        Some((i, &self.segs[i]))
    }

    /// Segments (with their usable offset sub-range) overlapping `r`.
    fn plan(&self, r: &Range<i64>) -> Vec<SegPlan> {
        let mut out = Vec::new();
        let first = self
            .segs
            .partition_point(|s| s.base <= r.start)
            .saturating_sub(1);
        for (i, seg) in self.segs.iter().enumerate().skip(first) {
            if seg.base >= r.end {
                break;
            }
            let next = self.segs.get(i + 1).map_or(i64::MAX, |n| n.base);
            let lo = r.start.max(seg.base);
            let hi = r.end.min(next);
            if lo < hi {
                out.push(SegPlan {
                    seg: seg.clone(),
                    lo,
                    hi,
                });
            }
        }
        out
    }
}

struct SegPlan {
    seg: Arc<Seg>,
    lo: i64,
    hi: i64,
}

/// A record in the cache. Holds the segment mapping alive; accessors borrow
/// from it (zero-copy).
#[derive(Clone, Debug)]
pub struct RecordRef {
    maps: Arc<Maps>,
    pos: usize,
    layout: Layout,
}

impl RecordRef {
    fn new(maps: Arc<Maps>, pos: usize, f: &FrameView<'_>) -> Self {
        Self {
            layout: f.layout(),
            maps,
            pos,
        }
    }

    /// The frame. Its accessors (`key()`, `value()`, `headers()`) are zero-copy
    /// slices of the memory map.
    pub fn view(&self) -> FrameView<'_> {
        // The layout was produced from this very mapping, which is immutable.
        FrameView::from_layout(self.maps.data.as_slice(), self.pos, self.layout)
    }

    pub fn offset(&self) -> i64 {
        self.view().offset()
    }

    pub fn timestamp(&self) -> i64 {
        self.view().timestamp()
    }

    pub fn key(&self) -> Option<&[u8]> {
        self.view().key()
    }

    pub fn value(&self) -> Option<&[u8]> {
        self.view().value()
    }
}

/// Handle to one partition's cache directory. Cheap to clone.
#[derive(Clone, Debug)]
pub struct PartitionCache {
    core: Arc<Core>,
}

#[derive(Debug)]
struct Core {
    dir: PathBuf,
    shared: Arc<Shared>,
    snap: RwLock<Arc<Snap>>,
}

impl Drop for Core {
    fn drop(&mut self) {
        if let Ok(g) = self.snap.read() {
            self.shared.flush_access(&self.dir, &g.segs);
        }
    }
}

/// What an append did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct AppendStats {
    /// Records written (records already cached are skipped).
    pub records: u64,
    /// Bytes written to segments and indexes.
    pub bytes: u64,
}

/// Result of [`PartitionCache::try_find_key`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeyMatches {
    /// Offsets of records with the key, ascending.
    pub offsets: Vec<i64>,
    /// Missing or unreadable offsets (ascending, merged): the
    /// matches among them are unknown.
    pub unavailable: Vec<Range<i64>>,
}

/// How much of a requested range a read found, see
/// [`PartitionCache::missing`].
pub type Missing = Vec<Range<i64>>;

fn ensure_dir(dir: &Path) -> Result<()> {
    if dir.is_dir() {
        return Ok(());
    }
    let mut b = fs::DirBuilder::new();
    b.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        b.mode(0o700);
    }
    b.create(dir).at(dir)
}

impl PartitionCache {
    pub(crate) fn open(dir: PathBuf, shared: Arc<Shared>) -> Result<Self> {
        ensure_dir(&dir)?;
        Ok(Self {
            core: Arc::new(Core {
                dir,
                shared,
                snap: RwLock::new(Arc::new(Snap::default())),
            }),
        })
    }

    pub fn dir(&self) -> &Path {
        &self.core.dir
    }

    fn extents_path(&self) -> PathBuf {
        self.core.dir.join(EXTENTS_FILE)
    }

    /// The current snapshot, reloaded when `extents.idx` changed.
    fn snapshot(&self) -> Arc<Snap> {
        let stamp = stamp_of(&self.extents_path());
        if let Ok(g) = self.core.snap.read()
            && g.stamp == stamp
        {
            return g.clone();
        }
        let prev = self.core.snap.read().map(|g| g.clone()).ok();
        let fresh = Arc::new(self.load(stamp, prev.as_deref(), list_segments));
        if let Ok(mut g) = self.core.snap.write() {
            *g = fresh.clone();
        }
        fresh
    }

    fn load(
        &self,
        mut stamp: Option<Stamp>,
        prev: Option<&Snap>,
        mut list: impl FnMut(&Path) -> Vec<i64>,
    ) -> Snap {
        // Extents first, then the segment list: a writer publishes extents
        // after its files exist, so listed segments are a superset. An evictor
        // publishes first and unlinks after, so if the extents changed while we
        // listed, a segment they still cover may be gone: read again.
        let mut tries = 0;
        let (extents, bases) = loop {
            let extents = read_extents(&self.core.dir).unwrap_or_default();
            let bases: Vec<_> = list(&self.core.dir)
                .into_iter()
                .map(|b| (b, segment_id(&self.core.dir, b)))
                .collect();
            let after = stamp_of(&self.extents_path());
            if after == stamp {
                break (extents, bases);
            }
            tries += 1;
            if tries == 4 {
                // A busy writer won every race. Treat this read as a cache
                // miss rather than pair stale extents with different files.
                return Snap::default();
            }
            stamp = after;
        };
        let segs = bases
            .into_iter()
            .map(|(b, id)| {
                // Reuse only the same file: a replaced segment must be remapped.
                prev.and_then(|p| p.segs.iter().find(|s| s.base == b && s.id == id).cloned())
                    .unwrap_or_else(|| {
                        let s = Arc::new(Seg::new(&self.core.dir, b, id));
                        self.core.shared.register(&s);
                        s
                    })
            })
            .collect();
        Snap {
            stamp,
            extents: Arc::new(extents),
            segs,
        }
    }

    /// The covered offset ranges.
    pub fn extents(&self) -> Extents {
        (*self.snapshot().extents).clone()
    }

    /// Whether every offset of `r` is covered (hit or known-absent).
    pub fn covers(&self, r: Range<i64>) -> bool {
        self.snapshot().extents.covers(&r)
    }

    /// The parts of `r` that must be fetched.
    pub fn missing(&self, r: Range<i64>) -> Missing {
        self.snapshot().extents.missing(&r)
    }

    /// The newest leader epoch cached, for validation.
    pub fn newest_epoch(&self) -> Option<NewestEpoch> {
        self.snapshot().extents.newest_epoch()
    }

    /// The record at `offset`; `None` when it is not cached or does not exist
    /// (check [`covers`](Self::covers) to tell the two apart).
    pub fn get(&self, offset: i64) -> Option<RecordRef> {
        let snap = self.snapshot();
        snap.extents.containing(offset)?;
        let (i, seg) = snap.seg_for(offset)?;
        let limit = snap.segs.get(i + 1).map_or(i64::MAX, |n| n.base);
        let mut maps = seg.maps()?;
        for attempt in 0..2 {
            if let Some((pos, f)) = maps
                .first_at_or_after(offset, limit.min(offset.saturating_add(1)))
                .filter(|(_, f)| f.offset() == offset)
            {
                if !f.verify() {
                    return None;
                }
                seg.touch();
                return Some(RecordRef::new(maps.clone(), pos, &f));
            }
            if attempt == 0 && seg.resume(&mut maps) == Refresh::Remapped {
                continue;
            }
            break;
        }
        None
    }

    /// Cached records with offsets in `r`, ascending. Only offsets inside
    /// extents are returned.
    pub fn range(&self, r: Range<i64>) -> RangeIter {
        let snap = self.snapshot();
        let mut plans = VecDeque::new();
        for piece in snap.extents.covered(&r) {
            plans.extend(snap.plan(&piece));
        }
        RangeIter {
            plans,
            cur: None,
            unavailable: snap.extents.missing(&r),
        }
    }

    /// Offsets of records in `r` matching `m`, ascending, produced lazily one
    /// scan window at a time.
    pub fn scan(&self, r: Range<i64>, m: &Matcher) -> Matches {
        let snap = self.snapshot();
        let mut plans = VecDeque::new();
        for piece in snap.extents.covered(&r) {
            plans.extend(snap.plan(&piece));
        }
        Matches {
            plans,
            cur: None,
            matcher: m.clone(),
            hits: VecDeque::new(),
            scanned_bytes: 0,
            unavailable: snap.extents.missing(&r),
        }
    }

    /// Offsets in `r` of records whose key equals `key` (via the key index),
    /// ascending. Offsets that could not be read are left out; use
    /// [`try_find_key`](Self::try_find_key) to learn about them.
    pub fn find_key(&self, key: &[u8], r: Range<i64>) -> Vec<i64> {
        self.try_find_key(key, r).offsets
    }

    /// Like [`find_key`](Self::find_key), but also reports the missing or unreadable
    /// offsets (eviction, unreadable segment, torn or
    /// corrupt frame): the matches among them are unknown, so callers fetch
    /// them from the broker instead of treating them as non-matches.
    pub fn try_find_key(&self, key: &[u8], r: Range<i64>) -> KeyMatches {
        let snap = self.snapshot();
        let hash = key_hash(key);
        let mut out = KeyMatches {
            unavailable: snap.extents.missing(&r),
            ..Default::default()
        };
        for piece in snap.extents.covered(&r) {
            for plan in snap.plan(&piece) {
                // The segment may have grown since its maps were cached.
                let Some(maps) = plan.seg.fresh_maps() else {
                    note_unavailable(&mut out.unavailable, plan.lo..plan.hi);
                    continue;
                };
                let is_key = |f: &FrameView<'_>| f.key() == Some(key);
                match maps.key_candidates(hash) {
                    Some(cands) => {
                        for off in cands.into_iter().filter(|o| (plan.lo..plan.hi).contains(o)) {
                            match maps.find(off) {
                                Some((_, f)) if !is_key(&f) => {}
                                Some((_, f)) if f.verify() => out.offsets.push(off),
                                // The index vouches for a record that is
                                // missing or fails its checksum.
                                _ => note_unavailable(&mut out.unavailable, off..off + 1),
                            }
                        }
                    }
                    None => {
                        let start = maps.seek_pos(plan.lo);
                        let mut frames = maps.frames(start, plan.hi);
                        for (_, f) in frames.by_ref() {
                            if f.offset() >= plan.lo && is_key(&f) {
                                out.offsets.push(f.offset());
                            }
                        }
                        if let Some(u) = unread_tail(&maps, frames.pos(), plan.lo, plan.hi, false) {
                            note_unavailable(&mut out.unavailable, u);
                        }
                    }
                }
                plan.seg.touch();
            }
        }
        out
    }

    /// The first cached offset in `r` whose record has timestamp `>= ts`,
    /// using the timestamp indexes. Only meaningful when `r` is covered
    /// (otherwise an earlier, uncached record might qualify).
    ///
    /// `None` also when a segment could not be read; use
    /// [`try_seek_time`](Self::try_seek_time) to tell the two apart.
    pub fn seek_time(&self, ts: i64, r: Range<i64>) -> Option<i64> {
        self.try_seek_time(ts, r).ok().flatten()
    }

    /// Like [`seek_time`](Self::seek_time), but `Err(range)` when the
    /// segment holding `range` (covered by the extents) cannot be read, so
    /// the answer is unknown from there on: an earlier or later record may
    /// qualify. Callers fall back to the broker; the cache never claims
    /// coverage it cannot serve.
    pub fn try_seek_time(
        &self,
        ts: i64,
        r: Range<i64>,
    ) -> std::result::Result<Option<i64>, Range<i64>> {
        let snap = self.snapshot();
        if let Some(gap) = snap.extents.missing(&r).into_iter().next() {
            return Err(gap);
        }
        for piece in snap.extents.covered(&r) {
            for plan in snap.plan(&piece) {
                let Some(maps) = plan.seg.fresh_maps() else {
                    return Err(plan.lo..plan.hi);
                };
                let start = maps.time_hint_pos(ts).max(maps.seek_pos(plan.lo));
                let mut frames = maps.frames(start, plan.hi);
                if let Some((_, f)) =
                    frames.find(|(_, f)| f.offset() >= plan.lo && f.timestamp() >= ts)
                {
                    plan.seg.touch();
                    return Ok(Some(f.offset()));
                }
                // Not found: only an answer if the walk really reached the end.
                if unread_tail(&maps, frames.pos(), plan.lo, plan.hi, false).is_some() {
                    return Err(plan.lo..plan.hi);
                }
            }
        }
        Ok(None)
    }

    /// Bytes this partition occupies on disk.
    pub fn disk_bytes(&self) -> u64 {
        dir_bytes(&self.core.dir)
    }

    fn lock(&self) -> Result<File> {
        let path = self.core.dir.join(LOCK_FILE);
        let mut o = OpenOptions::new();
        o.read(true).write(true).create(true).truncate(false);
        set_private(&mut o);
        let f = o.open(&path).at(&path)?;
        f.lock().at(&path)?;
        Ok(f)
    }

    fn publish(&self, extents: &Extents) -> Result<()> {
        let json = serde_json::to_vec(extents)
            .map_err(|e| Error::Corrupt(format!("cannot encode extents: {e}")))?;
        write_atomic(&self.extents_path(), &json)
    }

    /// Writes `records` and marks `range` as covered (write-through).
    ///
    /// `range` is what the fetch observed: the broker returned exactly these
    /// records for these offsets, so offsets in `range` without a record are
    /// gaps (compaction, transaction markers) or the position the fetch
    /// advanced past. Records must be ascending and inside `range`. Offsets
    /// already covered are skipped (another process may have written them).
    pub fn append(&self, range: Range<i64>, records: &[NewRecord<'_>]) -> Result<AppendStats> {
        if range.start >= range.end {
            return Ok(AppendStats::default());
        }
        let mut prev = range.start - 1;
        for r in records {
            if r.offset <= prev || r.offset >= range.end {
                return Err(Error::Invalid(format!(
                    "record {} is out of order or outside the fetched range {}..{}",
                    r.offset, range.start, range.end
                )));
            }
            prev = r.offset;
        }
        let lock = self.lock()?;
        let mut extents = read_extents(&self.core.dir).unwrap_or_default();
        let mut stats = AppendStats::default();
        // Re-evaluated every pass: replacing a segment can uncover offsets
        // after `sub` that it used to serve (see `reshaped` below), which
        // this call then rewrites from `records`. Each pass covers its first
        // missing piece and only uncovers offsets after it, so this ends.
        while let Some(sub) = extents.missing(&range).into_iter().next() {
            let lo = records.partition_point(|r| r.offset < sub.start);
            let hi = records.partition_point(|r| r.offset < sub.end);
            let recs = &records[lo..hi];
            let mut epochs = Vec::new();
            for r in recs {
                push_epoch(&mut epochs, r.leader_epoch, r.offset);
            }
            // A new segment in a hole can shadow records after the hole,
            // up to the next segment. Revoke that coverage *before* touching
            // files: an error or crash after create() must not leave the old
            // index claiming records that no longer resolve to their file.
            let mut shadowed = sub.end..sub.end;
            if let Some(after) = extents.iter().find(|e| e.start >= sub.end) {
                let next = list_segments(&self.core.dir)
                    .into_iter()
                    .find(|&b| b >= sub.end)
                    .unwrap_or(i64::MAX);
                if after.start < next {
                    shadowed.end = next;
                    let mut safe = extents.clone();
                    safe.cut(&shadowed);
                    self.publish(&safe)?;
                }
            }
            let reshaped = if recs.is_empty() {
                self.supersede_stale(sub.start, sub.end)?
            } else {
                let (s, reshaped) = self.write_run(&extents, sub.start, sub.end, recs)?;
                stats.records += s.records;
                stats.bytes += s.bytes;
                reshaped
            };
            extents.insert(sub.start, sub.end, epochs);
            if reshaped {
                extents.cut(&shadowed);
            }
        }
        if stats.records > 0 || !extents.is_empty() {
            self.publish(&extents)?;
        }
        // Release the writer lock first: eviction skips locked partitions.
        drop(lock);
        self.core.shared.note_written(stats.bytes, &self.core.dir);
        Ok(stats)
    }

    /// A fetched range without records (compacted away, transaction markers,
    /// the position a fetch advanced past) is about to be marked covered.
    /// Lookups pick the segment with the greatest base `<= offset`, so an
    /// older segment that still holds records in `a..end` (stale data after
    /// `forget`, a truncated log or an eviction) would serve them as live.
    /// Hide them behind an empty segment based at `a` and remove leftovers
    /// inside the range. Returns whether segments changed.
    fn supersede_stale(&self, a: i64, end: i64) -> Result<bool> {
        let dir = &self.core.dir;
        let bases = list_segments(dir);
        let mut changed = false;
        for &b in bases.iter().filter(|&&b| b > a && b < end) {
            remove_segment_files(dir, b);
            changed = true;
        }
        let stale =
            bases
                .iter()
                .rev()
                .find(|&&b| b <= a)
                .is_some_and(|&b| match Maps::open(dir, b) {
                    Ok(m) => m.first_at_or_after(a, end).is_some(),
                    // Cannot tell: do not let it answer for the range.
                    Err(_) => true,
                });
        if stale {
            SegWriter::create(dir, a)?;
            changed = true;
        }
        Ok(changed)
    }

    /// Writes one contiguous run of records beginning at coverage offset `a`.
    /// The flag is whether segments other than the resumed one were created
    /// or removed.
    fn write_run(
        &self,
        extents: &Extents,
        a: i64,
        end: i64,
        recs: &[NewRecord<'_>],
    ) -> Result<(AppendStats, bool)> {
        let dir = &self.core.dir;
        let first = recs[0].offset;
        let limit = self.core.shared.segment_limit();
        let mut writer = self.pick_writer(extents, a, first, limit)?;
        let mut reshaped = writer.base >= a;
        // Unreferenced leftovers (a crashed append, stale data of a truncated
        // log) inside the range being written would shadow the new segment
        // for lookups: remove them.
        for base in list_segments(dir) {
            if base > a && base < end && base != writer.base {
                remove_segment_files(dir, base);
                reshaped = true;
            }
        }
        let mut stats = AppendStats::default();
        for r in recs {
            if writer.should_roll(r.offset, limit) {
                writer.flush()?;
                stats.bytes += std::mem::take(&mut writer.written);
                writer.seal()?;
                writer = SegWriter::create(dir, r.offset)?;
                reshaped = true;
                for base in list_segments(dir) {
                    if base > r.offset && base < end {
                        remove_segment_files(dir, base);
                    }
                }
            }
            writer.push(r)?;
            stats.records += 1;
        }
        writer.flush()?;
        stats.bytes += writer.written;
        Ok((stats, reshaped))
    }

    /// The segment to append the run starting at `a` (first record `first`)
    /// to: the newest segment if it ends inside the extent that ends exactly
    /// at `a` and is intact; otherwise a new one.
    fn pick_writer(&self, extents: &Extents, a: i64, first: i64, limit: u64) -> Result<SegWriter> {
        let dir = &self.core.dir;
        let bases = list_segments(dir);
        let i = bases.partition_point(|&b| b <= first);
        if let Some(&base) = i.checked_sub(1).and_then(|i| bases.get(i))
            && let Some(e) = extents.iter().find(|e| e.end == a)
            && let Some(w) = SegWriter::resume(dir, base)?
            && let Some(last) = w.last_offset
            && last >= e.start
            && last < a
            && !w.should_roll(first, limit)
        {
            return Ok(w);
        }
        // The base is the start of the covered range, not the first record:
        // any stale record before `first` in an older segment must not be
        // reachable (lookups pick the segment with the greatest base).
        SegWriter::create(dir, a)
    }

    /// Forgets coverage of `r` (the data stays until its segment is evicted
    /// or overwritten; nothing reads uncovered offsets).
    pub fn forget(&self, r: Range<i64>) -> Result<()> {
        let _lock = self.lock()?;
        let mut extents = read_extents(&self.core.dir).unwrap_or_default();
        extents.cut(&r);
        self.publish(&extents)
    }

    /// Drops everything at or after `offset` (log truncation detected by
    /// leader epoch validation, RFC 0010 "Correctness").
    pub fn truncate_from(&self, offset: i64) -> Result<()> {
        let _lock = self.lock()?;
        let mut extents = read_extents(&self.core.dir).unwrap_or_default();
        extents.cut(&(offset..i64::MAX));
        self.publish(&extents)?;
        for base in list_segments(&self.core.dir)
            .into_iter()
            .filter(|&b| b >= offset)
        {
            remove_segment_files(&self.core.dir, base);
        }
        Ok(())
    }

    /// Removes the whole partition's data.
    pub fn clear(&self) -> Result<u64> {
        let _lock = self.lock()?;
        let bytes = dir_bytes(&self.core.dir);
        for base in list_segments(&self.core.dir) {
            remove_segment_files(&self.core.dir, base);
        }
        let p = self.extents_path();
        match fs::remove_file(&p) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e).at(&p),
        }
        Ok(bytes)
    }
}

/// Records `r` as unreadable in `list` (ascending, merged).
fn note_unavailable(list: &mut Vec<Range<i64>>, r: Range<i64>) {
    if r.start >= r.end {
        return;
    }
    // Gaps from the planning snapshot are already present. Insert later
    // I/O failures in order, coalescing overlaps and adjacent ranges.
    let at = list.partition_point(|prev| prev.end < r.start);
    let mut merged = r;
    while at < list.len() && list[at].start <= merged.end {
        let old = list.remove(at);
        merged.start = merged.start.min(old.start);
        merged.end = merged.end.max(old.end);
    }
    list.insert(at, merged);
}

/// The part of the plan range `lo..hi` that a frame at file position `pos`
/// that does not parse leaves unread, or `None` when `pos` is simply the end
/// of the data (or a frame beyond `hi`, e.g. unreferenced bytes of a crashed
/// append).
///
/// With `failed` the map is known to be out of date (files grew but could not
/// be remapped): the end of the map is then not the end of the data either.
fn unread_tail(maps: &Maps, pos: usize, lo: i64, hi: i64, failed: bool) -> Option<Range<i64>> {
    let data = maps.data.as_slice();
    if !failed && pos >= data.len() {
        return None;
    }
    let from = maps.next_offset_before(pos.min(data.len()), lo);
    if failed {
        return (from < hi).then_some(from..hi);
    }
    // A torn header may not even contain the offset. In that case the
    // last complete frame is our only safe lower bound.
    let peek = data
        .get(pos + 4..pos + 12)
        .and_then(|b| b.try_into().ok())
        .map(i64::from_le_bytes)
        .unwrap_or(from);
    if peek >= hi {
        return None;
    }
    let from = if peek >= from { peek } else { from };
    (from < hi).then_some(from..hi)
}

/// Iterator returned by [`PartitionCache::range`].
///
/// A covered segment that cannot be read (unlinked by eviction or another
/// writer after the snapshot, or a torn tail) is skipped, not treated as the
/// end of the range; the offsets it should have served are reported by
/// [`unavailable`](Self::unavailable) so callers fetch them from the broker.
pub struct RangeIter {
    plans: VecDeque<SegPlan>,
    cur: Option<Cursor>,
    unavailable: Vec<Range<i64>>,
}

impl RangeIter {
    /// Missing and unreadable offsets as ascending ranges. Includes gaps
    /// that opened between a caller's coverage check and this read (e.g.
    /// eviction). Complete once the iterator is exhausted.
    pub fn unavailable(&self) -> &[Range<i64>] {
        &self.unavailable
    }
}

struct Cursor {
    seg: Arc<Seg>,
    maps: Arc<Maps>,
    pos: usize,
    lo: i64,
    hi: i64,
}

impl Iterator for RangeIter {
    type Item = RecordRef;

    fn next(&mut self) -> Option<RecordRef> {
        loop {
            let Some(c) = self.cur.as_mut() else {
                let plan = self.plans.pop_front()?;
                let Some(maps) = plan.seg.maps() else {
                    note_unavailable(&mut self.unavailable, plan.lo..plan.hi);
                    continue;
                };
                let pos = maps.seek_pos(plan.lo);
                self.cur = Some(Cursor {
                    seg: plan.seg,
                    maps,
                    pos,
                    lo: plan.lo,
                    hi: plan.hi,
                });
                continue;
            };
            match FrameView::parse(c.maps.data.as_slice(), c.pos) {
                Some(f) if f.offset() < c.hi => {
                    let at = c.pos;
                    c.pos += f.frame_len();
                    if f.offset() >= c.lo {
                        c.seg.touch();
                        return Some(RecordRef::new(c.maps.clone(), at, &f));
                    }
                }
                Some(_) => self.cur = None,
                None => {
                    let state = c.seg.resume(&mut c.maps);
                    if state != Refresh::Remapped {
                        let failed = state != Refresh::Unchanged;
                        if let Some(r) = unread_tail(&c.maps, c.pos, c.lo, c.hi, failed) {
                            note_unavailable(&mut self.unavailable, r);
                        }
                        self.cur = None;
                    }
                }
            }
        }
    }
}

/// Iterator returned by [`PartitionCache::scan`].
pub struct Matches {
    plans: VecDeque<SegPlan>,
    cur: Option<ScanCursor>,
    matcher: Matcher,
    hits: VecDeque<i64>,
    scanned_bytes: u64,
    unavailable: Vec<Range<i64>>,
}

struct ScanCursor {
    plan: SegPlan,
    maps: Arc<Maps>,
    pos: usize,
}

impl Matches {
    /// Bytes of segment data examined so far (progress, throughput).
    pub fn scanned_bytes(&self) -> u64 {
        self.scanned_bytes
    }

    /// Offsets missing or unreadable so far; see
    /// [`RangeIter::unavailable`].
    pub fn unavailable(&self) -> &[Range<i64>] {
        &self.unavailable
    }
}

impl Iterator for Matches {
    type Item = i64;

    fn next(&mut self) -> Option<i64> {
        loop {
            if let Some(h) = self.hits.pop_front() {
                return Some(h);
            }
            let Some(c) = self.cur.as_mut() else {
                let plan = self.plans.pop_front()?;
                let Some(maps) = plan.seg.maps() else {
                    note_unavailable(&mut self.unavailable, plan.lo..plan.hi);
                    continue;
                };
                let pos = maps.seek_pos(plan.lo);
                self.cur = Some(ScanCursor { plan, maps, pos });
                continue;
            };
            // Window end: the first index entry at least SCAN_WINDOW ahead,
            // which is always a frame boundary. Without one the window runs
            // to the end of the map, which may be inside a frame a writer was
            // still appending when the map was made: stop at the last
            // complete frame instead.
            let mut end = window_end(&c.maps, c.pos, SCAN_WINDOW);
            if end >= c.maps.data.len() {
                end = complete_end(&c.maps, c.pos);
            }
            if end <= c.pos {
                // Nothing complete left: the segment grew (retry from this
                // frame boundary), is done, or ends in a frame that never
                // completes (its records are reported unavailable).
                let state = c.plan.seg.resume(&mut c.maps);
                if state == Refresh::Remapped {
                    continue;
                }
                let failed = state != Refresh::Unchanged;
                if let Some(r) = unread_tail(&c.maps, c.pos, c.plan.lo, c.plan.hi, failed) {
                    note_unavailable(&mut self.unavailable, r);
                }
                self.cur = None;
                continue;
            }
            let mut found = Vec::new();
            let stopped = scan_window(
                c.maps.data.as_slice(),
                c.pos,
                end,
                c.plan.lo,
                c.plan.hi,
                &self.matcher,
                &mut found,
            );
            self.scanned_bytes += (end - c.pos) as u64;
            c.plan.seg.touch();
            c.pos = end;
            self.hits.extend(found);
            if stopped {
                // A frame at or past the range end: this segment is done.
                self.cur = None;
            }
        }
    }
}

/// The end of the last complete frame of the map, scanning from the frame
/// boundary `from`.
fn complete_end(maps: &Maps, from: usize) -> usize {
    let data = maps.data.as_slice();
    // The last index entry is a frame boundary too and skips most of the walk.
    let last = maps.seek_pos(i64::MAX);
    let mut pos = if last > from && last <= data.len() {
        last
    } else {
        from
    };
    while let Some(f) = FrameView::parse(data, pos) {
        pos += f.frame_len();
    }
    pos
}

fn window_end(maps: &Maps, from: usize, window: usize) -> usize {
    let data_len = maps.data.len();
    let target = from + window;
    // Index entries are frame boundaries; take the first at or past `target`.
    let n = maps.oix.len() / 8;
    let (mut lo, mut hi) = (0, n);
    while lo < hi {
        let mid = (lo + hi) / 2;
        let b = &maps.oix.as_slice()[mid * 8 + 4..mid * 8 + 8];
        let pos = u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize;
        if pos < target {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    if lo < n {
        let b = &maps.oix.as_slice()[lo * 8 + 4..lo * 8 + 8];
        let pos = u32::from_le_bytes([b[0], b[1], b[2], b[3]]) as usize;
        pos.min(data_len)
    } else {
        data_len
    }
}

pub(crate) fn read_extents(dir: &Path) -> Result<Extents> {
    let path = dir.join(EXTENTS_FILE);
    match fs::read(&path) {
        Ok(b) => serde_json::from_slice(&b)
            .map_err(|e| Error::Corrupt(format!("{}: {e}", path.display()))),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Extents::default()),
        Err(e) => Err(e).at(&path),
    }
}

/// Segment base offsets in `dir`, ascending. A surviving index marks a
/// boundary even if the data file was lost: readers must not fall through
/// to a preceding segment, and writers must replace orphaned indexes too.
pub(crate) fn list_segments(dir: &Path) -> Vec<i64> {
    let Ok(rd) = fs::read_dir(dir) else {
        return Vec::new();
    };
    let mut bases: Vec<i64> = rd
        .filter_map(|e| {
            let name = e.ok()?.file_name();
            let name = name.to_str()?;
            let (base, ext) = name.rsplit_once('.')?;
            if matches!(ext, "seg" | "oix" | "tix" | "kix") {
                base.parse().ok()
            } else {
                None
            }
        })
        .collect();
    bases.sort_unstable();
    bases.dedup();
    bases
}

pub(crate) fn remove_segment_files(dir: &Path, base: i64) -> u64 {
    let mut freed = 0;
    for ext in ["seg", "oix", "tix", "kix"] {
        let p = dir.join(file_name(base, ext));
        if let Ok(m) = fs::metadata(&p) {
            freed += m.len();
        }
        let _ = fs::remove_file(p);
    }
    freed
}

pub(crate) fn dir_bytes(dir: &Path) -> u64 {
    let Ok(rd) = fs::read_dir(dir) else { return 0 };
    rd.map_while(std::result::Result::ok)
        .filter_map(|e| e.metadata().ok())
        .filter(|m| m.is_file())
        .map(|m| m.len())
        .sum()
}

/// Size of one segment's files.
pub(crate) fn segment_bytes(dir: &Path, base: i64) -> u64 {
    ["seg", "oix", "tix", "kix"]
        .iter()
        .filter_map(|ext| fs::metadata(dir.join(file_name(base, ext))).ok())
        .map(|m| m.len())
        .sum()
}

/// Evicts segment `base` of the partition at `dir`: forgets its coverage and
/// unlinks its files. `Ok(None)` when the partition is locked by a writer.
pub(crate) fn evict_segment(dir: &Path, base: i64) -> Result<Option<u64>> {
    let lock_path = dir.join(LOCK_FILE);
    let mut o = OpenOptions::new();
    o.read(true).write(true).create(true).truncate(false);
    set_private(&mut o);
    let lock = o.open(&lock_path).at(&lock_path)?;
    match lock.try_lock() {
        Ok(()) => {}
        Err(fs::TryLockError::WouldBlock) => return Ok(None),
        Err(fs::TryLockError::Error(e)) => return Err(e).at(&lock_path),
    }
    let mut extents = read_extents(dir).unwrap_or_default();
    let bases = list_segments(dir);
    let next = bases
        .iter()
        .copied()
        .find(|&b| b > base)
        .unwrap_or(i64::MAX);
    // Offsets of the segment up to the next one resolve to the previous
    // segment once its files are gone, which may still hold stale records
    // there: the whole span is forgotten, including the known-empty tail
    // after its last record (cheap to fetch again).
    extents.cut(&(base..next));
    let json = serde_json::to_vec(&extents)
        .map_err(|e| Error::Corrupt(format!("cannot encode extents: {e}")))?;
    write_atomic(&dir.join(EXTENTS_FILE), &json)?;
    Ok(Some(remove_segment_files(dir, base)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Isolation, RecordCache};

    #[test]
    fn eviction_during_listing_cannot_pair_old_coverage_with_missing_files() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cache = RecordCache::open(dir.path(), u64::MAX).expect("cache");
        let part = cache
            .partition("c", "t", 0, Isolation::ReadUncommitted)
            .expect("partition");
        let append = || {
            part.append(0..1, &[NewRecord::new(0, 0, None, Some(b"record"))])
                .expect("append");
        };
        append();
        let mut calls = 0;
        let snap = part.load(stamp_of(&part.extents_path()), None, |dir| {
            calls += 1;
            if calls == 1 {
                evict_segment(dir, 0).expect("evict").expect("unlocked");
            }
            list_segments(dir)
        });
        assert_eq!(calls, 2);
        assert!(snap.extents.is_empty());
        assert!(snap.segs.is_empty());

        // Force a stamp change on every retry, even on coarse filesystems.
        part.clear().expect("clear");
        let mut calls = 0;
        let snap = part.load(None, None, |dir| {
            calls += 1;
            if calls % 2 == 1 {
                append();
            } else {
                part.clear().expect("clear");
            }
            list_segments(dir)
        });
        assert_eq!(calls, 4);
        assert!(snap.extents.is_empty());
        assert!(snap.segs.is_empty());
    }
}
