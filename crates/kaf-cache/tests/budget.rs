//! Size budget, LRU segment eviction, usage and clear.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use kaf_cache::{Isolation, NewRecord, RecordCache};

fn fill(p: &kaf_cache::PartitionCache, a: i64, b: i64) {
    let v = vec![b'z'; 500];
    let recs: Vec<NewRecord<'_>> = (a..b)
        .map(|o| NewRecord::new(o, o, None, Some(&v)))
        .collect();
    p.append(a..b, &recs).unwrap();
}

/// Sets the mtime of every `.seg` file under `dir` to `when`.
fn age_segments(dir: &std::path::Path, when: std::time::SystemTime) {
    for e in std::fs::read_dir(dir).unwrap() {
        let path = e.unwrap().path();
        if path.is_dir() {
            age_segments(&path, when);
        } else if path.extension().is_some_and(|x| x == "seg") {
            let f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            f.set_modified(when).unwrap();
        }
    }
}

#[test]
fn eviction_drops_the_least_recently_used_segments_and_their_coverage() {
    let dir = tempfile::tempdir().unwrap();
    let cache = RecordCache::open(dir.path(), u64::MAX).unwrap();
    cache.set_segment_bytes(50_000);
    let p = cache
        .partition("c", "t", 0, Isolation::ReadUncommitted)
        .unwrap();
    fill(&p, 0, 2000); // ~1 MB in ~20 segments
    let before = cache.total_bytes();
    assert!(before > 900_000, "{before}");
    // Age every segment file explicitly (no wall-clock sleep), then touch the
    // newest data so the oldest is the LRU victim.
    let old = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
    age_segments(dir.path(), old);
    assert!(p.get(1999).is_some());
    drop(p);
    cache.set_budget(500_000);
    let report = cache.enforce_budget().unwrap();
    assert!(report.segments > 5, "{report:?}");
    let after = cache.total_bytes();
    assert!(after <= 500_000, "{after}");
    let p = cache
        .partition("c", "t", 0, Isolation::ReadUncommitted)
        .unwrap();
    assert!(!p.covers(0..1), "the oldest segment is evicted");
    assert!(p.get(0).is_none());
    assert!(p.get(1999).is_some(), "recently read data survives");
    // Whatever is still covered reads back intact.
    for r in p.range(0..2000) {
        assert_eq!(r.value().map(<[u8]>::len), Some(500));
    }
    // And evicted ranges can be fetched again.
    fill(&p, 0, 100);
    assert!(p.covers(0..100));
}

#[test]
fn writes_trigger_eviction_automatically() {
    let dir = tempfile::tempdir().unwrap();
    let cache = RecordCache::open(dir.path(), 3 << 20).unwrap();
    cache.set_segment_bytes(200_000);
    let p = cache
        .partition("c", "t", 0, Isolation::ReadUncommitted)
        .unwrap();
    for a in (0..40_000).step_by(2000) {
        fill(&p, a, a + 2000);
    }
    assert!(
        cache.total_bytes() <= (3 << 20) + 1_500_000,
        "{}",
        cache.total_bytes()
    );
    assert!(p.covers(39_000..40_000));
}

#[test]
fn usage_and_clear() {
    let dir = tempfile::tempdir().unwrap();
    let cache = RecordCache::open(dir.path(), u64::MAX).unwrap();
    for (c, t, name) in [
        ("c1", "t1", "orders"),
        ("c1", "t2", "users"),
        ("c2", "t3", "orders"),
    ] {
        let p = cache
            .partition(c, t, 0, Isolation::ReadUncommitted)
            .unwrap();
        fill(&p, 0, 10);
        cache.touch_topic(c, t, name, 1).unwrap();
    }
    let u = cache.usage().unwrap();
    assert_eq!(u.len(), 3);
    assert!(
        u.iter()
            .all(|u| u.bytes > 5000 && u.partitions == 1 && u.offsets == 10)
    );
    assert_eq!(u[0].topic.as_deref(), Some("orders"));
    assert!(cache.clear(Some("c1"), Some("orders")).unwrap() > 0);
    assert_eq!(cache.usage().unwrap().len(), 2);
    cache.clear(Some("c2"), None).unwrap();
    assert_eq!(cache.usage().unwrap().len(), 1);
    cache.clear(None, None).unwrap();
    assert!(cache.usage().unwrap().is_empty());
}

#[cfg(unix)]
#[test]
fn files_are_private() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("cache");
    let cache = RecordCache::open(&root, u64::MAX).unwrap();
    let p = cache
        .partition("c", "t", 0, Isolation::ReadUncommitted)
        .unwrap();
    fill(&p, 0, 10);
    let mode = |p: &std::path::Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&root), 0o700);
    assert_eq!(mode(p.dir()), 0o700);
    for e in std::fs::read_dir(p.dir()).unwrap() {
        assert_eq!(mode(&e.unwrap().path()), 0o600);
    }
}

/// Review F2: after a segment is evicted, its known-empty tail must not fall
/// back to an older segment, so coverage is forgotten up to the next segment.
#[test]
fn eviction_forgets_the_whole_span_up_to_the_next_segment() {
    let dir = tempfile::tempdir().unwrap();
    let cache = RecordCache::open(dir.path(), u64::MAX).unwrap();
    let p = cache
        .partition("c", "t", 0, Isolation::ReadUncommitted)
        .unwrap();
    // Records only at the start of 0..100, then a second segment at 100.
    let v = vec![b'z'; 500];
    let recs: Vec<NewRecord<'_>> = (0..10)
        .map(|o| NewRecord::new(o, o, None, Some(&v)))
        .collect();
    p.append(0..100, &recs).unwrap();
    // Too small for the segment to be resumed: 100.. starts a new one.
    cache.set_segment_bytes(1_000);
    fill(&p, 100, 101);
    assert!(p.covers(0..101));
    drop(p);
    let old = std::time::SystemTime::now() - std::time::Duration::from_secs(3600);
    let seg0 = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().path())
        .find_map(|d| find_file(&d, "00000000000000000000.seg"))
        .unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(seg0)
        .unwrap()
        .set_modified(old)
        .unwrap();
    cache.set_budget(cache.total_bytes() / 2);
    let report = cache.enforce_budget().unwrap();
    assert_eq!(report.segments, 1, "{report:?}");
    let p = cache
        .partition("c", "t", 0, Isolation::ReadUncommitted)
        .unwrap();
    assert!(!p.covers(50..60), "the empty tail of the evicted segment");
    assert!(!p.covers(0..1));
    assert!(p.get(100).is_some());
}

fn find_file(dir: &std::path::Path, name: &str) -> Option<std::path::PathBuf> {
    for e in std::fs::read_dir(dir).ok()? {
        let path = e.ok()?.path();
        if path.is_dir() {
            if let Some(p) = find_file(&path, name) {
                return Some(p);
            }
        } else if path.file_name().is_some_and(|n| n == name) {
            return Some(path);
        }
    }
    None
}
