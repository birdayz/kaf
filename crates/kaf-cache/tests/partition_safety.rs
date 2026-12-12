//! Stale maps, replaced segments, unreadable segments, torn tails and empty
//! refetches (review F1, F2, F7, F8, F9).
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::io::Write;
use std::ops::Range;
use std::path::{Path, PathBuf};

use kaf_cache::{Field, Isolation, Matcher, NewRecord, PartitionCache, RecordCache};

fn open(dir: &Path) -> (RecordCache, PartitionCache) {
    let cache = RecordCache::open(dir, u64::MAX).unwrap();
    let part = cache
        .partition("c", "t", 0, Isolation::ReadUncommitted)
        .unwrap();
    (cache, part)
}

fn seg_bases(p: &PartitionCache) -> Vec<i64> {
    let mut v: Vec<i64> = std::fs::read_dir(p.dir())
        .unwrap()
        .filter_map(|e| {
            let n = e.unwrap().file_name().into_string().unwrap();
            n.strip_suffix(".seg")?.parse().ok()
        })
        .collect();
    v.sort_unstable();
    v
}

fn seg_path(p: &PartitionCache, base: i64, ext: &str) -> PathBuf {
    p.dir().join(format!("{base:020}.{ext}"))
}

fn append_with(p: &PartitionCache, r: Range<i64>, f: impl Fn(i64) -> (Vec<u8>, Vec<u8>, i64)) {
    let vals: Vec<(Vec<u8>, Vec<u8>, i64)> = r.clone().map(&f).collect();
    let recs: Vec<NewRecord<'_>> = r
        .clone()
        .zip(&vals)
        .map(|(o, (k, v, ts))| NewRecord::new(o, *ts, Some(k), Some(v)))
        .collect();
    p.append(r, &recs).unwrap();
}

fn plain(o: i64) -> (Vec<u8>, Vec<u8>, i64) {
    (
        format!("k{o}").into_bytes(),
        format!("value-{o}-NEEDLE").into_bytes(),
        o * 10,
    )
}

/// F1: a segment mapped before it grew must still answer key and time lookups
/// for the appended suffix, on the very same handle.
#[test]
fn find_key_and_seek_time_see_records_appended_after_the_map_was_cached() {
    let dir = tempfile::tempdir().unwrap();
    let (_cache, part) = open(dir.path());
    append_with(&part, 0..100, plain);
    assert!(part.get(5).is_some()); // caches the segment's maps
    append_with(&part, 100..200, |o| {
        let (mut k, v, ts) = plain(o);
        if o == 150 {
            k = b"late".to_vec();
        }
        (k, v, ts)
    });
    assert_eq!(part.find_key(b"late", 0..200), vec![150]);
    assert_eq!(part.find_key(b"k120", 0..200), vec![120]);
    assert_eq!(part.seek_time(1600, 0..200), Some(160));
    assert_eq!(part.try_seek_time(1600, 0..200), Ok(Some(160)));
}

/// F2: a refetch that returns no records must not resurrect what an older
/// segment still holds for the range.
#[test]
fn empty_refetch_after_forget_does_not_resurrect_old_records() {
    let dir = tempfile::tempdir().unwrap();
    let (cache, part) = open(dir.path());
    append_with(&part, 0..50, plain);
    part.forget(0..i64::MAX).unwrap();
    part.append(0..50, &[]).unwrap();
    for p in [
        &part,
        &cache
            .partition("c", "t", 0, Isolation::ReadUncommitted)
            .unwrap(),
    ] {
        assert!(p.covers(0..50));
        assert!(p.get(10).is_none());
        assert_eq!(p.range(0..50).count(), 0);
        let m = Matcher::substring(b"NEEDLE", Field::Value);
        assert_eq!(p.scan(0..50, &m).count(), 0);
        assert!(p.find_key(b"k10", 0..50).is_empty());
        assert_eq!(p.seek_time(0, 0..50), None);
    }
}

#[test]
fn empty_refetch_after_truncation_keeps_the_records_before_the_cut() {
    let dir = tempfile::tempdir().unwrap();
    let (_cache, part) = open(dir.path());
    append_with(&part, 0..10, plain);
    part.truncate_from(5).unwrap();
    part.append(5..10, &[]).unwrap();
    assert!(part.covers(0..10));
    assert!(part.get(7).is_none(), "diverged record must stay hidden");
    let got: Vec<i64> = part.range(0..10).map(|r| r.offset()).collect();
    assert_eq!(got, vec![0, 1, 2, 3, 4]);
    // Later data resumes normally.
    append_with(&part, 10..12, plain);
    let got: Vec<i64> = part.range(0..12).map(|r| r.offset()).collect();
    assert_eq!(got, vec![0, 1, 2, 3, 4, 10, 11]);
}

/// Replacing records in the middle of a segment must not hide the records
/// after the hole that the same segment still serves.
#[test]
fn empty_refetch_inside_a_covered_segment_refetches_instead_of_losing_records() {
    let dir = tempfile::tempdir().unwrap();
    let (_cache, part) = open(dir.path());
    append_with(&part, 0..30, plain);
    part.forget(10..20).unwrap();
    part.append(10..20, &[]).unwrap();
    assert!(part.get(15).is_none());
    // The tail after the hole is either still readable or no longer claimed.
    for o in 20..30 {
        assert_eq!(
            part.covers(o..o + 1),
            part.get(o).is_some(),
            "offset {o} is covered but unreadable"
        );
    }
    // Fetching the rest again repairs it.
    append_with(&part, 10..30, plain);
    for o in 20..30 {
        assert_eq!(part.get(o).unwrap().offset(), o);
    }
}

#[test]
fn failed_gap_repair_does_not_leave_shadowed_offsets_covered() {
    let dir = tempfile::tempdir().unwrap();
    let (_cache, part) = open(dir.path());
    append_with(&part, 0..30, plain);
    part.forget(10..20).unwrap();
    // Encoding fails after a replacement segment has been created at 10.
    let key = vec![b'x'; 65_536];
    let headers = [kaf_cache::NewHeader {
        key: &key,
        value: None,
    }];
    let mut record = NewRecord::new(10, 0, None, None);
    record.headers = &headers;
    assert!(part.append(10..20, &[record]).is_err());
    let (_cache, reader) = open(dir.path());
    assert_eq!(reader.range(0..10).count(), 10);
    assert_eq!(reader.missing(0..30), std::slice::from_ref(&(10..30)));
    append_with(&reader, 10..30, plain);
    assert_eq!(reader.range(0..30).count(), 30);
}

/// F7: a handle that mapped a segment must not keep serving it after another
/// writer replaced the segment (same base, same size).
#[test]
fn replaced_segment_is_not_served_from_the_old_map() {
    let dir = tempfile::tempdir().unwrap();
    let (cache, h1) = open(dir.path());
    let value = |tag: u8| move |o: i64| (b"k".to_vec(), vec![tag; 8], o);
    append_with(&h1, 0..3, value(b'a'));
    assert_eq!(h1.get(1).unwrap().value(), Some(&[b'a'; 8][..]));
    let h2 = cache
        .partition("c", "t", 0, Isolation::ReadUncommitted)
        .unwrap();
    h2.forget(0..i64::MAX).unwrap();
    append_with(&h2, 0..3, value(b'b'));
    assert_eq!(h1.get(1).unwrap().value(), Some(&[b'b'; 8][..]));
    let got: Vec<_> = h1.range(0..3).map(|r| r.value().unwrap()[0]).collect();
    assert_eq!(got, vec![b'b'; 3]);
}

fn multi_segment(dir: &Path) -> (PartitionCache, Vec<i64>) {
    let (cache, part) = open(dir);
    cache.set_segment_bytes(2_000);
    append_with(&part, 0..150, plain);
    let bases = seg_bases(&part);
    assert!(bases.len() >= 3, "{bases:?}");
    (part, bases)
}

fn unlink_segment(p: &PartitionCache, base: i64) {
    for ext in ["seg", "oix", "tix", "kix"] {
        let _ = std::fs::remove_file(seg_path(p, base, ext));
    }
}

/// F8: a segment that vanished after the snapshot is skipped and reported; the
/// later segments are still read.
#[test]
fn unreadable_segment_does_not_end_range_or_scan() {
    let dir = tempfile::tempdir().unwrap();
    let (writer, bases) = multi_segment(dir.path());
    drop(writer);
    let reader = RecordCache::open(dir.path(), u64::MAX)
        .unwrap()
        .partition("c", "t", 0, Isolation::ReadUncommitted)
        .unwrap();
    let it_range = reader.range(0..150);
    let m = Matcher::substring(b"NEEDLE", Field::Value);
    let it_scan = reader.scan(0..150, &m);
    unlink_segment(&reader, bases[1]);
    let lost = bases[1]..bases[2];

    let mut it = it_range;
    let got: Vec<i64> = it.by_ref().map(|r| r.offset()).collect();
    let want: Vec<i64> = (0..150).filter(|o| !lost.contains(o)).collect();
    assert_eq!(got, want);
    assert_eq!(it.unavailable(), std::slice::from_ref(&lost));

    let mut it = it_scan;
    let got: Vec<i64> = it.by_ref().collect();
    assert_eq!(got, want);
    assert_eq!(it.unavailable(), &[lost]);
}

#[test]
fn seek_time_reports_an_unreadable_segment_instead_of_a_wrong_answer() {
    let dir = tempfile::tempdir().unwrap();
    let (part, bases) = multi_segment(dir.path());
    let reader = RecordCache::open(dir.path(), u64::MAX)
        .unwrap()
        .partition("c", "t", 0, Isolation::ReadUncommitted)
        .unwrap();
    // Snapshot with the segment present (the maps are opened lazily), then
    // lose it: the answer is unknown, not "the first record of a later segment".
    assert!(reader.covers(0..150));
    unlink_segment(&part, bases[0]);
    assert_eq!(reader.try_seek_time(300, 0..150), Err(0..bases[1]));
    assert_eq!(reader.seek_time(300, 0..150), None);
}

fn truncate_seg(p: &PartitionCache, cut_back: u64) -> Vec<u8> {
    let path = seg_path(p, 0, "seg");
    let full = std::fs::read(&path).unwrap();
    let f = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    f.set_len(full.len() as u64 - cut_back).unwrap();
    full
}

fn restore_seg(p: &PartitionCache, full: &[u8], cut_back: usize) {
    let path = seg_path(p, 0, "seg");
    let mut f = std::fs::OpenOptions::new().append(true).open(path).unwrap();
    f.write_all(&full[full.len() - cut_back..]).unwrap();
}

fn torn_tail_case(matcher: &Matcher, cut_back: u64) {
    let dir = tempfile::tempdir().unwrap();
    let (cache, part) = open(dir.path());
    append_with(&part, 0..20, plain);
    drop(part);
    let reader = cache
        .partition("c", "t", 0, Isolation::ReadUncommitted)
        .unwrap();
    // The map is made while the last frame is only partly there.
    let full = truncate_seg(&reader, cut_back);
    let mut it = reader.scan(0..20, matcher);
    let first: Vec<i64> = it.by_ref().take(19).collect();
    assert_eq!(first, (0..19).collect::<Vec<_>>());
    // The writer finishes the frame; the scan resumes at the frame boundary.
    restore_seg(&reader, &full, cut_back as usize);
    // Another cursor has already refreshed the shared maps. The scan still
    // owns the shorter mapping and must advance to the new one.
    assert!(reader.get(19).is_some());
    let rest: Vec<i64> = it.by_ref().collect();
    assert_eq!(rest, vec![19], "cut_back {cut_back}");
    assert!(it.unavailable().is_empty());
}

/// F9: a map that ends inside a frame must not end or misalign the scan.
#[test]
fn scan_resumes_at_the_last_frame_boundary_when_a_torn_map_grows() {
    let regex = Matcher::regex(regex::bytes::Regex::new("NEEDLE").unwrap(), Field::Value);
    for cut_back in [3, 12] {
        torn_tail_case(&Matcher::substring(b"NEEDLE", Field::Value), cut_back);
        torn_tail_case(&regex, cut_back);
        torn_tail_case(
            &Matcher::predicate(|f| f.value().is_some_and(|v| v.ends_with(b"NEEDLE"))),
            cut_back,
        );
    }
}

#[test]
fn torn_tail_that_never_completes_is_reported_unavailable() {
    // Also leave just the first byte of a frame, before even its offset.
    let (key, value, ts) = plain(19);
    let len = NewRecord::new(19, ts, Some(&key), Some(&value))
        .encode(&mut Vec::new())
        .unwrap() as u64;
    for cut_back in [3, 12, len - 1] {
        let dir = tempfile::tempdir().unwrap();
        let (cache, part) = open(dir.path());
        append_with(&part, 0..20, plain);
        drop(part);
        let reader = cache
            .partition("c", "t", 0, Isolation::ReadUncommitted)
            .unwrap();
        truncate_seg(&reader, cut_back);
        let mut it = reader.range(0..20);
        let got: Vec<i64> = it.by_ref().map(|r| r.offset()).collect();
        assert_eq!(got, (0..19).collect::<Vec<_>>());
        assert_eq!(it.unavailable(), std::slice::from_ref(&(19..20)));
        let m = Matcher::substring(b"NEEDLE", Field::Value);
        let mut it = reader.scan(0..20, &m);
        let got: Vec<i64> = it.by_ref().collect();
        assert_eq!(got, (0..19).collect::<Vec<_>>());
        assert_eq!(it.unavailable(), std::slice::from_ref(&(19..20)));
    }
}

/// `try_find_key` must report what it could not read instead of dropping it.
#[test]
fn try_find_key_reports_unreadable_records() {
    for cut_back in [3, 12] {
        let dir = tempfile::tempdir().unwrap();
        let (cache, part) = open(dir.path());
        append_with(&part, 0..20, plain);
        drop(part);
        let reader = cache
            .partition("c", "t", 0, Isolation::ReadUncommitted)
            .unwrap();
        truncate_seg(&reader, cut_back);
        let k = reader.try_find_key(b"k5", 0..20);
        assert_eq!((k.offsets, k.unavailable), (vec![5], vec![]));
        let k = reader.try_find_key(b"k19", 0..20);
        assert!(k.offsets.is_empty());
        assert_eq!(k.unavailable, std::slice::from_ref(&(19..20)));
        assert!(reader.find_key(b"k19", 0..20).is_empty());
    }
}

#[test]
fn lost_data_file_before_reopen_is_not_a_known_empty_range() {
    let dir = tempfile::tempdir().unwrap();
    let (writer, bases) = multi_segment(dir.path());
    let path = seg_path(&writer, bases[1], "seg");
    drop(writer);
    std::fs::remove_file(path).unwrap();
    let (_cache, reader) = open(dir.path());
    let mut it = reader.range(0..150);
    let lost = bases[1]..bases[2];
    let got: Vec<_> = it.by_ref().map(|r| r.offset()).collect();
    assert_eq!(
        got,
        (0..150).filter(|o| !lost.contains(o)).collect::<Vec<_>>()
    );
    assert_eq!(it.unavailable(), std::slice::from_ref(&lost));
    // Even an empty response repairs the orphaned indexes once and for all.
    reader.forget(lost.clone()).unwrap();
    reader.append(lost.clone(), &[]).unwrap();
    let mut repaired = reader.range(lost);
    assert_eq!(repaired.by_ref().count(), 0);
    assert!(repaired.unavailable().is_empty());
}

#[test]
fn losing_coverage_between_planning_and_read_is_reported() {
    let dir = tempfile::tempdir().unwrap();
    let (_cache, part) = open(dir.path());
    append_with(&part, 0..50, plain);
    assert!(part.covers(0..50));
    part.forget(10..20).unwrap();
    let gap = 10..20;
    let mut records = part.range(0..50);
    assert_eq!(records.by_ref().count(), 40);
    assert_eq!(records.unavailable(), std::slice::from_ref(&gap));
    let mut scan = part.scan(0..50, &Matcher::substring(b"NEEDLE", Field::Value));
    assert_eq!(scan.by_ref().count(), 40);
    assert_eq!(scan.unavailable(), std::slice::from_ref(&gap));
    let by_key = part.try_find_key(b"k16", 0..50);
    assert_eq!(by_key.unavailable, std::slice::from_ref(&gap));
    assert_eq!(part.try_seek_time(160, 0..50), Err(gap));
}

/// A segment whose data file lost what the indexes point at is unavailable,
/// not an empty segment.
#[test]
fn emptied_data_file_is_unavailable_not_empty() {
    let dir = tempfile::tempdir().unwrap();
    let (cache, part) = open(dir.path());
    append_with(&part, 0..20, plain);
    drop(part);
    let reader = cache
        .partition("c", "t", 0, Isolation::ReadUncommitted)
        .unwrap();
    truncate_seg(
        &reader,
        std::fs::metadata(seg_path(&reader, 0, "seg"))
            .unwrap()
            .len(),
    );
    let mut it = reader.range(0..20);
    assert_eq!(it.by_ref().count(), 0);
    assert_eq!(it.unavailable(), std::slice::from_ref(&(0..20)));
    let m = Matcher::substring(b"NEEDLE", Field::Value);
    let mut it = reader.scan(0..20, &m);
    assert_eq!(it.by_ref().count(), 0);
    assert_eq!(it.unavailable(), std::slice::from_ref(&(0..20)));
    assert_eq!(
        reader.try_find_key(b"k1", 0..20).unavailable,
        std::slice::from_ref(&(0..20))
    );
    assert_eq!(reader.try_seek_time(0, 0..20), Err(0..20));
}

/// A map that ends early and cannot be refreshed must not pass for the whole
/// segment.
#[cfg(unix)]
#[test]
fn failed_remap_is_reported_unavailable() {
    let dir = tempfile::tempdir().unwrap();
    let (cache, part) = open(dir.path());
    append_with(&part, 0..20, plain);
    drop(part);
    let reader = cache
        .partition("c", "t", 0, Isolation::ReadUncommitted)
        .unwrap();
    let kix = seg_path(&reader, 0, "kix");
    // Cut at a frame boundary, so the first map looks like a whole segment.
    let path = seg_path(&reader, 0, "seg");
    let full = std::fs::read(&path).unwrap();
    let mut boundary = 0;
    for _ in 0..15 {
        boundary += kaf_cache::FrameView::parse(&full, boundary)
            .unwrap()
            .frame_len();
    }
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(boundary as u64)
        .unwrap();
    let mut it = reader.range(0..20);
    let first: Vec<i64> = it.by_ref().take(15).map(|r| r.offset()).collect();
    assert_eq!(first, (0..15).collect::<Vec<_>>());
    // The writer finishes, but the remap cannot open the key index.
    let mut f = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    f.write_all(&full[boundary..]).unwrap();
    // A symlink loop makes opening the index fail even in a root container.
    std::fs::remove_file(&kix).unwrap();
    std::os::unix::fs::symlink(&kix, &kix).unwrap();
    let rest = it.by_ref().count();
    assert_eq!(rest, 0);
    assert_eq!(it.unavailable(), std::slice::from_ref(&(15..20)));
}
