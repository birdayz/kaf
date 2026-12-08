//! Randomized model tests: the cache must agree with a plain in-memory log.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::collections::BTreeMap;
use std::ops::Range;

use kaf_cache::{Field, Isolation, Matcher, NewHeader, NewRecord, RecordCache};

#[derive(Clone, Debug, PartialEq)]
struct Rec {
    offset: i64,
    ts: i64,
    epoch: i32,
    key: Option<Vec<u8>>,
    value: Option<Vec<u8>>,
    headers: Vec<(Vec<u8>, Option<Vec<u8>>)>,
}

/// A deterministic "broker log": offsets 0..n with random gaps.
fn make_log(rng: &mut fastrand::Rng, n: i64) -> BTreeMap<i64, Rec> {
    let mut log = BTreeMap::new();
    let mut ts = 1_000_000;
    for offset in 0..n {
        if rng.u8(..) < 25 {
            continue; // compacted away
        }
        ts += rng.i64(-50..200); // not monotone
        let key = (rng.u8(..) >= 20).then(|| format!("key-{}", rng.u32(..40)).into_bytes());
        let value = (rng.u8(..) >= 10).then(|| {
            let len = rng.usize(0..200);
            let mut v: Vec<u8> = (0..len).map(|_| b'a' + rng.u8(..6)).collect();
            if rng.u8(..) < 30 {
                v.extend_from_slice(b"NEEDLE");
            }
            v
        });
        let headers = (0..rng.usize(0..3))
            .map(|i| {
                (
                    format!("h{i}").into_bytes(),
                    rng.bool().then(|| vec![1, 2, 3]),
                )
            })
            .collect();
        log.insert(
            offset,
            Rec {
                offset,
                ts,
                epoch: i32::try_from(offset / 97).unwrap(),
                key,
                value,
                headers,
            },
        );
    }
    log
}

fn append(part: &kaf_cache::PartitionCache, log: &BTreeMap<i64, Rec>, range: Range<i64>) {
    let recs: Vec<&Rec> = log.range(range.clone()).map(|(_, r)| r).collect();
    let headers: Vec<Vec<NewHeader<'_>>> = recs
        .iter()
        .map(|r| {
            r.headers
                .iter()
                .map(|(k, v)| NewHeader {
                    key: k,
                    value: v.as_deref(),
                })
                .collect()
        })
        .collect();
    let new: Vec<NewRecord<'_>> = recs
        .iter()
        .zip(&headers)
        .map(|(r, h)| NewRecord {
            offset: r.offset,
            timestamp: r.ts,
            timestamp_kind: Default::default(),
            leader_epoch: r.epoch,
            producer_id: -1,
            flags: 0,
            key: r.key.as_deref(),
            value: r.value.as_deref(),
            headers: h,
        })
        .collect();
    part.append(range, &new).unwrap();
}

fn check_record(got: &kaf_cache::RecordRef, want: &Rec) {
    let v = got.view();
    assert_eq!(v.offset(), want.offset);
    assert_eq!(v.timestamp(), want.ts);
    assert_eq!(v.leader_epoch(), want.epoch);
    assert_eq!(v.key(), want.key.as_deref());
    assert_eq!(v.value(), want.value.as_deref());
    let hs: Vec<_> = v
        .headers()
        .map(|h| (h.key.to_vec(), h.value.map(<[u8]>::to_vec)))
        .collect();
    assert_eq!(hs, want.headers);
}

#[test]
fn random_appends_agree_with_the_model() {
    let regex = regex::bytes::Regex::new("a{3}NEEDLE").unwrap();
    for seed in 0..12 {
        let mut rng = fastrand::Rng::with_seed(seed);
        let dir = tempfile::tempdir().unwrap();
        let cache = RecordCache::open(dir.path(), u64::MAX).unwrap();
        // Tiny segments so rolling, sealing and hole filling are exercised.
        cache.set_segment_bytes(2_000 + rng.u64(..8_000));
        let n = 1500;
        let log = make_log(&mut rng, n);
        let part = cache
            .partition("cluster", "topic", 0, Isolation::ReadUncommitted)
            .unwrap();
        let mut covered = vec![false; n as usize];
        for _ in 0..40 {
            let a = rng.i64(0..n);
            let b = (a + rng.i64(1..400)).min(n);
            append(&part, &log, a..b);
            covered[a as usize..b as usize].fill(true);
        }
        // Reopen through a fresh handle: everything must come from disk.
        let part = cache
            .partition("cluster", "topic", 0, Isolation::ReadUncommitted)
            .unwrap();
        for off in 0..n {
            let got = part.get(off);
            let want = log.get(&off).filter(|_| covered[off as usize]);
            match (got, want) {
                (Some(g), Some(w)) => check_record(&g, w),
                (None, None) => {}
                (g, w) => panic!(
                    "seed {seed} offset {off}: got {:?} want {:?}",
                    g.map(|g| g.offset()),
                    w
                ),
            }
            assert_eq!(part.covers(off..off + 1), covered[off as usize]);
        }
        // range() over random windows.
        for _ in 0..20 {
            let a = rng.i64(0..n);
            let b = rng.i64(a..=n);
            let got: Vec<i64> = part.range(a..b).map(|r| r.offset()).collect();
            let want: Vec<i64> = log
                .range(a..b)
                .filter(|(o, _)| covered[**o as usize])
                .map(|(o, _)| *o)
                .collect();
            assert_eq!(got, want, "seed {seed} range {a}..{b}");
        }
        // missing() is the complement of the coverage.
        let missing: i64 = part.missing(0..n).iter().map(|r| r.end - r.start).sum();
        assert_eq!(missing, covered.iter().filter(|c| !**c).count() as i64);
        // Key lookups.
        for k in 0..40u32 {
            let key = format!("key-{k}");
            let got = part.find_key(key.as_bytes(), 0..n);
            let want: Vec<i64> = log
                .values()
                .filter(|r| covered[r.offset as usize] && r.key.as_deref() == Some(key.as_bytes()))
                .map(|r| r.offset)
                .collect();
            assert_eq!(got, want, "seed {seed} key {key}");
        }
        // Value search with the memmem prefilter and a generic predicate.
        let m = Matcher::substring(b"NEEDLE", Field::Value);
        let got: Vec<i64> = part.scan(0..n, &m).collect();
        let want: Vec<i64> = log
            .values()
            .filter(|r| {
                covered[r.offset as usize]
                    && r.value
                        .as_ref()
                        .is_some_and(|v| v.windows(6).any(|w| w == b"NEEDLE"))
            })
            .map(|r| r.offset)
            .collect();
        assert_eq!(got, want, "seed {seed} scan");
        let re = Matcher::regex(regex.clone(), Field::Value);
        let got: Vec<i64> = part.scan(0..n, &re).collect();
        let want: Vec<i64> = log
            .values()
            .filter(|r| {
                covered[r.offset as usize]
                    && r.value
                        .as_ref()
                        .is_some_and(|v| v.windows(9).any(|w| w == b"aaaNEEDLE"))
            })
            .map(|r| r.offset)
            .collect();
        assert_eq!(got, want, "seed {seed} regex scan");
        // Timestamp seek inside a fully covered prefix, if any.
        let covered_prefix = covered.iter().take_while(|c| **c).count() as i64;
        if covered_prefix > 10 {
            for _ in 0..20 {
                let ts = rng.i64(900_000..1_200_000);
                let got = part.seek_time(ts, 0..covered_prefix);
                let want = log
                    .range(0..covered_prefix)
                    .find(|(_, r)| r.ts >= ts)
                    .map(|(o, _)| *o);
                assert_eq!(got, want, "seed {seed} ts {ts}");
            }
        }
    }
}

#[test]
fn epochs_are_recorded_and_forgetting_a_tail_works() {
    let dir = tempfile::tempdir().unwrap();
    let cache = RecordCache::open(dir.path(), u64::MAX).unwrap();
    let mut rng = fastrand::Rng::with_seed(1);
    let log = make_log(&mut rng, 400);
    let part = cache
        .partition("c", "t", 3, Isolation::ReadUncommitted)
        .unwrap();
    append(&part, &log, 0..400);
    let newest = part.newest_epoch().unwrap();
    assert_eq!(newest.epoch, 4);
    assert_eq!(newest.cached_end, 400);
    part.truncate_from(250).unwrap();
    assert!(part.covers(0..250));
    assert!(!part.covers(250..251));
    assert!(part.get(300).is_none());
    // Re-fetching the truncated tail (with different data) replaces it.
    let other = make_log(&mut fastrand::Rng::with_seed(99), 400);
    append(&part, &other, 250..400);
    for off in 250..400 {
        match other.get(&off) {
            Some(rec) => check_record(&part.get(off).unwrap(), rec),
            None => assert!(part.get(off).is_none(), "stale record at {off}"),
        }
    }
    for (off, rec) in log.range(0..250) {
        check_record(&part.get(*off).unwrap(), rec);
    }
}

#[test]
fn read_committed_is_a_separate_store() {
    let dir = tempfile::tempdir().unwrap();
    let cache = RecordCache::open(dir.path(), u64::MAX).unwrap();
    let a = cache
        .partition("c", "t", 0, Isolation::ReadUncommitted)
        .unwrap();
    let b = cache
        .partition("c", "t", 0, Isolation::ReadCommitted)
        .unwrap();
    a.append(
        0..2,
        &[
            NewRecord::new(0, 1, None, Some(b"x")),
            NewRecord::new(1, 2, None, Some(b"y")),
        ],
    )
    .unwrap();
    assert!(a.covers(0..2));
    assert!(!b.covers(0..1));
    b.append(0..2, &[NewRecord::new(1, 2, None, Some(b"y"))])
        .unwrap();
    assert!(b.get(0).is_none());
    assert_eq!(b.get(1).unwrap().value(), Some(&b"y"[..]));
}

#[test]
fn invalid_appends_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let cache = RecordCache::open(dir.path(), u64::MAX).unwrap();
    let p = cache
        .partition("c", "t", 0, Isolation::ReadUncommitted)
        .unwrap();
    let r = |o| NewRecord::new(o, 0, None, None);
    assert!(p.append(0..5, &[r(3), r(2)]).is_err());
    assert!(p.append(0..5, &[r(5)]).is_err());
    assert!(p.append(5..5, &[]).is_ok());
    assert!(!p.covers(0..1));
}
