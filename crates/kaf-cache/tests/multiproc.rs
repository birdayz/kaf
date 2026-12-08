//! Multi-process safety and crash safety (RFC 0010 "Concurrency", "Testing").
//!
//! The test binary re-executes itself: `child_entry` is a no-op unless
//! `KAF_CACHE_ROLE` is set, in which case it plays a writer or reader.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use kaf_cache::{Isolation, NewRecord, PartitionCache, RecordCache};

const TOTAL: i64 = 20_000;

fn value_of(o: i64) -> Vec<u8> {
    let mut v = format!("value-{o}-").into_bytes();
    v.resize(30 + (o % 50) as usize, b'x');
    v
}

fn key_of(o: i64) -> Vec<u8> {
    format!("k{}", o % 17).into_bytes()
}

fn open(dir: &Path) -> PartitionCache {
    let cache = RecordCache::open(dir, u64::MAX).unwrap();
    cache.set_segment_bytes(60_000);
    cache
        .partition("cluster", "topic", 0, Isolation::ReadUncommitted)
        .unwrap()
}

fn fetch_into(p: &PartitionCache, a: i64, b: i64) {
    let vals: Vec<(Vec<u8>, Vec<u8>)> = (a..b)
        .filter(|o| o % 11 != 3) // gaps
        .map(|o| (key_of(o), value_of(o)))
        .collect();
    let recs: Vec<NewRecord<'_>> = (a..b)
        .filter(|o| o % 11 != 3)
        .zip(&vals)
        .map(|(o, (k, v))| NewRecord::new(o, o * 10, Some(k), Some(v)))
        .collect();
    p.append(a..b, &recs).unwrap();
}

/// Everything the cache says is covered must be exactly the deterministic log.
fn verify(p: &PartitionCache) -> i64 {
    let mut checked = 0;
    for r in p.range(0..TOTAL) {
        let o = r.offset();
        assert_ne!(o % 11, 3, "gap offset {o} returned");
        assert_eq!(r.value(), Some(&value_of(o)[..]), "value at {o}");
        assert_eq!(r.key(), Some(&key_of(o)[..]), "key at {o}");
        assert_eq!(r.timestamp(), o * 10);
        checked += 1;
    }
    for e in p.extents().iter() {
        for o in e.start..e.end {
            let got = p.get(o);
            if o % 11 == 3 {
                assert!(got.is_none(), "offset {o}");
            } else {
                assert!(got.is_some(), "offset {o} covered but missing");
            }
        }
    }
    checked
}

fn spawn(role: &str, dir: &Path, seed: u64) -> Child {
    Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "child_entry", "--nocapture", "--test-threads=1"])
        .env("KAF_CACHE_ROLE", role)
        .env("KAF_CACHE_DIR", dir)
        .env("KAF_CACHE_SEED", seed.to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .unwrap()
}

#[test]
fn child_entry() {
    let Ok(role) = std::env::var("KAF_CACHE_ROLE") else {
        return;
    };
    let dir = std::env::var("KAF_CACHE_DIR").unwrap();
    let seed: u64 = std::env::var("KAF_CACHE_SEED").unwrap().parse().unwrap();
    let p = open(Path::new(&dir));
    let mut rng = fastrand::Rng::with_seed(seed);
    let deadline = Instant::now() + Duration::from_secs(3);
    match role.as_str() {
        // Writes random chunks until killed or the deadline.
        "writer" | "crasher" => loop {
            let a = rng.i64(0..TOTAL - 1);
            let b = (a + rng.i64(1..600)).min(TOTAL);
            fetch_into(&p, a, b);
            if role == "writer" && Instant::now() > deadline {
                break;
            }
        },
        "reader" => {
            while Instant::now() < deadline {
                let a = rng.i64(0..TOTAL);
                let b = (a + rng.i64(1..2000)).min(TOTAL);
                for r in p.range(a..b) {
                    let o = r.offset();
                    assert_eq!(r.value(), Some(&value_of(o)[..]), "reader: value at {o}");
                }
                let o = rng.i64(0..TOTAL);
                if let Some(r) = p.get(o) {
                    assert_eq!(r.key(), Some(&key_of(o)[..]));
                }
                let k = format!("k{}", rng.i64(0..17));
                for o in p.find_key(k.as_bytes(), 0..TOTAL) {
                    assert_eq!(key_of(o), k.as_bytes());
                }
            }
        }
        other => panic!("unknown role {other}"),
    }
}

#[test]
fn concurrent_writers_and_readers_in_separate_processes() {
    let dir = tempfile::tempdir().unwrap();
    let mut kids: Vec<Child> = (0..3).map(|i| spawn("writer", dir.path(), i)).collect();
    kids.extend((10..12).map(|i| spawn("reader", dir.path(), i)));
    for mut k in kids {
        assert!(k.wait().unwrap().success());
    }
    let p = open(dir.path());
    let n = verify(&p);
    assert!(n > 1000, "only {n} records written");
    // No record was stored twice: the sum over segments equals the cover.
    let covered: i64 = p.extents().covered_offsets();
    let expected_records = (0..TOTAL)
        .filter(|o| p.covers(*o..*o + 1) && o % 11 != 3)
        .count() as i64;
    assert_eq!(n, expected_records);
    assert!(covered >= n);
}

#[test]
fn killed_writers_never_leave_corrupt_reads() {
    let dir = tempfile::tempdir().unwrap();
    let mut rng = fastrand::Rng::with_seed(5);
    for round in 0..8 {
        let mut crasher = spawn("crasher", dir.path(), 100 + round);
        std::thread::sleep(Duration::from_millis(rng.u64(30..400)));
        crasher.kill().unwrap();
        crasher.wait().unwrap();
        let p = open(dir.path());
        verify(&p);
        // A healthy writer continues on top of whatever the crash left.
        fetch_into(&p, (round as i64) * 100, (round as i64) * 100 + 500);
        verify(&p);
    }
    // Finally fill everything and check the whole log.
    let p = open(dir.path());
    for a in (0..TOTAL).step_by(1000) {
        fetch_into(&p, a, (a + 1000).min(TOTAL));
    }
    assert!(p.covers(0..TOTAL));
    assert_eq!(
        verify(&p),
        (0..TOTAL).filter(|o| o % 11 != 3).count() as i64
    );
}
