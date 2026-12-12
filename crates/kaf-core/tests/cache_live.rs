//! The record cache against a real broker (RFC 0010 "Testing"): read-through,
//! windows, search, topic recreation, DeleteRecords, transactions, simulated
//! truncation, compaction. Skipped unless `KAF_TEST_BROKERS` is set.
//!
//! Topic IDs are required: the cache is keyed by them. Matrix rows whose broker
//! has none (Kafka 2.x, Redpanda 23.x) set `KAF_TEST_NO_TOPIC_IDS=1`
//! (scripts/ci/broker.sh); there the tests check the pass-through fallback
//! instead: nothing is cached, everything comes from the broker, and the
//! results equal a plain read. A broker without IDs and without the variable
//! (or the reverse) fails the test.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use kaf_cache::{Isolation, RecordCache};
use kaf_core::cache::{
    CachedTopic, Direction, Field, MergeCursor, SearchEvent, SearchPattern, SearchSpec, ViewMode,
    ViewWindow, cached_consume, cached_ranges,
};
use kaf_core::client::produce::{ProduceRecord, ProducerOptions};
use kaf_core::client::records::{ConsumeOptions, ConsumedRecord, StartOffset};
use kaf_core::client::{Bytes, Client, NewTopicSpec};
use kaf_core::config::Config;
use kaf_core::profile::{Overrides, Profile};

fn brokers() -> Option<String> {
    match std::env::var("KAF_TEST_BROKERS") {
        Ok(b) if !b.is_empty() => Some(b),
        _ => {
            eprintln!("KAF_TEST_BROKERS not set; skipping broker test");
            None
        }
    }
}

async fn client(b: String) -> Arc<Client> {
    let profile = Profile::select(
        &Config::default(),
        &Overrides {
            brokers: Some(vec![b]),
            ..Overrides::default()
        },
    )
    .expect("profile");
    Arc::new(
        Client::connect(&profile.connect_spec().expect("spec"))
            .await
            .expect("connect"),
    )
}

async fn create(c: &Client, name: &str, partitions: i32, configs: Vec<(String, String)>) {
    c.create_topic(
        &NewTopicSpec {
            name: name.to_string(),
            partitions,
            replication_factor: -1,
            configs,
        },
        false,
    )
    .await
    .expect("create topic");
}

async fn produce(c: &Client, topic: &str, n: usize, tag: &str) {
    let producer = c
        .producer(&ProducerOptions::default())
        .await
        .expect("producer");
    let mut pending = Vec::new();
    for i in 0..n {
        let r = ProduceRecord {
            key: Some(Bytes::from(format!("k{}", i % 25))),
            value: Some(Bytes::from(format!(
                "{tag}-{i}-{}",
                if i % 100 == 7 { "NEEDLE" } else { "plain" }
            ))),
            timestamp: Some(1_700_000_000_000 + i as i64 * 10),
            ..ProduceRecord::default()
        };
        pending.push(producer.enqueue(topic, r).await.expect("enqueue"));
    }
    for p in pending {
        p.await.expect("delivered");
    }
    producer.close().await.expect("close");
}

async fn drain(mut s: kaf_core::cache::RecordSource) -> Vec<ConsumedRecord> {
    let mut out = Vec::new();
    while let Some(b) = s.next_batch().await.expect("batch") {
        out.extend(b);
    }
    s.close().await.expect("close");
    out.sort_by_key(|r| (r.partition, r.offset));
    out
}

type Brief = (i32, i64, i64, Option<Bytes>, Option<Bytes>);

fn brief(rs: &[ConsumedRecord]) -> Vec<Brief> {
    rs.iter()
        .map(|r| {
            (
                r.partition,
                r.offset,
                r.timestamp,
                r.key.clone(),
                r.value.clone(),
            )
        })
        .collect()
}

fn opts(topic: &str) -> ConsumeOptions {
    ConsumeOptions {
        topic: topic.to_string(),
        partitions: None,
        start: StartOffset::Earliest,
        follow: false,
        read_committed: false,
    }
}

/// Whether `topic` has a topic ID (the cache is active) or the matrix row
/// declared that the broker has none (`KAF_TEST_NO_TOPIC_IDS`). Anything
/// else fails: a missing ID must not silently turn the cache tests off.
async fn has_topic_ids(c: &Client, topic: &str) -> bool {
    let ident = c.topic_identity(topic).await.expect("topic identity");
    let declared_none = std::env::var_os("KAF_TEST_NO_TOPIC_IDS").is_some();
    match (ident.topic_id.is_some(), declared_none) {
        (true, false) => true,
        (false, true) => false,
        (false, false) => panic!(
            "the broker gave {topic} no topic ID; set KAF_TEST_NO_TOPIC_IDS=1 only for \
             brokers that have none (Kafka < 2.8, Redpanda 23.x)"
        ),
        (true, true) => panic!(
            "KAF_TEST_NO_TOPIC_IDS is set but the broker gave {topic} a topic ID; \
             the full cache tests must run on this broker"
        ),
    }
}

/// Nothing of a topic without an ID may reach the disk.
fn assert_cache_untouched(root: &std::path::Path) {
    let mut files = Vec::new();
    seg_files(root, &mut files);
    extents_files(root, &mut files);
    assert!(
        files.is_empty(),
        "topics without IDs are never cached, found {files:?}"
    );
}

fn extents_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
    for e in std::fs::read_dir(dir).expect("read_dir") {
        let p = e.expect("entry").path();
        if p.is_dir() {
            extents_files(&p, out);
        } else if p.file_name().is_some_and(|n| n == "extents.idx") {
            out.push(p);
        }
    }
}

/// A topic without ID is read straight from the broker: it has fetched, and it
/// served nothing from the cache.
fn assert_from_broker(ct: &CachedTopic, min_fetched_records: u64) {
    assert!(!ct.is_cached(), "no topic ID: the cache must stay off");
    let s = ct.stats().snapshot();
    assert!(s.broker_fetches > 0, "{s:?}");
    assert_eq!(s.cached_records, 0, "{s:?}");
    assert!(s.fetched_records >= min_fetched_records, "{s:?}");
}

/// Redpanda before 23.2 has no DeleteRecords; anything else must work.
async fn delete_records_supported(c: &Client, topic: &str, before: i64) -> bool {
    let unsupported = |e: &str| e.contains("does not support the DeleteRecords API");
    match c.delete_records(topic, &[(0, before)]).await {
        Ok(results) => {
            for (_, r) in results {
                match r {
                    Ok(_) => {}
                    Err(e) if unsupported(&e.to_string()) => return false,
                    Err(e) => panic!("delete records: {e}"),
                }
            }
            true
        }
        Err(e) if unsupported(&e.to_string()) => false,
        Err(e) => panic!("delete records: {e}"),
    }
}

/// Deletes `topic` and creates it again (deletion is asynchronous).
async fn recreate_topic(c: &Client, topic: &str) {
    c.delete_topics(std::slice::from_ref(&topic.to_string()))
        .await
        .expect("delete");
    // Retry TOPIC_ALREADY_EXISTS (36), not unrelated failures.
    let spec = NewTopicSpec {
        name: topic.to_string(),
        partitions: 1,
        replication_factor: -1,
        configs: vec![],
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        match c.create_topic(&spec, false).await {
            Ok(()) => break,
            Err(e) if e.kafka_code() == Some(36) && std::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
            Err(e) => panic!("recreate topic: {e}"),
        }
    }
}

/// `consume_through_the_cache...` on a broker without topic IDs.
async fn consume_without_topic_ids(
    c: &Arc<Client>,
    topic: &str,
    cache: &RecordCache,
    root: &std::path::Path,
    plain: &[ConsumedRecord],
) {
    let src = cached_consume(c, Some(cache.clone()), &opts(topic))
        .await
        .expect("consume");
    assert!(!src.is_cached(), "no topic ID: plain stream");
    assert_eq!(src.source(), "broker");
    assert_eq!(brief(&drain(src).await), brief(plain));

    let ct = CachedTopic::open(c.clone(), Some(cache.clone()), topic, false)
        .await
        .expect("topic");
    let bounds = ct.offsets().await.expect("offsets");
    for round in 1..=2u64 {
        for b in &bounds {
            let recs = ct.read(b.partition, b.low..b.high, b).await.expect("read");
            let want: Vec<ConsumedRecord> = plain
                .iter()
                .filter(|r| r.partition == b.partition)
                .cloned()
                .collect();
            assert_eq!(brief(&recs), brief(&want), "partition {}", b.partition);
        }
        // The second round is not served from a cache either.
        assert_from_broker(&ct, round * plain.len() as u64);
    }
    assert!(ct.stats().snapshot().broker_fetches >= 2 * bounds.len() as u64);

    // group-peek style ranges equal a plain ranged read.
    let wanted = vec![(1, 10, 50), (2, 0, 5)];
    let src = cached_ranges(c, Some(cache.clone()), topic, &wanted, false)
        .await
        .expect("ranges");
    assert!(!src.is_cached());
    let a = drain(src).await;
    let mut p = c
        .consume_ranges(topic, &wanted, false)
        .await
        .expect("plain ranges");
    let mut b = Vec::new();
    while let Some(x) = p.next_batch().await.expect("b") {
        b.extend(x);
    }
    b.sort_by_key(|r| (r.partition, r.offset));
    assert_eq!(brief(&a), brief(&b));
    assert_eq!(a.len(), 45);
    assert_cache_untouched(root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consume_through_the_cache_matches_the_broker_cold_and_warm() {
    let Some(b) = brokers() else { return };
    let cleanup = kaf_testkit::Cleanup::new(&b);
    let c = client(b).await;
    let topic = cleanup.topic(kaf_testkit::unique("records-it-cache-consume"));
    create(&c, &topic, 3, vec![]).await;
    produce(&c, &topic, 3000, "v").await;
    let ids = has_topic_ids(&c, &topic).await;
    let dir = tempfile::tempdir().expect("tmp");
    let cache = RecordCache::open(dir.path(), u64::MAX).expect("cache");

    let plain = {
        let mut s = c.consume(&opts(&topic)).await.expect("consume");
        let mut out = Vec::new();
        while let Some(b) = s.next_batch().await.expect("batch") {
            out.extend(b);
        }
        out.sort_by_key(|r| (r.partition, r.offset));
        out
    };
    assert_eq!(plain.len(), 3000);
    if !ids {
        consume_without_topic_ids(&c, &topic, &cache, dir.path(), &plain).await;
        return;
    }

    let src = cached_consume(&c, Some(cache.clone()), &opts(&topic))
        .await
        .expect("cold");
    assert!(src.is_cached());
    let cold = drain(src).await;

    assert_eq!(brief(&cold), brief(&plain), "cold read equals the broker");

    // Warm: no broker traffic for the data. Prove it by stats of a CachedTopic.
    let ct = CachedTopic::open(c.clone(), Some(cache.clone()), &topic, false)
        .await
        .expect("topic");
    let bounds = ct.offsets().await.expect("offsets");
    let before = ct.stats().snapshot();
    for b in &bounds {
        let recs = ct.read(b.partition, b.low..b.high, b).await.expect("read");
        assert_eq!(recs.len() as i64, b.high - b.low);
    }
    let after = ct.stats().snapshot();
    assert_eq!(
        after.broker_fetches, before.broker_fetches,
        "served from cache"
    );
    assert_eq!(after.cached_records, 3000);
    let warm = drain(
        cached_consume(&c, Some(cache.clone()), &opts(&topic))
            .await
            .expect("warm"),
    )
    .await;
    assert_eq!(brief(&warm), brief(&plain), "warm read equals the broker");
    // group-peek style ranges.
    let wanted = vec![(1, 10, 50), (2, 0, 5)];
    let a = drain(
        cached_ranges(&c, Some(cache.clone()), &topic, &wanted, false)
            .await
            .expect("ranges"),
    )
    .await;
    let mut p = c
        .consume_ranges(&topic, &wanted, false)
        .await
        .expect("plain ranges");
    let mut b = Vec::new();
    while let Some(x) = p.next_batch().await.expect("b") {
        b.extend(x);
    }
    b.sort_by_key(|r| (r.partition, r.offset));
    assert_eq!(brief(&a), brief(&b));
    // Key lookups through the key index equal a filtered plain read.
    let want: Vec<_> = plain
        .iter()
        .filter(|r| r.key.as_deref() == Some(&b"k7"[..]))
        .cloned()
        .collect();
    let got = drain(
        cached_consume(&c, Some(cache.clone()), &opts(&topic))
            .await
            .expect("k")
            .with_key(b"k7"),
    )
    .await;
    assert_eq!(brief(&got), brief(&want));
    assert_eq!(want.len(), 120);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn windows_merge_by_time_and_search_finds_everything() {
    let Some(b) = brokers() else { return };
    let cleanup = kaf_testkit::Cleanup::new(&b);
    let c = client(b).await;
    let topic = cleanup.topic(kaf_testkit::unique("records-it-cache-window"));
    create(&c, &topic, 3, vec![]).await;
    produce(&c, &topic, 1500, "w").await;
    let ids = has_topic_ids(&c, &topic).await;
    let dir = tempfile::tempdir().expect("tmp");
    let cache = RecordCache::open(dir.path(), u64::MAX).expect("cache");
    let ct = Arc::new(
        CachedTopic::open(c.clone(), Some(cache), &topic, false)
            .await
            .expect("topic"),
    );
    assert_eq!(ct.is_cached(), ids);
    let bounds = ct.offsets().await.expect("offsets");

    // Forward then backward over the merged view returns the same records.
    let start = MergeCursor::at_start(&bounds);
    let (first, cur) = ct.merged_forward(&start, 100, &bounds).await.expect("fwd");
    assert_eq!(first.len(), 100);
    assert!(
        first.windows(2).all(|w| w[0].timestamp <= w[1].timestamp),
        "time ordered"
    );
    let (second, cur2) = ct.merged_forward(&cur, 100, &bounds).await.expect("fwd2");
    assert!(first.last().map(|r| r.timestamp) <= second.first().map(|r| r.timestamp));
    let (back, cur3) = ct.merged_backward(&cur2, 100, &bounds).await.expect("back");
    assert_eq!(brief(&back), brief(&second));
    assert_eq!(cur3, cur);
    let end = MergeCursor::at_end(&bounds);
    let (tail, _) = ct.merged_backward(&end, 10, &bounds).await.expect("tail");
    assert_eq!(
        tail.last().map(|r| r.timestamp),
        Some(1_700_000_000_000 + 1499 * 10)
    );

    // Seeking by time: broker answer first, then local once fully cached.
    let ts = 1_700_000_000_000 + 700 * 10;
    let by_broker = ct.seek_time(ts, &bounds).await.expect("seek");
    for b in &bounds {
        ct.read(b.partition, b.low..b.high, b).await.expect("fill");
    }
    let local = ct.seek_time(ts, &bounds).await.expect("seek local");
    assert_eq!(by_broker, local);
    let (at, _) = ct.merged_forward(&local, 1, &bounds).await.expect("at");
    assert!(at[0].timestamp >= ts && at[0].timestamp < ts + 100);

    // Search: warm cache and a cold one agree.
    let spec = |pattern| SearchSpec {
        pattern,
        direction: Direction::Forward,
        partitions: vec![],
        from: BTreeMap::new(),
        until: BTreeMap::new(),
        limit: usize::MAX,
        per_partition: false,
    };
    async fn collect(ct: &Arc<CachedTopic>, spec: SearchSpec) -> (Vec<ConsumedRecord>, usize) {
        let mut rx = ct.search(spec);
        let (mut hits, mut progress) = (Vec::new(), 0);
        while let Some(e) = rx.recv().await {
            match e {
                SearchEvent::Match(r) => hits.push(r),
                SearchEvent::Progress(_) => progress += 1,
                SearchEvent::Done => break,
                SearchEvent::Error(e) => panic!("search failed: {e}"),
            }
        }
        hits.sort_by_key(|r| (r.partition, r.offset));
        (hits, progress)
    }
    let needle = SearchPattern::Substring {
        needle: b"NEEDLE".to_vec(),
        field: Field::Value,
    };
    let (warm, progress) = collect(&ct, spec(needle.clone())).await;
    assert_eq!(warm.len(), 15);
    assert!(progress >= 3);
    let dir2 = tempfile::tempdir().expect("tmp");
    let cold_cache = RecordCache::open(dir2.path(), u64::MAX).expect("cache");
    let cold_ct = Arc::new(
        CachedTopic::open(c.clone(), Some(cold_cache), &topic, false)
            .await
            .expect("topic"),
    );
    let (cold, _) = collect(&cold_ct, spec(needle)).await;
    assert_eq!(brief(&cold), brief(&warm));
    // Now the cold cache is warm too: key search through the key index.
    let (k, _) = collect(&cold_ct, spec(SearchPattern::Key(b"k3".to_vec()))).await;
    assert_eq!(k.len(), 60);
    let re = SearchPattern::Regex {
        re: regex::bytes::Regex::new(r"^w-1[0-9]{2}-NEEDLE$").expect("re"),
        field: Field::Value,
    };
    let (r, _) = collect(&cold_ct, spec(re)).await;
    assert_eq!(r.len(), 1, "w-107-NEEDLE");
    // Backward search with a limit yields the newest matches first.
    let (newest, _) = collect(
        &cold_ct,
        SearchSpec {
            pattern: SearchPattern::Substring {
                needle: b"NEEDLE".to_vec(),
                field: Field::Value,
            },
            direction: Direction::Backward,
            partitions: vec![],
            from: BTreeMap::new(),
            until: BTreeMap::new(),
            limit: 2,
            per_partition: false,
        },
    )
    .await;
    assert_eq!(newest.len(), 2);

    if !ids {
        // Windows, seeks and every search above ran on the broker; there is
        // nothing on disk to damage.
        assert_from_broker(&ct, 1500);
        assert_from_broker(&cold_ct, 1500);
        assert_cache_untouched(dir.path());
        assert_cache_untouched(dir2.path());
        return;
    }
    // A scan must also refetch damaged ranges, even when every record matches.
    let all = || SearchPattern::Substring {
        needle: b"w-".to_vec(),
        field: Field::Value,
    };
    let (expected, _) = collect(&cold_ct, spec(all())).await;
    assert_eq!(expected.len(), 1500);
    drop(cold_ct);
    assert!(damage_cache(dir2.path()) >= 2);
    let reopened = RecordCache::open(dir2.path(), u64::MAX).expect("reopen cache");
    let damaged = Arc::new(
        CachedTopic::open(c.clone(), Some(reopened), &topic, false)
            .await
            .expect("reopen topic"),
    );
    let (after, _) = collect(&damaged, spec(all())).await;
    assert_eq!(brief(&after), brief(&expected));
}

/// The recreate test on a broker without topic IDs: reads come from the broker
/// (a recreated topic can never show old records because nothing is cached),
/// including after DeleteRecords where the broker has it.
async fn recreate_without_topic_ids(
    c: &Arc<Client>,
    topic: &str,
    cache: &RecordCache,
    root: &std::path::Path,
    ct: &CachedTopic,
) {
    let starts_with = |recs: &[ConsumedRecord], p: &str| {
        recs.iter()
            .all(|r| String::from_utf8_lossy(r.value.as_deref().unwrap_or_default()).starts_with(p))
    };
    if delete_records_supported(c, topic, 100).await {
        let b1 = ct.offsets().await.expect("o")[0];
        assert_eq!(b1.low, 100);
        // Nothing cached: only what the broker still holds.
        let recs = ct.read(0, 0..300, &b1).await.expect("read");
        assert_eq!(recs.len(), 200);
        assert_eq!(recs.first().map(|r| r.offset), Some(100));
        assert!(starts_with(&recs, "old-"));
    } else {
        eprintln!("broker lacks DeleteRecords (Redpanda < 23.2): skipping the log start part");
        let b = ct.offsets().await.expect("o")[0];
        assert_eq!(b.low, 0);
    }
    assert_from_broker(ct, 300);

    recreate_topic(c, topic).await;
    produce(c, topic, 50, "new").await;
    let ct2 = CachedTopic::open(c.clone(), Some(cache.clone()), topic, false)
        .await
        .expect("topic");
    let b2 = ct2.offsets().await.expect("o")[0];
    let recs = ct2.read(0, b2.low..b2.high, &b2).await.expect("read");
    assert_eq!(recs.len(), 50);
    assert!(starts_with(&recs, "new-"), "no record of the old topic");
    assert_from_broker(&ct2, 50);
    assert!(cache.usage().expect("usage").is_empty());
    assert_cache_untouched(root);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recreated_topics_never_show_old_records_and_deleted_ranges_are_kept() {
    let Some(b) = brokers() else { return };
    let cleanup = kaf_testkit::Cleanup::new(&b);
    let c = client(b).await;
    let topic = cleanup.topic(kaf_testkit::unique("records-it-cache-recreate"));
    create(&c, &topic, 1, vec![]).await;
    produce(&c, &topic, 300, "old").await;
    let ids = has_topic_ids(&c, &topic).await;
    let dir = tempfile::tempdir().expect("tmp");
    let cache = RecordCache::open(dir.path(), u64::MAX).expect("cache");
    let ct = CachedTopic::open(c.clone(), Some(cache.clone()), &topic, false)
        .await
        .expect("topic");
    assert_eq!(ct.is_cached(), ids);
    let b0 = ct.offsets().await.expect("o")[0];
    assert_eq!(
        ct.read(0, b0.low..b0.high, &b0).await.expect("read").len(),
        300
    );
    if !ids {
        recreate_without_topic_ids(&c, &topic, &cache, dir.path(), &ct).await;
        return;
    }

    // DeleteRecords moves the log start; cached records stay readable.
    assert!(
        delete_records_supported(&c, &topic, 100).await,
        "a broker with topic IDs supports DeleteRecords"
    );
    let b1 = ct.offsets().await.expect("o")[0];
    assert_eq!(b1.low, 100);
    let recs = ct.read(0, 0..300, &b1).await.expect("read");
    assert_eq!(
        recs.len(),
        300,
        "records below the log start still show, from the cache"
    );
    // A cold cache (nothing cached) only has what the broker still holds.
    let dir2 = tempfile::tempdir().expect("tmp");
    let cold = CachedTopic::open(
        c.clone(),
        Some(RecordCache::open(dir2.path(), u64::MAX).expect("c")),
        &topic,
        false,
    )
    .await
    .expect("topic");
    assert_eq!(cold.read(0, 0..300, &b1).await.expect("read").len(), 200);

    // Recreate: same name, new topic ID, new directory.
    recreate_topic(&c, &topic).await;
    produce(&c, &topic, 50, "new").await;
    let ct2 = CachedTopic::open(c.clone(), Some(cache.clone()), &topic, false)
        .await
        .expect("topic");
    let b2 = ct2.offsets().await.expect("o")[0];
    let recs = ct2.read(0, b2.low..b2.high, &b2).await.expect("read");
    assert_eq!(recs.len(), 50);
    assert!(recs.iter().all(|r| {
        String::from_utf8_lossy(r.value.as_deref().unwrap_or_default()).starts_with("new-")
    }));
    let usage = cache.usage().expect("usage");
    assert_eq!(
        usage
            .iter()
            .filter(|u| u.topic.as_deref() == Some(&topic))
            .count(),
        2,
        "old and new topic directories"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_committed_cache_equals_the_broker_view_with_transactions() {
    let Some(b) = brokers() else { return };
    let cleanup = kaf_testkit::Cleanup::new(&b);
    let c = client(b).await;
    let topic = cleanup.topic(kaf_testkit::unique("records-it-cache-txn"));
    create(&c, &topic, 1, vec![]).await;
    for (i, commit) in [true, false, true, false].into_iter().enumerate() {
        let p = c
            .producer(&ProducerOptions {
                transactional_id: Some(format!("{topic}-{i}")),
                ..ProducerOptions::default()
            })
            .await
            .expect("txn producer");
        for j in 0..20 {
            let r = ProduceRecord {
                value: Some(Bytes::from(format!("t{i}-{j}"))),
                partition: Some(0),
                ..ProduceRecord::default()
            };
            p.enqueue(&topic, r).await.expect("enqueue");
        }
        p.flush().await.expect("flush");
        if commit {
            p.commit().await.expect("commit");
        } else {
            p.abort().await.expect("abort");
        }
        p.close().await.expect("close");
    }
    let ids = has_topic_ids(&c, &topic).await;
    let dir = tempfile::tempdir().expect("tmp");
    let cache = RecordCache::open(dir.path(), u64::MAX).expect("cache");
    let mut committed_values = Vec::new();
    for rc in [true, false] {
        let o = ConsumeOptions {
            read_committed: rc,
            ..opts(&topic)
        };
        let mut plain = c.consume(&o).await.expect("plain");
        let mut want = Vec::new();
        while let Some(b) = plain.next_batch().await.expect("b") {
            want.extend(b);
        }
        // Twice: cold then warm.
        for _ in 0..2 {
            let src = cached_consume(&c, Some(cache.clone()), &o)
                .await
                .expect("cached");
            assert_eq!(src.is_cached(), ids, "read_committed={rc}");
            let got = drain(src).await;
            assert_eq!(brief(&got), brief(&want), "read_committed={rc}");
        }
        if ids {
            assert_eq!(want.len(), if rc { 40 } else { 80 }, "read_committed={rc}");
            continue;
        }
        // No topic IDs: the same view through CachedTopic::read, from the broker.
        let ct = CachedTopic::open(c.clone(), Some(cache.clone()), &topic, rc)
            .await
            .expect("topic");
        let b = ct.offsets().await.expect("offsets")[0];
        let recs = ct.read(0, b.low..b.high, &b).await.expect("read");
        assert_eq!(brief(&recs), brief(&want), "read_committed={rc}");
        assert_from_broker(&ct, want.len() as u64);
        let values: Vec<_> = want.iter().map(|r| r.value.clone()).collect();
        if rc {
            assert_eq!(want.len(), 40, "two committed transactions");
            committed_values = values;
        } else {
            // Redpanda 23.x hides aborted records from read_uncommitted
            // readers too (see kaf-client/tests/records.rs).
            assert!(
                want.len() == 80 || values == committed_values,
                "read_committed=false: {} records",
                want.len()
            );
        }
    }
    if ids {
        let usage = cache.usage().expect("usage");
        assert_eq!(usage.len(), 1);
    } else {
        assert!(cache.usage().expect("usage").is_empty());
        assert_cache_untouched(dir.path());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn simulated_log_truncation_is_detected_with_leader_epochs() {
    let Some(b) = brokers() else { return };
    let cleanup = kaf_testkit::Cleanup::new(&b);
    let c = client(b).await;
    let topic = cleanup.topic(kaf_testkit::unique("records-it-cache-trunc"));
    create(&c, &topic, 1, vec![]).await;
    produce(&c, &topic, 100, "real").await;
    let ids = has_topic_ids(&c, &topic).await;
    let dir = tempfile::tempdir().expect("tmp");
    let cache = RecordCache::open(dir.path(), u64::MAX).expect("cache");
    let ct = CachedTopic::open(c.clone(), Some(cache.clone()), &topic, false)
        .await
        .expect("topic");
    let b0 = ct.offsets().await.expect("o")[0];
    assert_eq!(ct.read(0, 0..100, &b0).await.expect("read").len(), 100);
    if !ids {
        // No topic ID, no cache, so no cached leader epochs to diverge from
        // (nothing to inject ghosts into): validation is a no-op and every
        // read still shows exactly the broker's log.
        ct.validate(0).await;
        let again = ct.read(0, 0..100, &b0).await.expect("read again");
        assert_eq!(again.len(), 100);
        assert!(again.iter().all(|r| {
            String::from_utf8_lossy(r.value.as_deref().unwrap_or_default()).starts_with("real-")
        }));
        assert_from_broker(&ct, 200);
        assert!(ct.stats().snapshot().broker_fetches >= 2);
        assert!(cache.usage().expect("usage").is_empty());
        assert_cache_untouched(dir.path());
        return;
    }

    // Pretend the cache saw records the broker's log no longer has: a fake
    // epoch history (epoch 99, offsets 80..140) from a leader that was replaced.
    let ident = c.topic_identity(&topic).await.expect("ident");
    let part = cache
        .partition(
            &c.cluster_id().await.expect("cluster"),
            &ident.topic_id.expect("id"),
            0,
            Isolation::ReadUncommitted,
        )
        .expect("part");
    let fake: Vec<(ConsumedRecord, Option<i32>)> = (100..140)
        .map(|o| {
            (
                ConsumedRecord {
                    topic: topic.clone(),
                    partition: 0,
                    offset: o,
                    timestamp: 1,
                    timestamp_type: Default::default(),
                    headers: vec![],
                    key: None,
                    value: Some(Bytes::from_static(b"GHOST")),
                },
                Some(99),
            )
        })
        .collect();
    kaf_core::cache::testing::append(&part, 100..140, &fake).expect("append ghosts");
    assert!(part.covers(100..140));
    // A new session validates the newest epoch and drops the ghosts.
    let ct2 = CachedTopic::open(c.clone(), Some(cache.clone()), &topic, false)
        .await
        .expect("topic");
    ct2.validate(0).await;
    assert!(!part.covers(100..101), "ghost extent dropped");
    assert!(part.covers(0..100), "real data kept");
    assert!(part.get(100).is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compacted_topics_are_revalidated_each_session() {
    let Some(b) = brokers() else { return };
    let cleanup = kaf_testkit::Cleanup::new(&b);
    let c = client(b).await;
    let topic = cleanup.topic(kaf_testkit::unique("records-it-cache-compact"));
    create(
        &c,
        &topic,
        1,
        vec![
            ("cleanup.policy".into(), "compact".into()),
            // The producer fixture reuses historical CreateTime timestamps for
            // each batch. Use the broker clock so the second batch rolls the log.
            ("message.timestamp.type".into(), "LogAppendTime".into()),
            ("segment.ms".into(), "1000".into()),
            ("min.cleanable.dirty.ratio".into(), "0.01".into()),
            ("min.compaction.lag.ms".into(), "0".into()),
        ],
    )
    .await;
    produce(&c, &topic, 200, "c").await; // 25 distinct keys, 8 records each
    let ids = has_topic_ids(&c, &topic).await;
    let dir = tempfile::tempdir().expect("tmp");
    let cache = RecordCache::open(dir.path(), u64::MAX).expect("cache");
    let ct = CachedTopic::open(c.clone(), Some(cache.clone()), &topic, false)
        .await
        .expect("topic");
    if ids {
        assert!(ct.is_compacted());
    } else {
        // Uncached, so compaction is not tracked by the topic; the broker's
        // config still says the topic is compacted and the reads below must
        // match its log.
        assert!(!ct.is_cached());
        let cfgs = c.topic_configs(&topic).await.expect("configs");
        assert!(
            cfgs.iter().any(|e| e.name == "cleanup.policy"
                && e.value.as_deref().is_some_and(|v| v.contains("compact"))),
            "{cfgs:?}"
        );
    }
    let b0 = ct.offsets().await.expect("o")[0];
    assert_eq!(
        ct.read(0, b0.low..b0.high, &b0).await.expect("read").len(),
        200
    );
    // Roll exactly once; more writes while polling could cause additional
    // compaction between the cached and uncached reads below.
    tokio::time::sleep(Duration::from_secs(2)).await;
    produce(&c, &topic, 5, "c2").await;
    let mut compacted = false;
    for _ in 0..60 {
        tokio::time::sleep(Duration::from_secs(2)).await;
        let mut s = c.consume(&opts(&topic)).await.expect("consume");
        let mut n = 0;
        while let Some(b) = s.next_batch().await.expect("b") {
            n += b.len();
        }
        if n < 200 {
            compacted = true;
            break;
        }
    }
    if !compacted {
        eprintln!("the broker's log cleaner did not compact within 2 minutes; skipping the check");
        return;
    }
    // A new session sees exactly what the broker has now.
    let ct2 = CachedTopic::open(c.clone(), Some(cache.clone()), &topic, false)
        .await
        .expect("topic");
    let b1 = ct2.offsets().await.expect("o")[0];
    let got = ct2.read(0, b1.low..b1.high, &b1).await.expect("read");
    let mut plain = c.consume(&opts(&topic)).await.expect("plain");
    let mut want = Vec::new();
    while let Some(b) = plain.next_batch().await.expect("b") {
        want.extend(b);
    }
    assert_eq!(brief(&got), brief(&want));
    if !ids {
        assert_from_broker(&ct, 200);
        assert_from_broker(&ct2, 1);
        assert_cache_untouched(dir.path());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn view_window_scrolls_jumps_and_finds_over_the_whole_topic() {
    let Some(b) = brokers() else { return };
    let cleanup = kaf_testkit::Cleanup::new(&b);
    let c = client(b).await;
    let topic = cleanup.topic(kaf_testkit::unique("records-it-cache-view"));
    create(&c, &topic, 3, vec![]).await;
    produce(&c, &topic, 2000, "x").await;
    let ids = has_topic_ids(&c, &topic).await;
    let dir = tempfile::tempdir().expect("tmp");
    let cache = RecordCache::open(dir.path(), u64::MAX).expect("cache");
    let ct = Arc::new(
        CachedTopic::open(c.clone(), Some(cache), &topic, false)
            .await
            .expect("topic"),
    );
    assert_eq!(ct.is_cached(), ids);

    // Ground truth: every record in merged order.
    let bounds = ct.offsets().await.expect("offsets");
    let mut all = Vec::new();
    for b in &bounds {
        all.extend(ct.read(b.partition, b.low..b.high, b).await.expect("read"));
    }
    all.sort_by_key(|r| (r.timestamp, r.partition, r.offset));
    assert_eq!(all.len(), 2000);
    let ids = |rs: &[ConsumedRecord]| {
        rs.iter()
            .map(|r| (r.partition, r.offset))
            .collect::<Vec<_>>()
    };

    let mut w = ViewWindow::open_tail(ct.clone(), ViewMode::Merged, 40)
        .await
        .expect("open");
    assert!(w.at_end());
    assert_eq!(ids(w.rows()), ids(&all[1960..]));
    // Scroll up 100, then down 30.
    assert!(w.scroll(-100).await.expect("up"));
    assert_eq!(ids(w.rows()), ids(&all[1860..1900]));
    w.scroll(30).await.expect("down");
    assert_eq!(ids(w.rows()), ids(&all[1890..1930]));
    // Scrolling past the end keeps a full last screen.
    w.scroll(10_000).await.expect("far down");
    assert_eq!(ids(w.rows()), ids(&all[1960..]));
    // Top and far up.
    w.scroll(-100_000).await.expect("far up");
    assert_eq!(ids(w.rows()), ids(&all[..40]));
    // A dense match in one partition must not hide a nearer record in another.
    let any = || SearchPattern::Substring {
        needle: b"x-".to_vec(),
        field: Field::Value,
    };
    for i in [40, 80, 120] {
        let next = w
            .find(any(), Direction::Forward)
            .await
            .expect("search")
            .expect("hit");
        assert_eq!(
            (next.partition, next.offset),
            (all[i].partition, all[i].offset)
        );
    }
    let prev = w
        .find(any(), Direction::Backward)
        .await
        .expect("search")
        .expect("hit");
    assert_eq!(
        (prev.partition, prev.offset),
        (all[119].partition, all[119].offset)
    );
    // Jump by time lands on the first record at or after it.
    let ts = all[1234].timestamp;
    w.jump_time(ts).await.expect("time");
    assert!(w.rows()[0].timestamp >= ts && w.rows()[0].timestamp < ts + 20);
    // Jump by offset in a partition view.
    let mut p1 = ViewWindow::open_tail(ct.clone(), ViewMode::Partition(1), 10)
        .await
        .expect("p1");
    let b1 = bounds
        .iter()
        .find(|b| b.partition == 1)
        .copied()
        .expect("p1 bounds");
    p1.jump_offset(1, b1.low + 100).await.expect("offset");
    assert_eq!(p1.rows()[0].offset, b1.low + 100);
    assert_eq!(p1.rows().len(), 10);
    p1.jump_fraction(0.5).await.expect("fraction");
    assert!((p1.fraction() - 0.5).abs() < 0.02, "{}", p1.fraction());
    // Stateless loads: around a record, start, end, time, rank.
    let mid = &all[1000];
    let l = w
        .load_around(mid.partition, mid.offset, 30, 50)
        .await
        .expect("around");
    assert_eq!(l.rows.len(), 80);
    assert_eq!(
        (l.rows[l.anchor].partition, l.rows[l.anchor].offset),
        (mid.partition, mid.offset)
    );
    assert_eq!(l.total, 2000);
    assert!(!l.at_start && !l.at_end);
    assert!((l.rank - 970).abs() <= 3, "rank {}", l.rank);
    let s = w.load_start(40).await.expect("start");
    assert!(s.at_start && s.rank == 0);
    assert_eq!(ids(&s.rows), ids(&all[..40]));
    let e = w.load_end(40).await.expect("end");
    assert!(e.at_end);
    assert_eq!(ids(&e.rows), ids(&all[1960..]));
    assert_eq!(e.rank, 1960);
    let r = w.load_rank(0.25, 20, 60).await.expect("rank");
    assert!((r.rank + 20 - 500).abs() <= 40, "rank {}", r.rank);
    let tm = w.load_time(all[700].timestamp, 10, 10).await.expect("time");
    assert!(tm.rows[tm.anchor].timestamp >= all[700].timestamp);
    // Live records: appended only at the end, and never twice.
    let end = w.load_end(40).await.expect("end");
    let last = end.rows.last().cloned().expect("last");
    let mut fake = last.clone();
    fake.offset += 1;
    assert_eq!(w.accept_live(vec![last.clone()]).len(), 0, "already shown");
    assert_eq!(w.accept_live(vec![fake.clone()]).len(), 1);
    assert_eq!(w.accept_live(vec![fake.clone()]).len(), 0, "not twice");
    assert_eq!(w.total(), 2001);
    // Find next / previous over the whole topic (needles every 100th).
    w.go_start().await.expect("start");
    let needle = || SearchPattern::Substring {
        needle: b"NEEDLE".to_vec(),
        field: Field::Value,
    };
    let mut seen = 0;
    while w
        .find(needle(), Direction::Forward)
        .await
        .expect("find")
        .is_some()
    {
        seen += 1;
        assert!(
            w.rows()[0]
                .value
                .as_deref()
                .is_some_and(|v| v.ends_with(b"NEEDLE"))
        );
        if seen > 40 {
            break;
        }
    }
    let visible = all[..40]
        .iter()
        .filter(|r| r.value.as_deref().is_some_and(|v| v.ends_with(b"NEEDLE")))
        .count();
    assert_eq!(
        seen + visible,
        20,
        "every NEEDLE after the window found exactly once going forward"
    );
    let mut back = 0;
    while w
        .find(needle(), Direction::Backward)
        .await
        .expect("find back")
        .is_some()
    {
        back += 1;
        if back > 40 {
            break;
        }
    }
    assert!(back >= 19, "walking back finds the earlier ones ({back})");
    if !ct.is_cached() {
        assert_from_broker(&ct, 2000);
        assert_cache_untouched(dir.path());
    }
}

// ---- Damaged cache files: refetched from the broker, never skipped ----

fn seg_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
    for e in std::fs::read_dir(dir).expect("read_dir") {
        let p = e.expect("entry").path();
        if p.is_dir() {
            seg_files(&p, out);
        } else if p.extension().is_some_and(|x| x == "seg") {
            out.push(p);
        }
    }
}

/// Empties the data file of partition 0 and cuts the last bytes off the
/// others: the extents still claim every record.
fn damage_cache(root: &std::path::Path) -> usize {
    let mut files = Vec::new();
    seg_files(root, &mut files);
    for p in &files {
        let partition = p
            .parent()
            .and_then(|d| d.file_name())
            .and_then(|n| n.to_str())
            .unwrap_or("");
        let len = std::fs::metadata(p).expect("meta").len();
        let new_len = if partition == "0" {
            0
        } else {
            len.saturating_sub(3)
        };
        // Never truncate an inode that might still be mapped by a reader.
        let replacement = p.with_extension("damaged");
        let bytes = std::fs::read(p).expect("read segment");
        std::fs::write(&replacement, &bytes[..new_len as usize]).expect("shortened copy");
        std::fs::rename(replacement, p).expect("replace");
    }
    files.len()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn damaged_cache_files_are_refetched_never_silently_skipped() {
    let Some(b) = brokers() else { return };
    let cleanup = kaf_testkit::Cleanup::new(&b);
    let c = client(b).await;
    let topic = cleanup.topic(kaf_testkit::unique("records-it-cache-damage"));
    create(&c, &topic, 2, vec![]).await;
    produce(&c, &topic, 600, "d").await;
    let ids = has_topic_ids(&c, &topic).await;
    let dir = tempfile::tempdir().expect("tmp");
    let cache = RecordCache::open(dir.path(), u64::MAX).expect("cache");

    let plain = drain(
        cached_consume(&c, None, &opts(&topic))
            .await
            .expect("plain"),
    )
    .await;
    assert_eq!(plain.len(), 600);
    if !ids {
        // Without topic IDs there are no cache files to damage: the cached
        // entry points read from the broker and agree with a plain read.
        let src = cached_consume(&c, Some(cache.clone()), &opts(&topic))
            .await
            .expect("consume");
        assert!(!src.is_cached());
        assert_eq!(brief(&drain(src).await), brief(&plain));
        let ct = CachedTopic::open(c.clone(), Some(cache.clone()), &topic, false)
            .await
            .expect("topic");
        let bounds = ct.offsets().await.expect("offsets");
        for b in &bounds {
            let recs = ct.read(b.partition, b.low..b.high, b).await.expect("read");
            let want: Vec<_> = plain
                .iter()
                .filter(|r| r.partition == b.partition)
                .cloned()
                .collect();
            assert_eq!(brief(&recs), brief(&want), "partition {}", b.partition);
        }
        let ts = plain[450].timestamp;
        let plain_ct = CachedTopic::open(c.clone(), None, &topic, false)
            .await
            .expect("uncached");
        assert_eq!(
            ct.seek_time(ts, &bounds).await.expect("seek"),
            plain_ct.seek_time(ts, &bounds).await.expect("plain seek"),
        );
        assert_from_broker(&ct, 600);
        assert_cache_untouched(dir.path());
        return;
    }
    let cold = drain(
        cached_consume(&c, Some(cache.clone()), &opts(&topic))
            .await
            .expect("cold"),
    )
    .await;
    assert_eq!(brief(&cold), brief(&plain));

    // Whole-stream read: the damaged ranges come from the broker.
    assert!(damage_cache(dir.path()) >= 2);
    let again = drain(
        cached_consume(&c, Some(cache.clone()), &opts(&topic))
            .await
            .expect("damaged"),
    )
    .await;
    assert_eq!(brief(&again), brief(&plain), "nothing skipped");

    // Key lookups (key index) over a damaged cache.
    assert!(damage_cache(dir.path()) >= 2);
    let want: Vec<_> = plain
        .iter()
        .filter(|r| r.key.as_deref() == Some(&b"k7"[..]))
        .cloned()
        .collect();
    let got = drain(
        cached_consume(&c, Some(cache.clone()), &opts(&topic))
            .await
            .expect("key")
            .with_key(b"k7"),
    )
    .await;
    assert_eq!(brief(&got), brief(&want), "key matches in damaged ranges");

    // Range reads (the windows and the TUI read through this).
    assert!(damage_cache(dir.path()) >= 2);
    let ct = Arc::new(
        CachedTopic::open(c.clone(), Some(cache.clone()), &topic, false)
            .await
            .expect("topic"),
    );
    let bounds = ct.offsets().await.expect("offsets");
    for b in &bounds {
        let recs = ct.read(b.partition, b.low..b.high, b).await.expect("read");
        let want: Vec<_> = plain
            .iter()
            .filter(|r| r.partition == b.partition)
            .cloned()
            .collect();
        assert_eq!(brief(&recs), brief(&want), "partition {}", b.partition);
    }

    // Time seeks fall back to the broker when the index cannot be trusted.
    drop(ct);
    drop(cache);
    assert!(damage_cache(dir.path()) >= 2);
    let cache = RecordCache::open(dir.path(), u64::MAX).expect("reopen cache");
    let ct = CachedTopic::open(c.clone(), Some(cache), &topic, false)
        .await
        .expect("reopen topic");
    let ts = plain[450].timestamp;
    let cold_ct = CachedTopic::open(c.clone(), None, &topic, false)
        .await
        .expect("uncached");
    let by_broker = cold_ct.seek_time(ts, &bounds).await.expect("broker seek");
    let local = ct.seek_time(ts, &bounds).await.expect("local seek");
    assert_eq!(local, by_broker);

    // Reading refetches whatever the seek forgot; after that the cache serves
    // everything again without the broker.
    for b in &bounds {
        ct.read(b.partition, b.low..b.high, b)
            .await
            .expect("repair");
    }
    let before = ct.stats().snapshot();
    for b in &bounds {
        let recs = ct.read(b.partition, b.low..b.high, b).await.expect("read");
        assert_eq!(recs.len() as i64, b.high - b.low);
    }
    let after = ct.stats().snapshot();
    assert_eq!(after.broker_fetches, before.broker_fetches, "repaired");
}
