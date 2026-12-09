//! Scale benchmark for the record cache (RFC 0010 "Testing"):
//!
//! ```text
//! cargo run --release -p kaf-core --example cache_scale -- produce TOPIC RECORDS [PARTITIONS]
//! cargo run --release -p kaf-core --example cache_scale -- bench TOPIC CACHE_DIR
//! ```
//!
//! Needs `KAF_BROKERS` (default localhost:9092). Numbers go to docs/performance.md.

use std::sync::Arc;
use std::time::{Duration, Instant};

use kaf_cache::{Field, Isolation, Matcher, RecordCache};
use kaf_core::cache::{CachedTopic, ViewMode, ViewWindow};
use kaf_core::client::produce::{ProduceRecord, ProducerOptions};
use kaf_core::client::{Bytes, Client, NewTopicSpec};
use kaf_core::config::Config;
use kaf_core::profile::{Overrides, Profile};

fn rss_mib() -> f64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1)?.parse::<f64>().ok())
        })
        .map_or(0.0, |kb| kb / 1024.0)
}

fn pct(v: &mut [f64], p: f64) -> f64 {
    v.sort_by(f64::total_cmp);
    v[((v.len() - 1) as f64 * p) as usize]
}

async fn connect() -> Arc<Client> {
    let b = std::env::var("KAF_BROKERS").unwrap_or_else(|_| "localhost:9092".into());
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

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let c = connect().await;
    match args.get(1).map(String::as_str) {
        Some("produce") => {
            produce(
                &c,
                &args[2],
                args[3].parse().expect("n"),
                args.get(4).map_or(12, |p| p.parse().expect("p")),
            )
            .await
        }
        Some("bench") => bench(c, &args[2], &args[3]).await,
        Some("probe") => probe(c, &args[2], &args[3]).await,
        _ => eprintln!("usage: cache_scale produce TOPIC N [P] | bench TOPIC CACHE_DIR"),
    }
}

async fn produce(c: &Client, topic: &str, n: u64, partitions: i32) {
    c.create_topic(
        &NewTopicSpec {
            name: topic.into(),
            partitions,
            replication_factor: -1,
            configs: vec![
                ("retention.ms".into(), "-1".into()),
                ("retention.bytes".into(), "-1".into()),
            ],
        },
        false,
    )
    .await
    .expect("create");
    let producer = c
        .producer(&ProducerOptions::default())
        .await
        .expect("producer");
    let started = Instant::now();
    let mut pending = std::collections::VecDeque::new();
    for i in 0..n {
        let r = ProduceRecord {
            key: Some(Bytes::from(format!("user-{}", i % 100_000))),
            value: Some(Bytes::from(format!(
                "{{\"n\":{i},\"status\":\"{}\",\"note\":\"{}\"}}",
                ["new", "paid", "shipped", "done"][(i % 4) as usize],
                if i % 1_000_003 == 17 {
                    "RARE-NEEDLE"
                } else {
                    "regular order line"
                }
            ))),
            timestamp: Some(1_700_000_000_000 + i as i64 * 5),
            ..ProduceRecord::default()
        };
        pending.push_back(producer.enqueue(topic, r).await.expect("enqueue"));
        if pending.len() > 20_000 {
            for _ in 0..10_000 {
                if let Some(p) = pending.pop_front() {
                    p.await.expect("ack");
                }
            }
        }
        if i % 2_000_000 == 0 && i > 0 {
            eprintln!(
                "{i} records, {:.0} rec/s",
                i as f64 / started.elapsed().as_secs_f64()
            );
        }
    }
    for p in pending {
        p.await.expect("ack");
    }
    producer.close().await.expect("close");
    eprintln!("produced {n} in {:.1}s", started.elapsed().as_secs_f64());
}

async fn bench(c: Arc<Client>, topic: &str, dir: &str) {
    let cache = RecordCache::open(dir, u64::MAX).expect("cache");
    let ct = Arc::new(
        CachedTopic::open(c.clone(), Some(cache.clone()), topic, false)
            .await
            .expect("open"),
    );
    let bounds = ct.offsets().await.expect("offsets");
    let total: i64 = bounds.iter().map(|b| b.high - b.low).sum();
    println!(
        "topic {topic}: {} partitions, {total} records; rss {:.0} MiB",
        bounds.len(),
        rss_mib()
    );
    let mut rng = fastrand::Rng::with_seed(42);

    // Cold: random window reads against an empty cache (fetch from broker).
    let mut cold = Vec::new();
    for _ in 0..30 {
        let b = bounds[rng.usize(..bounds.len())];
        let at = rng.i64(b.low..b.high - 100);
        let t = Instant::now();
        let rows = ct.forward(b.partition, at, 40, &b).await.expect("fwd");
        cold.push(t.elapsed().as_secs_f64() * 1000.0);
        assert_eq!(rows.len(), 40);
    }
    println!(
        "cold window (40 rows at random offset, fetched): p50 {:.1} ms  p95 {:.1} ms",
        pct(&mut cold.clone(), 0.5),
        pct(&mut cold, 0.95)
    );

    // Warm everything (parallel big chunks).
    let ranges: Vec<_> = bounds
        .iter()
        .map(|b| (b.partition, b.low..b.high))
        .collect();
    let t = Instant::now();
    let done = ct.warm(&ranges, 12, &|_| {}).await.expect("warm");
    let secs = t.elapsed().as_secs_f64();
    let disk = cache.total_bytes();
    println!(
        "warm: {} records in {secs:.0}s = {:.0} rec/s, cache {:.2} GiB ({:.0} B/record); rss {:.0} MiB",
        done.records,
        done.records as f64 / secs,
        disk as f64 / (1u64 << 30) as f64,
        disk as f64 / total as f64,
        rss_mib()
    );

    // Warm random windows.
    let mut lat = Vec::new();
    for _ in 0..2000 {
        let b = bounds[rng.usize(..bounds.len())];
        let at = rng.i64(b.low..b.high - 100);
        let t = Instant::now();
        let rows = ct.forward(b.partition, at, 40, &b).await.expect("fwd");
        lat.push(t.elapsed().as_secs_f64() * 1000.0);
        assert_eq!(rows.len(), 40);
    }
    println!(
        "warm window (40 rows, random offset): p50 {:.3} ms  p99 {:.3} ms  max {:.3} ms",
        pct(&mut lat.clone(), 0.5),
        pct(&mut lat.clone(), 0.99),
        pct(&mut lat, 1.0)
    );

    // Merged view (time-ordered across partitions) jumps and scrolls.
    let mut w = ViewWindow::open_tail(ct.clone(), ViewMode::Merged, 40)
        .await
        .expect("view");
    let mut jump = Vec::new();
    for _ in 0..200 {
        let ts = 1_700_000_000_000 + rng.i64(0..total * 5);
        let t = Instant::now();
        w.jump_time(ts).await.expect("jump");
        jump.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    println!(
        "merged jump to random time (fully cached, timestamp indexes): p50 {:.2} ms  p99 {:.2} ms",
        pct(&mut jump.clone(), 0.5),
        pct(&mut jump, 0.99)
    );
    let mut scroll = Vec::new();
    for _ in 0..500 {
        let t = Instant::now();
        w.scroll(20).await.expect("scroll");
        scroll.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    println!(
        "merged scroll by 20 rows: p50 {:.2} ms  p99 {:.2} ms",
        pct(&mut scroll.clone(), 0.5),
        pct(&mut scroll, 0.99)
    );
    let mut frac = Vec::new();
    for _ in 0..100 {
        let t = Instant::now();
        w.jump_fraction(rng.f64()).await.expect("frac");
        frac.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    println!(
        "scrollbar jump (merged): p50 {:.2} ms  p99 {:.2} ms",
        pct(&mut frac.clone(), 0.5),
        pct(&mut frac, 0.99)
    );
    println!("rss after browsing: {:.0} MiB", rss_mib());

    // Key lookups straight on the cache (key index), across all partitions.
    let (cid, tid) = (cluster_id(&c).await, topic_id(&c, topic).await);
    let parts: Vec<_> = bounds
        .iter()
        .map(|b| {
            (
                *b,
                cache
                    .partition(&cid, &tid, b.partition, Isolation::ReadUncommitted)
                    .expect("part"),
            )
        })
        .collect();
    let mut keyl = Vec::new();
    let mut found = 0;
    for _ in 0..50 {
        let key = format!("user-{}", rng.u32(..100_000));
        let t = Instant::now();
        for (b, p) in &parts {
            found += p.find_key(key.as_bytes(), b.low..b.high).len();
        }
        keyl.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    println!(
        "key lookup (all {} partitions, key index): p50 {:.2} ms  p95 {:.2} ms ({found} hits)",
        parts.len(),
        pct(&mut keyl.clone(), 0.5),
        pct(&mut keyl, 0.95)
    );

    // Value search throughput, single core, per partition.
    for (name, m) in [
        (
            "substring RARE-NEEDLE",
            Matcher::substring(b"RARE-NEEDLE", Field::Value),
        ),
        (
            "regex \"status\":\"sh[a-z]+\"",
            Matcher::regex(
                regex::bytes::Regex::new(r#""status":"sh[a-z]+""#).expect("re"),
                Field::Value,
            ),
        ),
    ] {
        let (b, p) = &parts[0];
        let t = Instant::now();
        let mut it = p.scan(b.low..b.high, &m);
        let hits = it.by_ref().count();
        let secs = t.elapsed().as_secs_f64();
        let bytes = it.scanned_bytes() as f64;
        println!(
            "value search {name}: {:.2} GB/s on one core ({hits} hits in {:.2} GB, {secs:.2}s)",
            bytes / secs / 1e9,
            bytes / 1e9
        );
    }
    // Whole-topic substring search in parallel (one task per partition).
    let t = Instant::now();
    let mut handles = Vec::new();
    for (b, p) in parts.iter().cloned() {
        handles.push(tokio::task::spawn_blocking(move || {
            let m = Matcher::substring(b"RARE-NEEDLE", Field::Value);
            let mut it = p.scan(b.low..b.high, &m);
            let n = it.by_ref().count();
            (n, it.scanned_bytes())
        }));
    }
    let (mut hits, mut bytes) = (0, 0u64);
    for h in handles {
        let (n, b) = h.await.expect("join");
        hits += n;
        bytes += b;
    }
    let secs = t.elapsed().as_secs_f64();
    println!(
        "value search, all partitions in parallel: {:.2} GB/s ({hits} hits, {:.2} GB in {secs:.2}s)",
        bytes as f64 / secs / 1e9,
        bytes as f64 / 1e9
    );
    let _ = Duration::from_secs(0);
}

async fn cluster_id(c: &Client) -> String {
    c.cluster_id().await.expect("cluster id")
}

async fn topic_id(c: &Client, topic: &str) -> String {
    c.topic_identity(topic)
        .await
        .expect("ident")
        .topic_id
        .expect("topic id")
}

/// Times the primitives of a cold jump (empty cache): where does the time go?
async fn probe(c: Arc<Client>, topic: &str, dir: &str) {
    let cache = RecordCache::open(dir, u64::MAX).expect("cache");
    let ct = Arc::new(
        CachedTopic::open(c.clone(), Some(cache), topic, false)
            .await
            .expect("open"),
    );
    let t = Instant::now();
    let bounds = ct.offsets().await.expect("offsets");
    println!("offsets(): {:.0} ms", t.elapsed().as_secs_f64() * 1000.0);
    let t = Instant::now();
    let at = ct
        .seek_time(1_700_000_000_000 + 60_000_000, &bounds)
        .await
        .expect("seek");
    println!(
        "seek_time via broker (12 partitions): {:.0} ms -> {:?}",
        t.elapsed().as_secs_f64() * 1000.0,
        &at.next[..3]
    );
    let b = bounds[3];
    let t = Instant::now();
    let rows = ct
        .forward(b.partition, 700_000, 240, &b)
        .await
        .expect("fwd");
    println!(
        "cold forward(240) one partition: {:.0} ms ({} rows)",
        t.elapsed().as_secs_f64() * 1000.0,
        rows.len()
    );
    let t = Instant::now();
    let (rows, _) = ct.merged_forward(&at, 240, &bounds).await.expect("merged");
    println!(
        "cold merged_forward(240) 12 partitions: {:.0} ms ({} rows)",
        t.elapsed().as_secs_f64() * 1000.0,
        rows.len()
    );
    let t = Instant::now();
    let (rows, _) = ct.merged_backward(&at, 240, &bounds).await.expect("merged");
    println!(
        "cold merged_backward(240) 12 partitions: {:.0} ms ({} rows)",
        t.elapsed().as_secs_f64() * 1000.0,
        rows.len()
    );
    let mut w = ViewWindow::open(ct.clone(), ViewMode::Merged, None, 240)
        .await
        .expect("open");
    let t = Instant::now();
    let l = w.load_end(240).await.expect("end");
    println!(
        "load_end(240): {:.0} ms ({} rows)",
        t.elapsed().as_secs_f64() * 1000.0,
        l.rows.len()
    );
    let t = Instant::now();
    let l = w.load_around(5, 123_456, 120, 120).await.expect("around");
    println!(
        "load_around(5, 123456, 120, 120): {:.0} ms ({} rows)",
        t.elapsed().as_secs_f64() * 1000.0,
        l.rows.len()
    );
    let t = Instant::now();
    let l = w.load_start(240).await.expect("start");
    println!(
        "load_start(240): {:.0} ms ({} rows)",
        t.elapsed().as_secs_f64() * 1000.0,
        l.rows.len()
    );
    let t = Instant::now();
    let l = w.load_rank(0.5, 80, 160).await.expect("rank");
    println!(
        "load_rank(0.5): {:.0} ms ({} rows)",
        t.elapsed().as_secs_f64() * 1000.0,
        l.rows.len()
    );
    let t = Instant::now();
    let l = w.load_rank(0.31, 80, 160).await.expect("rank");
    println!(
        "load_rank(0.31): {:.0} ms ({} rows)",
        t.elapsed().as_secs_f64() * 1000.0,
        l.rows.len()
    );
}
