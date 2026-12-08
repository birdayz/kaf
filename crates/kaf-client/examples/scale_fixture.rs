//! Scale fixture (RFC 0010 "Huge datasets beyond records"): creates, holds and
//! removes a huge synthetic cluster state. Driven by `tests/scale/setup.sh`.
//!
//! ```text
//! scale_fixture setup    BROKERS   create topics, groups and records
//! scale_fixture hold     BROKERS   keep live group members until killed
//! scale_fixture teardown BROKERS   delete everything the fixture created
//! ```
//!
//! Sizes come from environment variables (defaults are the full RFC sizes):
//! `SCALE_TOPICS` 10000, `SCALE_GROUPS` 5000, `SCALE_MILLION` 1000000,
//! `SCALE_P1000` 1000, `SCALE_P2000` 2000, `SCALE_MEMBERS` 20. Every name starts
//! with `scale-`.

use std::time::{Duration, Instant};

use futures::stream::{self, StreamExt};
use kaf_client::{
    Bytes, Client, ConnectSpec, GroupConsumeOptions, ProduceRecord, ProducerOptions,
    SecurityProtocol, StartOffset,
};
use krafka::admin::{
    CreateTopicsOptions, DeleteConsumerGroupsOptions, DeleteTopicsOptions, ListTopicsOptions,
    NewTopic, TopicPartition,
};

fn env(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

type Res<T> = Result<T, Box<dyn std::error::Error>>;

#[tokio::main]
async fn main() -> Res<()> {
    let mut args = std::env::args().skip(1);
    let (cmd, brokers) = match (args.next(), args.next()) {
        (Some(c), Some(b)) => (c, b),
        _ => return Err("usage: scale_fixture setup|hold|teardown BROKERS".into()),
    };
    let spec = ConnectSpec {
        bootstrap: vec![brokers.clone()],
        client_id: "kaf-scale-fixture".into(),
        security_protocol: SecurityProtocol::Plaintext,
        tls: None,
        sasl: None,
        timeout: Duration::from_secs(30),
        proxy: None,
    };
    let kafka = krafka::Kafka::builder(brokers.as_str()).connect().await?;
    let client = Client::connect(&spec).await?;
    match cmd.as_str() {
        "setup" => setup(&kafka, &client).await,
        "hold" => hold(&client).await,
        "teardown" => teardown(&kafka).await,
        other => Err(format!("unknown command {other}").into()),
    }
}

async fn create(kafka: &krafka::Kafka, topics: Vec<NewTopic>) -> Res<()> {
    let admin = kafka.admin().default_api_timeout(Duration::from_secs(120));
    for chunk in topics.chunks(250) {
        let res = admin
            .create_topics(chunk.to_vec(), CreateTopicsOptions::default())
            .await?;
        for (name, r) in res {
            if let Err(e) = r {
                let s = e.to_string();
                let s_lc = s.to_lowercase();
                if !s_lc.contains("already exist") && !s_lc.contains("topicalreadyexists") {
                    return Err(format!("create {name}: {s}").into());
                }
            }
        }
    }
    Ok(())
}

async fn setup(kafka: &krafka::Kafka, client: &Client) -> Res<()> {
    let t0 = Instant::now();
    let n_topics = env("SCALE_TOPICS", 10_000);
    let n_groups = env("SCALE_GROUPS", 5_000);
    let million = env("SCALE_MILLION", 1_000_000);
    let p1000 = env("SCALE_P1000", 1000) as i32;
    let p2000 = env("SCALE_P2000", 2000) as i32;

    let mut topics = Vec::new();
    for i in 0..n_topics {
        // Mostly one partition, every 10th has 3, every 100th has 12.
        let parts = if i % 100 == 0 {
            12
        } else if i % 10 == 0 {
            3
        } else {
            1
        };
        topics.push(NewTopic::new(format!("scale-t-{i:05}"), parts, 1)?);
    }
    topics.push(NewTopic::new("scale-p1000", p1000, 1)?);
    topics.push(NewTopic::new("scale-p2000", p2000, 1)?);
    topics.push(NewTopic::new("scale-1m", 6, 1)?.with_config("retention.ms", "-1"));
    topics.push(
        NewTopic::new("scale-big", 1, 1)?
            .with_config("max.message.bytes", "12582912")
            .with_config("retention.ms", "-1"),
    );
    let expected = topics.len();
    create(kafka, topics).await?;
    // CreateTopics returns before the broker has created every log (~25 topics/s
    // on a laptop-class broker); wait until metadata shows all of them.
    let admin = kafka.admin().default_api_timeout(Duration::from_secs(120));
    loop {
        let have = admin
            .list_topics(ListTopicsOptions::default())
            .await?
            .iter()
            .filter(|t| t.starts_with("scale-"))
            .count();
        if have >= expected {
            break;
        }
        eprintln!("waiting for topics: {have}/{expected}");
        tokio::time::sleep(Duration::from_secs(10)).await;
    }
    eprintln!("topics created: {:?}", t0.elapsed());

    produce_big(client).await?;
    eprintln!("big records produced: {:?}", t0.elapsed());
    produce_million(client, million).await?;
    eprintln!("1M records produced: {:?}", t0.elapsed());
    produce_spread(client, p1000, p2000).await?;

    // Groups: most commit on 3 small topics; a few on the big ones.
    let admin = kafka.admin().default_api_timeout(Duration::from_secs(120));
    let work: Vec<_> = (0..n_groups)
        .map(|g| {
            let admin = &admin;
            async move {
                let mut offsets = Vec::new();
                for k in 0..3 {
                    let t = (g * 7 + k * 1013) % n_topics.max(1);
                    offsets.push((TopicPartition::new(format!("scale-t-{t:05}"), 0), 0_i64));
                }
                if g % 50 == 0 {
                    for p in 0..p1000 {
                        offsets.push((TopicPartition::new("scale-p1000", p), 0));
                    }
                }
                if g % 25 == 0 {
                    offsets.push((
                        TopicPartition::new("scale-1m", (g % 6) as i32),
                        (g * 100) as i64,
                    ));
                }
                admin
                    .alter_consumer_group_offsets(
                        format!("scale-g-{g:05}"),
                        offsets,
                        Default::default(),
                    )
                    .await
            }
        })
        .collect();
    let mut done = 0;
    let mut s = stream::iter(work).buffer_unordered(32);
    while let Some(r) = s.next().await {
        r?;
        done += 1;
        if done % 1000 == 0 {
            eprintln!("groups committed: {done} ({:?})", t0.elapsed());
        }
    }

    // One group over 10k+ partitions: p1000 + p2000 + partition 0 of every topic.
    let mut offsets = Vec::new();
    for p in 0..p1000 {
        offsets.push((TopicPartition::new("scale-p1000", p), 0_i64));
    }
    for p in 0..p2000 {
        offsets.push((TopicPartition::new("scale-p2000", p), 0));
    }
    for i in 0..n_topics {
        offsets.push((TopicPartition::new(format!("scale-t-{i:05}"), 0), 0));
    }
    let n = offsets.len();
    admin
        .alter_consumer_group_offsets("scale-g-huge".to_string(), offsets, Default::default())
        .await?;
    eprintln!("scale-g-huge: {n} partitions");
    eprintln!("setup done in {:?}", t0.elapsed());
    Ok(())
}

fn record(partition: Option<i32>, key: String, value: Vec<u8>) -> ProduceRecord {
    ProduceRecord {
        key: Some(Bytes::from(key)),
        value: Some(Bytes::from(value)),
        partition,
        ..Default::default()
    }
}

/// 1 KB .. 10 MB values (max.message.bytes is 12 MiB on this topic).
async fn produce_big(client: &Client) -> Res<()> {
    let p = client.producer(&ProducerOptions::default()).await?;
    for (i, size) in [1_000, 100_000, 1_000_000, 5_000_000, 10_000_000]
        .into_iter()
        .enumerate()
    {
        // JSON-looking text so previews, decoders and search have real work.
        let mut v = Vec::with_capacity(size);
        v.extend_from_slice(b"{\"blob\":\"");
        while v.len() < size - 2 {
            v.extend_from_slice(b"lorem ipsum dolor sit amet ");
        }
        v.truncate(size - 2);
        v.extend_from_slice(b"\"}");
        p.enqueue("scale-big", record(Some(0), format!("big-{i}"), v))
            .await?
            .await?;
    }
    p.close().await?;
    Ok(())
}

async fn produce_million(client: &Client, n: usize) -> Res<()> {
    let p = client
        .producer(&ProducerOptions {
            linger: Some(Duration::from_millis(20)),
            ..Default::default()
        })
        .await?;
    let mut pending = Vec::with_capacity(10_000);
    for i in 0..n {
        let value = format!(
            "{{\"i\":{i},\"user\":\"user-{}\",\"payload\":\"{}\"}}",
            i % 1000,
            "x".repeat(40)
        );
        pending.push(
            p.enqueue(
                "scale-1m",
                record(None, format!("k{}", i % 5000), value.into_bytes()),
            )
            .await?,
        );
        if pending.len() >= 10_000 {
            for d in pending.drain(..) {
                d.await?;
            }
        }
    }
    for d in pending {
        d.await?;
    }
    p.close().await?;
    Ok(())
}

/// A few records on every partition of the wide topics so watermarks differ.
async fn produce_spread(client: &Client, p1000: i32, p2000: i32) -> Res<()> {
    let p = client.producer(&ProducerOptions::default()).await?;
    let mut pending = Vec::new();
    for (topic, parts) in [("scale-p1000", p1000), ("scale-p2000", p2000)] {
        for part in 0..parts {
            for k in 0..(1 + part % 3) {
                pending.push(
                    p.enqueue(
                        topic,
                        record(Some(part), format!("k{part}-{k}"), b"{\"v\":1}".to_vec()),
                    )
                    .await?,
                );
            }
        }
    }
    for d in pending {
        d.await?;
    }
    p.close().await?;
    Ok(())
}

/// Live members: SCALE_MEMBERS consumers each in their own group on scale-1m
/// (plus two in one shared group), until killed.
async fn hold(client: &Client) -> Res<()> {
    let n = env("SCALE_MEMBERS", 20);
    let mut tasks = Vec::new();
    for i in 0..n {
        let group = if i < 2 {
            "scale-g-live-shared".to_string()
        } else {
            format!("scale-g-live-{i:03}")
        };
        let mut stream = client
            .consume_group(&GroupConsumeOptions {
                group,
                topic: "scale-1m".into(),
                reset: StartOffset::Earliest,
                follow: true,
                read_committed: false,
            })
            .await?;
        tasks.push(tokio::spawn(async move {
            // Read a little, commit, then idle but stay in the group.
            if let Ok(Some(batch)) = stream.next_batch().await {
                let mut last = std::collections::BTreeMap::new();
                for r in &batch {
                    last.insert(r.partition, r.offset + 1);
                }
                let offsets: Vec<(i32, i64)> = last.into_iter().collect();
                let _ = stream.commit(&offsets).await;
            }
            std::future::pending::<()>().await;
        }));
    }
    eprintln!("{n} live members running; kill to stop");
    std::future::pending::<()>().await;
    Ok(())
}

async fn teardown(kafka: &krafka::Kafka) -> Res<()> {
    let admin = kafka.admin().default_api_timeout(Duration::from_secs(120));
    let names: Vec<String> = admin
        .list_topics(ListTopicsOptions::default())
        .await?
        .into_iter()
        .filter(|t| t.starts_with("scale-"))
        .collect();
    for chunk in names.chunks(250) {
        let res = admin
            .delete_topics(chunk, DeleteTopicsOptions::default())
            .await?;
        for (n, r) in res {
            if let Err(e) = r {
                eprintln!("delete {n}: {e}");
            }
        }
    }
    eprintln!("deleted {} topics", names.len());
    let per_broker = admin.list_consumer_groups(Default::default()).await?;
    let groups: Vec<String> = per_broker
        .into_values()
        .flatten()
        .flatten()
        .map(|g| g.group_id)
        .filter(|g| g.starts_with("scale-"))
        .collect();
    for chunk in groups.chunks(200) {
        let res = admin
            .delete_consumer_groups(chunk, DeleteConsumerGroupsOptions::default())
            .await?;
        for (n, r) in res {
            if let Err(e) = r {
                eprintln!("delete group {n}: {e}");
            }
        }
    }
    eprintln!("deleted {} groups", groups.len());
    Ok(())
}
