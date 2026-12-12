//! `kaf cache ls|clear|warm` (RFC 0010 "Size budget and eviction").

use std::io::{IsTerminal, Write};
use std::sync::Arc;

use anyhow::{Context, bail};
use clap::{Args, Subcommand};
use kaf_core::cache::{CacheMode, CacheSettings, CachedTopic, TopicUsage, WarmProgress};
use kaf_core::client::records::ConsumeOptions;
use kaf_core::record::offset::parse_start_offset;
use kaf_core::time::now_ms;

use crate::Ctx;
use crate::cmd::topic::human_bytes;
use crate::output::{Cell, Column, Style, Table};

#[derive(Subcommand)]
pub enum CacheCmd {
    /// Show what the record cache holds, per cluster and topic
    #[command(visible_alias = "list")]
    Ls,
    /// Remove cached records: everything, one cluster's (-c), or one topic's
    Clear(ClearArgs),
    /// Prefetch a topic into the cache for fast browsing
    Warm(WarmArgs),
}

impl CacheCmd {
    pub fn needs_cluster(&self) -> bool {
        matches!(self, Self::Warm(_))
    }
}

#[derive(Args)]
pub struct ClearArgs {
    /// Only this topic (name or topic ID)
    topic: Option<String>,
    /// Cluster ID to clear (as shown by `kaf cache ls`) instead of resolving
    /// the selected cluster with a broker round trip
    #[arg(long, value_name = "ID")]
    cluster_id: Option<String>,
    /// Clear the caches of every cluster
    #[arg(long, conflicts_with = "cluster_id")]
    all: bool,
}

#[derive(Args)]
pub struct WarmArgs {
    topic: String,
    /// Where to start: oldest, an offset, a time (RFC 3339, @EPOCH_MS) or a
    /// relative time (-1h) [default: oldest]
    #[arg(long, value_name = "WHERE", allow_hyphen_values = true)]
    from: Option<String>,
    /// Partitions to prefetch (comma separated) [default: all]
    #[arg(short = 'p', long, value_delimiter = ',', value_name = "P")]
    partitions: Vec<i32>,
    /// Parallel fetches
    #[arg(long, default_value_t = 8, value_name = "N")]
    parallel: usize,
    /// Prefetch what Kafka returns for read_committed readers
    #[arg(long)]
    read_committed: bool,
}

pub async fn run(ctx: &Ctx, cmd: CacheCmd) -> anyhow::Result<()> {
    match cmd {
        CacheCmd::Ls => ls(ctx),
        CacheCmd::Clear(a) => clear(ctx, a).await,
        CacheCmd::Warm(a) => warm(ctx, a).await,
    }
}

fn settings(ctx: &Ctx) -> anyhow::Result<CacheSettings> {
    let profile = ctx.profile()?;
    CacheSettings::resolve(&ctx.config, &profile.cluster).map_err(|e| anyhow::anyhow!("{e}"))
}

fn open(ctx: &Ctx) -> anyhow::Result<(CacheSettings, kaf_core::cache::RecordCache)> {
    let s = settings(ctx)?;
    let cache = s
        .open()
        .with_context(|| format!("cannot open the cache directory {}", s.dir.display()))?;
    Ok((s, cache))
}

fn ls(ctx: &Ctx) -> anyhow::Result<()> {
    let (s, cache) = open(ctx)?;
    let usage = cache.usage()?;
    let mut t = Table::new(vec![
        Column::left("CLUSTER"),
        Column::left("TOPIC"),
        Column::right("PARTITIONS"),
        Column::right("OFFSETS"),
        Column::right("SIZE"),
        Column::right("SEGMENTS").priority(2),
        Column::left("LAST ACCESS").priority(1),
        Column::left("TOPIC ID").priority(3),
    ]);
    let now = kaf_core::time::now_ms() / 1000;
    for u in &usage {
        t.row(vec![
            Cell::text(&u.cluster_id),
            Cell::text(u.topic.clone().unwrap_or_else(|| "?".into())),
            Cell::int(u.partitions as i64),
            Cell::int(u.offsets),
            Cell::text(u.bytes.to_string())
                .human(human_bytes(i64::try_from(u.bytes).unwrap_or(i64::MAX))),
            Cell::int(u.segments as i64),
            Cell::text(rfc3339(u.last_access)).human(ago(now - u.last_access, u.last_access)),
            Cell::text(&u.topic_id).style(Style::Muted),
        ]);
    }
    if ctx.out.tty && ctx.out.format.is_none() {
        let total = cache.total_bytes();
        let budget = if s.max_size == u64::MAX {
            "unlimited".to_string()
        } else {
            human_bytes(i64::try_from(s.max_size).unwrap_or(i64::MAX))
        };
        eprintln!(
            "{} used of {budget} in {}{}",
            human_bytes(i64::try_from(total).unwrap_or(i64::MAX)),
            s.dir.display(),
            if s.cluster_enabled {
                ""
            } else {
                " (this cluster has cache: false)"
            }
        );
    }
    // Machine formats get exact RFC 3339 times, not epoch seconds (RFC 0009).
    let rows: Vec<UsageRow> = usage.iter().map(UsageRow::from).collect();
    ctx.out.list(&rows, t, |u: &UsageRow| {
        format!(
            "{}/{}",
            u.cluster_id,
            u.topic.clone().unwrap_or_else(|| u.topic_id.clone())
        )
    })?;
    Ok(())
}

/// UTC RFC 3339 of Unix seconds; empty when never accessed.
fn rfc3339(secs: i64) -> String {
    if secs == 0 {
        String::new()
    } else {
        kaf_core::time::format_utc(secs.saturating_mul(1000))
    }
}

/// `TopicUsage` as printed by `-o json|jsonl|yaml`.
#[derive(serde::Serialize)]
struct UsageRow {
    cluster_id: String,
    topic_id: String,
    topic: Option<String>,
    partitions: usize,
    bytes: u64,
    segments: usize,
    offsets: i64,
    /// RFC 3339, UTC; null when never accessed.
    last_access: Option<String>,
}

impl From<&TopicUsage> for UsageRow {
    fn from(u: &TopicUsage) -> Self {
        Self {
            cluster_id: u.cluster_id.clone(),
            topic_id: u.topic_id.clone(),
            topic: u.topic.clone(),
            partitions: u.partitions,
            bytes: u.bytes,
            segments: u.segments,
            offsets: u.offsets,
            last_access: Some(rfc3339(u.last_access)).filter(|s| !s.is_empty()),
        }
    }
}

fn ago(secs: i64, at: i64) -> String {
    if at == 0 {
        return "-".into();
    }
    match secs {
        s if s < 90 => "just now".into(),
        s if s < 5400 => format!("{}m ago", s / 60),
        s if s < 129_600 => format!("{}h ago", s / 3600),
        s => format!("{}d ago", s / 86_400),
    }
}

async fn clear(ctx: &Ctx, a: ClearArgs) -> anyhow::Result<()> {
    let (s, cache) = open(ctx)?;
    let cluster = if a.all
        || (a.topic.is_none()
            && a.cluster_id.is_none()
            && ctx.overrides.cluster.is_none()
            && ctx.overrides.brokers.is_none())
    {
        None
    } else if let Some(id) = a.cluster_id {
        Some(id)
    } else {
        let client = ctx.connect().await.context(
            "cannot reach the cluster to learn its ID; pass --cluster-id (see `kaf cache ls`) or --all",
        )?;
        Some(client.cluster_id().await?)
    };
    let what = match (&cluster, &a.topic) {
        (None, None) => format!("all cached records in {}", s.dir.display()),
        (Some(c), None) => format!("all cached records of cluster {c}"),
        (c, Some(t)) => format!(
            "cached records of topic {t}{}",
            c.as_ref()
                .map(|c| format!(" in cluster {c}"))
                .unwrap_or_default()
        ),
    };
    if !crate::confirm::confirm(&format!("Remove {what}?"), ctx.yes)? {
        bail!("not clearing the cache");
    }
    let freed = cache.clear(cluster.as_deref(), a.topic.as_deref())?;
    eprintln!(
        "Removed {}.",
        human_bytes(i64::try_from(freed).unwrap_or(i64::MAX))
    );
    Ok(())
}

async fn warm(ctx: &Ctx, a: WarmArgs) -> anyhow::Result<()> {
    if ctx.cache_mode == CacheMode::Off {
        bail!("--cache off contradicts `cache warm`");
    }
    let s = settings(ctx)?;
    if !s.cluster_enabled {
        bail!("this cluster has cache: false in the config; remove it to cache its records");
    }
    let cache = s
        .open()
        .with_context(|| format!("cannot open the cache directory {}", s.dir.display()))?;
    let client = Arc::new(ctx.connect().await?);
    let start = match &a.from {
        Some(w) => parse_start_offset(w, now_ms())?,
        None => kaf_core::client::StartOffset::Earliest,
    };
    let plan = client
        .plan_consume(&ConsumeOptions {
            topic: a.topic.clone(),
            partitions: (!a.partitions.is_empty()).then(|| a.partitions.clone()),
            start,
            follow: false,
            read_committed: a.read_committed,
        })
        .await?;
    let ranges: Vec<(i32, std::ops::Range<i64>)> = plan
        .iter()
        .filter_map(|r| Some((r.partition, r.start?..r.end?)))
        .collect();
    let topic = CachedTopic::open(client.clone(), Some(cache), &a.topic, a.read_committed).await?;
    if !topic.is_cached() {
        bail!(
            "topic {} has no topic ID (Kafka before 2.8), so its records cannot be cached safely",
            a.topic
        );
    }
    let tty = std::io::stderr().is_terminal();
    let started = std::time::Instant::now();
    let progress = move |p: WarmProgress| {
        if tty {
            let pct = if p.total > 0 {
                p.done * 100 / p.total
            } else {
                100
            };
            eprint!(
                "\r{pct:>3}%  {} / {} offsets, {} records",
                p.done, p.total, p.records
            );
            let _ = std::io::stderr().flush();
        }
    };
    let done = topic.warm(&ranges, a.parallel, &progress).await?;
    if tty {
        eprintln!();
    }
    let secs = started.elapsed().as_secs_f64().max(0.001);
    eprintln!(
        "Cached {} records ({} offsets) of {} in {secs:.1}s ({:.0} records/s); {} fetched from Kafka.",
        done.records,
        done.total,
        a.topic,
        done.records as f64 / secs,
        human_bytes(i64::try_from(topic.stats().snapshot().fetched_bytes).unwrap_or(i64::MAX)),
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn last_access_is_rfc3339_not_epoch() {
        assert_eq!(rfc3339(1_797_035_368), "2026-12-12T00:29:28.000Z");
        assert_eq!(rfc3339(0), "");
        assert_eq!(ago(30, 5), "just now");
        assert_eq!(ago(7200, 5), "2h ago");
    }
}
