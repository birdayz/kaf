use clap::{Args, Subcommand};
use kaf_core::partition::Partitioner;
use serde::Serialize;

use crate::Ctx;
use crate::output::{Cell, Column, Style, Table};

#[derive(Args)]
pub struct ListArgs {
    /// Include internal topics such as __consumer_offsets
    #[arg(long)]
    internal: bool,
}

#[derive(Subcommand)]
pub enum TopicCmd {
    /// List topics
    #[command(visible_alias = "list")]
    Ls(ListArgs),
    /// Show which partition a key maps to, per client partitioner
    PartitionFor {
        topic: String,
        key: String,
        /// Only this partitioner (default: all)
        #[arg(long)]
        partitioner: Option<Partitioner>,
        /// Partition count to assume instead of asking the cluster
        #[arg(long)]
        partitions: Option<i32>,
    },
}

pub async fn run(ctx: &Ctx, cmd: TopicCmd) -> anyhow::Result<()> {
    match cmd {
        TopicCmd::Ls(a) => list(ctx, a).await,
        TopicCmd::PartitionFor {
            topic,
            key,
            partitioner,
            partitions,
        } => partition_for(ctx, &topic, &key, partitioner, partitions).await,
    }
}

pub async fn list(ctx: &Ctx, args: ListArgs) -> anyhow::Result<()> {
    let client = ctx.connect().await?;
    let topics = client.list_topics(args.internal).await?;
    let mut t = Table::new(vec![
        Column::left("NAME"),
        Column::right("PARTITIONS"),
        Column::right("REPLICAS"),
    ]);
    for topic in &topics {
        let name_style = if topic.is_internal {
            Style::Muted
        } else {
            Style::Normal
        };
        let rf = Cell::int(topic.replication_factor.into());
        t.row(vec![
            Cell::text(topic.name.clone()).style(name_style),
            Cell::int(topic.partitions.into()),
            if topic.uneven_replication {
                rf.style(Style::Warn)
            } else {
                rf
            },
        ]);
    }
    ctx.out.list(&topics, t, |t| t.name.clone())?;
    Ok(())
}

#[derive(Serialize)]
struct Placement {
    partitioner: &'static str,
    partition: i32,
    default: bool,
}

async fn partition_for(
    ctx: &Ctx,
    topic: &str,
    key: &str,
    only: Option<Partitioner>,
    partitions: Option<i32>,
) -> anyhow::Result<()> {
    let n = match partitions {
        Some(n) if n > 0 => n,
        Some(n) => anyhow::bail!("--partitions must be positive, got {n}"),
        None => ctx.connect().await?.partition_count(topic).await?,
    };
    let profile = ctx.profile()?;
    let default: Partitioner = match &profile.cluster.partitioner {
        Some(p) => p.parse()?,
        None => Partitioner::Java,
    };
    let chosen: Vec<Partitioner> = match only {
        Some(p) => vec![p],
        None => Partitioner::ALL.to_vec(),
    };
    let rows: Vec<Placement> = chosen
        .iter()
        .map(|&p| Placement {
            partitioner: p.name(),
            partition: p.partition(key.as_bytes(), n),
            default: p == default,
        })
        .collect();
    let mut t = Table::new(vec![
        Column::left("PARTITIONER"),
        Column::right("PARTITION"),
        Column::left("DEFAULT"),
    ]);
    for r in &rows {
        t.row(vec![
            Cell::text(r.partitioner).style(if r.default {
                Style::Strong
            } else {
                Style::Normal
            }),
            Cell::int(r.partition.into()).style(if r.default {
                Style::Strong
            } else {
                Style::Normal
            }),
            Cell::text(r.default.to_string())
                .human(if r.default { "← cluster default" } else { "" })
                .style(Style::Accent),
        ]);
    }
    if ctx.out.tty && ctx.out.format.is_none() {
        eprintln!("{topic}: {n} partitions, key {key:?} ({} bytes)", key.len());
    }
    ctx.out.list(&rows, t, |r| r.partition.to_string())?;
    Ok(())
}
