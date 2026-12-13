//! `kaf topic ...` and `kaf topics` (RFC 0002 "Topics", kaf 0.2 audit T1-T7).

mod config;
mod create;
pub(crate) mod describe;
mod partition_check;
mod partitions;

use std::io::IsTerminal;

use clap::{Args, Subcommand};
use kaf_core::client::Error as ClientError;
use kaf_core::partition::Partitioner;
use kaf_core::topics::{glob_match, is_glob};
use serde::Serialize;

use crate::Ctx;
use crate::output::{Cell, Column, Style, Table};

#[derive(Args)]
pub struct ListArgs {
    /// Only topics matching this name or glob (`*`, `?`)
    pattern: Option<String>,
    /// Include internal topics such as __consumer_offsets
    #[arg(long)]
    internal: bool,
}

#[derive(Subcommand)]
pub enum TopicCmd {
    /// List topics
    #[command(visible_alias = "list")]
    Ls(ListArgs),
    /// Show partitions, offsets, size and configs of a topic
    Describe(describe::DescribeArgs),
    /// Create a topic
    Create(create::CreateArgs),
    /// Delete topics (names or globs), after a preview and confirmation
    #[command(visible_alias = "rm")]
    Delete(create::DeleteArgs),
    /// Set one config of a topic; other configs are left untouched
    AddConfig(config::AddConfigArgs),
    /// Remove config overrides from a topic, reverting them to the default
    RmConfig(config::RmConfigArgs),
    /// Set several configs of a topic: k=v[,k=v] [k=v ...]
    SetConfig(config::SetConfigArgs),
    /// Add partitions or reassign replicas
    Update(partitions::UpdateArgs),
    /// Delete records from the start of partitions (DeleteRecords)
    Truncate(partitions::TruncateArgs),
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
    /// Find which client's partitioner explains where keys landed
    PartitionCheck(partition_check::Args),
    /// Lag of every consumer group with offsets on the topic
    Lag(super::group::TopicLagArgs),
}

pub async fn run(ctx: &Ctx, cmd: TopicCmd) -> anyhow::Result<()> {
    match cmd {
        TopicCmd::Ls(a) => list(ctx, a).await,
        TopicCmd::Describe(a) => describe::run(ctx, a).await,
        TopicCmd::Create(a) => create::create(ctx, a).await,
        TopicCmd::Delete(a) => create::delete(ctx, a).await,
        TopicCmd::AddConfig(a) => config::add(ctx, a).await,
        TopicCmd::RmConfig(a) => config::rm(ctx, a).await,
        TopicCmd::SetConfig(a) => config::set(ctx, a).await,
        TopicCmd::Update(a) => partitions::update(ctx, a).await,
        TopicCmd::Truncate(a) => partitions::truncate(ctx, a).await,
        TopicCmd::PartitionFor {
            topic,
            key,
            partitioner,
            partitions,
        } => partition_for(ctx, &topic, &key, partitioner, partitions).await,
        TopicCmd::PartitionCheck(a) => partition_check::run(ctx, a).await,
        TopicCmd::Lag(a) => super::group::topic_lag(ctx, a).await,
    }
}

pub async fn list(ctx: &Ctx, args: ListArgs) -> anyhow::Result<()> {
    let client = ctx.connect().await?;
    let mut topics = client.list_topics(args.internal).await?;
    if let Some(p) = &args.pattern {
        if is_glob(p) {
            topics.retain(|t| glob_match(p, &t.name));
        } else {
            topics.retain(|t| &t.name == p);
        }
    }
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

/// Fails early for clusters marked `read-only: true` (RFC 0002).
pub(crate) fn ensure_writable(ctx: &Ctx) -> anyhow::Result<()> {
    let p = ctx.profile()?;
    if p.cluster.read_only {
        anyhow::bail!(
            "cluster {} is read-only (read-only: true in the config); refusing to modify it",
            p.display_name()
        );
    }
    Ok(())
}

/// A human summary line on stderr, only when stderr is a terminal
/// (RFC 0009 principle 1).
fn notice(msg: impl AsRef<str>) {
    if std::io::stderr().is_terminal() {
        eprintln!("{}", msg.as_ref());
    }
}

/// Prints the machine-readable result of a mutation, only with -o json/jsonl/yaml.
fn emit<T: Serialize>(ctx: &Ctx, value: &T) -> std::io::Result<()> {
    ctx.out.object(value, |_| Ok(()))
}

/// Adds a hint to client errors that have an obvious next step.
pub(crate) fn hint(e: ClientError) -> anyhow::Error {
    let hint = match &e {
        ClientError::TopicNotFound(_) => Some("run `kaf topics` to list topics"),
        ClientError::Broker { code, .. } => match code {
            3 => Some("run `kaf topics` to list topics"),
            29 | 31 => Some("the principal lacks the ACL for this operation"),
            36 => Some("use `kaf topic describe` to inspect it"),
            37 => Some("partition counts can only grow"),
            38 => Some(
                "the replication factor exceeds the number of brokers; omit -r to use the broker default",
            ),
            40 => Some("check the config name and value; see `kaf topic describe T --all-configs`"),
            73 => Some("the broker has delete.topic.enable=false"),
            _ => None,
        },
        _ => None,
    };
    match hint {
        Some(h) => crate::exit::with_message(e.clone(), format!("{e}\nhint: {h}")),
        None => e.into(),
    }
}

/// `3.4 GiB`: the shared binary-size formatter (also used by the TUI).
pub(crate) fn human_bytes(n: i64) -> String {
    kaf_core::units::binary_size_signed(n)
}

#[derive(Serialize)]
struct Placement {
    partitioner: &'static str,
    /// `None` (null): the client picks a random partition (empty key, librdkafka).
    partition: Option<i32>,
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
            partition: p.partition_of(key.as_bytes(), n),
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
            match r.partition {
                Some(p) => Cell::int(p.into()),
                None => Cell::text("random"),
            }
            .style(if r.default {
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
    ctx.out.list(&rows, t, |r| {
        r.partition
            .map_or_else(|| "random".to_string(), |p| p.to_string())
    })?;
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn cli_definition_is_valid() {
        // Catches flag clashes with global flags (e.g. --config) at test time.
        <crate::Cli as clap::CommandFactory>::command().debug_assert();
    }

    #[test]
    fn bytes() {
        assert_eq!(super::human_bytes(0), "0 B");
        assert_eq!(super::human_bytes(1023), "1023 B");
        assert_eq!(super::human_bytes(1536), "1.5 KiB");
        assert_eq!(super::human_bytes(3_650_722_201), "3.4 GiB");
        assert_eq!(super::human_bytes(1024 * 1024 - 1), "1.0 MiB");
        assert_eq!(super::human_bytes(150 * 1024), "150 KiB");
    }
}
