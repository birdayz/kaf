//! `kaf topic create` and `kaf topic delete` (audit T4).

use std::io::{self, IsTerminal};

use clap::Args;
use kaf_core::client::NewTopicSpec;
use kaf_core::topics::{parse_config_pair, resolve_topics};
use serde::Serialize;

use super::{emit, ensure_writable, hint, notice};
use crate::Ctx;
use crate::confirm::confirm;
use crate::output::{Cell, Column, Style, Table, group_digits};

#[derive(Args)]
pub struct CreateArgs {
    name: String,
    /// Number of partitions [default: broker default (num.partitions)]
    #[arg(short = 'p', long)]
    partitions: Option<i32>,
    /// Replication factor [default: broker default (default.replication.factor)]
    #[arg(short = 'r', long = "replicas", visible_alias = "replication-factor")]
    replicas: Option<i16>,
    /// Topic config KEY=VALUE (repeatable); the value is taken verbatim.
    /// (`--config` is the global config-file flag, hence the longer name.)
    #[arg(long = "topic-config", value_name = "KEY=VALUE", value_parser = config_pair)]
    configs: Vec<(String, String)>,
    /// Shortcut for --topic-config cleanup.policy=compact
    #[arg(long)]
    compact: bool,
    /// Let the broker validate the request without creating the topic
    #[arg(long)]
    dry_run: bool,
}

fn config_pair(s: &str) -> Result<(String, String), String> {
    parse_config_pair(s).map_err(|e| e.to_string())
}

#[derive(Serialize)]
struct Created {
    topic: String,
    /// `None` = broker default.
    partitions: Option<i32>,
    replication_factor: Option<i16>,
    configs: Vec<ConfigKv>,
    dry_run: bool,
}

#[derive(Serialize)]
struct ConfigKv {
    name: String,
    value: String,
}

pub async fn create(ctx: &Ctx, a: CreateArgs) -> anyhow::Result<()> {
    ensure_writable(ctx)?;
    let mut configs = a.configs;
    if a.compact {
        if let Some((_, v)) = configs.iter().find(|(k, _)| k == "cleanup.policy") {
            anyhow::bail!(
                "--compact conflicts with --topic-config cleanup.policy={v}; use one of them"
            );
        }
        configs.push(("cleanup.policy".into(), "compact".into()));
    }
    let mut seen = std::collections::BTreeSet::new();
    if let Some((dup, _)) = configs.iter().find(|(k, _)| !seen.insert(k.clone())) {
        anyhow::bail!("--topic-config {dup} is given more than once");
    }
    if let Some(p) = a.partitions
        && p < 1
    {
        anyhow::bail!("--partitions must be at least 1, got {p}");
    }
    if let Some(r) = a.replicas
        && r < 1
    {
        anyhow::bail!("--replicas must be at least 1, got {r}");
    }
    let spec = NewTopicSpec {
        name: a.name.clone(),
        partitions: a.partitions.unwrap_or(-1),
        replication_factor: a.replicas.unwrap_or(-1),
        configs: configs.clone(),
    };
    let client = ctx.connect().await?;
    // Waits until metadata lists the topic, so `create && produce` works.
    client
        .create_topic_and_wait(&spec, a.dry_run)
        .await
        .map_err(hint)?;
    let what = |o: Option<String>| o.unwrap_or_else(|| "broker default".into());
    notice(format!(
        "{} topic {} (partitions: {}, replication factor: {}{}).",
        if a.dry_run {
            "Dry run: would create"
        } else {
            "Created"
        },
        a.name,
        what(a.partitions.map(|p| p.to_string())),
        what(a.replicas.map(|r| r.to_string())),
        if configs.is_empty() {
            String::new()
        } else {
            format!(
                ", configs: {}",
                configs
                    .iter()
                    .map(|(k, v)| format!("{k}={v}"))
                    .collect::<Vec<_>>()
                    .join(" ")
            )
        }
    ));
    emit(
        ctx,
        &Created {
            topic: a.name,
            partitions: a.partitions,
            replication_factor: a.replicas,
            configs: configs
                .into_iter()
                .map(|(name, value)| ConfigKv { name, value })
                .collect(),
            dry_run: a.dry_run,
        },
    )?;
    Ok(())
}

#[derive(Args)]
pub struct DeleteArgs {
    /// Topic names or globs (`tmp-*`); globs never match internal topics
    #[arg(required = true, value_name = "TOPIC")]
    topics: Vec<String>,
    /// Show what would be deleted, delete nothing
    #[arg(long)]
    dry_run: bool,
}

#[derive(Serialize)]
struct DeleteRow {
    name: String,
    partitions: i32,
    replication_factor: i32,
    /// Sum of HWM-LWM; `None` if offsets could not be read.
    approximate_records: Option<i64>,
}

#[derive(Serialize)]
struct Deleted {
    topic: String,
    deleted: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

pub async fn delete(ctx: &Ctx, a: DeleteArgs) -> anyhow::Result<()> {
    if !a.dry_run {
        ensure_writable(ctx)?;
    }
    let client = ctx.connect().await?;
    let all = client.list_topics(true).await?;
    let targets = resolve_topics(&all, &a.topics)?;

    let mut rows = Vec::with_capacity(targets.len());
    for t in &targets {
        let ids: Vec<i32> = (0..t.partitions).collect();
        let records = match client.watermarks(&t.name, &ids).await {
            Ok(m) => m
                .values()
                .map(|w| w.as_ref().ok().map(|w| w.high - w.low))
                .sum::<Option<i64>>(),
            Err(_) => None,
        };
        rows.push(DeleteRow {
            name: t.name.clone(),
            partitions: t.partitions,
            replication_factor: t.replication_factor,
            approximate_records: records,
        });
    }
    let table = preview_table(&rows);
    let total: i64 = rows.iter().filter_map(|r| r.approximate_records).sum();
    let summary = format!(
        "{} topic{} (≈{} records)",
        rows.len(),
        if rows.len() == 1 { "" } else { "s" },
        group_digits(total)
    );

    if a.dry_run {
        ctx.out.list(&rows, table, |r| r.name.clone())?;
        notice(format!("Dry run: would delete {summary}; nothing deleted."));
        return Ok(());
    }

    if !ctx.yes && io::stderr().is_terminal() {
        ctx.out.write_table(&mut io::stderr().lock(), &table)?;
    }
    let internal = targets.iter().filter(|t| t.is_internal).count();
    let question = if internal > 0 {
        format!("Delete {summary}, including {internal} INTERNAL topic(s)?")
    } else {
        format!("Delete {summary}?")
    };
    if !confirm(&question, ctx.yes)? {
        anyhow::bail!("aborted; nothing deleted");
    }

    let names: Vec<String> = rows.into_iter().map(|r| r.name).collect();
    let results = client.delete_topics(&names).await?;
    let mut failed = Vec::new();
    let mut out = Vec::with_capacity(results.len());
    for (topic, r) in results {
        match r {
            Ok(()) => {
                notice(format!("Deleted topic {topic}."));
                out.push(Deleted {
                    topic,
                    deleted: true,
                    error: None,
                });
            }
            Err(e) => {
                failed.push(format!("{topic}: {e}"));
                out.push(Deleted {
                    topic,
                    deleted: false,
                    error: Some(e.to_string()),
                });
            }
        }
    }
    emit(ctx, &out)?;
    if !failed.is_empty() {
        anyhow::bail!(
            "{} of {} topics not deleted:\n  {}",
            failed.len(),
            out.len(),
            failed.join("\n  ")
        );
    }
    Ok(())
}

fn preview_table(rows: &[DeleteRow]) -> Table {
    let mut t = Table::new(vec![
        Column::left("NAME"),
        Column::right("PARTITIONS"),
        Column::right("REPLICAS"),
        Column::right("RECORDS"),
    ]);
    for r in rows {
        t.row(vec![
            Cell::text(r.name.clone()).style(Style::Bad),
            Cell::int(r.partitions.into()),
            Cell::int(r.replication_factor.into()),
            match r.approximate_records {
                Some(n) => Cell::int(n).human(format!("≈{}", group_digits(n))),
                None => Cell::text("").human("?").style(Style::Muted),
            },
        ]);
    }
    t
}
