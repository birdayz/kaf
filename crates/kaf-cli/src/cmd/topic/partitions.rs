//! `kaf topic update` (CreatePartitions, AlterPartitionReassignments) and
//! `kaf topic truncate` (DeleteRecords).

use std::io::{self, IsTerminal};

use clap::Args;
use kaf_core::topics::{
    TruncateBefore, TruncateOutcome, TruncatePlan, apply_truncate, now_ms, plan_truncate,
};
use serde::Serialize;

use super::{emit, ensure_writable, hint, notice};
use crate::Ctx;
use crate::confirm::confirm;
use crate::output::{Cell, Column, Style, Table, group_digits};

#[derive(Args)]
pub struct UpdateArgs {
    topic: String,
    /// New total number of partitions (partition counts only grow)
    #[arg(short = 'p', long)]
    partitions: Option<i32>,
    /// Replica lists as JSON, first broker = preferred leader, e.g.
    /// '[[1,2,3],[2,3,1]]'. With -p: one list per new partition. Without -p:
    /// one list per existing partition, in partition order (reassignment).
    #[arg(long, value_name = "JSON")]
    partition_assignments: Option<String>,
    /// Validate and show the plan without changing anything
    #[arg(long)]
    dry_run: bool,
}

#[derive(Serialize)]
struct PartitionsAdded {
    topic: String,
    partitions_before: i32,
    partitions_after: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    assignments: Option<Vec<Vec<i32>>>,
    dry_run: bool,
}

#[derive(Serialize)]
struct Reassignment {
    partition: i32,
    current: Vec<i32>,
    target: Vec<i32>,
    changed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

fn parse_assignments(json: &str) -> anyhow::Result<Vec<Vec<i32>>> {
    let a: Vec<Vec<i32>> = serde_json::from_str(json).map_err(|e| {
        anyhow::anyhow!(
            "invalid --partition-assignments: {e}\nhint: expected a JSON array of broker ID arrays, e.g. '[[1,2],[2,1]]'"
        )
    })?;
    if a.is_empty() {
        anyhow::bail!("--partition-assignments is empty");
    }
    for (i, r) in a.iter().enumerate() {
        if r.is_empty() {
            anyhow::bail!("--partition-assignments: entry {i} has no brokers");
        }
        let mut sorted = r.clone();
        sorted.sort_unstable();
        sorted.dedup();
        if sorted.len() != r.len() {
            anyhow::bail!("--partition-assignments: entry {i} names a broker twice: {r:?}");
        }
    }
    Ok(a)
}

pub async fn update(ctx: &Ctx, a: UpdateArgs) -> anyhow::Result<()> {
    if !a.dry_run {
        ensure_writable(ctx)?;
    }
    let assignments = a
        .partition_assignments
        .as_deref()
        .map(parse_assignments)
        .transpose()?;
    let client = ctx.connect().await?;
    let current = client.describe_partitions(&a.topic).await.map_err(hint)?;
    let count = current.len() as i32;

    if let Some(total) = a.partitions {
        if total <= count {
            anyhow::bail!(
                "topic {} has {count} partitions; partition counts can only grow (requested {total})",
                a.topic
            );
        }
        client
            .create_partitions(&a.topic, total, assignments.as_deref(), a.dry_run)
            .await
            .map_err(hint)?;
        notice(format!(
            "{} topic {}: {count} → {total} partitions.",
            if a.dry_run {
                "Dry run: would update"
            } else {
                "Updated"
            },
            a.topic
        ));
        emit(
            ctx,
            &PartitionsAdded {
                topic: a.topic,
                partitions_before: count,
                partitions_after: total,
                assignments,
                dry_run: a.dry_run,
            },
        )?;
        return Ok(());
    }

    let Some(targets) = assignments else {
        anyhow::bail!(
            "nothing to do: pass -p N to add partitions and/or --partition-assignments JSON"
        );
    };
    if targets.len() != current.len() {
        anyhow::bail!(
            "--partition-assignments has {} entries, but topic {} has {count} partitions; \
             without -p give one replica list per existing partition",
            targets.len(),
            a.topic
        );
    }
    let mut plan: Vec<Reassignment> = current
        .iter()
        .zip(targets)
        .map(|(p, target)| Reassignment {
            partition: p.partition,
            changed: p.replicas != target,
            current: p.replicas.clone(),
            target,
            error: None,
        })
        .collect();
    let changed: Vec<(i32, Vec<i32>)> = plan
        .iter()
        .filter(|r| r.changed)
        .map(|r| (r.partition, r.target.clone()))
        .collect();
    let table = reassignment_table(&plan);
    if a.dry_run {
        ctx.out.list(&plan, table, |r| r.partition.to_string())?;
        notice(format!(
            "Dry run: would reassign {} of {count} partitions.",
            changed.len()
        ));
        return Ok(());
    }
    if changed.is_empty() {
        notice("Nothing to do: every partition already has these replicas.");
        emit(ctx, &plan)?;
        return Ok(());
    }
    if io::stderr().is_terminal() {
        ctx.out.write_table(&mut io::stderr().lock(), &table)?;
    }
    let results = client
        .reassign_partitions(&a.topic, &changed)
        .await
        .map_err(hint)?;
    let mut failed = Vec::new();
    for (p, r) in results {
        if let Err(e) = r {
            failed.push(format!("partition {p}: {e}"));
            if let Some(row) = plan.iter_mut().find(|r| r.partition == p) {
                row.error = Some(e.to_string());
            }
        }
    }
    emit(ctx, &plan)?;
    if !failed.is_empty() {
        anyhow::bail!("reassignment failed for {}", failed.join("; "));
    }
    notice(format!(
        "Started reassignment of {} partition(s) of {}; follow progress with `kaf topic describe {}`.",
        changed.len(),
        a.topic,
        a.topic
    ));
    Ok(())
}

fn reassignment_table(plan: &[Reassignment]) -> Table {
    let join = |v: &[i32]| v.iter().map(i32::to_string).collect::<Vec<_>>().join(",");
    let mut t = Table::new(vec![
        Column::right("PARTITION"),
        Column::left("CURRENT"),
        Column::left("TARGET"),
    ]);
    for r in plan {
        let style = if r.changed { Style::Warn } else { Style::Muted };
        t.row(vec![
            Cell::int(r.partition.into()),
            Cell::text(join(&r.current)),
            Cell::text(join(&r.target)).style(style),
        ]);
    }
    t
}

#[derive(Args)]
pub struct TruncateArgs {
    topic: String,
    /// Delete records before this: an offset, an RFC 3339 time
    /// (2026-12-08T09:00:00Z), a relative time (-1h, -7d) or `end`.
    /// Plain integers are offsets. [default: end, i.e. all records]
    #[arg(long, allow_hyphen_values = true, value_name = "OFFSET|TIME")]
    before: Option<String>,
    /// Only these partitions (comma-separated or repeated)
    #[arg(
        short = 'p',
        long = "partitions",
        alias = "partition",
        value_delimiter = ','
    )]
    partitions: Vec<i32>,
    /// Show the plan, delete nothing
    #[arg(long)]
    dry_run: bool,
}

#[derive(Serialize)]
struct Truncated<'a> {
    plan: &'a TruncatePlan,
    results: Vec<TruncateOutcome>,
}

pub async fn truncate(ctx: &Ctx, a: TruncateArgs) -> anyhow::Result<()> {
    if !a.dry_run {
        ensure_writable(ctx)?;
    }
    let before = match &a.before {
        Some(b) => TruncateBefore::parse(b, now_ms())?,
        None => TruncateBefore::End,
    };
    let client = ctx.connect().await?;
    let plan = plan_truncate(&client, &a.topic, &a.partitions, before)
        .await
        .map_err(|e| match e {
            kaf_core::topics::TopicOpError::Client(c) => hint(c),
            e => e.into(),
        })?;
    let table = plan_table(&plan);
    let n = plan.effective().count();
    let summary = format!(
        "≈{} records from {n} partition{} of {}",
        group_digits(plan.records_deleted()),
        if n == 1 { "" } else { "s" },
        plan.topic
    );

    if a.dry_run {
        ctx.out.object(&plan, |w| ctx.out.write_table(w, &table))?;
        notice(format!("Dry run: would delete {summary}; nothing deleted."));
        return Ok(());
    }
    if n == 0 {
        notice(format!("Nothing to delete in {}.", plan.topic));
        emit(
            ctx,
            &Truncated {
                plan: &plan,
                results: Vec::new(),
            },
        )?;
        return Ok(());
    }
    if !ctx.yes && io::stderr().is_terminal() {
        ctx.out.write_table(&mut io::stderr().lock(), &table)?;
    }
    if !confirm(&format!("Delete {summary}?"), ctx.yes)? {
        anyhow::bail!("aborted; nothing deleted");
    }
    let results = apply_truncate(&client, &plan).await?;
    let failed: Vec<String> = results
        .iter()
        .filter_map(|r| {
            r.error
                .as_ref()
                .map(|e| format!("partition {}: {e}", r.partition))
        })
        .collect();
    emit(
        ctx,
        &Truncated {
            plan: &plan,
            results,
        },
    )?;
    if !failed.is_empty() {
        anyhow::bail!("truncate failed for {}", failed.join("; "));
    }
    notice(format!("Deleted {summary}."));
    Ok(())
}

fn plan_table(plan: &TruncatePlan) -> Table {
    let mut t = Table::new(vec![
        Column::right("PARTITION"),
        Column::right("LOW"),
        Column::right("HIGH"),
        Column::right("NEW LOW"),
        Column::right("DELETES"),
    ]);
    for p in &plan.partitions {
        let deletes =
            Cell::int(p.records_deleted).human(format!("≈{}", group_digits(p.records_deleted)));
        t.row(vec![
            Cell::int(p.partition.into()),
            Cell::int(p.low_watermark),
            Cell::int(p.high_watermark),
            Cell::int(p.delete_before).style(Style::Strong),
            if p.records_deleted > 0 {
                deletes.style(Style::Bad)
            } else {
                deletes.style(Style::Muted)
            },
        ]);
    }
    t
}

#[cfg(test)]
mod tests {
    #[test]
    fn assignments_json() {
        assert_eq!(
            super::parse_assignments("[[1,2],[2,1]]").unwrap(),
            vec![vec![1, 2], vec![2, 1]]
        );
        for bad in ["", "[]", "[[]]", "[[1,1]]", "{\"0\":[1]}", "[1,2]"] {
            assert!(super::parse_assignments(bad).is_err(), "{bad}");
        }
    }
}
