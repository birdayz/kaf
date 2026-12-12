//! `kaf topic partition-check` (RFC 0006 "Verification").

use std::io::{IsTerminal, Write};

use clap::Args as ClapArgs;
use kaf_core::client::{ConsumeOptions, StartOffset};
use kaf_core::record::placement::PlacementCheck;
use serde::Serialize;

use crate::Ctx;
use crate::output::{Cell, Column, Format, Style, Table};

#[derive(ClapArgs)]
pub struct Args {
    topic: String,
    /// Records to read per partition (the most recent ones)
    #[arg(long, value_name = "N", default_value_t = 100)]
    sample: u32,
}

#[derive(Serialize)]
struct Row {
    partitioner: &'static str,
    matches: u64,
    percent: f64,
    explains: bool,
}

#[derive(Serialize)]
struct Summary {
    topic: String,
    partitions: i32,
    sample_per_partition: u32,
    keyed: u64,
    unkeyed: u64,
    explained_by: Vec<&'static str>,
    partitioners: Vec<Row>,
}

pub async fn run(ctx: &Ctx, a: Args) -> anyhow::Result<()> {
    if a.sample == 0 {
        anyhow::bail!("--sample must be at least 1");
    }
    let client = ctx.connect().await?;
    let partitions = client.partition_count(&a.topic).await?;
    let mut stream = client
        .consume(&ConsumeOptions {
            topic: a.topic.clone(),
            partitions: None,
            start: StartOffset::Tail(a.sample.into()),
            follow: false,
            read_committed: false,
        })
        .await?;
    let mut check = PlacementCheck::new(partitions);
    let read = async {
        while let Some(batch) = stream.next_batch().await? {
            for r in batch {
                check.observe(r.key.as_deref(), r.partition);
            }
        }
        anyhow::Ok(())
    }
    .await;
    stream.close().await.ok();
    read?;
    let report = check.report();

    let explained = |name: &str| report.explained_by.contains(&name);
    let mut t = Table::new(vec![
        Column::left("PARTITIONER"),
        Column::right("MATCHES"),
        Column::right("PERCENT"),
        Column::left("EXPLAINS"),
    ]);
    let rows: Vec<Row> = report
        .agreement
        .iter()
        .map(|g| Row {
            partitioner: g.partitioner,
            matches: g.matches,
            percent: g.percent,
            explains: explained(g.partitioner),
        })
        .collect();
    for r in &rows {
        let style = if r.explains {
            Style::Good
        } else {
            Style::Normal
        };
        t.row(vec![
            Cell::text(r.partitioner).style(style),
            Cell::int(r.matches as i64),
            Cell::text(format!("{:.1}", r.percent))
                .human(format!("{:.1}%", r.percent))
                .style(style),
            Cell::text(r.explains.to_string())
                .human(if r.explains { "✓" } else { "" })
                .style(Style::Good),
        ]);
    }

    let summary = Summary {
        topic: a.topic.clone(),
        partitions,
        sample_per_partition: a.sample,
        keyed: report.keyed,
        unkeyed: report.unkeyed,
        explained_by: report.explained_by.clone(),
        partitioners: rows,
    };
    if matches!(ctx.out.format, Some(Format::Json | Format::Yaml)) {
        ctx.out.object(&summary, |_| Ok(()))?;
    } else {
        ctx.out
            .list(&summary.partitioners, t, |r| r.partitioner.to_string())?;
    }
    if std::io::stderr().is_terminal() {
        let mut e = std::io::stderr().lock();
        writeln!(e, "{}", verdict(&summary))?;
    }
    Ok(())
}

/// The one-line answer, e.g. "98% of 480 keyed records are consistent with
/// librdkafka (2% unkeyed)".
fn verdict(s: &Summary) -> String {
    let total = s.keyed + s.unkeyed;
    if s.keyed == 0 {
        return format!(
            "{}: no keyed records among the {total} sampled; nothing to check.",
            s.topic
        );
    }
    if s.partitions == 1 {
        return format!("{}: has one partition, so placement says nothing.", s.topic);
    }
    let unkeyed = if s.unkeyed > 0 {
        format!(
            " ({:.0}% of the {total} sampled records are unkeyed)",
            s.unkeyed as f64 * 100.0 / total as f64
        )
    } else {
        String::new()
    };
    let best = s.partitioners.first().map_or(0.0, |r| r.percent);
    if s.explained_by.is_empty() {
        format!(
            "No known partitioner explains placement (best: {best:.0}% of {} keyed records){unkeyed}. The writer may use a custom partitioner or explicit partitions, or the partition count changed after the data was written.",
            s.keyed
        )
    } else {
        format!(
            "{best:.0}% of {} keyed records are consistent with {}{unkeyed}. Set `partitioner: {}` on this cluster to make produce and key lookups agree.",
            s.keyed,
            s.explained_by.join(" / "),
            s.explained_by[0]
        )
    }
}
