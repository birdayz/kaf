//! `kaf groups`, `kaf group ...` and `kaf topic lag` (RFC 0002 "Groups",
//! audit G1–G9).

use std::collections::BTreeMap;
use std::io::{self, IsTerminal, Write};

use anyhow::{Context, bail};
use clap::{Args, Subcommand};
use kaf_core::client::{
    Client, Error as ClientError, GroupDescription, GroupLag, LagBasis, OffsetTarget, PartitionLag,
    PartitionOutcome,
};
use serde::Serialize;

use super::topic::ensure_writable;
use crate::Ctx;
use crate::cmd::codec_args::DecodeArgs;
use crate::cmd::consume::OutputArgs;
use crate::output::{Cell, Column, Style, Table, bar, group_digits};

/// Width of inline lag bars.
const BAR_WIDTH: usize = 10;

#[derive(Args)]
pub struct ListArgs {
    /// Also show each group's total lag
    #[arg(long)]
    lag: bool,
    #[command(flatten)]
    basis: BasisArgs,
}

#[derive(Args)]
pub struct BasisArgs {
    /// Measure lag against the high watermark (read_uncommitted consumers)
    /// instead of the last stable offset. They differ only while a
    /// transaction is open.
    #[arg(long)]
    read_uncommitted: bool,
}

impl BasisArgs {
    fn basis(&self) -> LagBasis {
        if self.read_uncommitted {
            LagBasis::HighWatermark
        } else {
            LagBasis::LastStable
        }
    }
}

/// Exactly one way to choose partitions; there is no default (audit G2).
#[derive(Args)]
#[group(required = true, multiple = false)]
pub struct PartitionArgs {
    /// Partition (repeatable, or comma-separated)
    #[arg(
        short = 'p',
        long = "partition",
        value_delimiter = ',',
        value_name = "N"
    )]
    partitions: Vec<i32>,
    /// All partitions of the topic
    #[arg(long)]
    all_partitions: bool,
    /// Per-partition JSON, e.g. '{"0": 123, "1": "latest"}' (commit) or
    /// '["0", "1"]' (delete-offsets)
    #[arg(long, value_name = "JSON")]
    offset_map: Option<String>,
}

#[derive(Subcommand)]
pub enum GroupCmd {
    /// List consumer groups
    #[command(visible_alias = "list")]
    Ls(ListArgs),
    /// Show a group's members, committed offsets and lag
    Describe {
        group: String,
        /// Only these topics (repeatable, or comma-separated)
        #[arg(
            short = 't',
            long = "topic",
            value_delimiter = ',',
            value_name = "TOPIC"
        )]
        topics: Vec<String>,
        /// Hide the members section
        #[arg(long)]
        no_members: bool,
        #[command(flatten)]
        basis: BasisArgs,
    },
    /// Show the records at a group's committed offsets
    #[command(long_about = "Show the records at a group's committed offsets.\n\n\
        For each partition with a committed offset C, prints the records from \
        C-B through C+A (kaf 0.2 semantics), so by default the next record the \
        group will read. The group is never joined and nothing is committed. \
        Output follows -o like `kaf consume`.")]
    Peek {
        group: String,
        /// Only these topics (repeatable, or comma-separated)
        #[arg(
            short = 't',
            long = "topic",
            visible_alias = "topics",
            value_delimiter = ',',
            value_name = "TOPIC"
        )]
        topics: Vec<String>,
        /// Only these partitions
        #[arg(
            short = 'p',
            long = "partitions",
            visible_alias = "partition",
            value_delimiter = ',',
            value_name = "P"
        )]
        partitions: Vec<i32>,
        /// Records to show before the committed offset
        #[arg(short = 'B', long, value_name = "N", default_value_t = 0)]
        before: u64,
        /// Records to show after the committed offset
        #[arg(short = 'A', long, value_name = "N", default_value_t = 0)]
        after: u64,
        /// Skip records of aborted transactions
        #[arg(long)]
        read_committed: bool,
        #[command(flatten)]
        output: OutputArgs,
        #[command(flatten)]
        decode: DecodeArgs,
    },
    /// Delete consumer groups (they must have no active members)
    Delete {
        #[arg(required = true, value_name = "GROUP")]
        groups: Vec<String>,
    },
    /// Delete a group's committed offsets
    DeleteOffsets {
        group: String,
        #[arg(short = 't', long = "topic", required = true, value_delimiter = ',')]
        topics: Vec<String>,
        #[command(flatten)]
        partitions: PartitionArgs,
        /// Show what would be deleted, change nothing
        #[arg(long)]
        dry_run: bool,
    },
    /// Set committed offsets of an empty group, without joining it
    #[command(
        long_about = "Set committed offsets of an empty group, without joining it.\n\n\
        TARGET is earliest|oldest, latest|newest, an offset (42), a shift from the \
        current commit (+10, -10), an RFC 3339 time (2026-01-02T15:04:05Z) or a \
        relative time (-1h, -30m, -2d). Times after the last record resolve to the \
        end offset. Targets outside the log are clamped to it.\n\n\
        The group must have no active members; a new group is created."
    )]
    Commit {
        group: String,
        #[arg(short = 't', long = "topic", required = true, value_delimiter = ',')]
        topics: Vec<String>,
        /// Where to move the offsets (see above)
        #[arg(
            long,
            value_name = "TARGET",
            allow_hyphen_values = true,
            required_unless_present = "offset_map",
            conflicts_with = "offset_map"
        )]
        offset: Option<String>,
        #[command(flatten)]
        partitions: PartitionArgs,
        /// Show the plan, change nothing
        #[arg(long)]
        dry_run: bool,
    },
}

#[derive(Args)]
pub struct TopicLagArgs {
    topic: String,
    #[command(flatten)]
    basis: BasisArgs,
}

pub async fn run(ctx: &Ctx, cmd: GroupCmd) -> anyhow::Result<()> {
    match cmd {
        GroupCmd::Ls(a) => list(ctx, a).await,
        GroupCmd::Describe {
            group,
            topics,
            no_members,
            basis,
        } => describe(ctx, &group, &topics, no_members, basis.basis()).await,
        GroupCmd::Peek {
            group,
            topics,
            partitions,
            before,
            after,
            read_committed,
            output,
            decode,
        } => {
            let sel = PeekSelection {
                topics,
                partitions,
                before,
                after,
                read_committed,
            };
            peek(ctx, &group, &sel, output, &decode).await
        }
        GroupCmd::Delete { groups } => delete(ctx, &groups).await,
        GroupCmd::DeleteOffsets {
            group,
            topics,
            partitions,
            dry_run,
        } => delete_offsets(ctx, &group, &topics, &partitions, dry_run).await,
        GroupCmd::Commit {
            group,
            topics,
            offset,
            partitions,
            dry_run,
        } => {
            commit(
                ctx,
                &group,
                &topics,
                offset.as_deref(),
                &partitions,
                dry_run,
            )
            .await
        }
    }
}

// ---------------------------------------------------------------------------
// groups / group ls

#[derive(Serialize)]
struct GroupRow {
    name: String,
    state: Option<String>,
    #[serde(rename = "type")]
    group_type: String,
    protocol_type: Option<String>,
    /// `None` when the group could not be described.
    members: Option<usize>,
    coordinator: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    lag: Option<i64>,
}

pub async fn list(ctx: &Ctx, args: ListArgs) -> anyhow::Result<()> {
    let client = ctx.connect().await?;
    let mut listings = client.list_groups().await?;
    let mut warnings: Vec<String> = listings
        .failures
        .iter()
        .map(|f| {
            format!(
                "broker {} did not list its groups: {}; groups it coordinates are missing",
                f.broker, f.error
            )
        })
        .collect();
    // Each group type is described with its own protocol (audit G9).
    let mut described: BTreeMap<String, GroupDescription> = BTreeMap::new();
    // Groups deleted between listing and describing (thousands of groups
    // churn): not an error, just gone.
    let mut vanished: std::collections::BTreeSet<String> = Default::default();
    for (g, d) in listings
        .groups
        .iter()
        .zip(client.describe_listed(&listings.groups).await?)
    {
        match d {
            Ok(d) => {
                described.insert(g.name.clone(), d);
            }
            Err(kaf_core::client::Error::GroupNotFound(_)) => {
                vanished.insert(g.name.clone());
            }
            Err(e) => warnings.push(format!("cannot describe group {}: {e}", g.name)),
        }
    }
    listings.groups.retain(|g| !vanished.contains(&g.name));

    let mut lags: BTreeMap<String, i64> = BTreeMap::new();
    if args.lag {
        let basis = args.basis.basis();
        let (share, plain): (Vec<_>, Vec<_>) = described
            .values()
            .cloned()
            .partition(|d| d.group_type == "share");
        for (d, lag) in plain.iter().zip(client.groups_lag(&plain, basis).await?) {
            match lag {
                Ok(l) => {
                    lags.insert(d.name.clone(), l.total_lag);
                }
                Err(e) => warnings.push(format!("cannot compute lag of group {}: {e}", d.name)),
            }
        }
        for d in &share {
            match client.share_group_lag(&d.name, basis).await {
                Ok(l) => {
                    lags.insert(d.name.clone(), l.total_lag);
                }
                Err(e) => warnings.push(format!("cannot compute lag of group {}: {e}", d.name)),
            }
        }
    }
    let rows: Vec<GroupRow> = listings
        .groups
        .into_iter()
        .map(|g| {
            let d = described.get(&g.name);
            GroupRow {
                state: d.map(|d| d.state.clone()).or(g.state),
                members: d.map(|d| d.members.len()),
                lag: lags.get(&g.name).copied(),
                name: g.name,
                group_type: g.group_type,
                protocol_type: Some(g.protocol_type).filter(|p| !p.is_empty()),
                coordinator: g.coordinator,
            }
        })
        .collect();

    let mut columns = vec![
        Column::left("NAME"),
        Column::left("STATE"),
        Column::left("TYPE").priority(2),
        Column::right("MEMBERS"),
    ];
    if args.lag {
        columns.push(Column::right("LAG"));
    }
    columns.push(Column::left("PROTOCOL").wide_only());
    columns.push(Column::right("COORDINATOR").wide_only());
    let mut t = Table::new(columns);
    let max_lag = lags.values().copied().max().unwrap_or(0);
    for r in &rows {
        let mut cells = vec![
            Cell::text(r.name.clone()),
            state_cell(r.state.as_deref()),
            Cell::text(r.group_type.clone()),
            r.members
                .map_or_else(|| Cell::text("-"), |m| Cell::int(m as i64)),
        ];
        if args.lag {
            cells.push(match r.lag {
                Some(l) => lag_cell(l, max_lag),
                None => Cell::text("-"),
            });
        }
        cells.push(Cell::text(
            r.protocol_type.clone().unwrap_or_else(|| "-".into()),
        ));
        cells.push(Cell::int(r.coordinator.into()).human(r.coordinator.to_string()));
        t.row(cells);
    }
    ctx.out.list(&rows, t, |r| r.name.clone())?;
    partial(&warnings)
}

// ---------------------------------------------------------------------------
// group describe

#[derive(Serialize)]
struct GroupDetail<'a> {
    #[serde(flatten)]
    group: &'a GroupDescription,
    lag_basis: LagBasis,
    /// Sum of partition lags (audit G7: never a sum of offsets).
    total_lag: i64,
    offsets: &'a [PartitionLag],
}

async fn describe(
    ctx: &Ctx,
    name: &str,
    topics: &[String],
    no_members: bool,
    basis: LagBasis,
) -> anyhow::Result<()> {
    let client = ctx.connect().await?;
    let group = client
        .describe_group(name)
        .await
        .map_err(|e| group_hint(e, name))?;
    let lag = if group.group_type == "share" {
        let mut l = client.share_group_lag(name, basis).await?;
        if !topics.is_empty() {
            l.partitions.retain(|p| topics.contains(&p.topic));
            l.total_lag = l.partitions.iter().filter_map(|p| p.lag).sum();
        }
        l
    } else {
        client.group_lag(&group, topics, basis).await?
    };
    let detail = GroupDetail {
        group: &group,
        lag_basis: lag.basis,
        total_lag: lag.total_lag,
        offsets: &lag.partitions,
    };
    ctx.out.object(&detail, |w| {
        render_describe(ctx, w, &group, &lag, topics, no_members)
    })?;
    if basis == LagBasis::LastStable {
        let open = lag
            .partitions
            .iter()
            .filter(|p| p.open_transaction())
            .count();
        if open > 0 {
            note(&format!(
                "{open} partition{} with open transactions: lag is measured against the last \
                 stable offset (read_committed); use --read-uncommitted for the high watermark",
                plural(open)
            ));
        }
    }
    Ok(())
}

fn render_describe(
    ctx: &Ctx,
    w: &mut dyn Write,
    g: &GroupDescription,
    lag: &GroupLag,
    topics: &[String],
    no_members: bool,
) -> io::Result<()> {
    let out = &ctx.out;
    // Heading: name, then state · type · assignor · members.
    let mut kind = g.group_type.clone();
    if let Some(p) = &g.protocol_type
        && p != "consumer"
    {
        kind = format!("{kind} ({p})");
    }
    let mut facts = vec![out.paint(&g.state, state_style(&g.state)), kind];
    if let Some(a) = &g.assignor {
        facts.push(a.clone());
    }
    facts.push(format!(
        "{} member{}",
        g.members.len(),
        plural(g.members.len())
    ));
    let facts = facts.join(" · ");
    writeln!(w, "{}   {facts}", out.paint(&g.name, Style::Strong))?;
    if out.tty {
        let width = out.width.unwrap_or(80).min(100);
        writeln!(w, "{}", out.paint(&"─".repeat(width), Style::Muted))?;
    }

    if lag.partitions.is_empty() {
        writeln!(w)?;
        let what = if topics.is_empty() {
            "no committed offsets".to_string()
        } else {
            format!(
                "no committed offsets or assignments for {}",
                topics.join(", ")
            )
        };
        writeln!(w, "{}", out.paint(&what, Style::Muted))?;
    } else {
        writeln!(w)?;
        let mut t = Table::new(vec![
            Column::left("TOPIC"),
            Column::right("PARTITION"),
            Column::right("COMMITTED"),
            Column::right("END"),
            Column::right("LAG"),
            Column::left("MEMBER").priority(1),
            Column::right("LOG START").wide_only(),
            Column::right("LSO").wide_only(),
            Column::left("METADATA").wide_only(),
        ]);
        let clients: BTreeMap<&str, &str> = g
            .members
            .iter()
            .map(|m| (m.member_id.as_str(), m.client_id.as_str()))
            .collect();
        let max = lag
            .partitions
            .iter()
            .filter_map(|p| p.lag)
            .max()
            .unwrap_or(0);
        for p in &lag.partitions {
            let committed = match p.committed {
                Some(c) => Cell::int(c),
                None => Cell::text("-").human("no commit").style(Style::Muted),
            };
            let lag_cell = match (p.lag, &p.error) {
                (Some(l), _) => lag_cell(l, max),
                (None, Some(e)) => Cell::text("-")
                    .human(format!("error: {e}"))
                    .style(Style::Bad),
                (None, None) => Cell::text("-"),
            };
            let member = p
                .member_id
                .as_deref()
                .map(|m| clients.get(m).copied().unwrap_or(m).to_string());
            t.row(vec![
                Cell::text(p.topic.clone()),
                Cell::int(p.partition.into()),
                committed,
                opt_int(p.high_watermark),
                lag_cell,
                Cell::text(member.unwrap_or_else(|| "-".into())),
                opt_int(p.log_start),
                opt_int(p.last_stable),
                Cell::text(p.metadata.clone().unwrap_or_else(|| "-".into())),
            ]);
        }
        out.write_table(w, &t)?;
        writeln!(w)?;
        let total = if out.tty {
            group_digits(lag.total_lag)
        } else {
            lag.total_lag.to_string()
        };
        let style = if lag.total_lag > 0 {
            Style::Warn
        } else {
            Style::Good
        };
        writeln!(
            w,
            "{}  {}",
            out.paint("Total lag", Style::Muted),
            out.paint(&total, style)
        )?;
    }

    if no_members || g.members.is_empty() {
        return Ok(());
    }
    writeln!(w)?;
    writeln!(w, "{}", out.paint("MEMBERS", Style::Strong))?;
    let mut t = Table::new(vec![
        Column::left("CLIENT ID"),
        Column::left("HOST"),
        Column::left("ASSIGNMENT"),
        Column::left("MEMBER ID").priority(2),
        Column::left("INSTANCE ID").wide_only(),
        Column::left("RACK").wide_only(),
    ]);
    for m in &g.members {
        let assignment = match &m.assignment {
            Some(a) if a.is_empty() => Cell::text("-").human("none").style(Style::Muted),
            Some(a) => {
                let mut parts: Vec<String> = a
                    .iter()
                    .filter(|tp| topics.is_empty() || topics.contains(&tp.topic))
                    .map(|tp| format!("{}:{}", tp.topic, ranges(&tp.partitions)))
                    .collect();
                if parts.is_empty() {
                    parts.push("-".into());
                }
                Cell::text(parts.join(" "))
            }
            // Streams groups assign tasks (KIP-1071), not partitions.
            None if g.streams.is_some() => {
                let tasks = g
                    .streams
                    .iter()
                    .flat_map(|s| &s.members)
                    .find(|t| t.member_id == m.member_id);
                let fmt = |label: &str, v: &[String]| {
                    (!v.is_empty()).then(|| format!("{label} {}", v.join(",")))
                };
                let parts: Vec<String> = tasks
                    .into_iter()
                    .flat_map(|t| {
                        [
                            fmt("active", &t.active),
                            fmt("standby", &t.standby),
                            fmt("warmup", &t.warmup),
                        ]
                    })
                    .flatten()
                    .collect();
                if parts.is_empty() {
                    Cell::text("-").human("no tasks").style(Style::Muted)
                } else {
                    Cell::text(parts.join("; "))
                }
            }
            // Connect and other embedded protocols (audit G9).
            None => {
                let p = g.protocol_type.as_deref().unwrap_or("unknown");
                Cell::text("-")
                    .human(format!("({p} protocol, not decoded)"))
                    .style(Style::Muted)
            }
        };
        t.row(vec![
            Cell::text(m.client_id.clone()),
            Cell::text(m.client_host.clone()),
            assignment,
            Cell::text(m.member_id.clone()),
            Cell::text(m.instance_id.clone().unwrap_or_else(|| "-".into())),
            Cell::text(m.rack.clone().unwrap_or_else(|| "-".into())),
        ]);
    }
    out.write_table(w, &t)?;
    if let Some(info) = &g.streams
        && !info.subtopologies.is_empty()
    {
        writeln!(w)?;
        writeln!(w, "{}", out.paint("TOPOLOGY", Style::Strong))?;
        let mut t = Table::new(vec![
            Column::left("SUBTOPOLOGY"),
            Column::left("SOURCE TOPICS"),
        ]);
        for s in &info.subtopologies {
            t.row(vec![
                Cell::text(s.id.clone()),
                Cell::text(s.source_topics.join(",")),
            ]);
        }
        out.write_table(w, &t)?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// group peek

struct PeekSelection {
    topics: Vec<String>,
    partitions: Vec<i32>,
    before: u64,
    after: u64,
    read_committed: bool,
}

async fn peek(
    ctx: &Ctx,
    group: &str,
    sel: &PeekSelection,
    output: OutputArgs,
    decode: &DecodeArgs,
) -> anyhow::Result<()> {
    // Bad flags fail before connecting.
    output.resolve(ctx)?;
    let (decoder, codec) = decode.build(ctx)?;
    let client = std::sync::Arc::new(ctx.connect().await?);
    // Unknown groups are an error, not an empty result.
    client
        .describe_group(group)
        .await
        .map_err(|e| group_hint(e, group))?;
    let committed = client.committed_offsets(group, None).await?;
    let mut by_topic: BTreeMap<String, Vec<(i32, i64)>> = BTreeMap::new();
    for c in committed {
        let Some(offset) = c.offset else { continue };
        if !sel.topics.is_empty() && !sel.topics.contains(&c.topic) {
            continue;
        }
        if !sel.partitions.is_empty() && !sel.partitions.contains(&c.partition) {
            continue;
        }
        by_topic
            .entry(c.topic)
            .or_default()
            .push((c.partition, offset));
    }
    for t in &sel.topics {
        if !by_topic.contains_key(t) {
            note(&format!("group {group} has no committed offsets on {t}"));
        }
    }
    if by_topic.is_empty() {
        bail!(
            "group {group} has no committed offsets{}; nothing to peek at. See `kaf group describe {group}`",
            if sel.topics.is_empty() && sel.partitions.is_empty() {
                ""
            } else {
                " for the selected topics/partitions"
            }
        );
    }
    let mut printed = 0;
    for (topic, offsets) in by_topic {
        // C-B through C+A inclusive; ends are exclusive.
        let ranges: Vec<(i32, i64, i64)> = offsets
            .iter()
            .map(|&(p, c)| {
                let start = c.saturating_sub(i64::try_from(sel.before).unwrap_or(i64::MAX));
                let end = c.saturating_add(i64::try_from(sel.after).unwrap_or(i64::MAX));
                (p, start, end.saturating_add(1))
            })
            .collect();
        let stream = kaf_core::cache::cached_ranges(
            &client,
            ctx.record_cache(true)?,
            &topic,
            &ranges,
            sel.read_committed,
        )
        .await?;
        printed +=
            crate::cmd::consume::print_peek(ctx, stream, output.clone(), &decoder, &codec).await?;
    }
    if printed == 0 {
        note("No records at the committed offsets (the group may be caught up).");
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// group delete

async fn delete(ctx: &Ctx, groups: &[String]) -> anyhow::Result<()> {
    ensure_writable(ctx)?;
    let client = ctx.connect().await?;
    let mut summaries = Vec::with_capacity(groups.len());
    for name in groups {
        if name.is_empty() {
            bail!("group name must not be empty");
        }
        let g = client
            .describe_group(name)
            .await
            .map_err(|e| group_hint(e, name))?;
        if !g.is_empty() {
            bail!(
                "group {name} has {} active member{} (state {}); Kafka only deletes empty groups. \
                 Stop its consumers first",
                g.members.len(),
                plural(g.members.len()),
                g.state
            );
        }
        let committed = client.committed_offsets(name, None).await?.len();
        summaries.push(format!(
            "{name} ({}, {committed} committed partition{})",
            g.state,
            plural(committed)
        ));
    }
    let question = if summaries.len() == 1 {
        format!("Delete consumer group {}?", summaries[0])
    } else {
        format!(
            "Delete {} consumer groups?\n  {}\n",
            summaries.len(),
            summaries.join("\n  ")
        )
    };
    confirm(ctx, &question)?;
    for name in groups {
        client
            .delete_group(name)
            .await
            .map_err(|e| group_hint(e, name))
            .with_context(|| format!("cannot delete group {name}"))?;
        note(&format!("Deleted consumer group {name}."));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// group delete-offsets

#[derive(Serialize)]
struct OffsetToDelete {
    topic: String,
    partition: i32,
    committed: Option<i64>,
}

async fn delete_offsets(
    ctx: &Ctx,
    group: &str,
    topics: &[String],
    sel: &PartitionArgs,
    dry_run: bool,
) -> anyhow::Result<()> {
    if !dry_run {
        ensure_writable(ctx)?;
    }
    let client = ctx.connect().await?;
    let mut tps: Vec<(String, i32)> = Vec::new();
    for topic in topics {
        let partitions = match &sel.offset_map {
            Some(json) => {
                single_topic(topics, "--offset-map")?;
                parse_partition_list(json)?
            }
            None => selected_partitions(&client, topic, sel).await?,
        };
        tps.extend(partitions.into_iter().map(|p| (topic.clone(), p)));
    }
    client
        .validate_partitions(tps.iter().map(|(t, p)| (t.as_str(), *p)))
        .await?;
    let committed = client
        .committed_offsets(group, Some(&tps))
        .await
        .map_err(|e| group_hint(e, group))?;
    let rows: Vec<OffsetToDelete> = committed
        .into_iter()
        .map(|c| OffsetToDelete {
            topic: c.topic,
            partition: c.partition,
            committed: c.offset,
        })
        .collect();
    let mut t = Table::new(vec![
        Column::left("TOPIC"),
        Column::right("PARTITION"),
        Column::right("COMMITTED"),
    ]);
    for r in &rows {
        t.row(vec![
            Cell::text(r.topic.clone()),
            Cell::int(r.partition.into()),
            match r.committed {
                Some(c) => Cell::int(c),
                None => Cell::text("-").human("no commit").style(Style::Muted),
            },
        ]);
    }
    ctx.out
        .list(&rows, t, |r| format!("{}/{}", r.topic, r.partition))?;
    let with_commit = rows.iter().filter(|r| r.committed.is_some()).count();
    if with_commit == 0 {
        note(&format!(
            "Group {group} has no committed offsets on these partitions; nothing to delete."
        ));
        return Ok(());
    }
    if dry_run {
        note("Dry run: nothing deleted.");
        return Ok(());
    }
    confirm(
        ctx,
        &format!(
            "Delete {with_commit} committed offset{} of group {group}?",
            plural(with_commit)
        ),
    )?;
    let outcomes = client.delete_committed_offsets(group, &tps).await?;
    report(outcomes, subscribed_hint)?;
    note(&format!(
        "Deleted {with_commit} committed offset{} of group {group}.",
        plural(with_commit)
    ));
    // Redpanda drops an empty group with its last offset; Kafka keeps it until
    // it expires. Say so instead of leaving the user to find "not found" later.
    if matches!(
        client.describe_group(group).await,
        Err(ClientError::GroupNotFound(_))
    ) {
        note(&format!(
            "Group {group} no longer exists: this broker removes empty groups without committed offsets."
        ));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// group commit

async fn commit(
    ctx: &Ctx,
    group: &str,
    topics: &[String],
    offset: Option<&str>,
    sel: &PartitionArgs,
    dry_run: bool,
) -> anyhow::Result<()> {
    if !dry_run {
        ensure_writable(ctx)?;
    }
    if group.is_empty() {
        bail!("group name must not be empty");
    }
    let client = ctx.connect().await?;
    let mut targets: Vec<(String, i32, OffsetTarget)> = Vec::new();
    match (&sel.offset_map, offset) {
        (Some(json), _) => {
            let topic = single_topic(topics, "--offset-map")?;
            for (p, target) in parse_offset_map(json)? {
                targets.push((topic.clone(), p, target));
            }
        }
        (None, Some(offset)) => {
            let target: OffsetTarget = offset.parse()?;
            for topic in topics {
                for p in selected_partitions(&client, topic, sel).await? {
                    targets.push((topic.clone(), p, target));
                }
            }
        }
        (None, None) => bail!("--offset is required (or --offset-map)"),
    }
    let plan = client
        .plan_offset_commit(group, &targets)
        .await
        .map_err(|e| group_hint(e, group))?;

    let t = plan_table(&plan);
    let state = match &plan.state {
        Some(s) => s.clone(),
        None => "new group".into(),
    };
    note(&format!(
        "Group {group} ({state}): {} partition{}",
        plan.offsets.len(),
        plural(plan.offsets.len())
    ));
    ctx.out
        .list(&plan.offsets, t, |o| format!("{}/{}", o.topic, o.partition))?;
    if dry_run {
        note("Dry run: nothing committed.");
        return Ok(());
    }
    confirm(
        ctx,
        &format!(
            "Commit these offsets for group {group}?{}",
            if plan.state.is_none() {
                " This creates the group."
            } else {
                ""
            }
        ),
    )?;
    let outcomes = client
        .apply_offset_commit(&plan)
        .await
        .map_err(|e| group_hint(e, group))?;
    report(outcomes, |_| None)?;
    note(&format!(
        "Committed offsets of {} partition{} for group {group}.",
        plan.offsets.len(),
        plural(plan.offsets.len())
    ));
    Ok(())
}

/// The `group commit` preview: one row per partition.
fn plan_table(plan: &kaf_core::client::OffsetPlan) -> Table {
    let mut t = Table::new(vec![
        Column::left("TOPIC"),
        Column::right("PARTITION"),
        Column::right("CURRENT"),
        Column::right("NEW"),
        Column::right("DELTA"),
        Column::left("NOTE"),
        Column::left("TARGET").wide_only(),
        Column::right("LOG START").wide_only(),
        Column::right("END").wide_only(),
    ]);
    for o in &plan.offsets {
        let delta = match o.delta {
            Some(d) => {
                let s = if d > 0 {
                    format!("+{d}")
                } else {
                    d.to_string()
                };
                let h = if d > 0 {
                    format!("+{}", group_digits(d))
                } else {
                    group_digits(d)
                };
                Cell::text(s).human(h).style(match d {
                    0 => Style::Muted,
                    d if d < 0 => Style::Warn,
                    _ => Style::Normal,
                })
            }
            None => Cell::text("-"),
        };
        let new = Cell::int(o.new).style(Style::Strong);
        // Visible in every format: the target was outside the log (audit G3).
        let note = if o.clamped {
            Cell::text("clamped").style(Style::Warn)
        } else {
            Cell::text("")
        };
        t.row(vec![
            Cell::text(o.topic.clone()),
            Cell::int(o.partition.into()),
            match o.current {
                Some(c) => Cell::int(c),
                None => Cell::text("-").human("no commit").style(Style::Muted),
            },
            new,
            delta,
            note,
            Cell::text(o.target.to_string()),
            Cell::int(o.log_start),
            Cell::int(o.end),
        ]);
    }
    t
}

// ---------------------------------------------------------------------------
// topic lag

pub async fn topic_lag(ctx: &Ctx, args: TopicLagArgs) -> anyhow::Result<()> {
    let client = ctx.connect().await?;
    let lag = client.topic_lag(&args.topic, args.basis.basis()).await?;
    let mut t = Table::new(vec![
        Column::left("GROUP"),
        Column::left("STATE"),
        Column::right("MEMBERS"),
        Column::right("COMMITTED").priority(1),
        Column::right("LAG"),
    ]);
    let max = lag.groups.iter().map(|g| g.lag).max().unwrap_or(0);
    for g in &lag.groups {
        t.row(vec![
            Cell::text(g.group.clone()),
            state_cell(g.state.as_deref()),
            Cell::int(g.members as i64),
            Cell::int(g.committed_partitions as i64),
            lag_cell(g.lag, max),
        ]);
    }
    if lag.groups.is_empty() {
        note(&format!("No consumer group has offsets on {}.", args.topic));
    }
    ctx.out.list(&lag.groups, t, |g| g.group.clone())?;
    partial(&lag.failures)
}

// ---------------------------------------------------------------------------
// helpers

fn state_style(state: &str) -> Style {
    match state.to_ascii_lowercase().as_str() {
        "stable" => Style::Good,
        "empty" => Style::Muted,
        "dead" => Style::Bad,
        _ => Style::Warn,
    }
}

fn state_cell(state: Option<&str>) -> Cell {
    match state {
        Some(s) => Cell::text(s).style(state_style(s)),
        None => Cell::text("-"),
    }
}

/// Lag with an inline bar relative to `max`; no bars when nothing lags.
fn lag_cell(lag: i64, max: i64) -> Cell {
    let cell = Cell::int(lag).style(if lag > 0 { Style::Warn } else { Style::Good });
    if max > 0 {
        cell.human(format!(
            "{} {}",
            group_digits(lag),
            bar(lag, max, BAR_WIDTH)
        ))
    } else {
        cell
    }
}

fn opt_int(v: Option<i64>) -> Cell {
    v.map_or_else(|| Cell::text("-"), Cell::int)
}

fn plural(n: usize) -> &'static str {
    if n == 1 { "" } else { "s" }
}

/// `[0, 1, 2, 5, 7, 8]` → `0-2,5,7-8`.
fn ranges(partitions: &[i32]) -> String {
    let mut out: Vec<String> = Vec::new();
    let mut i = 0;
    while i < partitions.len() {
        let start = partitions[i];
        let mut end = start;
        while i + 1 < partitions.len() && partitions[i + 1] == end + 1 {
            i += 1;
            end = partitions[i];
        }
        out.push(if start == end {
            start.to_string()
        } else {
            format!("{start}-{end}")
        });
        i += 1;
    }
    out.join(",")
}

/// A summary or progress line: stderr, only when it's a terminal (RFC 0009).
fn note(msg: &str) {
    if io::stderr().is_terminal() {
        eprintln!("{msg}");
    }
}

/// Fails after printing a partial result, so scripts notice. Many similar
/// problems (one per group on a slow cluster) are summarised: the first one
/// and a count; `-v` lists them all.
fn partial(warnings: &[String]) -> anyhow::Result<()> {
    if warnings.is_empty() {
        return Ok(());
    }
    let verbose = tracing::enabled!(tracing::Level::DEBUG);
    for line in summarize(warnings, verbose) {
        eprintln!("warning: {line}");
    }
    Err(crate::exit::PartialFailure(format!(
        "result is incomplete: {} problem{} (see warnings above)",
        warnings.len(),
        plural(warnings.len())
    ))
    .into())
}

/// The warning lines to print: all of them up to 3 (or with `verbose`),
/// else the first and a count.
fn summarize(warnings: &[String], verbose: bool) -> Vec<String> {
    if verbose || warnings.len() <= 3 {
        return warnings.to_vec();
    }
    vec![
        warnings[0].clone(),
        format!(
            "{} more problems like this (first shown above); use -v to list them all",
            warnings.len() - 1
        ),
    ]
}

/// Asks on the terminal (`-y` skips); declining aborts the command.
fn confirm(ctx: &Ctx, question: &str) -> anyhow::Result<()> {
    if crate::confirm::confirm(question, ctx.yes)? {
        Ok(())
    } else {
        bail!("aborted")
    }
}

/// Adds a hint to group-level errors.
fn group_hint(e: ClientError, group: &str) -> anyhow::Error {
    match e {
        ClientError::GroupNotFound(_) => crate::exit::with_message(
            e,
            format!("consumer group {group} not found; list groups with `kaf groups`"),
        ),
        e => e.into(),
    }
}

fn single_topic<'a>(topics: &'a [String], flag: &str) -> anyhow::Result<&'a String> {
    match topics {
        [t] => Ok(t),
        _ => bail!("{flag} applies to one topic; got {}", topics.join(", ")),
    }
}

async fn selected_partitions(
    client: &Client,
    topic: &str,
    sel: &PartitionArgs,
) -> anyhow::Result<Vec<i32>> {
    if sel.all_partitions {
        let n = client
            .partition_count(topic)
            .await
            .map_err(|e| match e.kafka_code() {
                Some(3) => {
                    anyhow::anyhow!("topic {topic} not found; list topics with `kaf topics`")
                }
                _ => e.into(),
            })?;
        return Ok((0..n).collect());
    }
    let mut p = sel.partitions.clone();
    p.sort_unstable();
    p.dedup();
    if p.is_empty() {
        bail!("choose partitions with -p/--partition, --all-partitions or --offset-map");
    }
    Ok(p)
}

/// kaf 0.2 `--offset-map` for commit: `{"0": 123, "1": 135}`. Values may
/// also be any target string (`"latest"`, `"-1h"`, `"+5"`).
fn parse_offset_map(json: &str) -> anyhow::Result<Vec<(i32, OffsetTarget)>> {
    let map: BTreeMap<String, serde_json::Value> = serde_json::from_str(json).context(
        "--offset-map must be a JSON object of partition to offset, e.g. '{\"0\": 123, \"1\": 135}'",
    )?;
    if map.is_empty() {
        bail!("--offset-map is empty");
    }
    let mut out = Vec::with_capacity(map.len());
    for (k, v) in map {
        let p = parse_partition(&k)?;
        let target = match &v {
            serde_json::Value::Number(n) => match n.as_i64() {
                Some(o) if o >= 0 => OffsetTarget::Exact(o),
                _ => bail!("--offset-map: invalid offset {n} for partition {p}"),
            },
            serde_json::Value::String(s) => s.parse()?,
            other => bail!("--offset-map: invalid offset {other} for partition {p}"),
        };
        out.push((p, target));
    }
    out.sort_by_key(|(p, _)| *p);
    Ok(out)
}

/// kaf 0.2 `--offset-map` for delete-offsets: `["0", "1"]`, `[0, 1]` or
/// `{"0": null}`.
fn parse_partition_list(json: &str) -> anyhow::Result<Vec<i32>> {
    const HINT: &str =
        "--offset-map must be a JSON array like '[\"0\", \"1\"]' or an object like '{\"0\": null}'";
    let v: serde_json::Value = serde_json::from_str(json).context(HINT)?;
    let mut out = match v {
        serde_json::Value::Array(items) => items
            .iter()
            .map(|i| match i {
                serde_json::Value::String(s) => parse_partition(s),
                serde_json::Value::Number(n) => n
                    .as_i64()
                    .and_then(|n| i32::try_from(n).ok())
                    .filter(|n| *n >= 0)
                    .ok_or_else(|| anyhow::anyhow!("invalid partition {n} in --offset-map")),
                other => bail!("invalid partition {other} in --offset-map"),
            })
            .collect::<anyhow::Result<Vec<i32>>>()?,
        serde_json::Value::Object(m) => m
            .keys()
            .map(|k| parse_partition(k))
            .collect::<anyhow::Result<Vec<i32>>>()?,
        _ => bail!(HINT),
    };
    if out.is_empty() {
        bail!("--offset-map is empty");
    }
    out.sort_unstable();
    out.dedup();
    Ok(out)
}

fn parse_partition(s: &str) -> anyhow::Result<i32> {
    s.trim()
        .parse::<i32>()
        .ok()
        .filter(|p| *p >= 0)
        .ok_or_else(|| anyhow::anyhow!("invalid partition {s:?} in --offset-map"))
}

/// Kafka refuses OffsetDelete while members are subscribed; Redpanda 23.x
/// also does for empty groups, so "stop them first" may not apply.
fn subscribed_hint(error: &str) -> Option<&'static str> {
    error.contains("GROUP_SUBSCRIBED_TO_TOPIC").then_some(
        "members of the group may still be subscribed to this topic; stop them, or check `kaf group describe`. \
         Redpanda 23.x refuses this even for empty groups: the offsets stay, `kaf group delete` removes them with the group",
    )
}

/// Prints per-partition failures and fails if there were any.
fn report(
    outcomes: Vec<PartitionOutcome>,
    hint: impl Fn(&str) -> Option<&'static str>,
) -> anyhow::Result<()> {
    let failed: Vec<&PartitionOutcome> = outcomes.iter().filter(|o| o.error.is_some()).collect();
    if failed.is_empty() {
        return Ok(());
    }
    for o in &failed {
        let e = o.error.as_deref().unwrap_or_default();
        match hint(e) {
            Some(h) => eprintln!("{}/{}: {e} ({h})", o.topic, o.partition),
            None => eprintln!("{}/{}: {e}", o.topic, o.partition),
        }
    }
    bail!(
        "{} of {} partition{} failed",
        failed.len(),
        outcomes.len(),
        plural(outcomes.len())
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn commit_preview_marks_clamped_targets() {
        use kaf_core::client::{OffsetPlan, PlannedOffset};
        let row = |partition, new, clamped| PlannedOffset {
            topic: "t".into(),
            partition,
            target: OffsetTarget::Exact(99_999),
            current: Some(10),
            new,
            delta: Some(new - 10),
            log_start: 0,
            end: 3000,
            clamped,
        };
        let plan = OffsetPlan {
            group: "g".into(),
            state: Some("Empty".into()),
            offsets: vec![row(0, 3000, true), row(1, 20, false)],
        };
        let t = plan_table(&plan);
        let note = t.columns.iter().position(|c| c.name == "NOTE").unwrap();
        assert_eq!(t.rows[0][note].exact, "clamped");
        assert_eq!(t.rows[1][note].exact, "");
    }

    #[test]
    fn many_warnings_are_summarised() {
        let few: Vec<String> = (0..3).map(|i| format!("w{i}")).collect();
        assert_eq!(summarize(&few, false), few);
        let many: Vec<String> = (0..5015).map(|i| format!("w{i}")).collect();
        let s = summarize(&many, false);
        assert_eq!(s.len(), 2);
        assert_eq!(s[0], "w0");
        assert!(s[1].starts_with("5014 more problems"), "{}", s[1]);
        assert_eq!(summarize(&many, true).len(), 5015);
    }

    #[test]
    fn subscribed_error_gets_a_hint() {
        assert!(subscribed_hint("GROUP_SUBSCRIBED_TO_TOPIC: x").is_some());
        assert!(subscribed_hint("UNKNOWN_TOPIC_OR_PARTITION").is_none());
    }

    #[test]
    fn partition_ranges() {
        assert_eq!(ranges(&[]), "");
        assert_eq!(ranges(&[3]), "3");
        assert_eq!(ranges(&[0, 1, 2, 5, 7, 8]), "0-2,5,7-8");
    }

    #[test]
    fn commit_offset_map() {
        let m = parse_offset_map(r#"{"1": 135, "0": 123, "2": "latest", "3": "-1"}"#).unwrap();
        assert_eq!(
            m,
            vec![
                (0, OffsetTarget::Exact(123)),
                (1, OffsetTarget::Exact(135)),
                (2, OffsetTarget::Latest),
                (3, OffsetTarget::Shift(-1)),
            ]
        );
        assert!(parse_offset_map("{}").is_err());
        assert!(parse_offset_map(r#"{"x": 1}"#).is_err());
        assert!(parse_offset_map(r#"{"0": -5}"#).is_err());
        assert!(parse_offset_map("[1]").is_err());
    }

    #[test]
    fn delete_offset_map() {
        assert_eq!(
            parse_partition_list(r#"["2", "0", "0"]"#).unwrap(),
            vec![0, 2]
        );
        assert_eq!(parse_partition_list("[1, 0]").unwrap(), vec![0, 1]);
        assert_eq!(
            parse_partition_list(r#"{"3": null, "1": null}"#).unwrap(),
            vec![1, 3]
        );
        assert!(parse_partition_list("[]").is_err());
        assert!(parse_partition_list(r#"["-1"]"#).is_err());
        assert!(parse_partition_list("7").is_err());
    }

    #[test]
    fn partition_selection_is_required() {
        use clap::Parser;
        #[derive(Parser)]
        struct T {
            #[command(subcommand)]
            cmd: GroupCmd,
        }
        // audit G2: no implicit partition 0.
        assert!(T::try_parse_from(["kaf", "commit", "g", "-t", "t", "--offset", "0"]).is_err());
        assert!(
            T::try_parse_from([
                "kaf", "commit", "g", "-t", "t", "--offset", "-1h", "-p", "0"
            ])
            .is_ok()
        );
        assert!(
            T::try_parse_from([
                "kaf",
                "commit",
                "g",
                "-t",
                "t",
                "-p",
                "0",
                "--all-partitions",
                "--offset",
                "1"
            ])
            .is_err()
        );
        assert!(T::try_parse_from(["kaf", "commit", "g", "-t", "t", "--all-partitions"]).is_err());
        assert!(
            T::try_parse_from([
                "kaf",
                "delete-offsets",
                "g",
                "-t",
                "t",
                "--offset-map",
                "[0]"
            ])
            .is_ok()
        );
        // audit G4: the group is required.
        assert!(T::try_parse_from(["kaf", "delete"]).is_err());
    }
}
