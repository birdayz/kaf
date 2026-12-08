//! `kaf topic describe` (RFC 0009 "Describe commands", audit T6).

use std::collections::BTreeMap;
use std::io::{self, Write};

use clap::Args;
use kaf_core::client::{PartitionDetail, TopicConfig, TopicDetail};
use unicode_width::UnicodeWidthStr;

use super::{hint, human_bytes};
use crate::Ctx;
use crate::output::{Cell, Column, Out, Style, Table, group_digits};

#[derive(Args)]
pub struct DescribeArgs {
    topic: String,
    /// Show every config, including defaults (default: only non-default values)
    #[arg(long)]
    all_configs: bool,
}

pub async fn run(ctx: &Ctx, args: DescribeArgs) -> anyhow::Result<()> {
    let client = ctx.connect().await?;
    let mut detail = client.describe_topic(&args.topic).await.map_err(hint)?;
    // Retention and cleanup policy feed the header even when defaults are hidden.
    let summary = Summary::from(&detail);
    if !args.all_configs {
        detail.configs.retain(|c| !c.is_default);
    }
    // Consumer groups with offsets on the topic, including stopped ones
    // (audit G8). Not being allowed to list groups doesn't fail the command.
    let (groups, groups_unavailable) = match client
        .topic_lag(&args.topic, kaf_core::client::LagBasis::default())
        .await
    {
        Ok(l) => (
            l.groups,
            (!l.failures.is_empty()).then(|| l.failures.join("; ")),
        ),
        Err(e) => (Vec::new(), Some(e.to_string())),
    };
    #[derive(serde::Serialize)]
    struct Described<'a> {
        #[serde(flatten)]
        topic: &'a TopicDetail,
        consumer_groups: &'a [TopicGroupSummary],
        #[serde(skip_serializing_if = "Option::is_none")]
        consumer_groups_unavailable: &'a Option<String>,
    }
    let groups: Vec<TopicGroupSummary> = groups.into_iter().map(TopicGroupSummary::from).collect();
    let described = Described {
        topic: &detail,
        consumer_groups: &groups,
        consumer_groups_unavailable: &groups_unavailable,
    };
    ctx.out.object(&described, |w| {
        render(&ctx.out, &detail, &summary, args.all_configs, w)?;
        render_groups(&ctx.out, &groups, groups_unavailable.as_deref(), w)
    })?;
    Ok(())
}

/// One consumer group in `topic describe`.
#[derive(serde::Serialize)]
struct TopicGroupSummary {
    name: String,
    state: Option<String>,
    members: usize,
    lag: i64,
}

impl From<kaf_core::client::TopicGroupLag> for TopicGroupSummary {
    fn from(g: kaf_core::client::TopicGroupLag) -> Self {
        Self {
            name: g.group,
            state: g.state,
            members: g.members,
            lag: g.lag,
        }
    }
}

fn render_groups(
    out: &Out,
    groups: &[TopicGroupSummary],
    unavailable: Option<&str>,
    w: &mut dyn Write,
) -> io::Result<()> {
    writeln!(w)?;
    writeln!(w, "{}", out.paint("CONSUMER GROUPS", Style::Strong))?;
    if groups.is_empty() {
        let msg = match unavailable {
            Some(r) => format!("unavailable: {r}"),
            None => "none".to_string(),
        };
        return writeln!(w, "{}", out.paint(&msg, Style::Muted));
    }
    let mut t = Table::new(vec![
        Column::left("GROUP"),
        Column::left("STATE"),
        Column::right("MEMBERS"),
        Column::right("LAG"),
    ]);
    for g in groups {
        let state = g.state.as_deref().unwrap_or("-");
        let style = match state.to_ascii_lowercase().as_str() {
            "stable" => Style::Good,
            "empty" => Style::Muted,
            "dead" => Style::Bad,
            "-" => Style::Normal,
            _ => Style::Warn,
        };
        t.row(vec![
            Cell::text(g.name.clone()),
            Cell::text(state).style(style),
            Cell::int(g.members as i64),
            Cell::int(g.lag).style(if g.lag > 0 { Style::Warn } else { Style::Good }),
        ]);
    }
    out.write_table(w, &t)?;
    if let Some(r) = unavailable {
        writeln!(
            w,
            "{}",
            out.paint(&format!("note: incomplete: {r}"), Style::Muted)
        )?;
    }
    Ok(())
}

/// Values derived from the full config list before filtering.
struct Summary {
    cleanup_policy: Option<String>,
    retention_ms: Option<i64>,
}

impl Summary {
    fn from(d: &TopicDetail) -> Self {
        let get = |name: &str| {
            d.configs
                .iter()
                .find(|c| c.name == name)
                .and_then(|c| c.value.clone())
        };
        Self {
            cleanup_policy: get("cleanup.policy"),
            retention_ms: get("retention.ms").and_then(|v| v.parse().ok()),
        }
    }
}

fn render(
    out: &Out,
    d: &TopicDetail,
    summary: &Summary,
    all_configs: bool,
    w: &mut dyn Write,
) -> io::Result<()> {
    let human = out.tty;
    let width = out.width.unwrap_or(80).clamp(40, 100);
    let num = |n: i64| {
        if human {
            group_digits(n)
        } else {
            n.to_string()
        }
    };
    let bytes = |n: i64| {
        if human { human_bytes(n) } else { n.to_string() }
    };

    // Title line: name left, facts right.
    let mut facts = vec![
        format!(
            "{} partition{}",
            d.partitions.len(),
            if d.partitions.len() == 1 { "" } else { "s" }
        ),
        format!("RF {}", d.replication_factor),
    ];
    if let Some(p) = &summary.cleanup_policy {
        facts.push(p.clone());
    }
    if d.is_internal {
        facts.push("internal".into());
    }
    let facts = facts.join(" · ");
    let pad = width.saturating_sub(d.name.width() + facts.width()).max(2);
    writeln!(
        w,
        "{}{}{}",
        out.paint(&d.name, Style::Strong),
        " ".repeat(pad),
        out.paint(&facts, Style::Muted)
    )?;
    writeln!(w, "{}", out.paint(&"─".repeat(width), Style::Muted))?;

    // Key/value block.
    let under: Vec<&PartitionDetail> = d
        .partitions
        .iter()
        .filter(|p| p.is_under_replicated())
        .collect();
    let isr = if under.is_empty() {
        ("all in sync".to_string(), Style::Good)
    } else {
        (format!("{} under-replicated", under.len()), Style::Bad)
    };
    let size = match d.size_bytes {
        Some(s) => (bytes(s), Style::Normal),
        None => ("n/a".to_string(), Style::Muted),
    };
    let retention = match (&d.configs_unavailable, summary.retention_ms) {
        (_, Some(ms)) => (human_duration_ms(ms), Style::Normal),
        _ => ("n/a".to_string(), Style::Muted),
    };
    let grid = vec![
        vec![
            (
                "Records",
                (format!("≈{}", num(d.approximate_records)), Style::Normal),
            ),
            ("Size", size),
            ("Retention", retention),
        ],
        vec![
            ("Leaders", leaders(d)),
            ("ISR", isr),
            (
                "ID",
                (
                    d.topic_id.clone().unwrap_or_else(|| "-".into()),
                    Style::Muted,
                ),
            ),
        ],
    ];
    kv_grid(out, w, &grid)?;
    writeln!(w)?;

    // Partitions.
    let any_offline = d.partitions.iter().any(|p| !p.offline_replicas.is_empty());
    let max_size = d
        .partitions
        .iter()
        .filter_map(|p| p.size_bytes)
        .max()
        .unwrap_or(0);
    let mut cols = vec![
        Column::right("PARTITION"),
        Column::right("LEADER"),
        Column::left("REPLICAS"),
        Column::left("ISR"),
    ];
    if any_offline {
        cols.push(Column::left("OFFLINE"));
    }
    cols.extend([
        Column::right("LOW"),
        Column::right("HIGH"),
        Column::right("RECORDS").priority(2),
        Column::left("SIZE").priority(1),
    ]);
    let mut t = Table::new(cols);
    for p in &d.partitions {
        let bad = p.is_under_replicated();
        let mut row = vec![
            Cell::int(p.partition.into()),
            match p.leader {
                Some(l) => Cell::text(l.to_string()),
                None => Cell::text("-").human("none").style(Style::Bad),
            },
            Cell::text(join(&p.replicas)),
            Cell::text(join(&p.isr)).style(if bad { Style::Bad } else { Style::Normal }),
        ];
        if any_offline {
            row.push(Cell::text(join(&p.offline_replicas)).style(Style::Bad));
        }
        let opt = |v: Option<i64>| match v {
            Some(v) => Cell::int(v),
            None => Cell::text("").human("?").style(Style::Muted),
        };
        row.push(opt(p.low_watermark));
        row.push(opt(p.high_watermark));
        row.push(opt(p
            .high_watermark
            .zip(p.low_watermark)
            .map(|(h, l)| h - l)));
        row.push(match p.size_bytes {
            Some(s) => {
                Cell::text(s.to_string()).human(format!("{} {}", bar(s, max_size), human_bytes(s)))
            }
            None => Cell::text("").human("n/a").style(Style::Muted),
        });
        t.row(row);
    }
    out.write_table(w, &t)?;

    // Configs.
    writeln!(w)?;
    let heading = if all_configs {
        "CONFIGS"
    } else {
        "CONFIGS (non-default; --all-configs for all)"
    };
    writeln!(w, "{}", out.paint(heading, Style::Strong))?;
    if let Some(reason) = &d.configs_unavailable {
        writeln!(
            w,
            "{}",
            out.paint(&format!("unavailable: {reason}"), Style::Muted)
        )?;
    } else if d.configs.is_empty() {
        writeln!(w, "{}", out.paint("none", Style::Muted))?;
    } else {
        out.write_table(w, &config_table(&d.configs))?;
    }
    if let Some(reason) = &d.size_unavailable {
        writeln!(w)?;
        writeln!(
            w,
            "{}",
            out.paint(&format!("note: sizes unavailable: {reason}"), Style::Muted)
        )?;
    }
    Ok(())
}

pub(crate) fn config_table(configs: &[TopicConfig]) -> Table {
    let any_flags = configs.iter().any(|c| c.read_only || c.is_sensitive);
    let mut cols = vec![
        Column::left("NAME"),
        Column::left("VALUE"),
        Column::left("SOURCE").priority(1),
    ];
    if any_flags {
        cols.push(Column::left("FLAGS").priority(2));
    }
    let mut t = Table::new(cols);
    for c in configs {
        let style = if c.is_default {
            Style::Muted
        } else {
            Style::Normal
        };
        let value = match (&c.value, c.is_sensitive) {
            (_, true) => Cell::text("").human("(sensitive)").style(Style::Muted),
            (Some(v), _) => Cell::text(v.clone()).style(style),
            (None, _) => Cell::text("").human("(null)").style(Style::Muted),
        };
        let mut flags = Vec::new();
        if c.read_only {
            flags.push("read-only");
        }
        if c.is_sensitive {
            flags.push("sensitive");
        }
        let mut row = vec![
            Cell::text(c.name.clone()).style(style),
            value,
            Cell::text(c.source.as_str()).style(Style::Muted),
        ];
        if any_flags {
            row.push(Cell::text(flags.join(",")).style(Style::Muted));
        }
        t.row(row);
    }
    t
}

/// Partitions led per broker: `1:4  2:4  3:4`; leaderless partitions as `none:N`.
fn leaders(d: &TopicDetail) -> (String, Style) {
    let mut counts: BTreeMap<i32, usize> = BTreeMap::new();
    let mut none = 0;
    for p in &d.partitions {
        match p.leader {
            Some(l) => *counts.entry(l).or_default() += 1,
            None => none += 1,
        }
    }
    let mut parts: Vec<String> = counts.iter().map(|(b, n)| format!("{b}:{n}")).collect();
    if none > 0 {
        parts.push(format!("none:{none}"));
    }
    let style = if none > 0 { Style::Bad } else { Style::Normal };
    (parts.join("  "), style)
}

/// Rows of label/value pairs, aligned in columns.
fn kv_grid(out: &Out, w: &mut dyn Write, rows: &[Vec<(&str, (String, Style))>]) -> io::Result<()> {
    let ncols = rows.iter().map(Vec::len).max().unwrap_or(0);
    let mut label_w = vec![0; ncols];
    let mut value_w = vec![0; ncols];
    for row in rows {
        for (i, (label, (value, _))) in row.iter().enumerate() {
            label_w[i] = label_w[i].max(label.width());
            value_w[i] = value_w[i].max(value.width());
        }
    }
    for row in rows {
        let mut line = String::new();
        for (i, (label, (value, style))) in row.iter().enumerate() {
            let last = i + 1 == row.len();
            line.push_str(&out.paint(label, Style::Muted));
            line.push_str(&" ".repeat(label_w[i] - label.width() + 3));
            line.push_str(&out.paint(value, *style));
            if !last {
                line.push_str(&" ".repeat(value_w[i] - value.width() + 5));
            }
        }
        writeln!(w, "{}", line.trim_end())?;
    }
    Ok(())
}

fn join(ids: &[i32]) -> String {
    ids.iter().map(i32::to_string).collect::<Vec<_>>().join(",")
}

/// `▕██████▋ ▏`: `v` relative to `max`, 8 cells with eighth-block resolution.
fn bar(v: i64, max: i64) -> String {
    const CELLS: usize = 8;
    const PARTIAL: [char; 8] = [' ', '▏', '▎', '▍', '▌', '▋', '▊', '▉'];
    let eighths = if max <= 0 {
        0
    } else {
        ((v.max(0) as f64 / max as f64) * (CELLS * 8) as f64).round() as usize
    };
    let full = eighths / 8;
    let mut s = String::from("▕");
    s.push_str(&"█".repeat(full.min(CELLS)));
    if full < CELLS {
        s.push(PARTIAL[eighths % 8]);
        s.push_str(&" ".repeat(CELLS - full - 1));
    }
    s.push('▏');
    s
}

/// `604800000` → `7d`; `-1` → `forever`. Uses the largest unit that divides
/// the value exactly.
fn human_duration_ms(ms: i64) -> String {
    if ms < 0 {
        return "forever".into();
    }
    const UNITS: [(i64, &str); 4] = [
        (86_400_000, "d"),
        (3_600_000, "h"),
        (60_000, "m"),
        (1_000, "s"),
    ];
    for (unit, suffix) in UNITS {
        if ms >= unit && ms % unit == 0 {
            return format!("{}{suffix}", ms / unit);
        }
    }
    format!("{ms}ms")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn durations() {
        assert_eq!(human_duration_ms(604_800_000), "7d");
        assert_eq!(human_duration_ms(90_000_000), "25h");
        assert_eq!(human_duration_ms(1_500), "1500ms");
        assert_eq!(human_duration_ms(-1), "forever");
        assert_eq!(human_duration_ms(0), "0ms");
    }

    #[test]
    fn bars() {
        assert_eq!(bar(100, 100), "▕████████▏");
        assert_eq!(bar(0, 100), "▕        ▏");
        assert_eq!(bar(50, 100), "▕████    ▏");
        assert_eq!(bar(0, 0), "▕        ▏");
        assert_eq!(bar(1, 64), "▕▏       ▏");
        for v in 0..=100 {
            assert_eq!(bar(v, 100).width(), 10, "{v}");
        }
    }
}
