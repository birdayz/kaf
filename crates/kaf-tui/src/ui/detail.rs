//! Detail views: Topic (partitions, config, consumers) and Group (lag chart,
//! partition offsets, members).

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use unicode_width::UnicodeWidthStr;

use super::lists::{draw_table, lag_bar_style, lag_style, state_cell};
use super::table::{Column, Row, cell, highlighted};
use super::{empty_state, failure_state, key_line, loading, status_line};
use crate::app::{App, Hit, Item, ListId};
use crate::fmt;
use crate::theme::Styles;

/// `Topics › orders` on the left, a summary on the right.
fn breadcrumb(
    app: &mut App,
    parent: &str,
    name: &str,
    right: Line<'static>,
    area: Rect,
    buf: &mut Buffer,
) {
    let s = app.styles;
    let left = Line::from(vec![
        Span::styled(parent.to_string(), s.muted()),
        Span::styled(" › ", s.subtle()),
        Span::styled(name.to_string(), s.strong()),
    ]);
    let lw = left.width() as u16;
    buf.set_line(area.x, area.y, &left, area.width);
    app.hits.push((
        Rect::new(area.x, area.y, parent.width() as u16, 1),
        Hit::Back,
    ));
    let rw = right.width() as u16;
    if lw + rw + 4 <= area.width {
        buf.set_line(area.right() - rw, area.y, &right, rw);
    }
}

fn stat(spans: &mut Vec<Span<'static>>, s: &Styles, label: &str, value: Span<'static>) {
    if !spans.is_empty() {
        spans.push(Span::raw("    "));
    }
    spans.push(Span::styled(format!("{label} "), s.muted()));
    spans.push(value);
}

fn subtabs(
    app: &mut App,
    titles: &[(&str, Option<usize>)],
    active: usize,
    area: Rect,
    buf: &mut Buffer,
) {
    let s = app.styles;
    let mut x = area.x;
    for (i, (t, n)) in titles.iter().enumerate() {
        let st = if i == active { s.accent() } else { s.muted() };
        let mut spans = vec![Span::styled(t.to_string(), st)];
        if let Some(n) = n {
            spans.push(Span::styled(
                format!(" {n}"),
                if i == active { s.muted() } else { s.subtle() },
            ));
        }
        let line = Line::from(spans);
        let w = line.width() as u16;
        if x + w > area.right() {
            break;
        }
        buf.set_line(x, area.y, &line, w);
        if i == active {
            buf.set_string(x, area.y + 1, "━".repeat(usize::from(w)), s.accent());
        }
        app.hits.push((Rect::new(x, area.y, w, 2), Hit::SubTab(i)));
        x += w + 3;
    }
    let rest = area.right().saturating_sub(x.min(area.right()));
    if area.height > 1 {
        // A hairline under the inactive tabs.
        let x0 = area.x;
        for cx in x0..area.right() {
            if buf[(cx, area.y + 1)].symbol() == " " {
                buf[(cx, area.y + 1)].set_symbol("─").set_style(s.border());
            }
        }
        let _ = rest;
    }
}

// ---- Topic ----

pub fn topic(app: &mut App, name: &str, area: Rect, buf: &mut Buffer) {
    let s = app.styles;
    let summary = app
        .topics
        .data
        .as_ref()
        .and_then(|ts| ts.iter().find(|t| t.name == name))
        .cloned();
    let detail = app.topic.as_ref().map(|(_, l)| l.clone());

    let compact = detail
        .as_ref()
        .and_then(|d| d.data.as_ref())
        .and_then(|d| d.configs.iter().find(|c| c.name == "cleanup.policy"))
        .and_then(|c| c.value.clone());
    let mut right = vec![];
    if let Some(t) = &summary {
        right.push(Span::styled(
            fmt::plural(t.partitions as usize, "partition", "partitions"),
            s.muted(),
        ));
        right.push(Span::styled(
            format!(" · RF {}", t.replication_factor),
            s.muted(),
        ));
        if t.internal {
            right.push(Span::styled(" · internal", s.muted()));
        }
    }
    if let Some(p) = compact {
        right.push(Span::styled(format!(" · {p}"), s.muted()));
    }
    breadcrumb(app, "Topics", name, Line::from(right), area, buf);

    // Stats line.
    let mut stats = Vec::new();
    if let Some(t) = &summary {
        if let Some(r) = t.records {
            stat(
                &mut stats,
                &s,
                "Records",
                Span::styled(format!("≈{}", fmt::grouped(r as i64)), s.text()),
            );
        }
        if let Some(b) = t.size_bytes {
            stat(
                &mut stats,
                &s,
                "Size",
                Span::styled(fmt::bytes(b), s.text()),
            );
        }
        if let Some(r) = t.rate {
            stat(
                &mut stats,
                &s,
                "In",
                Span::styled(format!("{}/s ", fmt::rate(r)), s.text()),
            );
            let n = t.rate_history.len().min(16);
            stats.push(Span::styled(fmt::sparkline(&t.rate_history, n), s.data(0)));
        }
    }
    if let Some(d) = detail.as_ref().and_then(|d| d.data.as_ref()) {
        let under = d.partitions.iter().filter(|p| p.under_replicated()).count();
        let offline = d.partitions.iter().filter(|p| p.leader.is_none()).count();
        let isr = if offline > 0 {
            Span::styled(format!("{offline} offline"), s.danger())
        } else if under > 0 {
            Span::styled(format!("{under} under-replicated"), s.warning())
        } else {
            Span::styled("all in sync", s.success())
        };
        stat(&mut stats, &s, "ISR", isr);
    }
    if !stats.is_empty() {
        buf.set_line(area.x, area.y + 1, &Line::from(stats), area.width);
    }

    let body = Rect {
        y: area.y + 3,
        height: area.height.saturating_sub(3),
        ..area
    };
    let Some(loadable) = detail else { return };
    let Some(d) = loadable.data.clone() else {
        match loadable.error {
            Some(f) => failure_state(
                buf,
                body,
                &s,
                &format!("Couldn't describe {name}"),
                &f,
                &[("r", "retry"), ("esc", "back")],
            ),
            None => loading(app, "partitions", body, buf, loadable.since),
        }
        return;
    };

    let non_default = d.configs.iter().filter(|c| !c.is_default).count();
    let tab = app.topic_tab;
    subtabs(
        app,
        &[
            ("Partitions", Some(d.partitions.len())),
            ("Config", Some(non_default)),
            ("Consumers", Some(d.consumers.len())),
        ],
        tab,
        Rect { height: 2, ..body },
        buf,
    );
    let rest = Rect {
        y: body.y + 3,
        height: body.height.saturating_sub(3),
        ..body
    };
    let table_area = Rect {
        height: rest.height.saturating_sub(2),
        ..rest
    };
    let status = Rect {
        y: rest.bottom().saturating_sub(1),
        height: 1,
        ..rest
    };

    match tab {
        0 => {
            let items = app.items(ListId::Partitions);
            let max = d
                .partitions
                .iter()
                .map(|p| p.records())
                .max()
                .unwrap_or(0)
                .max(1);
            let columns = vec![
                Column::right("P"),
                Column::right("LEADER"),
                Column::left("REPLICAS").priority(3),
                Column::left("ISR").priority(1),
                Column::right("LOW").priority(4),
                Column::right("HIGH").priority(2),
                Column::right("RECORDS"),
                Column::left("SKEW").priority(5),
                Column::right("SIZE").priority(6),
            ];
            let ids = |v: &[i32]| v.iter().map(i32::to_string).collect::<Vec<_>>().join(",");
            let rows: Vec<Row> = items
                .iter()
                .map(|Item { index, .. }| {
                    let p = &d.partitions[*index];
                    Row::new(vec![
                        cell(p.id.to_string(), s.strong()),
                        p.leader.map_or_else(
                            || cell("none", s.danger()),
                            |l| cell(l.to_string(), s.text()),
                        ),
                        cell(ids(&p.replicas), s.muted()),
                        cell(
                            ids(&p.isr),
                            if p.under_replicated() {
                                s.warning()
                            } else {
                                s.muted()
                            },
                        ),
                        cell(fmt::grouped(p.low), s.muted()),
                        cell(fmt::grouped(p.high), s.text()),
                        cell(fmt::grouped(p.records() as i64), s.text()),
                        Line::from(vec![
                            Span::styled("▕", s.subtle()),
                            Span::styled(fmt::bar(p.records() as f64 / max as f64, 10), s.data(0)),
                            Span::styled("▏", s.subtle()),
                        ]),
                        cell(p.size_bytes.map(fmt::bytes).unwrap_or_default(), s.muted()),
                    ])
                })
                .collect();
            if rows.is_empty() {
                empty_state(
                    buf,
                    table_area,
                    &s,
                    Span::styled("○", s.muted()),
                    "No partitions",
                    vec![],
                );
            } else {
                draw_table(app, ListId::Partitions, &columns, &rows, table_area, buf);
            }
            let line = app
                .selected(ListId::Partitions)
                .and_then(|i| d.partitions.get(i))
                .map(|p| {
                    Line::from(vec![
                        Span::styled(format!("partition {}", p.id), s.strong()),
                        Span::styled("  ·  ", s.subtle()),
                        Span::styled(
                            format!("offsets {}–{}", fmt::grouped(p.low), fmt::grouped(p.high)),
                            s.muted(),
                        ),
                        Span::styled("  ·  ", s.subtle()),
                        Span::styled("enter", s.accent()),
                        Span::styled(" browse messages", s.muted()),
                    ])
                })
                .unwrap_or_default();
            status_line(app, ListId::Partitions, status, buf, line);
        }
        1 => {
            let items = app.items(ListId::Configs);
            if items.is_empty() {
                if !app
                    .list_ref(ListId::Configs)
                    .is_some_and(|l| !l.filter.is_empty())
                {
                    empty_state(
                        buf,
                        table_area,
                        &s,
                        Span::styled("○", s.muted()),
                        "All configs are defaults",
                        vec![key_line(&[("A", "show all configs")], &s)],
                    );
                }
            } else {
                let columns = vec![
                    Column::left("NAME").flex(16),
                    Column::left("VALUE").flex(8),
                    Column::left("SOURCE").priority(1),
                ];
                let rows: Vec<Row> = items
                    .iter()
                    .map(|Item { index, positions }| {
                        let c = &d.configs[*index];
                        let base = if c.is_default { s.muted() } else { s.text() };
                        let value = match (&c.value, c.sensitive) {
                            (_, true) | (None, _) => cell("••••••", s.subtle()),
                            (Some(v), _) => cell(
                                human_config(&c.name, v),
                                if c.is_default { s.muted() } else { s.accent() },
                            ),
                        };
                        Row::new(vec![
                            highlighted(&c.name, positions, base, s.matched()),
                            value,
                            cell(c.source.clone(), s.subtle()),
                        ])
                    })
                    .collect();
                draw_table(app, ListId::Configs, &columns, &rows, table_area, buf);
            }
            let line = app
                .selected(ListId::Configs)
                .and_then(|i| d.configs.get(i))
                .map(|c| {
                    Line::from(vec![
                        Span::styled(c.name.clone(), s.strong()),
                        Span::styled(" = ", s.subtle()),
                        Span::styled(
                            if c.sensitive {
                                "(sensitive)".into()
                            } else {
                                c.value.clone().unwrap_or_default()
                            },
                            s.muted(),
                        ),
                        Span::styled(
                            if app.all_configs {
                                "   A non-default only"
                            } else {
                                "   A show all"
                            },
                            s.subtle(),
                        ),
                    ])
                })
                .unwrap_or_default();
            status_line(app, ListId::Configs, status, buf, line);
        }
        _ => {
            let items = app.items(ListId::Consumers);
            if items.is_empty()
                && app
                    .list_ref(ListId::Consumers)
                    .is_none_or(|l| l.filter.is_empty())
            {
                empty_state(
                    buf,
                    table_area,
                    &s,
                    Span::styled("○", s.muted()),
                    "No consumer groups read this topic",
                    vec![Line::styled(
                        "Groups with committed offsets on this topic show up here.",
                        s.muted(),
                    )],
                );
            } else {
                let max = d.consumers.iter().map(|c| c.lag).max().unwrap_or(0).max(1);
                let columns = vec![
                    Column::left("GROUP").flex(12),
                    Column::left("STATE"),
                    Column::right("MEMBERS").priority(2),
                    Column::right("LAG"),
                    Column::left("").priority(1),
                ];
                let rows: Vec<Row> = items
                    .iter()
                    .map(|Item { index, positions }| {
                        let c = &d.consumers[*index];
                        Row::new(vec![
                            highlighted(&c.group, positions, s.text(), s.matched()),
                            state_cell(&s, &c.state, true),
                            cell(c.members.to_string(), s.muted()),
                            cell(fmt::grouped(c.lag), lag_style(&s, c.lag)),
                            cell(
                                fmt::bar(c.lag as f64 / max as f64, 12),
                                lag_bar_style(&s, c.lag),
                            ),
                        ])
                    })
                    .collect();
                draw_table(app, ListId::Consumers, &columns, &rows, table_area, buf);
            }
            status_line(app, ListId::Consumers, status, buf, Line::raw(""));
        }
    }
}

/// Durations and sizes in config values get a human hint: `604800000 (7d)`.
fn human_config(name: &str, v: &str) -> String {
    let Ok(n) = v.parse::<i64>() else {
        return v.to_string();
    };
    if n == -1 {
        return format!("{v} (unlimited)");
    }
    if n == -2 && name.starts_with("local.retention.") {
        return format!("{v} (same as retention)");
    }
    if n < 0 {
        return v.to_string();
    }
    if name.ends_with(".ms") && n >= 1000 && n % 1000 == 0 {
        let secs = n / 1000;
        let h = match secs {
            s if s % 86_400 == 0 => format!("{}d", s / 86_400),
            s if s % 3600 == 0 => format!("{}h", s / 3600),
            s if s % 60 == 0 => format!("{}m", s / 60),
            s => format!("{s}s"),
        };
        return format!("{v} ({h})");
    }
    if name.ends_with(".bytes") && n >= 1024 {
        return format!("{v} ({})", fmt::bytes(n as u64));
    }
    v.to_string()
}

/// A filled area chart of `values` stretched over `area`, scaled to the
/// series' range (with headroom below the minimum) so trends stay visible on
/// large absolute values. Eighth blocks give sub-cell height.
pub fn area_chart(buf: &mut Buffer, area: Rect, values: &[f64], style: Style, baseline: Style) {
    const PARTS: [&str; 9] = [" ", "▁", "▂", "▃", "▄", "▅", "▆", "▇", "█"];
    if values.is_empty() || area.width == 0 || area.height == 0 {
        return;
    }
    let hi = values.iter().copied().fold(f64::MIN, f64::max);
    let lo_raw = values.iter().copied().fold(f64::MAX, f64::min);
    let lo = (lo_raw - (hi - lo_raw) * 0.15).max(0.0);
    let span = (hi - lo).max(f64::EPSILON);
    let w = usize::from(area.width);
    let levels = f64::from(area.height) * 8.0;
    for col in 0..w {
        // Nearest sample for this column (stretched, oldest on the left).
        let i = if w == 1 {
            values.len() - 1
        } else {
            col * (values.len() - 1) / (w - 1)
        };
        let v = values[i];
        let filled = if hi <= 0.0 {
            0.0
        } else {
            ((v - lo) / span * levels).round().max(1.0)
        };
        for row in 0..area.height {
            let n = (filled - f64::from(row) * 8.0).clamp(0.0, 8.0) as usize;
            let (x, y) = (area.x + col as u16, area.bottom() - 1 - row);
            if n > 0 {
                buf.set_string(x, y, PARTS[n], style);
            } else if row == 0 {
                buf.set_string(x, y, "▁", baseline);
            }
        }
    }
}

// ---- Group ----

pub fn group(app: &mut App, name: &str, area: Rect, buf: &mut Buffer) {
    let s = app.styles;
    let loadable = app.group.as_ref().map(|(_, l)| l.clone());
    let d = loadable.as_ref().and_then(|l| l.data.clone());
    let row = app
        .groups
        .data
        .as_ref()
        .and_then(|gs| gs.iter().find(|g| g.name == name))
        .cloned();
    let state = d
        .as_ref()
        .map(|d| d.state.clone())
        .or(row.as_ref().map(|r| r.state.clone()));
    let mut right = Vec::new();
    if let Some(st) = &state {
        right.extend(state_cell(&s, st, false).spans);
    }
    if let Some(d) = &d {
        right.push(Span::styled(format!(" · {}", d.kind), s.muted()));
        if let Some(a) = &d.assignor {
            right.push(Span::styled(format!(" · {a}"), s.muted()));
        }
    }
    breadcrumb(app, "Groups", name, Line::from(right), area, buf);
    let body = Rect {
        y: area.y + 2,
        height: area.height.saturating_sub(2),
        ..area
    };
    let Some(loadable) = loadable else { return };
    let Some(d) = d else {
        match loadable.error {
            Some(f) => failure_state(
                buf,
                body,
                &s,
                &format!("Couldn't describe {name}"),
                &f,
                &[("r", "retry"), ("esc", "back")],
            ),
            None => loading(app, "group", body, buf, loadable.since),
        }
        return;
    };

    let total = d.total_lag();
    let mut stats = Vec::new();
    stat(
        &mut stats,
        &s,
        "Lag",
        Span::styled(
            fmt::grouped(total),
            lag_style(&s, total).add_modifier(ratatui::style::Modifier::BOLD),
        ),
    );
    stat(
        &mut stats,
        &s,
        "Members",
        Span::styled(d.members.len().to_string(), s.text()),
    );
    let topics: std::collections::BTreeSet<&str> =
        d.offsets.iter().map(|o| o.topic.as_str()).collect();
    stat(
        &mut stats,
        &s,
        "Topics",
        Span::styled(topics.len().to_string(), s.text()),
    );
    stat(
        &mut stats,
        &s,
        "Partitions",
        Span::styled(d.offsets.len().to_string(), s.text()),
    );
    if let Some(c) = d.coordinator {
        stat(
            &mut stats,
            &s,
            "Coordinator",
            Span::styled(c.to_string(), s.text()),
        );
    }
    buf.set_line(area.x, area.y + 1, &Line::from(stats), area.width);

    // Lag chart: taller when there is room.
    let chart_h: u16 = if body.height >= 30 {
        6
    } else if body.height >= 18 {
        3
    } else {
        0
    };
    let mut y = body.y + 1;
    if chart_h > 0 && !d.lag_history.is_empty() {
        let max = d.lag_history.iter().copied().fold(0.0_f64, f64::max);
        let label = Line::from(vec![
            Span::styled("Lag", s.muted()),
            Span::styled(format!(" · last {}s", d.lag_history.len()), s.subtle()),
        ]);
        buf.set_line(body.x, y, &label, body.width);
        let max_label = format!("max {}", fmt::grouped(max as i64));
        buf.set_string(
            body.right().saturating_sub(max_label.len() as u16),
            y,
            &max_label,
            s.subtle(),
        );
        let style = if total > 0 {
            lag_style(&s, total)
        } else {
            s.success()
        };
        area_chart(
            buf,
            Rect::new(body.x, y + 1, body.width, chart_h),
            &d.lag_history,
            style,
            s.border(),
        );
        y += chart_h + 2;
    }

    let tab = app.group_tab;
    let sub = Rect {
        y,
        height: body.bottom().saturating_sub(y),
        ..body
    };
    subtabs(
        app,
        &[
            ("Partitions", Some(d.offsets.len())),
            ("Members", Some(d.members.len())),
        ],
        tab,
        Rect { height: 2, ..sub },
        buf,
    );
    let rest = Rect {
        y: sub.y + 3,
        height: sub.height.saturating_sub(3),
        ..sub
    };
    let table_area = Rect {
        height: rest.height.saturating_sub(2),
        ..rest
    };
    let status = Rect {
        y: rest.bottom().saturating_sub(1),
        height: 1,
        ..rest
    };

    if tab == 0 {
        let items = app.items(ListId::Offsets);
        let max = d
            .offsets
            .iter()
            .filter_map(|o| o.lag)
            .max()
            .unwrap_or(0)
            .max(1);
        let columns = vec![
            Column::left("TOPIC").flex(10),
            Column::right("P"),
            Column::right("COMMITTED").priority(2),
            Column::right("END").priority(3),
            Column::right("LAG"),
            Column::left("").priority(4),
            Column::left("MEMBER").flex(8).priority(1),
        ];
        let any_uncommitted = d.offsets.iter().any(|o| o.committed.is_none());
        let rows: Vec<Row> = items
            .iter()
            .map(|Item { index, positions }| {
                let o = &d.offsets[*index];
                let lag = o.lag.unwrap_or(0);
                Row::new(vec![
                    highlighted(&o.topic, positions, s.text(), s.matched()),
                    cell(o.partition.to_string(), s.strong()),
                    o.committed.map_or_else(
                        || cell("none", s.warning()),
                        |c| cell(fmt::grouped(c), s.muted()),
                    ),
                    cell(fmt::grouped(o.end), s.muted()),
                    cell(
                        format!(
                            "{}{}",
                            fmt::grouped(lag),
                            if o.committed.is_none() { "*" } else { "" }
                        ),
                        lag_style(&s, lag),
                    ),
                    cell(
                        fmt::bar(lag as f64 / max as f64, 10),
                        lag_bar_style(&s, lag),
                    ),
                    o.member
                        .clone()
                        .map_or_else(|| cell("unassigned", s.subtle()), |m| cell(m, s.muted())),
                ])
            })
            .collect();
        if rows.is_empty() {
            empty_state(
                buf,
                table_area,
                &s,
                Span::styled("○", s.muted()),
                "No committed offsets",
                vec![Line::styled(
                    "This group has not committed any offsets.",
                    s.muted(),
                )],
            );
        } else {
            draw_table(app, ListId::Offsets, &columns, &rows, table_area, buf);
        }
        let note = if any_uncommitted {
            Line::from(vec![
                Span::styled("* ", s.warning()),
                Span::styled(
                    "no committed offset: lag counted from the log start",
                    s.muted(),
                ),
            ])
        } else {
            Line::raw("")
        };
        status_line(app, ListId::Offsets, status, buf, note);
    } else {
        let items = app.items(ListId::Members);
        if items.is_empty()
            && app
                .list_ref(ListId::Members)
                .is_none_or(|l| l.filter.is_empty())
        {
            empty_state(
                buf,
                table_area,
                &s,
                Span::styled("○", s.muted()),
                "No active members",
                vec![Line::styled(
                    "No consumer is running in this group; lag grows until one starts.",
                    s.muted(),
                )],
            );
        } else {
            let columns = vec![
                Column::left("CLIENT ID").flex(12),
                Column::left("HOST").priority(2),
                Column::right("PARTITIONS"),
                Column::left("ASSIGNMENT").flex(10).priority(1),
                Column::left("MEMBER ID").flex(10).priority(3),
            ];
            let rows: Vec<Row> = items
                .iter()
                .map(|Item { index, positions }| {
                    let m = &d.members[*index];
                    let n: usize = m.assignment.iter().map(|(_, p)| p.len()).sum();
                    let a = m
                        .assignment
                        .iter()
                        .map(|(t, ps)| {
                            format!(
                                "{t}[{}]",
                                ps.iter().map(i32::to_string).collect::<Vec<_>>().join(",")
                            )
                        })
                        .collect::<Vec<_>>()
                        .join(" ");
                    Row::new(vec![
                        highlighted(&m.client_id, positions, s.text(), s.matched()),
                        cell(m.host.clone(), s.muted()),
                        cell(n.to_string(), s.text()),
                        cell(a, s.muted()),
                        cell(m.member_id.clone(), s.subtle()),
                    ])
                })
                .collect();
            draw_table(app, ListId::Members, &columns, &rows, table_area, buf);
        }
        status_line(app, ListId::Members, status, buf, Line::raw(""));
    }
}

#[cfg(test)]
mod tests {
    use super::human_config;

    #[test]
    fn config_hints() {
        assert_eq!(human_config("retention.ms", "604800000"), "604800000 (7d)");
        assert_eq!(human_config("segment.ms", "5400000"), "5400000 (90m)");
        assert_eq!(human_config("retention.bytes", "-1"), "-1 (unlimited)");
        assert_eq!(
            human_config("segment.bytes", "1073741824"),
            "1073741824 (1.0 GiB)"
        );
        assert_eq!(human_config("cleanup.policy", "compact"), "compact");
        // Negative sentinel values read as "same as retention".
        assert_eq!(
            human_config("local.retention.ms", "-2"),
            "-2 (same as retention)"
        );
        assert_eq!(human_config("segment.ms", "1500"), "1500");
        assert_eq!(human_config("x.ms", "-5"), "-5");
    }
}
