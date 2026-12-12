//! Top-level list views: Topics, Groups, Nodes, Clusters.

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::text::{Line, Span};

use super::table::{Column, Row, TableView, cell, highlighted, scroll_offset};
use super::{empty_state, failure_state, key_line, loading, spinner, status_line};
use crate::app::{App, Hit, Item, ListId};
use crate::fmt;
use crate::model::{GroupState, Reach};
use crate::theme::Styles;

/// Splits a list body into table area and the status line below it.
fn split(area: Rect) -> (Rect, Rect) {
    let table = Rect {
        height: area.height.saturating_sub(2),
        ..area
    };
    let status = Rect {
        y: area.bottom().saturating_sub(1),
        height: 1,
        ..area
    };
    (table, status)
}

/// Draws the table and records mouse targets for its rows.
pub fn draw_table(
    app: &mut App,
    id: ListId,
    columns: &[Column],
    rows: &[Row],
    area: Rect,
    buf: &mut Buffer,
) {
    draw_table_window(app, id, columns, rows, None, area, buf);
}

/// Like [`draw_table`] for long lists: `rows` are only the visible ones,
/// starting at `window.0` of `window.1` in total.
pub fn draw_table_window(
    app: &mut App,
    id: ListId,
    columns: &[Column],
    rows: &[Row],
    window: Option<(usize, usize)>,
    area: Rect,
    buf: &mut Buffer,
) {
    let s = app.styles;
    let mouse = app.mouse;
    let mut state = app.list(id).table;
    let layout = TableView {
        columns,
        rows,
        window,
        mouse,
        focused: true,
    }
    .render(buf, area, &s, &mut state);
    app.list(id).table = state;
    for i in 0..usize::from(layout.body.height) {
        let pos = layout.offset + i;
        if pos >= layout.len {
            break;
        }
        let r = Rect {
            y: layout.body.y + i as u16,
            height: 1,
            ..layout.body
        };
        app.hits.push((r, Hit::Row(id, pos)));
    }
}

fn no_match(app: &App, id: ListId, area: Rect, buf: &mut Buffer, noun: &str) -> bool {
    let filter = app
        .list_ref(id)
        .map(|l| l.filter.clone())
        .unwrap_or_default();
    if filter.is_empty() {
        return false;
    }
    let s = &app.styles;
    empty_state(
        buf,
        area,
        s,
        Span::styled("∅", s.muted()),
        &format!("No {noun} match “{filter}”"),
        vec![key_line(
            &[("esc", "clear the filter"), ("backspace", "edit")],
            s,
        )],
    );
    true
}

pub fn lag_style(s: &Styles, lag: i64) -> Style {
    match lag {
        ..=0 => s.muted(),
        1..=9_999 => s.text(),
        10_000..=999_999 => s.warning(),
        _ => s.danger(),
    }
}

/// Color of a lag bar: a data hue normally (text color would be a solid
/// black block in the light theme), warning and danger by size.
pub fn lag_bar_style(s: &Styles, lag: i64) -> Style {
    match lag {
        ..=0 => s.subtle(),
        1..=9_999 => s.data(0),
        10_000..=999_999 => s.warning(),
        _ => s.danger(),
    }
}

pub fn state_cell(s: &Styles, st: &GroupState, short: bool) -> Line<'static> {
    let style = match st {
        GroupState::Stable => s.success(),
        GroupState::PreparingRebalance
        | GroupState::CompletingRebalance
        | GroupState::Assigning
        | GroupState::Reconciling => s.warning(),
        GroupState::Empty => s.muted(),
        GroupState::Dead => s.danger(),
        GroupState::Unknown(_) => s.subtle(),
    };
    let label = if short { st.short() } else { st.label() };
    Line::from(vec![
        Span::styled("● ", style),
        Span::styled(label.to_string(), style),
    ])
}

// ---- Topics ----

/// Rows above and below the viewport whose watermarks are fetched too, so a
/// scroll step finds them ready.
const MARKS_MARGIN: usize = 100;
/// Lists up to this long get watermarks for every row.
const MARKS_WHOLE: usize = 300;

pub fn topics(app: &mut App, area: Rect, buf: &mut Buffer) {
    let s = app.styles;
    if app.topics.data.is_none() {
        match app.topics.error.clone() {
            Some(f) => failure_state(buf, area, &s, "Couldn't list topics", &f, &[("r", "retry")]),
            None => loading(app, "topics", area, buf, app.topics.since),
        }
        return;
    }
    let (table_area, status) = split(area);
    let items = app.items(ListId::Topics);
    if items.is_empty() {
        if !no_match(app, ListId::Topics, table_area, buf, "topics") {
            let hidden = app
                .topics
                .data
                .as_ref()
                .map_or(0, |t| t.iter().filter(|t| t.internal).count());
            let mut body = vec![
                Line::styled("This cluster has no topics yet.", s.muted()),
                Line::from(vec![
                    Span::styled("Create one with ", s.muted()),
                    Span::styled("kaf topic create NAME", s.accent()),
                ]),
            ];
            if hidden > 0 {
                body.push(Line::raw(""));
                body.push(key_line(
                    &[("i", &format!("show {hidden} internal topics"))],
                    &s,
                ));
            }
            empty_state(
                buf,
                table_area,
                &s,
                Span::styled("○", s.muted()),
                "No topics",
                body,
            );
        }
        status_line(app, ListId::Topics, status, buf, Line::raw(""));
        return;
    }
    let Some(data) = app.topics.data.clone() else {
        return;
    };
    let has = |f: &dyn Fn(&crate::model::TopicRow) -> bool| data.iter().any(f);
    let (has_records, has_size, has_rate) = (
        has(&|t| t.records.is_some()),
        has(&|t| t.size_bytes.is_some()),
        has(&|t| t.rate.is_some()),
    );
    let sort = app.list_ref(ListId::Topics).map_or(0, |l| l.sort);

    let mut columns = vec![
        Column::left("NAME").flex(12),
        Column::right("PARTS").sorted(sort == 3),
        Column::right("REPL").priority(3),
    ];
    if has_records {
        columns.push(Column::right("RECORDS").priority(1).sorted(sort == 1));
    }
    if has_size {
        columns.push(Column::right("SIZE").priority(4));
    }
    if has_rate {
        columns.push(Column::left("TREND").priority(5));
        columns.push(Column::right("IN/S").priority(2).sorted(sort == 2));
    }
    // Only the visible rows are built (10k topics must not cost 10k rows per
    // frame), and the session is told which topics to fetch watermarks for.
    let height = usize::from(table_area.height.saturating_sub(1));
    let (sel, off) = app
        .list_ref(ListId::Topics)
        .map_or((0, 0), |l| (l.table.selected, l.table.offset));
    let first = scroll_offset(sel, off, items.len(), height);
    let end = (first + height).min(items.len());
    // A short (e.g. filtered) list is fetched whole.
    let (from, to) = if items.len() <= MARKS_WHOLE {
        (0, items.len())
    } else {
        (
            first.saturating_sub(MARKS_MARGIN),
            (end + MARKS_MARGIN).min(items.len()),
        )
    };
    app.want_marks(items[from..to].iter().map(|it| data[it.index].name.clone()));
    let rows: Vec<Row> = items[first..end]
        .iter()
        .map(|Item { index, positions }| {
            let t = &data[*index];
            let base = if t.internal { s.muted() } else { s.text() };
            let mut cells = vec![
                highlighted(&t.name, positions, base, s.matched()),
                cell(fmt::grouped(i64::from(t.partitions)), base),
                {
                    let bad = t.uneven_replication || t.under_replicated.unwrap_or(0) > 0;
                    let st = if bad { s.warning() } else { s.muted() };
                    cell(t.replication_factor.to_string(), st)
                },
            ];
            if has_records {
                cells.push(cell(t.records.map(fmt::count).unwrap_or_default(), base));
            }
            if has_size {
                cells.push(cell(
                    t.size_bytes.map(fmt::bytes).unwrap_or_default(),
                    s.muted(),
                ));
            }
            if has_rate {
                let active = t.rate.unwrap_or(0.0) > 0.0;
                cells.push(cell(
                    fmt::sparkline(&t.rate_history, 10),
                    if active { s.data(0) } else { s.subtle() },
                ));
                cells.push(cell(
                    t.rate.map(fmt::rate).unwrap_or_default(),
                    if active { base } else { s.muted() },
                ));
            }
            Row::new(cells)
        })
        .collect();
    draw_table_window(
        app,
        ListId::Topics,
        &columns,
        &rows,
        Some((first, items.len())),
        table_area,
        buf,
    );

    let detail = app
        .selected(ListId::Topics)
        .and_then(|i| data.get(i))
        .map(|t| {
            let mut parts = vec![
                (
                    fmt::plural(t.partitions as usize, "partition", "partitions"),
                    s.muted(),
                ),
                (format!("RF {}", t.replication_factor), s.muted()),
            ];
            if let Some(r) = t.records {
                parts.push((format!("≈{} records", fmt::grouped(r as i64)), s.muted()));
            }
            if let Some(b) = t.size_bytes {
                parts.push((format!("{} bytes", fmt::grouped(b as i64)), s.muted()));
            }
            if let Some(r) = t.rate {
                parts.push((format!("{r:.1} records/s"), s.muted()));
            }
            if let Some(n) = t.under_replicated.filter(|n| *n > 0) {
                parts.push((format!("{n} under-replicated"), s.warning()));
            }
            if t.internal {
                parts.push(("internal".into(), s.muted()));
            }
            let mut spans = vec![Span::styled(t.name.clone(), s.strong())];
            for (text, style) in parts {
                spans.push(Span::styled("  ·  ", s.subtle()));
                spans.push(Span::styled(text, style));
            }
            Line::from(spans)
        })
        .unwrap_or_default();
    status_line(app, ListId::Topics, status, buf, detail);
}

// ---- Groups ----

pub fn groups(app: &mut App, area: Rect, buf: &mut Buffer) {
    let s = app.styles;
    if app.groups.data.is_none() {
        match app.groups.error.clone() {
            Some(f) => failure_state(
                buf,
                area,
                &s,
                "Couldn't list consumer groups",
                &f,
                &[("r", "retry")],
            ),
            None => loading(app, "consumer groups", area, buf, app.groups.since),
        }
        return;
    }
    let (table_area, status) = split(area);
    let items = app.items(ListId::Groups);
    if items.is_empty() {
        if !no_match(app, ListId::Groups, table_area, buf, "groups") {
            empty_state(
                buf,
                table_area,
                &s,
                Span::styled("○", s.muted()),
                "No consumer groups",
                vec![
                    Line::styled(
                        "Groups appear here once a consumer commits offsets.",
                        s.muted(),
                    ),
                    Line::from(vec![
                        Span::styled("Try ", s.muted()),
                        Span::styled("kaf consume TOPIC -g NAME --commit", s.accent()),
                    ]),
                ],
            );
        }
        status_line(app, ListId::Groups, status, buf, Line::raw(""));
        return;
    }
    let Some(data) = app.groups.data.clone() else {
        return;
    };
    let sort = app.list_ref(ListId::Groups).map_or(0, |l| l.sort);
    let narrow = area.width < 100;
    let columns = vec![
        Column::left("NAME").flex(12),
        Column::left("STATE"),
        Column::left("TYPE").priority(4),
        Column::right("MEMBERS").priority(2).sorted(sort == 2),
        Column::right("TOPICS").priority(5),
        Column::right("LAG").sorted(sort == 1),
        Column::left("TREND").priority(3),
    ];
    let rows: Vec<Row> = items
        .iter()
        .map(|Item { index, positions }| {
            let g = &data[*index];
            let lag = g.lag.map_or_else(
                || cell("—", s.subtle()),
                |l| cell(fmt::grouped(l), lag_style(&s, l)),
            );
            let trend_style = if g.lag_history.last().copied().unwrap_or(0.0)
                > g.lag_history.first().copied().unwrap_or(0.0) * 1.2
            {
                s.warning()
            } else {
                s.data(0)
            };
            Row::new(vec![
                highlighted(&g.name, positions, s.text(), s.matched()),
                state_cell(&s, &g.state, narrow),
                cell(g.kind.clone(), s.muted()),
                cell(
                    g.members.to_string(),
                    if g.members == 0 { s.muted() } else { s.text() },
                ),
                cell(g.topics.to_string(), s.muted()),
                lag,
                cell(
                    if g.lag.is_some() {
                        fmt::sparkline(&g.lag_history, 10)
                    } else {
                        String::new()
                    },
                    trend_style,
                ),
            ])
        })
        .collect();
    draw_table(app, ListId::Groups, &columns, &rows, table_area, buf);
    let detail = app
        .selected(ListId::Groups)
        .and_then(|i| data.get(i))
        .map(|g| {
            Line::from(vec![
                Span::styled(g.name.clone(), s.strong()),
                Span::styled("  ·  ", s.subtle()),
                Span::styled(g.state.label().to_string(), s.muted()),
                Span::styled("  ·  ", s.subtle()),
                Span::styled(
                    fmt::plural(g.members as usize, "member", "members"),
                    s.muted(),
                ),
                Span::styled("  ·  ", s.subtle()),
                Span::styled(
                    g.lag
                        .map_or("lag unknown".into(), |l| format!("lag {}", fmt::grouped(l))),
                    s.muted(),
                ),
            ])
        })
        .unwrap_or_default();
    status_line(app, ListId::Groups, status, buf, detail);
}

// ---- Nodes ----

pub fn nodes(app: &mut App, area: Rect, buf: &mut Buffer) {
    let s = app.styles;
    let Some(view) = app.nodes.data.clone() else {
        match app.nodes.error.clone() {
            Some(f) => failure_state(
                buf,
                area,
                &s,
                "Couldn't describe the cluster",
                &f,
                &[("r", "retry")],
            ),
            None => loading(app, "brokers", area, buf, app.nodes.since),
        }
        return;
    };
    let summary = Line::from(vec![
        Span::styled("Cluster ", s.muted()),
        Span::styled(view.cluster_id.clone(), s.text()),
        Span::styled("  ·  ", s.subtle()),
        Span::styled("controller ", s.muted()),
        Span::styled(view.controller_id.to_string(), s.text()),
        Span::styled("  ·  ", s.subtle()),
        Span::styled(
            fmt::plural(view.nodes.len(), "broker", "brokers"),
            s.muted(),
        ),
        {
            let fenced = view.nodes.iter().filter(|n| n.is_fenced).count();
            if fenced > 0 {
                Span::styled(format!("  ·  {fenced} fenced"), s.danger())
            } else {
                Span::raw("")
            }
        },
    ]);
    buf.set_line(area.x + 2, area.y, &summary, area.width.saturating_sub(2));
    let rest = Rect {
        y: area.y + 2,
        height: area.height.saturating_sub(2),
        ..area
    };
    let (table_area, status) = split(rest);
    let items = app.items(ListId::Nodes);
    if items.is_empty() {
        if !no_match(app, ListId::Nodes, table_area, buf, "brokers") {
            empty_state(
                buf,
                table_area,
                &s,
                Span::styled("○", s.muted()),
                "No brokers",
                vec![Line::styled("The cluster reported no brokers.", s.muted())],
            );
        }
        status_line(app, ListId::Nodes, status, buf, Line::raw(""));
        return;
    }
    let has_leaders = view.nodes.iter().any(|n| n.leaders.is_some());
    let mut columns = vec![
        Column::right("ID"),
        Column::left("ADDRESS").flex(16),
        Column::left("RACK").priority(2),
        Column::left("ROLE").priority(1),
    ];
    if has_leaders {
        columns.push(Column::right("LEADERS").priority(3));
        columns.push(Column::right("REPLICAS").priority(4));
    }
    columns.push(Column::left("STATUS"));
    let max_leaders = view
        .nodes
        .iter()
        .filter_map(|n| n.leaders)
        .max()
        .unwrap_or(0);
    let rows: Vec<Row> = items
        .iter()
        .map(|Item { index, positions }| {
            let n = &view.nodes[*index];
            let addr = format!("{}:{}", n.host, n.port);
            let mut cells = vec![
                cell(n.id.to_string(), s.strong()),
                highlighted(
                    &addr,
                    &positions
                        .iter()
                        .filter_map(|p| p.checked_sub(n.id.to_string().len() as u32 + 1))
                        .collect::<Vec<_>>(),
                    s.text(),
                    s.matched(),
                ),
                cell(
                    n.rack.clone().unwrap_or_else(|| "—".into()),
                    if n.rack.is_some() {
                        s.muted()
                    } else {
                        s.subtle()
                    },
                ),
                if n.is_controller {
                    cell("controller", s.accent())
                } else {
                    cell("broker", s.muted())
                },
            ];
            if has_leaders {
                let l = n.leaders.unwrap_or(0);
                let skew = max_leaders > 0 && f64::from(l) < f64::from(max_leaders) * 0.5;
                cells.push(cell(
                    fmt::grouped(i64::from(l)),
                    if skew { s.warning() } else { s.text() },
                ));
                cells.push(cell(
                    n.replicas
                        .map(|r| fmt::grouped(i64::from(r)))
                        .unwrap_or_default(),
                    s.muted(),
                ));
            }
            cells.push(if n.is_fenced {
                Line::from(vec![
                    Span::styled("● ", s.danger()),
                    Span::styled("fenced", s.danger()),
                ])
            } else {
                Line::from(vec![
                    Span::styled("● ", s.success()),
                    Span::styled("online", s.muted()),
                ])
            });
            Row::new(cells)
        })
        .collect();
    draw_table(app, ListId::Nodes, &columns, &rows, table_area, buf);
    let detail = app
        .selected(ListId::Nodes)
        .and_then(|i| view.nodes.get(i))
        .map(|n| {
            Line::from(vec![
                Span::styled(format!("broker {}", n.id), s.strong()),
                Span::styled("  ·  ", s.subtle()),
                Span::styled(format!("{}:{}", n.host, n.port), s.muted()),
            ])
        })
        .unwrap_or_default();
    status_line(app, ListId::Nodes, status, buf, detail);
}

// ---- Clusters ----

pub fn clusters(app: &mut App, area: Rect, buf: &mut Buffer) {
    let s = app.styles;
    let (table_area, status) = split(area);
    if app.clusters.is_empty() {
        empty_state(
            buf,
            table_area,
            &s,
            Span::styled("○", s.muted()),
            "No clusters configured",
            vec![
                Line::styled(
                    format!(
                        "kaf is connected to {} (the zero-config default).",
                        app.cluster
                    ),
                    s.muted(),
                ),
                Line::from(vec![
                    Span::styled("Add one with ", s.muted()),
                    Span::styled("kaf config add-cluster NAME -b HOST:PORT", s.accent()),
                ]),
            ],
        );
        return;
    }
    let items = app.items(ListId::Clusters);
    if items.is_empty() {
        no_match(app, ListId::Clusters, table_area, buf, "clusters");
        status_line(app, ListId::Clusters, status, buf, Line::raw(""));
        return;
    }
    let data = app.clusters.clone();
    let columns = vec![
        Column::left(" "),
        Column::left("NAME"),
        Column::left("BROKERS").flex(14).priority(3),
        Column::left("PROVIDER").priority(2),
        Column::left("AUTH").priority(4),
        Column::left("MODE").priority(1),
        Column::left("STATUS"),
    ];
    let spin = spinner(app);
    let rows: Vec<Row> = items
        .iter()
        .map(|Item { index, positions }| {
            let c = &data[*index];
            let current = c.name == app.cluster;
            let name_style = c
                .color
                .as_deref()
                .and_then(|col| s.tokens().named(col))
                .map(|t| s.token(t))
                .unwrap_or(if current { s.strong() } else { s.text() });
            let name = highlighted(&c.name, positions, name_style, s.matched());
            let brokers = match c.brokers.len() {
                0 => "—".to_string(),
                1 => c.brokers[0].clone(),
                n => format!("{} +{}", c.brokers[0], n - 1),
            };
            let reach = match app.reach.get(&c.name) {
                None | Some(Reach::Probing) => Line::from(vec![
                    Span::styled(spin, s.muted()),
                    Span::styled(" checking", s.subtle()),
                ]),
                Some(Reach::Reachable(d)) => Line::from(vec![
                    Span::styled("● ", s.success()),
                    Span::styled(fmt::latency(*d), s.muted()),
                ]),
                Some(Reach::Unreachable(e)) => Line::from(vec![
                    Span::styled("● ", s.danger()),
                    Span::styled(e.clone(), s.danger()),
                ]),
                Some(Reach::Tunneled) => Line::from(vec![
                    Span::styled("◌ ", s.info()),
                    Span::styled(
                        format!("via {}", c.via.clone().unwrap_or_default()),
                        s.muted(),
                    ),
                ]),
            };
            Row::new(vec![
                if current {
                    cell("●", s.accent())
                } else {
                    cell(" ", s.text())
                },
                name,
                cell(brokers, s.muted()),
                cell(c.provider.clone().unwrap_or_else(|| "—".into()), s.text()),
                cell(c.auth.clone(), s.muted()),
                if c.read_only {
                    cell("read-only", s.warning())
                } else {
                    cell("", s.muted())
                },
                reach,
            ])
        })
        .collect();
    draw_table(app, ListId::Clusters, &columns, &rows, table_area, buf);
    let mut link = None;
    let detail = app
        .selected(ListId::Clusters)
        .and_then(|i| data.get(i))
        .map(|c| {
            let mut spans = vec![Span::styled(c.name.clone(), s.strong())];
            spans.push(Span::styled("  ·  ", s.subtle()));
            spans.push(Span::styled(c.brokers.join(", "), s.muted()));
            if c.name == app.cluster {
                spans.push(Span::styled("  ·  connected", s.accent()));
            }
            // Cloud console, where the provider and address give it away (OSC 8).
            if let Some(url) = crate::links::console_url(c.provider.as_deref(), &c.brokers) {
                spans.push(Span::styled("  ·  console ", s.muted()));
                let x = status.x + 2 + Line::from(spans.clone()).width() as u16;
                let w = (url.chars().count() as u16).min(status.right().saturating_sub(x));
                // Only when the whole detail survives fit_detail (audit F74).
                let total = Line::from(spans.clone()).width() + url.chars().count();
                if total <= usize::from(status.width.saturating_sub(2)) {
                    link = Some((Rect::new(x, status.y, w, 1), url.clone()));
                }
                spans.push(Span::styled(
                    url,
                    s.info().add_modifier(ratatui::style::Modifier::UNDERLINED),
                ));
            }
            Line::from(spans)
        })
        .unwrap_or_default();
    status_line(app, ListId::Clusters, status, buf, detail);
    // Only when the status line shows the detail, not the filter prompt.
    let filtering = app
        .list_ref(ListId::Clusters)
        .is_some_and(|l| l.editing || !l.filter.is_empty());
    if let (Some(link), false) = (link, filtering) {
        app.links.push(link);
    }
}
