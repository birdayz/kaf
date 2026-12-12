//! Message browser: live table of records plus a detail pane with headers,
//! schema chip and foldable, highlighted JSON (RFC 0003 "Messages", "Record").

use kaf_core::browse::RecordOrder;
use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::Modifier;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Widget};
use unicode_width::UnicodeWidthChar;

use super::json;
use super::lists::draw_table_window;
use super::table::{Column, Row, cell, scroll_offset};
use super::{empty_state, failure_state, spinner, status_line};
use crate::app::{App, Hit, ListId};
use crate::fmt;
use crate::model::RecordRow;
use crate::records;
use crate::theme::Styles;

pub fn render(app: &mut App, topic: &str, area: Rect, buf: &mut Buffer) {
    let s = app.styles;
    let Some((
        follow,
        detail,
        split,
        received,
        error,
        empty,
        from,
        partitions,
        order,
        find,
        finding,
        pane_focus,
        window,
    )) = app.messages.as_ref().map(|m| {
        (
            m.follow,
            m.detail,
            m.split,
            m.records.received(),
            m.error.clone(),
            m.records.is_empty(),
            m.from.clone(),
            m.partitions.clone(),
            m.records.order(),
            m.find.clone(),
            m.finding,
            m.pane_focus,
            m.window.clone(),
        )
    })
    else {
        return;
    };

    // Breadcrumb.
    let left = Line::from(vec![
        Span::styled("Topics", s.muted()),
        Span::styled(" › ", s.subtle()),
        Span::styled(topic.to_string(), s.muted()),
        Span::styled(" › ", s.subtle()),
        Span::styled("Messages", s.strong()),
    ]);
    buf.set_line(area.x, area.y, &left, area.width);
    app.hits.push((Rect::new(area.x, area.y, 6, 1), Hit::Back));
    // The status on the right degrades with the width: everything, then
    // without the origin and partitions, then just live/paused.
    let mut parts: Vec<String> = vec![match &window {
        Some(w) => format!("{} records", fmt::grouped(w.total)),
        None => format!("{} received", fmt::grouped(received as i64)),
    }];
    if window.is_none() {
        parts.push(format!("from {from}"));
    }
    if let Some(p) = &partitions {
        parts.push(format!(
            "partitions {}",
            p.iter().map(i32::to_string).collect::<Vec<_>>().join(",")
        ));
    }
    if order == RecordOrder::Timestamp {
        parts.push("by time".into());
    }
    let (dot, word, word_style) = if follow {
        ("● ", "live", s.success())
    } else {
        ("❚❚ ", "paused", s.warning())
    };
    let right = (0..=parts.len())
        .rev()
        .map(|n| {
            let mut spans = vec![
                Span::styled(dot, word_style),
                Span::styled(word, word_style),
            ];
            if n > 0 {
                spans.push(Span::styled(
                    format!(" · {}", parts[..n].join(" · ")),
                    s.muted(),
                ));
            }
            Line::from(spans)
        })
        .find(|l| left.width() + l.width() + 4 <= usize::from(area.width))
        .unwrap_or_default();
    let rw = right.width() as u16;
    if rw > 0 {
        buf.set_line(area.right() - rw, area.y, &right, rw);
    }

    let body = Rect {
        y: area.y + 2,
        height: area.height.saturating_sub(2),
        ..area
    };
    if let Some(input) = app.messages.as_ref().and_then(|m| m.seek.clone()) {
        let line = Line::from(vec![
            Span::styled("seek ", s.accent()),
            Span::styled(input, s.text()),
            Span::styled("▏", s.accent()),
            Span::styled(
                "  oldest · newest · 1234 · -15m · 2026-12-08T09:00:00Z",
                s.subtle(),
            ),
        ]);
        buf.set_line(area.x, area.y + 1, &line, area.width);
    }
    if let Some(f) = error {
        failure_state(
            buf,
            body,
            &s,
            "Couldn't read messages",
            &f,
            &[("r", "retry"), ("esc", "back")],
        );
        return;
    }
    if empty {
        let line = Line::from(vec![
            Span::styled(spinner(app), s.accent()),
            Span::styled(" Waiting for records…", s.muted()),
        ]);
        empty_state(
            buf,
            body,
            &s,
            Span::styled("◌", s.info()),
            "No records yet",
            vec![line],
        );
        return;
    }

    let wide = body.width >= 110;
    let (list_area, pane) = if !detail {
        (body, None)
    } else if wide {
        let pw = body.width * split / 100;
        let list = Rect {
            width: body.width - pw - 1,
            ..body
        };
        let pane = Rect {
            x: list.right() + 1,
            width: pw,
            ..body
        };
        app.hits.push((
            Rect {
                x: list.right(),
                width: 1,
                ..body
            },
            Hit::Splitter,
        ));
        (list, Some(pane))
    } else {
        let ph = (body.height * split / 100)
            .max(6)
            .min(body.height.saturating_sub(6));
        let list = Rect {
            height: body.height - ph,
            ..body
        };
        (
            list,
            Some(Rect {
                y: list.bottom(),
                height: ph,
                ..body
            }),
        )
    };

    let table_area = Rect {
        height: list_area.height.saturating_sub(2),
        ..list_area
    };
    let status = Rect {
        y: list_area.bottom().saturating_sub(1),
        height: 1,
        ..list_area
    };
    let items = app.items(ListId::Records);
    let hits = app.find_matches();
    if items.is_empty() {
        empty_state(
            buf,
            table_area,
            &s,
            Span::styled("∅", s.muted()),
            "No records match the filter",
            vec![super::key_line(&[("esc", "clear the filter")], &s)],
        );
    } else {
        // Only the visible rows are built: the buffer holds up to 100k.
        let height = usize::from(table_area.height.saturating_sub(1));
        let (sel, off) = app
            .list_ref(ListId::Records)
            .map_or((0, 0), |l| (l.table.selected, l.table.offset));
        let first = scroll_offset(sel, off, items.len(), height);
        let end = (first + height).min(items.len());
        let finding_active = find.as_deref().is_some_and(|f| !f.is_empty());
        let mut columns = Vec::new();
        if finding_active {
            columns.push(Column::left(" "));
        }
        columns.extend([
            Column::left("TIME (UTC)"),
            Column::right("P"),
            Column::right("OFFSET").priority(2),
            Column::left("KEY").priority(1),
            Column::left("SCHEMA").priority(3),
            Column::left("VALUE").preview(10),
        ]);
        let rows: Vec<Row> = (first..end)
            .filter_map(|pos| {
                let d = app.messages.as_ref()?.records.get(items[pos].index)?;
                let r = records::row(d);
                let mut cells = Vec::new();
                if finding_active {
                    cells.push(if hits.binary_search(&pos).is_ok() {
                        cell("•", s.accent())
                    } else {
                        cell(" ", s.text())
                    });
                }
                cells.extend([
                    cell(fmt::utc(r.timestamp_ms)[11..].to_string(), s.muted()),
                    cell(r.partition.to_string(), s.data(r.partition as usize)),
                    cell(fmt::grouped(r.offset), s.muted()),
                    r.key.as_deref().map_or_else(
                        || cell("∅", s.subtle()),
                        |k| cell(fmt::truncate(&k.replace('\n', " "), 24), s.text()),
                    ),
                    r.value_schema.as_ref().map_or_else(
                        || {
                            r.key_schema.as_ref().map_or_else(
                                || cell("", s.subtle()),
                                |c| cell(format!("key {}", c.short()), s.info()),
                            )
                        },
                        |c| cell(c.short(), s.info()),
                    ),
                    preview(r.value.as_deref(), &s),
                ]);
                Some(Row::new(cells))
            })
            .collect();
        draw_table_window(
            app,
            ListId::Records,
            &columns,
            &rows,
            Some((first, items.len())),
            table_area,
            buf,
        );
        if let Some(w) = &window {
            let offset = app.list_ref(ListId::Records).map_or(0, |l| l.table.offset);
            draw_topic_scrollbar(app, w, offset, height, table_area, buf);
        }
    }
    // Find status, or the filter line.
    if let Some((done, total, matches)) = window.as_ref().and_then(|w| w.searching) {
        let pct = if total > 0 { done * 100 / total } else { 0 };
        let line = Line::from(vec![
            Span::styled(spinner(app), s.accent()),
            Span::styled(" searching the whole topic ", s.text()),
            Span::styled(
                format!(
                    "{pct}% · {} of {} offsets · {matches} found",
                    fmt::grouped(done),
                    fmt::grouped(total)
                ),
                s.muted(),
            ),
            Span::styled("  esc cancels", s.subtle()),
        ]);
        buf.set_line(status.x, status.y, &line, status.width);
    } else if find.is_some() {
        let cur = app
            .list_ref(ListId::Records)
            .map_or(0, |l| l.table.selected);
        let n = hits.len();
        let idx = hits.iter().position(|&h| h == cur);
        let mut spans = vec![
            Span::styled("find ", s.accent()),
            Span::styled(find.clone().unwrap_or_default(), s.text()),
        ];
        if finding {
            spans.push(Span::styled("▏", s.accent()));
        }
        buf.set_line(status.x, status.y, &Line::from(spans), status.width);
        let count = match (n, idx) {
            (0, _) => "no matches".to_string(),
            (n, Some(i)) => format!("{} of {n} · n next · N previous", i + 1),
            (n, None) => format!("{n} matches · n next · N previous"),
        };
        let w = count.chars().count() as u16;
        if w + 12 < status.width {
            buf.set_string(status.right() - w, status.y, count, s.muted());
        }
    } else {
        status_line(app, ListId::Records, status, buf, Line::raw(""));
    }

    if let Some(pane) = pane {
        let row = app.selected_row();
        record_pane(app, row.as_ref(), pane_focus, pane, buf);
    }
}

/// The scrollbar of the virtual window: the thumb is the viewport's place in
/// the whole topic (records before it / records in the topic), drawn over the
/// table's own (buffer-sized) scrollbar and draggable.
fn draw_topic_scrollbar(
    app: &mut App,
    w: &crate::app::WindowState,
    offset: usize,
    visible: usize,
    table_area: Rect,
    buf: &mut Buffer,
) {
    if (w.at_start && w.at_end) || w.total <= 0 || table_area.height < 3 {
        return;
    }
    let s = app.styles;
    let track = usize::from(table_area.height - 1);
    let total = w.total.max(1) as usize;
    let first = (w.rank_top.max(0) as usize + offset).min(total.saturating_sub(1));
    let thumb = (track * visible / total).clamp(1, track);
    let pos = (first * (track - thumb))
        .checked_div(total.saturating_sub(visible).max(1))
        .unwrap_or(0)
        .min(track - thumb);
    let x = table_area.right() - 1;
    let y0 = table_area.y + 1;
    for i in 0..track {
        let (sym, st) = if i >= pos && i < pos + thumb {
            ("┃", s.accent())
        } else {
            ("│", s.border())
        };
        buf.set_string(x, y0 + i as u16, sym, st);
    }
    app.hits
        .push((Rect::new(x, y0, 1, track as u16), Hit::Scrollbar));
}

fn preview(value: Option<&str>, s: &Styles) -> Line<'static> {
    match value {
        None => Line::from(vec![
            Span::styled("∅ null", s.json_null()),
            Span::styled(" (tombstone)", s.subtle()),
        ]),
        Some("") => cell("(empty)", s.subtle()),
        Some(v) => json::compact(v, s)
            .unwrap_or_else(|| cell(v.replace(['\n', '\r', '\t'], " "), s.text())),
    }
}

/// Splits a styled line into chunks of at most `width` cells.
pub(super) fn wrap_line(line: &Line<'static>, width: usize) -> Vec<Line<'static>> {
    if width == 0 || line.width() <= width {
        return vec![line.clone()];
    }
    let mut out: Vec<Line<'static>> = Vec::new();
    let mut cur: Vec<Span<'static>> = Vec::new();
    let mut used = 0;
    for span in &line.spans {
        let mut chunk = String::new();
        for c in span.content.chars() {
            let w = c.width().unwrap_or(0);
            if used + w > width {
                if !chunk.is_empty() {
                    cur.push(Span::styled(std::mem::take(&mut chunk), span.style));
                }
                out.push(Line::from(std::mem::take(&mut cur)));
                used = 0;
            }
            chunk.push(c);
            used += w;
        }
        if !chunk.is_empty() {
            cur.push(Span::styled(chunk, span.style));
        }
    }
    if !cur.is_empty() {
        out.push(Line::from(cur));
    }
    out
}

/// A screen row of the record pane: the line and, for the first row of a
/// value line, its position among visible lines plus foldable and folded.
type PaneRow = (Line<'static>, Option<(usize, bool, bool)>);

fn record_pane(app: &mut App, r: Option<&RecordRow>, focused: bool, area: Rect, buf: &mut Buffer) {
    let s = app.styles;
    let block = Block::bordered()
        .border_type(BorderType::Rounded)
        .border_style(if focused {
            s.border_focus()
        } else {
            s.border()
        })
        .title(Line::from(vec![
            Span::raw(" "),
            Span::styled("Record", s.strong()),
            Span::raw(" "),
        ]));
    let inner = block.inner(area);
    block.render(area, buf);
    let Some(r) = r else { return };
    app.sync_fold();
    let width = usize::from(inner.width.saturating_sub(2));
    let kv = |k: &str, v: Span<'static>| {
        Line::from(vec![Span::styled(format!("{k:<10}"), s.muted()), v])
    };
    let mut head: Vec<Line<'static>> = vec![
        kv(
            "partition",
            Span::styled(r.partition.to_string(), s.data(r.partition as usize)),
        ),
        kv("offset", Span::styled(fmt::grouped(r.offset), s.text())),
        kv(
            "time",
            Span::styled(format!("{} UTC", fmt::utc(r.timestamp_ms)), s.text()),
        ),
        kv(
            "key",
            r.key.clone().map_or_else(
                || Span::styled("∅ null", s.json_null()),
                |k| Span::styled(k.replace('\n', " "), s.text()),
            ),
        ),
    ];
    for (label, chip) in [("schema", &r.value_schema), ("key schema", &r.key_schema)] {
        if let Some(c) = chip {
            let mut spans = vec![Span::styled(c.format.clone(), s.info())];
            if let Some(sv) = c.subject_version() {
                spans.push(Span::styled(format!(" · {sv}"), s.text()));
            }
            if let Some(id) = c.id {
                spans.push(Span::styled(format!(" · id {id}"), s.muted()));
            }
            if c.subject.is_some() || c.guid.is_some() || c.id.is_some() {
                spans.push(Span::styled(
                    if label == "schema" {
                        "  S open"
                    } else {
                        "  K open"
                    },
                    s.subtle(),
                ));
            }
            if let Some(source) = c.source.as_deref().filter(|s| *s != "prefix-v0") {
                spans.push(Span::styled(format!(" · {source}"), s.muted()));
            }
            if let Some(message) = &c.message_type {
                spans.push(Span::styled(format!(" · {message}"), s.info()));
            }
            if let Some(guid) = &c.guid {
                spans.push(Span::styled(format!(" · GUID {guid}"), s.muted()));
            }
            head.push(kv(label, Span::raw("")).patch_style(s.muted()));
            let last = head.len() - 1;
            head[last].spans.truncate(1);
            head[last].spans.extend(spans);
        }
    }
    if !r.headers.is_empty() {
        head.push(Line::raw(""));
        head.push(Line::styled("Headers", s.header()));
        for (k, v) in &r.headers {
            head.push(Line::from(vec![
                Span::styled(format!("{k}: "), s.muted()),
                v.clone().map_or_else(
                    || Span::styled("∅ null", s.json_null()),
                    |v| Span::styled(v, s.text()),
                ),
            ]));
        }
    }
    head.push(Line::raw(""));
    head.push(Line::styled("Value", s.header()));

    // Screen rows: (line, visible-line position if this is the first row of
    // a value line, foldable).
    let mut rows: Vec<PaneRow> = Vec::new();
    for l in head {
        for w in wrap_line(&l, width) {
            rows.push((w, None));
        }
    }
    let (collapsed, cursor) = app
        .messages
        .as_ref()
        .map_or_else(Default::default, |m| (m.collapsed.clone(), m.fold_cursor));
    match r.value.as_deref() {
        None => rows.push((
            Line::from(vec![
                Span::styled("∅ null", s.json_null()),
                Span::styled(" (tombstone)", s.subtle()),
            ]),
            None,
        )),
        Some(v) => match app.fold_model() {
            Some(model) => {
                for (pos, vis) in model
                    .visible(&collapsed, s.subtle())
                    .into_iter()
                    .enumerate()
                {
                    let marker = if vis.folded {
                        "▸ "
                    } else if vis.foldable {
                        "▾ "
                    } else {
                        "  "
                    };
                    let mut first = true;
                    for w in wrap_line(&vis.line, width.saturating_sub(2)) {
                        let gutter = if first { marker } else { "  " };
                        let mut spans = vec![Span::styled(gutter, s.muted())];
                        spans.extend(w.spans);
                        rows.push((
                            Line::from(spans),
                            first.then_some((pos, vis.foldable, vis.folded)),
                        ));
                        first = false;
                    }
                }
            }
            None => {
                for l in v.lines() {
                    for w in wrap_line(&Line::styled(l.to_string(), s.text()), width) {
                        rows.push((w, None));
                    }
                }
            }
        },
    }

    // Scroll so the fold cursor stays visible while the pane has focus.
    let h = usize::from(inner.height);
    let cursor_row = rows
        .iter()
        .position(|(_, v)| v.is_some_and(|(p, _, _)| p == cursor))
        .unwrap_or(0);
    let start = if focused {
        (cursor_row + 1).saturating_sub(h)
    } else {
        0
    };
    for (i, (line, vis)) in rows.iter().enumerate().skip(start).take(h) {
        let y = inner.y + (i - start) as u16;
        let x = inner.x + 1;
        buf.set_line(x, y, line, inner.width.saturating_sub(2));
        if let Some((pos, foldable, _)) = vis {
            if focused && *pos == cursor {
                buf.set_style(Rect::new(inner.x, y, inner.width, 1), s.selected());
            }
            if *foldable {
                app.hits.push((Rect::new(x, y, 2, 1), Hit::Fold(*pos)));
            }
        }
    }
    let _ = Modifier::BOLD;
}
