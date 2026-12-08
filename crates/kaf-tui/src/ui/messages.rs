//! Message browser: live table of records plus a detail pane with headers
//! and highlighted, pretty JSON (RFC 0003 "Messages" and "Record").

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Paragraph, Widget, Wrap};

use super::json;
use super::lists::draw_table;
use super::table::{Column, Row, cell};
use super::{empty_state, failure_state, spinner, status_line};
use crate::app::{App, Hit, Item, ListId};
use crate::fmt;
use crate::model::RecordRow;
use crate::theme::Styles;

pub fn render(app: &mut App, topic: &str, area: Rect, buf: &mut Buffer) {
    let s = app.styles;
    let Some((follow, detail, split, received, error, empty)) = app.messages.as_ref().map(|m| {
        (
            m.follow,
            m.detail,
            m.split,
            m.received,
            m.error.clone(),
            m.records.is_empty(),
        )
    }) else {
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
    let right = if follow {
        Line::from(vec![
            Span::styled("● ", s.success()),
            Span::styled("live", s.success()),
            Span::styled(
                format!(" · {} received", fmt::grouped(received as i64)),
                s.muted(),
            ),
        ])
    } else {
        Line::from(vec![
            Span::styled("❚❚ ", s.warning()),
            Span::styled("paused", s.warning()),
            Span::styled(
                format!(" · {} received", fmt::grouped(received as i64)),
                s.muted(),
            ),
        ])
    };
    let rw = right.width() as u16;
    if left.width() as u16 + rw + 4 <= area.width {
        buf.set_line(area.right() - rw, area.y, &right, rw);
    }

    let body = Rect {
        y: area.y + 2,
        height: area.height.saturating_sub(2),
        ..area
    };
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
    let records: Vec<RecordRow> = {
        let m = app.messages.as_ref();
        items
            .iter()
            .filter_map(|Item { index, .. }| m.and_then(|m| m.records.get(*index)).cloned())
            .collect()
    };
    if records.is_empty() {
        empty_state(
            buf,
            table_area,
            &s,
            Span::styled("∅", s.muted()),
            "No records match the filter",
            vec![super::key_line(&[("esc", "clear the filter")], &s)],
        );
    } else {
        let columns = vec![
            Column::left("TIME (UTC)"),
            Column::right("P"),
            Column::right("OFFSET").priority(2),
            Column::left("KEY").priority(1),
            Column::left("VALUE").flex(10),
        ];
        let rows: Vec<Row> = records
            .iter()
            .map(|r| {
                Row::new(vec![
                    cell(fmt::utc(r.timestamp_ms)[11..].to_string(), s.muted()),
                    cell(r.partition.to_string(), s.data(r.partition as usize)),
                    cell(fmt::grouped(r.offset), s.muted()),
                    r.key.as_deref().map_or_else(
                        || cell("∅", s.subtle()),
                        |k| cell(fmt::truncate(k, 24), s.text()),
                    ),
                    preview(r.value.as_deref(), &s),
                ])
            })
            .collect();
        draw_table(app, ListId::Records, &columns, &rows, table_area, buf);
    }
    status_line(app, ListId::Records, status, buf, Line::raw(""));

    if let Some(pane) = pane {
        let selected = app
            .selected(ListId::Records)
            .and_then(|i| app.messages.as_ref()?.records.get(i).cloned());
        record_pane(&s, selected.as_ref(), pane, buf);
    }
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

fn record_pane(s: &Styles, r: Option<&RecordRow>, area: Rect, buf: &mut Buffer) {
    let block = Block::bordered()
        .border_type(BorderType::Rounded)
        .border_style(s.border())
        .title(Line::from(vec![
            Span::raw(" "),
            Span::styled("Record", s.strong()),
            Span::raw(" "),
        ]));
    let inner = block.inner(area);
    block.render(area, buf);
    let Some(r) = r else { return };
    let kv = |k: &str, v: Span<'static>| {
        Line::from(vec![Span::styled(format!("{k:<10}"), s.muted()), v])
    };
    let mut lines = vec![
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
                |k| Span::styled(k, s.text()),
            ),
        ),
    ];
    if !r.headers.is_empty() {
        lines.push(Line::raw(""));
        lines.push(Line::styled("Headers", s.header()));
        for (k, v) in &r.headers {
            lines.push(Line::from(vec![
                Span::styled(format!("{k}: "), s.muted()),
                v.clone().map_or_else(
                    || Span::styled("∅ null", s.json_null()),
                    |v| Span::styled(v, s.text()),
                ),
            ]));
        }
    }
    lines.push(Line::raw(""));
    lines.push(Line::styled("Value", s.header()));
    match r.value.as_deref() {
        None => lines.push(Line::from(vec![
            Span::styled("∅ null", s.json_null()),
            Span::styled(" (tombstone)", s.subtle()),
        ])),
        Some(v) => match json::pretty(v, s) {
            Some(l) => lines.extend(l),
            None => lines.push(Line::styled(v.to_string(), s.text())),
        },
    }
    Paragraph::new(lines).wrap(Wrap { trim: false }).render(
        Rect {
            x: inner.x + 1,
            width: inner.width.saturating_sub(2),
            ..inner
        },
        buf,
    );
}
