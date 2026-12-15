//! Modal overlays: mutation forms, the offset reset preview and the
//! partition picker.

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Clear, Widget};
use unicode_width::UnicodeWidthStr;

use super::{popup, spinner};
use crate::app::{App, Overlay, Picker, PlanState};
use crate::fmt;
use crate::form::{Editor, Field, FieldKind, Form};
use crate::theme::Styles;

fn frame(
    buf: &mut Buffer,
    r: Rect,
    s: &Styles,
    title: Line<'static>,
    bottom: Line<'static>,
    border: ratatui::style::Style,
) {
    Clear.render(r, buf);
    Block::bordered()
        .border_type(BorderType::Rounded)
        .border_style(border)
        .style(s.raised())
        .title(title)
        .title_bottom(bottom)
        .render(r, buf);
}

fn hint_line(app: &App) -> Line<'static> {
    let s = &app.styles;
    let mut spans = vec![Span::raw(" ")];
    for (i, (k, l)) in app.hints().iter().enumerate() {
        if i > 0 {
            spans.push(Span::styled(" · ", s.subtle()));
        }
        spans.push(Span::styled(*k, s.accent()));
        spans.push(Span::styled(format!(" {l}"), s.muted()));
    }
    spans.push(Span::raw(" "));
    Line::from(spans)
}

/// Wraps text to `width` cells on word boundaries.
fn wrap(text: &str, width: usize) -> Vec<String> {
    let mut lines = Vec::new();
    let mut cur = String::new();
    for word in text.split_whitespace() {
        if !cur.is_empty() && cur.width() + 1 + word.width() > width {
            lines.push(std::mem::take(&mut cur));
        }
        if !cur.is_empty() {
            cur.push(' ');
        }
        cur.push_str(word);
    }
    if !cur.is_empty() {
        lines.push(cur);
    }
    lines
}

/// Draws one editor line into `area` (one row) with a reversed-video cursor
/// on the focused field.
fn draw_edit_line(
    buf: &mut Buffer,
    area: Rect,
    text: &str,
    cursor: Option<usize>,
    hint: Option<&str>,
    s: &Styles,
) {
    let (x, y, w) = (area.x, area.y, area.width);
    let chars: Vec<char> = text.chars().collect();
    // Keep the cursor in view on long lines.
    let start = cursor.map_or(0, |c| (c + 1).saturating_sub(usize::from(w)));
    let shown: String = chars.iter().skip(start).take(usize::from(w)).collect();
    if shown.is_empty() {
        if let Some(h) = hint.filter(|_| cursor.is_some() || chars.is_empty()) {
            buf.set_stringn(x, y, h, usize::from(w), s.subtle());
        }
    } else {
        buf.set_stringn(x, y, &shown, usize::from(w), s.text());
    }
    if let Some(c) = cursor {
        let cx = x + (c - start).min(usize::from(w).saturating_sub(1)) as u16;
        buf[(cx, y)].set_style(
            ratatui::style::Style::new().add_modifier(ratatui::style::Modifier::REVERSED),
        );
    }
}

pub fn form(app: &App, f: &Form, area: Rect, buf: &mut Buffer) {
    let s = &app.styles;
    let width = 80.min(area.width.saturating_sub(4));
    let inner_w = width.saturating_sub(4);

    // Lay the content out first to size the popup.
    let range = f.visible_fields();
    let fields = &f.fields[range.clone()];
    let label = if f.schema_panel() { 16 } else { 13 };
    let note: Vec<String> = f
        .produce_note()
        .or_else(|| f.note.clone())
        .as_deref()
        .map(|n| wrap(n, usize::from(inner_w)))
        .unwrap_or_default();
    let mut heights: Vec<u16> = fields.iter().map(|fl| fl.height).collect();
    let mut h: u16 = 2 + note.len() as u16 + u16::from(!note.is_empty());
    for fl in fields {
        h += match fl.kind {
            FieldKind::Text(ref e) if e.multiline => 1 + fl.height,
            _ => 1,
        };
    }
    if f.json_status().is_some() {
        h += 1;
    }
    let mut err_lines: Vec<String> = f
        .error
        .as_ref()
        .map(|(m, hints)| {
            let mut v = wrap(m, usize::from(inner_w).saturating_sub(2));
            v.extend(
                hints
                    .iter()
                    .flat_map(|h| wrap(h, usize::from(inner_w).saturating_sub(4))),
            );
            v
        })
        .unwrap_or_default();
    // Leave room for the error itself on an 80x24 terminal.
    err_lines.truncate(4);
    if !err_lines.is_empty() {
        h += err_lines.len() as u16 + 1;
    }
    if f.busy {
        h += 2;
    }
    // Short terminal: shrink the editors (the value last) to fit.
    let mut over = (h + 1).saturating_sub(area.height.saturating_sub(2));
    for (fl, eh) in fields.iter().zip(heights.iter_mut()).rev() {
        if over == 0 {
            break;
        }
        if matches!(&fl.kind, FieldKind::Text(e) if e.multiline) {
            let cut = over.min(eh.saturating_sub(2));
            *eh -= cut;
            over -= cut;
        }
    }
    let h = h + heights.iter().sum::<u16>() - fields.iter().map(|fl| fl.height).sum::<u16>();
    let r = popup(area, width, h + 1, true);
    let border = if f.danger {
        s.danger()
    } else {
        s.border_focus()
    };
    frame(
        buf,
        r,
        s,
        Line::from(vec![
            Span::raw(" "),
            Span::styled(
                if f.schema_panel() {
                    "Produce message · Schemas".into()
                } else {
                    f.title.clone()
                },
                if f.danger { s.danger() } else { s.strong() },
            ),
            Span::raw(" "),
        ]),
        hint_line(app),
        border,
    );
    let x = r.x + 2;
    let mut y = r.y + 1;
    let bottom = r.bottom().saturating_sub(1);
    for l in &note {
        if y >= bottom {
            return;
        }
        buf.set_stringn(
            x,
            y,
            l,
            usize::from(inner_w),
            if f.danger { s.warning() } else { s.muted() },
        );
        y += 1;
    }
    if !note.is_empty() {
        y += 1;
    }
    for (i, fl) in fields.iter().enumerate() {
        if y >= bottom {
            return;
        }
        let focused = range.start + i == f.focus && !f.busy;
        let label_style = if focused { s.accent() } else { s.muted() };
        match &fl.kind {
            FieldKind::Check(on) => {
                let box_ = if *on { "[x]" } else { "[ ]" };
                buf.set_string(
                    x,
                    y,
                    format!("{:<w$}", fl.label, w = usize::from(label)),
                    label_style,
                );
                buf.set_string(
                    x + label,
                    y,
                    box_,
                    if focused { s.accent() } else { s.text() },
                );
                if focused {
                    buf.set_string(x + label + 4, y, "space to toggle", s.subtle());
                }
                y += 1;
            }
            FieldKind::Text(e) if !e.multiline => {
                buf.set_string(
                    x,
                    y,
                    format!("{:<w$}", fl.label, w = usize::from(label)),
                    label_style,
                );
                let w = inner_w.saturating_sub(label);
                if focused {
                    buf.set_style(Rect::new(x + label, y, w, 1), s.selected());
                }
                let shown = if fl.secret && !kaf_core::secret::is_reference(&e.lines[0]) {
                    "•".repeat(e.lines[0].chars().count())
                } else {
                    e.lines[0].clone()
                };
                draw_edit_line(
                    buf,
                    Rect::new(x + label, y, w, 1),
                    &shown,
                    focused.then_some(e.col),
                    Some(fl.hint),
                    s,
                );
                y += 1;
            }
            FieldKind::Text(e) => {
                buf.set_string(x, y, fl.label, label_style);
                y += 1;
                let rows = heights[i].min(bottom.saturating_sub(y));
                let start = if focused {
                    (e.row + 1).saturating_sub(usize::from(rows))
                } else {
                    0
                };
                for k in 0..rows {
                    let line_idx = start + usize::from(k);
                    let gutter = if focused { s.accent() } else { s.border() };
                    buf.set_string(x, y + k, "▎", gutter);
                    if let Some(text) = e.lines.get(line_idx) {
                        let cur = (focused && line_idx == e.row).then_some(e.col);
                        draw_edit_line(
                            buf,
                            Rect::new(x + 2, y + k, inner_w.saturating_sub(2), 1),
                            text,
                            cur,
                            None,
                            s,
                        );
                    }
                    if e.is_empty() && k == 0 {
                        draw_edit_line(
                            buf,
                            Rect::new(x + 2, y, inner_w.saturating_sub(2), 1),
                            "",
                            focused.then_some(0),
                            Some(fl.hint),
                            s,
                        );
                    }
                }
                y += rows;
                if i == 4 && f.kind == crate::form::FormKind::Produce {
                    // Live JSON feedback right under the value editor.
                    if let Some(st) = f.json_status() {
                        let (icon, text, style) = match st {
                            Ok(t) => ("✓", t, s.success()),
                            Err(t) => ("✗", t, s.danger()),
                        };
                        buf.set_stringn(
                            x + 2,
                            y,
                            format!("{icon} {text}"),
                            usize::from(inner_w).saturating_sub(2),
                            style,
                        );
                        y += 1;
                    }
                }
            }
        }
    }
    if f.busy {
        y += 1;
        let line = Line::from(vec![
            Span::styled(spinner(app), s.accent()),
            Span::styled(" Working…", s.muted()),
        ]);
        buf.set_line(x, y.min(bottom.saturating_sub(1)), &line, inner_w);
    }
    if !err_lines.is_empty() {
        y += 1;
        let msg_lines = f.error.as_ref().map_or(0, |(m, _)| {
            wrap(m, usize::from(inner_w).saturating_sub(2)).len()
        });
        for (i, l) in err_lines.iter().enumerate() {
            if y >= bottom {
                break;
            }
            if i < msg_lines {
                let icon = if i == 0 { "✗ " } else { "  " };
                buf.set_stringn(x, y, format!("{icon}{l}"), usize::from(inner_w), s.danger());
            } else {
                buf.set_stringn(x, y, format!("  → {l}"), usize::from(inner_w), s.text());
            }
            y += 1;
        }
    }
}

pub fn schema_result(
    app: &mut App,
    title: &str,
    text: &str,
    scroll: usize,
    area: Rect,
    buf: &mut Buffer,
) {
    let s = &app.styles;
    let width = 100.min(area.width.saturating_sub(4));
    let inner = width.saturating_sub(4);
    // Keep wrapping bounded even for very large schemas. Copy uses the full result.
    let end = text.floor_char_boundary(64 * 1024);
    let mut lines: Vec<_> = text[..end]
        .lines()
        .flat_map(|line| {
            super::messages::wrap_line(
                &Line::styled(line.to_string(), s.text()),
                usize::from(inner),
            )
        })
        .collect();
    if end < text.len() {
        lines.push(Line::styled(
            "Preview truncated. Press y to copy the full result.",
            s.muted(),
        ));
    }
    let h = (lines.len().min(36) as u16 + 2).max(4);
    let r = popup(area, width, h, false);
    let rows = usize::from(r.height.saturating_sub(2));
    let start = scroll.min(lines.len().saturating_sub(rows));
    let label = if lines.len() > rows {
        format!(
            " {title} · {}–{} of {} ",
            start + 1,
            start + rows,
            lines.len()
        )
    } else {
        format!(" {title} ")
    };
    frame(
        buf,
        r,
        s,
        Line::styled(label, s.strong()),
        hint_line(app),
        s.border_focus(),
    );
    for (i, line) in lines.iter().skip(start).take(rows).enumerate() {
        buf.set_line(r.x + 2, r.y + 1 + i as u16, line, inner);
    }
    if let Some(Overlay::SchemaResult { scroll, .. }) = &mut app.overlay {
        *scroll = start;
    }
}

/// The offset reset preview: what changes, partition by partition.
pub fn plan(app: &App, p: &PlanState, area: Rect, buf: &mut Buffer) {
    let s = &app.styles;
    let width = 84.min(area.width.saturating_sub(4));
    let rows_max = area.height.saturating_sub(12).max(3);
    let rows = (p.plan.rows.len() as u16).min(rows_max);
    let extra = if p.error.is_some() { 3 } else { 0 };
    let r = popup(area, width, rows + 8 + extra, true);
    frame(
        buf,
        r,
        s,
        Line::from(vec![
            Span::raw(" "),
            Span::styled(format!("Reset offsets of {}", p.plan.group), s.strong()),
            Span::styled(format!(" to {}", p.plan.to), s.accent()),
            Span::raw(" "),
        ]),
        hint_line(app),
        s.border_focus(),
    );
    let x = r.x + 2;
    let w = r.width.saturating_sub(4);
    let mut y = r.y + 1;
    // The popup height is clamped on short terminals: never write past it.
    let bottom = r.bottom().saturating_sub(1);
    let changes = p.plan.changes();
    let mut summary = vec![
        Span::styled(
            fmt::plural(p.plan.rows.len(), "partition", "partitions"),
            s.text(),
        ),
        Span::styled(" · ", s.subtle()),
        Span::styled(
            format!("{changes} change"),
            if changes > 0 { s.warning() } else { s.muted() },
        ),
        Span::styled(" · ", s.subtle()),
        Span::styled(
            format!("{} unchanged", p.plan.rows.len() - changes),
            s.muted(),
        ),
    ];
    if let Some(st) = &p.plan.state {
        summary.push(Span::styled(format!(" · group {st}"), s.muted()));
    }
    if y < bottom {
        buf.set_line(x, y, &Line::from(summary), w);
    }
    y += 2;
    let cols: [(&str, u16); 5] = [
        ("TOPIC", w.saturating_sub(46)),
        ("P", 4),
        ("CURRENT", 13),
        ("NEW", 13),
        ("CHANGE", 14),
    ];
    let mut cx = x;
    for (i, (title, cw)) in cols.iter().enumerate() {
        let text = if i == 0 {
            format!("{title:<w$}", w = usize::from(*cw))
        } else {
            format!("{title:>w$}", w = usize::from(*cw))
        };
        if y < bottom {
            buf.set_string(cx, y, text, s.header());
        }
        cx += cw;
    }
    y += 1;
    let start = p
        .scroll
        .min(p.plan.rows.len().saturating_sub(usize::from(rows)));
    for row in p.plan.rows.iter().skip(start).take(usize::from(rows)) {
        if y >= bottom {
            break;
        }
        let mut cx = x;
        let delta = match row.delta {
            Some(d) if d > 0 => (format!("+{}", fmt::grouped(d)), s.success()),
            Some(d) if d < 0 => (format!("−{}", fmt::grouped(-d)), s.warning()),
            Some(_) => ("unchanged".to_string(), s.subtle()),
            None => ("new commit".to_string(), s.info()),
        };
        let cells: [(String, ratatui::style::Style, bool); 5] = [
            (
                fmt::truncate(&row.topic, usize::from(cols[0].1).saturating_sub(1)),
                s.text(),
                false,
            ),
            (row.partition.to_string(), s.strong(), true),
            (
                row.current.map_or("none".into(), fmt::grouped),
                s.muted(),
                true,
            ),
            (
                format!(
                    "{}{}",
                    fmt::grouped(row.new),
                    if row.clamped { "*" } else { "" }
                ),
                if row.current == Some(row.new) {
                    s.muted()
                } else {
                    s.text()
                },
                true,
            ),
            (delta.0, delta.1, true),
        ];
        for ((text, st, right), (_, cw)) in cells.into_iter().zip(cols.iter()) {
            let t = if right {
                format!("{text:>w$}", w = usize::from(*cw))
            } else {
                format!("{text:<w$}", w = usize::from(*cw))
            };
            buf.set_string(cx, y, t, st);
            cx += cw;
        }
        y += 1;
    }
    if p.plan.rows.len() > usize::from(rows) && y < bottom {
        buf.set_string(
            x,
            y,
            format!(
                "… {} more · ↑↓ scroll",
                p.plan.rows.len() - usize::from(rows)
            ),
            s.subtle(),
        );
    }
    y += 1;
    if y < bottom && p.plan.rows.iter().any(|r| r.clamped) {
        buf.set_string(
            x,
            y,
            "* outside the log: moved to the nearest bound",
            s.subtle(),
        );
    }
    y += 1;
    if y >= bottom {
        return;
    }
    if p.busy {
        let line = Line::from(vec![
            Span::styled(spinner(app), s.accent()),
            Span::styled(" Applying…", s.muted()),
        ]);
        buf.set_line(x, y, &line, w);
    } else if let Some((m, hints)) = &p.error {
        buf.set_stringn(x, y, format!("✗ {m}"), usize::from(w), s.danger());
        for (i, h) in hints.iter().take(2).enumerate() {
            let hy = y + 1 + i as u16;
            if hy >= bottom {
                break;
            }
            buf.set_stringn(x, hy, format!("  → {h}"), usize::from(w), s.text());
        }
    }
}

pub fn partitions(app: &App, p: &Picker, area: Rect, buf: &mut Buffer) {
    let s = &app.styles;
    let n = p.picks.len();
    let rows = (n as u16).min(area.height.saturating_sub(8).max(3));
    let r = popup(area, 38.min(area.width.saturating_sub(4)), rows + 4, false);
    let chosen = p.picks.iter().filter(|b| **b).count();
    frame(
        buf,
        r,
        s,
        Line::from(vec![
            Span::raw(" "),
            Span::styled("Partitions", s.strong()),
            Span::styled(format!("  {chosen} of {n}"), s.muted()),
            Span::raw(" "),
        ]),
        hint_line(app),
        s.border_focus(),
    );
    let start = (p.cursor + 1).saturating_sub(usize::from(rows));
    for (k, i) in (start..n).take(usize::from(rows)).enumerate() {
        let y = r.y + 1 + k as u16;
        let row = Rect::new(r.x + 1, y, r.width.saturating_sub(2), 1);
        if i == p.cursor {
            buf.set_style(row, s.selected());
            buf.set_string(r.x + 1, y, "▌", s.accent());
        }
        let on = p.picks[i];
        buf.set_string(
            r.x + 3,
            y,
            if on { "[x]" } else { "[ ]" },
            if on { s.accent() } else { s.muted() },
        );
        buf.set_string(r.x + 7, y, format!("partition {i}"), s.data(i));
    }
}

/// Used by tests to size popups the same way.
pub fn _editor_probe(_: &Editor, _: &Field) {}
