//! Rendering. Everything here reads [`App`] and draws into a buffer; the
//! only state written back is layout (table scroll positions, mouse targets).

pub mod detail;
pub mod form;
pub mod json;
pub mod lists;
pub mod messages;
pub mod schemas;
pub mod table;

use kaf_design::motion;
use ratatui::buffer::Buffer;
use ratatui::layout::{Alignment, Rect};
use ratatui::style::{Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Block, BorderType, Clear, Paragraph, Widget, Wrap};
use unicode_width::UnicodeWidthStr;

use crate::app::{App, Hit, ListId, Overlay, Page, Tab, ToastKind};
use crate::fmt;
use crate::model::{ConnState, Failure, FailureKind};
use crate::theme::{IconSet, Styles};

pub fn render(app: &mut App, area: Rect, buf: &mut Buffer) {
    app.hits.clear();
    let s = app.styles;
    buf.set_style(area, s.text());
    if area.width < 40 || area.height < 12 {
        too_small(area, buf, &s);
        return;
    }

    Block::bordered()
        .border_type(BorderType::Rounded)
        .border_style(s.border())
        .render(area, buf);
    title_line(app, area, buf);
    footer_line(app, area, buf);

    let inner = Rect::new(area.x + 1, area.y + 1, area.width - 2, area.height - 2);
    tabs_line(app, Rect { height: 1, ..inner }, buf);
    separator(app, area, inner.y + 1, buf);

    let body = Rect::new(inner.x + 1, inner.y + 2, inner.width - 2, inner.height - 2);
    app.body = body;
    let page = app.page().clone();
    let needs_cluster = page.tab() != Tab::Clusters;
    if let (true, ConnState::Failed(f)) = (needs_cluster, &app.conn) {
        let f = f.clone();
        let title = format!("Can't connect to {}", app.cluster);
        failure_state(
            buf,
            body,
            &s,
            &title,
            &f,
            &[("r", "retry"), ("5", "choose another cluster")],
        );
    } else {
        match page {
            Page::Tab(Tab::Topics) => lists::topics(app, body, buf),
            Page::Tab(Tab::Groups) => lists::groups(app, body, buf),
            Page::Tab(Tab::Schemas) => schemas::tab(app, body, buf),
            Page::Tab(Tab::Nodes) => lists::nodes(app, body, buf),
            Page::Tab(Tab::Clusters) => lists::clusters(app, body, buf),
            Page::Topic(name) => detail::topic(app, &name, body, buf),
            Page::Group(name) => detail::group(app, &name, body, buf),
            Page::Messages(name) => messages::render(app, &name, body, buf),
            Page::Subject(name) => schemas::subject(app, &name, body, buf),
            Page::Providers => lists::providers(app, body, buf),
        }
    }

    toasts(app, body, buf);
    match app.overlay.clone() {
        Some(Overlay::Palette(p)) => palette(app, &p, area, buf),
        Some(Overlay::Help) => help(app, area, buf),
        Some(Overlay::SchemaResult {
            title,
            text,
            scroll,
        }) => form::schema_result(app, title, &text, scroll, area, buf),
        Some(Overlay::Form(f)) => form::form(app, &f, area, buf),
        Some(Overlay::Plan(p)) => form::plan(app, &p, area, buf),
        Some(Overlay::Partitions(p)) => form::partitions(app, &p, area, buf),
        None => {}
    }
    if s.icons == IconSet::Ascii {
        ascii_pass(buf);
    }
    if app.links_enabled {
        let links = std::mem::take(&mut app.links);
        crate::links::apply(buf, &links);
    }
    app.links.clear();
}

/// The ASCII equivalent of a drawing character, if it has one.
pub fn ascii_of(sym: &str) -> Option<&'static str> {
    // Braille spinner frames.
    if sym.chars().count() == 1 && ('\u{2800}'..='\u{28ff}').contains(&sym.chars().next()?) {
        return Some("*");
    }
    Some(match sym {
        "─" | "━" => "-",
        "│" | "┃" | "▏" | "▎" | "▍" | "▌" | "▋" | "▊" | "▉" => "|",
        "╭" | "╮" | "╯" | "╰" | "├" | "┤" => "+",
        "●" | "•" => "*",
        "○" | "◌" => "o",
        "✓" => "v",
        "✗" => "x",
        "▸" | "›" | "→" => ">",
        "▾" | "↓" => "v",
        "·" => ".",
        "…" | "≈" => "~",
        "—" => "-",
        "↑" => "^",
        "−" | "–" => "-",
        "⋯" => "~",
        "∅" => "0",
        "▁" => "_",
        "▂" => ".",
        "▃" => "-",
        "▄" | "▅" => "=",
        "▆" => "+",
        "▇" | "█" => "#",
        "❚" => "|",
        _ => return None,
    })
}

/// Replaces box drawing, block and symbol characters by ASCII (`ui.icons:
/// ascii`) after the frame is drawn.
fn ascii_pass(buf: &mut Buffer) {
    let area = buf.area;
    for y in area.top()..area.bottom() {
        for x in area.left()..area.right() {
            let cell = &mut buf[(x, y)];
            if let Some(a) = ascii_of(cell.symbol()) {
                cell.set_symbol(a);
            }
        }
    }
}

fn too_small(area: Rect, buf: &mut Buffer, s: &Styles) {
    let lines = vec![
        Line::styled("Terminal too small", s.strong()),
        Line::styled(
            format!("{}×{} · kaf ui needs 40×12", area.width, area.height),
            s.muted(),
        ),
    ];
    let y = area.y + area.height.saturating_sub(2) / 2;
    Paragraph::new(lines).alignment(Alignment::Center).render(
        Rect {
            y,
            height: 2.min(area.height),
            ..area
        },
        buf,
    );
}

pub fn spinner(app: &App) -> &'static str {
    let ms = app.now.duration_since(app.started).as_millis() as u64;
    motion::SPINNER[(ms / motion::SPINNER_FRAME_MS) as usize % motion::SPINNER.len()]
}

/// Segments of a border line, dropped by priority (highest first) to fit.
struct Seg {
    spans: Vec<Span<'static>>,
    priority: u8,
}

fn fit_segments(mut segs: Vec<Seg>, width: usize) -> Vec<Span<'static>> {
    let w = |segs: &[Seg]| -> usize {
        segs.iter()
            .flat_map(|s| &s.spans)
            .map(|s| s.content.width())
            .sum()
    };
    while w(&segs) > width {
        let Some(pos) = segs
            .iter()
            .enumerate()
            .filter(|(_, s)| s.priority > 0)
            .max_by_key(|(i, s)| (s.priority, *i))
            .map(|(i, _)| i)
        else {
            break;
        };
        segs.remove(pos);
    }
    segs.into_iter().flat_map(|s| s.spans).collect()
}

fn border_line(
    buf: &mut Buffer,
    area: Rect,
    y: u16,
    left: Vec<Span<'static>>,
    right: Vec<Span<'static>>,
    s: &Styles,
) {
    let x0 = area.x + 1;
    let max = area.width.saturating_sub(2);
    let lw = Line::from(left.clone()).width() as u16;
    let rw = Line::from(right.clone()).width() as u16;
    buf.set_line(x0, y, &Line::from(left), max);
    if lw + rw < max {
        buf.set_line(area.right() - 1 - rw, y, &Line::from(right), rw);
    }
    let _ = s;
}

fn title_line(app: &mut App, area: Rect, buf: &mut Buffer) {
    let s = &app.styles.clone();
    let sep = || Span::styled(" ─ ", s.border());
    let row = app.cluster_row().cloned();
    let row = row.as_ref();
    let cluster_style = row
        .and_then(|r| r.color.as_deref())
        .and_then(|c| s.tokens().named(c))
        .map(|t| s.token(t))
        .or_else(|| looks_like_prod(&app.cluster).then(|| s.danger()))
        .unwrap_or_else(|| s.strong());
    let (dot, dot_style, status) = match &app.conn {
        ConnState::Connecting => (spinner(app), s.warning(), "connecting…".to_string()),
        ConnState::Connected { brokers } => (
            s.dot(),
            s.success(),
            fmt::plural(*brokers, "broker", "brokers"),
        ),
        ConnState::Failed(_) => (s.dot(), s.danger(), "disconnected".to_string()),
    };
    let mut segs = vec![
        Seg {
            spans: vec![Span::raw(" "), Span::styled("kaf", s.accent()), sep()],
            priority: 0,
        },
        Seg {
            spans: vec![
                Span::styled(format!("{dot} "), dot_style),
                Span::styled(app.cluster.clone(), cluster_style),
            ],
            priority: 0,
        },
    ];
    if let Some(p) = row.and_then(|r| r.provider.clone()) {
        segs.push(Seg {
            spans: vec![Span::styled(format!(" · {p}"), s.muted())],
            priority: 3,
        });
    }
    if row.is_some_and(|r| r.read_only) {
        segs.push(Seg {
            spans: vec![
                Span::styled(" · ", s.muted()),
                Span::styled(
                    if s.icons == IconSet::Nerd {
                        "\u{f023} read-only"
                    } else {
                        "read-only"
                    },
                    s.warning(),
                ),
            ],
            priority: 2,
        });
    }
    segs.push(Seg {
        spans: vec![sep(), Span::styled(status, s.muted())],
        priority: 1,
    });
    if app.demo {
        segs.push(Seg {
            spans: vec![
                sep(),
                Span::styled(" DEMO DATA ", s.warning().add_modifier(Modifier::REVERSED)),
            ],
            priority: 0,
        });
    }
    segs.push(Seg {
        spans: vec![Span::raw(" ")],
        priority: 0,
    });
    let right_w = 17;
    let left = fit_segments(segs, usize::from(area.width.saturating_sub(4 + right_w)));
    // The provider links to its cloud console where that can be derived.
    if let Some(r) = row
        && let Some(p) = &r.provider
        && let Some(url) = crate::links::console_url(Some(p), &r.brokers)
    {
        let needle = format!(" · {p}");
        if let Some(i) = left.iter().position(|sp| sp.content == needle) {
            let before: usize = left[..i].iter().map(|sp| sp.content.width()).sum();
            app.links.push((
                Rect::new(area.x + 1 + before as u16 + 3, area.y, p.width() as u16, 1),
                url,
            ));
        }
    }
    let right = vec![
        Span::raw(" "),
        Span::styled("ctrl-k", s.text()),
        Span::styled(" palette ", s.muted()),
    ];
    border_line(buf, area, area.y, left, right, s);
}

/// Production clusters get a red name unless configured otherwise, so a
/// destructive action never happens on prod by accident (RFC 0003).
pub fn looks_like_prod(name: &str) -> bool {
    name.to_ascii_lowercase()
        .split(|c: char| !c.is_ascii_alphanumeric())
        .any(|w| matches!(w, "prod" | "production" | "prd" | "live"))
}

fn hint_spans(hints: &[(&'static str, &'static str)], s: &Styles) -> Vec<Seg> {
    hints
        .iter()
        .enumerate()
        .map(|(i, (k, label))| {
            let mut spans = Vec::new();
            if i > 0 {
                spans.push(Span::styled(" · ", s.subtle()));
            }
            spans.push(Span::styled(*k, s.text().add_modifier(Modifier::BOLD)));
            spans.push(Span::styled(format!(" {label}"), s.muted()));
            Seg {
                spans,
                priority: i as u8 + 1,
            }
        })
        .collect()
}

fn footer_line(app: &App, area: Rect, buf: &mut Buffer) {
    let s = &app.styles;
    let y = area.bottom() - 1;
    let right = vec![
        Span::raw(" "),
        Span::styled("?", s.text().add_modifier(Modifier::BOLD)),
        Span::styled(" help", s.muted()),
        Span::styled(" · ", s.subtle()),
        Span::styled("q", s.text().add_modifier(Modifier::BOLD)),
        Span::styled(" quit ", s.muted()),
    ];
    let rw = Line::from(right.clone()).width();
    let mut segs = vec![Seg {
        spans: vec![Span::styled("─ ", s.border())],
        priority: 0,
    }];
    segs.extend(hint_spans(&app.hints(), s));
    segs.push(Seg {
        spans: vec![Span::raw(" ")],
        priority: 0,
    });
    let left = fit_segments(segs, usize::from(area.width).saturating_sub(4 + rw));
    border_line(buf, area, y, left, right, s);
}

fn tab_count(app: &App, t: Tab) -> Option<usize> {
    match t {
        Tab::Topics => app.topics.data.as_ref().map(|ts| {
            ts.iter()
                .filter(|t| app.show_internal || !t.internal)
                .count()
        }),
        Tab::Groups => app.groups.data.as_ref().map(Vec::len),
        Tab::Schemas => app.schemas.data.as_ref().map(|s| s.subjects.len()),
        Tab::Nodes => app.nodes.data.as_ref().map(|n| n.nodes.len()),
        Tab::Clusters => Some(app.clusters.len()),
    }
}

fn tabs_line(app: &mut App, area: Rect, buf: &mut Buffer) {
    let s = app.styles;
    let active = app.page().tab();
    let mut x = area.x + 1;
    for t in Tab::ALL {
        let count = tab_count(app, t).map(|n| format!(" {}", fmt::grouped(n as i64)));
        let (ts, cs) = if t == active {
            (s.accent(), s.muted())
        } else {
            (s.muted(), s.subtle())
        };
        let glyph = if s.icons == IconSet::Nerd {
            format!("{} ", t.glyph())
        } else {
            String::new()
        };
        let gw = glyph.chars().count() as u16;
        let line = Line::from(vec![
            Span::styled(glyph, cs),
            Span::styled(t.title(), ts),
            Span::styled(count.unwrap_or_default(), cs),
        ]);
        let w = line.width() as u16;
        if x + w > area.right() {
            break;
        }
        buf.set_line(x, area.y, &line, w);
        if t == active {
            // Underline only the title, like a tab indicator.
            buf.set_style(
                Rect::new(x + gw, area.y, t.title().len() as u16, 1),
                Style::new().add_modifier(Modifier::UNDERLINED),
            );
        }
        app.hits.push((Rect::new(x, area.y, w, 1), Hit::Tab(t)));
        x += w + 4;
    }
}

fn separator(app: &mut App, area: Rect, y: u16, buf: &mut Buffer) {
    let s = app.styles;
    buf.set_string(area.x, y, "├", s.border());
    buf.set_string(
        area.x + 1,
        y,
        "─".repeat(usize::from(area.width - 2)),
        s.border(),
    );
    buf.set_string(area.right() - 1, y, "┤", s.border());
    let Some(id) = app.current_list() else { return };
    let total = app.len(id);
    if total == 0 {
        return;
    }
    let shown = app.items(id).len();
    let pos = app.list_ref(id).map_or(0, |l| l.table.selected) + 1;
    let text = if shown == 0 {
        "0".to_string()
    } else {
        format!(
            "{} of {}",
            fmt::grouped(pos as i64),
            fmt::grouped(shown as i64)
        )
    };
    let line = Line::from(vec![
        Span::raw(" "),
        Span::styled(text, s.muted()),
        Span::raw(" "),
    ]);
    let w = line.width() as u16;
    buf.set_line(area.right() - 2 - w, y, &line, w);
}

// ---- shared states ----

/// A centered message for empty views: what is going on and what to do next.
pub fn empty_state(
    buf: &mut Buffer,
    area: Rect,
    s: &Styles,
    icon: Span<'static>,
    title: &str,
    body: Vec<Line<'static>>,
) {
    let mut lines = vec![
        Line::from(vec![
            icon,
            Span::raw("  "),
            Span::styled(title.to_string(), s.strong()),
        ]),
        Line::raw(""),
    ];
    lines.extend(body);
    let width = area.width.min(72);
    let x = area.x + (area.width - width) / 2;
    let wrapped: usize = lines
        .iter()
        .map(|l| l.width().div_ceil(usize::from(width.max(1))).max(1))
        .sum();
    let p = Paragraph::new(lines)
        .alignment(Alignment::Center)
        .wrap(Wrap { trim: true });
    let h = (wrapped as u16).min(area.height);
    let y = area.y + (area.height.saturating_sub(h)) * 2 / 5;
    p.render(Rect::new(x, y, width, h), buf);
}

/// Key hints in body text: `r retry · 4 clusters`.
pub fn key_line(keys: &[(&str, &str)], s: &Styles) -> Line<'static> {
    let mut spans = Vec::new();
    for (i, (k, label)) in keys.iter().enumerate() {
        if i > 0 {
            spans.push(Span::styled(" · ", s.subtle()));
        }
        spans.push(Span::styled(k.to_string(), s.accent()));
        spans.push(Span::styled(format!(" {label}"), s.muted()));
    }
    Line::from(spans)
}

pub fn failure_state(
    buf: &mut Buffer,
    area: Rect,
    s: &Styles,
    title: &str,
    f: &Failure,
    keys: &[(&str, &str)],
) {
    let (icon, title) = match f.kind {
        FailureKind::Error => (Span::styled("✗", s.danger()), title.to_string()),
        FailureKind::Unavailable => (Span::styled("◌", s.info()), "Not available yet".to_string()),
        FailureKind::NotConfigured => (Span::styled("◌", s.info()), title.to_string()),
    };
    let mut body = vec![Line::styled(f.message.clone(), s.muted())];
    if !f.hints.is_empty() {
        body.push(Line::raw(""));
        for h in &f.hints {
            body.push(Line::from(vec![
                Span::styled("→ ", s.accent()),
                Span::styled(h.clone(), s.text()),
            ]));
        }
    }
    if !keys.is_empty() {
        body.push(Line::raw(""));
        body.push(key_line(keys, s));
    }
    empty_state(buf, area, s, icon, &title, body);
}

/// Skeleton rows while data loads; nothing for the first 150 ms (RFC 0003).
pub fn loading(app: &App, what: &str, area: Rect, buf: &mut Buffer, since: std::time::Instant) {
    let s = &app.styles;
    if app.now.duration_since(since).as_millis() < u128::from(motion::SPINNER_DELAY_MS) {
        return;
    }
    let line = Line::from(vec![
        Span::styled(spinner(app), s.accent()),
        Span::styled(format!(" Loading {what}…"), s.muted()),
    ]);
    buf.set_line(area.x + 2, area.y, &line, area.width.saturating_sub(2));
    let widths = [22u16, 16, 27, 12, 19, 24, 14, 20];
    for (i, y) in (area.y + 2..area.bottom()).enumerate().take(8) {
        let w = widths[i % widths.len()].min(area.width.saturating_sub(30));
        buf.set_string(area.x + 2, y, "━".repeat(usize::from(w)), s.skeleton());
        let x2 = area.x + 2 + w + 4;
        if x2 + 18 < area.right() {
            buf.set_string(x2, y, "━━━━   ━━━━━━━━", s.skeleton());
        }
    }
}

/// Bottom line of list pages: the filter input, or exact values of the
/// selected item (human units in the table, exact on select; RFC 0003).
pub fn status_line(app: &mut App, id: ListId, area: Rect, buf: &mut Buffer, detail: Line<'static>) {
    let s = app.styles;
    let (filter, editing) = app
        .list_ref(id)
        .map(|l| (l.filter.clone(), l.editing))
        .unwrap_or_default();
    if editing || !filter.is_empty() {
        let mut spans = vec![
            Span::styled("/ ", s.accent()),
            Span::styled(filter.clone(), s.text()),
        ];
        if editing {
            spans.push(Span::styled("▏", s.accent()));
        } else {
            spans.push(Span::styled("  esc clears", s.subtle()));
        }
        buf.set_line(area.x, area.y, &Line::from(spans), area.width);
        let status = app.filter_status(id);
        let w = status.width() as u16;
        if w + 20 < area.width {
            buf.set_string(area.right() - w, area.y, status, s.muted());
        }
    } else {
        let width = usize::from(area.width.saturating_sub(2));
        buf.set_line(
            area.x + 2,
            area.y,
            &fit_detail(detail, width),
            area.width.saturating_sub(2),
        );
    }
}

/// Fits a status line to `width` by dropping whole trailing `  ·  ` segments
/// (the least important come last) instead of cutting a number in half.
pub fn fit_detail(line: Line<'static>, width: usize) -> Line<'static> {
    let mut spans = line.spans.clone();
    while Line::from(spans.clone()).width() > width {
        match spans.iter().rposition(|s| s.content == "  ·  ") {
            Some(p) if p > 0 => spans.truncate(p),
            _ => return table::fit_line(&Line::from(spans), width),
        }
    }
    Line::from(spans)
}

// ---- overlays ----

fn toasts(app: &App, body: Rect, buf: &mut Buffer) {
    let s = &app.styles;
    let mut y = body.y;
    for t in app.toasts.iter().rev() {
        let (icon, st) = match t.kind {
            ToastKind::Success => ("✓", s.success()),
            ToastKind::Info => ("•", s.info()),
            ToastKind::Error => ("✗", s.danger()),
        };
        let text = fmt::truncate(&t.text, usize::from(body.width.saturating_sub(10)).min(56));
        let w = (text.width() as u16 + 6).min(body.width);
        if y + 3 > body.bottom() {
            break;
        }
        let r = Rect::new(body.right() - w, y, w, 3);
        Clear.render(r, buf);
        Block::bordered()
            .border_type(BorderType::Rounded)
            .border_style(st)
            .style(s.raised())
            .render(r, buf);
        let line = Line::from(vec![
            Span::styled(icon, st),
            Span::raw(" "),
            Span::styled(text, s.text()),
        ]);
        buf.set_line(r.x + 2, r.y + 1, &line, w.saturating_sub(4));
        y += 3;
    }
}

pub(super) fn popup(area: Rect, width: u16, height: u16, top: bool) -> Rect {
    let w = width.min(area.width.saturating_sub(4));
    let h = height.min(area.height.saturating_sub(2));
    let x = area.x + (area.width - w) / 2;
    let y = if top {
        area.y + (area.height / 6).max(1)
    } else {
        area.y + (area.height.saturating_sub(h)) / 2
    };
    // Never below the screen: tall forms slide up on short terminals.
    let y = y.min(area.bottom().saturating_sub(h));
    Rect::new(x, y, w, h)
}

fn palette(app: &mut App, p: &crate::app::Palette, area: Rect, buf: &mut Buffer) {
    let s = app.styles;
    let matches = app.palette_matches(p);
    let rows = matches.len().clamp(1, 10) as u16;
    let r = popup(area, 64, rows + 4, true);
    Clear.render(r, buf);
    Block::bordered()
        .border_type(BorderType::Rounded)
        .border_style(s.border_focus())
        .style(s.raised())
        .title(Line::from(vec![
            Span::raw(" "),
            Span::styled(p.title, s.muted()),
            Span::raw(" "),
        ]))
        .render(r, buf);
    let inner = Rect::new(
        r.x + 2,
        r.y + 1,
        r.width.saturating_sub(4),
        r.height.saturating_sub(2),
    );
    let input = Line::from(vec![
        Span::styled("› ", s.accent()),
        Span::styled(p.query.clone(), s.text()),
        Span::styled("▏", s.accent()),
        if p.query.is_empty() {
            Span::styled(p.hint, s.subtle())
        } else {
            Span::raw("")
        },
    ]);
    buf.set_line(inner.x, inner.y, &input, inner.width);
    buf.set_string(
        r.x + 1,
        inner.y + 1,
        "─".repeat(usize::from(r.width.saturating_sub(2))),
        s.border(),
    );
    // Only draw the rows the (clamped) popup has room for.
    let room = inner.height.saturating_sub(2);
    if room == 0 {
        return;
    }
    if matches.is_empty() {
        buf.set_string(inner.x, inner.y + 2, "No matching commands", s.muted());
        return;
    }
    let visible = usize::from(rows.min(room));
    let sel = p.selected.min(matches.len() - 1);
    let offset = sel.saturating_sub(visible - 1);
    for (i, m) in matches.iter().enumerate().skip(offset).take(visible) {
        let c = &p.commands[m.index];
        let y = inner.y + 2 + (i - offset) as u16;
        let row = Rect::new(r.x + 1, y, r.width.saturating_sub(2), 1);
        if i == sel {
            buf.set_style(row, s.selected());
            buf.set_string(r.x + 1, y, "▌", s.accent());
        }
        let name = table::highlighted(&c.label, &m.positions, s.text(), s.matched());
        buf.set_line(inner.x, y, &name, inner.width.saturating_sub(12));
        let right = if c.key.is_empty() {
            c.group.to_string()
        } else {
            c.key.to_string()
        };
        let st = if c.key.is_empty() {
            s.subtle()
        } else {
            s.muted()
        };
        let w = right.width() as u16;
        buf.set_string(inner.right().saturating_sub(w), y, right, st);
        app.hits.push((row, Hit::Command(i)));
    }
}

fn help(app: &App, area: Rect, buf: &mut Buffer) {
    let s = &app.styles;
    let section = |title: &str, keys: &[(&str, &str)]| -> Vec<Line<'static>> {
        let mut l = vec![Line::styled(title.to_string(), s.header())];
        for (k, d) in keys {
            l.push(Line::from(vec![
                Span::styled(format!("{k:>12}"), s.accent()),
                Span::raw("  "),
                Span::styled(d.to_string(), s.text()),
            ]));
        }
        l.push(Line::raw(""));
        l
    };
    // Long view key lists go two to a line when the terminal is short.
    let section2 = |title: &str, keys: &[(&str, &str)]| -> Vec<Line<'static>> {
        let mut l = vec![Line::styled(title.to_string(), s.header())];
        for pair in keys.chunks(2) {
            let mut spans = Vec::new();
            for (k, d) in pair {
                spans.push(Span::styled(format!("{k:>12}"), s.accent()));
                spans.push(Span::raw("  "));
                spans.push(Span::styled(format!("{d:<14}"), s.text()));
            }
            l.push(Line::from(spans));
        }
        l.push(Line::raw(""));
        l
    };
    let view: Vec<(&str, &str)> = app.hints().into_iter().collect();
    let mut lines = if view.len() + 18 > usize::from(area.height) {
        section2("This view", &view)
    } else {
        section("This view", &view)
    };
    lines.extend(section(
        "Everywhere",
        &[
            ("↑↓ j k", "move"),
            ("g G", "first / last"),
            ("ctrl-d ctrl-u", "half page down / up"),
            ("enter", "open"),
            ("esc", "back, or clear the filter"),
            ("1-5", "topics, groups, schemas, nodes, clusters"),
            (": ctrl-k", "command palette"),
            ("/", "filter (fuzzy)"),
            ("r", "refresh now"),
            ("y", "copy (OSC 52, works over SSH)"),
            ("T", "toggle dark / light theme"),
            ("q ctrl-c", "quit"),
        ],
    ));
    lines.push(Line::styled(
        "Mouse: click to select, double-click to open, wheel to scroll.",
        s.muted(),
    ));
    let h = lines.len() as u16 + 2;
    let r = popup(area, 62, h, false);
    Clear.render(r, buf);
    Paragraph::new(lines)
        .block(
            Block::bordered()
                .border_type(BorderType::Rounded)
                .border_style(s.border_focus())
                .style(s.raised())
                .title(Line::from(vec![
                    Span::raw(" "),
                    Span::styled("Keyboard shortcuts", s.strong()),
                    Span::raw(" "),
                ]))
                .title_bottom(
                    Line::from(vec![
                        Span::raw(" "),
                        Span::styled("esc", s.accent()),
                        Span::styled(" close ", s.muted()),
                    ])
                    .right_aligned(),
                )
                .padding(ratatui::widgets::Padding::horizontal(1)),
        )
        .render(r, buf);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_lines_drop_whole_segments() {
        let l = Line::from(vec![
            Span::raw("orders"),
            Span::raw("  ·  "),
            Span::raw("12 partitions"),
            Span::raw("  ·  "),
            Span::raw("1,234,567 bytes"),
        ]);
        assert_eq!(
            fit_detail(l.clone(), 80).to_string(),
            "orders  ·  12 partitions  ·  1,234,567 bytes"
        );
        assert_eq!(
            fit_detail(l.clone(), 30).to_string(),
            "orders  ·  12 partitions"
        );
        assert_eq!(fit_detail(l.clone(), 8).to_string(), "orders");
        assert_eq!(fit_detail(l, 4).to_string(), "ord…");
    }

    #[test]
    fn prod_detection() {
        assert!(looks_like_prod("prod"));
        assert!(looks_like_prod("eu-prod-1"));
        assert!(looks_like_prod("Production"));
        assert!(!looks_like_prod("product-catalog"));
        assert!(!looks_like_prod("staging"));
    }
}
