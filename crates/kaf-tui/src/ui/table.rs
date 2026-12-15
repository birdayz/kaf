//! Data table: aligned columns that collapse by priority when the terminal
//! is narrow (RFC 0003 "Graceful degradation", RFC 0009 "Rich tables"),
//! selection bar, hover highlight and a scrollbar.

use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::Style;
use ratatui::text::{Line, Span};
use unicode_width::UnicodeWidthStr;

use crate::fmt::truncate;
use crate::theme::Styles;

pub const GAP: u16 = kaf_design::spacing::TUI_COLUMN_GAP;
/// Selection bar plus one space.
const GUTTER: u16 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Align {
    Left,
    Right,
}

#[derive(Clone, Debug)]
pub struct Column {
    pub title: &'static str,
    pub align: Align,
    /// 0 = always shown; higher values are dropped first when space is short.
    pub priority: u8,
    /// Flexible text column: truncated with `…` (never numbers or IDs).
    pub flex: bool,
    /// A preview column (record values): it only ever takes the space the
    /// others leave, so it never makes optional columns drop.
    pub elastic: bool,
    pub min: u16,
    /// Sort indicator shown next to the title.
    pub sorted: bool,
}

impl Column {
    pub fn left(title: &'static str) -> Self {
        Self {
            title,
            align: Align::Left,
            priority: 0,
            flex: false,
            elastic: false,
            min: 0,
            sorted: false,
        }
    }

    pub fn right(title: &'static str) -> Self {
        Self {
            align: Align::Right,
            ..Self::left(title)
        }
    }

    pub fn priority(mut self, p: u8) -> Self {
        self.priority = p;
        self
    }

    /// Makes this the column that gets truncated, down to `min` cells.
    pub fn flex(mut self, min: u16) -> Self {
        self.flex = true;
        self.min = min;
        self
    }

    /// A flexible preview column that fills the remaining width.
    pub fn preview(mut self, min: u16) -> Self {
        self.flex = true;
        self.elastic = true;
        self.min = min;
        self
    }

    pub fn sorted(mut self, yes: bool) -> Self {
        self.sorted = yes;
        self
    }
}

#[derive(Clone, Debug, Default)]
pub struct Row {
    pub cells: Vec<Line<'static>>,
    /// A line drawn across the columns from this one to the right edge,
    /// truncated to fit; it never widens a column.
    pub wide: Option<(usize, Line<'static>)>,
}

impl Row {
    pub fn new(cells: Vec<Line<'static>>) -> Self {
        Self { cells, wide: None }
    }

    /// `cells` up to column `from`, then `line` across the rest.
    pub fn wide(mut cells: Vec<Line<'static>>, from: usize, line: Line<'static>) -> Self {
        cells.truncate(from);
        Self {
            cells,
            wide: Some((from, line)),
        }
    }
}

/// Selection and scroll position of a table.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TableState {
    pub selected: usize,
    pub offset: usize,
}

/// Where rows were drawn, for mouse hit testing.
#[derive(Clone, Copy, Debug, Default)]
pub struct TableLayout {
    pub body: Rect,
    pub offset: usize,
    pub len: usize,
}

/// Picks visible columns and their widths for `width` cells.
pub fn fit(columns: &[Column], natural: &[u16], width: u16) -> Vec<(usize, u16)> {
    let mut shown: Vec<usize> = (0..columns.len()).collect();
    let total = |shown: &[usize], widths: &dyn Fn(usize) -> u16| -> u32 {
        shown.iter().map(|&i| u32::from(widths(i))).sum::<u32>()
            + u32::from(GAP) * shown.len().saturating_sub(1) as u32
    };
    let natural_of = |i: usize| natural[i];
    let flex_min = |i: usize| {
        if columns[i].flex {
            columns[i].min.min(natural[i])
        } else {
            natural[i]
        }
    };
    // Nice-to-have columns (priority >= 3) go before any text is truncated;
    // then other optional columns until the table fits with flexible columns
    // at their minimum (highest number, rightmost first).
    let for_drop = |i: usize| {
        if columns[i].elastic {
            columns[i].min.min(natural[i])
        } else {
            natural[i]
        }
    };
    while total(&shown, &for_drop) > u32::from(width) {
        let Some(pos) = shown
            .iter()
            .enumerate()
            .filter(|(_, i)| columns[**i].priority >= 3)
            .max_by_key(|(pos, i)| (columns[**i].priority, *pos))
            .map(|(pos, _)| pos)
        else {
            break;
        };
        shown.remove(pos);
    }
    while total(&shown, &flex_min) > u32::from(width) {
        let Some(pos) = shown
            .iter()
            .enumerate()
            .filter(|(_, i)| columns[**i].priority > 0)
            .max_by_key(|(pos, i)| (columns[**i].priority, *pos))
            .map(|(pos, _)| pos)
        else {
            break;
        };
        shown.remove(pos);
    }
    let mut widths: Vec<(usize, u16)> = shown.iter().map(|&i| (i, natural_of(i))).collect();
    let mut excess = total(&shown, &natural_of).saturating_sub(u32::from(width));
    for (i, w) in widths.iter_mut() {
        if excess == 0 {
            break;
        }
        if columns[*i].flex {
            let can = u32::from(w.saturating_sub(columns[*i].min.min(*w)));
            let cut = can.min(excess);
            *w -= cut as u16;
            excess -= cut;
        }
    }
    // Still too wide (tiny terminal): squeeze the last columns.
    for (_, w) in widths.iter_mut().rev() {
        if excess == 0 {
            break;
        }
        let cut = u32::from(*w).min(excess);
        *w -= cut as u16;
        excess -= cut;
    }
    widths
}

/// Truncates a styled line to `width` cells, ending with `…` when cut.
pub fn fit_line(line: &Line<'static>, width: usize) -> Line<'static> {
    if line.width() <= width {
        return line.clone();
    }
    let mut out = Vec::new();
    let mut used = 0;
    for span in &line.spans {
        let w = span.content.width();
        if used + w < width {
            out.push(span.clone());
            used += w;
        } else {
            out.push(Span::styled(
                truncate(&span.content, width - used),
                span.style,
            ));
            break;
        }
    }
    Line::from(out).style(line.style)
}

/// The scroll offset that keeps `selected` visible in `height` rows.
pub fn scroll_offset(selected: usize, offset: usize, total: usize, height: usize) -> usize {
    let mut off = offset;
    if selected < off {
        off = selected;
    } else if height > 0 && selected >= off + height {
        off = selected + 1 - height;
    }
    off.min(total.saturating_sub(height))
}

pub struct TableView<'a> {
    pub columns: &'a [Column],
    /// All rows, or only the visible ones when `window` is set.
    pub rows: &'a [Row],
    /// `(first row index, total rows)` when `rows` is just a window of a long
    /// list (100k records): only visible rows are built.
    pub window: Option<(usize, usize)>,
    /// Mouse position, for hover highlight.
    pub mouse: Option<(u16, u16)>,
    pub focused: bool,
}

impl TableView<'_> {
    pub fn render(
        &self,
        buf: &mut Buffer,
        area: Rect,
        s: &Styles,
        state: &mut TableState,
    ) -> TableLayout {
        if area.height < 2 || area.width <= GUTTER {
            return TableLayout::default();
        }
        let body = Rect {
            y: area.y + 1,
            height: area.height - 1,
            ..area
        };
        let (first, len) = self.window.unwrap_or((0, self.rows.len()));
        let height = usize::from(body.height);
        let scrollbar = len > height;
        let content_width = area.width - GUTTER - u16::from(scrollbar);

        state.selected = state.selected.min(len.saturating_sub(1));
        state.offset = scroll_offset(state.selected, state.offset, len, height);

        let natural: Vec<u16> = self
            .columns
            .iter()
            .enumerate()
            .map(|(c, col)| {
                let title = col.title.width() + usize::from(col.sorted) * 2;
                let cells = self
                    .rows
                    .iter()
                    .map(|r| r.cells.get(c).map_or(0, Line::width))
                    .max()
                    .unwrap_or(0);
                title.max(cells).min(usize::from(u16::MAX)) as u16
            })
            .collect();
        let layout = fit(self.columns, &natural, content_width);

        // Header.
        let mut x = area.x + GUTTER;
        for &(c, w) in &layout {
            let col = &self.columns[c];
            let mut spans = vec![Span::styled(col.title, s.header())];
            if col.sorted {
                spans.push(Span::styled(" ↓", s.accent()));
            }
            let line = fit_line(&Line::from(spans), usize::from(w));
            put(buf, x, area.y, &line, w, col.align);
            x += w + GAP;
        }

        // Rows.
        for (i, row) in self
            .rows
            .iter()
            .enumerate()
            .map(|(i, r)| (first + i, r))
            .skip_while(|(i, _)| *i < state.offset)
            .take(height)
        {
            let y = body.y + (i - state.offset) as u16;
            let row_area = Rect::new(area.x, y, area.width - u16::from(scrollbar), 1);
            let selected = i == state.selected;
            let hovered = self
                .mouse
                .is_some_and(|(mx, my)| my == y && mx >= row_area.x && mx < row_area.right());
            if selected {
                buf.set_style(row_area, s.selected());
                let bar = if self.focused { s.accent() } else { s.muted() };
                buf.set_string(area.x, y, "▌", bar);
            } else if hovered {
                buf.set_style(row_area, s.hover());
            }
            let mut x = area.x + GUTTER;
            let right = area.x + GUTTER + content_width;
            for &(c, w) in &layout {
                if let Some((from, line)) = &row.wide
                    && c >= *from
                {
                    let w = right.saturating_sub(x);
                    put(buf, x, y, &fit_line(line, usize::from(w)), w, Align::Left);
                    break;
                }
                if let Some(cell) = row.cells.get(c) {
                    let line = fit_line(cell, usize::from(w));
                    put(buf, x, y, &line, w, self.columns[c].align);
                }
                x += w + GAP;
            }
        }

        if scrollbar {
            let track = body.height as usize;
            let thumb = (track * track / len).clamp(1, track);
            let pos = (state.offset * (track - thumb))
                .checked_div(len - height)
                .unwrap_or(0);
            let x = area.right() - 1;
            for i in 0..track {
                let (sym, st) = if i >= pos && i < pos + thumb {
                    ("┃", s.muted())
                } else {
                    ("│", s.border())
                };
                buf.set_string(x, body.y + i as u16, sym, st);
            }
        }

        TableLayout {
            body,
            offset: state.offset,
            len,
        }
    }
}

fn put(buf: &mut Buffer, x: u16, y: u16, line: &Line<'_>, width: u16, align: Align) {
    let w = (line.width() as u16).min(width);
    let x = match align {
        Align::Left => x,
        Align::Right => x + width - w,
    };
    buf.set_line(x, y, line, w);
}

/// A plain styled cell.
pub fn cell(text: impl Into<String>, style: Style) -> Line<'static> {
    Line::from(Span::styled(text.into(), style))
}

/// A name with fuzzy-match positions highlighted.
pub fn highlighted(text: &str, positions: &[u32], base: Style, hit: Style) -> Line<'static> {
    if positions.is_empty() {
        return cell(text, base);
    }
    let mut spans: Vec<Span<'static>> = Vec::new();
    let mut run = String::new();
    let mut run_hit = false;
    for (i, ch) in text.chars().enumerate() {
        let is_hit = positions.binary_search(&(i as u32)).is_ok();
        if is_hit != run_hit && !run.is_empty() {
            spans.push(Span::styled(
                std::mem::take(&mut run),
                if run_hit { hit } else { base },
            ));
        }
        run_hit = is_hit;
        run.push(ch);
    }
    if !run.is_empty() {
        spans.push(Span::styled(run, if run_hit { hit } else { base }));
    }
    Line::from(spans)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cols() -> Vec<Column> {
        vec![
            Column::left("NAME").flex(8),
            Column::right("PARTS"),
            Column::right("RECORDS").priority(1),
            Column::left("TREND").priority(3),
            Column::right("SIZE").priority(2),
        ]
    }

    #[test]
    fn everything_fits_when_wide() {
        let w = fit(&cols(), &[20, 5, 7, 10, 8], 100);
        assert_eq!(w, vec![(0, 20), (1, 5), (2, 7), (3, 10), (4, 8)]);
    }

    #[test]
    fn drops_by_priority_then_truncates_flex() {
        // 20+5+7+10+8 + 4*2 gaps = 58
        let w = fit(&cols(), &[20, 5, 7, 10, 8], 45);
        assert_eq!(w, vec![(0, 19), (1, 5), (2, 7), (4, 8)], "TREND (3) first");
        let w = fit(&cols(), &[20, 5, 7, 10, 8], 30);
        assert_eq!(w, vec![(0, 14), (1, 5), (2, 7)]);
        let w = fit(&cols(), &[20, 5, 7, 10, 8], 17);
        assert_eq!(w, vec![(0, 10), (1, 5)]);
    }

    #[test]
    fn preview_columns_never_make_optional_columns_drop() {
        // A huge JSON preview must not push the schema chip out (seen in foot).
        let cols = vec![
            Column::left("TIME"),
            Column::left("SCHEMA").priority(3),
            Column::left("VALUE").preview(10),
        ];
        let w = fit(&cols, &[12, 8, 4000], 80);
        assert_eq!(w.iter().map(|(i, _)| *i).collect::<Vec<_>>(), [0, 1, 2]);
        assert_eq!(
            w[2].1,
            80 - 12 - 8 - 2 * GAP as usize as u16,
            "the preview takes what is left"
        );
        let narrow = fit(&cols, &[12, 8, 4000], 30);
        assert!(narrow.iter().all(|(i, _)| *i != 1), "now the chip goes");
    }

    #[test]
    fn tiny_width_never_panics() {
        for width in 0..20 {
            let w = fit(&cols(), &[20, 5, 7, 10, 8], width);
            let total: u32 = w.iter().map(|(_, w)| u32::from(*w)).sum::<u32>()
                + u32::from(GAP) * w.len().saturating_sub(1) as u32;
            assert!(
                total <= u32::from(width).max(u32::from(GAP)),
                "{width}: {w:?}"
            );
        }
    }

    #[test]
    fn line_truncation_keeps_styles() {
        let l = Line::from(vec![
            Span::styled("orders", Style::new().bold()),
            Span::raw(".dead-letter"),
        ]);
        let t = fit_line(&l, 10);
        assert_eq!(t.width(), 10);
        assert_eq!(t.spans[0].content, "orders");
        assert_eq!(t.spans[1].content, ".de…");
    }

    #[test]
    fn highlight_runs() {
        let l = highlighted("orders", &[0, 1, 4], Style::new(), Style::new().bold());
        let parts: Vec<_> = l.spans.iter().map(|s| s.content.as_ref()).collect();
        assert_eq!(parts, ["or", "de", "r", "s"]);
    }
}
