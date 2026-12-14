//! Output rendering (RFC 0009).
//!
//! Commands build a [`Table`] plus serializable data; this module decides how to
//! print it: rich tables on a terminal, plain exact columns in pipes, or a
//! machine format chosen with `-o`.

use std::io::{self, IsTerminal, Write};

use clap::ValueEnum;
use serde::Serialize;
use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum Format {
    Table,
    Wide,
    Tsv,
    Name,
    Json,
    Jsonl,
    Yaml,
    // Record formats (consume, query; RFC 0009 "Records"). `json` and
    // `jsonl` above are shared: for records they mean kaf 0.2's `json` and
    // the kaf record schema.
    /// Records: metadata line, headers, highlighted value (TTY default)
    #[value(alias = "default")]
    Pretty,
    /// Records: the value only, one per line (pipe default)
    Value,
    /// Records: kaf 0.2 json-each-row
    JsonEachRow,
    /// Records: value bytes unchanged
    Raw,
    /// Records: value as hex
    Hex,
    /// Records: value as base64
    Base64,
}

impl Format {
    /// Formats that only apply to records.
    pub fn is_record_only(self) -> bool {
        matches!(
            self,
            Format::Pretty
                | Format::Value
                | Format::JsonEachRow
                | Format::Raw
                | Format::Hex
                | Format::Base64
        )
    }

    pub fn name(self) -> String {
        self.to_possible_value()
            .map(|v| v.get_name().to_string())
            .unwrap_or_default()
    }
}

fn record_only(f: Format) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        format!(
            "-o {} only applies to records (consume, query); use table, wide, tsv, name, json, jsonl or yaml",
            f.name()
        ),
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, ValueEnum)]
pub enum ColorChoice {
    Auto,
    Always,
    Never,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Align {
    Left,
    Right,
}

/// Semantic styles; colors come from the design tokens (RFC 0003).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum Style {
    #[default]
    Normal,
    Muted,
    Accent,
    Good,
    Warn,
    Bad,
    Strong,
}

impl Style {
    fn ansi(self) -> &'static str {
        match self {
            Style::Normal => "",
            Style::Muted => "\x1b[2m",
            Style::Accent => "\x1b[36m",
            Style::Good => "\x1b[32m",
            Style::Warn => "\x1b[33m",
            Style::Bad => "\x1b[31m",
            Style::Strong => "\x1b[1m",
        }
    }
}

pub struct Column {
    pub name: &'static str,
    pub align: Align,
    /// 0 = always shown; higher values are dropped first when the terminal is
    /// too narrow, and `wide_only` columns only appear with `-o wide`.
    pub priority: u8,
    pub wide_only: bool,
}

impl Column {
    pub fn left(name: &'static str) -> Self {
        Self {
            name,
            align: Align::Left,
            priority: 0,
            wide_only: false,
        }
    }
    pub fn right(name: &'static str) -> Self {
        Self {
            name,
            align: Align::Right,
            priority: 0,
            wide_only: false,
        }
    }
    pub fn priority(mut self, p: u8) -> Self {
        self.priority = p;
        self
    }
    pub fn wide_only(mut self) -> Self {
        self.wide_only = true;
        self
    }
}

#[derive(Clone, Debug, Default)]
pub struct Cell {
    /// Exact value, used in pipes and machine formats.
    pub exact: String,
    /// Human rendering for terminals (digit grouping, units); falls back to exact.
    pub human: Option<String>,
    pub style: Style,
}

impl Cell {
    pub fn text(s: impl Into<String>) -> Self {
        Self {
            exact: s.into(),
            ..Default::default()
        }
    }
    pub fn int(n: i64) -> Self {
        Self {
            exact: n.to_string(),
            human: Some(group_digits(n)),
            style: Style::Normal,
        }
    }
    pub fn style(mut self, style: Style) -> Self {
        self.style = style;
        self
    }
    pub fn human(mut self, h: impl Into<String>) -> Self {
        self.human = Some(h.into());
        self
    }
}

impl From<&str> for Cell {
    fn from(s: &str) -> Self {
        Cell::text(s)
    }
}

impl From<String> for Cell {
    fn from(s: String) -> Self {
        Cell::text(s)
    }
}

pub struct Table {
    pub columns: Vec<Column>,
    pub rows: Vec<Vec<Cell>>,
}

impl Table {
    pub fn new(columns: Vec<Column>) -> Self {
        Self {
            columns,
            rows: Vec::new(),
        }
    }
    pub fn row(&mut self, cells: Vec<Cell>) {
        debug_assert_eq!(cells.len(), self.columns.len());
        self.rows.push(cells);
    }

    /// Applies `--sort` and `--columns` (RFC 0009 "Formats"). Names are
    /// matched case-insensitively; unknown ones are errors listing the valid
    /// columns. Selected columns are shown even when they are `wide_only`.
    pub fn arrange(&mut self, columns: &[String], sort: Option<&str>) -> Result<(), String> {
        let find = |name: &str| -> Result<usize, String> {
            let want = normalize_column(name);
            self.columns
                .iter()
                .position(|c| normalize_column(c.name) == want)
                .ok_or_else(|| {
                    let valid: Vec<String> = self
                        .columns
                        .iter()
                        .map(|c| c.name.to_ascii_lowercase())
                        .collect();
                    format!(
                        "unknown column {name:?}; valid columns: {}",
                        valid.join(", ")
                    )
                })
        };
        let sort_by = match sort {
            Some(spec) => {
                let (desc, name) = match spec.strip_prefix('-') {
                    Some(rest) => (true, rest),
                    None => (false, spec),
                };
                Some((find(name)?, desc))
            }
            None => None,
        };
        let mut order: Vec<usize> = Vec::new();
        for name in columns {
            let i = find(name)?;
            if !order.contains(&i) {
                order.push(i);
            }
        }
        if let Some((i, desc)) = sort_by {
            self.rows.sort_by(|a, b| {
                let ord = compare_cells(&a[i].exact, &b[i].exact);
                if desc { ord.reverse() } else { ord }
            });
        }
        if order.is_empty() {
            return Ok(());
        }
        let mut old: Vec<Option<Column>> = std::mem::take(&mut self.columns)
            .into_iter()
            .map(Some)
            .collect();
        self.columns = order
            .iter()
            .filter_map(|&i| old[i].take())
            .map(|c| Column {
                wide_only: false,
                ..c
            })
            .collect();
        for row in &mut self.rows {
            let mut cells: Vec<Option<Cell>> = std::mem::take(row).into_iter().map(Some).collect();
            *row = order.iter().filter_map(|&i| cells[i].take()).collect();
        }
        Ok(())
    }
}

fn normalize_column(name: &str) -> String {
    name.trim()
        .chars()
        .map(|c| {
            if c == '_' || c == '-' {
                ' '
            } else {
                c.to_ascii_lowercase()
            }
        })
        .collect()
}

/// A total order: numbers (numerically) before text (lexicographically), so a
/// column that mixes both still sorts consistently.
fn compare_cells(a: &str, b: &str) -> std::cmp::Ordering {
    match (a.parse::<f64>(), b.parse::<f64>()) {
        (Ok(x), Ok(y)) => x.total_cmp(&y).then_with(|| a.cmp(b)),
        (Ok(_), Err(_)) => std::cmp::Ordering::Less,
        (Err(_), Ok(_)) => std::cmp::Ordering::Greater,
        _ => a.cmp(b),
    }
}

/// Control characters of broker-controlled text shown as escapes, so they
/// cannot drive the terminal.
fn strip_controls(s: String) -> String {
    if !s.chars().any(char::is_control) {
        return s;
    }
    s.chars()
        .flat_map(|c| {
            let v: Vec<char> = if c.is_control() {
                c.escape_default().collect()
            } else {
                vec![c]
            };
            v
        })
        .collect()
}

/// Output settings for one invocation.
pub struct Out {
    pub format: Option<Format>,
    pub no_headers: bool,
    pub color: bool,
    pub tty: bool,
    pub width: Option<usize>,
    /// `--columns` and `--sort` for tables (RFC 0009).
    pub arrange: Arrange,
}

#[derive(Clone, Debug, Default)]
pub struct Arrange {
    pub columns: Vec<String>,
    pub sort: Option<String>,
}

impl Out {
    pub fn new(format: Option<Format>, no_headers: bool, color: ColorChoice) -> Self {
        let tty = io::stdout().is_terminal();
        let color = match color {
            ColorChoice::Always => true,
            ColorChoice::Never => false,
            ColorChoice::Auto => {
                if std::env::var_os("NO_COLOR").is_some_and(|v| !v.is_empty()) {
                    false
                } else if std::env::var_os("CLICOLOR_FORCE").is_some_and(|v| v != "0") {
                    true
                } else {
                    tty
                }
            }
        };
        let width = tty
            .then(|| terminal_size::terminal_size().map(|(w, _)| w.0 as usize))
            .flatten();
        Self {
            format,
            no_headers,
            color,
            tty,
            width,
            arrange: Arrange::default(),
        }
    }

    /// Sets `--columns` and `--sort`.
    pub fn with_arrange(mut self, columns: Vec<String>, sort: Option<String>) -> Self {
        self.arrange = Arrange { columns, sort };
        self
    }

    /// Prints a list: `items` feed json/jsonl/yaml, `table` the tabular formats,
    /// `name` the `-o name` format.
    pub fn list<T: Serialize>(
        &self,
        items: &[T],
        table: Table,
        name: impl Fn(&T) -> String,
    ) -> io::Result<()> {
        let mut table = table;
        table
            .arrange(&self.arrange.columns, self.arrange.sort.as_deref())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        let mut w = io::stdout().lock();
        match self.format.unwrap_or(Format::Table) {
            Format::Json => {
                serde_json::to_writer_pretty(&mut w, items)?;
                writeln!(w)
            }
            Format::Jsonl => {
                for i in items {
                    serde_json::to_writer(&mut w, i)?;
                    writeln!(w)?;
                }
                Ok(())
            }
            Format::Yaml => w.write_all(
                serde_yaml_ng::to_string(items)
                    .map_err(io::Error::other)?
                    .as_bytes(),
            ),
            Format::Name => {
                for i in items {
                    writeln!(w, "{}", name(i))?;
                }
                Ok(())
            }
            Format::Tsv => self.tsv(&mut w, &table),
            Format::Wide => self.table(&mut w, &table, true),
            Format::Table => self.table(&mut w, &table, false),
            f => Err(record_only(f)),
        }
    }

    /// Prints a single object (describe-style commands).
    pub fn object<T: Serialize>(
        &self,
        item: &T,
        human: impl FnOnce(&mut dyn Write) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut w = io::stdout().lock();
        match self.format {
            Some(Format::Json | Format::Jsonl) => {
                if self.format == Some(Format::Json) {
                    serde_json::to_writer_pretty(&mut w, item)?;
                } else {
                    serde_json::to_writer(&mut w, item)?;
                }
                writeln!(w)
            }
            Some(Format::Yaml) => w.write_all(
                serde_yaml_ng::to_string(item)
                    .map_err(io::Error::other)?
                    .as_bytes(),
            ),
            Some(f) if f.is_record_only() => Err(record_only(f)),
            _ => human(&mut w),
        }
    }

    /// Renders `t` as a table (rich on a terminal, exact in pipes) into `w`,
    /// for tables embedded in describe views and previews.
    pub fn write_table(&self, w: &mut dyn Write, t: &Table) -> io::Result<()> {
        self.table(&mut &mut *w, t, self.format == Some(Format::Wide))
    }

    /// A table for a person: on a terminal, without -o (or -o table).
    pub fn human_table(&self) -> bool {
        self.tty && matches!(self.format, None | Some(Format::Table))
    }

    pub fn paint(&self, s: &str, style: Style) -> String {
        if self.color && style != Style::Normal && !s.is_empty() {
            format!("{}{s}\x1b[0m", style.ansi())
        } else {
            s.to_string()
        }
    }

    fn tsv(&self, w: &mut impl Write, t: &Table) -> io::Result<()> {
        let cols: Vec<usize> = (0..t.columns.len()).collect();
        if !self.no_headers {
            let h: Vec<&str> = cols.iter().map(|&i| t.columns[i].name).collect();
            writeln!(w, "{}", h.join("\t"))?;
        }
        for row in &t.rows {
            let cells: Vec<String> = cols.iter().map(|&i| escape_tsv(&row[i].exact)).collect();
            writeln!(w, "{}", cells.join("\t"))?;
        }
        Ok(())
    }

    fn table(&self, w: &mut impl Write, t: &Table, wide: bool) -> io::Result<()> {
        // Rich rendering only on a terminal; pipes get exact values.
        let rich = self.tty;
        let human = self.tty;
        let mut visible: Vec<usize> = (0..t.columns.len())
            .filter(|&i| wide || !t.columns[i].wide_only)
            .collect();
        let text = |row: &[Cell], i: usize| -> String {
            let c = &row[i];
            match &c.human {
                Some(h) if human => strip_controls(h.clone()),
                _ if rich => strip_controls(c.exact.clone()),
                _ => c.exact.clone(),
            }
        };
        let gap = 3;
        let mut widths = vec![0usize; t.columns.len()];
        for &i in &visible {
            let header = if self.no_headers {
                0
            } else {
                t.columns[i].name.width()
            };
            widths[i] = t
                .rows
                .iter()
                .map(|r| text(r, i).width())
                .max()
                .unwrap_or(0)
                .max(header);
        }

        // Fit to terminal width: drop low-priority columns, then truncate
        // left-aligned text columns. Never in pipes or with -o wide.
        if rich
            && !wide
            && let Some(max) = self.width
        {
            let total = |v: &[usize], w: &[usize]| {
                v.iter().map(|&i| w[i]).sum::<usize>() + gap * v.len().saturating_sub(1)
            };
            while total(&visible, &widths) > max {
                let drop = visible
                    .iter()
                    .copied()
                    .filter(|&i| t.columns[i].priority > 0)
                    .max_by_key(|&i| (t.columns[i].priority, i));
                match drop {
                    Some(d) => visible.retain(|&i| i != d),
                    None => break,
                }
            }
            let over = total(&visible, &widths).saturating_sub(max);
            if over > 0
                && let Some(&widest) = visible
                    .iter()
                    .filter(|&&i| t.columns[i].align == Align::Left)
                    .max_by_key(|&&i| widths[i])
            {
                widths[widest] = widths[widest].saturating_sub(over).max(8);
            }
        }

        let last = visible.last().copied();
        let mut line = String::new();
        let mut emit = |w: &mut dyn Write, cells: Vec<(usize, String, Style)>| -> io::Result<()> {
            line.clear();
            for (i, s, style) in cells {
                let width = widths[i];
                let s = truncate(&s, width);
                let pad = width.saturating_sub(s.width());
                let painted = self.paint(&s, style);
                let is_last = Some(i) == last;
                match t.columns[i].align {
                    Align::Left if is_last => line.push_str(&painted),
                    Align::Left => {
                        line.push_str(&painted);
                        line.push_str(&" ".repeat(pad));
                    }
                    Align::Right => {
                        line.push_str(&" ".repeat(pad));
                        line.push_str(&painted);
                    }
                }
                if !is_last {
                    line.push_str(&" ".repeat(gap));
                }
            }
            writeln!(w, "{}", line.trim_end())
        };

        if !self.no_headers {
            let style = if self.color {
                Style::Muted
            } else {
                Style::Normal
            };
            emit(
                w,
                visible
                    .iter()
                    .map(|&i| (i, t.columns[i].name.to_string(), style))
                    .collect(),
            )?;
        }
        let mut ambiguous = false;
        for row in &t.rows {
            if !self.tty
                && visible
                    .iter()
                    .any(|&i| row[i].exact.contains(char::is_whitespace))
            {
                ambiguous = true;
            }
            emit(
                w,
                visible
                    .iter()
                    .map(|&i| (i, text(row, i), row[i].style))
                    .collect(),
            )?;
        }
        if ambiguous && io::stderr().is_terminal() {
            eprintln!(
                "hint: some values contain whitespace; use -o tsv or -o jsonl for unambiguous output"
            );
        }
        Ok(())
    }
}

fn escape_tsv(s: &str) -> String {
    s.replace('\\', "\\\\")
        .replace('\t', "\\t")
        .replace('\n', "\\n")
        .replace('\r', "\\r")
}

/// Truncates to `max` display columns, ending with an ellipsis.
fn truncate(s: &str, max: usize) -> String {
    if s.width() <= max {
        return s.to_string();
    }
    let mut out = String::new();
    let mut w = 0;
    for ch in s.chars() {
        let cw = ch.width().unwrap_or(0);
        if w + cw + 1 > max {
            break;
        }
        out.push(ch);
        w += cw;
    }
    out.push('…');
    out
}

/// Inline bar for distributions (RFC 0009), `width` cells between `▕` and
/// `▏`, with eighth-block resolution.
pub fn bar(value: i64, max: i64, width: usize) -> String {
    const PARTIAL: [char; 8] = [' ', '▏', '▎', '▍', '▌', '▋', '▊', '▉'];
    let eighths = if max <= 0 || value <= 0 {
        0
    } else {
        let total = (width * 8) as i128;
        // Round up so any non-zero value is visible.
        (((value.min(max) as i128) * total + max as i128 - 1) / max as i128) as usize
    };
    let mut s = String::with_capacity(width * 3 + 6);
    s.push('▕');
    for i in 0..width {
        let filled = eighths.saturating_sub(i * 8).min(8);
        s.push(if filled == 8 { '█' } else { PARTIAL[filled] });
    }
    s.push('▏');
    s
}

pub fn group_digits(n: i64) -> String {
    let s = n.unsigned_abs().to_string();
    let mut out = String::with_capacity(s.len() + s.len() / 3 + 1);
    if n < 0 {
        out.push('-');
    }
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (s.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn out(tty: bool, width: Option<usize>, format: Option<Format>) -> Out {
        Out {
            format,
            no_headers: false,
            color: false,
            tty,
            width,
            arrange: Arrange::default(),
        }
    }

    fn sample() -> Table {
        let mut t = Table::new(vec![
            Column::left("NAME"),
            Column::right("COUNT"),
            Column::left("NOTE").priority(1),
        ]);
        t.row(vec![
            Cell::text("orders"),
            Cell::int(1204332),
            Cell::text("a fairly long note"),
        ]);
        t.row(vec![Cell::text("x"), Cell::int(7), Cell::text("")]);
        t
    }

    fn render(o: &Out, t: &Table, wide: bool) -> String {
        let mut buf = Vec::new();
        o.table(&mut buf, t, wide).unwrap();
        String::from_utf8(buf).unwrap()
    }

    #[test]
    fn piped_tables_are_exact() {
        let s = render(&out(false, None, None), &sample(), false);
        assert_eq!(
            s,
            "NAME       COUNT   NOTE\norders   1204332   a fairly long note\nx              7\n"
        );
    }

    #[test]
    fn terminal_tables_group_digits_and_fit_width() {
        let s = render(&out(true, Some(80), None), &sample(), false);
        assert!(s.contains("1,204,332"), "{s}");
        let narrow = render(&out(true, Some(20), None), &sample(), false);
        assert!(
            !narrow.contains("NOTE"),
            "low-priority column dropped: {narrow}"
        );
        assert!(narrow.lines().all(|l| l.width() <= 20), "{narrow}");
    }

    #[test]
    fn terminal_tables_escape_control_characters_pipes_stay_exact() {
        let mut t = Table::new(vec![Column::left("GROUP")]);
        t.row(vec![Cell::text("x\x1b]0;pwned\x07")]);
        let tty = render(&out(true, None, None), &t, false);
        assert!(!tty.contains('\x1b') && !tty.contains('\x07'), "{tty:?}");
        assert!(tty.contains("\\u{1b}"), "{tty:?}");
        let piped = render(&out(false, None, None), &t, false);
        assert!(piped.contains('\x1b'));
    }

    #[test]
    fn mixed_columns_sort_totally() {
        use std::cmp::Ordering::*;
        // Numbers before text; no cycle among 9, 10, 5x.
        assert_eq!(compare_cells("9", "10"), Less);
        assert_eq!(compare_cells("10", "5x"), Less);
        assert_eq!(compare_cells("9", "5x"), Less);
        assert_eq!(compare_cells("5x", "9"), Greater);
        let mut v = vec!["5x", "10", "nan", "9", "a", "1e3"];
        v.sort_by(|a, b| compare_cells(a, b));
        let mut w = v.clone();
        w.reverse();
        w.sort_by(|a, b| compare_cells(a, b));
        assert_eq!(v, w);
    }

    #[test]
    fn tsv_escapes() {
        let mut t = Table::new(vec![Column::left("A"), Column::left("B")]);
        t.row(vec![Cell::text("a\tb"), Cell::text("c\nd")]);
        let mut buf = Vec::new();
        out(false, None, None).tsv(&mut buf, &t).unwrap();
        assert_eq!(String::from_utf8(buf).unwrap(), "A\tB\na\\tb\tc\\nd\n");
    }

    #[test]
    fn bars() {
        assert_eq!(bar(0, 10, 4), "▕    ▏");
        assert_eq!(bar(10, 10, 4), "▕████▏");
        assert_eq!(bar(5, 10, 4), "▕██  ▏");
        assert_eq!(bar(1, 1000, 4), "▕▏   ▏", "non-zero values stay visible");
        assert_eq!(bar(3, 0, 2), "▕  ▏");
        assert_eq!(bar(20, 10, 2), "▕██▏");
    }

    #[test]
    fn digits_and_truncation() {
        assert_eq!(group_digits(0), "0");
        assert_eq!(group_digits(999), "999");
        assert_eq!(group_digits(1000), "1,000");
        assert_eq!(group_digits(-1234567), "-1,234,567");
        assert_eq!(truncate("abcdefgh", 5), "abcd…");
        assert_eq!(truncate("abc", 5), "abc");
    }

    #[test]
    fn columns_and_sort() {
        let mut t = sample();
        t.arrange(&["count".into(), "NAME".into()], Some("-count"))
            .unwrap();
        assert_eq!(
            t.columns.iter().map(|c| c.name).collect::<Vec<_>>(),
            ["COUNT", "NAME"]
        );
        assert_eq!(t.rows[0][1].exact, "orders");
        assert_eq!(t.rows[1][0].exact, "7");
        // Numbers sort numerically: 7 < 1204332 although "7" > "1204332" as text.
        let mut t = sample();
        t.arrange(&[], Some("count")).unwrap();
        assert_eq!(t.rows[0][1].exact, "7");
        assert_eq!(t.columns.len(), 3);
    }

    #[test]
    fn unknown_column_lists_valid_ones() {
        let e = sample().arrange(&["bogus".into()], None).unwrap_err();
        assert!(e.contains("unknown column \"bogus\""), "{e}");
        assert!(e.contains("valid columns: name, count, note"), "{e}");
        assert!(sample().arrange(&[], Some("-nope")).is_err());
    }

    #[test]
    fn selected_wide_column_is_shown() {
        let mut t = Table::new(vec![Column::left("A"), Column::left("B").wide_only()]);
        t.row(vec!["1".into(), "2".into()]);
        t.arrange(&["b".into()], None).unwrap();
        assert!(!t.columns[0].wide_only);
    }
}
