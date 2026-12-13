//! Schemas: subject list (type, latest version, id, references; filter, contexts),
//! subject detail (versions, highlighted schema, unified or side-by-side diff,
//! references, compatibility and mode), jump from a record's schema chip.

use std::collections::HashMap;

use similar::{ChangeTag, TextDiff};

use super::widgets::*;
use super::*;
use crate::model::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum FormatFilter {
    All,
    Avro,
    Protobuf,
    Json,
}

impl FormatFilter {
    fn matches(self, f: &str) -> bool {
        match self {
            FormatFilter::All => true,
            FormatFilter::Avro => f == "avro",
            FormatFilter::Protobuf => f == "protobuf",
            FormatFilter::Json => f == "json",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SubjectSort {
    Name,
    Format,
    Version,
    Id,
    Refs,
}

pub struct SchemasState {
    pub snapshot: Option<SubjectsSnapshot>,
    pub loading: bool,
    pub error: Option<Failure>,
    pub infos: HashMap<String, SubjectInfo>,
    /// Assigned before dispatch and shared with enrichment of that snapshot.
    pub req: u64,
    pub filter: Entity<TextInput>,
    pub fmt: FormatFilter,
    pub context: Option<String>,
    pub sort: SubjectSort,
    pub desc: bool,
    pub view: Vec<(u32, Vec<usize>)>,
    pub sel: usize,
    pub sel_name: Option<String>,
    pub scroll: UniformListScrollHandle,
    pub counts: [usize; 4],
    pub received: Option<Instant>,
}

impl SchemasState {
    pub fn new(filter: Entity<TextInput>, context: Option<String>) -> Self {
        Self {
            snapshot: None,
            loading: false,
            error: None,
            infos: HashMap::new(),
            req: 0,
            filter,
            fmt: FormatFilter::All,
            context,
            sort: SubjectSort::Name,
            desc: false,
            view: Vec::new(),
            sel: 0,
            sel_name: None,
            scroll: UniformListScrollHandle::new(),
            counts: [0; 4],
            received: None,
        }
    }

    pub fn name_at(&self, vi: usize) -> Option<&str> {
        let (i, _) = self.view.get(vi)?;
        self.snapshot
            .as_ref()?
            .subjects
            .get(*i as usize)
            .map(String::as_str)
    }

    pub fn rebuild(&mut self, query: &str) {
        let Some(snap) = &self.snapshot else {
            self.view.clear();
            return;
        };
        let q = query.trim();
        let infos = &self.infos;
        self.counts = [snap.subjects.len(), 0, 0, 0];
        for n in &snap.subjects {
            match infos.get(n).map(|i| i.format.as_str()) {
                Some("avro") => self.counts[1] += 1,
                Some("protobuf") => self.counts[2] += 1,
                Some("json") => self.counts[3] += 1,
                _ => {}
            }
        }
        let fmt = self.fmt;
        let mut v: Vec<(i32, u32, Vec<usize>)> = snap
            .subjects
            .iter()
            .enumerate()
            .filter(|(_, n)| {
                fmt == FormatFilter::All || infos.get(*n).is_some_and(|i| fmt.matches(&i.format))
            })
            .filter_map(|(i, n)| fuzzy(q, n).map(|(s, p)| (s, i as u32, p)))
            .collect();
        let names = &snap.subjects;
        let (sort, desc) = (self.sort, self.desc);
        if !q.is_empty() && sort == SubjectSort::Name && !desc {
            v.sort_by(|a, b| {
                b.0.cmp(&a.0)
                    .then(names[a.1 as usize].cmp(&names[b.1 as usize]))
            });
        } else {
            v.sort_by(|a, b| {
                let (x, y) = (&names[a.1 as usize], &names[b.1 as usize]);
                let (ix, iy) = (infos.get(x), infos.get(y));
                let o = match sort {
                    SubjectSort::Name => x.cmp(y),
                    SubjectSort::Format => ix
                        .map(|i| &i.format)
                        .cmp(&iy.map(|i| &i.format))
                        .then(x.cmp(y)),
                    SubjectSort::Version => ix
                        .map(|i| i.latest)
                        .cmp(&iy.map(|i| i.latest))
                        .then(x.cmp(y)),
                    SubjectSort::Id => ix.map(|i| i.id).cmp(&iy.map(|i| i.id)).then(x.cmp(y)),
                    SubjectSort::Refs => ix
                        .map(|i| i.references)
                        .cmp(&iy.map(|i| i.references))
                        .then(x.cmp(y)),
                };
                if desc { o.reverse() } else { o }
            });
        }
        self.view = v.into_iter().map(|(_, i, p)| (i, p)).collect();
        self.sel = self
            .sel_name
            .as_ref()
            .and_then(|n| self.view.iter().position(|(i, _)| &names[*i as usize] == n))
            .unwrap_or_else(|| self.sel.min(self.view.len().saturating_sub(1)));
        self.sel_name = self
            .view
            .get(self.sel)
            .map(|(i, _)| names[*i as usize].clone());
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum SchemaMode {
    Schema,
    Contract,
    Unified,
    Split,
}

impl SchemaMode {
    fn diff(self) -> bool {
        matches!(self, Self::Unified | Self::Split)
    }
}

#[derive(Clone)]
pub struct Cell {
    /// Line number; 0 on a wrapped continuation.
    pub no: usize,
    pub text: String,
    pub spans: Vec<(Range<usize>, Tok)>,
    pub tag: ChangeTag,
    /// Changed character ranges inside a replaced line (intra-line highlight).
    pub emph: Vec<Range<usize>>,
    /// A separator row standing for `text` hidden unchanged lines.
    pub fold: bool,
}

/// Unchanged lines shown around each change in the hunk view.
const CONTEXT: usize = 3;

const VERSIONS_W: f32 = 250.;
const LINE_NUMBER_W: f32 = 46.;
const CHANGE_MARK_W: f32 = 14.;

#[derive(Default)]
struct CodeLayout {
    width: gpui::Pixels,
    wrapper: Option<gpui::LineWrapperHandle>,
}

/// Structural form for display and diffs (like `kaf schema diff`): Avro and JSON
/// schemas pretty-printed so a minified one-line schema becomes line-diffable;
/// Protobuf is already text.
pub fn pretty(format: &str, text: &str) -> String {
    if format == "protobuf" {
        return text.to_string();
    }
    match serde_json::from_str::<serde_json::Value>(text) {
        Ok(v) => serde_json::to_string_pretty(&v).unwrap_or_else(|_| text.to_string()),
        Err(_) => text.to_string(),
    }
}

impl CodeLayout {
    /// Keep a uniform row height, but wrap by glyph width (including fallback
    /// fonts), not character count. GPUI gives us byte offsets into the original
    /// line so token and replacement ranges can be clipped without losing text.
    fn breaks(&mut self, text: &str, split: bool) -> Vec<usize> {
        if let Some(wrapper) = &mut self.wrapper {
            let pane = if split { self.width / 2. } else { self.width };
            // Leave room for the divider and pixel snapping at fractional scale.
            let available = (pane - px(LINE_NUMBER_W + CHANGE_MARK_W + 3.)).max(px(1.));
            wrapper
                .wrap_line(
                    &[gpui::LineFragment::text(text)],
                    available,
                    gpui::IndentAdjustment::NoIndent,
                )
                .map(|b| b.ix)
                .collect()
        } else {
            // Bound row lengths before the first window layout.
            text.char_indices()
                .step_by(170)
                .skip(1)
                .map(|(i, _)| i)
                .collect()
        }
    }

    fn wrap(&mut self, c: &Cell, split: bool) -> Vec<Cell> {
        let breaks = self.breaks(&c.text, split);
        if breaks.is_empty() {
            return vec![c.clone()];
        }
        let mut out = Vec::with_capacity(breaks.len() + 1);
        // Both lexing and intra_line emit ordered, disjoint ranges. Advance
        // each slice once, retaining a token that continues on the next row.
        let mut spans = c.spans.as_slice();
        let mut emph = c.emph.as_slice();
        let mut s = 0;
        for e in breaks.into_iter().chain(std::iter::once(c.text.len())) {
            while spans.first().is_some_and(|(r, _)| r.end <= s) {
                spans = &spans[1..];
            }
            while emph.first().is_some_and(|r| r.end <= s) {
                emph = &emph[1..];
            }
            let clip = |r: &Range<usize>| r.start.saturating_sub(s)..r.end.min(e) - s;
            out.push(Cell {
                no: if s == 0 { c.no } else { 0 },
                text: c.text[s..e].to_string(),
                spans: spans
                    .iter()
                    .take_while(|(r, _)| r.start < e)
                    .map(|(r, t)| (clip(r), *t))
                    .collect(),
                tag: c.tag,
                emph: emph.iter().take_while(|r| r.start < e).map(clip).collect(),
                fold: false,
            });
            s = e;
        }
        out
    }

    fn lines(&mut self, format: &str, text: &str) -> Vec<Cell> {
        text.lines()
            .enumerate()
            .flat_map(|(i, l)| {
                self.wrap(
                    &Cell {
                        no: i + 1,
                        text: l.to_string(),
                        spans: schema_spans(format, l),
                        tag: ChangeTag::Equal,
                        emph: Vec::new(),
                        fold: false,
                    },
                    false,
                )
            })
            .collect()
    }
}

/// Character-level changes between two lines, as byte ranges in each.
fn intra_line(old: &str, new: &str) -> (Vec<Range<usize>>, Vec<Range<usize>>) {
    let diff = TextDiff::from_chars(old, new);
    let (mut o, mut n) = (0usize, 0usize);
    let (mut dr, mut ir): (Vec<Range<usize>>, Vec<Range<usize>>) = (Vec::new(), Vec::new());
    let push = |v: &mut Vec<Range<usize>>, a: usize, b: usize| match v.last_mut() {
        Some(l) if l.end == a => l.end = b,
        _ => v.push(a..b),
    };
    for ch in diff.iter_all_changes() {
        let len = ch.value().len();
        match ch.tag() {
            ChangeTag::Equal => {
                o += len;
                n += len;
            }
            ChangeTag::Delete => {
                push(&mut dr, o, o + len);
                o += len;
            }
            ChangeTag::Insert => {
                push(&mut ir, n, n + len);
                n += len;
            }
        }
    }
    (dr, ir)
}

/// Wrapped imports keep the exact registry target. Incoming IDs and error
/// details scroll with the other lines but are never links.
struct ReferenceRow {
    target: Option<usize>,
    continuation: bool,
    text: String,
}

#[derive(Default)]
struct ReferenceList {
    rows: Vec<ReferenceRow>,
    selected: Option<usize>,
    scroll: UniformListScrollHandle,
}

impl ReferenceList {
    fn new(layout: &mut CodeLayout, writer: &SchemaVersion) -> Self {
        let mut list = Self::default();
        for (i, (name, subject, version)) in writer.references.iter().enumerate() {
            list.append_line(layout, Some(i), &format!("{name} → {subject} v{version}"));
        }
        if let ReverseReferences::Loaded(result) = &writer.referenced_by {
            list.append_incoming(layout, result);
        }
        list
    }

    fn append_line(&mut self, layout: &mut CodeLayout, target: Option<usize>, text: &str) {
        let label = text.replace(['\n', '\r'], " ");
        let mut start = 0;
        for end in layout
            .breaks(&label, false)
            .into_iter()
            .chain(std::iter::once(label.len()))
        {
            self.rows.push(ReferenceRow {
                target,
                continuation: start > 0,
                text: label[start..end].to_owned(),
            });
            start = end;
        }
    }

    fn append_incoming(&mut self, layout: &mut CodeLayout, result: &Result<Vec<i32>, Failure>) {
        match result {
            Ok(ids) => self.rows.extend(ids.iter().map(|id| ReferenceRow {
                target: None,
                continuation: false,
                text: format!("Referenced by schema #{id}"),
            })),
            Err(failure) => {
                // Keep the registry's sanitized explanation and recovery steps
                // in the same bounded, keyboard-scrollable pane as the IDs.
                self.append_line(layout, None, &failure.message);
                for hint in &failure.hints {
                    self.append_line(layout, None, hint);
                }
                self.append_line(layout, None, "Press R to refresh.");
            }
        }
    }

    fn render_row(&self, row: usize, t: &Theme, cx: &mut Context<KafApp>) -> Option<AnyElement> {
        let item = self.rows.get(row)?;
        let selected = self.selected == Some(row);
        let number = if item.continuation {
            "↳".into()
        } else {
            item.target
                .map_or_else(String::new, |i| (i + 1).to_string())
        };
        Some(
            div()
                .id(("ref", row))
                .role(Role::ListItem)
                .aria_selected(selected)
                .debug_selector(|| {
                    if selected {
                        "selected-reference".into()
                    } else {
                        format!("ref-{row}")
                    }
                })
                .w_full()
                .h(px(CODE_LINE_H))
                .flex()
                .items_center()
                .text_size(px(size::SM))
                .font_family(MONO_FONT)
                .text_color(t.text_muted)
                .when(selected, |el| el.bg(t.selection))
                .when_some(item.target, |el, i| {
                    el.cursor_pointer()
                        .when(!selected, |el| el.hover(|s| s.bg(t.hover)))
                        .text_color(t.accent)
                        .on_click(cx.listener(move |this, _: &ClickEvent, w, cx| {
                            this.follow_reference(i, w, cx)
                        }))
                })
                .child(
                    div()
                        .flex_none()
                        .w(px(LINE_NUMBER_W + CHANGE_MARK_W))
                        .pr_2()
                        .text_right()
                        .text_color(t.text_faint)
                        .child(number),
                )
                .child(
                    div()
                        .flex_none()
                        .whitespace_nowrap()
                        .debug_selector(|| format!("ref:{}", item.text))
                        .child(item.text.clone()),
                )
                .into_any_element(),
        )
    }
}

pub struct SubjectState {
    pub name: String,
    pub req: u64,
    pub detail: Option<SubjectDetail>,
    pub loading: bool,
    pub error: Option<Failure>,
    /// Index into detail.versions.
    pub sel: usize,
    pub want_version: Option<i32>,
    pub compare_latest: bool,
    pub mode: SchemaMode,
    pub show_deleted: bool,
    pub scroll: UniformListScrollHandle,
    layout: CodeLayout,
    refs: ReferenceList,
    pub schema_lines: Vec<Cell>,
    contract_lines: Vec<Cell>,
    /// What the diff views show: hunks with context, or everything with `diff_full`.
    pub unified: Vec<Cell>,
    pub split: Vec<(Option<Cell>, Option<Cell>)>,
    /// Unwrapped source lines: resizing must not rerun the diff or cut a
    /// context line in half when calculating the fold mask.
    unified_full: Vec<Cell>,
    split_full: Vec<(Option<Cell>, Option<Cell>)>,
    pub diff_full: bool,
    /// Rows (of the current diff mode) where a change block starts, and the one in view.
    pub change_starts: Vec<usize>,
    pub cur_change: usize,
    pub diff_note: Option<String>,
}

impl SubjectState {
    pub fn new(name: String, want_version: Option<i32>) -> Self {
        Self {
            name,
            req: 0,
            detail: None,
            loading: true,
            error: None,
            sel: 0,
            want_version,
            compare_latest: false,
            mode: SchemaMode::Schema,
            show_deleted: false,
            scroll: UniformListScrollHandle::new(),
            layout: CodeLayout::default(),
            refs: ReferenceList::default(),
            schema_lines: Vec::new(),
            contract_lines: Vec::new(),
            unified: Vec::new(),
            split: Vec::new(),
            unified_full: Vec::new(),
            split_full: Vec::new(),
            diff_full: false,
            change_starts: Vec::new(),
            cur_change: 0,
            diff_note: None,
        }
    }

    pub fn version(&self) -> Option<&SchemaVersion> {
        self.detail.as_ref()?.versions.get(self.sel)
    }

    fn empty_versions(&self) -> (&'static str, &'static str) {
        if self.show_deleted {
            (
                "No versions were found, including soft-deleted versions.",
                "Check the subject and context. Versions may have been permanently deleted.",
            )
        } else {
            (
                "This subject has no active versions.",
                "Turn on Show deleted to see soft-deleted versions.",
            )
        }
    }

    fn lines(&self) -> &[Cell] {
        if self.mode == SchemaMode::Contract {
            &self.contract_lines
        } else {
            &self.schema_lines
        }
    }

    fn resize_content(&mut self, window: &Window, cx: &App) {
        // Both sidebars are fixed-width, non-shrinking siblings of the list.
        let width = window.viewport_size().width - px(SIDEBAR_W + VERSIONS_W);
        if self.layout.width == width && self.layout.wrapper.is_some() {
            return;
        }
        self.layout.width = width;
        self.layout.wrapper.get_or_insert_with(|| {
            cx.text_system()
                .line_wrapper(gpui::font(MONO_FONT), px(size::SM))
        });
        if let Some(d) = self.detail.as_ref()
            && let Some(cur) = d.versions.get(self.sel)
        {
            self.refs = ReferenceList::new(&mut self.layout, cur);
            let text = pretty(&cur.format, &cur.schema);
            self.schema_lines = self.layout.lines(&cur.format, &text);
            self.contract_lines = self.layout.lines("json", &cur.contract);
            self.reflow_diff();
        }
    }

    pub(super) fn step_reference(&mut self, direction: isize) {
        let n = self.refs.rows.len() as isize;
        if n == 0 {
            return;
        }
        let current = self
            .refs
            .selected
            .map_or(if direction > 0 { -1 } else { 0 }, |i| i as isize);
        let next = (current + direction).rem_euclid(n) as usize;
        self.refs.selected = Some(next);
        self.refs
            .scroll
            .scroll_to_item(next, ScrollStrategy::Nearest);
    }

    fn set_mode(&mut self, mode: SchemaMode) {
        self.mode = mode;
        self.cur_change = 0;
        self.refresh_change_starts();
        self.scroll.scroll_to_item_strict(0, ScrollStrategy::Top);
        if mode.diff() {
            self.scroll_to_change();
        }
    }

    /// Overlap a line, even in a short viewport with a wrapped toolbar. The
    /// handle tracks pointer scrolling too; don't maintain a second cursor.
    pub(super) fn page_content(&self, direction: isize) {
        let base = self.scroll.0.borrow().base_handle.clone();
        let top = (-base.offset().y / px(CODE_LINE_H)).floor() as usize;
        let rows = (base.bounds().size.height / px(CODE_LINE_H)).floor() as isize;
        let target = top.saturating_add_signed(direction * (rows - 1).max(1));
        self.scroll
            .scroll_to_item_strict(target, ScrollStrategy::Top);
    }

    pub(super) fn cycle_mode(&mut self) {
        self.set_mode(match self.mode {
            SchemaMode::Schema => SchemaMode::Contract,
            SchemaMode::Contract => SchemaMode::Unified,
            SchemaMode::Unified => SchemaMode::Split,
            SchemaMode::Split => SchemaMode::Schema,
        });
    }

    pub(super) fn toggle_contract(&mut self) {
        self.set_mode(if self.mode == SchemaMode::Contract {
            SchemaMode::Schema
        } else {
            SchemaMode::Contract
        });
    }

    pub(super) fn set_baseline(&mut self, latest: bool) {
        if self.mode.diff() {
            self.compare_latest = latest;
            self.recompute();
        }
    }

    pub(super) fn toggle_diff_lines(&mut self) {
        if self.mode.diff() {
            self.diff_full = !self.diff_full;
            self.apply_diff_view();
        }
    }

    pub fn apply(&mut self, d: SubjectDetail) {
        if let Some(want) = self.want_version
            && !d.versions.iter().any(|v| v.version == want)
        {
            // Never substitute latest for a specific writer version.
            self.detail = None;
            self.error = Some(Failure::error(
                format!(
                    "{} v{want} was not found. It may have been deleted.",
                    self.name
                ),
                vec![if self.show_deleted {
                    "Go back to Schemas and open the subject to browse its versions.".into()
                } else {
                    "Try Show deleted to include soft-deleted versions.".into()
                }],
            ));
            return;
        }
        let keep = self.version().map(|v| v.version);
        let want = self.want_version.take().or(keep);
        self.sel = want
            .and_then(|w| d.versions.iter().position(|v| v.version == w))
            .unwrap_or_else(|| d.versions.len().saturating_sub(1));
        self.detail = Some(d);
        self.recompute();
    }

    /// Rebuilds the highlighted lines and the diff for the selected version.
    pub fn recompute(&mut self) {
        let Some(d) = &self.detail else { return };
        let cur = d.versions.get(self.sel).cloned();
        let base = if self.compare_latest {
            d.versions
                .last()
                .filter(|_| self.sel + 1 < d.versions.len())
                .cloned()
        } else {
            d.previous(self.sel).cloned()
        };
        self.unified_full.clear();
        self.split_full.clear();
        self.unified.clear();
        self.split.clear();
        self.change_starts.clear();
        self.diff_note = None;
        self.scroll.scroll_to_item_strict(0, ScrollStrategy::Top);
        let Some(cur) = cur else {
            self.refs = ReferenceList::default();
            self.schema_lines.clear();
            self.contract_lines.clear();
            return;
        };
        self.refs = ReferenceList::new(&mut self.layout, &cur);
        let cur_text = pretty(&cur.format, &cur.schema);
        self.schema_lines = self.layout.lines(&cur.format, &cur_text);
        self.contract_lines = self.layout.lines("json", &cur.contract);
        let Some(other) = base else {
            self.diff_note = Some(if self.compare_latest {
                "This is the latest version.".into()
            } else if cur.version == 1 {
                "This is the first version; there is nothing to compare with.".into()
            } else {
                "No earlier version is visible to compare with.".into()
            });
            return;
        };
        // Always diff older -> newer, whichever of the two is selected.
        let (old, new) = if other.version > cur.version {
            (cur.clone(), other)
        } else {
            (other, cur.clone())
        };
        let (old_text, new_text) = (
            pretty(&old.format, &old.schema),
            pretty(&new.format, &new.schema),
        );
        let diff = TextDiff::from_lines(&old_text, &new_text);
        let (mut on, mut nn) = (0usize, 0usize);
        let mk = |no: usize, text: String, format: &str, tag: ChangeTag| {
            let spans = schema_spans(format, &text);
            Cell {
                no,
                text,
                spans,
                tag,
                emph: Vec::new(),
                fold: false,
            }
        };
        for op in diff.ops() {
            let mut dels: Vec<Cell> = Vec::new();
            let mut ins: Vec<Cell> = Vec::new();
            for ch in diff.iter_changes(op) {
                let text = ch.value().trim_end_matches('\n').to_string();
                match ch.tag() {
                    ChangeTag::Equal => {
                        on += 1;
                        nn += 1;
                        let c = mk(nn, text, &new.format, ChangeTag::Equal);
                        self.split_full.push((
                            Some(Cell {
                                no: on,
                                ..c.clone()
                            }),
                            Some(c.clone()),
                        ));
                        self.unified_full.push(c);
                    }
                    ChangeTag::Delete => {
                        on += 1;
                        dels.push(mk(on, text, &old.format, ChangeTag::Delete));
                    }
                    ChangeTag::Insert => {
                        nn += 1;
                        ins.push(mk(nn, text, &new.format, ChangeTag::Insert));
                    }
                }
            }
            // Pair replaced lines for intra-line highlights.
            for (d, i) in dels.iter_mut().zip(ins.iter_mut()) {
                let (dr, ir) = intra_line(&d.text, &i.text);
                d.emph = dr;
                i.emph = ir;
            }
            for k in 0..dels.len().max(ins.len()) {
                self.split_full
                    .push((dels.get(k).cloned(), ins.get(k).cloned()));
            }
            self.unified_full.extend(dels);
            self.unified_full.extend(ins);
        }
        if diff.ratio() >= 1.0 {
            self.diff_note = Some(format!(
                "v{} and v{} have identical schemas.",
                old.version, new.version
            ));
        }
        self.apply_diff_view();
    }

    /// Builds what the diff views show (hunks with context unless `diff_full`), the
    /// change positions, and puts the first change in view.
    pub fn apply_diff_view(&mut self) {
        self.cur_change = 0;
        self.reflow_diff();
        if self.mode.diff() {
            self.scroll_to_change();
        }
    }

    fn reflow_diff(&mut self) {
        let fold = |n: usize| Cell {
            no: 0,
            text: format!("⋯ {n} unchanged line{}", if n == 1 { "" } else { "s" }),
            spans: Vec::new(),
            tag: ChangeTag::Equal,
            emph: Vec::new(),
            fold: true,
        };
        let full = self.diff_full;
        let keep_mask = |changed: &[bool]| -> Vec<bool> {
            let mut keep = vec![full; changed.len()];
            if !full {
                for (i, c) in changed.iter().enumerate() {
                    if *c {
                        for k in keep
                            .iter_mut()
                            .take((i + CONTEXT + 1).min(changed.len()))
                            .skip(i.saturating_sub(CONTEXT))
                        {
                            *k = true;
                        }
                    }
                }
            }
            keep
        };
        let ch_u: Vec<bool> = self
            .unified_full
            .iter()
            .map(|c| c.tag != ChangeTag::Equal)
            .collect();
        let ku = keep_mask(&ch_u);
        let mut unified = Vec::new();
        let mut hidden = 0;
        for (c, k) in self.unified_full.iter().zip(&ku) {
            if *k {
                if hidden > 0 {
                    unified.push(fold(hidden));
                    hidden = 0;
                }
                unified.extend(self.layout.wrap(c, false));
            } else {
                hidden += 1;
            }
        }
        if hidden > 0 {
            unified.push(fold(hidden));
        }
        let ch_s: Vec<bool> = self
            .split_full
            .iter()
            .map(|(l, r)| {
                l.as_ref().is_some_and(|c| c.tag != ChangeTag::Equal)
                    || r.as_ref().is_some_and(|c| c.tag != ChangeTag::Equal)
            })
            .collect();
        let ks = keep_mask(&ch_s);
        let mut split = Vec::new();
        hidden = 0;
        for (p, k) in self.split_full.iter().zip(&ks) {
            if *k {
                if hidden > 0 {
                    split.push((Some(fold(hidden)), Some(fold(hidden))));
                    hidden = 0;
                }
                // Align source lines, padding the shorter side of a wrapped pair.
                let mut left =
                    p.0.as_ref()
                        .map(|c| self.layout.wrap(c, true))
                        .unwrap_or_default()
                        .into_iter();
                let mut right =
                    p.1.as_ref()
                        .map(|c| self.layout.wrap(c, true))
                        .unwrap_or_default()
                        .into_iter();
                for _ in 0..left.len().max(right.len()) {
                    split.push((left.next(), right.next()));
                }
            } else {
                hidden += 1;
            }
        }
        if hidden > 0 {
            split.push((Some(fold(hidden)), Some(fold(hidden))));
        }
        self.unified = unified;
        self.split = split;
        self.refresh_change_starts();
    }

    /// Row indexes where a change block starts in the diff mode being shown.
    pub fn refresh_change_starts(&mut self) {
        let flags: Vec<bool> = if self.mode == SchemaMode::Split {
            self.split
                .iter()
                .map(|(l, r)| {
                    l.as_ref().is_some_and(|c| c.tag != ChangeTag::Equal)
                        || r.as_ref().is_some_and(|c| c.tag != ChangeTag::Equal)
                })
                .collect()
        } else {
            self.unified
                .iter()
                .map(|c| c.tag != ChangeTag::Equal)
                .collect()
        };
        self.change_starts = flags
            .iter()
            .enumerate()
            .filter(|(i, c)| **c && (*i == 0 || !flags[*i - 1]))
            .map(|(i, _)| i)
            .collect();
        self.cur_change = self
            .cur_change
            .min(self.change_starts.len().saturating_sub(1));
    }

    pub fn scroll_to_change(&self) {
        if let Some(i) = self.change_starts.get(self.cur_change) {
            self.scroll
                .scroll_to_item_strict(i.saturating_sub(2), ScrollStrategy::Top);
        }
    }

    /// Next (+1) or previous (-1) change block, wrapping around.
    pub fn goto_change(&mut self, delta: isize) {
        let n = self.change_starts.len() as isize;
        if n == 0 {
            return;
        }
        self.cur_change = (self.cur_change as isize + delta).rem_euclid(n) as usize;
        self.scroll_to_change();
    }
}

// ---- syntax highlighting of schemas -------------------------------------------

const PROTO_KEYWORDS: &[&str] = &[
    "syntax",
    "package",
    "import",
    "option",
    "message",
    "enum",
    "service",
    "rpc",
    "returns",
    "repeated",
    "optional",
    "required",
    "oneof",
    "map",
    "reserved",
    "extend",
    "stream",
    "public",
    "weak",
    "extensions",
    "to",
    "max",
];
const PROTO_TYPES: &[&str] = &[
    "double", "float", "int32", "int64", "uint32", "uint64", "sint32", "sint64", "fixed32",
    "fixed64", "sfixed32", "sfixed64", "bool", "string", "bytes",
];

pub fn schema_spans(format: &str, line: &str) -> Vec<(Range<usize>, Tok)> {
    if format != "protobuf" {
        return json::highlight(line);
    }
    let b = line.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if c == b'/' && b.get(i + 1) == Some(&b'/') {
            out.push((i..b.len(), Tok::Null));
            break;
        } else if c == b'"' {
            let s = i;
            i += 1;
            while i < b.len() && b[i] != b'"' {
                i += 1;
            }
            i = (i + 1).min(b.len());
            out.push((s..i, Tok::Str));
        } else if c.is_ascii_digit() {
            let s = i;
            while i < b.len() && (b[i].is_ascii_digit() || b[i] == b'.') {
                i += 1;
            }
            out.push((s..i, Tok::Num));
        } else if c.is_ascii_alphabetic() || c == b'_' {
            let s = i;
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_' || b[i] == b'.') {
                i += 1;
            }
            let w = &line[s..i];
            if PROTO_KEYWORDS.contains(&w) {
                out.push((s..i, Tok::Bool));
            } else if PROTO_TYPES.contains(&w) {
                out.push((s..i, Tok::Key));
            } else if w.chars().next().is_some_and(char::is_uppercase) {
                out.push((s..i, Tok::Str));
            }
        } else {
            if matches!(
                c,
                b'{' | b'}' | b'[' | b']' | b'=' | b';' | b'<' | b'>' | b','
            ) {
                out.push((i..i + 1, Tok::Punct));
            }
            i += 1;
        }
    }
    out
}

// ---- KafApp: data flow ------------------------------------------------------------

impl KafApp {
    /// Next (+1) / previous (-1) change in the diff views (`n` / `p`).
    pub(super) fn step_change(&mut self, delta: isize, cx: &mut Context<Self>) {
        if self.view == View::Subject
            && let Some(s) = self.subject.as_mut()
            && s.mode.diff()
        {
            s.goto_change(delta);
            cx.notify();
        }
    }

    pub(super) fn cycle_context(&mut self, cx: &mut Context<Self>) {
        if self.view != View::Schemas {
            return;
        }
        let Some(s) = &self.schemas.snapshot else {
            if self.schemas.context.is_some() && self.schemas.error.is_some() {
                self.switch_context(None, cx);
            }
            return;
        };
        let next = match &self.schemas.context {
            None => s.contexts.first(),
            Some(active) => s
                .contexts
                .iter()
                .position(|c| c == active)
                .and_then(|i| s.contexts.get(i + 1)),
        };
        self.switch_context(next.cloned(), cx);
    }

    fn switch_context(&mut self, context: Option<String>, cx: &mut Context<Self>) {
        self.schemas.context = context;
        self.schemas.snapshot = None;
        self.schemas.error = None;
        self.schemas.received = None;
        self.schemas.infos.clear();
        self.schemas.view.clear();
        self.schemas.counts = [0; 4];
        self.schemas.sel = 0;
        self.schemas.sel_name = None;
        self.schemas.scroll = UniformListScrollHandle::new();
        self.request_subjects();
        cx.notify();
    }

    pub(super) fn update_subject(
        &mut self,
        cx: &mut Context<Self>,
        update: impl FnOnce(&mut SubjectState),
    ) {
        if self.view == View::Subject
            && let Some(s) = self.subject.as_mut()
            && s.detail.is_some()
        {
            update(s);
            cx.notify();
        }
    }

    // Unlike the diff controls, history must also work before the first
    // successful detail response, e.g. for a deleted writer opened by a chip.
    pub(super) fn toggle_schema_history(&mut self, cx: &mut Context<Self>) {
        if self.view == View::Subject
            && let Some(s) = self.subject.as_mut()
        {
            s.show_deleted = !s.show_deleted;
            self.request_subject();
            cx.notify();
        }
    }

    pub(super) fn request_subjects(&mut self) {
        // Allocate on dispatch, not completion: a refresh also invalidates
        // enrichment already in flight, even if the new list later fails.
        self.next_req += 1;
        self.schemas.req = self.next_req;
        self.schemas.loading = true;
        let _ = self.tx.send(Cmd::ListSubjects(
            self.cluster,
            self.schemas.req,
            self.schemas.context.clone(),
        ));
    }

    pub(super) fn show_schemas(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.leave_messages();
        self.subject = None;
        self.view = View::Schemas;
        if self.schemas.snapshot.is_none() && !self.schemas.loading {
            self.request_subjects();
        }
        window.focus(&self.browse_focus, cx);
        cx.notify();
    }

    pub(super) fn open_subject(
        &mut self,
        name: &str,
        version: Option<i32>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.leave_messages();
        let mut subject = SubjectState::new(name.to_string(), version);
        subject.resize_content(window, cx);
        self.subject = Some(subject);
        self.view = View::Subject;
        if self.schemas.snapshot.is_none() && !self.schemas.loading {
            self.request_subjects();
        }
        self.request_subject();
        window.focus(&self.browse_focus, cx);
        cx.notify();
    }

    pub(super) fn request_subject(&mut self) {
        let Some(s) = self.subject.as_mut() else {
            return;
        };
        self.next_req += 1;
        s.req = self.next_req;
        s.loading = true;
        let _ = self.tx.send(Cmd::SubjectDetail(
            self.cluster,
            s.req,
            s.name.clone(),
            s.show_deleted,
            s.want_version.or_else(|| s.version().map(|v| v.version)),
        ));
    }

    pub(super) fn on_subjects(
        &mut self,
        cluster: usize,
        req: u64,
        context: Option<String>,
        result: Result<SubjectsSnapshot, Failure>,
        cx: &mut Context<Self>,
    ) {
        if cluster != self.cluster
            || context != self.schemas.context
            || req != self.schemas.req
            || !self.schemas.loading
        {
            return;
        }
        self.schemas.loading = false;
        self.schemas.received = Some(Instant::now());
        match result {
            Ok(snap) => {
                self.schemas.error = None;
                self.schemas.infos.clear();
                let names = snap.subjects.clone();
                self.schemas.snapshot = Some(snap);
                let q = self.schemas.filter.read(cx).text().to_string();
                self.schemas.rebuild(&q);
                let _ = self.tx.send(Cmd::EnrichSubjects(cluster, names, req));
            }
            Err(f) => {
                self.schemas.error = Some(f);
            }
        }
    }

    pub(super) fn on_subject_infos(
        &mut self,
        cluster: usize,
        generation: u64,
        infos: Vec<(String, SubjectInfo)>,
        cx: &mut Context<Self>,
    ) {
        if cluster != self.cluster || generation != self.schemas.req {
            return;
        }
        self.schemas.infos.extend(infos);
        let q = self.schemas.filter.read(cx).text().to_string();
        if self.schemas.fmt != FormatFilter::All || !matches!(self.schemas.sort, SubjectSort::Name)
        {
            self.schemas.rebuild(&q);
        } else {
            // Cheap path: counts only.
            let infos = &self.schemas.infos;
            let mut c = [self.schemas.counts[0], 0, 0, 0];
            for i in infos.values() {
                match i.format.as_str() {
                    "avro" => c[1] += 1,
                    "protobuf" => c[2] += 1,
                    "json" => c[3] += 1,
                    _ => {}
                }
            }
            self.schemas.counts = c;
        }
    }

    pub(super) fn on_subject_detail(
        &mut self,
        cluster: usize,
        req: u64,
        name: String,
        result: Result<SubjectDetail, Failure>,
    ) {
        if cluster != self.cluster || self.view != View::Subject {
            return;
        }
        let Some(s) = self
            .subject
            .as_mut()
            .filter(|s| s.name == name && s.req == req && s.loading)
        else {
            return;
        };
        s.loading = false;
        match result {
            Ok(d) => {
                s.error = None;
                s.apply(d);
                // The user may have moved during a refresh, or the selected
                // writer may have disappeared from the new history.
                self.request_referenced_by();
            }
            Err(f) => s.error = Some(f),
        }
    }

    fn request_referenced_by(&mut self) {
        let Some(s) = &mut self.subject else { return };
        let Some(v) = s.detail.as_mut().and_then(|d| d.versions.get_mut(s.sel)) else {
            return;
        };
        if v.referenced_by != ReverseReferences::Unrequested {
            return;
        }
        self.next_req += 1;
        v.referenced_by = ReverseReferences::Loading(self.next_req);
        let _ = self.tx.send(Cmd::ReferencedBy(
            self.cluster,
            self.next_req,
            s.name.clone(),
            v.version,
        ));
    }

    pub(super) fn on_referenced_by(
        &mut self,
        cluster: usize,
        req: u64,
        name: String,
        version: i32,
        result: Result<Vec<i32>, Failure>,
    ) {
        if cluster != self.cluster || self.view != View::Subject {
            return;
        }
        let Some(s) = self.subject.as_mut().filter(|s| s.name == name) else {
            return;
        };
        let Some(d) = &mut s.detail else { return };
        // Request IDs belong to this snapshot. Cache late replies for other
        // versions, but never let a previous snapshot populate a new one.
        let Some((i, writer)) = d.versions.iter_mut().enumerate().find(|(_, v)| {
            v.version == version && v.referenced_by == ReverseReferences::Loading(req)
        }) else {
            return;
        };
        if i == s.sel {
            // Preserve text scroll and the selected outgoing reference.
            s.refs.append_incoming(&mut s.layout, &result);
        }
        writer.referenced_by = ReverseReferences::Loaded(result);
    }

    pub(super) fn schemas_move(&mut self, delta: isize) {
        match self.view {
            View::Schemas => {
                let g = &mut self.schemas;
                if g.view.is_empty() {
                    return;
                }
                let n = g.view.len() as isize;
                g.sel = (g.sel as isize + delta).clamp(0, n - 1) as usize;
                g.sel_name = g.name_at(g.sel).map(str::to_string);
                g.scroll.scroll_to_item(g.sel, ScrollStrategy::Nearest);
            }
            View::Subject => {
                // ↑/↓ moves through versions (newest on top: ↑ = newer).
                let Some(s) = self.subject.as_mut() else {
                    return;
                };
                let Some(d) = s.detail.as_ref() else { return };
                let n = d.versions.len() as isize;
                if n == 0 {
                    return;
                }
                s.sel = (s.sel as isize - delta).clamp(0, n - 1) as usize;
                s.recompute();
                self.request_referenced_by();
            }
            _ => {}
        }
    }

    pub(super) fn schemas_confirm(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.view == View::Schemas
            && let Some(name) = self.schemas.name_at(self.schemas.sel).map(str::to_string)
        {
            self.open_subject(&name, None, window, cx);
        } else if self.view == View::Subject
            && let Some(s) = &self.subject
            && let Some(row) = s.refs.selected
            && let Some(i) = s.refs.rows.get(row).and_then(|r| r.target)
        {
            self.follow_reference(i, window, cx);
        }
    }

    fn follow_reference(&mut self, index: usize, window: &mut Window, cx: &mut Context<Self>) {
        if let Some((_, subject, version)) = self
            .subject
            .as_ref()
            .and_then(SubjectState::version)
            .and_then(|v| v.references.get(index))
            .cloned()
        {
            self.open_subject(&subject, Some(version), window, cx);
        }
    }

    pub(super) fn cycle_subject_sort(&mut self, sort: SubjectSort, cx: &mut Context<Self>) {
        let g = &mut self.schemas;
        if g.sort == sort {
            g.desc = !g.desc;
        } else {
            g.sort = sort;
            g.desc = matches!(
                sort,
                SubjectSort::Version | SubjectSort::Id | SubjectSort::Refs
            );
        }
        let q = g.filter.read(cx).text().to_string();
        g.rebuild(&q);
        g.scroll.scroll_to_item(0, ScrollStrategy::Top);
        cx.notify();
    }

    /// Opens the subject a record was decoded with (schema chip).
    pub(super) fn open_chip_subject(
        &mut self,
        chip: &crate::store::Chip,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        match &chip.subject {
            Some(s) => {
                let (s, v) = (s.clone(), chip.version);
                self.open_subject(&s, v, window, cx);
            }
            None => self.lookup_chip(chip, window, cx),
        }
    }
}

// ---- rendering: list -------------------------------------------------------------

pub fn format_color(t: &Theme, f: &str) -> Hsla {
    match f {
        "avro" => t.syn_key,
        "protobuf" => t.syn_bool,
        "json" => t.syn_number,
        _ => t.text_muted,
    }
}

fn failure_view(t: &Theme, f: &Failure) -> AnyElement {
    let (ic, title) = match f.kind {
        FailureKind::NotConfigured => (Icon::FileJson, "No Schema Registry configured"),
        FailureKind::Auth => (Icon::Key, "The Schema Registry rejected the credentials"),
        FailureKind::Unreachable => (Icon::FileJson, "Can't reach the Schema Registry"),
        FailureKind::Server => (
            Icon::Activity,
            "The Schema Registry returned a server error",
        ),
        FailureKind::Invalid => (Icon::FileJson, "That doesn't look like a Schema Registry"),
        FailureKind::Error => (Icon::FileJson, "The Schema Registry request failed"),
    };
    div()
        .flex_1()
        .flex()
        .items_center()
        .justify_center()
        .child(
            div()
                .max_w(px(520.))
                .flex()
                .flex_col()
                .items_center()
                .gap_2()
                .child(
                    div()
                        .size(px(44.))
                        .rounded(px(10.))
                        .bg(t.surface_raised)
                        .border_1()
                        .border_color(t.border)
                        .flex()
                        .items_center()
                        .justify_center()
                        .child(icon(
                            ic,
                            20.,
                            if f.kind == FailureKind::Auth {
                                t.warning
                            } else {
                                t.text_muted
                            },
                        )),
                )
                .child(
                    div()
                        .pt_2()
                        .text_size(px(size::LG))
                        .font_weight(FontWeight::SEMIBOLD)
                        .child(title),
                )
                .child(
                    div()
                        .text_color(t.text_muted)
                        .text_center()
                        .child(f.message.clone()),
                )
                .children(f.hints.iter().map(|h| {
                    div()
                        .text_size(px(size::SM))
                        .text_color(t.text_faint)
                        .text_center()
                        .child(h.clone())
                })),
        )
        .into_any_element()
}

impl KafApp {
    pub(super) fn render_schemas(
        &mut self,
        t: &Theme,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let g = &self.schemas;
        let total = g.snapshot.as_ref().map_or(0, |s| s.subjects.len());
        let title = div()
            .flex()
            .items_baseline()
            .gap_2()
            .child(
                div()
                    .text_size(px(size::XL))
                    .font_weight(FontWeight::SEMIBOLD)
                    .child("Schemas"),
            )
            .child(div().text_color(t.text_muted).font_features(tnum()).child(
                if g.view.len() == total {
                    format_thousands(total as u64)
                } else {
                    format!(
                        "{} of {}",
                        format_thousands(g.view.len() as u64),
                        format_thousands(total as u64)
                    )
                },
            ))
            .when_some(g.snapshot.as_ref(), |el, s| {
                el.child(
                    div()
                        .text_size(px(size::XS))
                        .text_color(t.text_faint)
                        .child(format!(
                            "{} · listed in {} ms",
                            s.url,
                            s.elapsed.as_millis()
                        )),
                )
            });
        let enriched = g.infos.len();
        let progress = (g.snapshot.is_some() && enriched < total).then(|| {
            div()
                .text_size(px(size::XS))
                .text_color(t.text_muted)
                .font_features(tnum())
                .child(format!(
                    "Loading details {} / {}",
                    format_thousands(enriched as u64),
                    format_thousands(total as u64)
                ))
                .into_any_element()
        });
        let toolbar = self.render_toolbar(
            t,
            &self.schemas.filter,
            title.into_any_element(),
            Some(
                div()
                    .flex()
                    .gap_3()
                    .items_center()
                    .children(progress)
                    .child(self.registry_button(t, cx))
                    .into_any_element(),
            ),
            window,
            cx,
        );

        let opts = [
            (
                FormatFilter::All,
                "All",
                format_thousands(g.counts[0] as u64),
            ),
            (
                FormatFilter::Avro,
                "Avro",
                format_thousands(g.counts[1] as u64),
            ),
            (
                FormatFilter::Protobuf,
                "Protobuf",
                format_thousands(g.counts[2] as u64),
            ),
            (
                FormatFilter::Json,
                "JSON Schema",
                format_thousands(g.counts[3] as u64),
            ),
        ];
        let fmt_chips = segmented(t, "sch-fmt", &opts, g.fmt, |v| {
            Box::new(cx.listener(move |this, _: &ClickEvent, _, cx| {
                this.schemas.fmt = v;
                let q = this.schemas.filter.read(cx).text().to_string();
                this.schemas.rebuild(&q);
                this.schemas.scroll.scroll_to_item(0, ScrollStrategy::Top);
                cx.notify();
            }))
        });
        let ctxs = g
            .snapshot
            .as_ref()
            .map(|s| s.contexts.clone())
            .unwrap_or_default();
        let ctx_chips = (ctxs.len() > 1 || g.context.is_some()).then(|| {
            let mut all = vec!["All".to_string()];
            all.extend(ctxs);
            if let Some(c) = &g.context
                && !all.contains(c)
            {
                all.push(c.clone());
            }
            div()
                .id("schema-contexts")
                .min_w_0()
                .overflow_x_scroll()
                .flex()
                .items_center()
                .gap_1p5()
                .child(
                    div()
                        .text_size(px(size::XS))
                        .text_color(t.text_faint)
                        .child("Context"),
                )
                .children(all.into_iter().enumerate().map(|(i, c)| {
                    let active = g.context.as_deref().unwrap_or("All") == c;
                    let c2 = c.clone();
                    div()
                        .id(("ctx", i))
                        .flex_none()
                        .h(px(22.))
                        .px_2()
                        .flex()
                        .items_center()
                        .rounded(px(5.))
                        .cursor_pointer()
                        .border_1()
                        .font_family(MONO_FONT)
                        .text_size(px(size::XS))
                        .when(active, |el| {
                            el.bg(t.selection)
                                .border_color(t.selection_border)
                                .text_color(t.text)
                        })
                        .when(!active, |el| {
                            el.border_color(t.border_strong)
                                .text_color(t.text_muted)
                                .hover(|s| s.bg(t.hover))
                        })
                        .on_click(cx.listener(move |this, _: &ClickEvent, _, cx| {
                            this.switch_context((c2 != "All").then(|| c2.clone()), cx);
                        }))
                        .child(c)
                }))
        });
        let meta = g.snapshot.as_ref().map(|s| {
            div()
                .flex()
                .items_center()
                .gap_1p5()
                .children(
                    s.compatibility
                        .clone()
                        .map(|c| chip(t, None, format!("compat {c}"))),
                )
                .children(s.mode.clone().map(|m| chip(t, None, format!("mode {m}"))))
        });

        let hdr = |label: &'static str,
                   sort: SubjectSort,
                   w: Option<f32>,
                   right: bool,
                   cx: &mut Context<Self>| {
            let active = self.schemas.sort == sort;
            let arrow = if self.schemas.desc {
                Icon::ArrowDown
            } else {
                Icon::ArrowUp
            };
            let el =
                div()
                    .id(label)
                    .flex()
                    .items_center()
                    .gap_1()
                    .cursor_pointer()
                    .when(right, |e| e.justify_end())
                    .when(active, |e| e.text_color(t.text))
                    .hover(|s| s.text_color(t.text))
                    .on_click(cx.listener(move |this, _: &ClickEvent, _, cx| {
                        this.cycle_subject_sort(sort, cx)
                    }))
                    .child(label);
            let el = match w {
                Some(w) => el.w(px(w)).flex_none(),
                None => el.flex_1(),
            };
            el.when(active, |e| e.child(icon(arrow, 10., t.accent)))
        };
        let header = div()
            .h(px(30.))
            .flex_none()
            .mx_2()
            .px_4()
            .flex()
            .items_center()
            .gap_4()
            .border_b_1()
            .border_color(t.border)
            .text_size(px(size::XS))
            .font_weight(FontWeight::MEDIUM)
            .text_color(t.text_faint)
            .child(hdr("Subject", SubjectSort::Name, None, false, cx))
            .child(hdr("Type", SubjectSort::Format, Some(96.), false, cx))
            .child(hdr("Latest", SubjectSort::Version, Some(60.), true, cx))
            .child(hdr("Schema ID", SubjectSort::Id, Some(84.), true, cx))
            .child(hdr("Refs", SubjectSort::Refs, Some(48.), true, cx));

        let body: AnyElement = if let (Some(f), None) = (&g.error, &g.snapshot) {
            failure_view(t, f)
        } else if g.snapshot.is_none() {
            skeleton(t, 14).into_any_element()
        } else if total == 0 {
            empty_state(
                t,
                Icon::FileJson,
                "No subjects yet",
                "This registry has no schemas.",
                Some("Register one with: kaf schema register <subject> --file schema.avsc"),
            )
            .into_any_element()
        } else if g.view.is_empty() {
            empty_state(
                t,
                Icon::Search,
                "No matching subjects",
                if g.fmt != FormatFilter::All && g.infos.len() < total {
                    "Still loading types; try again in a moment."
                } else {
                    "No subject matches this filter."
                },
                Some("Press Esc to clear the filter."),
            )
            .into_any_element()
        } else {
            uniform_list(
                "subjects",
                g.view.len(),
                cx.processor(|this, range: Range<usize>, _w, cx| {
                    let t = cx.global::<Theme>().clone();
                    range
                        .map(|vi| this.render_subject_row(&t, vi, cx))
                        .collect::<Vec<_>>()
                }),
            )
            .track_scroll(&g.scroll)
            .flex_1()
            .into_any_element()
        };
        let stale = g.error.clone().filter(|_| g.snapshot.is_some()).map(|f| {
            banner(
                t,
                t.danger,
                Icon::Activity,
                "Couldn't refresh subjects; showing the last result",
                Some(&f.message),
            )
            .into_any_element()
        });
        div()
            .flex_1()
            .min_h_0()
            .flex()
            .flex_col()
            .child(toolbar)
            .child(
                div()
                    .px_6()
                    .pb_2()
                    .flex()
                    .items_center()
                    .gap_4()
                    .child(fmt_chips)
                    .children(ctx_chips)
                    .child(div().flex_1())
                    .children(meta),
            )
            .child(
                div()
                    .id("schemas-view")
                    .key_context("Browse")
                    .track_focus(&self.browse_focus)
                    .flex_1()
                    .min_h_0()
                    .flex()
                    .flex_col()
                    .children(stale.map(|b| div().px_6().pb_2().child(b)))
                    .child(header)
                    .child(
                        div()
                            .flex_1()
                            .min_h_0()
                            .flex()
                            .flex_col()
                            .pt_1()
                            .child(body),
                    ),
            )
            .into_any_element()
    }

    fn render_subject_row(&self, t: &Theme, vi: usize, cx: &mut Context<Self>) -> AnyElement {
        let g = &self.schemas;
        let (si, pos) = &g.view[vi];
        let Some(name) = g
            .snapshot
            .as_ref()
            .and_then(|s| s.subjects.get(*si as usize))
        else {
            return div().into_any_element();
        };
        let selected = vi == g.sel;
        let info = g.infos.get(name);
        let n2 = name.clone();
        let dim = |s: String| div().text_color(t.text_faint).child(s);
        let row = div()
            .id(("subj", vi))
            .role(Role::Row)
            .aria_label(format!("Subject {name}"))
            .aria_selected(selected)
            .w_full()
            .h(px(TOPIC_ROW_H))
            .px_4()
            .flex()
            .items_center()
            .gap_4()
            .rounded(px(6.))
            .cursor_pointer()
            .when(selected, |el| el.bg(t.selection))
            .when(!selected, |el| el.hover(|s| s.bg(t.hover)))
            .on_click(cx.listener(move |this, e: &ClickEvent, window, cx| {
                this.schemas.sel = vi;
                this.schemas.sel_name = Some(n2.clone());
                if e.click_count() >= 2 {
                    let n = n2.clone();
                    this.open_subject(&n, None, window, cx);
                }
                window.focus(&this.browse_focus, cx);
                cx.notify();
            }))
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .flex()
                    .items_center()
                    .gap_2p5()
                    .child(icon(
                        Icon::FileJson,
                        14.,
                        if selected { t.accent } else { t.text_faint },
                    ))
                    .child(div().truncate().child(highlighted(name, pos, t.accent))),
            )
            .child(
                div().w(px(96.)).flex_none().flex().child(match info {
                    Some(i) => pill(
                        format_color(t, &i.format),
                        match i.format.as_str() {
                            "json" => "JSON".to_string(),
                            "protobuf" => "Protobuf".to_string(),
                            _ => "Avro".to_string(),
                        },
                    )
                    .into_any_element(),
                    None => div()
                        .h(px(10.))
                        .w(px(54.))
                        .rounded(px(4.))
                        .bg(t.surface_raised)
                        .into_any_element(),
                }),
            )
            .child(
                div()
                    .w(px(60.))
                    .flex_none()
                    .text_right()
                    .font_features(tnum())
                    .child(info.map_or_else(
                        || dim("—".into()),
                        |i| div().child(format!("v{}", i.latest)),
                    )),
            )
            .child(
                div()
                    .w(px(84.))
                    .flex_none()
                    .text_right()
                    .font_features(tnum())
                    .text_color(t.text_muted)
                    .child(info.map_or("—".into(), |i| i.id.to_string())),
            )
            .child(
                div()
                    .w(px(48.))
                    .flex_none()
                    .text_right()
                    .font_features(tnum())
                    .text_color(if info.is_some_and(|i| i.references > 0) {
                        t.text
                    } else {
                        t.text_faint
                    })
                    .child(info.map_or("—".into(), |i| i.references.to_string())),
            );
        div().w_full().px_2().child(row).into_any_element()
    }
}

// ---- rendering: subject detail -------------------------------------------------------

impl KafApp {
    pub(super) fn render_subject(
        &mut self,
        t: &Theme,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        if let Some(st) = self.subject.as_mut() {
            st.resize_content(window, cx);
        }
        let Some(st) = self.subject.as_ref() else {
            return div().into_any_element();
        };
        // A missing active writer (including a fully soft-deleted subject)
        // must not hide the control that can retrieve its history.
        let deleted_button = button(
            t,
            "show-deleted",
            "Show deleted",
            None,
            if st.show_deleted {
                BtnKind::Primary
            } else {
                BtnKind::Default
            },
            true,
        )
        .debug_selector(|| "show-deleted".into())
        .role(Role::Button)
        .aria_label("Show deleted")
        .aria_selected(st.show_deleted)
        .child(kbd(t, "H"))
        .on_click(cx.listener(|this, _: &ClickEvent, _, cx| this.toggle_schema_history(cx)));
        let Some(d) = st.detail.as_ref() else {
            let body = match &st.error {
                Some(f) => failure_view(t, f),
                None => skeleton(t, 10).into_any_element(),
            };
            return div()
                .id("subject-detail")
                .key_context("Browse SchemaSubject")
                .track_focus(&self.browse_focus)
                .flex_1()
                .min_h_0()
                .flex()
                .flex_col()
                .child(
                    div()
                        .px_6()
                        .pt_4()
                        .flex()
                        .items_center()
                        .gap_2()
                        .child(
                            div()
                                .flex_1()
                                .truncate()
                                .text_size(px(size::XL))
                                .font_weight(FontWeight::SEMIBOLD)
                                .child(st.name.clone()),
                        )
                        .child(deleted_button),
                )
                .child(body)
                .into_any_element();
        };
        let cur = st.version();
        let name = st.name.clone();
        let fmt = cur.as_ref().map(|v| v.format.clone()).unwrap_or_default();
        let latest = d.versions.last().map(|v| v.version);

        let title = div()
            .px_6()
            .pt_4()
            .pb_2()
            .flex_none()
            .flex()
            .flex_wrap()
            .gap_2()
            .items_center()
            .justify_between()
            .child(
                div()
                    .max_w_full()
                    .flex()
                    .flex_wrap()
                    .items_center()
                    .gap_3()
                    .child(
                        div()
                            .min_w_0()
                            .truncate()
                            .text_size(px(size::XL))
                            .font_weight(FontWeight::SEMIBOLD)
                            .child(name.clone()),
                    )
                    .child(pill(
                        format_color(t, &fmt),
                        match fmt.as_str() {
                            "json" => "JSON Schema",
                            "protobuf" => "Protobuf",
                            _ => "Avro",
                        },
                    ))
                    .children(d.compatibility.clone().map(|c| {
                        chip(
                            t,
                            Some(Icon::Key),
                            format!(
                                "{c}{}",
                                if d.compatibility_own {
                                    ""
                                } else {
                                    " (inherited)"
                                }
                            ),
                        )
                    }))
                    .children(d.mode.clone().map(|m| chip(t, None, format!("mode {m}"))))
                    .child(chip(
                        t,
                        None,
                        if d.versions.len() < d.version_count {
                            format!("{} of {} versions", d.versions.len(), d.version_count)
                        } else {
                            format!(
                                "{} version{}",
                                d.versions.len(),
                                if d.versions.len() == 1 { "" } else { "s" }
                            )
                        },
                    )),
            )
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap_2()
                    .max_w_full()
                    .flex_wrap()
                    .child(self.registry_button(t, cx))
                    .child(deleted_button)
                    .child(
                        button(
                            t,
                            "copy-schema",
                            "Copy schema",
                            Some(Icon::Copy),
                            BtnKind::Default,
                            cur.is_some(),
                        )
                        .debug_selector(|| "copy-schema".into())
                        .on_click(cx.listener(
                            |this, _: &ClickEvent, _, cx| {
                                if let Some(v) = this.subject.as_ref().and_then(|s| s.version()) {
                                    cx.write_to_clipboard(ClipboardItem::new_string(
                                        v.schema.clone(),
                                    ));
                                    this.show_toast("Schema copied to clipboard", cx);
                                }
                            },
                        )),
                    ),
            );

        // Versions panel
        let nv = d.versions.len();
        let vers = div()
            .w(px(VERSIONS_W))
            .flex_none()
            .flex()
            .flex_col()
            .border_r_1()
            .border_color(t.border)
            .child(
                div()
                    .h(px(32.))
                    .px_4()
                    .flex()
                    .items_center()
                    .text_size(px(size::XS))
                    .font_weight(FontWeight::MEDIUM)
                    .text_color(t.text_faint)
                    .child("Versions"),
            )
            .child(
                div()
                    .id("versions-list")
                    .flex_1()
                    .min_h_0()
                    .overflow_y_scroll()
                    .px_2()
                    .pb_2()
                    .flex()
                    .flex_col()
                    .gap(px(2.))
                    .children(d.versions.iter().enumerate().rev().map(|(i, v)| {
                        let selected = i == st.sel;
                        let is_latest = Some(v.version) == latest;
                        div()
                            .id(("ver", i))
                            .debug_selector(|| format!("schema-version-{}", v.version))
                            .role(Role::ListItem)
                            .aria_label(format!("Version {}, schema id {}", v.version, v.id))
                            .aria_selected(selected)
                            .px_2p5()
                            .h(px(40.))
                            .flex()
                            .items_center()
                            .justify_between()
                            .rounded(px(6.))
                            .cursor_pointer()
                            .when(selected, |el| el.bg(t.selection))
                            .when(!selected, |el| el.hover(|s| s.bg(t.hover)))
                            .on_click(cx.listener(move |this, _: &ClickEvent, _, cx| {
                                if let Some(s) = this.subject.as_mut() {
                                    s.sel = i;
                                    s.recompute();
                                    this.request_referenced_by();
                                }
                                cx.notify();
                            }))
                            .child(
                                div()
                                    .flex()
                                    .flex_col()
                                    .child(
                                        div()
                                            .flex()
                                            .items_center()
                                            .gap_2()
                                            .font_weight(FontWeight::MEDIUM)
                                            .font_features(tnum())
                                            .when(v.deleted, |el| {
                                                el.line_through().text_color(t.text_faint)
                                            })
                                            .child(format!("v{}", v.version))
                                            .when(is_latest, |el| {
                                                el.child(
                                                    div()
                                                        .text_size(px(10.))
                                                        .px(px(5.))
                                                        .rounded(px(4.))
                                                        .bg(t.success.opacity(0.14))
                                                        .text_color(t.success)
                                                        .child("latest"),
                                                )
                                            })
                                            .when(v.deleted, |el| {
                                                el.child(
                                                    div()
                                                        .text_size(px(10.))
                                                        .px(px(5.))
                                                        .rounded(px(4.))
                                                        .bg(t.danger.opacity(0.14))
                                                        .text_color(t.danger)
                                                        .child("deleted"),
                                                )
                                            }),
                                    )
                                    .child(
                                        div()
                                            .text_size(px(size::XS))
                                            .text_color(t.text_faint)
                                            .font_features(tnum())
                                            .child(format!("id {}", v.id)),
                                    ),
                            )
                            .child(
                                div()
                                    .text_size(px(size::XS))
                                    .text_color(t.text_faint)
                                    .child(if v.references.is_empty() {
                                        String::new()
                                    } else {
                                        format!(
                                            "{} ref{}",
                                            v.references.len(),
                                            if v.references.len() == 1 { "" } else { "s" }
                                        )
                                    }),
                            )
                    })),
            );
        let _ = nv;

        // Content toolbar
        let mode = st.mode;
        let modes = [
            (SchemaMode::Schema, "Schema", String::new()),
            (SchemaMode::Contract, "Contract", String::new()),
            (SchemaMode::Unified, "Diff", String::new()),
            (SchemaMode::Split, "Side by side", String::new()),
        ];
        let mode_chips = segmented(t, "sch-mode", &modes, mode, |v| {
            Box::new(cx.listener(move |this, _: &ClickEvent, _, cx| {
                this.update_subject(cx, |s| s.set_mode(v));
            }))
        })
        .child(kbd(t, "M"));
        let cmp = [
            (
                false,
                "Previous",
                d.previous(st.sel)
                    .map(|p| format!("v{}", p.version))
                    .unwrap_or_default(),
            ),
            (true, "Latest", String::new()),
        ];
        let cmp_chips = segmented(t, "sch-cmp", &cmp, st.compare_latest, |v| {
            Box::new(cx.listener(move |this, _: &ClickEvent, _, cx| {
                this.update_subject(cx, |s| s.set_baseline(v));
            }))
        })
        .child(kbd(t, "B"));
        let vlabel = cur
            .as_ref()
            .map(|v| format!("v{}", v.version))
            .unwrap_or_default();
        let content_bar = div()
            .min_h(px(40.))
            .flex_none()
            .px_4()
            .py_1()
            .flex()
            .flex_wrap()
            .gap_1()
            .items_center()
            .justify_between()
            .child(
                div()
                    .max_w_full()
                    .flex()
                    .flex_wrap()
                    .items_center()
                    .gap_3()
                    .child(mode_chips)
                    .when(mode.diff(), |el| {
                        el.child(
                            div()
                                .flex()
                                .items_center()
                                .gap_2()
                                .child(
                                    div()
                                        .text_size(px(size::XS))
                                        .text_color(t.text_faint)
                                        .child(format!("{vlabel} vs")),
                                )
                                .child(cmp_chips),
                        )
                    }),
            )
            .child(if !mode.diff() {
                div()
                    .text_size(px(size::XS))
                    .text_color(t.text_faint)
                    .font_features(tnum())
                    .child(format!("{} lines", st.lines().len()))
                    .into_any_element()
            } else {
                let n = st.change_starts.len();
                div()
                    .max_w_full()
                    .flex()
                    .flex_wrap()
                    .items_center()
                    .gap_2()
                    .child(
                        div()
                            .text_size(px(size::XS))
                            .text_color(t.text_muted)
                            .font_features(tnum())
                            .child(if n == 0 {
                                "No changes".to_string()
                            } else {
                                format!("Change {} of {n}", st.cur_change + 1)
                            }),
                    )
                    .child(
                        button(
                            t,
                            "chg-prev",
                            "",
                            Some(Icon::ArrowUp),
                            BtnKind::Default,
                            n > 0,
                        )
                        .when(n > 0, |b| {
                            b.on_click(
                                cx.listener(|this, _: &ClickEvent, _, cx| this.step_change(-1, cx)),
                            )
                        }),
                    )
                    .child(
                        button(
                            t,
                            "chg-next",
                            "",
                            Some(Icon::ArrowDown),
                            BtnKind::Default,
                            n > 0,
                        )
                        .when(n > 0, |b| {
                            b.on_click(
                                cx.listener(|this, _: &ClickEvent, _, cx| this.step_change(1, cx)),
                            )
                        }),
                    )
                    .child(
                        button(
                            t,
                            "diff-full",
                            if st.diff_full {
                                "Changes only"
                            } else {
                                "Show all lines"
                            },
                            None,
                            BtnKind::Default,
                            true,
                        )
                        .debug_selector(|| "diff-full".into())
                        .child(kbd(t, "V"))
                        .on_click(cx.listener(
                            |this, _: &ClickEvent, _, cx| {
                                this.update_subject(cx, SubjectState::toggle_diff_lines)
                            },
                        )),
                    )
                    .into_any_element()
            });

        let lines_el: AnyElement = match mode {
            _ if cur.is_none() => {
                let (body, hint) = st.empty_versions();
                empty_state(t, Icon::FileJson, "No versions", body, Some(hint)).into_any_element()
            }
            SchemaMode::Schema | SchemaMode::Contract => {
                if st.lines().is_empty() && mode == SchemaMode::Contract {
                    empty_state(
                        t,
                        Icon::FileJson,
                        "No contract",
                        "This version has no contract details.",
                        None,
                    )
                    .into_any_element()
                } else {
                    uniform_list(
                        "schema-lines",
                        st.lines().len(),
                        cx.processor(|this, range: Range<usize>, _w, cx| {
                            let t = cx.global::<Theme>().clone();
                            let Some(s) = this.subject.as_ref() else {
                                return Vec::new();
                            };
                            range
                                .filter_map(|i| {
                                    s.lines()
                                        .get(i)
                                        .map(|c| render_code_line(&t, ("sl", i), c, true, None))
                                })
                                .collect::<Vec<_>>()
                        }),
                    )
                    .track_scroll(&st.scroll)
                    .flex_1()
                    .into_any_element()
                }
            }
            SchemaMode::Unified => {
                if let Some(n) = &st.diff_note.clone().filter(|_| st.unified.is_empty()) {
                    empty_state(t, Icon::FileJson, "Nothing to compare", n, None).into_any_element()
                } else {
                    uniform_list(
                        "diff-unified",
                        st.unified.len(),
                        cx.processor(|this, range: Range<usize>, _w, cx| {
                            let t = cx.global::<Theme>().clone();
                            let Some(s) = this.subject.as_ref() else {
                                return Vec::new();
                            };
                            range
                                .filter_map(|i| {
                                    s.unified.get(i).map(|c| {
                                        render_code_line(&t, ("ul", i), c, true, Some(c.tag))
                                    })
                                })
                                .collect::<Vec<_>>()
                        }),
                    )
                    .track_scroll(&st.scroll)
                    .flex_1()
                    .into_any_element()
                }
            }
            SchemaMode::Split => {
                if let Some(n) = &st.diff_note.clone().filter(|_| st.split.is_empty()) {
                    empty_state(t, Icon::FileJson, "Nothing to compare", n, None).into_any_element()
                } else {
                    uniform_list(
                        "diff-split",
                        st.split.len(),
                        cx.processor(|this, range: Range<usize>, _w, cx| {
                            let t = cx.global::<Theme>().clone();
                            let Some(s) = this.subject.as_ref() else {
                                return Vec::new();
                            };
                            range
                                .filter_map(|i| {
                                    s.split.get(i).map(|(l, r)| {
                                        div()
                                            .id(("sp", i))
                                            .w_full()
                                            .flex()
                                            .child(
                                                div()
                                                    .w_1_2()
                                                    .min_w_0()
                                                    .overflow_hidden()
                                                    .border_r_1()
                                                    .border_color(t.border)
                                                    .child(match l {
                                                        Some(c) => render_code_line(
                                                            &t,
                                                            ("spl", i),
                                                            c,
                                                            true,
                                                            Some(c.tag),
                                                        ),
                                                        None => div()
                                                            .h(px(CODE_LINE_H))
                                                            .bg(t.surface)
                                                            .into_any_element(),
                                                    }),
                                            )
                                            .child(
                                                div().w_1_2().min_w_0().overflow_hidden().child(
                                                    match r {
                                                        Some(c) => render_code_line(
                                                            &t,
                                                            ("spr", i),
                                                            c,
                                                            true,
                                                            Some(c.tag),
                                                        ),
                                                        None => div()
                                                            .h(px(CODE_LINE_H))
                                                            .bg(t.surface)
                                                            .into_any_element(),
                                                    },
                                                ),
                                            )
                                            .into_any_element()
                                    })
                                })
                                .collect::<Vec<_>>()
                        }),
                    )
                    .track_scroll(&st.scroll)
                    .flex_1()
                    .into_any_element()
                }
            }
        };

        // Keep the text viewport available even at 900×560. Page keys stay
        // with the text; the independently scrollable list uses Left/Right.
        let n = st.refs.rows.len();
        let refs_panel = cur
            .filter(|v| n > 0 || !matches!(v.referenced_by, ReverseReferences::Loaded(Ok(_))))
            .map(|writer| {
                let count = writer.references.len();
                let incoming = match &writer.referenced_by {
                    ReverseReferences::Loaded(Ok(ids)) => format!("Referenced by {}", ids.len()),
                    ReverseReferences::Loaded(Err(_)) => "Incoming references unavailable".into(),
                    _ => "Loading incoming references…".into(),
                };
                let title = format!("References {count}  ·  {incoming}");
                div()
                    .id("subject-refs")
                    .debug_selector(|| "subject-refs".into())
                    .flex_none()
                    .flex()
                    .flex_col()
                    .border_t_1()
                    .border_color(t.border)
                    .bg(t.surface)
                    .on_scroll(cx.listener(|this, _, _, cx| {
                        this.update_subject(cx, |s| s.refs.selected = None);
                    }))
                    .child(
                        div()
                            .h(px(26.))
                            .px_4()
                            .flex()
                            .items_center()
                            .gap_1()
                            .text_size(px(size::XS))
                            .text_color(t.text_muted)
                            .child(
                                div()
                                    .flex_1()
                                    .truncate()
                                    .when(
                                        matches!(
                                            writer.referenced_by,
                                            ReverseReferences::Loaded(Err(_))
                                        ),
                                        |el| el.text_color(t.warning),
                                    )
                                    .debug_selector(|| title.clone())
                                    .child(title),
                            )
                            .when(n > 0, |el| el.child(kbd(t, "←")).child(kbd(t, "→")))
                            .when(count > 0, |el| el.child(kbd(t, "Enter"))),
                    )
                    .children((n > 0).then(|| {
                        uniform_list(
                            "reference-lines",
                            n,
                            cx.processor(|this, range: Range<usize>, _, cx| {
                                let t = cx.global::<Theme>().clone();
                                let Some(st) = &this.subject else {
                                    return Vec::new();
                                };
                                range
                                    .filter_map(|row| st.refs.render_row(row, &t, cx))
                                    .collect::<Vec<_>>()
                            }),
                        )
                        .track_scroll(&st.refs.scroll)
                        .h(px(CODE_LINE_H * n.min(3) as f32))
                        .flex_none()
                    }))
            });

        div()
            .id("subject-detail")
            .key_context("Browse SchemaSubject")
            .track_focus(&self.browse_focus)
            .flex_1()
            .min_h_0()
            .flex()
            .flex_col()
            .child(title)
            .children(st.error.clone().map(|f| {
                div().px_6().pb_2().child(banner(
                    t,
                    t.danger,
                    Icon::Activity,
                    "Couldn't refresh this subject; showing the last result",
                    Some(&f.message),
                ))
            }))
            .child(
                div()
                    .flex_1()
                    .min_h_0()
                    .flex()
                    .border_t_1()
                    .border_color(t.border)
                    .child(vers)
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .flex()
                            .flex_col()
                            .child(content_bar)
                            .child(
                                div()
                                    .flex_1()
                                    .min_h_0()
                                    .flex()
                                    .flex_col()
                                    .font_family(MONO_FONT)
                                    .text_size(px(size::SM))
                                    .child(lines_el),
                            )
                            .children(refs_panel),
                    ),
            )
            .into_any_element()
    }
}

const CODE_LINE_H: f32 = 20.0;

fn render_code_line(
    t: &Theme,
    id: (&'static str, usize),
    c: &Cell,
    numbers: bool,
    diff: Option<ChangeTag>,
) -> AnyElement {
    if c.fold {
        return div()
            .id(id)
            .w_full()
            .h(px(CODE_LINE_H))
            .flex()
            .items_center()
            .justify_center()
            .bg(t.surface)
            .text_color(t.text_faint)
            .text_size(px(size::XS))
            .font_family(UI_FONT)
            .child(c.text.clone())
            .into_any_element();
    }
    let emph_bg = match diff {
        Some(ChangeTag::Insert) => t.success.opacity(0.32),
        _ => t.danger.opacity(0.32),
    };
    let extra: Vec<(Range<usize>, HighlightStyle)> = c
        .emph
        .iter()
        .map(|r| {
            (
                r.clone(),
                HighlightStyle {
                    background_color: Some(emph_bg),
                    ..Default::default()
                },
            )
        })
        .collect();
    let (bg, mark, markc) = match diff {
        Some(ChangeTag::Insert) => (t.success.opacity(0.10), "+", t.success),
        Some(ChangeTag::Delete) => (t.danger.opacity(0.10), "−", t.danger),
        _ => (gpui::transparent_black(), " ", t.text_faint),
    };
    let gutter = if !numbers {
        String::new()
    } else if c.no == 0 {
        "↳".to_string()
    } else {
        c.no.to_string()
    };
    div()
        .id(id)
        .debug_selector(|| format!("{}-{}", id.0, id.1))
        .w_full()
        .h(px(CODE_LINE_H))
        .flex()
        .items_center()
        .bg(bg)
        .child(
            div()
                .w(px(LINE_NUMBER_W))
                .flex_none()
                .pr_2()
                .text_right()
                .text_color(t.text_faint)
                .font_features(tnum())
                .child(gutter),
        )
        .child(
            div()
                .w(px(CHANGE_MARK_W))
                .flex_none()
                .text_color(markc)
                .child(mark),
        )
        .child(
            div()
                .flex_none()
                .whitespace_nowrap()
                .debug_selector(|| format!("{}:{}", id.0, c.text))
                .child(json_text(t, c.text.clone(), &c.spans, extra)),
        )
        .into_any_element()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn detail(version: i32, deleted: bool) -> SubjectDetail {
        SubjectDetail {
            versions: vec![SchemaVersion {
                version,
                deleted,
                format: "json".into(),
                schema: "{}".into(),
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    #[cfg(debug_assertions)]
    fn assert_reference_text_visible(cx: &mut gpui::VisualTestContext, piece: &str) {
        assert!(!piece.is_empty());
        let panel = cx.debug_bounds("subject-refs").unwrap();
        // GPUI takes a static selector. Measure the non-shrinking text
        // child itself, not just its fixed-width row.
        let selector = Box::leak(format!("ref:{piece}").into_boxed_str());
        let text = cx.debug_bounds(selector).expect("visible reference text");
        let row = cx.debug_bounds("selected-reference").unwrap();
        assert!(row.top() >= panel.top() && row.bottom() <= panel.bottom());
        assert!(text.size.width > px(0.));
        assert!(text.top() >= row.top() && text.bottom() <= row.bottom());
        assert!(
            text.left() >= panel.left() && text.right() <= panel.right(),
            "{piece:?}: {text:?} outside {panel:?}"
        );
    }

    #[cfg(debug_assertions)]
    #[gpui::test]
    fn leaf_incoming_failures_explain_and_retry_at_minimum_size(cx: &mut gpui::TestAppContext) {
        use crate::app::tests::{schema_worker, setup};
        use serde_json::json;
        use std::sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        };

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let healthy = Arc::new(AtomicBool::new(false));
        let recovered = healthy.clone();
        let mock = rt.block_on(kaf_testkit::registry::serve_with(
            move |method, path, _, body| {
                assert_eq!(method, "GET");
                assert!(body.is_empty());
                let data = match path {
                    "/subjects/leaf/versions" => json!([1, 2, 3]),
                    "/config/leaf" => json!({"compatibilityLevel":"BACKWARD"}),
                    "/mode/leaf?defaultToGlobal=true" => json!({"mode":"READWRITE"}),
                    "/subjects/leaf/versions/3/referencedby" => json!([]),
                    "/subjects/leaf/versions/2/referencedby" => {
                        return (
                            403,
                            json!({"error_code":403,"message":"private-canary"}).to_string(),
                            vec![],
                        );
                    }
                    "/subjects/leaf/versions/1/referencedby"
                        if recovered.load(Ordering::Acquire) =>
                    {
                        json!([])
                    }
                    "/subjects/leaf/versions/1/referencedby" => {
                        return (
                            500,
                            json!({"error_code":50001,"message":"private-canary"}).to_string(),
                            vec![],
                        );
                    }
                    _ => {
                        let n = path
                            .strip_prefix("/subjects/leaf/versions/")
                            .unwrap()
                            .parse::<i32>()
                            .unwrap();
                        assert!(matches!(n, 1..=3));
                        json!({"subject":"leaf","version":n,"id":100+n,"schemaType":"JSON",
                        "schema":json!({"type":"object","title":format!("leaf-{n}")}).to_string()})
                    }
                };
                (200, data.to_string(), vec![])
            },
        ));
        let mut run = schema_worker(&rt, &mock.url);
        let (mut rig, cx) = setup(cx, "dev");
        let window = gpui::size(px(900.), px(560.));
        cx.simulate_resize(window);
        rig.drain_raw();
        rig.view.update_in(cx, |app, w, cx| {
            app.synthetic = false;
            app.open_subject("leaf", None, w, cx);
        });
        let [Cmd::ListSubjects(..), read]: [Cmd; 2] = rig.drain_raw().try_into().unwrap() else {
            panic!("missing initial detail");
        };
        rig.deliver(cx, run(read));
        assert!(cx.debug_bounds("subject-refs").is_none());

        for (pin, kind, reason, hint) in [
            (
                2,
                FailureKind::Auth,
                "HTTP 403",
                "Check schema-registry-credentials",
            ),
            (
                1,
                FailureKind::Server,
                "HTTP 500, error 50001",
                "try again in a moment",
            ),
        ] {
            cx.simulate_keystrokes("down");
            let pending = cx
                .debug_bounds("References 0  ·  Loading incoming references…")
                .unwrap();
            assert!(pending.bottom() <= window.height && pending.right() <= window.width);
            let [lookup]: [Cmd; 1] = rig.drain_raw().try_into().unwrap();
            assert!(
                matches!(&lookup, Cmd::ReferencedBy(1, _, name, n) if name == "leaf" && *n == pin)
            );
            let reply = run(lookup);
            assert!(matches!(&reply, Msg::ReferencedBy {result: Err(f), ..} if f.kind == kind));
            rig.deliver(cx, reply);
            let header = cx
                .debug_bounds("References 0  ·  Incoming references unavailable")
                .unwrap();
            let panel = cx.debug_bounds("subject-refs").unwrap();
            assert!(panel.bottom() <= window.height && panel.right() <= window.width);
            assert!(header.top() >= panel.top() && header.bottom() <= panel.bottom());
            let count = rig.view.update_in(cx, |app, _, _| {
                let st = app.subject.as_ref().unwrap();
                let viewport = st.scroll.0.borrow().base_handle.bounds();
                assert!(viewport.size.height >= px(40.) && viewport.bottom() <= panel.top());
                st.refs.rows.len()
            });
            assert!(count > 3 && panel.size.height <= px(27. + 3. * CODE_LINE_H));
            let mut shown = String::new();
            for i in 0..count {
                cx.simulate_keystrokes("right");
                let piece = rig.view.update_in(cx, |app, _, _| {
                    let refs = &app.subject.as_ref().unwrap().refs;
                    assert_eq!(refs.selected, Some(i));
                    assert!(refs.rows[i].target.is_none());
                    refs.rows[i].text.clone()
                });
                assert_reference_text_visible(cx, &piece);
                shown.push_str(&piece);
            }
            assert!(shown.contains(reason) && shown.contains(hint), "{shown}");
            assert!(shown.ends_with("Press R to refresh."));
            assert!(!shown.contains("private-canary"));
            cx.simulate_keystrokes("enter");
            assert!(rig.drain_raw().is_empty());
        }
        // Reselecting a failed writer rebuilds the same diagnostics without
        // fetching again. Refresh must retry the selected numbered writer.
        cx.simulate_keystrokes("up down left");
        assert!(cx.debug_bounds("ref:Press R to refresh.").is_some());
        assert!(rig.drain_raw().is_empty());
        healthy.store(true, Ordering::Release);
        cx.simulate_keystrokes("r");
        let [retry]: [Cmd; 1] = rig.drain_raw().try_into().unwrap();
        assert!(matches!(&retry, Cmd::SubjectDetail(1, _, name, false, Some(1)) if name == "leaf"));
        rig.deliver(cx, run(retry));
        assert!(cx.debug_bounds("subject-refs").is_none());
        rig.view.read_with(cx, |app, _| {
            let writer = app.subject.as_ref().unwrap().version().unwrap();
            assert_eq!(writer.version, 1);
            assert_eq!(writer.referenced_by, ReverseReferences::Loaded(Ok(vec![])));
        });
        // A successful empty lazy reply also removes the loading panel.
        cx.simulate_keystrokes("g");
        assert!(
            cx.debug_bounds("References 0  ·  Loading incoming references…")
                .is_some()
        );
        let [lookup]: [Cmd; 1] = rig.drain_raw().try_into().unwrap();
        assert!(matches!(&lookup, Cmd::ReferencedBy(1, _, name, 3) if name == "leaf"));
        rig.deliver(cx, run(lookup));
        assert!(cx.debug_bounds("subject-refs").is_none());
    }

    #[cfg(debug_assertions)]
    #[gpui::test]
    fn wrapped_reference_text_preserves_the_full_pin_after_resize(cx: &mut gpui::TestAppContext) {
        let (rig, cx) = crate::app::tests::setup(cx, "dev");
        let path: String = (0..24).map(|i| format!("region{i}/")).collect();
        let import = format!("{path}tracking.proto");
        let target = format!(":.shared:{}tracking-value", path.replace('/', "."));
        let label = format!("{import} → {target} v42");
        let mut d = detail(1, false);
        d.versions[0].references.push((import, target, 42));
        d.versions[0].referenced_by = ReverseReferences::Loaded(Ok(Vec::new()));
        rig.view.update_in(cx, |app, w, cx| {
            app.open_subject("orders", None, w, cx);
            let req = app.subject.as_ref().unwrap().req;
            app.on_subject_detail(1, req, "orders".into(), Ok(d));
        });
        let mut counts = Vec::new();
        for width in [900., 1480., 900.] {
            cx.simulate_resize(gpui::size(px(width), px(560.)));
            cx.run_until_parked();
            let panel = cx.debug_bounds("subject-refs").unwrap();
            assert!(panel.right() <= px(width));
            let rows = rig.view.update_in(cx, |app, _, _| {
                app.subject.as_ref().unwrap().refs.rows.len()
            });
            counts.push(rows);
            let mut shown = String::new();
            for i in 0..rows {
                cx.simulate_keystrokes("right");
                let piece = rig.view.update_in(cx, |app, _, _| {
                    let refs = &app.subject.as_ref().unwrap().refs;
                    assert_eq!(refs.selected, Some(i));
                    let row = &refs.rows[i];
                    assert_eq!(row.continuation, i != 0);
                    row.text.clone()
                });
                assert_reference_text_visible(cx, &piece);
                shown.push_str(&piece);
            }
            assert_eq!(shown, label);
        }
        assert!(counts[0] > 3 && counts[0] > counts[1]);
        assert_eq!(counts[0], counts[2]);
    }

    #[gpui::test]
    fn wrapping_preserves_multibyte_highlights_and_fits_the_gutters(cx: &mut gpui::TestAppContext) {
        let system = cx.text_system();
        let font = gpui::font(MONO_FONT);
        let id = system.resolve_font(&font);
        let size = px(size::SM);
        let mut layout = CodeLayout {
            width: px(402.),
            wrapper: Some(system.line_wrapper(font, size)),
        };
        let replacement = "é🌐".repeat(65);
        // One token crossing many rows, followed by many short tokens and
        // highlight ranges on the same line.
        let text = format!("[\"start-{replacement}-end\",{}null]", "true,".repeat(500));
        let emph = std::iter::once(8..8 + replacement.len())
            .chain(text.match_indices("true").map(|(i, v)| i..i + v.len()))
            .collect();
        let cell = Cell {
            no: 42,
            spans: schema_spans("json", &text),
            text,
            tag: ChangeTag::Insert,
            emph,
            fold: false,
        };
        for (split, width) in [(false, px(402.)), (true, px(200.))] {
            let rows = layout.wrap(&cell, split);
            let mut emphasized = String::new();
            let mut highlighted = String::new();
            for (i, row) in rows.iter().enumerate() {
                assert_eq!(row.no, if i == 0 { 42 } else { 0 });
                assert_eq!(row.tag, ChangeTag::Insert);
                let mut pixels = px(LINE_NUMBER_W + CHANGE_MARK_W);
                for c in row.text.chars() {
                    pixels += system.layout_width(id, size, c);
                }
                assert!(pixels <= width, "{pixels:?} > {width:?}");
                for r in &row.emph {
                    emphasized.push_str(&row.text[r.clone()]);
                }
                for (r, _) in &row.spans {
                    highlighted.push_str(&row.text[r.clone()]);
                }
            }
            assert_eq!(emphasized, format!("{replacement}{}", "true".repeat(500)));
            assert_eq!(highlighted, cell.text);
        }
    }

    #[test]
    fn previous_does_not_call_an_oldest_survivor_the_first_version() {
        let mut st = SubjectState::new("orders".into(), None);
        st.apply(detail(2, false));
        assert!(
            st.diff_note
                .as_deref()
                .unwrap()
                .contains("No earlier version is visible")
        );
        st.apply(detail(1, false));
        assert!(st.diff_note.as_deref().unwrap().contains("first version"));
        st.compare_latest = true;
        st.recompute();
        assert!(st.diff_note.as_deref().unwrap().contains("latest version"));
    }

    #[test]
    fn empty_history_does_not_suggest_enabling_history_again() {
        let mut st = SubjectState::new("orders".into(), None);
        st.apply(SubjectDetail::default());
        assert!(st.empty_versions().1.contains("Show deleted"));
        st.show_deleted = true;
        st.apply(SubjectDetail::default());
        let (body, hint) = st.empty_versions();
        assert!(body.contains("including soft-deleted"));
        assert!(!hint.contains("Show deleted"));
        assert!(hint.contains("subject and context"));
    }

    #[test]
    fn missing_pin_suggests_history_only_until_history_is_included() {
        let mut st = SubjectState::new("orders".into(), Some(1));
        st.apply(detail(2, false));
        let error = st.error.take().expect("missing active writer");
        assert!(error.hints.iter().any(|h| h.contains("Show deleted")));
        st.show_deleted = true;
        st.apply(detail(2, false));
        let error = st.error.expect("writer still missing with history");
        assert!(
            error
                .hints
                .iter()
                .any(|h| h.contains("browse its versions"))
        );
        assert!(!error.hints.iter().any(|h| h.contains("Show deleted")));
        assert_eq!(st.want_version, Some(1));
    }

    // GPUI records debug selectors only in debug builds.
    #[cfg(debug_assertions)]
    #[gpui::test]
    fn show_deleted_retries_a_missing_pinned_writer(cx: &mut gpui::TestAppContext) {
        let (mut rig, cx) = crate::app::tests::setup(cx, "dev");
        for active in [
            Ok(detail(2, false)),
            Err(Failure::error("subject not found", vec![])),
        ] {
            rig.view.update_in(cx, |app, w, cx| {
                app.open_subject("orders", Some(1), w, cx);
                let req = app.subject.as_ref().unwrap().req;
                let missing_pin = active.is_ok();
                app.on_subject_detail(1, req, "orders".into(), active);
                let st = app.subject.as_ref().unwrap();
                assert!(st.version().is_none());
                if missing_pin {
                    let error = st.error.as_ref().unwrap();
                    assert!(error.hints.iter().any(|h| h.contains("Show deleted")));
                }
                cx.notify();
            });
            cx.run_until_parked();
            rig.drain_raw();
            let bounds = cx.debug_bounds("show-deleted").expect("history control");
            cx.simulate_click(bounds.center(), gpui::Modifiers::default());
            let [Cmd::SubjectDetail(1, req, name, true, Some(1))]: [Cmd; 1] =
                rig.drain_raw().try_into().unwrap()
            else {
                panic!("expected a deleted-inclusive retry for the same pin");
            };
            assert_eq!(name, "orders");
            rig.view.update_in(cx, |app, _, _| {
                app.on_subject_detail(1, req, name, Ok(detail(1, true)));
                let st = app.subject.as_ref().unwrap();
                assert!(st.error.is_none() && st.show_deleted);
                assert!(st.version().unwrap().deleted);
                assert_eq!(st.version().unwrap().version, 1);
            });
        }
    }
}
