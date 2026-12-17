//! The Kafka side of the message browser (RFC 0003 "Read"): which partitions,
//! where each starts and where it stops. Each pill edits a draft in a popover;
//! Apply restarts the read. Content filters are separate and survive it.

use std::collections::BTreeSet;

use gpui::{Anchor, ScrollHandle, Stateful, anchored, deferred};
use kaf_core::record::partitioner::Strategy;
use kaf_core::time::{format_go_local, format_local_human, now_ms, parse_timestamp};

use super::editor::Field;
use super::widgets::{BtnKind, button};
use super::*;
use crate::source::{ReadRange, ReadSpec, Start, Stop};

// Offsets, not a guaranteed number of records (compaction, audit C6).
const RECENT: i64 = 100;

pub(super) fn recent() -> ReadSpec {
    ReadSpec::from(Start::Tail(RECENT))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Kind {
    Partitions,
    Start,
    Stop,
}

impl Kind {
    fn ix(self) -> usize {
        self as usize
    }

    /// The neighbouring pill, wrapping.
    fn step(self, delta: isize) -> Self {
        [Kind::Partitions, Kind::Start, Kind::Stop]
            [(self.ix() as isize + delta).rem_euclid(3) as usize]
    }
}

const STARTS: [(&str, &str, &str); 6] = [
    ("tail", "Last N offsets", "-n"),
    ("time", "Timestamp", "--offset -15m"),
    ("offset", "Offset", "--offset N"),
    ("group", "Consumer group", "committed, read only"),
    ("earliest", "Earliest", "--offset oldest"),
    ("latest", "End", "new records only"),
];

const STOPS: [(&str, &str, &str); 4] = [
    ("follow", "Follow", "-f"),
    ("end", "Current end", "end offsets at read start"),
    ("before", "Before a time", "snapshot"),
    ("count", "N offsets", "per partition"),
];

/// Pill triggers, for anchoring their popovers.
pub(super) struct Pills([ScrollHandle; 3]);

impl Pills {
    pub fn new() -> Self {
        Self(std::array::from_fn(|_| ScrollHandle::new()))
    }
}

fn ids(parts: &[i32]) -> String {
    parts
        .iter()
        .map(i32::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

pub(super) fn parts_label(parts: Option<&[i32]>, count: i32) -> String {
    match parts {
        None if count == 1 => "0".into(),
        None => format!("All {count}"),
        Some(ps) if ps.len() <= 6 => ids(ps),
        Some(ps) => format!("{} of {count}", ps.len()),
    }
}

pub(super) fn start_label(s: &Start) -> String {
    match s {
        Start::Tail(n) => format!("Last {n} offsets"),
        Start::Offset(n) => format!("Offset {n}"),
        Start::Timestamp(ms) => format_local_human(*ms),
        Start::Earliest => "Earliest".into(),
        Start::Latest => "End".into(),
        Start::Group(g) => format!("Group {g}"),
    }
}

pub(super) fn stop_label(s: Stop) -> String {
    match s {
        Stop::Follow => "Follow".into(),
        Stop::End => "Current end".into(),
        Stop::Before(ms) => format!("Before {}", format_local_human(ms)),
        Stop::Count(n) => format!("{n} offsets"),
    }
}

fn time(input: &str, label: &str, now: i64) -> Result<i64, String> {
    if input.trim().is_empty() {
        return Err(format!("Enter {label}, such as -15m."));
    }
    // Negative times are special ListOffsets selectors, never timestamps.
    parse_timestamp(input, now)
        .ok()
        .filter(|&t| t >= 0)
        .ok_or_else(|| format!("Enter {label} on or after 1970-01-01 UTC."))
}

fn positive(input: &str, what: &str) -> Result<i64, String> {
    input
        .trim()
        .parse()
        .ok()
        .filter(|&n: &i64| n > 0)
        .ok_or_else(|| format!("Enter a positive number of {what}."))
}

/// An open pill: a draft of one part of the read.
pub(super) struct Pop {
    pub kind: Kind,
    mode: &'static str,
    focus: FocusHandle,
    count: i32,
    parts: BTreeSet<i32>,
    /// Partition IDs as text, for topics too large to list.
    parts_text: Field,
    key: Field,
    tail: Field,
    offset: Field,
    from: Field,
    group: Field,
    before: Field,
    limit: Field,
    submitted: bool,
}

impl Pop {
    fn new(kind: Kind, read: &ReadSpec, count: i32, cx: &mut Context<KafApp>) -> Self {
        let (mut tail, mut offset, mut from, mut group) = (
            RECENT.to_string(),
            "0".to_string(),
            "-15m".to_string(),
            String::new(),
        );
        let start = match &read.start {
            Start::Tail(n) => {
                tail = n.to_string();
                "tail"
            }
            Start::Offset(n) => {
                offset = n.to_string();
                "offset"
            }
            Start::Timestamp(ms) => {
                from = format_go_local(*ms);
                "time"
            }
            Start::Group(g) => {
                group = g.clone();
                "group"
            }
            Start::Earliest => "earliest",
            Start::Latest => "latest",
        };
        let (mut before, mut limit) = ("-5m".to_string(), RECENT.to_string());
        let stop = match read.stop {
            Stop::Follow => "follow",
            Stop::End => "end",
            Stop::Before(ms) => {
                before = format_go_local(ms);
                "before"
            }
            Stop::Count(n) => {
                limit = n.to_string();
                "count"
            }
        };
        let parts: BTreeSet<i32> = match &read.partitions {
            Some(ps) => ps.iter().copied().collect(),
            None => (0..count).collect(),
        };
        let parts_text = read.partitions.as_deref().map(ids).unwrap_or_default();
        Self {
            kind,
            mode: if kind == Kind::Stop { stop } else { start },
            focus: cx.focus_handle(),
            count,
            parts,
            parts_text: Field::new(
                "Partitions (blank for all)",
                format!("0, 1, …, {}", count - 1),
                &parts_text,
                cx,
            ),
            key: Field::new("Partition of a key", "order-1234", "", cx),
            tail: Field::new("Offsets per partition", "100", &tail, cx),
            offset: Field::new("Offset", "0", &offset, cx),
            from: Field::new("From", "-15m, 17:05, RFC 3339, epoch ms", &from, cx),
            group: Field::new("Group", "billing", &group, cx),
            before: Field::new("Before", "-5m, 17:10, RFC 3339, epoch ms", &before, cx),
            limit: Field::new("Offsets per partition", "100", &limit, cx),
            submitted: false,
        }
    }

    fn listed(&self) -> bool {
        self.count <= 128
    }

    fn modes(&self) -> &'static [(&'static str, &'static str, &'static str)] {
        if self.kind == Kind::Stop {
            &STOPS
        } else {
            &STARTS
        }
    }

    /// The input of the selected mode, if it takes one.
    fn input(&self) -> Option<&Field> {
        match (self.kind, self.mode) {
            (Kind::Partitions, _) if !self.listed() => Some(&self.parts_text),
            (Kind::Partitions, _) => None,
            (_, "tail") => Some(&self.tail),
            (_, "offset") => Some(&self.offset),
            (_, "time") => Some(&self.from),
            (_, "group") => Some(&self.group),
            (_, "before") => Some(&self.before),
            (_, "count") => Some(&self.limit),
            _ => None,
        }
    }

    fn fields(&self) -> Vec<&Field> {
        match self.kind {
            Kind::Partitions => self.input().into_iter().chain([&self.key]).collect(),
            _ => self.input().into_iter().collect(),
        }
    }

    /// The read with this draft applied.
    fn build(&self, cur: &ReadSpec, cx: &App) -> Result<ReadSpec, String> {
        let mut read = cur.clone();
        match self.kind {
            Kind::Partitions => {
                let parts: Vec<i32> = if self.listed() {
                    self.parts.iter().copied().collect()
                } else {
                    let text = self.parts_text.text(cx);
                    if text.trim().is_empty() {
                        (0..self.count).collect()
                    } else {
                        let mut ps = text
                            .split(',')
                            .map(|id| {
                                id.trim()
                                    .parse::<i32>()
                                    .ok()
                                    .filter(|p| (0..self.count).contains(p))
                                    .ok_or_else(|| {
                                        format!("Partitions are 0 to {}.", self.count - 1)
                                    })
                            })
                            .collect::<Result<Vec<_>, _>>()?;
                        ps.sort_unstable();
                        ps.dedup();
                        ps
                    }
                };
                if parts.is_empty() {
                    return Err("Select at least one partition.".into());
                }
                read.partitions = (parts.len() < self.count as usize).then_some(parts);
            }
            Kind::Start => {
                read.start = match self.mode {
                    "tail" => Start::Tail(positive(&self.tail.text(cx), "offsets")?),
                    "offset" => Start::Offset(
                        self.offset
                            .text(cx)
                            .trim()
                            .parse()
                            .ok()
                            .filter(|&n: &i64| n >= 0)
                            .ok_or("Enter an offset of 0 or greater.")?,
                    ),
                    "time" => {
                        Start::Timestamp(time(&self.from.text(cx), "a start time", now_ms())?)
                    }
                    "group" => {
                        let g = self.group.text(cx).trim().to_string();
                        if g.is_empty() {
                            return Err("Enter a consumer group.".into());
                        }
                        Start::Group(g)
                    }
                    "earliest" => Start::Earliest,
                    _ => Start::Latest,
                };
            }
            Kind::Stop => {
                read.stop = match self.mode {
                    "follow" => Stop::Follow,
                    "end" => Stop::End,
                    "before" => Stop::Before(time(&self.before.text(cx), "an end time", now_ms())?),
                    _ => Stop::Count(positive(&self.limit.text(cx), "offsets")?),
                };
            }
        }
        if let (Start::Timestamp(from), Stop::Before(to)) = (&read.start, read.stop)
            && to <= *from
        {
            return Err("Before must be later than the start time.".into());
        }
        Ok(read)
    }

    /// The partition the typed key maps to, with the cluster's partitioner.
    fn key_partition(&self, strategy: Strategy, cx: &App) -> Option<i32> {
        let key = self.key.text(cx);
        if key.is_empty() {
            return None;
        }
        strategy.partition_for_key(key.as_bytes(), self.count)
    }
}

impl KafApp {
    pub(super) fn open_read(&mut self, kind: Kind, w: &mut Window, cx: &mut Context<Self>) {
        let Some(m) = &self.msgs else { return };
        let pop = Pop::new(kind, &m.read, m.topic.partitions, cx);
        match pop.input() {
            Some(f) => f.focus(w, cx),
            None => w.focus(&pop.focus, cx),
        }
        self.read_pop = Some(pop);
        cx.notify();
    }

    fn toggle_read(&mut self, kind: Kind, w: &mut Window, cx: &mut Context<Self>) {
        if self.read_pop.as_ref().is_some_and(|p| p.kind == kind) {
            self.close_read(w, cx);
        } else {
            self.open_read(kind, w, cx);
        }
    }

    pub(super) fn close_read(&mut self, w: &mut Window, cx: &mut Context<Self>) {
        self.read_pop = None;
        w.focus(&self.browse_focus, cx);
        cx.notify();
    }

    fn apply_read(&mut self, w: &mut Window, cx: &mut Context<Self>) {
        let (Some(p), Some(m)) = (&mut self.read_pop, &self.msgs) else {
            return;
        };
        let Ok(read) = p.build(&m.read, cx) else {
            p.submitted = true;
            cx.notify();
            return;
        };
        // A read the user chose drops the group-jump context.
        self.start_read(m.topic.clone(), read, None, cx);
        self.close_read(w, cx);
    }

    /// Alt-Left/Right: the neighbouring pill; the draft of this one is dropped.
    fn switch_pill(&mut self, delta: isize, w: &mut Window, cx: &mut Context<Self>) {
        if let Some(kind) = self.read_pop.as_ref().map(|p| p.kind.step(delta)) {
            self.open_read(kind, w, cx);
        }
    }

    fn step_read(&mut self, delta: isize, w: &mut Window, cx: &mut Context<Self>) {
        let Some(p) = &self.read_pop else { return };
        if p.kind == Kind::Partitions {
            return;
        }
        let modes = p.modes();
        let i = modes.iter().position(|(v, ..)| *v == p.mode).unwrap_or(0);
        let mode = modes[(i as isize + delta).rem_euclid(modes.len() as isize) as usize].0;
        self.pick_mode(mode, w, cx);
    }

    fn pick_mode(&mut self, mode: &'static str, w: &mut Window, cx: &mut Context<Self>) {
        let Some(p) = &mut self.read_pop else { return };
        p.mode = mode;
        p.submitted = false;
        match p.input() {
            Some(f) => f.focus(w, cx),
            None => w.focus(&p.focus, cx),
        }
        cx.notify();
    }

    pub(super) fn toggle_partition(&mut self, part: Option<i32>, cx: &mut Context<Self>) {
        let Some(p) = &mut self.read_pop else { return };
        match part {
            None if p.parts.len() == p.count as usize => p.parts.clear(),
            None => p.parts = (0..p.count).collect(),
            Some(id) if !p.parts.remove(&id) => {
                p.parts.insert(id);
            }
            Some(_) => {}
        }
        p.submitted = false;
        cx.notify();
    }

    pub(super) fn only_partition(&mut self, id: i32, cx: &mut Context<Self>) {
        let Some(p) = &mut self.read_pop else { return };
        p.parts = BTreeSet::from([id]);
        if let Some(input) = p.parts_text.text_input() {
            input.update(cx, |t, cx| t.set_text(&id.to_string(), cx));
        }
        cx.notify();
    }

    /// The cluster's partitioner, for key lookups (RFC 0006).
    fn strategy(&self) -> Strategy {
        self.clusters
            .get(self.cluster)
            .and_then(|c| c.partitioner.as_deref())
            .unwrap_or("java")
            .parse()
            .unwrap_or_else(|_| "java".parse().expect("java partitioner"))
    }

    /// The Read row: one pill per part of the read, then the ranges.
    pub(super) fn read_bar(
        &self,
        m: &Messages,
        t: &Theme,
        w: &Window,
        cx: &mut Context<Self>,
    ) -> Div {
        let open = self.read_pop.as_ref().map(|p| p.kind);
        let pill = |kind: Kind, label: &'static str, value: String| {
            let on = open == Some(kind);
            div()
                .id(("read-pill", kind.ix()))
                .debug_selector(move || format!("read-{label}"))
                .role(Role::Button)
                .aria_label(format!("{label}: {value}"))
                .aria_expanded(on)
                .track_scroll(&self.read_pills.0[kind.ix()])
                .h(px(28.))
                .px_2p5()
                .flex()
                .items_center()
                .gap_1p5()
                .rounded(px(6.))
                .border_1()
                .border_color(if on { t.accent } else { t.border_strong })
                .bg(t.surface)
                .hover(|s| s.border_color(t.accent))
                .cursor_pointer()
                .text_size(px(size::SM))
                .on_click(
                    cx.listener(move |this, _: &ClickEvent, w, cx| this.toggle_read(kind, w, cx)),
                )
                .child(div().text_color(t.text_muted).child(label))
                .child(
                    div()
                        .font_weight(FontWeight::MEDIUM)
                        .text_color(t.text)
                        .font_features(tnum())
                        .child(value),
                )
                .child(icon(Icon::ChevronDown, 12., t.text_faint))
        };
        let count = m.topic.partitions;
        let row = div()
            .flex()
            .flex_none()
            .items_center()
            .gap_2()
            .px_6()
            .pb_1p5()
            .child(lane(t, Icon::Database, "Read"))
            .child(pill(
                Kind::Partitions,
                "Partitions",
                parts_label(m.read.partitions.as_deref(), count),
            ))
            .child(pill(Kind::Start, "From", start_label(&m.read.start)))
            .child(pill(Kind::Stop, "To", stop_label(m.read.stop)))
            .children(
                self.read_pop
                    .as_ref()
                    .map(|p| self.render_pop(p, m, t, w, cx)),
            );
        div()
            .flex()
            .flex_col()
            .flex_none()
            .child(row)
            .children((!m.ranges.is_empty()).then(|| ranges(m, t)))
    }

    fn render_pop(
        &self,
        p: &Pop,
        m: &Messages,
        t: &Theme,
        w: &Window,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let target = self.read_pills.0[p.kind.ix()].bounds();
        let title = match p.kind {
            Kind::Partitions => "Partitions",
            Kind::Start => "From: where each partition starts",
            Kind::Stop => "To: where each partition stops",
        };
        let mut body = div().flex().flex_col().gap_0p5();
        match p.kind {
            Kind::Partitions if p.listed() => {
                let all = p.parts.len() == p.count as usize;
                body = body
                    .child(check_row(
                        t,
                        "part-all",
                        "All partitions".into(),
                        None,
                        all,
                        cx.listener(|this, _: &ClickEvent, _, cx| this.toggle_partition(None, cx)),
                    ))
                    .child(
                        div()
                            .id("partition-list")
                            .max_h(px(260.))
                            .overflow_y_scroll()
                            .children((0..p.count).map(|id| {
                                let range = m.ranges.iter().find(|r| r.partition == id).map(|r| {
                                    format!(
                                        "{}–{}",
                                        format_thousands(r.low as u64),
                                        format_thousands(r.high as u64)
                                    )
                                });
                                check_row(
                                    t,
                                    format!("part-{id}"),
                                    format!("Partition {id}"),
                                    range,
                                    p.parts.contains(&id),
                                    cx.listener(move |this, _: &ClickEvent, _, cx| {
                                        this.toggle_partition(Some(id), cx)
                                    }),
                                )
                                .child(
                                    div()
                                        .w(px(8.))
                                        .h(px(8.))
                                        .rounded_full()
                                        .bg(t.partition_color(id)),
                                )
                            })),
                    );
            }
            Kind::Partitions => {}
            _ => {
                for &(mode, label, hint) in p.modes() {
                    let on = p.mode == mode;
                    body = body.child(
                        div()
                            .id(mode)
                            .debug_selector(move || format!("read-mode-{mode}"))
                            .role(Role::RadioButton)
                            .aria_label(label)
                            .aria_toggled(if on { Toggled::True } else { Toggled::False })
                            .h(px(28.))
                            .px_2()
                            .flex()
                            .items_center()
                            .gap_2()
                            .rounded(px(5.))
                            .when(on, |el| el.bg(t.selection))
                            .hover(|s| s.bg(t.hover))
                            .cursor_pointer()
                            .on_click(cx.listener(move |this, _: &ClickEvent, w, cx| {
                                this.pick_mode(mode, w, cx)
                            }))
                            .child(
                                div()
                                    .size(px(12.))
                                    .rounded_full()
                                    .border_1()
                                    .border_color(if on { t.accent } else { t.border_strong })
                                    .when(on, |el| el.bg(t.accent)),
                            )
                            .child(div().flex_1().child(label))
                            .child(
                                div()
                                    .text_size(px(size::XS))
                                    .text_color(t.text_faint)
                                    .font_family(MONO_FONT)
                                    .child(hint),
                            ),
                    );
                }
            }
        }
        let error = p.submitted.then(|| p.build(&m.read, cx).err()).flatten();
        let key_hit = (p.kind == Kind::Partitions)
            .then(|| p.key_partition(self.strategy(), cx))
            .flatten();
        let panel = div()
            .id("read-pop")
            .key_context("Editor")
            .track_focus(&p.focus)
            .occlude()
            .w(px(360.))
            .p_3()
            .flex()
            .flex_col()
            .gap_2()
            .bg(t.surface_raised)
            .border_1()
            .border_color(t.border_strong)
            .rounded(px(8.))
            .shadow_md()
            .text_size(px(size::SM))
            .cursor_default()
            .on_mouse_down_out(cx.listener(move |this, e: &gpui::MouseDownEvent, w, cx| {
                if !target.contains(&e.position) {
                    this.close_read(w, cx);
                }
            }))
            .on_mouse_down(MouseButton::Left, |_, _, cx| cx.stop_propagation())
            .on_action(cx.listener(|this, _: &Back, w, cx| this.close_read(w, cx)))
            .on_action(cx.listener(|this, _: &Confirm, w, cx| this.apply_read(w, cx)))
            .on_action(cx.listener(|this, _: &Submit, w, cx| this.apply_read(w, cx)))
            .on_action(cx.listener(|this, _: &PrevPill, w, cx| this.switch_pill(-1, w, cx)))
            .on_action(cx.listener(|this, _: &NextPill, w, cx| this.switch_pill(1, w, cx)))
            .on_action(cx.listener(|this, _: &Up, w, cx| this.step_read(-1, w, cx)))
            .on_action(cx.listener(|this, _: &Down, w, cx| this.step_read(1, w, cx)))
            .on_action(cx.listener(|this, _: &EditorNext, w, cx| {
                if let Some(p) = &this.read_pop {
                    Field::step(p.fields(), false, w, cx);
                }
            }))
            .on_action(cx.listener(|this, _: &EditorPrev, w, cx| {
                if let Some(p) = &this.read_pop {
                    Field::step(p.fields(), true, w, cx);
                }
            }))
            .child(
                div()
                    .text_size(px(size::XS))
                    .text_color(t.text_muted)
                    .child(title),
            )
            .child(body)
            .children(p.input().map(|f| f.render(t, w, cx, false)))
            .when(p.kind == Kind::Partitions, |el| {
                el.child(p.key.render(t, w, cx, false))
                    .children(key_hit.map(|id| {
                        div()
                            .flex()
                            .items_center()
                            .gap_2()
                            .text_color(t.text_muted)
                            .child(format!("→ partition {id}"))
                            .child(
                                button(
                                    t,
                                    "read-only-key",
                                    &format!("Only {id}"),
                                    None,
                                    BtnKind::Ghost,
                                    true,
                                )
                                .on_click(cx.listener(
                                    move |this, _: &ClickEvent, _, cx| this.only_partition(id, cx),
                                )),
                            )
                    }))
            })
            .children(error.map(|e| div().text_color(t.danger).child(e)))
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap_2()
                    .pt_2()
                    .border_t_1()
                    .border_color(t.border)
                    .child(
                        div()
                            .flex_1()
                            .text_size(px(size::XS))
                            .text_color(t.text_faint)
                            .child("Restarts the read · filters stay"),
                    )
                    .child(
                        button(t, "read-cancel", "Cancel", None, BtnKind::Ghost, true).on_click(
                            cx.listener(|this, _: &ClickEvent, w, cx| this.close_read(w, cx)),
                        ),
                    )
                    .child(
                        button(t, "read-apply", "Apply", None, BtnKind::Primary, true)
                            .child(kbd(t, "↵"))
                            .on_click(
                                cx.listener(|this, _: &ClickEvent, w, cx| this.apply_read(w, cx)),
                            ),
                    ),
            );
        deferred(
            anchored()
                .attach(target, Anchor::BottomLeft)
                .offset(point(px(0.), px(6.)))
                .snap_to_window_with_margin(px(8.))
                .child(panel),
        )
        .with_priority(1)
        .into_any_element()
    }
}

impl KafApp {
    /// The Filter row: committed terms as chips, then the input. Filters
    /// check buffered records and never restart the read.
    pub(super) fn filter_row(
        &self,
        t: &Theme,
        info: Option<AnyElement>,
        w: &Window,
        cx: &mut Context<Self>,
    ) -> Div {
        let input = &self.msg_filter;
        let focused = input.read(cx).focus_handle(cx).is_focused(w);
        let text = input.read(cx).text().to_string();
        let error = self.msg_filter_error.clone();
        let chips = self.msg_terms.iter().enumerate().map(|(i, term)| {
            let color = if term.negated { t.danger } else { t.accent };
            div()
                .id(("filter-term", i))
                .debug_selector(move || format!("filter-term-{i}"))
                .h(px(22.))
                .pl_2()
                .pr_1()
                .flex()
                .flex_none()
                .items_center()
                .gap_1()
                .rounded(px(4.))
                .bg(color.opacity(0.12))
                .border_1()
                .border_color(color.opacity(0.35))
                .font_family(MONO_FONT)
                .text_size(px(size::XS))
                .text_color(t.text)
                .child(term.text.clone())
                .child(
                    div()
                        .id(("filter-term-x", i))
                        .role(Role::Button)
                        .aria_label(format!("Remove filter {}", term.text))
                        .rounded(px(3.))
                        .hover(|s| s.bg(t.hover))
                        .cursor_pointer()
                        .on_click(cx.listener(move |this, _: &ClickEvent, _, cx| {
                            this.remove_filter_term(Some(i), cx)
                        }))
                        .child(icon(Icon::X, 12., t.text_muted)),
                )
        });
        let empty = self.msg_terms.is_empty() && text.is_empty();
        let box_ = div()
            .id("message-filter")
            .flex_1()
            .min_w_0()
            .min_h(px(30.))
            .px_2()
            .py_0p5()
            .flex()
            .flex_wrap()
            .items_center()
            .gap_1p5()
            .rounded(px(6.))
            .border_1()
            .bg(t.surface)
            .border_color(match (&error, focused) {
                (Some(_), _) => t.danger,
                (None, true) => t.accent,
                (None, false) => t.border_strong,
            })
            .cursor_text()
            .on_click({
                let focus = input.read(cx).focus_handle(cx);
                move |_, w, cx| w.focus(&focus, cx)
            })
            .on_action(cx.listener(|this, _: &Confirm, w, cx| this.commit_filter(w, cx)))
            // Backspace in an empty box removes the last chip.
            .capture_action(cx.listener(|this, _: &crate::input::Backspace, _, cx| {
                if this.msg_filter.read(cx).text().is_empty() && !this.msg_terms.is_empty() {
                    cx.stop_propagation();
                    let last = this.msg_terms.len() - 1;
                    this.remove_filter_term(Some(last), cx);
                }
            }))
            .children(chips)
            .child(
                div()
                    .flex_1()
                    .min_w(px(160.))
                    .font_family(MONO_FONT)
                    .text_size(px(size::SM))
                    .line_height(px(18.))
                    .child(input.clone()),
            )
            .when(!focused && empty, |el| el.child(kbd(t, "/")));
        div()
            .flex()
            .flex_none()
            .items_center()
            .gap_2()
            .px_6()
            .pb_3()
            .child(lane(t, Icon::Filter, "Filter"))
            .child(box_)
            .child(
                div()
                    .w(px(150.))
                    .flex_none()
                    .text_size(px(size::XS))
                    .truncate()
                    .children(error.map(|e| div().text_color(t.danger).child(e)))
                    .children(info),
            )
    }
}

/// The label in front of a row of the message toolbar.
pub(super) fn lane(t: &Theme, ic: Icon, label: &'static str) -> Div {
    div()
        .w(px(64.))
        .flex_none()
        .flex()
        .items_center()
        .gap_1p5()
        .text_size(px(size::XS))
        .font_weight(FontWeight::SEMIBOLD)
        .text_color(t.text_faint)
        .child(icon(ic, 12., t.text_faint))
        .child(label)
}

fn check_row(
    t: &Theme,
    id: impl Into<SharedString>,
    label: String,
    detail: Option<String>,
    on: bool,
    click: impl Fn(&ClickEvent, &mut Window, &mut App) + 'static,
) -> Stateful<Div> {
    let id: SharedString = id.into();
    let selector = id.to_string();
    div()
        .id(id)
        .debug_selector(move || selector.clone())
        .role(Role::CheckBox)
        .aria_label(label.clone())
        .aria_toggled(if on { Toggled::True } else { Toggled::False })
        .h(px(26.))
        .px_2()
        .flex()
        .items_center()
        .gap_2()
        .rounded(px(5.))
        .hover(|s| s.bg(t.hover))
        .cursor_pointer()
        .on_click(click)
        .child(
            div()
                .size(px(14.))
                .flex_none()
                .rounded(px(3.))
                .border_1()
                .border_color(if on { t.accent } else { t.border_strong })
                .when(on, |el| {
                    el.bg(t.accent).child(icon(Icon::Check, 12., t.accent_text))
                }),
        )
        .child(div().flex_1().child(label))
        .children(detail.map(|d| {
            div()
                .text_size(px(size::XS))
                .text_color(t.text_faint)
                .font_family(MONO_FONT)
                .font_features(tnum())
                .child(d)
        }))
}

/// Where each partition is read: log start to end, the read window and how
/// far it got. Large reads show the first few partitions.
fn ranges(m: &Messages, t: &Theme) -> Div {
    const SHOWN: usize = 8;
    let bar = |r: &ReadRange| {
        let pos = m.next.get(&r.partition).copied().unwrap_or(r.start);
        let high = r.high.max(pos).max(r.low + 1);
        let span = (high - r.low) as f32;
        let at = |o: i64| ((o - r.low) as f32 / span).clamp(0., 1.);
        let (a, b) = (at(r.start), at(pos).max(at(r.start) + 0.02));
        let width = 96.;
        div()
            .flex()
            .items_center()
            .gap_1p5()
            .child(
                div()
                    .text_color(t.partition_color(r.partition))
                    .child(format!("P{}", r.partition)),
            )
            .child(
                div()
                    .relative()
                    .w(px(width))
                    .h(px(6.))
                    .rounded(px(3.))
                    .bg(t.border)
                    .child(
                        div()
                            .absolute()
                            .top_0()
                            .bottom_0()
                            .left(px(a * width))
                            .w(px(((b - a) * width).max(2.)))
                            .rounded(px(3.))
                            .bg(t.accent),
                    ),
            )
            .child(format!(
                "{}→{}",
                format_thousands(r.start as u64),
                if r.end.is_none() && pos >= r.high {
                    "live".to_string()
                } else {
                    format_thousands(pos as u64)
                }
            ))
    };
    let rest = m.ranges.len().saturating_sub(SHOWN);
    div()
        .flex()
        .flex_wrap()
        .items_center()
        .gap_x_4()
        .gap_y_1()
        .pl(px(24. + 64. + 8.))
        .pr_6()
        .pb_2()
        .text_size(px(size::XS))
        .font_family(MONO_FONT)
        .font_features(tnum())
        .text_color(t.text_muted)
        .children(m.ranges.iter().take(SHOWN).map(bar))
        .when(rest > 0, |el| el.child(format!("+{rest} partitions")))
}
