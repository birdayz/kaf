//! Message read position and partition selection. Editing the draft leaves
//! the current stream alone until Apply starts a new session.

use kaf_core::time::{format_go_local, format_local_human, now_ms, parse_timestamp};

use super::editor::{Field, SUBMIT_KEY, row};
use super::widgets::{BtnKind, button, modal};
use super::*;

// Offsets, not a guaranteed number of records (compaction, audit C6).
const RECENT: i64 = 100;

pub(super) fn recent() -> MessageQuery {
    MessageQuery::from(StartOffset::Tail(RECENT))
}

fn ids(parts: &[i32]) -> String {
    parts
        .iter()
        .map(i32::to_string)
        .collect::<Vec<_>>()
        .join(", ")
}

fn summary(q: &MessageQuery, count: i32) -> String {
    let parts = match q.partitions.as_deref() {
        None if count == 1 => "Partition 0".into(),
        None => format!("All {count} partitions"),
        Some([p]) => format!("Partition {p}"),
        Some(ps) if ps.len() <= 6 => format!("Partitions {}", ids(ps)),
        Some(ps) => format!("{} of {count} partitions", ps.len()),
    };
    let start = match q.start {
        StartOffset::Tail(1) => "Last offset per partition".into(),
        StartOffset::Tail(n) => format!("Last {n} offsets per partition"),
        StartOffset::Earliest => "Earliest available".into(),
        StartOffset::Latest => "New records only".into(),
        StartOffset::Offset(n) => format!("From offset {n}"),
        StartOffset::Timestamp(ms) => format!("From {}", format_local_human(ms)),
    };
    let until = q
        .until
        .map(|ms| format!(" until {}", format_local_human(ms)))
        .unwrap_or_default();
    format!("{parts}  ·  {start}{until}")
}

fn partitions(input: &str, count: i32) -> Result<Option<Vec<i32>>, String> {
    if input.trim().is_empty() {
        return Ok(None);
    }
    let mut parts = Vec::new();
    for id in input.split(',') {
        let p = id
            .trim()
            .parse::<i32>()
            .ok()
            .filter(|p| (0..count).contains(p))
            .ok_or_else(|| {
                format!(
                    "Enter partition IDs from 0 to {}, separated by commas.",
                    count - 1
                )
            })?;
        parts.push(p);
    }
    parts.sort_unstable();
    parts.dedup();
    Ok(Some(parts))
}

fn time(input: &str, label: &str, now: i64) -> Result<i64, String> {
    if input.trim().is_empty() {
        return Err("Enter a start time, such as -15m.".into());
    }
    // Negative times are special ListOffsets selectors, never timestamps.
    parse_timestamp(input, now)
        .ok()
        .filter(|&t| t >= 0)
        .ok_or_else(|| format!("{label} must be a valid time on or after 1970-01-01 UTC."))
}

pub(super) struct Dialog {
    mode: Field,
    parts: Field,
    tail: Field,
    offset: Field,
    from: Field,
    until: Field,
    count: i32,
    submitted: bool,
}

impl Dialog {
    fn new(q: &MessageQuery, count: i32, cx: &mut Context<KafApp>) -> Self {
        let mut tail = RECENT.to_string();
        let mut offset = String::new();
        let mut from = String::new();
        let mode = match q.start {
            StartOffset::Tail(n) => {
                tail = n.to_string();
                "tail"
            }
            StartOffset::Offset(n) => {
                offset = n.to_string();
                "offset"
            }
            StartOffset::Timestamp(ms) => {
                from = format_go_local(ms);
                "time"
            }
            StartOffset::Earliest => "earliest",
            StartOffset::Latest => "latest",
        };
        let options = [
            ("tail", "Recent offsets"),
            ("offset", "Offset"),
            ("time", "Time"),
            ("earliest", "Earliest available"),
            ("latest", "New records only"),
        ]
        .map(|(v, label)| (v.into(), label.into()))
        .into();
        let selected = q.partitions.as_deref().map(ids).unwrap_or_default();
        // Avoid building a menu with thousands of rows for large topics.
        let parts = if count <= 128 {
            let mut options = vec![(String::new(), "All partitions".to_string())];
            options.extend((0..count).map(|p| (p.to_string(), format!("Partition {p}"))));
            Field::dropdown("Partitions", options, &selected, true, cx)
        } else {
            Field::new(
                "Partitions (blank for all)",
                format!("0, 1, …, {}", count - 1),
                &selected,
                cx,
            )
        };
        Self {
            mode: Field::dropdown("Start from", options, mode, false, cx),
            parts,
            tail: Field::new("Offsets per partition", "100", &tail, cx),
            offset: Field::new("Starting offset", "0", &offset, cx),
            from: Field::new("From (inclusive)", "e.g. -15m", &from, cx),
            until: Field::new(
                "Until (exclusive)",
                "Optional",
                &q.until.map(format_go_local).unwrap_or_default(),
                cx,
            ),
            count,
            submitted: false,
        }
    }

    fn inputs(&self, cx: &App) -> Vec<&Field> {
        match self.mode.text(cx).as_str() {
            "tail" => vec![&self.tail],
            "offset" => vec![&self.offset],
            "time" => vec![&self.from, &self.until],
            _ => Vec::new(),
        }
    }

    fn query(&self, cx: &App) -> Result<MessageQuery, String> {
        let mut until = None;
        let start = match self.mode.text(cx).as_str() {
            "tail" => StartOffset::Tail(
                self.tail
                    .text(cx)
                    .trim()
                    .parse()
                    .ok()
                    .filter(|&n| n > 0)
                    .ok_or("Enter a positive number of offsets per partition.")?,
            ),
            "offset" => StartOffset::Offset(
                self.offset
                    .text(cx)
                    .trim()
                    .parse()
                    .ok()
                    .filter(|&n| n >= 0)
                    .ok_or("Enter an offset of 0 or greater.")?,
            ),
            "time" => {
                let now = now_ms();
                let from = time(&self.from.text(cx), "From", now)?;
                let end = self.until.text(cx);
                if !end.trim().is_empty() {
                    let to = time(&end, "Until", now)?;
                    if to <= from {
                        return Err("Until must be later than From.".into());
                    }
                    until = Some(to);
                }
                StartOffset::Timestamp(from)
            }
            "earliest" => StartOffset::Earliest,
            "latest" => StartOffset::Latest,
            _ => unreachable!("start dropdown"),
        };
        Ok(MessageQuery {
            start,
            partitions: partitions(&self.parts.text(cx), self.count)?,
            until,
        })
    }
}

impl KafApp {
    pub(super) fn open_query(&mut self, reset: bool, w: &mut Window, cx: &mut Context<Self>) {
        if let Some(m) = &self.msgs {
            let defaults = recent();
            let query = if reset { &defaults } else { &m.query };
            let d = Dialog::new(query, m.topic.partitions, cx);
            d.mode.focus(w, cx);
            self.query_dialog = Some(d);
        }
    }

    fn close_query(&mut self, w: &mut Window, cx: &mut Context<Self>) {
        self.query_dialog = None;
        w.focus(&self.browse_focus, cx);
        cx.notify();
    }

    fn apply_query(&mut self, w: &mut Window, cx: &mut Context<Self>) {
        let (Some(d), Some(m)) = (&mut self.query_dialog, &self.msgs) else {
            return;
        };
        let Ok(query) = d.query(cx) else {
            d.submitted = true;
            cx.notify();
            return;
        };
        self.run_query(m.topic.clone(), query, None, cx);
        self.close_query(w, cx);
    }

    fn step_query(&self, back: bool, w: &mut Window, cx: &mut Context<Self>) {
        if let Some(d) = &self.query_dialog {
            let fields = [&d.mode, &d.parts].into_iter().chain(d.inputs(cx));
            Field::step(fields, back, w, cx);
        }
    }

    pub(super) fn query_bar(&self, m: &Messages, t: &Theme, cx: &mut Context<Self>) -> Div {
        div()
            .flex()
            .flex_none()
            .items_center()
            .gap_3()
            .px_6()
            .pb_3()
            .text_size(px(size::SM))
            .text_color(t.text_muted)
            .child(
                button(
                    t,
                    "message-query",
                    "Query",
                    Some(Icon::Filter),
                    BtnKind::Default,
                    true,
                )
                .role(Role::Button)
                .aria_label("Query messages")
                .child(kbd(t, "Q"))
                .on_click(cx.listener(|this, _: &ClickEvent, w, cx| this.open_query(false, w, cx))),
            )
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .truncate()
                    .child(summary(&m.query, m.topic.partitions)),
            )
    }

    pub(super) fn render_query_dialog(
        &self,
        t: &Theme,
        w: &Window,
        cx: &mut Context<Self>,
    ) -> Option<AnyElement> {
        let d = self.query_dialog.as_ref()?;
        let inputs = d.inputs(cx);
        let help = match d.mode.text(cx).as_str() {
            "tail" => "Read the latest offsets in each partition, then follow new records.",
            "offset" => "Each partition starts at this offset or the nearest available boundary.",
            "time" => {
                "Enter a local date and time, RFC 3339 timestamp, epoch milliseconds or relative time like -15m. Set Until for a snapshot of existing records."
            }
            "earliest" => {
                "Reading from the beginning can fill the buffer before newer records arrive."
            }
            _ => "Skip existing records and follow new ones.",
        };
        let panel = div()
            .id("query-dialog")
            .key_context("Editor")
            .flex()
            .flex_col()
            .p_5()
            .gap_4()
            .on_action(cx.listener(|this, _: &Back, w, cx| this.close_query(w, cx)))
            .on_action(cx.listener(|this, _: &EditorNext, w, cx| this.step_query(false, w, cx)))
            .on_action(cx.listener(|this, _: &EditorPrev, w, cx| this.step_query(true, w, cx)))
            .on_action(cx.listener(|this, _: &Confirm, w, cx| this.apply_query(w, cx)))
            .on_action(cx.listener(|this, _: &Submit, w, cx| this.apply_query(w, cx)))
            .child(
                div()
                    .text_size(px(size::XL))
                    .font_weight(FontWeight::SEMIBOLD)
                    .child("Query messages"),
            )
            .child(
                row()
                    .child(d.mode.render(t, w, cx, false))
                    .child(d.parts.render(t, w, cx, false)),
            )
            .when(!inputs.is_empty(), |el| {
                el.child(row().children(inputs.into_iter().map(|f| f.render(t, w, cx, false))))
            })
            .child(
                div()
                    .text_size(px(size::SM))
                    .text_color(t.text_muted)
                    .child(help),
            )
            .when(d.submitted, |el| {
                el.children(
                    d.query(cx)
                        .err()
                        .map(|e| div().text_color(t.danger).child(e)),
                )
            })
            .child(
                row()
                    .child(
                        button(t, "query-reset", "Reset", None, BtnKind::Ghost, true).on_click(
                            cx.listener(|this, _: &ClickEvent, w, cx| {
                                this.open_query(true, w, cx);
                            }),
                        ),
                    )
                    .child(div().flex_1())
                    .child(
                        button(t, "query-cancel", "Cancel", None, BtnKind::Default, true).on_click(
                            cx.listener(|this, _: &ClickEvent, w, cx| this.close_query(w, cx)),
                        ),
                    )
                    .child(
                        button(t, "query-apply", "Apply", None, BtnKind::Primary, true)
                            .child(SUBMIT_KEY)
                            .on_click(
                                cx.listener(|this, _: &ClickEvent, w, cx| this.apply_query(w, cx)),
                            ),
                    ),
            );
        Some(modal(t, 560., panel).into_any_element())
    }
}
