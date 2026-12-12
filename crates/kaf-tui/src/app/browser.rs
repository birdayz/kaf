//! The message browser's interactions: find, fold, partitions, export,
//! ordering and links to schemas.

use crossterm::event::{KeyCode, KeyEvent};
use kaf_core::browse::RecordOrder;
use kaf_core::record::format::to_jsonl;

use super::{App, Effect, ListId, Overlay, Page, Picker, ToastKind};
use crate::fold::Foldable;
use crate::model::RecordRow;
use crate::msgs::{FindSpec, WindowCmd};
use crate::records;
use crate::source::Request;
use crate::ui::json;

impl App {
    /// The selected record's display form.
    pub fn selected_row(&mut self) -> Option<RecordRow> {
        let i = self.selected(ListId::Records)?;
        self.messages.as_ref()?.records.get(i).map(records::row)
    }

    fn selected_seq(&mut self) -> Option<u64> {
        let i = self.selected(ListId::Records)?;
        self.messages.as_ref()?.records.seq(i)
    }

    // ---- find ----

    pub(super) fn start_find(&mut self) -> Vec<Effect> {
        if let Some(m) = &mut self.messages {
            m.finding = true;
            m.find.get_or_insert_with(String::new);
        }
        Vec::new()
    }

    pub(super) fn find_key(&mut self, key: KeyEvent) -> Vec<Effect> {
        let Some(m) = &mut self.messages else {
            return Vec::new();
        };
        let text = m.find.get_or_insert_with(String::new);
        match key.code {
            KeyCode::Esc => {
                m.find = None;
                m.finding = false;
            }
            KeyCode::Enter => {
                m.finding = false;
                if m.find.as_deref().is_some_and(str::is_empty) {
                    m.find = None;
                } else {
                    return self.find_next(1);
                }
            }
            KeyCode::Backspace => {
                if text.pop().is_none() {
                    m.finding = false;
                    m.find = None;
                }
            }
            KeyCode::Char(c) => text.push(c),
            _ => {}
        }
        Vec::new()
    }

    /// Positions (in the visible list) of records containing the find text,
    /// case-insensitively in key or value.
    pub fn find_matches(&mut self) -> Vec<usize> {
        let (version, find) = match &self.messages {
            Some(m) => match m.find.as_deref().filter(|f| !f.is_empty()) {
                Some(f) => (m.records.version(), f.to_lowercase()),
                None => return Vec::new(),
            },
            None => return Vec::new(),
        };
        let filter = self
            .list_ref(ListId::Records)
            .map(|l| l.filter.clone())
            .unwrap_or_default();
        let stamp = format!("{find}\0{filter}");
        if let Some(m) = &self.messages
            && let Some((v, s, hits)) = &m.find_cache
            && *v == version
            && *s == stamp
        {
            return hits.clone();
        }
        let items = self.items(ListId::Records);
        let hits: Vec<usize> = match &self.messages {
            Some(m) => items
                .iter()
                .enumerate()
                .filter(|(_, it)| {
                    m.records.get(it.index).is_some_and(|d| {
                        let r = records::row(d);
                        r.key
                            .as_deref()
                            .is_some_and(|k| k.to_lowercase().contains(&find))
                            || r.value
                                .as_deref()
                                .is_some_and(|v| v.to_lowercase().contains(&find))
                    })
                })
                .map(|(p, _)| p)
                .collect(),
            None => Vec::new(),
        };
        if let Some(m) = &mut self.messages {
            m.find_cache = Some((version, stamp, hits.clone()));
        }
        hits
    }

    /// `n` / `N`: select the next or previous match. A match among the rows
    /// held is selected at once; otherwise the whole topic is searched
    /// (cache-first, with progress in the status line; esc cancels), wrapping
    /// around at the ends. The demo, which holds everything, wraps locally.
    pub(super) fn find_next(&mut self, dir: isize) -> Vec<Effect> {
        let hits = self.find_matches();
        let Some(text) = self
            .messages
            .as_ref()
            .and_then(|m| m.find.clone())
            .filter(|f| !f.is_empty())
        else {
            self.toast(ToastKind::Info, "Nothing to find yet: press / to search");
            return Vec::new();
        };
        let window = self.messages.as_ref().is_some_and(|m| m.window.is_some());
        let items = self.items(ListId::Records);
        let cur = self
            .list_ref(ListId::Records)
            .map_or(0, |l| l.table.selected);
        let local = if dir > 0 {
            hits.iter().copied().find(|&h| h > cur)
        } else {
            hits.iter().copied().rev().find(|&h| h < cur)
        };
        let pos = match local {
            Some(p) => p,
            None if window => return self.find_remote(text, dir > 0),
            None if hits.is_empty() => {
                self.toast(ToastKind::Info, "No matches");
                return Vec::new();
            }
            None if dir > 0 => hits[0],
            None => hits[hits.len() - 1],
        };
        let key = items
            .get(pos)
            .and_then(|it| self.key(ListId::Records, it.index));
        let l = self.list(ListId::Records);
        l.table.selected = pos;
        l.key = key;
        if let Some(m) = &mut self.messages {
            m.follow = false;
        }
        if window {
            self.window_edge()
        } else {
            Vec::new()
        }
    }

    /// Searches the whole topic from the selected record.
    fn find_remote(&mut self, text: String, forward: bool) -> Vec<Effect> {
        let anchor = self.selected(ListId::Records).and_then(|i| {
            let r = &self.messages.as_ref()?.records.get(i)?.record;
            Some((r.partition, r.offset, r.timestamp))
        });
        let Some(w) = self.messages.as_mut().and_then(|m| m.window.as_mut()) else {
            return Vec::new();
        };
        w.searching = Some((0, 0, 0));
        vec![Effect::Request(Request::Window(WindowCmd::Find(
            FindSpec {
                text,
                forward,
                anchor,
                rows: crate::msgs::WINDOW_ROWS,
            },
        )))]
    }

    // ---- record pane: folding ----

    /// Resets folds when the selection moves to another record.
    pub fn sync_fold(&mut self) {
        let seq = self.selected_seq();
        if let Some(m) = &mut self.messages
            && m.fold_seq != seq
        {
            m.fold_seq = seq;
            m.collapsed.clear();
            m.fold_cursor = 0;
        }
    }

    /// The selected record's value as foldable JSON, if it is JSON.
    pub fn fold_model(&mut self) -> Option<Foldable> {
        let value = self.selected_row()?.value?;
        let lines = json::pretty(&value, &self.styles)?;
        Some(Foldable::new(lines))
    }

    pub(super) fn toggle_pane_focus(&mut self) -> Vec<Effect> {
        if let Some(m) = &mut self.messages
            && m.detail
        {
            m.pane_focus = !m.pane_focus;
        }
        Vec::new()
    }

    /// Keys while the record pane has focus; `None` lets the key fall through.
    pub(super) fn pane_key(&mut self, key: KeyEvent) -> Option<Vec<Effect>> {
        self.sync_fold();
        let model = self.fold_model();
        let dim = self.styles.subtle();
        let m = self.messages.as_mut()?;
        let visible = model.as_ref().map(|f| f.visible(&m.collapsed, dim));
        let n = visible.as_ref().map_or(0, Vec::len);
        let at = visible.as_ref().and_then(|v| v.get(m.fold_cursor));
        match key.code {
            KeyCode::Tab | KeyCode::Esc | KeyCode::BackTab => m.pane_focus = false,
            KeyCode::Down | KeyCode::Char('j') => {
                m.fold_cursor = (m.fold_cursor + 1).min(n.saturating_sub(1))
            }
            KeyCode::Up | KeyCode::Char('k') => m.fold_cursor = m.fold_cursor.saturating_sub(1),
            KeyCode::PageDown => m.fold_cursor = (m.fold_cursor + 10).min(n.saturating_sub(1)),
            KeyCode::PageUp => m.fold_cursor = m.fold_cursor.saturating_sub(10),
            KeyCode::Home | KeyCode::Char('g') => m.fold_cursor = 0,
            KeyCode::End | KeyCode::Char('G') => m.fold_cursor = n.saturating_sub(1),
            KeyCode::Enter | KeyCode::Char(' ') => {
                if let Some(v) = at.filter(|v| v.foldable) {
                    let i = v.index;
                    if !m.collapsed.remove(&i) {
                        m.collapsed.insert(i);
                    }
                }
            }
            KeyCode::Right | KeyCode::Char('l') => {
                if let Some(v) = at {
                    m.collapsed.remove(&v.index);
                }
            }
            KeyCode::Left | KeyCode::Char('h') => {
                if let Some(v) = at.filter(|v| v.foldable) {
                    m.collapsed.insert(v.index);
                }
            }
            KeyCode::Char('z') => {
                m.collapsed = model.as_ref().map(Foldable::nested).unwrap_or_default()
            }
            KeyCode::Char('Z') => m.collapsed.clear(),
            _ => return None,
        }
        Some(Vec::new())
    }

    // ---- partitions, order, export, schemas ----

    pub(super) fn open_partition_picker(&mut self) -> Vec<Effect> {
        let Some(m) = &self.messages else {
            return Vec::new();
        };
        let count = self
            .topics
            .data
            .as_ref()
            .and_then(|t| t.iter().find(|t| t.name == m.topic))
            .map(|t| t.partitions)
            .or_else(|| self.topic_data().map(|t| t.partitions.len() as i32))
            .unwrap_or(0);
        if count <= 0 {
            self.toast(ToastKind::Info, "The partitions aren't known yet");
            return Vec::new();
        }
        let picks = (0..count)
            .map(|p| m.partitions.as_ref().is_none_or(|s| s.contains(&p)))
            .collect();
        self.overlay = Some(Overlay::Partitions(Picker { picks, cursor: 0 }));
        Vec::new()
    }

    pub(super) fn picker_key(&mut self, mut p: Picker, key: KeyEvent) -> Vec<Effect> {
        let n = p.picks.len();
        match key.code {
            KeyCode::Esc | KeyCode::Char('q') => return Vec::new(),
            KeyCode::Down | KeyCode::Char('j') => p.cursor = (p.cursor + 1).min(n - 1),
            KeyCode::Up | KeyCode::Char('k') => p.cursor = p.cursor.saturating_sub(1),
            KeyCode::Char(' ') => p.picks[p.cursor] = !p.picks[p.cursor],
            KeyCode::Char('a') => {
                let all = p.picks.iter().all(|b| *b);
                p.picks.iter_mut().for_each(|b| *b = !all);
            }
            KeyCode::Enter => {
                let chosen: Vec<i32> = p
                    .picks
                    .iter()
                    .enumerate()
                    .filter(|(_, b)| **b)
                    .map(|(i, _)| i as i32)
                    .collect();
                if chosen.is_empty() {
                    self.toast(ToastKind::Info, "Pick at least one partition");
                    self.overlay = Some(Overlay::Partitions(p));
                    return Vec::new();
                }
                let all = chosen.len() == n;
                let Some(m) = &mut self.messages else {
                    return Vec::new();
                };
                m.partitions = (!all).then_some(chosen);
                let spec = m.stream_spec();
                return vec![Effect::Request(Request::Stream(spec))];
            }
            _ => {}
        }
        self.overlay = Some(Overlay::Partitions(p));
        Vec::new()
    }

    pub(super) fn toggle_order(&mut self) -> Vec<Effect> {
        let Some(m) = &mut self.messages else {
            return Vec::new();
        };
        if m.window.is_some() {
            self.toast(
                ToastKind::Info,
                "The window is always ordered by time across partitions",
            );
            return Vec::new();
        }
        let next = match m.records.order() {
            RecordOrder::Arrival => RecordOrder::Timestamp,
            RecordOrder::Timestamp => RecordOrder::Arrival,
        };
        m.records.set_order(next);
        let what = match next {
            RecordOrder::Arrival => "Records in arrival order",
            RecordOrder::Timestamp => "Records sorted by time across partitions",
        };
        self.toast(ToastKind::Info, what);
        Vec::new()
    }

    /// `e`: the visible (filtered) records as kaf record schema, one per line.
    pub(super) fn export_records(&mut self) -> Vec<Effect> {
        if !matches!(self.page(), Page::Messages(_)) {
            return Vec::new();
        }
        let items = self.items(ListId::Records);
        let Some(m) = &self.messages else {
            return Vec::new();
        };
        let mut lines = Vec::new();
        for d in items.iter().filter_map(|it| m.records.get(it.index)) {
            if records::unresolved(d, true) || records::unresolved(d, false) {
                self.toast(
                    ToastKind::Error,
                    "Can't export unresolved schemas. Check the registry and context.",
                );
                return Vec::new();
            }
            lines.push(to_jsonl(d, false));
        }
        if lines.is_empty() {
            self.toast(ToastKind::Info, "No records to export");
            return Vec::new();
        }
        let mut text = lines.join("\n");
        text.push('\n');
        vec![Effect::Export {
            topic: m.topic.clone(),
            count: lines.len(),
            text,
        }]
    }

    /// S opens the value writer (or the only key writer); K opens the key.
    pub(super) fn open_record_subject(&mut self, key: bool) -> Vec<Effect> {
        let chip = self.selected_row().and_then(|r| {
            if key {
                r.key_schema
            } else {
                r.value_schema.or(r.key_schema)
            }
        });
        if let Some(chip) = chip {
            if let Some(name) = chip.subject {
                return self.open_subject(name, chip.version);
            }
            // A GUID can identify a writer shared by multiple subjects.
            if let Some(id) = chip
                .guid
                .map(|g| format!("guid:{g}"))
                .or_else(|| chip.id.map(|i| format!("id:{i}")))
            {
                let mut action =
                    kaf_core::schema_admin::ActionKind::Lookup.form(None, chip.context.as_deref());
                action.values[0] = id;
                return self.form_submit(Box::new(crate::form::Form::schema(action)));
            }
        }
        self.toast(ToastKind::Info, "No registry schema for this record");
        Vec::new()
    }
}
