//! Mutations: opening forms, confirming, and applying the cluster's answer.
//! Every mutation honors `read-only` clusters (RFC 0003 "Mutations").

use crossterm::event::KeyEvent;

use super::{Action, App, Effect, ListId, Overlay, Page, PlanState, Tab, ToastKind};
use crate::form::{Form, FormEvent, Submit};
use crate::model::Failure;
use crate::mutate::{Mutation, PlanView};
use crate::source::Request;

impl App {
    /// Whether the current cluster refuses changes (`read-only: true`).
    pub fn read_only(&self) -> bool {
        self.cluster_row().is_some_and(|c| c.read_only)
    }

    /// Checks that changes are allowed, explaining why not.
    pub(super) fn writable(&mut self) -> bool {
        if self.read_only() {
            let cluster = self.cluster.clone();
            self.toast(
                ToastKind::Error,
                format!("{cluster} is read-only: changes are disabled"),
            );
            return false;
        }
        true
    }

    fn open(&mut self, f: Form) -> Vec<Effect> {
        self.overlay = Some(Overlay::Form(Box::new(f)));
        Vec::new()
    }

    /// The topic the user is looking at or has selected.
    pub(super) fn context_topic(&mut self) -> Option<String> {
        match self.page().clone() {
            Page::Topic(t) | Page::Messages(t) => Some(t),
            Page::Tab(Tab::Topics) => {
                let i = self.selected(ListId::Topics)?;
                self.key(ListId::Topics, i)
            }
            _ => None,
        }
    }

    pub(super) fn open_create_topic(&mut self) -> Vec<Effect> {
        if !self.writable() {
            return Vec::new();
        }
        self.open(Form::create_topic())
    }

    pub(super) fn open_produce(
        &mut self,
        topic: Option<String>,
        copy: Option<crate::model::RecordRow>,
    ) -> Vec<Effect> {
        if !self.writable() {
            return Vec::new();
        }
        let topic = topic.or_else(|| self.context_topic()).unwrap_or_default();
        let form = match copy {
            Some(r) => {
                let note = r.value_schema.as_ref().map(|s| {
                    format!(
                        "Decoded with {}: it is produced as plain JSON text, not {}-encoded.",
                        s.subject_version().unwrap_or_else(|| s.short()),
                        s.format
                    )
                });
                Form::produce(
                    &topic,
                    r.key.as_deref(),
                    r.value.as_deref(),
                    &r.headers,
                    note,
                )
            }
            None => Form::produce(&topic, None, Some(""), &[], None),
        };
        self.open(form)
    }

    /// `p`: produce to the topic in context.
    pub(super) fn key_produce(&mut self) -> Vec<Effect> {
        match self.page() {
            Page::Tab(Tab::Topics) | Page::Topic(_) | Page::Messages(_) => {
                self.open_produce(None, None)
            }
            _ => Vec::new(),
        }
    }

    /// `c`: create a topic on the Topics tab, produce a copy of the selected
    /// record in Messages.
    pub(super) fn key_create_or_copy(&mut self) -> Vec<Effect> {
        match self.page() {
            Page::Tab(Tab::Topics) => self.run(Action::CreateTopic),
            Page::Messages(_) => match self.selected_row() {
                Some(r) => self.open_produce(None, Some(r)),
                None => Vec::new(),
            },
            _ => Vec::new(),
        }
    }

    pub(super) fn key_delete_topic(&mut self) -> Vec<Effect> {
        match self.context_topic() {
            Some(t) => self.open_delete_topic(&t),
            None => Vec::new(),
        }
    }

    pub(super) fn open_delete_topic(&mut self, name: &str) -> Vec<Effect> {
        if !self.writable() {
            return Vec::new();
        }
        let partitions = self
            .topics
            .data
            .as_ref()
            .and_then(|t| t.iter().find(|t| t.name == name))
            .map(|t| t.partitions);
        self.open(Form::delete_topic(name, partitions))
    }

    pub(super) fn open_edit_config(&mut self) -> Vec<Effect> {
        let Some(i) = self.selected(ListId::Configs) else {
            return Vec::new();
        };
        let Some((topic, _)) = self.topic.clone() else {
            return Vec::new();
        };
        let Some(c) = self.topic_data().and_then(|t| t.configs.get(i)).cloned() else {
            return Vec::new();
        };
        if !self.writable() {
            return Vec::new();
        }
        if c.sensitive {
            self.toast(
                ToastKind::Error,
                format!("{} is sensitive: the broker never shows its value", c.name),
            );
            return Vec::new();
        }
        self.open(Form::edit_config(
            &topic,
            &c.name,
            c.value.as_deref().unwrap_or(""),
            c.is_default,
        ))
    }

    pub(super) fn open_reset_offsets(&mut self) -> Vec<Effect> {
        let Page::Group(name) = self.page().clone() else {
            self.toast(ToastKind::Info, "Open a group first, then press o");
            return Vec::new();
        };
        if !self.writable() {
            return Vec::new();
        }
        let Some(g) = self.group_data().cloned() else {
            self.toast(ToastKind::Info, "The group is still loading");
            return Vec::new();
        };
        let all: Vec<(String, i32)> = g
            .offsets
            .iter()
            .map(|o| (o.topic.clone(), o.partition))
            .collect();
        if all.is_empty() {
            self.toast(
                ToastKind::Info,
                format!("{name} has no committed offsets to reset"),
            );
            return Vec::new();
        }
        let topic = self
            .selected(ListId::Offsets)
            .and_then(|i| g.offsets.get(i))
            .map(|o| o.topic.clone());
        self.open(Form::reset_offsets(&name, all, topic))
    }

    // ---- input ----

    pub(super) fn form_key(&mut self, mut f: Box<Form>, key: KeyEvent) -> Vec<Effect> {
        match f.key(key) {
            FormEvent::Cancel => {
                // Stop waiting; a late answer still shows as a toast.
                Vec::new()
            }
            FormEvent::None => {
                self.overlay = Some(Overlay::Form(f));
                Vec::new()
            }
            FormEvent::Submit => self.form_submit(f),
        }
    }

    fn form_submit(&mut self, mut f: Box<Form>) -> Vec<Effect> {
        let effects = match f.validate() {
            Err(e) => {
                f.error = Some((e, Vec::new()));
                Vec::new()
            }
            Ok(Submit::Mutate(m)) => {
                f.busy = true;
                f.error = None;
                self.pending = Some(m.clone());
                vec![Effect::Request(Request::Mutate(m))]
            }
            Ok(Submit::Plan(spec)) => {
                f.busy = true;
                f.error = None;
                vec![Effect::Request(Request::PlanReset(spec))]
            }
        };
        self.overlay = Some(Overlay::Form(f));
        effects
    }

    pub(super) fn plan_key(&mut self, mut p: PlanState, key: KeyEvent) -> Vec<Effect> {
        use crossterm::event::KeyCode;
        if p.busy {
            if key.code == KeyCode::Esc {
                return Vec::new();
            }
            self.overlay = Some(Overlay::Plan(p));
            return Vec::new();
        }
        match key.code {
            KeyCode::Esc | KeyCode::Char('q') => return Vec::new(),
            KeyCode::Enter | KeyCode::Char('y') => {
                p.busy = true;
                p.error = None;
                self.pending = Some(Mutation::ApplyReset);
                self.overlay = Some(Overlay::Plan(p));
                return vec![Effect::Request(Request::Mutate(Mutation::ApplyReset))];
            }
            KeyCode::Down | KeyCode::Char('j') => {
                p.scroll = (p.scroll + 1).min(p.plan.rows.len().saturating_sub(1))
            }
            KeyCode::Up | KeyCode::Char('k') => p.scroll = p.scroll.saturating_sub(1),
            KeyCode::PageDown => {
                p.scroll = (p.scroll + 10).min(p.plan.rows.len().saturating_sub(1))
            }
            KeyCode::PageUp => p.scroll = p.scroll.saturating_sub(10),
            _ => {}
        }
        self.overlay = Some(Overlay::Plan(p));
        Vec::new()
    }

    /// Bracketed paste goes into the focused form field.
    pub fn on_paste(&mut self, text: &str) {
        if let Some(Overlay::Form(f)) = &mut self.overlay {
            f.paste(text);
        }
    }

    // ---- answers ----

    pub(super) fn on_mutated(
        &mut self,
        verb: &str,
        result: Result<String, Failure>,
    ) -> Vec<Effect> {
        let pending = self.pending.take();
        let mut effects = Vec::new();
        match result {
            Ok(msg) => {
                if matches!(self.overlay, Some(Overlay::Form(_) | Overlay::Plan(_))) {
                    self.overlay = None;
                }
                self.toast(ToastKind::Success, msg);
                if let Some(Mutation::DeleteTopic(t)) = &pending
                    && matches!(self.page(), Page::Topic(n) | Page::Messages(n) if n == t)
                {
                    effects = self.run(Action::Tab(Tab::Topics));
                }
            }
            Err(f) => match &mut self.overlay {
                Some(Overlay::Form(form)) if form.busy => {
                    form.busy = false;
                    form.error = Some((f.message, f.hints));
                }
                Some(Overlay::Plan(p)) if p.busy => {
                    p.busy = false;
                    p.error = Some((f.message, f.hints));
                }
                _ => self.toast(ToastKind::Error, format!("Couldn't {verb}: {}", f.message)),
            },
        }
        effects
    }

    pub(super) fn on_reset_plan(&mut self, r: Result<PlanView, Failure>) {
        match r {
            Ok(plan) => {
                if !matches!(&self.overlay, Some(Overlay::Form(f)) if f.busy) {
                    return; // the user cancelled while it was computing
                }
                if plan.changes() == 0 {
                    self.overlay = None;
                    self.toast(
                        ToastKind::Info,
                        format!(
                            "{} is already at {}: nothing to change",
                            plan.group, plan.to
                        ),
                    );
                    return;
                }
                self.overlay = Some(Overlay::Plan(PlanState {
                    plan,
                    scroll: 0,
                    busy: false,
                    error: None,
                }));
            }
            Err(f) => {
                if let Some(Overlay::Form(form)) = &mut self.overlay {
                    form.busy = false;
                    form.error = Some((f.message, f.hints));
                }
            }
        }
    }
}
