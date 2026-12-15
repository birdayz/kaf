//! Mutations: opening forms, confirming, and applying the cluster's answer.
//! Every mutation honors `read-only` clusters (RFC 0003 "Mutations").

use std::collections::HashMap;

use crossterm::event::KeyEvent;

use super::{Action, App, Effect, ListId, Overlay, Page, PlanState, Tab, ToastKind};
use crate::form::{Form, FormEvent, Submit};
use crate::model::Failure;
use crate::mutate::{Mutation, PlanView};
use crate::source::Request;

/// Requests sent to the session and not answered yet. Each gets an id that
/// comes back with its answer, so an answer is applied only to the form or
/// preview that sent it: Esc on a busy form stops waiting but the request
/// keeps running, and its late answer must not touch the next form.
#[derive(Debug, Default)]
pub(super) struct Requests {
    last: u64,
    mutations: HashMap<u64, Mutation>,
}

impl Requests {
    pub(super) fn next_id(&mut self) -> u64 {
        self.last += 1;
        self.last
    }

    fn track(&mut self, m: &Mutation) -> u64 {
        let id = self.next_id();
        self.mutations.insert(id, m.clone());
        id
    }

    /// Forgets what is in flight (the cluster changed). Ids keep counting.
    pub(super) fn clear(&mut self) {
        self.mutations.clear();
    }
}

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

    pub(super) fn open_produce(&mut self, topic: Option<String>, copy: bool) -> Vec<Effect> {
        if !self.writable() {
            return Vec::new();
        }
        let topic = topic.or_else(|| self.context_topic()).unwrap_or_default();
        if !copy {
            return self.open(Form::produce(&topic, None, Some(""), &[], None));
        }
        let Some(record) = self
            .selected(ListId::Records)
            .and_then(|i| self.messages.as_ref()?.records.get(i))
        else {
            return Vec::new();
        };
        match Form::produce_copy(&topic, record) {
            Ok(form) => self.open(form),
            Err(e) => {
                self.toast(ToastKind::Error, e);
                Vec::new()
            }
        }
    }

    /// `p`: produce to the topic in context.
    pub(super) fn key_produce(&mut self) -> Vec<Effect> {
        match self.page() {
            Page::Tab(Tab::Topics) | Page::Topic(_) | Page::Messages(_) => {
                self.open_produce(None, false)
            }
            _ => Vec::new(),
        }
    }

    /// `c`: create a topic on the Topics tab, produce a copy of the selected
    /// record in Messages.
    pub(super) fn key_create_or_copy(&mut self) -> Vec<Effect> {
        match self.page() {
            Page::Tab(Tab::Topics) => self.run(Action::CreateTopic),
            Page::Messages(_) => self.open_produce(None, true),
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

    pub(super) fn form_submit(&mut self, mut f: Box<Form>) -> Vec<Effect> {
        let effects = match f.validate() {
            Err(e) => {
                f.error = Some((e, Vec::new()));
                Vec::new()
            }
            Ok(Submit::Mutate(m)) => {
                f.busy = true;
                f.error = None;
                let id = self.pending.track(&m);
                f.req = Some(id);
                vec![Effect::Request(Request::Mutate(id, m))]
            }
            Ok(Submit::Manage(op)) => {
                f.busy = true;
                f.error = None;
                let id = self.pending.next_id();
                f.req = Some(id);
                vec![Effect::Manage(crate::manage::Job { id, op })]
            }
            Ok(Submit::Plan(spec)) => {
                f.busy = true;
                f.error = None;
                let id = self.pending.next_id();
                f.req = Some(id);
                vec![Effect::Request(Request::PlanReset(id, spec))]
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
                let m = Mutation::ApplyReset { plan: p.plan_id };
                let id = self.pending.track(&m);
                p.req = Some(id);
                self.overlay = Some(Overlay::Plan(p));
                return vec![Effect::Request(Request::Mutate(id, m))];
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
        id: u64,
        verb: &str,
        result: Result<String, Failure>,
    ) -> Vec<Effect> {
        let pending = self.pending.mutations.remove(&id);
        // Only the form or preview that sent this request is waiting for it.
        // The answer to an abandoned one (Esc) is just a toast.
        let current = match &self.overlay {
            Some(Overlay::Form(f)) => f.busy && f.req == Some(id),
            Some(Overlay::Plan(p)) => p.busy && p.req == Some(id),
            _ => false,
        };
        // A failed import can leave already-registered dependencies. Drop
        // stale snapshots even if the submitting form was dismissed.
        if matches!(&pending, Some(Mutation::Schema(action)) if action.kind.writes_registry()) {
            self.schemas = super::Loadable::new(self.now);
            self.registry.contexts.clear();
            if let Some((_, detail)) = &mut self.subject {
                *detail = super::Loadable::new(self.now);
            }
            self.cache.remove(&ListId::Schemas);
            self.cache.remove(&ListId::Versions);
        }
        let mut effects = Vec::new();
        match result {
            Ok(msg) => {
                if let Some(Mutation::Schema(action)) = &pending {
                    let title = action.kind.title();
                    if current {
                        self.overlay = Some(Overlay::SchemaResult {
                            title,
                            text: msg.into(),
                            scroll: 0,
                        });
                    } else {
                        // A lookup can include a full contract. Never paste it into a toast.
                        self.toast(ToastKind::Info, format!("{title}: finished"));
                    }
                    return effects;
                }
                if current {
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
                Some(Overlay::Form(form)) if current => {
                    form.busy = false;
                    form.error = Some((f.message, f.hints));
                }
                Some(Overlay::Plan(p)) if current => {
                    p.busy = false;
                    p.error = Some((f.message, f.hints));
                }
                _ => self.toast(ToastKind::Error, format!("Couldn't {verb}: {}", f.message)),
            },
        }
        effects
    }

    pub(super) fn on_reset_plan(&mut self, id: u64, r: Result<PlanView, Failure>) {
        // Only the form that asked for this preview takes it. A preview the
        // user abandoned (Esc) must not show up in a later form, and the plan
        // that is applied is the one with the id shown.
        if !matches!(&self.overlay, Some(Overlay::Form(f)) if f.busy && f.req == Some(id)) {
            return;
        }
        match r {
            Ok(plan) => {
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
                    plan_id: id,
                    scroll: 0,
                    busy: false,
                    req: None,
                    error: None,
                }));
            }
            Err(f) => {
                if let Some(Overlay::Form(form)) = &mut self.overlay {
                    form.busy = false;
                    form.req = None;
                    form.error = Some((f.message, f.hints));
                }
            }
        }
    }
}
