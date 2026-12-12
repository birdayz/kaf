//! Schema Registry navigation. The context picker scopes browsing only:
//! decoding and unqualified producer selectors always use the cluster profile.

use kaf_core::codec::Subject;
use kaf_core::schema_admin::ActionKind;

use super::{
    Action, App, Command, Effect, ListId, Loadable, Overlay, Page, Palette, Tab, ToastKind,
};
use crate::form::Form;

#[derive(Default)]
pub struct Browser {
    pub context: Option<String>,
    pub contexts: Vec<String>,
    pub pin: Option<i32>,
    pub diff: bool,
    pub contract: bool,
    pub scroll: usize,
    pub shown_version: Option<i32>,
}

impl App {
    pub(super) fn schema_actions(&mut self) -> Vec<Effect> {
        let commands = ActionKind::ALL
            .iter()
            .map(|&kind| Command {
                label: kind.title().into(),
                group: "action",
                key: if self.read_only() && kind.writes_registry() {
                    "read-only"
                } else {
                    ""
                },
                action: Action::SchemaAction(kind),
            })
            .collect();
        self.overlay = Some(Overlay::Palette(Palette {
            title: "Schema Registry actions",
            hint: "Filter actions",
            commands,
            ..Default::default()
        }));
        Vec::new()
    }

    pub(super) fn open_schema_action(&mut self, kind: ActionKind) -> Vec<Effect> {
        if kind.writes_registry() && !self.writable() {
            return Vec::new();
        }
        let name = match self.page() {
            Page::Subject(name) => Some(name.clone()),
            Page::Tab(Tab::Schemas) => self
                .selected(ListId::Schemas)
                .and_then(|i| self.key(ListId::Schemas, i)),
            _ => return Vec::new(),
        };
        let ctx = name
            .as_deref()
            .map(|name| Subject::parse(name, None).context);
        let context = ctx
            .as_deref()
            .or_else(|| self.schemas.data.as_ref().map(|view| view.context.as_str()))
            .or(self.registry.context.as_deref());
        let mut action = kind.form(name.as_deref(), context);
        if kind == ActionKind::Delete
            && matches!(self.page(), Page::Subject(_))
            && let Some(i) = self.selected(ListId::Versions)
            && let Some(version) = self.key(ListId::Versions, i)
        {
            action.values[1] = version;
        }
        self.overlay = Some(Overlay::Form(Box::new(Form::schema(action))));
        Vec::new()
    }

    pub(super) fn pick_context(&mut self) -> Vec<Effect> {
        if self.registry.contexts.is_empty() {
            self.toast(
                ToastKind::Info,
                "No contexts loaded. Press r to refresh Schemas.",
            );
            return Vec::new();
        }
        let current = self.schemas.data.as_ref().map(|view| &view.context);
        let commands = self
            .registry
            .contexts
            .iter()
            .map(|context| Command {
                label: context.clone(),
                group: "context",
                key: if Some(context) == current {
                    "current"
                } else {
                    ""
                },
                action: Action::BrowseContext(context.clone()),
            })
            .collect();
        self.overlay = Some(Overlay::Palette(Palette {
            title: "Browse schema context",
            hint: "Filter contexts",
            commands,
            ..Default::default()
        }));
        Vec::new()
    }

    pub(super) fn browse_context(&mut self, context: String) -> Vec<Effect> {
        self.registry.context = Some(context);
        self.schemas = Loadable::new(self.now);
        self.lists.remove(&ListId::Schemas);
        self.cache.remove(&ListId::Schemas);
        self.goto(Page::Tab(Tab::Schemas))
    }

    pub(super) fn open_subject(&mut self, name: String, pin: Option<i32>) -> Vec<Effect> {
        if self.subject.as_ref().is_none_or(|(n, _)| *n != name) || self.registry.pin != pin {
            self.subject = Some((name.clone(), Loadable::new(self.now)));
            self.cache.remove(&ListId::Versions);
        }
        self.registry.pin = pin;
        self.registry.diff = false;
        self.registry.contract = false;
        self.registry.scroll = 0;
        self.lists.remove(&ListId::Versions);
        self.list(ListId::Versions).key = pin.map(|v| v.to_string());
        self.goto(Page::Subject(name))
    }

    pub(super) fn toggle_schema_diff(&mut self) -> Vec<Effect> {
        self.registry.diff = self.registry.contract || !self.registry.diff;
        self.registry.contract = false;
        self.registry.scroll = 0;
        Vec::new()
    }
}
