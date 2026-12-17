//! Cluster management in the sidebar (RFC 0011 "TUI and desktop"): clusters
//! grouped by provider, discovered clusters to import,
//! the credentials an import lacks, context menus and the sheets that change
//! the config. The work runs in kaf_core::manage, off the UI thread; this is
//! state, input and rendering only.

mod discovery;

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use gpui::{MouseDownEvent, Pixels, Point, Stateful, anchored, deferred};
use kaf_core::config::{Cluster, Config};
use kaf_core::manage::input::{self, ClusterFields, NewCluster};
use kaf_core::manage::view::{Item, Providers, Source, found_key, found_key_of, type_label};
use kaf_core::manage::{
    ClusterEdit, DiscKey, Done, Event, Failure, Job, Op, Problem, ProviderRow, SyncTarget, Tested,
};
use kaf_core::provider::suggest::{Suggestion, Suggestions};
use kaf_core::provider::{Caps, EntryCredentials, Missing};
use serde_yaml_ng::Mapping;
use tokio::sync::mpsc::UnboundedSender;

use super::editor::{Field, SUBMIT_KEY, row};
use super::widgets::{BtnKind, banner, button, modal};
use super::*;
use crate::source::{config_clusters, entry_of, profile_of};

/// No spinner for work shorter than this (RFC 0003).
pub(super) const SPINNER_DELAY: Duration = Duration::from_millis(150);

#[derive(Default)]
pub(super) struct Manage {
    /// Where jobs go; `None` with synthetic data.
    pub jobs: Option<UnboundedSender<Job>>,
    /// The config as the manager last read it.
    pub config: Option<Arc<Config>>,
    /// The entry each cluster slot was built from (`None`: a gone slot).
    pub entries: Vec<Option<Cluster>>,
    pub list: Providers,
    pub items: Vec<Item>,
    /// Marked discovered clusters (item keys), for importing several.
    pub marked: BTreeSet<String>,
    /// Imports in flight, by job id: their item keys.
    pub importing: HashMap<u64, Vec<String>>,
    /// Renames in flight (old and new name): the current cluster follows a
    /// renamed entry to its new slot.
    pub renames: HashMap<u64, (String, String)>,
    next_id: u64,
    /// The sidebar row the keyboard is on (item key).
    pub sel: Option<String>,
    pub prompt: Option<Prompt>,
    pub sheet: Option<Sheet>,
    pub menu: Option<Menu>,
    _spinner: Option<Task<()>>,
    _manager: Option<kaf_core::manage::Manager>,
}

impl Manage {
    pub fn new(link: Option<crate::source::ManageLink>) -> Self {
        let mut m = Self::default();
        if let Some(l) = link {
            m.entries = config_clusters(&l.config).into_iter().map(Some).collect();
            m.config = Some(l.config);
            m.jobs = Some(l.jobs);
            m._manager = l.manager;
        }
        m
    }

    fn busy(&self, key: &str) -> bool {
        self.importing.values().flatten().any(|k| k == key)
    }

    /// The configured cluster entry of a slot (not a built-in default).
    fn entry(&self, name: &str) -> Option<&Cluster> {
        self.config.as_ref()?.cluster(name)
    }

    fn provider(&self, name: &str) -> Option<&ProviderRow> {
        self.list.rows.iter().find(|r| r.name == name)
    }

    fn configured(&self, name: &str) -> bool {
        self.provider(name).is_some_and(|r| !r.implicit)
    }
}

/// The credentials an import lacks, asked under its row.
pub(super) struct Prompt {
    pub provider: String,
    pub key: DiscKey,
    /// The row it belongs to.
    pub item: String,
    pub path: String,
    pub missing: Missing,
    pub fields: Vec<Field>,
    pub busy: Option<u64>,
    pub error: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub(super) enum SheetKind {
    /// A snapshot of the chosen platform’s local identities in the main pane.
    Discover {
        type_id: String,
        choices: Vec<Suggestion>,
    },
    /// "+": a provider (k8s by context) or a cluster by hand.
    Add {
        manual: bool,
    },
    EditCluster {
        name: String,
        orig: ClusterFields,
    },
    Rename {
        name: String,
    },
    RemoveCluster {
        name: String,
        from: Option<String>,
    },
    EditProvider {
        name: String,
        type_id: String,
        settings: Mapping,
    },
    RemoveProvider {
        name: String,
        clusters: usize,
    },
    /// A browser login waits for the user.
    Login {
        provider: String,
        url: String,
        code: String,
    },
}

struct DraftTest {
    id: u64,
    result: Option<Result<Tested, Failure>>,
}

pub(super) struct Sheet {
    /// Local identities belong to the add form, never the sidebar.
    suggestions: Suggestions,
    scroll: gpui::ScrollHandle,
    test: Option<DraftTest>,
    pub kind: SheetKind,
    pub fields: Vec<Field>,
    /// Read-only (add by hand) or "also remove its clusters".
    pub check: bool,
    pub busy: Option<u64>,
    pub error: Option<(String, Vec<String>)>,
    pub focus: FocusHandle,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum MenuTarget {
    Cluster(usize),
    Provider(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum MenuAction {
    Edit,
    Rename,
    ReadOnly,
    Sync,
    Remove,
    Refresh,
    LogIn,
    EditProvider,
    RemoveProvider,
}

impl MenuAction {
    fn label(self) -> &'static str {
        match self {
            Self::Edit => "Edit…",
            Self::Rename => "Rename…",
            Self::ReadOnly => "Read-only",
            Self::Sync => "Sync from provider",
            Self::Remove => "Remove…",
            Self::Refresh => "Refresh",
            Self::LogIn => "Log in",
            Self::EditProvider => "Edit provider…",
            Self::RemoveProvider => "Remove provider…",
        }
    }

    fn selector(self) -> &'static str {
        match self {
            Self::Edit => "menu-edit",
            Self::Rename => "menu-rename",
            Self::ReadOnly => "menu-read-only",
            Self::Sync => "menu-sync",
            Self::Remove => "menu-remove",
            Self::Refresh => "menu-refresh",
            Self::LogIn => "menu-log-in",
            Self::EditProvider => "menu-edit-provider",
            Self::RemoveProvider => "menu-remove-provider",
        }
    }

    fn danger(self) -> bool {
        matches!(self, Self::Remove | Self::RemoveProvider)
    }
}

pub(super) struct Menu {
    pub target: MenuTarget,
    pub at: Point<Pixels>,
    pub actions: Vec<MenuAction>,
    /// Read-only is on (a check mark).
    pub checked: bool,
    pub sel: usize,
    pub focus: FocusHandle,
}

/// A short form of a discovery error, for a heading.
fn short(message: &str) -> String {
    let s = kaf_core::manage::view::short_error(message);
    let mut out: String = s.chars().take(40).collect();
    if s.chars().count() > 40 {
        out.push('…');
    }
    out
}

fn plural(n: usize, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

impl KafApp {
    // ---- state ------------------------------------------------------------

    /// Recomputes the sidebar rows; marks and the selection follow keys.
    pub(super) fn rebuild_clusters(&mut self) {
        let mut live: Vec<usize> = (0..self.clusters.len())
            .filter(|&i| !self.removed[i])
            .collect();
        // Config order, not slot order: an edited entry's new slot is last.
        if let Some(config) = &self.manage.config {
            let mut at: HashMap<&str, usize> = HashMap::new();
            for (n, c) in config.clusters.iter().enumerate() {
                at.entry(c.name.as_str()).or_insert(n);
            }
            live.sort_by_key(|&i| at.get(self.clusters[i].name.as_str()).copied());
        }
        let sources: Vec<Option<Source<'_>>> = live
            .iter()
            .map(|&i| {
                self.clusters[i].source.as_ref().map(|s| Source {
                    provider: &s.provider,
                    id: &s.id,
                    kind: &s.kind,
                })
            })
            .collect();
        let items: Vec<Item> = self
            .manage
            .list
            .items(&sources)
            .into_iter()
            .map(|it| match it {
                Item::Cluster(k) => Item::Cluster(live[k]),
                other => other,
            })
            .collect();
        let keys: BTreeSet<String> = items.iter().map(|it| self.item_key(it)).collect();
        self.manage.marked.retain(|k| keys.contains(k));
        if self.manage.sel.as_ref().is_some_and(|k| !keys.contains(k)) {
            self.manage.sel = None;
        }
        self.manage.items = items;
    }

    pub(super) fn item_key(&self, it: &Item) -> String {
        let names: Vec<&str> = self.clusters.iter().map(|c| c.name.as_str()).collect();
        self.manage.list.key(it, &names)
    }

    /// Sends a job to the manager; refuses without one (synthetic data).
    fn job(&mut self, op: Op, cx: &mut Context<Self>) -> Option<u64> {
        let Some(jobs) = self.manage.jobs.clone() else {
            self.notify(
                Notice::Info,
                "Synthetic data: the desktop app doesn't change the config here",
                None,
                cx,
            );
            return None;
        };
        self.manage.next_id += 1;
        let id = self.manage.next_id;
        if jobs.send(Job { id, op }).is_err() {
            self.notify(
                Notice::Error,
                "The cluster manager stopped",
                Some("Restart kaf desktop.".into()),
                cx,
            );
            return None;
        }
        Some(id)
    }

    /// Discovers every provider (or only `only`) in the background.
    pub(super) fn discover(&mut self, only: Option<String>, cx: &mut Context<Self>) {
        let Some(jobs) = &self.manage.jobs else {
            return;
        };
        if only.is_none() {
            self.manage.list.discovered_at = Some(Instant::now());
        }
        let _ = jobs.send(Job {
            id: 0,
            op: Op::Discover { only },
        });
        cx.notify();
    }

    /// The sidebar shows: discover unless a recent discovery is cached.
    pub(super) fn discover_if_stale(&mut self, cx: &mut Context<Self>) {
        if self.manage.jobs.is_some() && self.manage.list.stale(Instant::now()) {
            self.discover(None, cx);
        }
    }

    pub(super) fn on_manage(&mut self, e: Event, cx: &mut Context<Self>) {
        let now = Instant::now();
        if let Event::Suggestions(items, warnings) = e {
            if let Some(s) = &mut self.manage.sheet
                && matches!(s.kind, SheetKind::Add { manual: false })
            {
                s.suggestions = Suggestions { items, warnings };
                cx.notify();
            }
            return;
        }
        let started = matches!(e, Event::Discovering(_));
        match self.manage.list.apply(e, now) {
            None => {
                if started {
                    // Repaint when the spinner is due; nothing shows before.
                    self.manage._spinner = Some(cx.spawn(async move |this, cx| {
                        cx.background_executor().timer(SPINNER_DELAY).await;
                        let _ = this.update(cx, |_, cx| cx.notify());
                    }));
                }
            }
            Some(Event::Config { config, reloaded }) => self.on_config(config, reloaded, cx),
            Some(Event::ConfigInvalid(e)) => self.notify(
                Notice::Error,
                "The config file is invalid now",
                Some(format!("kaf desktop keeps the last valid one: {e}")),
                cx,
            ),
            Some(Event::Tested(id, result)) => {
                if let Some(test) = self.manage.sheet.as_mut().and_then(|s| s.test.as_mut())
                    && test.id == id
                {
                    test.result = Some(result);
                }
            }
            Some(Event::Done(id, result)) => self.on_done(id, result, cx),
            Some(Event::NeedsCredentials {
                id,
                provider,
                key,
                path,
                missing,
            }) => self.on_needs_credentials(id, provider, key, path, missing, cx),
            Some(Event::Checked {
                cluster,
                result,
                elapsed,
            }) => match result {
                Ok(summary) => self.notify(
                    Notice::Done,
                    &format!("{cluster}: connected in {:.1}s", elapsed.as_secs_f64()),
                    Some(summary),
                    cx,
                ),
                Err(e) => self.notify(
                    Notice::Error,
                    &format!("{cluster} is saved but didn't connect"),
                    Some(format!("{e}. Try `kaf doctor -c {cluster}`.")),
                    cx,
                ),
            },
            Some(Event::LoginPending {
                provider,
                url,
                code,
            }) => {
                cx.open_url(&url);
                self.open_sheet(
                    SheetKind::Login {
                        provider,
                        url,
                        code,
                    },
                    None,
                    cx,
                );
            }
            Some(_) => {}
        }
        self.rebuild_clusters();
        cx.notify();
    }

    /// The config on disk changed (a save of ours, or another process): the
    /// cluster slots follow it. A slot's entry never changes: a changed entry
    /// gets a new slot and the old one is dropped and hidden, so an answer
    /// still in flight for the old entry can never land on the new one. The
    /// current cluster follows its entry to the new slot.
    fn on_config(&mut self, config: Arc<Config>, reloaded: bool, cx: &mut Context<Self>) {
        let old = self.manage.config.replace(config.clone());
        let renamed: Vec<(String, String)> = self.manage.renames.values().cloned().collect();
        let known = self.clusters.len();
        let mut keep = vec![false; known];
        let mut current = None;
        // Slots from before this pass; a hand-edited file may repeat a name.
        let live = |m: &Manage, name: &str| {
            m.entries[..known]
                .iter()
                .position(|e| e.as_ref().is_some_and(|e| e.name == name))
        };
        let mut handled = std::collections::HashSet::new();
        for c in &config_clusters(&config) {
            if !handled.insert(c.name.clone()) {
                continue;
            }
            let before = live(&self.manage, &c.name).or_else(|| {
                renamed
                    .iter()
                    .find(|(_, new)| *new == c.name)
                    .and_then(|(old, _)| live(&self.manage, old))
            });
            let same = before.is_some_and(|i| {
                self.manage.entries[i]
                    .as_ref()
                    .and_then(|e| serde_yaml_ng::to_string(e).ok())
                    == serde_yaml_ng::to_string(c).ok()
            });
            match before {
                Some(i) if same => keep[i] = true,
                _ => {
                    let j = self.add_slot(c);
                    if before == Some(self.cluster) {
                        current = Some(j);
                    }
                }
            }
        }
        for (i, keep) in keep.into_iter().enumerate() {
            if !keep && !self.removed[i] {
                self.removed[i] = true;
                self.manage.entries[i] = None;
                let _ = self.tx.send(Cmd::DropCluster(i));
            }
        }
        let next = current.or_else(|| {
            self.removed[self.cluster]
                .then(|| (0..self.clusters.len()).find(|&i| !self.removed[i]))
                .flatten()
        });
        if let Some(i) = next {
            self.show_cluster(i, cx);
        }
        if reloaded {
            self.notify(
                Notice::Info,
                "The config file changed; reloaded it",
                None,
                cx,
            );
            let providers = |c: &Option<Arc<Config>>| {
                c.as_ref()
                    .and_then(|c| serde_yaml_ng::to_string(&c.providers).ok())
            };
            if providers(&old) != providers(&Some(config)) {
                self.discover(None, cx);
            }
        }
    }

    /// A new slot for `c`: the backend gets it and connects.
    fn add_slot(&mut self, c: &Cluster) -> usize {
        let i = self.clusters.len();
        let entry = entry_of(c);
        let providers = self
            .manage
            .config
            .as_ref()
            .map(|c| c.providers.clone())
            .unwrap_or_default();
        let profile = profile_of(c, &providers, self.via.as_deref());
        self.clusters.push(entry.clone());
        self.statuses.push(match &profile {
            Ok(_) => Status::Connecting,
            Err(e) => Status::Err(e.clone()),
        });
        self.offline.push(None);
        self.removed.push(false);
        self.manage.entries.push(Some(c.clone()));
        let ok = profile.is_ok();
        let _ = self.tx.send(Cmd::AddCluster {
            slot: i,
            entry,
            profile: profile.ok().map(Box::new),
        });
        if ok {
            let _ = self.tx.send(Cmd::Probe(i));
        }
        i
    }

    fn on_done(&mut self, id: u64, result: Result<Done, Failure>, cx: &mut Context<Self>) {
        self.manage.importing.remove(&id);
        self.manage.renames.remove(&id);
        let in_sheet = self
            .manage
            .sheet
            .as_ref()
            .is_some_and(|s| s.busy == Some(id));
        let in_prompt = self
            .manage
            .prompt
            .as_ref()
            .is_some_and(|p| p.busy == Some(id));
        if matches!(
            self.manage.sheet.as_ref().map(|s| &s.kind),
            Some(SheetKind::Login { .. })
        ) {
            self.manage.sheet = None;
        }
        match result {
            Ok(done) => {
                if in_sheet {
                    if let Some((_, name, _)) = self.manage.sheet.as_ref().and_then(Sheet::preview)
                    {
                        self.manage.sel = Some(self.not_imported(name).first().map_or_else(
                            || format!("g:{name}"),
                            |&j| self.item_key(&Item::Found(name.into(), j)),
                        ));
                        self.sheet_focus = true;
                    }
                    self.manage.sheet = None;
                }
                if in_prompt {
                    self.manage.prompt = None;
                }
                if let Some(name) = done.select {
                    self.manage.sel = Some(format!("c:{name}"));
                }
                self.notify(Notice::Done, &done.message, done.notes.first().cloned(), cx);
            }
            Err(f) => {
                if in_sheet && let Some(s) = self.manage.sheet.as_mut() {
                    s.busy = None;
                    s.test = None;
                    s.error = Some((f.message, f.hints));
                } else if in_prompt && let Some(p) = self.manage.prompt.as_mut() {
                    p.busy = None;
                    p.error = Some(match f.hints.first() {
                        Some(h) => format!("{} {h}", f.message),
                        None => f.message,
                    });
                } else {
                    self.notify(Notice::Error, &f.message, f.hints.first().cloned(), cx);
                }
            }
        }
    }

    fn on_needs_credentials(
        &mut self,
        id: u64,
        provider: String,
        key: DiscKey,
        path: String,
        missing: Missing,
        cx: &mut Context<Self>,
    ) {
        self.manage.importing.remove(&id);
        let item = found_key_of(&provider, &key.kind, &key.id);
        let again = self
            .manage
            .prompt
            .as_ref()
            .is_some_and(|p| p.busy == Some(id));
        let fields = match &missing {
            Missing::Password { .. } => vec![
                Field::new("Username", "SASL user", "", cx),
                Field::secret("Password", "password, or env:VAR, keyring:…", cx),
            ],
            Missing::User { .. } => Vec::new(),
        };
        self.manage.prompt = Some(Prompt {
            provider,
            key,
            item: item.clone(),
            path,
            missing,
            fields,
            busy: None,
            error: again.then(|| "These credentials were not enough; check them.".into()),
        });
        self.manage.sel = Some(item);
        self.prompt_focus = true;
    }

    // ---- actions ----------------------------------------------------------

    /// Enter or a click on a sidebar row.
    pub(super) fn activate_item(&mut self, it: &Item, w: &mut Window, cx: &mut Context<Self>) {
        self.manage.sel = Some(self.item_key(it));
        match it {
            Item::Cluster(i) => self.select_cluster(*i, w, cx),
            Item::Found(p, j) => {
                let key = self.item_key(it);
                if self.manage.prompt.as_ref().is_some_and(|pr| pr.item == key) {
                    self.prompt_focus = true;
                } else {
                    self.import(&p.clone(), vec![*j], cx);
                }
            }
            Item::Group(Some(p)) | Item::Note(p) if self.manage.provider(p).is_some() => {
                self.discover(Some(p.clone()), cx);
            }
            _ => {}
        }
        cx.notify();
    }

    pub(super) fn toggle_mark(&mut self, key: String, cx: &mut Context<Self>) {
        if !key.starts_with("f:") {
            return;
        }
        if !self.manage.marked.remove(&key) {
            self.manage.marked.insert(key);
        }
        cx.notify();
    }

    fn import(&mut self, provider: &str, js: Vec<usize>, cx: &mut Context<Self>) {
        let Some(found) = self.manage.list.found(provider) else {
            return;
        };
        let picks: Vec<(DiscKey, String)> = js
            .iter()
            .filter_map(|&j| found.clusters.get(j))
            .map(|d| (DiscKey::of(d), found_key(provider, d)))
            .filter(|(_, k)| !self.manage.busy(k))
            .collect();
        if picks.is_empty() {
            return;
        }
        let keys: Vec<String> = picks.iter().map(|(_, k)| k.clone()).collect();
        let op = Op::Import {
            provider: provider.to_string(),
            clusters: picks.into_iter().map(|(d, _)| d).collect(),
            creds: EntryCredentials::Auto,
        };
        if let Some(id) = self.job(op, cx) {
            self.manage.importing.insert(id, keys);
        }
    }

    /// The marked rows, one import per provider.
    pub(super) fn import_marked(&mut self, cx: &mut Context<Self>) {
        let mut by_provider: Vec<(String, Vec<usize>)> = Vec::new();
        for it in self.manage.items.clone() {
            if let Item::Found(p, j) = &it
                && self.manage.marked.contains(&self.item_key(&it))
            {
                match by_provider.iter_mut().find(|(q, _)| q == p) {
                    Some((_, v)) => v.push(*j),
                    None => by_provider.push((p.clone(), vec![*j])),
                }
            }
        }
        self.manage.marked.clear();
        for (p, js) in by_provider {
            self.import(&p, js, cx);
        }
        cx.notify();
    }

    /// Everything `provider` found that the config lacks.
    pub(super) fn import_all(&mut self, provider: &str, cx: &mut Context<Self>) {
        let js = self.not_imported(provider);
        if js.is_empty() {
            return;
        }
        self.import(provider, js, cx);
        cx.notify();
    }

    fn not_imported(&self, provider: &str) -> Vec<usize> {
        self.manage
            .items
            .iter()
            .filter_map(|it| match it {
                Item::Found(q, j) if q == provider => Some(*j),
                _ => None,
            })
            .collect()
    }

    pub(super) fn submit_prompt(&mut self, choice: Option<String>, cx: &mut Context<Self>) {
        let Some(p) = self.manage.prompt.as_ref().filter(|p| p.busy.is_none()) else {
            return;
        };
        let creds = match (&p.missing, choice) {
            (Missing::User { .. }, Some(u)) => input::credentials(&p.missing, &u, ""),
            (Missing::User { users }, None) => Err(format!("Pick one of: {}.", users.join(", "))),
            (Missing::Password { .. }, _) => {
                let text = |i: usize| p.fields.get(i).map(|f| f.text(cx)).unwrap_or_default();
                input::credentials(&p.missing, &text(0), &text(1))
            }
        };
        let creds = match creds {
            Ok(c) => c,
            Err(e) => {
                if let Some(p) = self.manage.prompt.as_mut() {
                    p.error = Some(e);
                }
                cx.notify();
                return;
            }
        };
        let op = Op::Import {
            provider: p.provider.clone(),
            clusters: vec![p.key.clone()],
            creds,
        };
        let item = p.item.clone();
        if let Some(id) = self.job(op, cx) {
            self.manage.importing.insert(id, vec![item]);
            if let Some(p) = self.manage.prompt.as_mut() {
                p.busy = Some(id);
                p.error = None;
            }
        }
        cx.notify();
    }

    pub(super) fn close_prompt(&mut self, cx: &mut Context<Self>) {
        if self
            .manage
            .prompt
            .as_ref()
            .is_some_and(|p| p.busy.is_none())
        {
            self.manage.prompt = None;
            cx.notify();
        }
    }

    // ---- menus ------------------------------------------------------------

    pub(super) fn open_menu(
        &mut self,
        target: MenuTarget,
        at: Point<Pixels>,
        w: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.manage.jobs.is_none() {
            return;
        }
        let (actions, checked) = match &target {
            MenuTarget::Cluster(i) => {
                let Some(c) = self.manage.entry(&self.clusters[*i].name) else {
                    self.notify(
                        Notice::Info,
                        "A built-in default, not in the config",
                        Some("Add a cluster with + to replace it.".into()),
                        cx,
                    );
                    return;
                };
                let mut a = vec![MenuAction::Edit, MenuAction::Rename, MenuAction::ReadOnly];
                if c.source.is_some() {
                    a.push(MenuAction::Sync);
                }
                a.push(MenuAction::Remove);
                (a, c.read_only)
            }
            MenuTarget::Provider(p) => {
                let Some(r) = self.manage.provider(p) else {
                    self.notify(
                        Notice::Info,
                        &format!("{p} is no provider kaf can ask"),
                        Some("Its clusters stay as they are.".into()),
                        cx,
                    );
                    return;
                };
                let mut a = vec![MenuAction::Refresh];
                if !r.implicit {
                    if r.caps.contains(Caps::LOGIN) {
                        a.push(MenuAction::LogIn);
                    }
                    a.extend([
                        MenuAction::Sync,
                        MenuAction::EditProvider,
                        MenuAction::RemoveProvider,
                    ]);
                }
                (a, false)
            }
        };
        let focus = cx.focus_handle();
        w.focus(&focus, cx);
        self.manage.menu = Some(Menu {
            target,
            at,
            actions,
            checked,
            sel: 0,
            focus,
        });
        cx.notify();
    }

    pub(super) fn close_menu(&mut self, w: &mut Window, cx: &mut Context<Self>) {
        if self.manage.menu.take().is_some() {
            w.focus(&self.sidebar_focus, cx);
            cx.notify();
        }
    }

    pub(super) fn run_menu(&mut self, action: MenuAction, w: &mut Window, cx: &mut Context<Self>) {
        let Some(menu) = self.manage.menu.take() else {
            return;
        };
        w.focus(&self.sidebar_focus, cx);
        match (menu.target, action) {
            (MenuTarget::Cluster(i), a) => {
                let name = self.clusters[i].name.clone();
                let Some(c) = self.manage.entry(&name).cloned() else {
                    return;
                };
                match a {
                    MenuAction::Edit => self.open_sheet(
                        SheetKind::EditCluster {
                            name,
                            orig: ClusterFields::of(&c),
                        },
                        Some(w),
                        cx,
                    ),
                    MenuAction::Rename => self.open_sheet(SheetKind::Rename { name }, Some(w), cx),
                    MenuAction::Remove => self.open_sheet(
                        SheetKind::RemoveCluster {
                            name,
                            from: c.source.map(|s| s.provider),
                        },
                        Some(w),
                        cx,
                    ),
                    MenuAction::ReadOnly => {
                        let _ = self.job(
                            Op::EditCluster {
                                name,
                                edit: ClusterEdit {
                                    read_only: Some(!c.read_only),
                                    ..Default::default()
                                },
                            },
                            cx,
                        );
                    }
                    MenuAction::Sync => {
                        let _ = self.job(Op::Sync(SyncTarget::Cluster(name)), cx);
                    }
                    _ => {}
                }
            }
            (MenuTarget::Provider(p), a) => match a {
                MenuAction::Refresh => self.discover(Some(p), cx),
                MenuAction::LogIn => {
                    let _ = self.job(Op::Login { name: p }, cx);
                }
                MenuAction::Sync => {
                    let _ = self.job(Op::Sync(SyncTarget::Provider(p)), cx);
                }
                MenuAction::EditProvider => {
                    if let Some(r) = self.manage.provider(&p).cloned() {
                        self.open_sheet(
                            SheetKind::EditProvider {
                                name: r.name,
                                type_id: r.type_id,
                                settings: r.settings,
                            },
                            Some(w),
                            cx,
                        );
                    }
                }
                MenuAction::RemoveProvider => {
                    let clusters = self
                        .manage
                        .config
                        .as_ref()
                        .map_or(0, |c| kaf_core::provider::imported(c, &p).count());
                    self.open_sheet(SheetKind::RemoveProvider { name: p, clusters }, Some(w), cx);
                }
                _ => {}
            },
        }
        cx.notify();
    }

    fn step_menu(&mut self, delta: isize, cx: &mut Context<Self>) {
        if let Some(m) = self.manage.menu.as_mut() {
            let n = m.actions.len() as isize;
            m.sel = (m.sel as isize + delta).rem_euclid(n.max(1)) as usize;
            cx.notify();
        }
    }

    // ---- sheets -----------------------------------------------------------

    pub(super) fn open_add(&mut self, manual: bool, w: &mut Window, cx: &mut Context<Self>) {
        if self.manage.jobs.is_none() {
            self.notify(
                Notice::Info,
                "Synthetic data: the desktop app doesn't change the config here",
                None,
                cx,
            );
            return;
        }
        let kind = SheetKind::Add { manual };
        if let Some(s) = &self.manage.sheet
            && (s.busy.is_some() || s.kind == kind)
        {
            return;
        }
        self.open_sheet(kind, Some(w), cx);
        if !manual {
            self.job(Op::Suggest, cx);
        }
    }

    fn open_sheet(&mut self, kind: SheetKind, w: Option<&mut Window>, cx: &mut Context<Self>) {
        let k8s = |s: &Mapping, cx: &mut Context<Self>| {
            vec![
                Field::new(
                    "Context",
                    "kube context; empty = the current one",
                    &input::joined(s.get("context")),
                    cx,
                ),
                Field::new(
                    "Namespaces",
                    "kafka, redpanda; empty = all namespaces",
                    &input::joined(s.get("namespaces")),
                    cx,
                ),
                Field::dropdown(
                    "Kinds",
                    [
                        ("", "All kinds"),
                        ("strimzi", "Strimzi"),
                        ("redpanda", "Redpanda"),
                        ("confluent", "Confluent"),
                        ("service", "Service"),
                    ]
                    .map(|(v, label)| (v.into(), label.into()))
                    .into(),
                    &input::joined(s.get("kinds")),
                    true,
                    cx,
                ),
            ]
        };
        let (fields, check) = match &kind {
            SheetKind::Discover { type_id, choices } => {
                let mut fields = vec![discovery::picker(type_id, choices, cx)];
                if type_id == kaf_core::provider::k8s::TYPE_ID {
                    fields.extend(k8s(&Mapping::new(), cx).into_iter().skip(1));
                }
                (fields, false)
            }
            SheetKind::Add { manual: false } => {
                let mut f = vec![Field::new("Name", "empty = the context name", "", cx)];
                f.extend(k8s(&Mapping::new(), cx));
                (f, false)
            }
            SheetKind::Add { manual: true } => (
                vec![
                    Field::new("Name", "e.g. staging", "", cx),
                    Field::new("Brokers", "host:9092, host2:9092", "", cx),
                    Field::choices(
                        "Security",
                        "Automatic",
                        &["PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"],
                        "",
                        cx,
                    ),
                    Field::choices(
                        "Mechanism",
                        "Automatic",
                        &["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512", "AWS_MSK_IAM"],
                        "",
                        cx,
                    ),
                    Field::new("Username", "SASL user", "", cx),
                    Field::secret("Password", "password, or env:VAR, keyring:…, cmd:…", cx),
                    Field::new(
                        "Registry",
                        "Schema Registry URL; empty = look for one",
                        "",
                        cx,
                    ),
                ],
                false,
            ),
            SheetKind::EditCluster { orig, .. } => {
                let mut f = vec![
                    Field::new("Name", "entry name", &orig.name, cx),
                    Field::new("Brokers", "host:9092, host2:9092", &orig.brokers, cx),
                    Field::new(
                        "Registry",
                        "Schema Registry URL; empty = none",
                        &orig.registry,
                        cx,
                    ),
                    Field::choices(
                        "Color",
                        "None",
                        &[
                            "red", "orange", "yellow", "green", "blue", "cyan", "purple", "gray",
                            "accent",
                        ],
                        &orig.color,
                        cx,
                    ),
                ];
                if let Some(u) = &orig.username {
                    f.push(Field::new("Username", "SASL user", u, cx));
                    f.push(Field::secret("Password", "empty keeps the current one", cx));
                }
                (f, orig.read_only)
            }
            SheetKind::Rename { name } => {
                (vec![Field::new("New name", "entry name", name, cx)], false)
            }
            SheetKind::RemoveCluster { .. } => (
                vec![Field::new("Confirm", "type the cluster name", "", cx)],
                false,
            ),
            SheetKind::EditProvider {
                name,
                type_id,
                settings,
            } => {
                let mut f = vec![Field::new("Name", "provider name", name, cx)];
                if type_id == kaf_core::provider::k8s::TYPE_ID {
                    f.extend(k8s(settings, cx));
                } else {
                    let json = input::settings_line(settings);
                    f.push(Field::new(
                        "Settings",
                        "YAML or JSON, as under providers:",
                        &json,
                        cx,
                    ));
                }
                (f, false)
            }
            SheetKind::RemoveProvider { .. } => (
                vec![Field::new("Confirm", "type the provider name", "", cx)],
                false,
            ),
            SheetKind::Login { .. } => (Vec::new(), false),
        };
        let focus = cx.focus_handle();
        if let Some(w) = w {
            match fields.first() {
                Some(f) => f.focus(w, cx),
                None => w.focus(&focus, cx),
            }
        } else {
            self.sheet_focus = true;
        }
        self.manage.menu = None;
        self.manage.sheet = Some(Sheet {
            suggestions: Suggestions::default(),
            scroll: gpui::ScrollHandle::new(),
            test: None,
            kind,
            fields,
            check,
            busy: None,
            error: None,
            focus,
        });
        cx.notify();
    }

    pub(super) fn close_sheet(&mut self, w: &mut Window, cx: &mut Context<Self>) {
        if self.manage.sheet.as_ref().is_some_and(|s| s.busy.is_none()) {
            self.manage.sheet = None;
            w.focus(&self.sidebar_focus, cx);
            cx.notify();
        }
    }

    fn sheet_op(&self, s: &Sheet, cx: &App) -> Result<Option<Op>, String> {
        let text = |i: usize| s.fields.get(i).map(|f| f.text(cx)).unwrap_or_default();
        Ok(Some(match &s.kind {
            SheetKind::Discover { type_id, choices } => {
                let selected = text(0);
                let s = choices
                    .iter()
                    .find(|s| s.name == selected)
                    .ok_or("This identity is no longer available. Reopen discovery.")?;
                let settings = if type_id == kaf_core::provider::k8s::TYPE_ID {
                    input::k8s_settings(
                        &s.settings,
                        &input::joined(s.settings.get("context")),
                        &text(1),
                        &text(2),
                    )
                } else {
                    s.settings.clone()
                };
                Op::AddProvider {
                    type_id: type_id.clone(),
                    name: Some(s.name.clone()),
                    settings,
                }
            }
            SheetKind::Add { manual: false } => Op::AddProvider {
                type_id: kaf_core::provider::k8s::TYPE_ID.into(),
                name: input::opt(&text(0)),
                settings: input::k8s_settings(&Mapping::new(), &text(1), &text(2), &text(3)),
            },
            SheetKind::Add { manual: true } => Op::AddCluster(
                NewCluster {
                    name: &text(0),
                    brokers: &text(1),
                    security: &text(2),
                    mechanism: &text(3),
                    username: &text(4),
                    password: &text(5),
                    registry: &text(6),
                    read_only: s.check,
                }
                .spec()?,
            ),
            SheetKind::EditCluster { name, orig } => {
                let now = ClusterFields {
                    name: text(0),
                    brokers: text(1),
                    registry: text(2),
                    color: text(3),
                    read_only: s.check,
                    username: orig.username.as_ref().map(|_| text(4)),
                };
                let password = if orig.username.is_some() {
                    text(5)
                } else {
                    String::new()
                };
                Op::EditCluster {
                    name: name.clone(),
                    edit: orig.edit(&now, &password)?,
                }
            }
            SheetKind::Rename { name } => Op::EditCluster {
                name: name.clone(),
                edit: ClusterEdit {
                    name: Some(input::rename(name, &text(0))?),
                    ..Default::default()
                },
            },
            SheetKind::RemoveCluster { name, .. } => {
                input::confirm(name, &text(0))?;
                Op::RemoveCluster { name: name.clone() }
            }
            SheetKind::EditProvider {
                name,
                type_id,
                settings,
            } => {
                let new_name = input::provider_name(&text(0))?;
                let next = if type_id == kaf_core::provider::k8s::TYPE_ID {
                    input::k8s_settings(settings, &text(1), &text(2), &text(3))
                } else {
                    input::provider_settings(settings, &text(1))?
                };
                Op::EditProvider {
                    name: name.clone(),
                    new_name,
                    settings: next,
                }
            }
            SheetKind::RemoveProvider { name, .. } => {
                input::confirm(name, &text(0))?;
                Op::RemoveProvider {
                    name: name.clone(),
                    with_clusters: s.check,
                }
            }
            SheetKind::Login { .. } => return Ok(None),
        }))
    }

    pub(super) fn submit_sheet(&mut self, w: &mut Window, cx: &mut Context<Self>) {
        let Some(s) = self.manage.sheet.as_ref().filter(|s| s.busy.is_none()) else {
            return;
        };
        if s.testing() {
            return;
        }
        if matches!(s.kind, SheetKind::Discover { .. }) && s.preview().is_none() {
            return self.test_sheet(cx);
        }
        let op = match self.sheet_op(s, cx) {
            Ok(Some(op)) => match s.preview() {
                Some((preview, _, _)) => Op::SavePreview { preview },
                None => op,
            },
            Ok(None) => return self.close_sheet(w, cx),
            Err(e) => {
                if let Some(s) = self.manage.sheet.as_mut() {
                    s.test = None;
                    s.error = Some((e, Vec::new()));
                }
                cx.notify();
                return;
            }
        };
        let rename = match &op {
            Op::EditCluster {
                name,
                edit: ClusterEdit {
                    name: Some(new), ..
                },
            } => Some((name.clone(), new.clone())),
            _ => None,
        };
        if let Some(id) = self.job(op, cx) {
            if let Some(r) = rename {
                self.manage.renames.insert(id, r);
            }
            if let Some(s) = self.manage.sheet.as_mut() {
                s.busy = Some(id);
                s.error = None;
                w.focus(&s.focus, cx);
            }
        }
        cx.notify();
    }

    fn step_sheet_field(&self, back: bool, w: &mut Window, cx: &mut Context<Self>) {
        if let Some(s) = self.manage.sheet.as_ref().filter(|s| s.busy.is_none()) {
            let next = Field::step(&s.fields, back, w, cx);
            // In Add, the tabs and provider choices form the first scroll item.
            let header = usize::from(matches!(s.kind, SheetKind::Add { .. }));
            s.scroll.scroll_to_item(header + next);
        }
    }

    /// Focus requested where no window was at hand (an event).
    pub(super) fn apply_manage_focus(&mut self, w: &mut Window, cx: &mut Context<Self>) {
        if std::mem::take(&mut self.sheet_focus) {
            let Some(s) = &self.manage.sheet else {
                w.focus(&self.sidebar_focus, cx);
                return;
            };
            match s.fields.first() {
                Some(f) => f.focus(w, cx),
                None => w.focus(&s.focus, cx),
            }
        }
        if std::mem::take(&mut self.prompt_focus)
            && let Some(f) = self.manage.prompt.as_ref().and_then(|p| p.fields.first())
        {
            f.focus(w, cx);
        }
    }

    // ---- sidebar keys -----------------------------------------------------

    fn sidebar_index(&self) -> Option<usize> {
        let sel = self.manage.sel.as_ref()?;
        self.manage
            .items
            .iter()
            .position(|it| self.item_key(it) == *sel)
    }

    fn selectable(it: &Item) -> bool {
        !matches!(it, Item::Suggested | Item::Group(None))
    }

    pub(super) fn sidebar_move(&mut self, delta: isize, cx: &mut Context<Self>) {
        let n = self.manage.items.len();
        if n == 0 {
            return;
        }
        let Some(start) = self.sidebar_index() else {
            // The first key lands on the current cluster (or the first row).
            let at = self
                .manage
                .items
                .iter()
                .position(|it| *it == Item::Cluster(self.cluster))
                .or_else(|| self.manage.items.iter().position(Self::selectable));
            self.manage.sel = at.map(|i| self.item_key(&self.manage.items[i]));
            cx.notify();
            return;
        };
        let mut i = start as isize;
        loop {
            i += delta.signum();
            if i < 0 || i >= n as isize {
                return;
            }
            if Self::selectable(&self.manage.items[i as usize]) {
                break;
            }
        }
        self.manage.sel = Some(self.item_key(&self.manage.items[i as usize]));
        cx.notify();
    }

    fn selected_item(&self) -> Option<Item> {
        self.sidebar_index().map(|i| self.manage.items[i].clone())
    }

    fn on_sidebar_confirm(&mut self, w: &mut Window, cx: &mut Context<Self>) {
        if let Some(it) = self.selected_item() {
            self.activate_item(&it, w, cx);
        }
    }

    fn on_sidebar_mark(&mut self, cx: &mut Context<Self>) {
        if let Some(k) = self.manage.sel.clone() {
            self.toggle_mark(k, cx);
            self.sidebar_move(1, cx);
        }
    }

    /// Shift-F10: the menu of the row the keyboard is on.
    fn on_sidebar_menu(&mut self, w: &mut Window, cx: &mut Context<Self>) {
        let Some(it) = self.selected_item() else {
            return;
        };
        let target = match it {
            Item::Cluster(i) => MenuTarget::Cluster(i),
            Item::Group(Some(p)) | Item::Note(p) | Item::Found(p, _) => MenuTarget::Provider(p),
            _ => return,
        };
        let at = gpui::point(px(SIDEBAR_W - 24.), px(120.));
        self.open_menu(target, at, w, cx);
    }

    fn group_of(&self, it: &Item) -> Option<String> {
        match it {
            Item::Group(p) => p.clone(),
            Item::Note(p) | Item::Found(p, _) => Some(p.clone()),
            Item::Cluster(i) => self.clusters[*i]
                .source
                .as_ref()
                .map(|s| s.provider.clone()),
            _ => None,
        }
    }

    // ---- rendering --------------------------------------------------------

    /// The "Clusters" heading with the add button.
    pub(super) fn render_clusters_heading(&self, t: &Theme, cx: &mut Context<Self>) -> AnyElement {
        let slow = self.manage.list.discovering(Instant::now(), SPINNER_DELAY);
        div()
            .px_4()
            .pt_4()
            .pb_1p5()
            .flex()
            .items_center()
            .gap_1p5()
            .text_size(px(size::XS))
            .font_weight(FontWeight::MEDIUM)
            .text_color(t.text_faint)
            .child(div().flex_1().child("Clusters"))
            .when(slow, |el| el.child("discovering…"))
            .when(self.manage.jobs.is_some(), |el| {
                el.child(
                    div()
                        .id("add-cluster")
                        .debug_selector(|| "add-cluster".into())
                        .role(Role::Button)
                        .aria_label("Add a cluster or provider")
                        .size(px(20.))
                        .rounded(px(4.))
                        .flex()
                        .items_center()
                        .justify_center()
                        .cursor_pointer()
                        .hover(|s| s.bg(t.hover))
                        .on_click(
                            cx.listener(|this, _: &ClickEvent, w, cx| this.open_add(true, w, cx)),
                        )
                        .child(icon(Icon::Plus, 13., t.text_muted)),
                )
            })
            .into_any_element()
    }

    /// The rows under "Clusters".
    pub(super) fn render_cluster_items(
        &self,
        t: &Theme,
        w: &Window,
        cx: &mut Context<Self>,
    ) -> Vec<AnyElement> {
        let now = Instant::now();
        let mut out = Vec::new();
        let keyboard = self.sidebar_focus.contains_focused(w, cx);
        for it in &self.manage.items {
            let key = self.item_key(it);
            let focused = keyboard && self.manage.sel.as_deref() == Some(key.as_str());
            let el = match it {
                Item::Cluster(i) => self.cluster_row(t, *i, focused, cx),
                Item::Suggested | Item::Suggestion(_) => continue,
                Item::Group(p) => self.group_row(t, p.as_deref(), focused, now, cx),
                Item::Note(p) => self.note_row(t, p, focused, cx),
                Item::Found(p, j) => self.found_row(t, p, *j, &key, focused, cx),
            };
            out.push(el);
            if let Item::Found(..) = it
                && let Some(pr) = self.manage.prompt.as_ref().filter(|pr| pr.item == key)
            {
                out.push(self.render_prompt(t, pr, w, cx));
            }
        }
        if !self.manage.marked.is_empty() {
            let n = self.manage.marked.len();
            out.push(
                div()
                    .mx_2()
                    .mt_1()
                    .px_2()
                    .py_1p5()
                    .rounded(px(6.))
                    .bg(t.surface_raised)
                    .border_1()
                    .border_color(t.border)
                    .flex()
                    .items_center()
                    .gap_2()
                    .text_size(px(size::XS))
                    .child(
                        div()
                            .flex_1()
                            .text_color(t.text_muted)
                            .child(format!("{n} marked")),
                    )
                    .child(
                        button(
                            t,
                            "import-marked",
                            &format!("Import {n}"),
                            None,
                            BtnKind::Primary,
                            true,
                        )
                        .debug_selector(|| "import-marked".into())
                        .on_click(
                            cx.listener(|this, _: &ClickEvent, _, cx| this.import_marked(cx)),
                        ),
                    )
                    .child(
                        button(t, "clear-marked", "Clear", None, BtnKind::Ghost, true).on_click(
                            cx.listener(|this, _: &ClickEvent, _, cx| {
                                this.manage.marked.clear();
                                cx.notify();
                            }),
                        ),
                    )
                    .into_any_element(),
            );
        }
        out
    }

    fn group_row(
        &self,
        t: &Theme,
        p: Option<&str>,
        focused: bool,
        now: Instant,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let Some(p) = p else {
            return sub_heading(t, "Configured");
        };
        let d = self.manage.list.discovery.get(p);
        let status: Option<(String, Hsla)> = match d {
            Some(d) if d.slow(now, SPINNER_DELAY) => Some(("discovering…".into(), t.text_faint)),
            Some(d) => match &d.result {
                Some(Err(f)) => Some((short(&f.message), t.danger)),
                Some(Ok(f)) => {
                    let n = self.not_imported(p).len();
                    (f.clusters.is_empty())
                        .then(|| ("found nothing".to_string(), t.text_faint))
                        .or_else(|| (n > 0).then(|| (format!("{n} to import"), t.text_faint)))
                }
                None => None,
            },
            None => None,
        };
        let slow = d.is_some_and(|d| d.slow(now, SPINNER_DELAY));
        let n = self.not_imported(p).len();
        let name = p.to_string();
        let menu_name = name.clone();
        let all_name = name.clone();
        let sel = format!("provider-{p}");
        let menu_sel = format!("provider-menu-{p}");
        let all_sel = format!("import-all-{p}");
        div()
            .id(SharedString::from(sel.clone()))
            .debug_selector(move || sel.clone())
            .role(Role::Heading)
            .aria_label(format!("Provider {p}"))
            .mx_2()
            .mt_2()
            .px_2()
            .h(px(24.))
            .rounded(px(6.))
            .flex()
            .items_center()
            .gap_1p5()
            .text_size(px(size::XS))
            .when(focused, |el| el.bg(t.hover))
            .on_mouse_down(
                MouseButton::Right,
                cx.listener(move |this, e: &MouseDownEvent, w, cx| {
                    this.open_menu(MenuTarget::Provider(menu_name.clone()), e.position, w, cx);
                    // The sidebar would take the focus from the menu.
                    w.prevent_default();
                }),
            )
            .child(
                div()
                    .font_weight(FontWeight::SEMIBOLD)
                    .text_color(t.text_muted)
                    .truncate()
                    .child(name.clone()),
            )
            .children(slow.then(|| {
                status_dot(t.accent)
                    .with_animation(
                        SharedString::from(format!("disc-{p}")),
                        Animation::new(Duration::from_millis(900))
                            .repeat()
                            .with_easing(pulsating_between(0.3, 1.0)),
                        |el, d| el.opacity(d),
                    )
                    .into_any_element()
            }))
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .truncate()
                    .children(status.map(|(s, c)| div().text_color(c).child(s))),
            )
            .when(n > 1, |el| {
                el.child(
                    div()
                        .id(SharedString::from(all_sel.clone()))
                        .debug_selector(move || all_sel.clone())
                        .role(Role::Button)
                        .aria_label(format!("Import all {n} clusters of {p}"))
                        .px_1()
                        .rounded(px(4.))
                        .text_color(t.accent)
                        .cursor_pointer()
                        .hover(|s| s.bg(t.hover))
                        .on_click(cx.listener(move |this, _: &ClickEvent, _, cx| {
                            this.import_all(&all_name, cx)
                        }))
                        .child("Import all"),
                )
            })
            .when(self.manage.jobs.is_some(), |el| {
                el.child(
                    div()
                        .id(SharedString::from(menu_sel.clone()))
                        .debug_selector(move || menu_sel.clone())
                        .role(Role::Button)
                        .aria_label(format!("Actions for provider {name}"))
                        .size(px(18.))
                        .rounded(px(4.))
                        .flex()
                        .items_center()
                        .justify_center()
                        .cursor_pointer()
                        .hover(|s| s.bg(t.hover))
                        .on_mouse_down(MouseButton::Left, |_, _, cx| cx.stop_propagation())
                        .on_click(cx.listener(move |this, e: &ClickEvent, w, cx| {
                            this.open_menu(MenuTarget::Provider(name.clone()), e.position(), w, cx)
                        }))
                        .child(icon(Icon::Ellipsis, 13., t.text_faint)),
                )
            })
            .into_any_element()
    }

    /// Why a provider's discovery failed or warned, and the action that helps.
    fn note_row(&self, t: &Theme, p: &str, focused: bool, cx: &mut Context<Self>) -> AnyElement {
        let d = self.manage.list.discovery.get(p);
        let (message, hint, failed) = match d.and_then(|d| d.result.as_ref()) {
            Some(Err(f)) => (f.message.clone(), f.hints.first().cloned(), true),
            Some(Ok(f)) => (f.warnings.join("; "), None, false),
            None => return div().into_any_element(),
        };
        let action = match (failed, Problem::of(&message)) {
            (false, _) => None,
            (true, Some(Problem::Login))
                if self
                    .manage
                    .provider(p)
                    .is_some_and(|r| !r.implicit && r.caps.contains(Caps::LOGIN)) =>
            {
                Some(("Log in", MenuAction::LogIn))
            }
            (true, Some(Problem::Forbidden | Problem::NoContext)) if self.manage.configured(p) => {
                Some(("Edit provider", MenuAction::EditProvider))
            }
            (true, _) => Some(("Retry", MenuAction::Refresh)),
        };
        let name = p.to_string();
        let sel = format!("note-{p}");
        let act_sel = format!("note-action-{p}");
        div()
            .id(SharedString::from(sel.clone()))
            .debug_selector(move || sel.clone())
            .role(Role::Alert)
            .mx_2()
            .px_2()
            .py_1p5()
            .rounded(px(6.))
            .bg(if failed {
                t.danger.opacity(0.08)
            } else {
                t.warning.opacity(0.08)
            })
            .when(focused, |el| el.border_1().border_color(t.border_strong))
            .flex()
            .flex_col()
            .gap_1()
            .text_size(px(size::XS))
            .child(
                div()
                    .flex()
                    .gap_1p5()
                    .child(icon(
                        Icon::Alert,
                        12.,
                        if failed { t.danger } else { t.warning },
                    ))
                    .child(div().flex_1().min_w_0().text_color(t.text).child(message)),
            )
            .children(hint.map(|h| div().text_color(t.text_muted).child(h)))
            .children(action.map(|(label, a)| {
                div().flex().child(
                    button(
                        t,
                        SharedString::from(act_sel.clone()),
                        label,
                        None,
                        BtnKind::Default,
                        true,
                    )
                    .debug_selector(move || act_sel.clone())
                    .on_click(cx.listener(
                        move |this, _: &ClickEvent, w, cx| this.note_action(&name, a, w, cx),
                    )),
                )
            }))
            .into_any_element()
    }

    fn note_action(&mut self, p: &str, a: MenuAction, w: &mut Window, cx: &mut Context<Self>) {
        self.manage.menu = Some(Menu {
            target: MenuTarget::Provider(p.to_string()),
            at: Point::default(),
            actions: vec![a],
            checked: false,
            sel: 0,
            focus: cx.focus_handle(),
        });
        self.run_menu(a, w, cx);
    }

    fn found_row(
        &self,
        t: &Theme,
        p: &str,
        j: usize,
        key: &str,
        focused: bool,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let Some(d) = self.manage.list.found(p).and_then(|f| f.clusters.get(j)) else {
            return div().into_any_element();
        };
        let busy = self.manage.busy(key);
        let marked = self.manage.marked.contains(key);
        let item = Item::Found(p.to_string(), j);
        let mark_key = key.to_string();
        let sel = format!("found-{p}-{}", d.id);
        let mark_sel = format!("mark-{p}-{}", d.id);
        let meta = if busy {
            "importing…".to_string()
        } else {
            format!("{} · {}", d.kind, d.path)
        };
        div()
            .id(SharedString::from(key.to_string()))
            .debug_selector(move || sel.clone())
            .role(Role::ListItem)
            .aria_label(format!(
                "{}, discovered by {p}, not imported; press Enter to import",
                d.name
            ))
            .aria_selected(marked)
            .group("found")
            .mx_2()
            .px_2()
            .py(px(5.))
            .rounded(px(6.))
            .flex()
            .items_center()
            .gap_2()
            .opacity(if busy { 0.8 } else { 0.62 })
            .cursor_pointer()
            .when(focused || marked, |el| el.bg(t.hover))
            .border_1()
            .border_color(ring(t, focused))
            .when(!focused && !marked, |el| {
                el.hover(|s| s.bg(t.hover).opacity(1.))
            })
            .on_click(cx.listener(move |this, e: &ClickEvent, w, cx| {
                w.focus(&this.sidebar_focus, cx);
                if e.modifiers().secondary(cx) || e.modifiers().shift {
                    this.manage.sel = Some(mark_key.clone());
                    this.toggle_mark(mark_key.clone(), cx);
                } else {
                    this.activate_item(&item, w, cx);
                }
            }))
            .child(
                div()
                    .id(SharedString::from(mark_sel.clone()))
                    .debug_selector(move || mark_sel.clone())
                    .role(Role::CheckBox)
                    .aria_label("Mark for import")
                    .size(px(14.))
                    .flex_none()
                    .rounded(px(3.))
                    .border_1()
                    .border_color(t.border_strong)
                    .flex()
                    .items_center()
                    .justify_center()
                    .when(marked, |el| el.bg(t.accent).border_color(t.accent))
                    .on_click({
                        let k = key.to_string();
                        cx.listener(move |this, _: &ClickEvent, _, cx| {
                            cx.stop_propagation();
                            this.toggle_mark(k.clone(), cx)
                        })
                    })
                    .children(marked.then(|| icon(Icon::Check, 10., t.accent_text))),
            )
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .flex()
                    .flex_col()
                    .child(div().truncate().child(d.name.clone()))
                    .child(
                        div()
                            .text_size(px(size::XS))
                            .text_color(t.text_faint)
                            .truncate()
                            .child(meta),
                    ),
            )
            .into_any_element()
    }

    fn render_prompt(
        &self,
        t: &Theme,
        p: &Prompt,
        w: &Window,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let busy = p.busy.is_some();
        let note = match &p.missing {
            Missing::Password { mechanism } => format!(
                "{} needs {mechanism} credentials; kaf found no user it can read. A typed password goes to the OS keychain.",
                p.path
            ),
            Missing::User { users } => format!("{} has {} users. Connect as:", p.path, users.len()),
        };
        let choices: Vec<AnyElement> = match &p.missing {
            Missing::User { users } => users
                .iter()
                .map(|u| {
                    let user = u.clone();
                    let sel = format!("user-{u}");
                    button(
                        t,
                        SharedString::from(sel.clone()),
                        u,
                        None,
                        BtnKind::Default,
                        !busy,
                    )
                    .debug_selector(move || sel.clone())
                    .on_click(cx.listener(move |this, _: &ClickEvent, _, cx| {
                        this.submit_prompt(Some(user.clone()), cx)
                    }))
                    .into_any_element()
                })
                .collect(),
            Missing::Password { .. } => Vec::new(),
        };
        let password = matches!(p.missing, Missing::Password { .. });
        div()
            .id("import-prompt")
            .debug_selector(|| "import-prompt".into())
            .key_context("Editor")
            .on_action(cx.listener(|this, _: &Confirm, _, cx| this.submit_prompt(None, cx)))
            .on_action(cx.listener(|this, _: &Submit, _, cx| this.submit_prompt(None, cx)))
            .on_action(cx.listener(|this, _: &Back, _, cx| this.close_prompt(cx)))
            .on_action(cx.listener(|this, _: &EditorNext, w, cx| {
                if let Some(p) = &this.manage.prompt {
                    Field::step(&p.fields, false, w, cx);
                }
            }))
            .on_action(cx.listener(|this, _: &EditorPrev, w, cx| {
                if let Some(p) = &this.manage.prompt {
                    Field::step(&p.fields, true, w, cx);
                }
            }))
            .mx_2()
            .mb_1()
            .p_2()
            .rounded(px(6.))
            .border_1()
            .border_color(t.border_strong)
            .bg(t.surface_raised)
            .flex()
            .flex_col()
            .gap_2()
            .text_size(px(size::XS))
            .child(div().text_color(t.text_muted).child(note))
            .children(p.fields.iter().map(|f| f.render(t, w, cx, busy)))
            .when(!choices.is_empty(), |el| {
                el.child(div().flex().flex_wrap().gap_1().children(choices))
            })
            .children(p.error.clone().map(|e| div().text_color(t.danger).child(e)))
            .child(
                div()
                    .flex()
                    .gap_2()
                    .child(div().flex_1())
                    .child(
                        button(t, "prompt-cancel", "Cancel", None, BtnKind::Ghost, !busy).on_click(
                            cx.listener(|this, _: &ClickEvent, _, cx| this.close_prompt(cx)),
                        ),
                    )
                    .when(password, |el| {
                        el.child(
                            button(
                                t,
                                "prompt-import",
                                if busy { "Importing…" } else { "Import" },
                                None,
                                BtnKind::Primary,
                                !busy,
                            )
                            .debug_selector(|| "prompt-import".into())
                            .on_click(cx.listener(
                                |this, _: &ClickEvent, _, cx| this.submit_prompt(None, cx),
                            )),
                        )
                    }),
            )
            .into_any_element()
    }

    /// A configured cluster's row: status, detail, its menu on right click.
    fn cluster_row(
        &self,
        t: &Theme,
        i: usize,
        focused: bool,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let c = &self.clusters[i];
        let selected = i == self.cluster && self.manage.discovery_type().is_none();
        let (dot, meta): (AnyElement, String) = match &self.statuses[i] {
            Status::Connecting => (
                status_dot(t.warning)
                    .with_animation(
                        ("conn", i),
                        Animation::new(Duration::from_millis(1000))
                            .repeat()
                            .with_easing(pulsating_between(0.3, 1.0)),
                        |el, d| el.opacity(d),
                    )
                    .into_any_element(),
                "connecting".into(),
            ),
            Status::Ok { .. } if self.offline[i].is_some() => (
                status_dot(t.danger).into_any_element(),
                "offline · last request failed".into(),
            ),
            Status::Ok {
                brokers,
                latency_ms,
            } => (
                status_dot(t.success).into_any_element(),
                format!("{brokers} brokers · {latency_ms} ms"),
            ),
            Status::Err(_) => (
                status_dot(t.danger).into_any_element(),
                "unreachable".into(),
            ),
        };
        let env_chip = (c.env == Env::Prod).then(|| {
            div()
                .px(px(5.))
                .rounded(px(4.))
                .bg(t.danger.opacity(0.14))
                .text_color(t.danger)
                .text_size(px(10.))
                .font_weight(FontWeight::SEMIBOLD)
                .child("PROD")
        });
        let ro_chip = c.read_only.then(|| {
            div()
                .px(px(5.))
                .rounded(px(4.))
                .bg(t.hover)
                .text_color(t.text_muted)
                .text_size(px(10.))
                .child("read-only")
        });
        let sel = format!("cluster-{}", c.name);
        div()
            .id(("cluster", i))
            .debug_selector(move || sel.clone())
            .role(Role::ListItem)
            .aria_label(format!(
                "Cluster {}, {}",
                c.name,
                match &self.statuses[i] {
                    Status::Ok { .. } if self.offline[i].is_some() => "offline",
                    Status::Ok { .. } => "connected",
                    Status::Connecting => "connecting",
                    Status::Err(_) => "unreachable",
                }
            ))
            .aria_selected(selected)
            .mx_2()
            .px_2()
            .py(px(7.))
            .rounded(px(6.))
            .flex()
            .gap_2p5()
            .cursor_pointer()
            .when(selected, |el| el.bg(t.selection))
            .when(!selected && focused, |el| el.bg(t.hover))
            .border_1()
            .border_color(ring(t, focused))
            .when(!selected, |el| el.hover(|s| s.bg(t.hover)))
            .on_click(cx.listener(move |this, _: &ClickEvent, window, cx| {
                this.manage.sel = None;
                this.select_cluster(i, window, cx)
            }))
            .on_mouse_down(
                MouseButton::Right,
                cx.listener(move |this, e: &MouseDownEvent, w, cx| {
                    this.manage.sel = Some(format!("c:{}", this.clusters[i].name));
                    this.open_menu(MenuTarget::Cluster(i), e.position, w, cx);
                    // The sidebar would take the focus from the menu.
                    w.prevent_default();
                }),
            )
            .child(div().pt(px(5.)).child(dot))
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .flex()
                    .flex_col()
                    .gap(px(1.))
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap_1p5()
                            .child(
                                div()
                                    .font_weight(FontWeight::MEDIUM)
                                    .truncate()
                                    .child(c.name.clone()),
                            )
                            .children(env_chip)
                            .children(ro_chip),
                    )
                    .child(
                        div()
                            .text_size(px(size::XS))
                            .text_color(t.text_muted)
                            .truncate()
                            .child(c.detail.clone()),
                    )
                    .child(
                        div()
                            .text_size(px(size::XS))
                            .text_color(t.text_faint)
                            .font_features(tnum())
                            .child(meta),
                    ),
            )
            .into_any_element()
    }

    pub(super) fn render_menu(&self, t: &Theme, cx: &mut Context<Self>) -> Option<AnyElement> {
        let m = self.manage.menu.as_ref()?;
        // A provider's identity and login state head its menu.
        let about = match &m.target {
            MenuTarget::Provider(p) => self.manage.provider(p).map(|r| {
                let kind = if r.implicit {
                    "current kube context"
                } else {
                    r.type_id.as_str()
                };
                (
                    format!("{} · {kind}", r.name),
                    format!(
                        "{} · {}",
                        r.identity,
                        kaf_core::manage::login_label(r.login)
                    ),
                )
            }),
            MenuTarget::Cluster(_) => None,
        };
        let items = m.actions.iter().enumerate().map(|(ix, &a)| {
            let checked = a == MenuAction::ReadOnly && m.checked;
            div()
                .id(a.selector())
                .debug_selector(move || a.selector().into())
                .role(Role::MenuItem)
                .aria_label(a.label())
                .h(px(28.))
                .px_2()
                .rounded(px(4.))
                .flex()
                .items_center()
                .gap_2()
                .cursor_pointer()
                .text_color(if a.danger() { t.danger } else { t.text })
                .when(ix == m.sel, |el| el.bg(t.hover))
                .hover(|s| s.bg(t.hover))
                .on_click(cx.listener(move |this, _: &ClickEvent, w, cx| this.run_menu(a, w, cx)))
                .child(
                    div()
                        .w(px(14.))
                        .children(checked.then(|| icon(Icon::Check, 13., t.accent))),
                )
                .child(a.label())
        });
        let card = div()
            .id("menu")
            .debug_selector(|| "menu".into())
            .key_context("Menu")
            .track_focus(&m.focus)
            .on_action(cx.listener(|this, _: &Up, _, cx| this.step_menu(-1, cx)))
            .on_action(cx.listener(|this, _: &Down, _, cx| this.step_menu(1, cx)))
            .on_action(cx.listener(|this, _: &Back, w, cx| this.close_menu(w, cx)))
            .on_action(cx.listener(|this, _: &Confirm, w, cx| {
                if let Some(a) = this
                    .manage
                    .menu
                    .as_ref()
                    .and_then(|m| m.actions.get(m.sel).copied())
                {
                    this.run_menu(a, w, cx);
                }
            }))
            .role(Role::Menu)
            .w(px(240.))
            .p_1()
            .rounded(px(8.))
            .bg(t.surface_raised)
            .border_1()
            .border_color(t.border_strong)
            .shadow(vec![BoxShadow {
                color: t.shadow,
                offset: point(px(0.), px(8.)),
                blur_radius: px(24.),
                spread_radius: px(0.),
                inset: false,
            }])
            .text_size(px(size::SM))
            .on_mouse_down(MouseButton::Left, |_, _, cx| cx.stop_propagation())
            .children(about.map(|(title, detail)| {
                div()
                    .px_2()
                    .pt_1()
                    .pb_1p5()
                    .mb_1()
                    .border_b_1()
                    .border_color(t.border)
                    .child(
                        div()
                            .font_weight(FontWeight::SEMIBOLD)
                            .truncate()
                            .child(title),
                    )
                    .child(
                        div()
                            .text_size(px(size::XS))
                            .text_color(t.text_muted)
                            .child(detail),
                    )
            }))
            .children(items);
        Some(
            div()
                .absolute()
                .inset_0()
                .occlude()
                .on_mouse_down(
                    MouseButton::Left,
                    cx.listener(|this, _: &MouseDownEvent, w, cx| this.close_menu(w, cx)),
                )
                .on_mouse_down(
                    MouseButton::Right,
                    cx.listener(|this, _: &MouseDownEvent, w, cx| this.close_menu(w, cx)),
                )
                .child(deferred(
                    anchored()
                        .position(m.at)
                        .snap_to_window_with_margin(px(8.))
                        .child(card),
                ))
                .into_any_element(),
        )
    }

    pub(super) fn render_sheet(
        &self,
        t: &Theme,
        w: &mut Window,
        cx: &mut Context<Self>,
    ) -> Option<AnyElement> {
        let s = self.manage.sheet.as_ref()?;
        let busy = s.busy.is_some();
        let (title, note, submit, danger): (String, Option<String>, &str, bool) = match &s.kind {
            SheetKind::Discover { .. } => return None,
            SheetKind::Add { manual: false } => (
                "Add a provider or cluster".into(),
                Some("Choose a provider to discover clusters, or enter a Kubernetes context below.".into()),
                "Add provider",
                false,
            ),
            SheetKind::Add { manual: true } => (
                "Add a provider or cluster".into(),
                Some("Test checks broker access without saving. Adding the cluster stores the password in the OS keychain if available.".into()),
                "Add cluster",
                false,
            ),
            SheetKind::EditCluster { name, .. } => (
                format!("Edit {name}"),
                Some(match self.manage.entry(name).and_then(|c| c.source.as_ref()) {
                    Some(src) => format!("Only changed fields are saved. Brokers and auth come from {} again on sync.", src.provider),
                    None => "Only changed fields are saved; the rest of the entry stays as it is.".into(),
                }),
                "Save",
                false,
            ),
            SheetKind::Rename { name } => (
                format!("Rename {name}"),
                Some("`-c` and `current-cluster` use the new name; keychain secrets move along.".into()),
                "Rename",
                false,
            ),
            SheetKind::RemoveCluster { name, from } => (
                format!("Remove {name}"),
                Some(format!(
                    "Removes {name} from the config, and secrets kaf stored for it from the OS keychain. The cluster itself is not touched.{}",
                    from.as_ref().map(|p| format!(" You can import it from {p} again.")).unwrap_or_default()
                )),
                "Remove cluster",
                true,
            ),
            SheetKind::EditProvider { .. } => (
                "Edit provider".into(),
                Some("A new name is written to the source: of its clusters. Secret settings stay as they are.".into()),
                "Save",
                false,
            ),
            SheetKind::RemoveProvider { name, clusters } => (
                format!("Remove provider {name}"),
                Some(match clusters {
                    0 => format!("Removes provider {name} from the config."),
                    n => format!(
                        "Removes provider {name}. Its {} stay in the config, without source: (no sync), unless you tick the box.",
                        plural(*n, "cluster", "clusters")
                    ),
                }),
                "Remove provider",
                true,
            ),
            SheetKind::Login { provider, .. } => (
                format!("Log in to {provider}"),
                None,
                "Close",
                false,
            ),
        };
        let mut body = div()
            .id("sheet-body")
            .min_h_0()
            .overflow_y_scroll()
            .track_scroll(&s.scroll)
            .flex()
            .flex_col()
            .gap_3()
            .p_4();
        if let SheetKind::Add { manual } = s.kind {
            let mut tabs = div().flex().gap_1();
            for (id, label, by_hand) in [
                ("tab-manual", "By hand", true),
                ("tab-provider", "From a provider", false),
            ] {
                tabs =
                    tabs.child(
                        button(
                            t,
                            id,
                            label,
                            None,
                            if manual == by_hand {
                                BtnKind::Default
                            } else {
                                BtnKind::Ghost
                            },
                            !busy,
                        )
                        .debug_selector(move || id.into())
                        .on_click(cx.listener(
                            move |this, _: &ClickEvent, w, cx| this.open_add(by_hand, w, cx),
                        )),
                    );
            }
            let mut header = div().flex_none().flex().flex_col().gap_3().child(tabs);
            if !manual {
                let mut seen = HashSet::new();
                for item in &s.suggestions.items {
                    if !seen.insert(&item.type_id) {
                        continue;
                    }
                    let kind = item.type_id.clone();
                    let sel = format!("sheet-suggestion-{kind}");
                    header = header.child(
                        row().child(
                            button(
                                t,
                                SharedString::from(sel.clone()),
                                &format!("Discover with {}", type_label(&kind)),
                                Some(Icon::Search),
                                BtnKind::Default,
                                !busy,
                            )
                            .debug_selector(move || sel.clone())
                            .on_click(cx.listener(
                                move |this, _: &ClickEvent, w, cx| {
                                    this.open_discovery(&kind, w, cx)
                                },
                            )),
                        ),
                    );
                }
                header = header
                    .children(
                        s.suggestions
                            .warnings
                            .iter()
                            .map(|message| banner(t, t.warning, Icon::Alert, message, None)),
                    )
                    .child(
                        div()
                            .font_weight(FontWeight::MEDIUM)
                            .child("Add a Kubernetes provider by context"),
                    );
            }
            body = body.child(header);
        }
        if let SheetKind::Login { url, code, .. } = &s.kind {
            let (u, c) = (url.clone(), code.clone());
            body = body
                .child(format!("Your browser opened {url}. Enter this code there; kaf saves the login once you confirm it."))
                .child(
                    div()
                        .font_family(MONO_FONT)
                        .text_size(px(size::LG))
                        .child(code.clone()),
                )
                .child(
                    row()
                        .child(
                            button(t, "copy-code", "Copy code", Some(Icon::Copy), BtnKind::Default, true)
                                .debug_selector(|| "copy-code".into())
                                .on_click(cx.listener(move |this, _: &ClickEvent, _, cx| {
                                    cx.write_to_clipboard(ClipboardItem::new_string(c.clone()));
                                    this.show_toast("Code copied to clipboard", cx);
                                })),
                        )
                        .child(
                            button(t, "open-url", "Open again", None, BtnKind::Ghost, true)
                                .on_click(cx.listener(move |_, _: &ClickEvent, _, cx| cx.open_url(&u))),
                        ),
                );
        }
        body = body.children(
            s.fields
                .iter()
                .map(|f| row().child(f.render(t, w, cx, busy))),
        );
        let check_label = match &s.kind {
            SheetKind::Add { manual: true } | SheetKind::EditCluster { .. } => {
                Some("Read-only: refuse changes to its data")
            }
            SheetKind::RemoveProvider { clusters, .. } if *clusters > 0 => {
                Some("Also remove its clusters")
            }
            _ => None,
        };
        if let Some(label) = check_label {
            let on = s.check;
            body = body.child(
                div()
                    .id("sheet-check")
                    .debug_selector(|| "sheet-check".into())
                    .role(Role::CheckBox)
                    .aria_label(label)
                    .aria_selected(on)
                    .flex_none()
                    .flex()
                    .items_center()
                    .gap_2()
                    .cursor_pointer()
                    .on_click(cx.listener(|this, _: &ClickEvent, _, cx| {
                        if let Some(s) = this.manage.sheet.as_mut().filter(|s| s.busy.is_none()) {
                            s.check = !s.check;
                            s.error = None;
                            s.test = None;
                            cx.notify();
                        }
                    }))
                    .child(
                        div()
                            .size(px(14.))
                            .rounded(px(3.))
                            .border_1()
                            .border_color(t.border_strong)
                            .flex()
                            .items_center()
                            .justify_center()
                            .when(on, |el| el.bg(t.accent).border_color(t.accent))
                            .children(on.then(|| icon(Icon::Check, 10., t.accent_text))),
                    )
                    .child(label),
            );
        }
        let controls = row()
            .h(px(52.))
            .px_4()
            .border_t_1()
            .border_color(t.border)
            .child(kbd(t, "Tab"))
            .child(div().text_color(t.text_muted).child("Next field"))
            .child(div().flex_1())
            .when(matches!(s.kind, SheetKind::Add { .. }), |el| {
                el.child(self.test_button(t, s, "Test", cx))
            })
            .child(
                button(t, "sheet-cancel", "Cancel", None, BtnKind::Ghost, !busy)
                    .child(kbd(t, "Esc"))
                    .on_click(cx.listener(|this, _: &ClickEvent, w, cx| this.close_sheet(w, cx))),
            )
            .child(
                button(
                    t,
                    "sheet-submit",
                    if busy { "Working…" } else { submit },
                    None,
                    if danger {
                        BtnKind::Danger
                    } else {
                        BtnKind::Primary
                    },
                    !busy && !s.testing(),
                )
                .debug_selector(|| "sheet-submit".into())
                .child(SUBMIT_KEY)
                .on_click(cx.listener(|this, _: &ClickEvent, w, cx| this.submit_sheet(w, cx))),
            );
        let panel = div()
            .id("sheet")
            .debug_selector(|| "sheet".into())
            .key_context("Editor")
            .track_focus(&s.focus)
            .on_action(cx.listener(|this, _: &Back, w, cx| this.close_sheet(w, cx)))
            .on_action(cx.listener(|this, _: &Confirm, w, cx| {
                if matches!(
                    this.manage.sheet.as_ref().map(|s| &s.kind),
                    Some(SheetKind::Add { .. })
                ) {
                    this.test_sheet(cx);
                } else {
                    this.submit_sheet(w, cx);
                }
            }))
            .on_action(cx.listener(|this, _: &Submit, w, cx| this.submit_sheet(w, cx)))
            .on_action(
                cx.listener(|this, _: &EditorNext, w, cx| this.step_sheet_field(false, w, cx)),
            )
            .on_action(
                cx.listener(|this, _: &EditorPrev, w, cx| this.step_sheet_field(true, w, cx)),
            )
            .flex()
            .flex_col()
            // Keep the result and controls visible below the scrolling fields.
            .max_h(px(
                (w.viewport_size().height.as_f32() - 90.).clamp(240., 778.)
            ))
            .child(
                row()
                    .h(px(48.))
                    .px_4()
                    .border_b_1()
                    .border_color(t.border)
                    .child(
                        div()
                            .text_size(px(size::LG))
                            .font_weight(FontWeight::SEMIBOLD)
                            .child(title),
                    ),
            )
            .children(note.map(|n| {
                div()
                    .flex_none()
                    .px_4()
                    .pt_3()
                    .text_size(px(size::SM))
                    .text_color(t.text_muted)
                    .child(n)
            }))
            .child(body)
            .children(self.sheet_report(s, t, false).map(|el| {
                div()
                    .flex_none()
                    .px_4()
                    .pb_2()
                    .max_h(px(100.))
                    .id("test-report-scroll")
                    .overflow_y_scroll()
                    .child(el)
            }))
            .child(controls);
        Some(modal(t, 560., panel).into_any_element())
    }

    /// Sidebar keys (it has the focus after a click on a row, or Ctrl 0).
    pub(super) fn sidebar_actions(
        &self,
        el: Stateful<Div>,
        cx: &mut Context<Self>,
    ) -> Stateful<Div> {
        el.key_context("Sidebar")
            .track_focus(&self.sidebar_focus)
            .on_action(cx.listener(|this, _: &Up, _, cx| this.sidebar_move(-1, cx)))
            .on_action(cx.listener(|this, _: &Down, _, cx| this.sidebar_move(1, cx)))
            .on_action(cx.listener(|this, _: &Confirm, w, cx| this.on_sidebar_confirm(w, cx)))
            .on_action(cx.listener(|this, _: &SidebarMark, _, cx| this.on_sidebar_mark(cx)))
            .on_action(cx.listener(|this, _: &SidebarMenu, w, cx| this.on_sidebar_menu(w, cx)))
            .on_action(cx.listener(|this, _: &ImportMarked, _, cx| {
                if this.manage.marked.is_empty() {
                    if let Some(Item::Found(p, j)) = this.selected_item() {
                        this.import(&p, vec![j], cx);
                    }
                } else {
                    this.import_marked(cx);
                }
            }))
            .on_action(cx.listener(|this, _: &AddCluster, w, cx| this.open_add(true, w, cx)))
            .on_action(cx.listener(|this, _: &Rediscover, _, cx| this.discover(None, cx)))
            .on_action(cx.listener(|this, _: &ImportAll, _, cx| {
                if let Some(p) = this.selected_item().and_then(|it| this.group_of(&it)) {
                    this.import_all(&p, cx);
                }
            }))
            .on_action(cx.listener(|this, _: &Back, w, cx| {
                this.manage.sel = None;
                this.manage.leave_discovery();
                w.focus(&this.browse_focus, cx);
                cx.notify();
            }))
    }
}

/// The keyboard's row in the sidebar has an accent outline.
fn ring(t: &Theme, focused: bool) -> Hsla {
    if focused {
        t.accent.opacity(0.7)
    } else {
        gpui::transparent_black()
    }
}

/// A small heading inside the cluster list.
fn sub_heading(t: &Theme, label: &'static str) -> AnyElement {
    div()
        .mx_2()
        .mt_2()
        .px_2()
        .h(px(24.))
        .flex()
        .items_center()
        .text_size(px(size::XS))
        .font_weight(FontWeight::SEMIBOLD)
        .text_color(t.text_muted)
        .child(label)
        .into_any_element()
}

/// What a notification is about.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Notice {
    Done,
    Error,
    Info,
}
