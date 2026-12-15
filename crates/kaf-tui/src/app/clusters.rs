//! The Clusters view and the Providers screen: clusters grouped by provider,
//! discovered clusters to import, suggested providers, and the forms that
//! change the config (RFC 0011 "TUI and desktop"). The manager does the work;
//! this is state and keys only.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::time::Duration;

use crossterm::event::{KeyCode, KeyEvent};
use kaf_core::config::Config;
pub use kaf_core::manage::view::{Disc, Item as ClusterItem, found_key};
use kaf_core::manage::view::{Providers, Source};
use kaf_core::provider::{Caps, Login};

use super::{App, Effect, ListId, Overlay, Page, Tab, ToastKind};
use crate::form::Form;
use crate::manage::{self, DiscKey, Done, Event, Failure, Job, Op, SyncTarget};
use crate::model::{ClusterRow, ProviderRow};
use kaf_core::provider::EntryCredentials;

/// No spinner for work shorter than this (RFC 0003).
pub const SPINNER_DELAY: Duration = Duration::from_millis(kaf_design::motion::SPINNER_DELAY_MS);

/// A row of the Providers screen.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProviderItem {
    Suggestion(usize),
    Provider(usize),
}

#[derive(Debug, Default)]
pub struct Manage {
    pub providers: Providers,
    /// Marked discovered clusters (item keys), for importing several.
    pub marked: BTreeSet<String>,
    /// Imports started from the list, by job id: their item keys.
    pub importing: HashMap<u64, Vec<String>>,
    /// A browser login's code is on screen until its job ends.
    pub login_shown: bool,
    pub items: Vec<ClusterItem>,
    pub provider_items: Vec<ProviderItem>,
}

impl Deref for Manage {
    type Target = Providers;
    fn deref(&self) -> &Providers {
        &self.providers
    }
}

impl DerefMut for Manage {
    fn deref_mut(&mut self) -> &mut Providers {
        &mut self.providers
    }
}

impl Manage {
    pub fn busy(&self, key: &str) -> bool {
        self.importing.values().flatten().any(|k| k == key)
    }
}

impl App {
    /// Recomputes the rows of the Clusters view and the Providers screen.
    pub(super) fn rebuild(&mut self) {
        let sources: Vec<Option<Source<'_>>> = self
            .clusters
            .iter()
            .map(|c| {
                c.source.as_ref().map(|s| Source {
                    provider: &s.provider,
                    id: &s.id,
                    kind: &s.kind,
                })
            })
            .collect();
        let items = self.manage.items(&sources);
        let live: HashSet<String> = items.iter().map(|it| self.item_key(it)).collect();
        self.manage.marked.retain(|k| live.contains(k));
        self.manage.items = items;
        let m = &self.manage;
        self.manage.provider_items = (0..m.suggestions.len())
            .map(ProviderItem::Suggestion)
            .chain((0..m.rows.len()).map(ProviderItem::Provider))
            .collect();
        self.data_ver += 1;
    }

    pub fn item_key(&self, it: &ClusterItem) -> String {
        let names: Vec<&str> = self.clusters.iter().map(|c| c.name.as_str()).collect();
        self.manage.key(it, &names)
    }

    pub fn provider_item_key(&self, it: &ProviderItem) -> String {
        match it {
            ProviderItem::Suggestion(i) => self
                .manage
                .suggestions
                .get(*i)
                .map_or_else(String::new, kaf_core::manage::view::suggestion_key),
            ProviderItem::Provider(i) => self
                .manage
                .rows
                .get(*i)
                .map_or_else(String::new, |r| format!("p:{}", r.name)),
        }
    }

    /// Filter text of a Clusters row.
    pub(super) fn item_hay(&self, it: &ClusterItem) -> String {
        let m = &self.manage;
        match it {
            ClusterItem::Suggested => "suggested".into(),
            ClusterItem::Suggestion(i) => m
                .suggestions
                .get(*i)
                .map_or_else(String::new, |s| format!("{} {}", s.label, s.type_id)),
            ClusterItem::Group(Some(p)) | ClusterItem::Note(p) => p.clone(),
            ClusterItem::Group(None) => "configured".into(),
            ClusterItem::Cluster(i) => self
                .clusters
                .get(*i)
                .map_or_else(String::new, |c| c.name.clone()),
            ClusterItem::Found(p, i) => m
                .found(p)
                .and_then(|f| f.clusters.get(*i))
                .map_or_else(String::new, |d| d.name.clone()),
        }
    }

    /// What enter does on the Clusters row under the cursor, for the footer
    /// (as [`Self::activate_cluster_item`] does it).
    pub(super) fn enter_label(&self) -> Option<&'static str> {
        let key = self
            .list_ref(ListId::Clusters)
            .and_then(|l| l.key.as_deref());
        let item = match key {
            Some(k) => self.manage.items.iter().find(|it| self.item_key(it) == k),
            None => self.manage.items.first(),
        };
        match item? {
            ClusterItem::Cluster(_) => Some("switch"),
            ClusterItem::Found(..) => Some("import"),
            ClusterItem::Suggestion(_) => Some("add provider"),
            ClusterItem::Group(Some(p)) | ClusterItem::Note(p) => self
                .manage
                .rows
                .iter()
                .any(|r| r.name == *p)
                .then_some("discover"),
            ClusterItem::Group(None) | ClusterItem::Suggested => None,
        }
    }

    /// The Clusters row under the cursor.
    pub fn selected_item(&mut self) -> Option<ClusterItem> {
        let i = self.selected(ListId::Clusters)?;
        self.manage.items.get(i).cloned()
    }

    fn selected_provider_item(&mut self) -> Option<ProviderItem> {
        let i = self.selected(ListId::Providers)?;
        self.manage.provider_items.get(i).cloned()
    }

    /// The provider the cursor is in: its heading, note, or one of its rows.
    fn group_of(&self, it: &ClusterItem) -> Option<String> {
        match it {
            ClusterItem::Group(p) => p.clone(),
            ClusterItem::Note(p) | ClusterItem::Found(p, _) => Some(p.clone()),
            ClusterItem::Cluster(i) => self
                .clusters
                .get(*i)?
                .source
                .as_ref()
                .map(|s| s.provider.clone()),
            _ => None,
        }
    }

    fn job(&mut self, op: Op) -> (u64, Effect) {
        let id = self.pending.next_id();
        (id, Effect::Manage(Job { id, op }))
    }

    fn demo_refuses(&mut self) -> bool {
        if self.demo {
            self.toast(
                ToastKind::Info,
                "Demo data: kaf ui --demo doesn't change the config",
            );
        }
        self.demo
    }

    /// Starts a discovery of every provider unless a recent one is cached.
    pub(super) fn discover_if_stale(&mut self) -> Vec<Effect> {
        if !self.manage.stale(self.now) {
            return Vec::new();
        }
        self.discover(None)
    }

    pub(super) fn discover(&mut self, only: Option<String>) -> Vec<Effect> {
        if only.is_none() {
            self.manage.discovered_at = Some(self.now);
        }
        vec![Effect::Manage(Job {
            id: 0,
            op: Op::Discover { only },
        })]
    }

    // ---- answers ----

    pub(super) fn on_manage(&mut self, e: Event) -> Vec<Effect> {
        let mut effects = Vec::new();
        let Some(e) = self.manage.providers.apply(e, self.now) else {
            self.rebuild();
            return effects;
        };
        match e {
            Event::Config { config, reloaded } => effects = self.on_config(config, reloaded),
            Event::ConfigInvalid(e) => {
                self.toast(
                    ToastKind::Error,
                    format!("The config file is invalid now; kaf ui keeps the last valid one: {e}"),
                );
            }
            Event::Providers(_)
            | Event::Suggestions(..)
            | Event::Discovering(_)
            | Event::Discovered(..)
            | Event::Tested(..) => {}
            Event::Done(id, result) => effects = self.on_done(id, result),
            Event::NeedsCredentials {
                id,
                provider,
                key,
                path,
                missing,
            } => {
                self.manage.importing.remove(&id);
                let ours = match &self.overlay {
                    None => true,
                    Some(Overlay::Form(f)) => f.req == Some(id),
                    _ => false,
                };
                if ours {
                    self.overlay = Some(Overlay::Form(Box::new(Form::import_credentials(
                        &provider, key, &path, missing,
                    ))));
                } else {
                    self.toast(
                        ToastKind::Info,
                        format!("{path} needs credentials: press enter on it to enter them"),
                    );
                }
            }
            Event::Checked {
                cluster,
                result,
                elapsed,
            } => match result {
                Ok(summary) => self.toast(
                    ToastKind::Success,
                    format!(
                        "{cluster}: connected in {:.1}s, {summary}",
                        elapsed.as_secs_f64()
                    ),
                ),
                Err(e) => self.toast(
                    ToastKind::Error,
                    format!(
                        "{cluster} is saved but didn't connect: {e}. Try `kaf doctor -c {cluster}`."
                    ),
                ),
            },
            Event::LoginPending {
                provider,
                url,
                code,
            } => {
                let text = format!(
                    "Log in to {provider}: open\n\n  {url}\n\nand enter the code\n\n  {code}\n\nkaf saves the login once you confirm it in the browser. y copies the address."
                );
                self.overlay = Some(Overlay::SchemaResult {
                    title: "Log in",
                    text: text.into(),
                    scroll: 0,
                });
                self.manage.login_shown = true;
            }
        }
        self.rebuild();
        effects
    }

    fn on_config(&mut self, config: Arc<Config>, reloaded: bool) -> Vec<Effect> {
        let old = self.config.replace(config.clone());
        let rows = crate::cluster_rows(&config);
        let probe: Vec<String> = rows
            .iter()
            .filter(|r| {
                self.clusters
                    .iter()
                    .find(|c| c.name == r.name)
                    .is_none_or(|c| c.brokers != r.brokers || c.via != r.via)
            })
            .map(|r| r.name.clone())
            .collect();
        self.clusters = rows;
        let mut effects = Vec::new();
        if !probe.is_empty() {
            for n in &probe {
                self.reach.insert(n.clone(), crate::model::Reach::Probing);
            }
            effects.push(Effect::Probe(probe));
        }
        if reloaded {
            self.toast(ToastKind::Info, "The config file changed; reloaded it");
        }
        let entry = |c: &Option<Arc<Config>>| {
            c.as_ref()
                .and_then(|c| c.cluster(&self.cluster))
                .and_then(|e| serde_yaml_ng::to_string(e).ok())
        };
        let (before, after) = (entry(&old), entry(&Some(config.clone())));
        if before.is_some() && after.is_some() && before != after && !self.demo {
            effects.extend(self.reconnect());
        }
        let providers = |c: &Option<Arc<Config>>| {
            c.as_ref()
                .map(|c| serde_yaml_ng::to_string(&c.providers).unwrap_or_default())
        };
        if reloaded && providers(&old) != providers(&Some(config)) {
            effects.extend(self.discover(None));
        }
        effects
    }

    fn on_done(&mut self, id: u64, result: Result<Done, Failure>) -> Vec<Effect> {
        self.manage.importing.remove(&id);
        let current =
            matches!(&self.overlay, Some(Overlay::Form(f)) if f.busy && f.req == Some(id));
        // The code of a finished login is no use any more, whatever the outcome.
        if std::mem::take(&mut self.manage.login_shown)
            && matches!(
                &self.overlay,
                Some(Overlay::SchemaResult {
                    title: "Log in",
                    ..
                })
            )
        {
            self.overlay = None;
        }
        match result {
            Ok(done) => {
                if current {
                    self.overlay = None;
                }
                if let Some((old, new)) = &done.renamed
                    && self.cluster == *old
                {
                    self.cluster = new.clone();
                }
                self.toast(ToastKind::Success, done.message);
                for n in done.notes.iter().take(2) {
                    self.toast(ToastKind::Info, n.clone());
                }
                if let Some(name) = done.select {
                    self.list(ListId::Clusters).key = Some(format!("c:{name}"));
                }
            }
            Err(f) => match &mut self.overlay {
                Some(Overlay::Form(form)) if current => {
                    form.busy = false;
                    form.error = Some((f.message, f.hints));
                }
                _ => {
                    let hint = f.hints.first().map(|h| format!(" {h}")).unwrap_or_default();
                    self.toast(ToastKind::Error, format!("{}{hint}", f.message));
                }
            },
        }
        Vec::new()
    }

    /// The current cluster's entry changed: connect again with it.
    fn reconnect(&mut self) -> Vec<Effect> {
        let cluster = self.cluster.clone();
        self.reset_session();
        self.toast(
            ToastKind::Info,
            format!("{cluster} changed in the config; reconnecting"),
        );
        vec![Effect::Switch {
            cluster,
            epoch: self.epoch,
        }]
    }

    // ---- keys ----

    /// Keys of the Clusters view and the Providers screen; `None` if not one.
    pub(super) fn manage_key(&mut self, key: KeyEvent) -> Option<Vec<Effect>> {
        let page = self.page().clone();
        let clusters = page == Page::Tab(Tab::Clusters);
        let providers = page == Page::Providers;
        if !clusters && !providers {
            return None;
        }
        Some(match key.code {
            KeyCode::Char('r') => {
                let mut e = self.run(super::Action::Refresh);
                e.extend(self.discover(None));
                if !self.demo {
                    e.push(Effect::Probe(
                        self.clusters.iter().map(|c| c.name.clone()).collect(),
                    ));
                    for c in &self.clusters {
                        self.reach
                            .insert(c.name.clone(), crate::model::Reach::Probing);
                    }
                }
                e
            }
            KeyCode::Char('P') if clusters => self.goto(Page::Providers),
            KeyCode::Char(' ') if clusters => self.toggle_mark(),
            KeyCode::Char('i') if clusters => self.import_selected(),
            KeyCode::Char('I') if clusters => self.import_all(),
            KeyCode::Char('a') if clusters => self.open_add_cluster(),
            KeyCode::Char('e') if clusters => self.open_edit_cluster(),
            KeyCode::Char('R') if clusters => self.open_rename_cluster(),
            KeyCode::Char('d') if clusters => self.open_remove_cluster(),
            KeyCode::Char('w') if clusters => self.toggle_read_only(),
            KeyCode::Char('S') if clusters => self.sync_selected(),
            KeyCode::Char('a') if providers => self.open_add_provider(),
            KeyCode::Char('e') if providers => self.open_edit_provider(),
            KeyCode::Char('d') if providers => self.open_remove_provider(),
            KeyCode::Char('L') if providers => self.login_selected(),
            _ => return None,
        })
    }

    /// Enter on a Clusters row.
    pub(super) fn activate_cluster_item(&mut self, i: usize) -> Vec<Effect> {
        match self.manage.items.get(i).cloned() {
            Some(ClusterItem::Cluster(c)) => match self.clusters.get(c) {
                Some(c) => {
                    let name = c.name.clone();
                    self.run(super::Action::Switch(name))
                }
                None => Vec::new(),
            },
            Some(ClusterItem::Found(p, j)) => self.import(&p, vec![j]),
            Some(ClusterItem::Suggestion(s)) => self.add_suggestion(s),
            Some(ClusterItem::Group(Some(p)) | ClusterItem::Note(p)) => {
                if self.manage.rows.iter().any(|r| r.name == p) {
                    self.toast(ToastKind::Info, format!("Discovering {p}"));
                    self.discover(Some(p))
                } else {
                    self.toast(
                        ToastKind::Info,
                        format!("{p} is no provider kaf can ask; its clusters stay as they are"),
                    );
                    Vec::new()
                }
            }
            _ => Vec::new(),
        }
    }

    /// Enter on a Providers row: a suggestion is added, a provider shows its clusters.
    pub(super) fn activate_provider_item(&mut self, i: usize) -> Vec<Effect> {
        match self.manage.provider_items.get(i).cloned() {
            Some(ProviderItem::Suggestion(s)) => self.add_suggestion(s),
            Some(ProviderItem::Provider(p)) => {
                let Some(name) = self.manage.rows.get(p).map(|r| r.name.clone()) else {
                    return Vec::new();
                };
                let mut e = self.goto(Page::Tab(Tab::Clusters));
                self.list(ListId::Clusters).key = Some(format!("g:{name}"));
                e.extend(self.discover_if_stale());
                e
            }
            None => Vec::new(),
        }
    }

    fn toggle_mark(&mut self) -> Vec<Effect> {
        let Some(it) = self.selected_item() else {
            return Vec::new();
        };
        if !matches!(it, ClusterItem::Found(..)) {
            self.toast(
                ToastKind::Info,
                "Only discovered clusters (dimmed) can be marked for import",
            );
            return Vec::new();
        }
        let key = self.item_key(&it);
        if !self.manage.marked.remove(&key) {
            self.manage.marked.insert(key);
        }
        self.data_ver += 1;
        self.scroll(1)
    }

    /// `i`: the marked clusters of the provider under the cursor, else the
    /// selected one.
    fn import_selected(&mut self) -> Vec<Effect> {
        let Some(it) = self.selected_item() else {
            return Vec::new();
        };
        if !self.manage.marked.is_empty() {
            let mut by_provider: Vec<(String, Vec<usize>)> = Vec::new();
            for item in self.manage.items.clone() {
                if let ClusterItem::Found(p, j) = &item
                    && self.manage.marked.contains(&self.item_key(&item))
                {
                    match by_provider.iter_mut().find(|(q, _)| q == p) {
                        Some((_, v)) => v.push(*j),
                        None => by_provider.push((p.clone(), vec![*j])),
                    }
                }
            }
            self.manage.marked.clear();
            return by_provider
                .into_iter()
                .flat_map(|(p, js)| self.import(&p, js))
                .collect();
        }
        match it {
            ClusterItem::Found(p, j) => self.import(&p, vec![j]),
            _ => {
                self.toast(
                    ToastKind::Info,
                    "Select a discovered (dimmed) cluster, or mark some with space",
                );
                Vec::new()
            }
        }
    }

    /// `I`: every cluster the provider under the cursor found and the config lacks.
    fn import_all(&mut self) -> Vec<Effect> {
        let Some(p) = self.selected_item().and_then(|it| self.group_of(&it)) else {
            self.toast(ToastKind::Info, "Move to a provider's clusters first");
            return Vec::new();
        };
        let js: Vec<usize> = self
            .manage
            .items
            .iter()
            .filter_map(|it| match it {
                ClusterItem::Found(q, j) if *q == p => Some(*j),
                _ => None,
            })
            .collect();
        if js.is_empty() {
            self.toast(
                ToastKind::Info,
                format!("{p} found nothing that isn't in the config yet"),
            );
            return Vec::new();
        }
        self.import(&p, js)
    }

    fn import(&mut self, provider: &str, js: Vec<usize>) -> Vec<Effect> {
        if self.demo_refuses() {
            return Vec::new();
        }
        let Some(found) = self.manage.found(provider) else {
            return Vec::new();
        };
        let picks: Vec<(DiscKey, String)> = js
            .iter()
            .filter_map(|&j| found.clusters.get(j))
            .map(|d| (DiscKey::of(d), found_key(provider, d)))
            .filter(|(_, k)| !self.manage.busy(k))
            .collect();
        if picks.is_empty() {
            return Vec::new();
        }
        let keys = picks.iter().map(|(_, k)| k.clone()).collect();
        let (id, effect) = self.job(Op::Import {
            provider: provider.to_string(),
            clusters: picks.into_iter().map(|(d, _)| d).collect(),
            creds: EntryCredentials::Auto,
        });
        self.manage.importing.insert(id, keys);
        self.data_ver += 1;
        vec![effect]
    }

    fn add_suggestion(&mut self, i: usize) -> Vec<Effect> {
        if self.demo_refuses() {
            return Vec::new();
        }
        let Some(s) = self.manage.suggestions.get(i).cloned() else {
            return Vec::new();
        };
        self.toast(ToastKind::Info, format!("Adding provider {}", s.name));
        let setup = s.setup();
        let (_, effect) = self.job(Op::AddProvider {
            type_id: s.type_id,
            name: setup.name,
            settings: setup.settings,
        });
        vec![effect]
    }

    fn selected_cluster(&mut self) -> Option<ClusterRow> {
        match self.selected_item()? {
            ClusterItem::Cluster(i) => self.clusters.get(i).cloned(),
            _ => {
                self.toast(ToastKind::Info, "Select a cluster of the config first");
                None
            }
        }
    }

    fn form(&mut self, f: Form) -> Vec<Effect> {
        self.overlay = Some(Overlay::Form(Box::new(f)));
        Vec::new()
    }

    pub(super) fn open_add_cluster(&mut self) -> Vec<Effect> {
        if self.demo_refuses() {
            return Vec::new();
        }
        self.form(Form::add_cluster())
    }

    fn open_edit_cluster(&mut self) -> Vec<Effect> {
        match self.selected_cluster() {
            Some(c) if !self.demo_refuses() => self.form(Form::edit_cluster(&c)),
            _ => Vec::new(),
        }
    }

    fn open_rename_cluster(&mut self) -> Vec<Effect> {
        match self.selected_cluster() {
            Some(c) if !self.demo_refuses() => self.form(Form::rename_cluster(&c.name)),
            _ => Vec::new(),
        }
    }

    fn open_remove_cluster(&mut self) -> Vec<Effect> {
        match self.selected_cluster() {
            Some(c) if !self.demo_refuses() => self.form(Form::remove_cluster(
                &c.name,
                c.source.as_ref().map(|s| s.provider.as_str()),
            )),
            _ => Vec::new(),
        }
    }

    /// `w`: read-only on or off, at once (no form: nothing is lost either way).
    fn toggle_read_only(&mut self) -> Vec<Effect> {
        let Some(c) = self.selected_cluster() else {
            return Vec::new();
        };
        if self.demo_refuses() {
            return Vec::new();
        }
        let (_, effect) = self.job(Op::EditCluster {
            name: c.name,
            edit: manage::ClusterEdit {
                read_only: Some(!c.read_only),
                ..Default::default()
            },
        });
        vec![effect]
    }

    /// `S`: refresh the selected entry, or every entry of the provider
    /// under the cursor, from its source.
    fn sync_selected(&mut self) -> Vec<Effect> {
        let Some(it) = self.selected_item() else {
            return Vec::new();
        };
        let target = match &it {
            ClusterItem::Cluster(i) => match self.clusters.get(*i) {
                Some(c) if c.source.is_some() => SyncTarget::Cluster(c.name.clone()),
                Some(c) => {
                    let name = c.name.clone();
                    self.toast(
                        ToastKind::Info,
                        format!("{name} wasn't imported from a provider; there is nothing to sync"),
                    );
                    return Vec::new();
                }
                None => return Vec::new(),
            },
            other => match self.group_of(other) {
                Some(p) => SyncTarget::Provider(p),
                None => {
                    self.toast(
                        ToastKind::Info,
                        "Move to an imported cluster or a provider to sync",
                    );
                    return Vec::new();
                }
            },
        };
        if self.demo_refuses() {
            return Vec::new();
        }
        self.toast(ToastKind::Info, "Syncing");
        let (_, effect) = self.job(Op::Sync(target));
        vec![effect]
    }

    fn selected_provider(&mut self) -> Option<ProviderRow> {
        match self.selected_provider_item()? {
            ProviderItem::Provider(i) => self.manage.rows.get(i).cloned(),
            ProviderItem::Suggestion(_) => {
                self.toast(
                    ToastKind::Info,
                    "Press enter to add the suggested provider first",
                );
                None
            }
        }
    }

    fn configured(&mut self, p: &ProviderRow) -> bool {
        if p.implicit {
            self.toast(
                ToastKind::Info,
                format!(
                    "{} is the current kube context, not a configured provider; add it from the suggestions first",
                    p.name
                ),
            );
        }
        !p.implicit
    }

    fn open_add_provider(&mut self) -> Vec<Effect> {
        if self.demo_refuses() {
            return Vec::new();
        }
        self.form(Form::add_k8s_provider())
    }

    fn open_edit_provider(&mut self) -> Vec<Effect> {
        match self.selected_provider() {
            Some(p) if self.configured(&p) && !self.demo_refuses() => {
                self.form(Form::edit_provider(&p.name, &p.type_id, &p.settings))
            }
            _ => Vec::new(),
        }
    }

    fn open_remove_provider(&mut self) -> Vec<Effect> {
        match self.selected_provider() {
            Some(p) if self.configured(&p) && !self.demo_refuses() => {
                let n = self.imported_count(&p.name);
                self.form(Form::remove_provider(&p.name, n))
            }
            _ => Vec::new(),
        }
    }

    pub fn imported_count(&self, provider: &str) -> usize {
        self.clusters
            .iter()
            .filter(|c| c.source.as_ref().is_some_and(|s| s.provider == provider))
            .count()
    }

    /// `L`: log in again. Delegated logins (kubeconfig) are another tool's.
    fn login_selected(&mut self) -> Vec<Effect> {
        let Some(p) = self.selected_provider() else {
            return Vec::new();
        };
        if p.login == Some(Login::Delegated) || !p.caps.contains(Caps::LOGIN) {
            let how = if p.type_id == kaf_core::provider::k8s::TYPE_ID {
                "the kubeconfig owns it: log in with your cluster's tool (kubectl, gcloud, aws, ...), then press r"
            } else {
                "this provider type has no login of its own"
            };
            self.toast(ToastKind::Info, format!("{}: {how}", p.name));
            return Vec::new();
        }
        if !self.configured(&p) || self.demo_refuses() {
            return Vec::new();
        }
        self.toast(ToastKind::Info, format!("Logging in to {}", p.name));
        let (_, effect) = self.job(Op::Login { name: p.name });
        vec![effect]
    }
}

#[cfg(test)]
mod tests;
