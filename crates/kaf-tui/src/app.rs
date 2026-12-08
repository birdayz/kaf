//! Application state and input handling. Pure: no I/O. Input produces
//! [`Effect`]s that the runner executes (session requests, clipboard, quit),
//! which keeps the whole UI testable with a fixed clock.

use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

use crossterm::event::{
    KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
};
use kaf_design::motion;
use ratatui::layout::Rect;

use crate::fuzzy::{Fuzzy, Match};
use crate::model::{
    ClusterRow, ConnState, Failure, GroupDetail, GroupRow, NodesView, Reach, RecordRow,
    TopicDetail, TopicRow,
};
use crate::source::{Envelope, Focus, Request, Update};
use crate::theme::Styles;
use crate::ui::table::TableState;

/// Records kept in the message browser.
pub const MAX_RECORDS: usize = 10_000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Tab {
    Topics,
    Groups,
    Nodes,
    Clusters,
}

impl Tab {
    pub const ALL: [Tab; 4] = [Tab::Topics, Tab::Groups, Tab::Nodes, Tab::Clusters];

    pub fn title(self) -> &'static str {
        match self {
            Tab::Topics => "Topics",
            Tab::Groups => "Groups",
            Tab::Nodes => "Nodes",
            Tab::Clusters => "Clusters",
        }
    }

    fn list(self) -> ListId {
        match self {
            Tab::Topics => ListId::Topics,
            Tab::Groups => ListId::Groups,
            Tab::Nodes => ListId::Nodes,
            Tab::Clusters => ListId::Clusters,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Page {
    Tab(Tab),
    Topic(String),
    Group(String),
    Messages(String),
}

impl Page {
    /// The top-level tab this page belongs to.
    pub fn tab(&self) -> Tab {
        match self {
            Page::Tab(t) => *t,
            Page::Topic(_) | Page::Messages(_) => Tab::Topics,
            Page::Group(_) => Tab::Groups,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ListId {
    Topics,
    Groups,
    Nodes,
    Clusters,
    Partitions,
    Configs,
    Consumers,
    Offsets,
    Members,
    Records,
}

impl ListId {
    pub fn sorts(self) -> &'static [&'static str] {
        match self {
            ListId::Topics => &["name", "records", "throughput", "partitions"],
            ListId::Groups => &["name", "lag", "members"],
            _ => &[],
        }
    }

    fn noun(self) -> &'static str {
        match self {
            ListId::Topics => "topics",
            ListId::Groups | ListId::Consumers => "groups",
            ListId::Nodes => "brokers",
            ListId::Clusters => "clusters",
            ListId::Partitions | ListId::Offsets => "partitions",
            ListId::Configs => "configs",
            ListId::Members => "members",
            ListId::Records => "records",
        }
    }
}

/// Data that arrives in the background, with its freshness.
#[derive(Clone, Debug)]
pub struct Loadable<T> {
    pub data: Option<T>,
    pub error: Option<Failure>,
    pub since: Instant,
    pub updated: Option<Instant>,
}

impl<T> Loadable<T> {
    pub fn new(now: Instant) -> Self {
        Self {
            data: None,
            error: None,
            since: now,
            updated: None,
        }
    }

    /// Stores a result; a failed refresh keeps the previous data (cached data
    /// renders instantly and refreshes in place, RFC 0003).
    fn set(&mut self, r: Result<T, Failure>, now: Instant) -> bool {
        match r {
            Ok(d) => {
                self.data = Some(d);
                self.error = None;
                self.updated = Some(now);
                false
            }
            Err(e) => {
                let new = self.error.as_ref() != Some(&e);
                self.error = Some(e);
                new
            }
        }
    }

    pub fn loading(&self) -> bool {
        self.data.is_none() && self.error.is_none()
    }
}

#[derive(Clone, Debug, Default)]
pub struct ListState {
    pub table: TableState,
    /// Key of the selected item, so selection survives refreshes and re-sorts.
    pub key: Option<String>,
    pub filter: String,
    pub editing: bool,
    pub sort: usize,
}

/// A visible list item: index into the data plus fuzzy match positions.
#[derive(Clone, Debug)]
pub struct Item {
    pub index: usize,
    pub positions: Vec<u32>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ToastKind {
    Success,
    Info,
    Error,
}

#[derive(Clone, Debug)]
pub struct Toast {
    pub kind: ToastKind,
    pub text: String,
    pub until: Instant,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Action {
    Tab(Tab),
    Switch(String),
    OpenTopic(String),
    OpenGroup(String),
    Messages(String),
    ToggleTheme,
    ToggleInternal,
    Refresh,
    Help,
    Quit,
}

#[derive(Clone, Debug)]
pub struct Command {
    pub label: String,
    pub group: &'static str,
    pub key: &'static str,
    pub action: Action,
}

#[derive(Clone, Debug, Default)]
pub struct Palette {
    pub query: String,
    pub selected: usize,
    pub commands: Vec<Command>,
}

#[derive(Clone, Debug)]
pub enum Overlay {
    Palette(Palette),
    Help,
}

/// What the runner must do after input.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Effect {
    Quit,
    Request(Request),
    /// Start a new session for this cluster with this epoch.
    Switch {
        cluster: String,
        epoch: u64,
    },
    Copy(String),
}

/// Mouse targets recorded while rendering.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Hit {
    Tab(Tab),
    SubTab(usize),
    Row(ListId, usize),
    Command(usize),
    Back,
    Splitter,
}

pub struct Messages {
    pub topic: String,
    pub records: VecDeque<RecordRow>,
    pub error: Option<Failure>,
    pub follow: bool,
    pub detail: bool,
    /// Width of the detail pane as a percentage of the body.
    pub split: u16,
    pub received: u64,
    /// Seek prompt input while it is open.
    pub seek: Option<String>,
    /// Where the stream started, for the header.
    pub from: String,
}

pub struct Init {
    pub styles: Styles,
    pub demo: bool,
    pub clusters: Vec<ClusterRow>,
    /// Name of the cluster of the first session (display name if unnamed).
    pub cluster: String,
    pub now: Instant,
}

pub struct App {
    pub styles: Styles,
    pub demo: bool,
    pub clusters: Vec<ClusterRow>,
    pub cluster: String,
    pub reach: HashMap<String, Reach>,
    pub conn: ConnState,
    pub epoch: u64,
    pub topics: Loadable<Vec<TopicRow>>,
    pub nodes: Loadable<NodesView>,
    pub groups: Loadable<Vec<GroupRow>>,
    pub topic: Option<(String, Loadable<TopicDetail>)>,
    pub group: Option<(String, Loadable<GroupDetail>)>,
    pub messages: Option<Messages>,
    pub stack: Vec<Page>,
    pub lists: HashMap<ListId, ListState>,
    pub topic_tab: usize,
    pub group_tab: usize,
    pub all_configs: bool,
    pub show_internal: bool,
    pub overlay: Option<Overlay>,
    pub toasts: Vec<Toast>,
    pub now: Instant,
    pub started: Instant,
    pub hits: Vec<(Rect, Hit)>,
    pub mouse: Option<(u16, u16)>,
    pub body: Rect,
    last_click: Option<(Instant, Hit)>,
    dragging: bool,
    fuzzy: Fuzzy,
}

const DOUBLE_CLICK: Duration = Duration::from_millis(400);

impl App {
    pub fn new(init: Init) -> Self {
        let now = init.now;
        Self {
            styles: init.styles,
            demo: init.demo,
            clusters: init.clusters,
            cluster: init.cluster,
            reach: HashMap::new(),
            conn: ConnState::Connecting,
            epoch: 1,
            topics: Loadable::new(now),
            nodes: Loadable::new(now),
            groups: Loadable::new(now),
            topic: None,
            group: None,
            messages: None,
            stack: vec![Page::Tab(Tab::Topics)],
            lists: HashMap::new(),
            topic_tab: 0,
            group_tab: 0,
            all_configs: false,
            show_internal: false,
            overlay: None,
            toasts: Vec::new(),
            now,
            started: now,
            hits: Vec::new(),
            mouse: None,
            body: Rect::default(),
            last_click: None,
            dragging: false,
            fuzzy: Fuzzy::default(),
        }
    }

    pub fn page(&self) -> &Page {
        // The stack always has its tab at the bottom.
        self.stack.last().unwrap_or(&Page::Tab(Tab::Topics))
    }

    pub fn cluster_row(&self) -> Option<&ClusterRow> {
        self.clusters.iter().find(|c| c.name == self.cluster)
    }

    /// Advances the clock; expires toasts. Returns whether something animates
    /// (so the runner keeps redrawing).
    pub fn tick(&mut self, now: Instant) -> bool {
        self.now = now;
        let before = self.toasts.len();
        self.toasts.retain(|t| t.until > now);
        before != self.toasts.len() || self.animating()
    }

    /// Whether a spinner is visible.
    pub fn animating(&self) -> bool {
        matches!(self.conn, ConnState::Connecting)
            || self.reach.values().any(|r| *r == Reach::Probing)
            || self.topics.loading()
            || self.topic.as_ref().is_some_and(|(_, l)| l.loading())
            || self.group.as_ref().is_some_and(|(_, l)| l.loading())
    }

    pub fn toast(&mut self, kind: ToastKind, text: impl Into<String>) {
        let ms = match kind {
            ToastKind::Error => motion::TOAST_MS * 2,
            _ => motion::TOAST_MS,
        };
        self.toasts.push(Toast {
            kind,
            text: text.into(),
            until: self.now + Duration::from_millis(ms),
        });
        if self.toasts.len() > 3 {
            self.toasts.remove(0);
        }
    }

    // ---- background updates ----

    pub fn apply(&mut self, env: Envelope) {
        if env.epoch != 0 && env.epoch != self.epoch {
            return; // from a previous cluster
        }
        let now = self.now;
        match env.update {
            Update::Conn(c) => self.conn = c,
            Update::Topics(r) => {
                if self.topics.set(r, now) && self.topics.data.is_some() {
                    self.refresh_failed("topics");
                }
            }
            Update::Nodes(r) => {
                if self.nodes.set(r, now) && self.nodes.data.is_some() {
                    self.refresh_failed("brokers");
                }
            }
            Update::Groups(r) => {
                self.groups.set(r, now);
            }
            Update::Topic(name, r) => {
                if let Some((n, l)) = &mut self.topic
                    && *n == name
                {
                    l.set(r, now);
                }
            }
            Update::Group(name, r) => {
                if let Some((n, l)) = &mut self.group
                    && *n == name
                {
                    l.set(r, now);
                }
            }
            Update::Records(topic, r) => self.on_records(&topic, r),
            Update::RecordsReset(topic) => {
                if let Some(m) = self.messages.as_mut().filter(|m| m.topic == topic) {
                    m.records.clear();
                    m.received = 0;
                    m.error = None;
                    m.follow = true;
                    self.lists.remove(&ListId::Records);
                }
            }
            Update::Probe(name, reach) => {
                self.reach.insert(name, reach);
            }
        }
    }

    fn refresh_failed(&mut self, what: &str) {
        self.toast(
            ToastKind::Error,
            format!("Couldn't refresh {what}; showing the last data"),
        );
    }

    fn on_records(&mut self, topic: &str, r: Result<Vec<RecordRow>, Failure>) {
        let Some(m) = self.messages.as_mut().filter(|m| m.topic == topic) else {
            return;
        };
        match r {
            Ok(rows) => {
                m.error = None;
                m.received += rows.len() as u64;
                m.records.extend(rows);
                let excess = m.records.len().saturating_sub(MAX_RECORDS);
                m.records.drain(..excess);
                if m.follow {
                    let last = m.records.len().saturating_sub(1);
                    let key = self.key(ListId::Records, last);
                    let l = self.list(ListId::Records);
                    l.key = key;
                } else if excess > 0 {
                    let l = self.list(ListId::Records);
                    l.table.selected = l.table.selected.saturating_sub(excess);
                }
            }
            Err(e) => m.error = Some(e),
        }
    }

    // ---- lists ----

    pub fn list(&mut self, id: ListId) -> &mut ListState {
        self.lists.entry(id).or_default()
    }

    pub fn list_ref(&self, id: ListId) -> Option<&ListState> {
        self.lists.get(&id)
    }

    /// The list that has focus on the current page.
    pub fn current_list(&self) -> Option<ListId> {
        Some(match self.page() {
            Page::Tab(t) => t.list(),
            Page::Topic(_) => {
                [ListId::Partitions, ListId::Configs, ListId::Consumers][self.topic_tab.min(2)]
            }
            Page::Group(_) => [ListId::Offsets, ListId::Members][self.group_tab.min(1)],
            Page::Messages(_) => ListId::Records,
        })
    }

    pub fn len(&self, id: ListId) -> usize {
        match id {
            ListId::Topics => self.topics.data.as_ref().map_or(0, Vec::len),
            ListId::Groups => self.groups.data.as_ref().map_or(0, Vec::len),
            ListId::Nodes => self.nodes.data.as_ref().map_or(0, |n| n.nodes.len()),
            ListId::Clusters => self.clusters.len(),
            ListId::Partitions => self.topic_data().map_or(0, |t| t.partitions.len()),
            ListId::Configs => self.topic_data().map_or(0, |t| t.configs.len()),
            ListId::Consumers => self.topic_data().map_or(0, |t| t.consumers.len()),
            ListId::Offsets => self.group_data().map_or(0, |g| g.offsets.len()),
            ListId::Members => self.group_data().map_or(0, |g| g.members.len()),
            ListId::Records => self.messages.as_ref().map_or(0, |m| m.records.len()),
        }
    }

    pub fn topic_data(&self) -> Option<&TopicDetail> {
        self.topic.as_ref()?.1.data.as_ref()
    }

    pub fn group_data(&self) -> Option<&GroupDetail> {
        self.group.as_ref()?.1.data.as_ref()
    }

    /// Stable identity of item `i` (selection follows it across refreshes).
    pub fn key(&self, id: ListId, i: usize) -> Option<String> {
        Some(match id {
            ListId::Topics => self.topics.data.as_ref()?.get(i)?.name.clone(),
            ListId::Groups => self.groups.data.as_ref()?.get(i)?.name.clone(),
            ListId::Nodes => self.nodes.data.as_ref()?.nodes.get(i)?.id.to_string(),
            ListId::Clusters => self.clusters.get(i)?.name.clone(),
            ListId::Partitions => self.topic_data()?.partitions.get(i)?.id.to_string(),
            ListId::Configs => self.topic_data()?.configs.get(i)?.name.clone(),
            ListId::Consumers => self.topic_data()?.consumers.get(i)?.group.clone(),
            ListId::Offsets => {
                let o = self.group_data()?.offsets.get(i)?;
                format!("{}/{}", o.topic, o.partition)
            }
            ListId::Members => self.group_data()?.members.get(i)?.member_id.clone(),
            ListId::Records => {
                let r = self.messages.as_ref()?.records.get(i)?;
                format!("{}/{}", r.partition, r.offset)
            }
        })
    }

    /// Text the filter matches against.
    fn hay(&self, id: ListId, i: usize) -> Cow<'_, str> {
        match id {
            ListId::Nodes => self
                .nodes
                .data
                .as_ref()
                .and_then(|n| n.nodes.get(i))
                .map_or(Cow::Borrowed(""), |n| {
                    Cow::Owned(format!("{} {}", n.id, n.host))
                }),
            ListId::Offsets => self
                .group_data()
                .and_then(|g| g.offsets.get(i))
                .map_or(Cow::Borrowed(""), |o| Cow::Borrowed(&o.topic)),
            ListId::Members => self
                .group_data()
                .and_then(|g| g.members.get(i))
                .map_or(Cow::Borrowed(""), |m| Cow::Borrowed(&m.client_id)),
            ListId::Records => self
                .messages
                .as_ref()
                .and_then(|m| m.records.get(i))
                .map_or(Cow::Borrowed(""), |r| {
                    Cow::Owned(format!(
                        "{} {}",
                        r.key.as_deref().unwrap_or(""),
                        r.value.as_deref().unwrap_or("")
                    ))
                }),
            _ => Cow::Owned(self.key(id, i).unwrap_or_default()),
        }
    }

    /// Base order: sorting and the internal-topics toggle.
    fn order(&self, id: ListId) -> Vec<usize> {
        let mut idx: Vec<usize> = (0..self.len(id)).collect();
        let sort = self.list_ref(id).map_or(0, |l| l.sort);
        match id {
            ListId::Topics => {
                let Some(ts) = &self.topics.data else {
                    return idx;
                };
                if !self.show_internal {
                    idx.retain(|&i| !ts[i].internal);
                }
                let key: Option<fn(&TopicRow) -> f64> = match sort {
                    1 => Some(|t| t.records.unwrap_or(0) as f64),
                    2 => Some(|t| t.rate.unwrap_or(0.0)),
                    3 => Some(|t| f64::from(t.partitions)),
                    _ => None,
                };
                if let Some(k) = key {
                    idx.sort_by(|a, b| k(&ts[*b]).total_cmp(&k(&ts[*a])));
                }
            }
            ListId::Groups => {
                let Some(gs) = &self.groups.data else {
                    return idx;
                };
                match sort {
                    1 => idx.sort_by_key(|&i| std::cmp::Reverse(gs[i].lag.unwrap_or(-1))),
                    2 => idx.sort_by_key(|&i| std::cmp::Reverse(gs[i].members)),
                    _ => {}
                }
            }
            ListId::Configs if !self.all_configs => {
                if let Some(t) = self.topic_data() {
                    idx.retain(|&i| !t.configs[i].is_default);
                }
            }
            _ => {}
        }
        idx
    }

    /// Visible items of list `id` (sorted, filtered) and the selection synced
    /// to the selected key.
    pub fn items(&mut self, id: ListId) -> Vec<Item> {
        let order = self.order(id);
        let filter = self
            .list_ref(id)
            .map(|l| l.filter.clone())
            .unwrap_or_default();
        let items: Vec<Item> = if filter.trim().is_empty() {
            order
                .into_iter()
                .map(|index| Item {
                    index,
                    positions: Vec::new(),
                })
                .collect()
        } else if id == ListId::Records {
            let needle = filter.to_lowercase();
            order
                .into_iter()
                .filter(|&i| self.hay(id, i).to_lowercase().contains(&needle))
                .map(|index| Item {
                    index,
                    positions: Vec::new(),
                })
                .collect()
        } else {
            let hays: Vec<Cow<'_, str>> = order.iter().map(|&i| self.hay(id, i)).collect();
            let matches: Vec<Match> =
                Fuzzy::default().filter(&filter, hays.iter().map(|h| h.as_ref()));
            matches
                .into_iter()
                .map(|m| Item {
                    index: order[m.index],
                    positions: m.positions,
                })
                .collect()
        };
        self.sync(id, &items);
        items
    }

    fn sync(&mut self, id: ListId, items: &[Item]) {
        let key = self.list_ref(id).and_then(|l| l.key.clone());
        let pos = key.and_then(|k| {
            items
                .iter()
                .position(|it| self.key(id, it.index).as_deref() == Some(k.as_str()))
        });
        let new_key = {
            let l = self.list_ref(id).cloned().unwrap_or_default();
            let p = pos.unwrap_or(l.table.selected.min(items.len().saturating_sub(1)));
            items
                .get(p)
                .and_then(|it| self.key(id, it.index))
                .map(|k| (p, k))
        };
        let l = self.list(id);
        match new_key {
            Some((p, k)) => {
                l.table.selected = p;
                l.key = Some(k);
            }
            None => l.table.selected = 0,
        }
    }

    /// Index (into the data) of the selected item of list `id`.
    pub fn selected(&mut self, id: ListId) -> Option<usize> {
        let items = self.items(id);
        let pos = self.list_ref(id)?.table.selected;
        items.get(pos).map(|it| it.index)
    }

    fn move_by(&mut self, id: ListId, delta: isize) {
        let items = self.items(id);
        if items.is_empty() {
            return;
        }
        let cur = self.list_ref(id).map_or(0, |l| l.table.selected);
        let pos = cur.saturating_add_signed(delta).min(items.len() - 1);
        self.select_pos(id, &items, pos);
        if id == ListId::Records {
            let last = pos + 1 == items.len();
            if let Some(m) = &mut self.messages {
                m.follow = last && delta > 0;
            }
        }
    }

    fn select_pos(&mut self, id: ListId, items: &[Item], pos: usize) {
        let key = items.get(pos).and_then(|it| self.key(id, it.index));
        let l = self.list(id);
        l.table.selected = pos;
        l.key = key;
    }

    fn page_size(&self) -> isize {
        self.body.height.saturating_sub(4).max(1) as isize
    }

    // ---- navigation ----

    fn focus_effect(&self) -> Effect {
        Effect::Request(Request::Focus(match self.page() {
            Page::Tab(_) => Focus::None,
            Page::Topic(t) => Focus::Topic(t.clone()),
            Page::Group(g) => Focus::Group(g.clone()),
            Page::Messages(t) => Focus::Messages(t.clone()),
        }))
    }

    fn goto(&mut self, page: Page) -> Vec<Effect> {
        match &page {
            Page::Tab(_) => self.stack.clear(),
            Page::Topic(name) => {
                if self.topic.as_ref().is_none_or(|(n, _)| n != name) {
                    self.topic = Some((name.clone(), Loadable::new(self.now)));
                    self.topic_tab = 0;
                    for id in [ListId::Partitions, ListId::Configs, ListId::Consumers] {
                        self.lists.remove(&id);
                    }
                }
            }
            Page::Group(name) => {
                if self.group.as_ref().is_none_or(|(n, _)| n != name) {
                    self.group = Some((name.clone(), Loadable::new(self.now)));
                    self.group_tab = 0;
                    self.lists.remove(&ListId::Offsets);
                    self.lists.remove(&ListId::Members);
                }
            }
            Page::Messages(topic) => {
                if self.messages.as_ref().is_none_or(|m| m.topic != *topic) {
                    self.messages = Some(Messages {
                        topic: topic.clone(),
                        records: VecDeque::new(),
                        error: None,
                        follow: true,
                        detail: true,
                        split: 45,
                        received: 0,
                        seek: None,
                        from: "newest".into(),
                    });
                    self.lists.remove(&ListId::Records);
                }
            }
        }
        if let Page::Tab(_) = page {
            self.stack.push(page);
        } else {
            if self.stack.is_empty() {
                self.stack.push(Page::Tab(page.tab()));
            }
            if self.stack.last() != Some(&page) {
                self.stack.push(page);
            }
        }
        vec![self.focus_effect()]
    }

    fn back(&mut self) -> Vec<Effect> {
        if self.stack.len() > 1 {
            self.stack.pop();
            return vec![self.focus_effect()];
        }
        Vec::new()
    }

    /// Resets per-cluster state for a new session.
    fn switch(&mut self, cluster: String) -> Vec<Effect> {
        self.epoch += 1;
        self.cluster = cluster.clone();
        self.conn = ConnState::Connecting;
        let now = self.now;
        self.topics = Loadable::new(now);
        self.nodes = Loadable::new(now);
        self.groups = Loadable::new(now);
        self.topic = None;
        self.group = None;
        self.messages = None;
        self.lists.retain(|id, _| *id == ListId::Clusters);
        self.stack = vec![Page::Tab(Tab::Topics)];
        self.toast(ToastKind::Success, format!("Switched to {cluster}"));
        vec![Effect::Switch {
            cluster,
            epoch: self.epoch,
        }]
    }

    pub fn run(&mut self, action: Action) -> Vec<Effect> {
        match action {
            Action::Tab(t) => self.goto(Page::Tab(t)),
            Action::Switch(c) => {
                if c == self.cluster {
                    self.toast(ToastKind::Info, format!("Already on {c}"));
                    return self.goto(Page::Tab(Tab::Topics));
                }
                self.switch(c)
            }
            Action::OpenTopic(t) => {
                self.goto(Page::Tab(Tab::Topics));
                self.goto(Page::Topic(t))
            }
            Action::OpenGroup(g) => {
                self.goto(Page::Tab(Tab::Groups));
                self.goto(Page::Group(g))
            }
            Action::Messages(t) => {
                if !matches!(self.page(), Page::Topic(n) if *n == t) {
                    self.goto(Page::Tab(Tab::Topics));
                    self.goto(Page::Topic(t.clone()));
                }
                self.goto(Page::Messages(t))
            }
            Action::ToggleTheme => {
                self.styles = Styles::new(self.styles.kind.toggled(), self.styles.depth);
                self.toast(
                    ToastKind::Info,
                    format!("{} theme", capitalize(self.styles.kind.as_str())),
                );
                Vec::new()
            }
            Action::ToggleInternal => {
                self.show_internal = !self.show_internal;
                let what = if self.show_internal {
                    "Showing"
                } else {
                    "Hiding"
                };
                self.toast(ToastKind::Info, format!("{what} internal topics"));
                Vec::new()
            }
            Action::Refresh => {
                self.toast(ToastKind::Info, "Refreshing");
                vec![Effect::Request(Request::Refresh)]
            }
            Action::Help => {
                self.overlay = Some(Overlay::Help);
                Vec::new()
            }
            Action::Quit => vec![Effect::Quit],
        }
    }

    /// Enter on the selected item.
    fn activate(&mut self) -> Vec<Effect> {
        let Some(id) = self.current_list() else {
            return Vec::new();
        };
        let Some(i) = self.selected(id) else {
            return Vec::new();
        };
        match id {
            ListId::Topics => match self.key(id, i) {
                Some(t) => self.goto(Page::Topic(t)),
                None => Vec::new(),
            },
            ListId::Groups | ListId::Consumers => match self.key(id, i) {
                Some(g) => self.run(Action::OpenGroup(g)),
                None => Vec::new(),
            },
            ListId::Clusters => match self.key(id, i) {
                Some(c) => self.run(Action::Switch(c)),
                None => Vec::new(),
            },
            ListId::Offsets => {
                match self
                    .group_data()
                    .and_then(|g| g.offsets.get(i))
                    .map(|o| o.topic.clone())
                {
                    Some(t) => self.run(Action::OpenTopic(t)),
                    None => Vec::new(),
                }
            }
            ListId::Partitions => match self.page().clone() {
                Page::Topic(t) => self.goto(Page::Messages(t)),
                _ => Vec::new(),
            },
            ListId::Records => {
                if let Some(m) = &mut self.messages {
                    m.detail = !m.detail;
                }
                Vec::new()
            }
            ListId::Nodes | ListId::Configs | ListId::Members => Vec::new(),
        }
    }

    /// Text `y` copies for the selected item.
    fn copy_text(&mut self) -> Option<String> {
        let id = self.current_list()?;
        let i = self.selected(id)?;
        match id {
            ListId::Nodes => {
                let n = self.nodes.data.as_ref()?.nodes.get(i)?;
                Some(format!("{}:{}", n.host, n.port))
            }
            ListId::Configs => {
                let c = self.topic_data()?.configs.get(i)?;
                Some(format!("{}={}", c.name, c.value.as_deref()?))
            }
            ListId::Records => {
                let r = self.messages.as_ref()?.records.get(i)?;
                r.value.clone()
            }
            ListId::Partitions => {
                let t = self.topic.as_ref()?.0.clone();
                let p = self.topic_data()?.partitions.get(i)?;
                Some(format!("{t}/{}", p.id))
            }
            _ => self.key(id, i),
        }
    }

    // ---- input ----

    pub fn on_key(&mut self, key: KeyEvent) -> Vec<Effect> {
        if key.kind == KeyEventKind::Release {
            return Vec::new();
        }
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        if ctrl && key.code == KeyCode::Char('c') {
            return vec![Effect::Quit];
        }
        match self.overlay.take() {
            Some(Overlay::Palette(p)) => return self.palette_key(p, key),
            Some(Overlay::Help) => {
                if !matches!(
                    key.code,
                    KeyCode::Esc | KeyCode::Char('?' | 'q') | KeyCode::Enter
                ) {
                    self.overlay = Some(Overlay::Help);
                }
                return Vec::new();
            }
            None => {}
        }
        if self.messages.as_ref().is_some_and(|m| m.seek.is_some())
            && matches!(self.page(), Page::Messages(_))
        {
            return self.seek_key(key);
        }
        if let Some(id) = self.current_list()
            && self.list_ref(id).is_some_and(|l| l.editing)
        {
            return self.filter_key(id, key);
        }
        if ctrl {
            return match key.code {
                KeyCode::Char('k' | 'p') => self.open_palette(),
                KeyCode::Char('d') => self.scroll(self.page_size() / 2),
                KeyCode::Char('u') => self.scroll(-self.page_size() / 2),
                KeyCode::Char('r') => self.run(Action::Refresh),
                _ => Vec::new(),
            };
        }
        match key.code {
            KeyCode::Char('q') => vec![Effect::Quit],
            KeyCode::Char('?') => self.run(Action::Help),
            KeyCode::Char(':') => self.open_palette(),
            KeyCode::Char(c @ '1'..='4') => {
                let t = Tab::ALL[(c as u8 - b'1') as usize];
                self.run(Action::Tab(t))
            }
            KeyCode::Esc => {
                if let Some(id) = self.current_list()
                    && self.list_ref(id).is_some_and(|l| !l.filter.is_empty())
                {
                    self.list(id).filter.clear();
                    return Vec::new();
                }
                self.back()
            }
            KeyCode::Backspace | KeyCode::Left | KeyCode::Char('h') => self.back(),
            KeyCode::Down | KeyCode::Char('j') => self.scroll(1),
            KeyCode::Up | KeyCode::Char('k') => self.scroll(-1),
            KeyCode::PageDown => self.scroll(self.page_size()),
            KeyCode::PageUp => self.scroll(-self.page_size()),
            KeyCode::Home | KeyCode::Char('g') => self.scroll(isize::MIN / 2),
            KeyCode::End | KeyCode::Char('G') => self.scroll(isize::MAX / 2),
            KeyCode::Enter | KeyCode::Right | KeyCode::Char('l') => self.activate(),
            KeyCode::Char('/') => {
                if let Some(id) = self.current_list() {
                    self.list(id).editing = true;
                }
                Vec::new()
            }
            KeyCode::Tab => self.cycle_subtab(1),
            KeyCode::BackTab => self.cycle_subtab(-1),
            KeyCode::Char('T') => self.run(Action::ToggleTheme),
            KeyCode::Char('r') => self.run(Action::Refresh),
            KeyCode::Char('y') => match self.copy_text() {
                Some(text) => {
                    self.toast(
                        ToastKind::Success,
                        format!("Copied {}", crate::fmt::truncate(&text, 40)),
                    );
                    vec![Effect::Copy(text)]
                }
                None => Vec::new(),
            },
            KeyCode::Char('i') if self.page() == &Page::Tab(Tab::Topics) => {
                self.run(Action::ToggleInternal)
            }
            KeyCode::Char('s') if matches!(self.page(), Page::Messages(_)) => {
                if let Some(m) = &mut self.messages {
                    m.seek = Some(String::new());
                }
                Vec::new()
            }
            KeyCode::Char('s') => {
                if let Some(id) = self.current_list() {
                    let n = id.sorts().len();
                    if n > 0 {
                        let l = self.list(id);
                        l.sort = (l.sort + 1) % n;
                        let name = id.sorts()[l.sort];
                        self.toast(ToastKind::Info, format!("Sorted by {name}"));
                    }
                }
                Vec::new()
            }
            KeyCode::Char('A') if matches!(self.page(), Page::Topic(_)) && self.topic_tab == 1 => {
                self.all_configs = !self.all_configs;
                Vec::new()
            }
            KeyCode::Char('m') => match self.page().clone() {
                Page::Topic(t) => self.goto(Page::Messages(t)),
                Page::Tab(Tab::Topics) => match self
                    .selected(ListId::Topics)
                    .and_then(|i| self.key(ListId::Topics, i))
                {
                    Some(t) => self.run(Action::Messages(t)),
                    None => Vec::new(),
                },
                _ => Vec::new(),
            },
            KeyCode::Char('f') if matches!(self.page(), Page::Messages(_)) => {
                let follow = self.messages.as_mut().map(|m| {
                    m.follow = !m.follow;
                    m.follow
                });
                if follow == Some(true) {
                    self.scroll(isize::MAX / 2);
                    if let Some(m) = &mut self.messages {
                        m.follow = true;
                    }
                }
                Vec::new()
            }
            KeyCode::Char('d') if matches!(self.page(), Page::Messages(_)) => {
                if let Some(m) = &mut self.messages {
                    m.detail = !m.detail;
                }
                Vec::new()
            }
            KeyCode::Char('<') => self.resize_split(-5),
            KeyCode::Char('>') => self.resize_split(5),
            _ => Vec::new(),
        }
    }

    fn seek_key(&mut self, key: KeyEvent) -> Vec<Effect> {
        let Some(m) = self.messages.as_mut() else {
            return Vec::new();
        };
        let Some(input) = m.seek.as_mut() else {
            return Vec::new();
        };
        match key.code {
            KeyCode::Esc => m.seek = None,
            KeyCode::Backspace => {
                input.pop();
            }
            KeyCode::Char(c) => input.push(c),
            KeyCode::Enter => {
                let text = input.trim().to_string();
                m.seek = None;
                if text.is_empty() {
                    return Vec::new();
                }
                let now_ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .map_or(0, |d| d.as_millis() as i64);
                return match kaf_core::record::offset::parse_start_offset(&text, now_ms) {
                    Ok(start) => {
                        m.from = text.clone();
                        self.toast(ToastKind::Info, format!("Reading from {text}"));
                        vec![Effect::Request(Request::Seek(start))]
                    }
                    Err(e) => {
                        self.toast(ToastKind::Error, e.to_string());
                        Vec::new()
                    }
                };
            }
            _ => {}
        }
        Vec::new()
    }

    fn resize_split(&mut self, delta: i16) -> Vec<Effect> {
        if let Some(m) = &mut self.messages {
            m.split = m.split.saturating_add_signed(delta).clamp(20, 80);
        }
        Vec::new()
    }

    fn scroll(&mut self, delta: isize) -> Vec<Effect> {
        if let Some(id) = self.current_list() {
            self.move_by(id, delta);
        }
        Vec::new()
    }

    fn cycle_subtab(&mut self, delta: isize) -> Vec<Effect> {
        let (tab, n) = match self.page() {
            Page::Topic(_) => (&mut self.topic_tab, 3),
            Page::Group(_) => (&mut self.group_tab, 2),
            _ => return Vec::new(),
        };
        *tab = (*tab as isize + delta).rem_euclid(n) as usize;
        Vec::new()
    }

    fn filter_key(&mut self, id: ListId, key: KeyEvent) -> Vec<Effect> {
        let l = self.list(id);
        match key.code {
            KeyCode::Esc => {
                l.filter.clear();
                l.editing = false;
            }
            KeyCode::Enter => {
                l.editing = false;
                if l.filter.trim().is_empty() {
                    l.filter.clear();
                }
            }
            KeyCode::Backspace => {
                if l.filter.pop().is_none() {
                    l.editing = false;
                }
            }
            KeyCode::Char('u') if key.modifiers.contains(KeyModifiers::CONTROL) => l.filter.clear(),
            KeyCode::Char(c) => {
                l.filter.push(c);
                l.table.selected = 0;
                l.key = None;
            }
            KeyCode::Down => return self.scroll(1),
            KeyCode::Up => return self.scroll(-1),
            _ => {}
        }
        Vec::new()
    }

    // ---- palette ----

    fn open_palette(&mut self) -> Vec<Effect> {
        let mut commands = Vec::new();
        let cmd = |label: String, group, key, action| Command {
            label,
            group,
            key,
            action,
        };
        for (t, key) in Tab::ALL.iter().zip(["1", "2", "3", "4"]) {
            commands.push(cmd(
                format!("Go to {}", t.title()),
                "view",
                key,
                Action::Tab(*t),
            ));
        }
        commands.push(cmd("Refresh".into(), "action", "r", Action::Refresh));
        commands.push(cmd(
            format!("Switch to {} theme", self.styles.kind.toggled().as_str()),
            "action",
            "T",
            Action::ToggleTheme,
        ));
        commands.push(cmd(
            if self.show_internal {
                "Hide internal topics"
            } else {
                "Show internal topics"
            }
            .into(),
            "action",
            "i",
            Action::ToggleInternal,
        ));
        commands.push(cmd("Keyboard shortcuts".into(), "help", "?", Action::Help));
        commands.push(cmd("Quit".into(), "action", "q", Action::Quit));
        for c in &self.clusters {
            if c.name != self.cluster {
                commands.push(cmd(
                    format!("Switch to cluster {}", c.name),
                    "cluster",
                    "",
                    Action::Switch(c.name.clone()),
                ));
            }
        }
        for t in self.topics.data.iter().flatten() {
            commands.push(cmd(
                format!("Topic {}", t.name),
                "topic",
                "",
                Action::OpenTopic(t.name.clone()),
            ));
        }
        for t in self.topics.data.iter().flatten().filter(|t| !t.internal) {
            commands.push(cmd(
                format!("Messages in {}", t.name),
                "messages",
                "",
                Action::Messages(t.name.clone()),
            ));
        }
        for g in self.groups.data.iter().flatten() {
            commands.push(cmd(
                format!("Group {}", g.name),
                "group",
                "",
                Action::OpenGroup(g.name.clone()),
            ));
        }
        self.overlay = Some(Overlay::Palette(Palette {
            query: String::new(),
            selected: 0,
            commands,
        }));
        Vec::new()
    }

    /// Palette entries matching the query, best first.
    pub fn palette_matches(&mut self, p: &Palette) -> Vec<Match> {
        let mut m = self
            .fuzzy
            .filter(&p.query, p.commands.iter().map(|c| c.label.as_str()));
        if p.query.trim().is_empty() {
            // Only the general commands until the user types.
            m.retain(|m| {
                matches!(
                    p.commands[m.index].group,
                    "view" | "action" | "help" | "cluster"
                )
            });
        }
        m
    }

    fn palette_key(&mut self, mut p: Palette, key: KeyEvent) -> Vec<Effect> {
        let n = self.palette_matches(&p).len();
        let ctrl = key.modifiers.contains(KeyModifiers::CONTROL);
        match key.code {
            KeyCode::Esc => return Vec::new(),
            KeyCode::Char('k' | 'p') if ctrl => {
                p.selected = p.selected.saturating_sub(1);
            }
            KeyCode::Char('j' | 'n') if ctrl => {
                p.selected = (p.selected + 1).min(n.saturating_sub(1));
            }
            KeyCode::Up => p.selected = p.selected.saturating_sub(1),
            KeyCode::Down | KeyCode::Tab => p.selected = (p.selected + 1).min(n.saturating_sub(1)),
            KeyCode::Enter => return self.palette_run(&p),
            KeyCode::Backspace => {
                p.query.pop();
                p.selected = 0;
            }
            KeyCode::Char('u') if ctrl => {
                p.query.clear();
                p.selected = 0;
            }
            KeyCode::Char(c) if !ctrl => {
                p.query.push(c);
                p.selected = 0;
            }
            _ => {}
        }
        self.overlay = Some(Overlay::Palette(p));
        Vec::new()
    }

    fn palette_run(&mut self, p: &Palette) -> Vec<Effect> {
        let matches = self.palette_matches(p);
        match matches.get(p.selected) {
            Some(m) => {
                let action = p.commands[m.index].action.clone();
                self.run(action)
            }
            None => Vec::new(),
        }
    }

    // ---- mouse ----

    fn hit(&self, x: u16, y: u16) -> Option<Hit> {
        self.hits
            .iter()
            .rev()
            .find(|(r, _)| x >= r.x && x < r.right() && y >= r.y && y < r.bottom())
            .map(|(_, h)| h.clone())
    }

    pub fn on_mouse(&mut self, m: MouseEvent) -> Vec<Effect> {
        self.mouse = Some((m.column, m.row));
        match m.kind {
            MouseEventKind::ScrollDown => self.wheel(3),
            MouseEventKind::ScrollUp => self.wheel(-3),
            MouseEventKind::Down(MouseButton::Left) => {
                let hit = self.hit(m.column, m.row);
                let double = matches!(
                    (&self.last_click, &hit),
                    (Some((t, a)), Some(b)) if a == b && self.now.duration_since(*t) < DOUBLE_CLICK
                );
                self.last_click = hit.clone().map(|h| (self.now, h));
                self.click(hit, double)
            }
            MouseEventKind::Drag(MouseButton::Left) if self.dragging => {
                let b = self.body;
                if b.width > 0 {
                    let right = u32::from(b.right().saturating_sub(m.column));
                    let pct = (right * 100 / u32::from(b.width)) as u16;
                    if let Some(msg) = &mut self.messages {
                        msg.split = pct.clamp(20, 80);
                    }
                }
                Vec::new()
            }
            MouseEventKind::Up(_) => {
                self.dragging = false;
                Vec::new()
            }
            _ => Vec::new(),
        }
    }

    fn wheel(&mut self, delta: isize) -> Vec<Effect> {
        if let Some(Overlay::Palette(p)) = &mut self.overlay {
            p.selected = p.selected.saturating_add_signed(delta.signum());
            return Vec::new();
        }
        self.scroll(delta)
    }

    fn click(&mut self, hit: Option<Hit>, double: bool) -> Vec<Effect> {
        if let Some(Overlay::Palette(p)) = self.overlay.clone() {
            return match hit {
                Some(Hit::Command(i)) => {
                    let p = Palette { selected: i, ..p };
                    self.overlay = None;
                    self.palette_run(&p)
                }
                _ => {
                    self.overlay = None;
                    Vec::new()
                }
            };
        }
        if self.overlay.is_some() {
            self.overlay = None;
            return Vec::new();
        }
        match hit {
            Some(Hit::Tab(t)) => self.run(Action::Tab(t)),
            Some(Hit::SubTab(i)) => {
                match self.page() {
                    Page::Topic(_) => self.topic_tab = i,
                    Page::Group(_) => self.group_tab = i,
                    _ => {}
                }
                Vec::new()
            }
            Some(Hit::Row(id, pos)) => {
                let items = self.items(id);
                self.select_pos(id, &items, pos);
                if id == ListId::Records
                    && let Some(m) = &mut self.messages
                {
                    m.follow = false;
                }
                if double { self.activate() } else { Vec::new() }
            }
            Some(Hit::Back) => self.back(),
            Some(Hit::Splitter) => {
                self.dragging = true;
                Vec::new()
            }
            Some(Hit::Command(_)) | None => Vec::new(),
        }
    }

    /// Key hints for the footer: (key, label).
    pub fn hints(&self) -> Vec<(&'static str, &'static str)> {
        if let Some(Overlay::Palette(_)) = self.overlay {
            return vec![("enter", "run"), ("↑↓", "select"), ("esc", "close")];
        }
        if self.messages.as_ref().is_some_and(|m| m.seek.is_some())
            && matches!(self.page(), Page::Messages(_))
        {
            return vec![("enter", "seek"), ("esc", "cancel")];
        }
        if let Some(id) = self.current_list()
            && self.list_ref(id).is_some_and(|l| l.editing)
        {
            return vec![("enter", "apply"), ("esc", "clear"), ("↑↓", "move")];
        }
        match self.page() {
            Page::Tab(Tab::Topics) => vec![
                ("enter", "open"),
                ("m", "messages"),
                ("/", "filter"),
                ("s", "sort"),
                ("i", "internal"),
                ("y", "copy"),
            ],
            Page::Tab(Tab::Groups) => vec![
                ("enter", "open"),
                ("/", "filter"),
                ("s", "sort"),
                ("y", "copy"),
            ],
            Page::Tab(Tab::Nodes) => vec![("/", "filter"), ("y", "copy address")],
            Page::Tab(Tab::Clusters) => vec![("enter", "switch"), ("/", "filter")],
            Page::Topic(_) => {
                let mut h = vec![("tab", "next tab"), ("m", "messages")];
                if self.topic_tab == 1 {
                    h.push(("A", "all configs"));
                }
                if self.topic_tab == 2 {
                    h.push(("enter", "open group"));
                }
                h.push(("esc", "back"));
                h
            }
            Page::Group(_) => vec![
                ("tab", "next tab"),
                ("enter", "open topic"),
                ("esc", "back"),
            ],
            Page::Messages(_) => vec![
                ("f", "follow"),
                ("s", "seek"),
                ("enter", "details"),
                ("/", "filter"),
                ("y", "copy value"),
                ("esc", "back"),
            ],
        }
    }

    /// Text of the filter status: "3 of 142 topics".
    pub fn filter_status(&mut self, id: ListId) -> String {
        let shown = self.items(id).len();
        let total = self.order(id).len();
        format!("{shown} of {total} {}", id.noun())
    }
}

fn capitalize(s: &str) -> String {
    let mut c = s.chars();
    match c.next() {
        Some(f) => f.to_uppercase().chain(c).collect(),
        None => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers, MouseEvent, MouseEventKind};
    use kaf_design::{ColorDepth, ThemeKind};
    use ratatui::buffer::Buffer;

    use super::*;
    use crate::demo::{Demo, T0};
    use crate::model::TopicRow;

    fn app() -> App {
        let mut a = App::new(Init {
            styles: Styles::new(ThemeKind::Dark, ColorDepth::TrueColor),
            demo: true,
            clusters: Demo::clusters(),
            cluster: "prod-eu".into(),
            now: Instant::now(),
        });
        for u in Demo::new().updates_at(T0) {
            a.apply(Envelope {
                epoch: 1,
                update: u,
            });
        }
        a
    }

    fn key(a: &mut App, code: KeyCode) -> Vec<Effect> {
        a.on_key(KeyEvent::new(code, KeyModifiers::NONE))
    }

    fn typed(a: &mut App, s: &str) {
        for c in s.chars() {
            key(a, KeyCode::Char(c));
        }
    }

    fn selected_topic(a: &mut App) -> String {
        let i = a.selected(ListId::Topics).unwrap();
        a.key(ListId::Topics, i).unwrap()
    }

    #[test]
    fn selection_follows_the_item_across_refreshes() {
        let mut a = app();
        typed(&mut a, "jjj");
        let before = selected_topic(&mut a);
        let mut rows = a.topics.data.clone().unwrap();
        rows.insert(
            0,
            TopicRow {
                name: "aaa.new".into(),
                ..TopicRow::default()
            },
        );
        a.apply(Envelope {
            epoch: 1,
            update: Update::Topics(Ok(rows)),
        });
        assert_eq!(selected_topic(&mut a), before);
    }

    #[test]
    fn failed_refresh_keeps_data_and_says_so() {
        let mut a = app();
        let err = Failure::error("network error", vec![]);
        a.apply(Envelope {
            epoch: 1,
            update: Update::Topics(Err(err)),
        });
        assert!(a.topics.data.is_some());
        assert_eq!(a.toasts.len(), 1);
    }

    #[test]
    fn switching_clusters_drops_stale_updates() {
        let mut a = app();
        let effects = a.run(Action::Switch("staging".into()));
        assert_eq!(
            effects,
            vec![Effect::Switch {
                cluster: "staging".into(),
                epoch: 2
            }]
        );
        assert!(a.topics.data.is_none());
        a.apply(Envelope {
            epoch: 1,
            update: Update::Topics(Ok(vec![TopicRow::default()])),
        });
        assert!(
            a.topics.data.is_none(),
            "epoch 1 belongs to the old cluster"
        );
        a.apply(Envelope {
            epoch: 0,
            update: Update::Probe("staging".into(), Reach::Tunneled),
        });
        assert_eq!(
            a.reach.get("staging"),
            Some(&Reach::Tunneled),
            "probes are cluster-independent"
        );
    }

    #[test]
    fn filter_then_open_then_back() {
        let mut a = app();
        key(&mut a, KeyCode::Char('/'));
        typed(&mut a, "paydlq");
        assert_eq!(a.items(ListId::Topics).len(), 1);
        key(&mut a, KeyCode::Enter); // apply filter
        let effects = key(&mut a, KeyCode::Enter); // open
        assert_eq!(a.page(), &Page::Topic("payments.dlq".into()));
        assert_eq!(
            effects,
            vec![Effect::Request(Request::Focus(Focus::Topic(
                "payments.dlq".into()
            )))]
        );
        key(&mut a, KeyCode::Esc);
        assert_eq!(a.page(), &Page::Tab(Tab::Topics));
        key(&mut a, KeyCode::Esc); // clears the filter, stays
        assert!(a.list_ref(ListId::Topics).unwrap().filter.is_empty());
        assert_eq!(a.page(), &Page::Tab(Tab::Topics));
    }

    #[test]
    fn internal_topics_are_hidden_until_toggled() {
        let mut a = app();
        let visible = a.items(ListId::Topics).len();
        key(&mut a, KeyCode::Char('i'));
        assert_eq!(a.items(ListId::Topics).len(), visible + 2);
    }

    #[test]
    fn sort_by_throughput() {
        let mut a = app();
        key(&mut a, KeyCode::Char('s'));
        key(&mut a, KeyCode::Char('s'));
        let items = a.items(ListId::Topics);
        let rates: Vec<f64> = items
            .iter()
            .map(|it| {
                a.topics.data.as_ref().unwrap()[it.index]
                    .rate
                    .unwrap_or(0.0)
            })
            .collect();
        assert!(rates.windows(2).all(|w| w[0] >= w[1]), "{rates:?}");
    }

    #[test]
    fn palette_fuzzy_runs_commands() {
        let mut a = app();
        a.on_key(KeyEvent::new(KeyCode::Char('k'), KeyModifiers::CONTROL));
        typed(&mut a, "grp billing");
        let effects = key(&mut a, KeyCode::Enter);
        assert!(a.overlay.is_none());
        assert_eq!(a.page(), &Page::Group("billing".into()));
        assert!(
            effects.contains(&Effect::Request(Request::Focus(Focus::Group(
                "billing".into()
            ))))
        );
    }

    #[test]
    fn help_closes_on_esc_and_q_does_not_quit_from_it() {
        let mut a = app();
        key(&mut a, KeyCode::Char('?'));
        assert!(matches!(a.overlay, Some(Overlay::Help)));
        assert!(key(&mut a, KeyCode::Char('q')).is_empty());
        assert!(a.overlay.is_none());
        assert_eq!(key(&mut a, KeyCode::Char('q')), vec![Effect::Quit]);
    }

    #[test]
    fn copy_uses_osc52_effect() {
        let mut a = app();
        let e = key(&mut a, KeyCode::Char('y'));
        assert_eq!(e, vec![Effect::Copy("audit.log".into())]);
    }

    #[test]
    fn double_click_opens_a_row() {
        let mut a = app();
        let area = Rect::new(0, 0, 100, 30);
        let mut buf = Buffer::empty(area);
        crate::ui::render(&mut a, area, &mut buf);
        let (rect, _) = a
            .hits
            .iter()
            .find(|(_, h)| *h == Hit::Row(ListId::Topics, 2))
            .cloned()
            .unwrap();
        let click = MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: rect.x + 3,
            row: rect.y,
            modifiers: KeyModifiers::NONE,
        };
        a.on_mouse(click);
        assert_eq!(a.list_ref(ListId::Topics).unwrap().table.selected, 2);
        a.on_mouse(click);
        assert!(matches!(a.page(), Page::Topic(_)));
    }

    #[test]
    fn seek_prompt_parses_positions() {
        let mut a = app();
        a.run(Action::Messages("orders".into()));
        key(&mut a, KeyCode::Char('s'));
        typed(&mut a, "oldest");
        let e = key(&mut a, KeyCode::Enter);
        assert_eq!(
            e,
            vec![Effect::Request(Request::Seek(
                kaf_core::record::StartOffset::Earliest
            ))]
        );
        key(&mut a, KeyCode::Char('s'));
        typed(&mut a, "yesterday-ish");
        assert!(key(&mut a, KeyCode::Enter).is_empty());
        assert!(
            a.toasts.iter().any(|t| t.kind == ToastKind::Error),
            "bad input explains itself"
        );
    }

    #[test]
    fn records_are_bounded_and_follow_the_tail() {
        let mut a = app();
        a.run(Action::Messages("orders".into()));
        for i in 0..40 {
            // orders tails at 6 records/s: 50 s = 300 new records per batch.
            let rows = Demo::records_at("orders", T0 + f64::from(i) * 50.0, 300);
            a.apply(Envelope {
                epoch: 1,
                update: Update::Records("orders".into(), Ok(rows)),
            });
        }
        let m = a.messages.as_ref().unwrap();
        assert_eq!(m.records.len(), MAX_RECORDS);
        assert_eq!(m.received, 12_000);
        let last = a.selected(ListId::Records).unwrap();
        assert_eq!(last, MAX_RECORDS - 1, "follow keeps the newest selected");
    }
}
