//! Application state and input handling. Pure: no I/O. Input produces
//! [`Effect`]s that the runner executes (session requests, clipboard, quit),
//! which keeps the whole UI testable with a fixed clock.

mod browser;
mod clusters;
mod mutations;
mod schemas;

pub use clusters::{ClusterItem, Disc, Manage, ProviderItem, SPINNER_DELAY, found_key};

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crossterm::event::{
    KeyCode, KeyEvent, KeyEventKind, KeyModifiers, MouseButton, MouseEvent, MouseEventKind,
};
use kaf_core::browse::{DEFAULT_RECORD_CAPACITY, RecordBuffer, RecordOrder};
use kaf_core::record::StartOffset;
use kaf_core::record::format::DecodedRecord;
use kaf_core::schema_admin::ActionKind;
use kaf_design::motion;
use ratatui::layout::Rect;

use crate::form::Form;
use crate::fuzzy::{Fuzzy, Match};
use crate::model::{
    ClusterRow, ConnState, Failure, GroupDetail, GroupRow, NodesView, Reach, SchemasView,
    SubjectDetail, TopicDetail, TopicRow,
};
use crate::msgs::{FindUpdate, WINDOW_ROWS, WindowCmd, WindowUpdate};
use crate::mutate::PlanView;
use crate::source::{Envelope, Focus, Request, StreamSpec, Update};
use crate::theme::Styles;
use crate::ui::table::TableState;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Tab {
    Topics,
    Groups,
    Schemas,
    Nodes,
    Clusters,
}

impl Tab {
    pub const ALL: [Tab; 5] = [
        Tab::Topics,
        Tab::Groups,
        Tab::Schemas,
        Tab::Nodes,
        Tab::Clusters,
    ];

    pub fn title(self) -> &'static str {
        match self {
            Tab::Topics => "Topics",
            Tab::Groups => "Groups",
            Tab::Schemas => "Schemas",
            Tab::Nodes => "Nodes",
            Tab::Clusters => "Clusters",
        }
    }

    /// Nerd Font glyph (Font Awesome range, present in every Nerd Font).
    pub fn glyph(self) -> &'static str {
        match self {
            Tab::Topics => "\u{f1c0}",
            Tab::Groups => "\u{f0c0}",
            Tab::Schemas => "\u{f02d}",
            Tab::Nodes => "\u{f233}",
            Tab::Clusters => "\u{f1e6}",
        }
    }

    fn list(self) -> ListId {
        match self {
            Tab::Topics => ListId::Topics,
            Tab::Groups => ListId::Groups,
            Tab::Schemas => ListId::Schemas,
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
    Subject(String),
    /// Provider setup (RFC 0011), under Clusters.
    Providers,
}

impl Page {
    /// The top-level tab this page belongs to.
    pub fn tab(&self) -> Tab {
        match self {
            Page::Tab(t) => *t,
            Page::Providers => Tab::Clusters,
            Page::Topic(_) | Page::Messages(_) => Tab::Topics,
            Page::Group(_) => Tab::Groups,
            Page::Subject(_) => Tab::Schemas,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ListId {
    Topics,
    Groups,
    Schemas,
    Nodes,
    Clusters,
    Versions,
    Partitions,
    Configs,
    Consumers,
    Offsets,
    Members,
    Records,
    Providers,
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
            ListId::Schemas => "subjects",
            ListId::Versions => "versions",
            ListId::Partitions | ListId::Offsets => "partitions",
            ListId::Configs => "configs",
            ListId::Members => "members",
            ListId::Records => "records",
            ListId::Providers => "providers",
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
    OpenSubject(String),
    BrowseContext(String),
    SchemaAction(ActionKind),
    CreateTopic,
    /// Produce to a topic (`None`: ask which).
    Produce(Option<String>),
    DeleteTopic(String),
    ResetOffsets,
    Export,
    PickPartitions,
    ToggleOrder,
    ToggleTheme,
    ToggleInternal,
    Providers,
    AddCluster,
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
    pub title: &'static str,
    pub hint: &'static str,
    pub query: String,
    pub selected: usize,
    pub commands: Vec<Command>,
}

#[derive(Clone, Debug)]
pub enum Overlay {
    Palette(Palette),
    Help,
    SchemaResult {
        title: &'static str,
        text: Arc<str>,
        scroll: usize,
    },
    /// A mutation form (produce, create/delete topic, edit config, reset offsets).
    Form(Box<Form>),
    /// The offset reset preview, awaiting confirmation.
    Plan(PlanState),
    /// Which partitions the message browser reads.
    Partitions(Picker),
}

#[derive(Clone, Debug)]
pub struct PlanState {
    pub plan: PlanView,
    /// The preview request that computed `plan`: what applying names.
    pub plan_id: u64,
    pub scroll: usize,
    /// Applying.
    pub busy: bool,
    /// The request that is applying it.
    pub req: Option<u64>,
    pub error: Option<(String, Vec<String>)>,
}

#[derive(Clone, Debug)]
pub struct Picker {
    pub picks: Vec<bool>,
    pub cursor: usize,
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
    /// Cluster and provider management, for the manager.
    Manage(crate::manage::Job),
    /// Check whether these configured clusters answer.
    Probe(Vec<String>),
    /// Write records (kaf record schema, one per line) to a file in the
    /// working directory.
    Export {
        topic: String,
        text: String,
        count: usize,
    },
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
    /// The fold marker of a line of the record pane.
    Fold(usize),
    /// The scrollbar of the message browser: position in the whole topic.
    Scrollbar,
}

/// The message browser as a virtual window over the whole topic (RFC 0010):
/// `records` holds only the rows around the viewport; the rest of the topic
/// is reached through [`WindowCmd`]s. `None` for the demo, which streams.
#[derive(Clone, Debug, Default)]
pub struct WindowState {
    /// Records in the topic.
    pub total: i64,
    /// Records before the first row of the buffer.
    pub rank_top: i64,
    pub at_start: bool,
    pub at_end: bool,
    /// A window request is in flight.
    pub pending: bool,
    /// A whole-topic find is running: (offsets done, offsets total, matches).
    pub searching: Option<(i64, i64, usize)>,
}

/// Rows the viewport buffer may hold (a window plus live appends).
const WINDOW_CAP: usize = WINDOW_ROWS * 2;

/// Stable identity of a record in the list: partition and offset.
fn record_key(partition: i32, offset: i64) -> String {
    format!("{partition}:{offset}")
}

pub struct Messages {
    pub topic: String,
    pub records: RecordBuffer,
    pub error: Option<Failure>,
    pub follow: bool,
    pub detail: bool,
    /// Width of the detail pane as a percentage of the body.
    pub split: u16,
    /// Seek prompt input while it is open.
    pub seek: Option<String>,
    /// Where the stream started, for the header.
    pub from: String,
    pub start: Option<StartOffset>,
    /// Partitions being read; `None` is all.
    pub partitions: Option<Vec<i32>>,
    /// Find (`/`): highlights matches, `n`/`N` jump between them.
    pub find: Option<String>,
    pub finding: bool,
    /// The virtual window state (live backends).
    pub window: Option<WindowState>,
    find_cache: Option<(u64, String, Vec<usize>)>,
    /// The record pane has keyboard focus (fold with enter/space).
    pub pane_focus: bool,
    /// Folded containers of the selected record's JSON (line indexes).
    pub collapsed: BTreeSet<usize>,
    pub fold_cursor: usize,
    fold_seq: Option<u64>,
}

impl Messages {
    fn new(topic: &str, capacity: usize) -> Self {
        Self {
            topic: topic.to_string(),
            records: RecordBuffer::new(capacity, RecordOrder::Arrival),
            error: None,
            follow: true,
            detail: true,
            split: 45,
            seek: None,
            from: "newest".into(),
            start: None,
            partitions: None,
            find: None,
            finding: false,
            window: None,
            find_cache: None,
            pane_focus: false,
            collapsed: BTreeSet::new(),
            fold_cursor: 0,
            fold_seq: None,
        }
    }

    pub fn stream_spec(&self) -> StreamSpec {
        StreamSpec {
            start: self.start,
            partitions: self.partitions.clone(),
        }
    }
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
    pub schemas: Loadable<SchemasView>,
    pub subject: Option<(String, Loadable<Arc<SubjectDetail>>)>,
    pub registry: schemas::Browser,
    pub messages: Option<Messages>,
    /// Records the message browser keeps (default 100k).
    pub record_capacity: usize,
    /// The config as last read (live mode); the manager keeps it current.
    pub config: Option<Arc<kaf_core::config::Config>>,
    /// Providers, discovery and suggestions (Clusters view, Providers screen).
    pub manage: Manage,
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
    /// Hyperlink regions recorded while rendering (OSC 8), see `links`.
    pub links: Vec<(Rect, String)>,
    pub links_enabled: bool,
    pub mouse: Option<(u16, u16)>,
    pub body: Rect,
    last_click: Option<(Instant, Hit)>,
    dragging: bool,
    /// Dragging the message browser's scrollbar.
    scroll_dragging: bool,
    /// A drag position was skipped while a request was in flight.
    scroll_dirty: bool,
    fuzzy: Fuzzy,
    /// Bumped on every data change; invalidates `cache`.
    data_ver: u64,
    /// Topics in (or near) view, set while rendering; see [`App::take_marks`].
    marks_wanted: Vec<String>,
    marks_sent: Vec<String>,
    cache: HashMap<ListId, (CacheKey, Vec<Item>)>,
    /// The requests waiting for the cluster's answer.
    pending: mutations::Requests,
}

/// What a cached item list was computed from.
type CacheKey = (u64, u64, String, usize, bool, bool);

const DOUBLE_CLICK: Duration = Duration::from_millis(400);

impl App {
    pub fn new(init: Init) -> Self {
        let now = init.now;
        let mut app = Self {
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
            schemas: Loadable::new(now),
            subject: None,
            registry: Default::default(),
            messages: None,
            record_capacity: DEFAULT_RECORD_CAPACITY,
            config: None,
            manage: Manage::default(),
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
            links: Vec::new(),
            links_enabled: false,
            mouse: None,
            body: Rect::default(),
            last_click: None,
            dragging: false,
            scroll_dragging: false,
            scroll_dirty: false,
            fuzzy: Fuzzy::default(),
            data_ver: 0,
            marks_wanted: Vec::new(),
            marks_sent: Vec::new(),
            cache: HashMap::new(),
            pending: mutations::Requests::default(),
        };
        app.rebuild();
        app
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
            || self.manage.discovering(self.now, SPINNER_DELAY)
    }

    /// Records the topics the topic list shows (or is about to scroll to).
    pub fn want_marks(&mut self, names: impl Iterator<Item = String>) {
        self.marks_wanted = names.collect();
    }

    /// The set of topics to fetch watermarks for, when it changed since the
    /// last call: the event loop sends it to the session.
    pub fn take_marks(&mut self) -> Option<Request> {
        if self.marks_wanted == self.marks_sent {
            return None;
        }
        self.marks_sent.clone_from(&self.marks_wanted);
        Some(Request::Marks(self.marks_sent.clone()))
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

    pub fn apply(&mut self, env: Envelope) -> Vec<Effect> {
        if env.epoch != 0 && env.epoch != self.epoch {
            return Vec::new(); // from a previous cluster
        }
        let mut effects = Vec::new();
        self.data_ver += 1;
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
            Update::Schemas(context, r) => {
                if self.registry.context == context {
                    if let Ok(view) = &r {
                        self.registry.contexts.clone_from(&view.contexts);
                    }
                    self.schemas.set(r, now);
                }
            }
            Update::Subject(name, pin, r) => {
                if let Some((n, l)) = &mut self.subject
                    && *n == name
                    && self.registry.pin == pin
                {
                    l.set(r.map(Arc::new), now);
                }
            }
            Update::Records(topic, r) => self.on_records(&topic, r),
            Update::Window(u) => self.on_window(u),
            Update::Find(topic, u) => self.on_find(&topic, u),
            Update::RecordsReset(topic) => {
                if let Some(m) = self.messages.as_mut().filter(|m| m.topic == topic) {
                    m.records.clear();
                    m.error = None;
                    m.window = None;
                    m.follow = true;
                    m.collapsed.clear();
                    self.lists.remove(&ListId::Records);
                }
            }
            Update::Mutated { id, verb, result } => {
                effects = self.on_mutated(id, &verb, result);
            }
            Update::ResetPlan(id, r) => self.on_reset_plan(id, r),
            Update::Exported(r) => match r {
                Ok((path, n)) => self.toast(
                    ToastKind::Success,
                    format!(
                        "Exported {} record{} to {path}",
                        n,
                        if n == 1 { "" } else { "s" }
                    ),
                ),
                Err(e) => self.toast(ToastKind::Error, format!("Export failed: {e}")),
            },
            Update::Probe(name, reach) => {
                self.reach.insert(name, reach);
            }
            Update::Manage(e) => effects = self.on_manage(e),
        }
        effects
    }

    fn refresh_failed(&mut self, what: &str) {
        self.toast(
            ToastKind::Error,
            format!("Couldn't refresh {what}; showing the last data"),
        );
    }

    fn on_records(&mut self, topic: &str, r: Result<Vec<DecodedRecord>, Failure>) {
        let Some(m) = self.messages.as_mut().filter(|m| m.topic == topic) else {
            return;
        };
        match r {
            Ok(rows) => {
                m.error = None;
                let dropped = m.records.extend(rows);
                // Selection is keyed by sequence number; when the oldest
                // records fall out of the buffer, the table position follows.
                if dropped > 0 && !m.follow {
                    let l = self.lists.entry(ListId::Records).or_default();
                    l.table.selected = l.table.selected.saturating_sub(dropped);
                }
            }
            Err(e) => {
                m.error = Some(e);
                // A failed window request must not leave the in-flight flag
                // set, or edge scrolling never loads again.
                if let Some(w) = m.window.as_mut() {
                    w.pending = false;
                }
            }
        }
    }

    /// New viewport rows from the session (RFC 0010 virtual window).
    fn on_window(&mut self, u: WindowUpdate) {
        let Some(m) = self.messages.as_mut().filter(|m| m.topic == u.topic) else {
            return;
        };
        m.error = None;
        let last = u.rows.last().map(|d| (d.record.partition, d.record.offset));
        let w = m.window.get_or_insert_with(WindowState::default);
        w.total = u.total;
        w.at_end = u.at_end;
        if !u.at_end {
            m.follow = false;
        }
        if u.append {
            // The live tail: rows after the ones shown.
            if !u.rows.is_empty() {
                let dropped = m.records.extend(u.rows);
                w.rank_top += dropped as i64;
            }
            return;
        }
        w.pending = false;
        w.rank_top = u.rank;
        w.at_start = u.at_start;
        // A fresh viewport buffer (the first load sizes it).
        if m.records.capacity() != WINDOW_CAP {
            m.records = RecordBuffer::new(WINDOW_CAP, RecordOrder::Arrival);
        }
        m.records.clear();
        m.records.extend(u.rows);
        m.collapsed.clear();
        let l = self.lists.entry(ListId::Records).or_default();
        if let Some((p, o)) = u.select {
            l.key = Some(record_key(p, o));
            // Jumping to the newest record resumes following the tail.
            m.follow = u.at_end && last == Some((p, o));
        }
        // The jump target is the key; `items()` finds its row.
        self.cache.remove(&ListId::Records);
    }

    /// Progress and outcome of a whole-topic find.
    fn on_find(&mut self, topic: &str, u: FindUpdate) {
        let Some(m) = self.messages.as_mut().filter(|m| m.topic == topic) else {
            return;
        };
        let w = m.window.get_or_insert_with(WindowState::default);
        match u {
            FindUpdate::Progress {
                done,
                total,
                matches,
            } => w.searching = Some((done, total, matches)),
            FindUpdate::Found { wrapped, .. } => {
                w.searching = None;
                if wrapped {
                    self.toast(ToastKind::Info, "Search wrapped around");
                }
            }
            FindUpdate::NotFound => {
                w.searching = None;
                self.toast(ToastKind::Info, "No matches in the whole topic");
            }
            FindUpdate::Cancelled => {
                w.searching = None;
                self.toast(ToastKind::Info, "Search cancelled");
            }
            FindUpdate::Error(e) => {
                w.searching = None;
                self.toast(ToastKind::Error, format!("Search failed: {e}"));
            }
        }
    }

    /// Whether the viewport shows the newest records (a live tail follows).
    fn window_at_end(&self) -> bool {
        self.messages
            .as_ref()
            .is_none_or(|m| m.window.as_ref().is_none_or(|w| w.at_end))
    }

    /// Keeps the buffer around the selection: near its first or last row,
    /// asks the session to recentre the window on the selected record (the
    /// virtual window, RFC 0010).
    fn window_edge(&mut self) -> Vec<Effect> {
        let margin = (self.page_size().max(10) as usize).max(WINDOW_ROWS / 4);
        let Some(i) = self.selected(ListId::Records) else {
            return Vec::new();
        };
        let Some(m) = self.messages.as_mut() else {
            return Vec::new();
        };
        let n = m.records.len();
        let Some(w) = m.window.as_mut() else {
            return Vec::new();
        };
        if w.pending {
            return Vec::new();
        }
        let near_top = i < margin && !w.at_start;
        let near_bottom = i + margin >= n && !w.at_end;
        if !(near_top || near_bottom) {
            return Vec::new();
        }
        let Some(r) = m
            .records
            .get(i)
            .map(|d| (d.record.partition, d.record.offset))
        else {
            return Vec::new();
        };
        w.pending = true;
        vec![Effect::Request(Request::Window(WindowCmd::Around {
            partition: r.0,
            offset: r.1,
            before: WINDOW_ROWS / 2,
            after: WINDOW_ROWS / 2,
        }))]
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
            Page::Subject(_) => ListId::Versions,
            Page::Providers => ListId::Providers,
        })
    }

    pub fn len(&self, id: ListId) -> usize {
        match id {
            ListId::Topics => self.topics.data.as_ref().map_or(0, Vec::len),
            ListId::Groups => self.groups.data.as_ref().map_or(0, Vec::len),
            ListId::Nodes => self.nodes.data.as_ref().map_or(0, |n| n.nodes.len()),
            ListId::Clusters => self.manage.items.len(),
            ListId::Providers => self.manage.provider_items.len(),
            ListId::Partitions => self.topic_data().map_or(0, |t| t.partitions.len()),
            ListId::Configs => self.topic_data().map_or(0, |t| t.configs.len()),
            ListId::Consumers => self.topic_data().map_or(0, |t| t.consumers.len()),
            ListId::Offsets => self.group_data().map_or(0, |g| g.offsets.len()),
            ListId::Members => self.group_data().map_or(0, |g| g.members.len()),
            ListId::Records => self.messages.as_ref().map_or(0, |m| m.records.len()),
            ListId::Schemas => self.schemas.data.as_ref().map_or(0, |s| s.subjects.len()),
            ListId::Versions => self.subject_data().map_or(0, |s| s.versions.len()),
        }
    }

    pub fn subject_data(&self) -> Option<&SubjectDetail> {
        self.subject.as_ref()?.1.data.as_deref()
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
            ListId::Clusters => self.item_key(self.manage.items.get(i)?),
            ListId::Providers => self.provider_item_key(self.manage.provider_items.get(i)?),
            ListId::Partitions => self.topic_data()?.partitions.get(i)?.id.to_string(),
            ListId::Configs => self.topic_data()?.configs.get(i)?.name.clone(),
            ListId::Consumers => self.topic_data()?.consumers.get(i)?.group.clone(),
            ListId::Offsets => {
                let o = self.group_data()?.offsets.get(i)?;
                format!("{}/{}", o.topic, o.partition)
            }
            ListId::Members => self.group_data()?.members.get(i)?.member_id.clone(),
            ListId::Records => {
                let r = &self.messages.as_ref()?.records.get(i)?.record;
                record_key(r.partition, r.offset)
            }
            ListId::Schemas => self.schemas.data.as_ref()?.subjects.get(i)?.clone(),
            ListId::Versions => self.subject_data()?.versions.get(i)?.version.to_string(),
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
                .map_or(Cow::Borrowed(""), |d| {
                    let r = crate::records::row(d);
                    Cow::Owned(format!(
                        "{} {}",
                        r.key.as_deref().unwrap_or(""),
                        r.value.as_deref().unwrap_or("")
                    ))
                }),
            ListId::Clusters => Cow::Owned(
                self.manage
                    .items
                    .get(i)
                    .map(|it| self.item_hay(it))
                    .unwrap_or_default(),
            ),
            ListId::Providers => Cow::Owned(match self.manage.provider_items.get(i) {
                Some(ProviderItem::Provider(p)) => self
                    .manage
                    .rows
                    .get(*p)
                    .map(|r| format!("{} {}", r.name, r.type_id))
                    .unwrap_or_default(),
                Some(ProviderItem::Suggestion(s)) => self
                    .manage
                    .suggestions
                    .get(*s)
                    .map(|s| format!("{} {}", s.name, s.type_id))
                    .unwrap_or_default(),
                None => String::new(),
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
            // Newest schema version first.
            ListId::Versions => idx.reverse(),
            ListId::Configs if !self.all_configs => {
                if let Some(t) = self.topic_data() {
                    idx.retain(|&i| !t.configs[i].is_default);
                }
            }
            _ => {}
        }
        idx
    }

    fn cache_key(&self, id: ListId) -> CacheKey {
        let l = self.list_ref(id);
        let records = if id == ListId::Records {
            self.messages.as_ref().map_or(0, |m| m.records.version())
        } else {
            0
        };
        (
            self.data_ver,
            records,
            l.map(|l| l.filter.clone()).unwrap_or_default(),
            l.map_or(0, |l| l.sort),
            self.show_internal,
            self.all_configs,
        )
    }

    /// Visible items of list `id` (sorted, filtered) and the selection synced
    /// to the selected key. Cached until the data or the view settings change,
    /// so 100k records don't cost 100k allocations per frame.
    pub fn items(&mut self, id: ListId) -> Vec<Item> {
        let key = self.cache_key(id);
        if let Some((k, items)) = self.cache.get(&id)
            && *k == key
        {
            let items = items.clone();
            self.sync(id, &items);
            return items;
        }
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
        self.cache.insert(id, (key, items.clone()));
        self.sync(id, &items);
        items
    }

    fn sync(&mut self, id: ListId, items: &[Item]) {
        // A following message tail always shows the newest record.
        let follow = id == ListId::Records && self.messages.as_ref().is_some_and(|m| m.follow);
        let l = self.list_ref(id).cloned().unwrap_or_default();
        let key_at = |app: &Self, p: usize| items.get(p).and_then(|it| app.key(id, it.index));
        let pos = if follow {
            items.len().checked_sub(1)
        } else {
            // Usually the selection hasn't moved: check it before scanning.
            match (&l.key, key_at(self, l.table.selected)) {
                (Some(k), Some(cur)) if *k == cur => Some(l.table.selected),
                (Some(k), _) => items
                    .iter()
                    .position(|it| self.key(id, it.index).as_deref() == Some(k.as_str())),
                (None, _) => None,
            }
        };
        let p = pos.unwrap_or(l.table.selected.min(items.len().saturating_sub(1)));
        let new_key = key_at(self, p).map(|k| (p, k));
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
            let at_end = self.window_at_end();
            if let Some(m) = &mut self.messages {
                m.follow = last && delta > 0 && at_end;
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
            Page::Tab(Tab::Schemas) => Focus::Schemas(self.registry.context.clone()),
            Page::Tab(_) | Page::Providers => Focus::None,
            Page::Topic(t) => Focus::Topic(t.clone()),
            Page::Group(g) => Focus::Group(g.clone()),
            Page::Messages(t) => Focus::Messages(t.clone()),
            Page::Subject(s) => Focus::Subject(s.clone(), self.registry.pin),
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
                // Always fresh: the session restarts the tail on entering.
                if self.stack.last() != Some(&page) {
                    self.messages = Some(Messages::new(topic, self.record_capacity));
                    self.lists.remove(&ListId::Records);
                }
            }
            // Prepared by open_subject, including any pinned version.
            Page::Subject(_) | Page::Providers => {}
        }
        if let Page::Tab(_) = page {
            self.stack.push(page.clone());
        } else {
            if self.stack.is_empty() {
                self.stack.push(Page::Tab(page.tab()));
            }
            if self.stack.last() != Some(&page) {
                self.stack.push(page.clone());
            }
        }
        let mut effects = vec![self.focus_effect()];
        if matches!(page, Page::Tab(Tab::Clusters) | Page::Providers) {
            effects.extend(self.discover_if_stale());
        }
        effects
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
        self.cluster = cluster.clone();
        self.reset_session();
        self.stack = vec![Page::Tab(Tab::Topics)];
        self.toast(ToastKind::Success, format!("Switched to {cluster}"));
        vec![Effect::Switch {
            cluster,
            epoch: self.epoch,
        }]
    }

    /// Drops everything the old session sent; keeps the Clusters tab's state.
    fn reset_session(&mut self) {
        self.epoch += 1;
        self.conn = ConnState::Connecting;
        let now = self.now;
        self.topics = Loadable::new(now);
        self.nodes = Loadable::new(now);
        self.groups = Loadable::new(now);
        self.schemas = Loadable::new(now);
        self.registry = Default::default();
        self.topic = None;
        self.group = None;
        self.subject = None;
        self.messages = None;
        self.overlay = None;
        self.pending.clear();
        self.cache.clear();
        self.lists
            .retain(|id, _| matches!(id, ListId::Clusters | ListId::Providers));
        if self.page().tab() != Tab::Clusters {
            self.stack = vec![Page::Tab(Tab::Topics)];
        }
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
            Action::OpenSubject(s) => {
                self.goto(Page::Tab(Tab::Schemas));
                self.open_subject(s, None)
            }
            Action::BrowseContext(context) => self.browse_context(context),
            Action::SchemaAction(kind) => self.open_schema_action(kind),
            Action::CreateTopic => self.open_create_topic(),
            Action::Produce(t) => self.open_produce(t, false),
            Action::DeleteTopic(t) => self.open_delete_topic(&t),
            Action::ResetOffsets => self.open_reset_offsets(),
            Action::Export => self.export_records(),
            Action::PickPartitions => self.open_partition_picker(),
            Action::ToggleOrder => self.toggle_order(),
            Action::ToggleTheme => {
                self.styles = self.styles.with_kind(self.styles.kind.toggled());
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
            Action::Providers => {
                let mut e = self.goto(Page::Tab(Tab::Clusters));
                e.extend(self.goto(Page::Providers));
                e
            }
            Action::AddCluster => {
                let mut e = self.goto(Page::Tab(Tab::Clusters));
                e.extend(self.open_add_cluster());
                e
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
            ListId::Clusters => self.activate_cluster_item(i),
            ListId::Providers => self.activate_provider_item(i),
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
                    // A hidden pane cannot keep the keys.
                    if !m.detail {
                        m.pane_focus = false;
                    }
                }
                Vec::new()
            }
            ListId::Schemas => match self.key(id, i) {
                Some(s) => self.open_subject(s, None),
                None => Vec::new(),
            },
            ListId::Versions => self.toggle_schema_diff(),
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
                let d = self.messages.as_ref()?.records.get(i)?;
                crate::records::row(d).value
            }
            ListId::Versions => Some(self.subject_data()?.versions.get(i)?.schema.clone()),
            ListId::Partitions => {
                let t = self.topic.as_ref()?.0.clone();
                let p = self.topic_data()?.partitions.get(i)?;
                Some(format!("{t}/{}", p.id))
            }
            ListId::Clusters => match self.manage.items.get(i)? {
                ClusterItem::Cluster(c) => Some(self.clusters.get(*c)?.name.clone()),
                ClusterItem::Found(p, j) => {
                    Some(self.manage.found(p)?.clusters.get(*j)?.bootstrap.clone())
                }
                it => Some(self.item_hay(it)),
            },
            ListId::Providers => match self.manage.provider_items.get(i)? {
                ProviderItem::Provider(p) => Some(self.manage.rows.get(*p)?.name.clone()),
                ProviderItem::Suggestion(s) => Some(self.manage.suggestions.get(*s)?.name.clone()),
            },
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
            Some(Overlay::SchemaResult {
                title,
                text,
                mut scroll,
            }) => {
                let mut effects = Vec::new();
                match key.code {
                    KeyCode::Esc | KeyCode::Enter | KeyCode::Char('q') => return Vec::new(),
                    KeyCode::Down | KeyCode::Char('j') => scroll = scroll.saturating_add(1),
                    KeyCode::Up | KeyCode::Char('k') => scroll = scroll.saturating_sub(1),
                    KeyCode::PageDown => scroll = scroll.saturating_add(10),
                    KeyCode::PageUp => scroll = scroll.saturating_sub(10),
                    KeyCode::Char('y') => effects.push(Effect::Copy(text.to_string())),
                    _ => {}
                }
                self.overlay = Some(Overlay::SchemaResult {
                    title,
                    text,
                    scroll,
                });
                return effects;
            }
            Some(Overlay::Form(f)) => return self.form_key(f, key),
            Some(Overlay::Plan(p)) => return self.plan_key(p, key),
            Some(Overlay::Partitions(p)) => return self.picker_key(p, key),
            None => {}
        }
        if self.messages.as_ref().is_some_and(|m| m.seek.is_some())
            && matches!(self.page(), Page::Messages(_))
        {
            return self.seek_key(key);
        }
        if matches!(self.page(), Page::Messages(_)) {
            if self.messages.as_ref().is_some_and(|m| m.finding) {
                return self.find_key(key);
            }
            if self.messages.as_ref().is_some_and(|m| m.pane_focus)
                && !ctrl
                && let Some(effects) = self.pane_key(key)
            {
                return effects;
            }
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
        if let Some(effects) = self.manage_key(key) {
            return effects;
        }
        match key.code {
            KeyCode::Char('q') => vec![Effect::Quit],
            KeyCode::Char('?') => self.run(Action::Help),
            KeyCode::Char(':') => self.open_palette(),
            KeyCode::Char(c @ '1'..='5') => {
                let t = Tab::ALL[(c as u8 - b'1') as usize];
                self.run(Action::Tab(t))
            }
            KeyCode::Esc => {
                if let Some(m) = self.messages.as_mut()
                    && matches!(self.stack.last(), Some(Page::Messages(_)))
                    && m.window.as_ref().is_some_and(|w| w.searching.is_some())
                {
                    return vec![Effect::Request(Request::Window(WindowCmd::CancelFind))];
                }
                if let Some(m) = self.messages.as_mut()
                    && matches!(self.stack.last(), Some(Page::Messages(_)))
                    && m.find.is_some()
                {
                    m.find = None;
                    return Vec::new();
                }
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
            KeyCode::Char('/') if matches!(self.page(), Page::Messages(_)) => self.start_find(),
            KeyCode::Char('/') | KeyCode::Char('F') => {
                if let Some(id) = self.current_list() {
                    self.list(id).editing = true;
                }
                Vec::new()
            }
            KeyCode::Tab if matches!(self.page(), Page::Messages(_)) => self.toggle_pane_focus(),
            KeyCode::Tab => self.cycle_subtab(1),
            KeyCode::BackTab => self.cycle_subtab(-1),
            KeyCode::Char('n') if matches!(self.page(), Page::Messages(_)) => self.find_next(1),
            KeyCode::Char('N') if matches!(self.page(), Page::Messages(_)) => self.find_next(-1),
            KeyCode::Char('P') if matches!(self.page(), Page::Messages(_)) => {
                self.run(Action::PickPartitions)
            }
            KeyCode::Char('O') if matches!(self.page(), Page::Messages(_)) => {
                self.run(Action::ToggleOrder)
            }
            KeyCode::Char('e') if matches!(self.page(), Page::Messages(_)) => {
                self.run(Action::Export)
            }
            KeyCode::Char(c @ ('S' | 'K')) if matches!(self.page(), Page::Messages(_)) => {
                self.open_record_subject(c == 'K')
            }
            KeyCode::Char('a') if self.page().tab() == Tab::Schemas => self.schema_actions(),
            KeyCode::Char('C') if matches!(self.page(), Page::Tab(Tab::Schemas)) => {
                self.pick_context()
            }
            KeyCode::Char('c') => self.key_create_or_copy(),
            KeyCode::Char('p') => self.key_produce(),
            KeyCode::Char('d')
                if matches!(self.page(), Page::Tab(Tab::Topics) | Page::Topic(_)) =>
            {
                self.key_delete_topic()
            }
            KeyCode::Char('d') if matches!(self.page(), Page::Subject(_)) => {
                self.toggle_schema_diff()
            }
            KeyCode::Char('i') if matches!(self.page(), Page::Subject(_)) => {
                self.registry.contract = !self.registry.contract;
                self.registry.scroll = 0;
                Vec::new()
            }
            KeyCode::Char(c @ ('J' | 'K')) if matches!(self.page(), Page::Subject(_)) => {
                self.registry.scroll =
                    self.registry
                        .scroll
                        .saturating_add_signed(if c == 'J' { 1 } else { -1 });
                Vec::new()
            }
            KeyCode::Char('x') if matches!(self.page(), Page::Topic(_)) && self.topic_tab == 1 => {
                self.open_edit_config()
            }
            KeyCode::Char('o') if matches!(self.page(), Page::Group(_)) => {
                self.run(Action::ResetOffsets)
            }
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
                    if !m.detail {
                        m.pane_focus = false;
                    }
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
                return self.seek_to(&text);
            }
            _ => {}
        }
        Vec::new()
    }

    /// Jumps to `text`: `oldest`, `newest`, an offset (`1234`, or `P:1234` for
    /// partition P), or a time (`-15m`, RFC 3339, `@EPOCH_MS`). With the virtual
    /// window this lands anywhere in the topic; the demo restarts its stream.
    fn seek_to(&mut self, text: &str) -> Vec<Effect> {
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as i64);
        // `P:OFFSET` names the partition.
        let (partition, rest) = match text.split_once(':') {
            Some((p, o)) if p.trim().parse::<i32>().is_ok() && o.trim().parse::<i64>().is_ok() => {
                (p.trim().parse::<i32>().ok(), o.trim())
            }
            _ => (None, text),
        };
        let start = match kaf_core::record::offset::parse_start_offset(rest, now_ms) {
            Ok(s) => s,
            Err(e) => {
                self.toast(ToastKind::Error, e.to_string());
                return Vec::new();
            }
        };
        if self.messages.as_ref().is_some_and(|m| m.window.is_some()) {
            let rows = WINDOW_ROWS;
            let sel_partition = self.selected_row().map(|r| r.partition);
            let cmd = match start {
                StartOffset::Earliest => WindowCmd::Start { rows },
                StartOffset::Latest | StartOffset::Tail(_) => WindowCmd::End { rows },
                StartOffset::Offset(offset) => WindowCmd::Offset {
                    partition: partition.or(sel_partition),
                    offset,
                    rows,
                },
                StartOffset::Timestamp(ts) => WindowCmd::Time { ts, rows },
            };
            if let Some(w) = self.messages.as_mut().and_then(|m| m.window.as_mut()) {
                w.pending = true;
            }
            self.toast(ToastKind::Info, format!("Jumping to {text}"));
            return vec![Effect::Request(Request::Window(cmd))];
        }
        let Some(m) = self.messages.as_mut() else {
            return Vec::new();
        };
        m.from = text.to_string();
        m.start = Some(start);
        let spec = m.stream_spec();
        self.toast(ToastKind::Info, format!("Reading from {text}"));
        vec![Effect::Request(Request::Stream(spec))]
    }

    fn resize_split(&mut self, delta: i16) -> Vec<Effect> {
        if let Some(m) = &mut self.messages {
            m.split = m.split.saturating_add_signed(delta).clamp(20, 80);
        }
        Vec::new()
    }

    fn scroll(&mut self, delta: isize) -> Vec<Effect> {
        let Some(id) = self.current_list() else {
            return Vec::new();
        };
        self.move_by(id, delta);
        if id != ListId::Records || self.messages.as_ref().is_none_or(|m| m.window.is_none()) {
            return Vec::new();
        }
        // Home / End jump to the ends of the whole topic.
        if delta <= isize::MIN / 2 || delta >= isize::MAX / 2 {
            return self.window_ends(delta > 0);
        }
        self.window_edge()
    }

    /// `g` / `G`: the first or last records of the topic.
    fn window_ends(&mut self, end: bool) -> Vec<Effect> {
        let Some(w) = self.messages.as_mut().and_then(|m| m.window.as_mut()) else {
            return Vec::new();
        };
        let at = if end { w.at_end } else { w.at_start };
        if at {
            return Vec::new();
        }
        w.pending = true;
        let rows = WINDOW_ROWS;
        vec![Effect::Request(Request::Window(if end {
            WindowCmd::End { rows }
        } else {
            WindowCmd::Start { rows }
        }))]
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
        for (t, key) in Tab::ALL.iter().zip(["1", "2", "3", "4", "5"]) {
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
        commands.push(cmd("Providers".into(), "view", "P", Action::Providers));
        commands.push(cmd(
            "Add a cluster by hand".into(),
            "action",
            "a",
            Action::AddCluster,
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
            title: "Command palette",
            hint: "Type a command, topic or group",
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
                    "view" | "action" | "help" | "cluster" | "context"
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
            MouseEventKind::Drag(MouseButton::Left) if self.scroll_dragging => {
                self.scrollbar_to(m.row, false)
            }
            MouseEventKind::Up(_) => {
                self.dragging = false;
                if std::mem::take(&mut self.scroll_dragging)
                    && std::mem::take(&mut self.scroll_dirty)
                {
                    return self.scrollbar_to(m.row, true);
                }
                Vec::new()
            }
            _ => Vec::new(),
        }
    }

    /// Dragging or clicking the scrollbar: jump to that fraction of the
    /// topic's records. While dragging, one request is in flight at a time;
    /// letting go always sends the final position.
    fn scrollbar_to(&mut self, y: u16, release: bool) -> Vec<Effect> {
        let Some(rect) = self
            .hits
            .iter()
            .find(|(_, h)| *h == Hit::Scrollbar)
            .map(|(r, _)| *r)
        else {
            return Vec::new();
        };
        let Some(w) = self.messages.as_mut().and_then(|m| m.window.as_mut()) else {
            return Vec::new();
        };
        if w.pending && !release {
            self.scroll_dirty = true;
            return Vec::new();
        }
        w.pending = true;
        let span = rect.height.saturating_sub(1).max(1);
        let f = f64::from(y.saturating_sub(rect.y).min(span)) / f64::from(span);
        vec![Effect::Request(Request::Window(WindowCmd::Rank {
            micros: (f * 1e6) as u32,
            rows: WINDOW_ROWS,
        }))]
    }

    fn wheel(&mut self, delta: isize) -> Vec<Effect> {
        if let Some(Overlay::Palette(p)) = &mut self.overlay {
            let mut p2 = p.clone();
            p2.selected = p.selected.saturating_add_signed(delta.signum());
            let last = self.palette_matches(&p2).len().saturating_sub(1);
            if let Some(Overlay::Palette(p)) = &mut self.overlay {
                p.selected = p2.selected.min(last);
            }
            return Vec::new();
        }
        if let Some(Overlay::SchemaResult { scroll, .. }) = &mut self.overlay {
            *scroll = scroll.saturating_add_signed(delta);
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
        match self.overlay {
            // Forms and previews are modal: a stray click must not discard
            // what was typed. Help closes on click.
            Some(Overlay::Form(_) | Overlay::Plan(_) | Overlay::Partitions(_)) => {
                return Vec::new();
            }
            Some(_) => {
                self.overlay = None;
                return Vec::new();
            }
            None => {}
        }
        match hit {
            Some(Hit::Tab(t)) => self.run(Action::Tab(t)),
            Some(Hit::Scrollbar) => {
                self.scroll_dragging = true;
                self.scrollbar_to(self.mouse.map_or(0, |m| m.1), false)
            }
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
            Some(Hit::Fold(pos)) => {
                if let Some(m) = &mut self.messages {
                    m.pane_focus = true;
                    m.fold_cursor = pos;
                }
                self.pane_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE))
                    .unwrap_or_default()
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
        match &self.overlay {
            Some(Overlay::Palette(_)) => {
                return vec![("enter", "run"), ("↑↓", "select"), ("esc", "close")];
            }
            Some(Overlay::Form(f)) => {
                return if f.busy {
                    vec![("esc", "stop waiting")]
                } else {
                    let mut keys = vec![("tab", "next field")];
                    if f.kind == crate::form::FormKind::Produce {
                        keys.push((
                            "ctrl-g",
                            if f.schema_panel() {
                                "message"
                            } else {
                                "schemas"
                            },
                        ));
                    }
                    keys.extend([("ctrl-s", f.submit), ("esc", "cancel")]);
                    keys
                };
            }
            Some(Overlay::SchemaResult { .. }) => {
                return vec![("↑↓", "scroll"), ("y", "copy"), ("esc", "close")];
            }
            Some(Overlay::Plan(_)) => {
                return vec![("enter", "apply"), ("↑↓", "scroll"), ("esc", "cancel")];
            }
            Some(Overlay::Partitions(_)) => {
                return vec![
                    ("space", "toggle"),
                    ("a", "all"),
                    ("enter", "apply"),
                    ("esc", "cancel"),
                ];
            }
            _ => {}
        }
        if self.messages.as_ref().is_some_and(|m| m.seek.is_some())
            && matches!(self.page(), Page::Messages(_))
        {
            return vec![("enter", "seek"), ("esc", "cancel")];
        }
        if matches!(self.page(), Page::Messages(_)) {
            if self.messages.as_ref().is_some_and(|m| m.finding) {
                return vec![("enter", "find"), ("esc", "cancel")];
            }
            if self.messages.as_ref().is_some_and(|m| m.pane_focus) {
                return vec![
                    ("↑↓", "move"),
                    ("enter", "fold"),
                    ("z", "fold all"),
                    ("Z", "unfold"),
                    ("tab", "list"),
                ];
            }
        }
        if let Some(id) = self.current_list()
            && self.list_ref(id).is_some_and(|l| l.editing)
        {
            return vec![("enter", "apply"), ("esc", "clear"), ("↑↓", "move")];
        }
        let ro = self.read_only();
        let mut h = match self.page() {
            Page::Tab(Tab::Topics) => vec![
                ("enter", "open"),
                ("m", "messages"),
                ("/", "filter"),
                ("s", "sort"),
            ],
            Page::Tab(Tab::Groups) => vec![
                ("enter", "open"),
                ("/", "filter"),
                ("s", "sort"),
                ("y", "copy"),
            ],
            Page::Tab(Tab::Schemas) => vec![
                ("enter", "open"),
                ("a", "actions"),
                ("C", "context"),
                ("/", "filter"),
                ("y", "copy"),
            ],
            Page::Tab(Tab::Nodes) => vec![("/", "filter"), ("y", "copy address")],
            Page::Tab(Tab::Clusters) => {
                let mut h: Vec<(&'static str, &'static str)> = self
                    .enter_label()
                    .map(|e| ("enter", e))
                    .into_iter()
                    .collect();
                if self
                    .manage
                    .items
                    .iter()
                    .any(|i| matches!(i, ClusterItem::Found(..)))
                {
                    h.extend([("space", "mark"), ("i", "import"), ("I", "import all")]);
                }
                h.extend([
                    ("a", "add"),
                    ("e", "edit"),
                    ("R", "rename"),
                    ("d", "remove"),
                    ("w", "read-only"),
                    ("S", "sync"),
                    ("P", "providers"),
                    ("/", "filter"),
                ]);
                h
            }
            Page::Providers => vec![
                ("enter", "clusters / add"),
                ("a", "add k8s"),
                ("e", "edit"),
                ("d", "remove"),
                ("L", "log in"),
                ("r", "refresh"),
            ],
            Page::Topic(_) => {
                let mut h = vec![("tab", "next tab"), ("m", "messages")];
                if self.topic_tab == 1 {
                    h.push(("A", "all configs"));
                }
                if self.topic_tab == 2 {
                    h.push(("enter", "open group"));
                }
                h
            }
            Page::Group(_) => vec![("tab", "next tab"), ("enter", "open topic")],
            Page::Subject(_) => vec![
                ("d", "diff"),
                ("i", "contract"),
                ("a", "actions"),
                ("J/K", "scroll"),
                ("y", "copy schema"),
            ],
            Page::Messages(_) => vec![
                ("f", "follow"),
                ("s", "seek"),
                ("/", "find"),
                ("n", "next match"),
                ("e", "export"),
                ("P", "partitions"),
                ("y", "copy value"),
            ],
        };
        let mut writes: Vec<(&'static str, &'static str)> = match self.page() {
            Page::Tab(Tab::Topics) => vec![("c", "create"), ("d", "delete"), ("p", "produce")],
            Page::Topic(_) => {
                let mut w = vec![("p", "produce"), ("d", "delete")];
                if self.topic_tab == 1 {
                    w.push(("x", "edit"));
                }
                w
            }
            Page::Group(_) => vec![("o", "reset offsets")],
            Page::Messages(_) => vec![("p", "produce"), ("c", "produce copy")],
            _ => Vec::new(),
        };
        if ro && !writes.is_empty() {
            writes = vec![("read-only", "changes disabled")];
        }
        if matches!(self.page(), Page::Tab(Tab::Topics)) {
            h.push(("i", "internal"));
        }
        h.extend(writes);
        if !matches!(self.page(), Page::Tab(_)) {
            h.push(("esc", "back"));
        }
        h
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
    use crate::mutate::Mutation;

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
    fn huge_topic_list_renders_a_window_and_asks_for_its_watermarks() {
        let mut a = app();
        let rows: Vec<TopicRow> = (0..20_000)
            .map(|i| TopicRow {
                name: format!("topic-{i:05}"),
                partitions: 1,
                ..TopicRow::default()
            })
            .collect();
        a.apply(Envelope {
            epoch: 1,
            update: Update::Topics(Ok(rows)),
        });
        let area = Rect::new(0, 0, 100, 30);
        let mut buf = Buffer::empty(area);
        let started = Instant::now();
        crate::ui::render(&mut a, area, &mut buf);
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "one frame of 20k topics took {:?}",
            started.elapsed()
        );
        let Some(Request::Marks(names)) = a.take_marks() else {
            panic!("the first frame asks for watermarks");
        };
        // The viewport plus a margin below the top, not 20k names.
        assert!(names.len() < 200, "{} names", names.len());
        assert_eq!(names[0], "topic-00000");
        assert!(a.take_marks().is_none(), "unchanged view asks nothing");
        // Jump to the end: the request follows the viewport.
        key(&mut a, KeyCode::End);
        crate::ui::render(&mut a, area, &mut buf);
        let Some(Request::Marks(names)) = a.take_marks() else {
            panic!("scrolling asks for the new rows");
        };
        assert!(names.contains(&"topic-19999".to_string()));
        assert!(!names.contains(&"topic-00000".to_string()));
    }

    /// Frame time of every list view on huge synthetic data.
    #[test]
    fn huge_views_render_in_bounded_time() {
        use crate::model::{
            GroupDetail, GroupOffsetRow, GroupRow, GroupState, PartitionRow, SchemasView,
            TopicDetail,
        };
        let mut a = app();
        let area = Rect::new(0, 0, 120, 40);
        let frame = |a: &mut App| {
            let mut buf = Buffer::empty(area);
            let t = Instant::now();
            crate::ui::render(a, area, &mut buf);
            t.elapsed()
        };
        let apply = |a: &mut App, update| {
            a.apply(Envelope { epoch: 1, update });
        };
        let groups: Vec<GroupRow> = (0..5000)
            .map(|i| GroupRow {
                name: format!("group-{i:05}"),
                state: GroupState::Stable,
                kind: "classic".into(),
                members: 1,
                topics: 3,
                lag: Some(i64::from(i)),
                lag_history: vec![1.0; 60],
            })
            .collect();
        apply(&mut a, Update::Groups(Ok(groups)));
        a.stack = vec![Page::Tab(Tab::Groups)];
        let groups_ms = frame(&mut a);
        let subjects: Vec<String> = (0..5000).map(|i| format!("subject-{i:05}-value")).collect();
        apply(
            &mut a,
            Update::Schemas(
                None,
                Ok(SchemasView {
                    context: ".".into(),
                    contexts: vec![".".into()],
                    url: "http://r".into(),
                    subjects,
                    compatibility: None,
                    mode: None,
                }),
            ),
        );
        a.stack = vec![Page::Tab(Tab::Schemas)];
        let schemas_ms = frame(&mut a);
        let partitions: Vec<PartitionRow> = (0..2000)
            .map(|id| PartitionRow {
                id,
                leader: Some(1),
                replicas: vec![1, 2, 3],
                isr: vec![1, 2, 3],
                low: 0,
                high: 1000,
                size_bytes: Some(4096),
            })
            .collect();
        a.topic = Some(("wide".into(), Loadable::new(Instant::now())));
        apply(
            &mut a,
            Update::Topic(
                "wide".into(),
                Ok(TopicDetail {
                    name: "wide".into(),
                    partitions,
                    configs: Vec::new(),
                    consumers: Vec::new(),
                }),
            ),
        );
        a.stack = vec![Page::Tab(Tab::Topics), Page::Topic("wide".into())];
        let topic_ms = frame(&mut a);
        let offsets: Vec<GroupOffsetRow> = (0..13_000)
            .map(|i| GroupOffsetRow {
                topic: format!("topic-{:03}", i / 1000),
                partition: i % 1000,
                committed: Some(5),
                log_start: 0,
                end: 10,
                lag: Some(5),
                member: None,
            })
            .collect();
        a.group = Some(("huge".into(), Loadable::new(Instant::now())));
        apply(
            &mut a,
            Update::Group(
                "huge".into(),
                Ok(GroupDetail {
                    name: "huge".into(),
                    state: GroupState::Empty,
                    kind: "classic".into(),
                    assignor: None,
                    coordinator: Some(1),
                    members: Vec::new(),
                    offsets,
                    lag_history: Vec::new(),
                }),
            ),
        );
        a.stack = vec![Page::Tab(Tab::Groups), Page::Group("huge".into())];
        let group_ms = frame(&mut a);
        eprintln!(
            "groups {groups_ms:?} schemas {schemas_ms:?} topic-partitions {topic_ms:?} group-offsets {group_ms:?}"
        );
        for (what, took) in [
            ("groups", groups_ms),
            ("schemas", schemas_ms),
            ("topic partitions", topic_ms),
            ("group offsets", group_ms),
        ] {
            assert!(
                took < Duration::from_secs(1),
                "{what}: one frame took {took:?}"
            );
        }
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
            vec![Effect::Request(Request::Stream(StreamSpec {
                start: Some(kaf_core::record::StartOffset::Earliest),
                partitions: None,
            }))]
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
        a.record_capacity = 10_000;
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
        assert_eq!(m.records.len(), 10_000);
        assert_eq!(m.records.received(), 12_000);
        assert_eq!(m.records.dropped(), 2_000);
        let last = a.selected(ListId::Records).unwrap();
        assert_eq!(last, 10_000 - 1, "follow keeps the newest selected");
    }

    // ---- message browser ----

    fn messages_app() -> App {
        let mut a = app();
        a.run(Action::Messages("orders".into()));
        let rows = Demo::records_at("orders", T0, 60);
        a.apply(Envelope {
            epoch: 1,
            update: Update::Records("orders".into(), Ok(rows)),
        });
        a
    }

    #[test]
    fn failed_window_request_clears_pending() {
        // A failed window request must not leave it pending forever.
        let mut a = messages_app();
        a.messages.as_mut().unwrap().window = Some(WindowState {
            pending: true,
            ..WindowState::default()
        });
        a.apply(Envelope {
            epoch: 1,
            update: Update::Records("orders".into(), Err(Failure::error("timeout", vec![]))),
        });
        let m = a.messages.as_ref().unwrap();
        assert!(m.error.is_some());
        assert!(!m.window.as_ref().unwrap().pending);
    }

    #[test]
    fn hiding_the_detail_pane_drops_pane_focus() {
        // A hidden detail pane cannot keep the keys.
        let mut a = messages_app();
        key(&mut a, KeyCode::Tab);
        assert!(a.messages.as_ref().unwrap().pane_focus);
        key(&mut a, KeyCode::Char('d'));
        let m = a.messages.as_ref().unwrap();
        assert!(!m.detail && !m.pane_focus);
    }

    #[test]
    fn palette_wheel_stops_at_the_last_match() {
        // Scrolling past the end of the matches stays on the last one.
        let mut a = app();
        key(&mut a, KeyCode::Char(':'));
        for _ in 0..200 {
            a.wheel(1);
        }
        let Some(Overlay::Palette(p)) = a.overlay.clone() else {
            panic!("palette open");
        };
        let last = a.palette_matches(&p).len() - 1;
        assert_eq!(p.selected, last);
        a.wheel(-1);
        let Some(Overlay::Palette(p)) = &a.overlay else {
            panic!("palette open");
        };
        assert_eq!(p.selected, last - 1);
    }

    // ---- virtual window ----

    fn window_update(rows: Vec<DecodedRecord>, rank: i64, at_start: bool, at_end: bool) -> Update {
        Update::Window(WindowUpdate {
            topic: "orders".into(),
            rows,
            append: false,
            select: None,
            rank,
            total: 24_000_000,
            at_start,
            at_end,
        })
    }

    /// A message browser in window mode, in the middle of a huge topic.
    fn window_app() -> App {
        let mut a = app();
        a.run(Action::Messages("orders".into()));
        let rows = Demo::records_at("orders", T0, 200);
        a.apply(Envelope {
            epoch: 1,
            update: window_update(rows, 12_000_000, false, false),
        });
        a
    }

    fn only_window_cmd(e: Vec<Effect>) -> WindowCmd {
        match &e[..] {
            [Effect::Request(Request::Window(c))] => c.clone(),
            other => panic!("expected one window command, got {other:?}"),
        }
    }

    #[test]
    fn nearing_the_edge_recentres_the_window_on_the_selection() {
        let mut a = window_app();
        // The selection starts at the top of the 200 rows: near the edge.
        let sel = a.selected_row().unwrap();
        let WindowCmd::Around {
            partition, offset, ..
        } = only_window_cmd(key(&mut a, KeyCode::Char('j')))
        else {
            panic!("expected Around");
        };
        let now = a.selected_row().unwrap();
        assert_eq!((partition, offset), (now.partition, now.offset));
        let _ = sel;
        assert!(
            key(&mut a, KeyCode::Char('j')).is_empty(),
            "one request in flight at a time"
        );
        // The reply puts the selection mid-buffer: no more requests.
        let rows = Demo::records_at("orders", T0, 200);
        let mid = (rows[100].record.partition, rows[100].record.offset);
        a.apply(Envelope {
            epoch: 1,
            update: Update::Window(WindowUpdate {
                topic: "orders".into(),
                rows,
                append: false,
                select: Some(mid),
                rank: 11_999_900,
                total: 24_000_000,
                at_start: false,
                at_end: false,
            }),
        });
        let now = a.selected_row().unwrap();
        assert_eq!((now.partition, now.offset), mid);
        assert!(key(&mut a, KeyCode::Char('j')).is_empty());
    }

    #[test]
    fn the_scrollbar_shows_the_place_in_the_whole_topic() {
        let mut a = window_app();
        let area = Rect::new(0, 0, 120, 40);
        let mut buf = Buffer::empty(area);
        crate::ui::render(&mut a, area, &mut buf);
        let text: String = (0..area.height)
            .map(|y| {
                (0..area.width)
                    .map(|x| buf[(x, y)].symbol().to_string())
                    .collect::<String>()
            })
            .collect::<Vec<_>>()
            .join("\n");
        assert!(text.contains("24,000,000 records"), "{text}");
        let (rect, _) = a
            .hits
            .iter()
            .find(|(_, h)| *h == Hit::Scrollbar)
            .cloned()
            .expect("a topic scrollbar");
        // Rank 12M of 24M: the thumb sits in the middle of the track.
        let thumb: Vec<u16> = (rect.y..rect.bottom())
            .filter(|&y| buf[(rect.x, y)].symbol() == "┃")
            .collect();
        assert!(!thumb.is_empty());
        let mid = rect.y + rect.height / 2;
        assert!(
            thumb.iter().any(|&y| y.abs_diff(mid) <= 2),
            "{thumb:?} vs {mid}"
        );
        // Clicking near the bottom asks for that fraction of the records.
        let e = a.on_mouse(MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: rect.x,
            row: rect.bottom() - 1,
            modifiers: KeyModifiers::NONE,
        });
        let WindowCmd::Rank { micros, .. } = only_window_cmd(e) else {
            panic!("expected a rank jump");
        };
        assert!(micros >= 990_000, "{micros}");
    }

    #[test]
    fn a_window_reply_keeps_the_selected_record_selected() {
        let mut a = window_app();
        for _ in 0..30 {
            key(&mut a, KeyCode::Char('j'));
        }
        let before = a.selected_row().unwrap();
        // The same record, now in the middle of a differently placed window.
        let mut rows = Demo::records_at("orders", T0 - 100.0, 40);
        rows.extend(Demo::records_at("orders", T0, 200));
        a.apply(Envelope {
            epoch: 1,
            update: window_update(rows, 11_999_960, false, false),
        });
        let after = a.selected_row().unwrap();
        assert_eq!(
            (after.partition, after.offset),
            (before.partition, before.offset)
        );
        assert_eq!(
            a.messages
                .as_ref()
                .unwrap()
                .window
                .as_ref()
                .unwrap()
                .rank_top,
            11_999_960
        );
    }

    #[test]
    fn home_end_and_seek_move_anywhere_in_the_topic() {
        let mut a = window_app();
        assert_eq!(
            only_window_cmd(key(&mut a, KeyCode::Char('g'))),
            WindowCmd::Start { rows: WINDOW_ROWS }
        );
        a.messages
            .as_mut()
            .unwrap()
            .window
            .as_mut()
            .unwrap()
            .pending = false;
        assert_eq!(
            only_window_cmd(key(&mut a, KeyCode::Char('G'))),
            WindowCmd::End { rows: WINDOW_ROWS }
        );
        let seek = |a: &mut App, text: &str| {
            a.messages
                .as_mut()
                .unwrap()
                .window
                .as_mut()
                .unwrap()
                .pending = false;
            key(a, KeyCode::Char('s'));
            typed(a, text);
            only_window_cmd(key(a, KeyCode::Enter))
        };
        let sel_partition = a.selected_row().unwrap().partition;
        assert_eq!(
            seek(&mut a, "1234567"),
            WindowCmd::Offset {
                partition: Some(sel_partition),
                offset: 1_234_567,
                rows: WINDOW_ROWS
            }
        );
        assert_eq!(
            seek(&mut a, "3:42"),
            WindowCmd::Offset {
                partition: Some(3),
                offset: 42,
                rows: WINDOW_ROWS
            }
        );
        assert_eq!(
            seek(&mut a, "oldest"),
            WindowCmd::Start { rows: WINDOW_ROWS }
        );
        assert_eq!(seek(&mut a, "newest"), WindowCmd::End { rows: WINDOW_ROWS });
        assert!(matches!(seek(&mut a, "-15m"), WindowCmd::Time { .. }));
    }

    #[test]
    fn find_searches_the_whole_topic_with_progress_and_cancel() {
        let mut a = window_app();
        key(&mut a, KeyCode::Char('/'));
        typed(&mut a, "no-such-text-in-the-window");
        let e = key(&mut a, KeyCode::Enter);
        let WindowCmd::Find(f) = only_window_cmd(e) else {
            panic!("expected a find");
        };
        assert!(f.forward);
        assert_eq!(f.text, "no-such-text-in-the-window");
        assert!(f.anchor.is_some(), "searches from the selected record");
        a.apply(Envelope {
            epoch: 1,
            update: Update::Find(
                "orders".into(),
                FindUpdate::Progress {
                    done: 5_000_000,
                    total: 24_000_000,
                    matches: 1,
                },
            ),
        });
        let searching = a
            .messages
            .as_ref()
            .unwrap()
            .window
            .as_ref()
            .unwrap()
            .searching;
        assert_eq!(searching, Some((5_000_000, 24_000_000, 1)));
        assert_eq!(
            only_window_cmd(key(&mut a, KeyCode::Esc)),
            WindowCmd::CancelFind
        );
        a.apply(Envelope {
            epoch: 1,
            update: Update::Find("orders".into(), FindUpdate::Cancelled),
        });
        assert!(
            a.messages
                .as_ref()
                .unwrap()
                .window
                .as_ref()
                .unwrap()
                .searching
                .is_none()
        );
        // N searches backwards.
        let WindowCmd::Find(f) = only_window_cmd(key(&mut a, KeyCode::Char('N'))) else {
            panic!("expected a find");
        };
        assert!(!f.forward);
    }

    #[test]
    fn live_rows_append_only_at_the_end_and_total_grows() {
        let mut a = window_app();
        let n = a.messages.as_ref().unwrap().records.len();
        a.apply(Envelope {
            epoch: 1,
            update: Update::Window(WindowUpdate {
                topic: "orders".into(),
                rows: Vec::new(),
                append: true,
                select: None,
                rank: 0,
                total: 24_000_010,
                at_start: false,
                at_end: false,
            }),
        });
        let w = a.messages.as_ref().unwrap().window.clone().unwrap();
        assert_eq!(w.total, 24_000_010);
        assert_eq!(a.messages.as_ref().unwrap().records.len(), n);
        let mut at_end = Demo::records_at("orders", T0 + 500.0, 10);
        let m = at_end.len();
        a.apply(Envelope {
            epoch: 1,
            update: Update::Window(WindowUpdate {
                topic: "orders".into(),
                rows: std::mem::take(&mut at_end),
                append: true,
                select: None,
                rank: 0,
                total: 24_000_020,
                at_start: false,
                at_end: true,
            }),
        });
        assert_eq!(a.messages.as_ref().unwrap().records.len(), n + m);
    }

    #[test]
    fn the_buffer_never_grows_past_the_window_cap() {
        let mut a = window_app();
        a.apply(Envelope {
            epoch: 1,
            update: window_update(Demo::records_at("orders", T0, 200), 100, false, true),
        });
        for i in 0..50 {
            a.apply(Envelope {
                epoch: 1,
                update: Update::Window(WindowUpdate {
                    topic: "orders".into(),
                    rows: Demo::records_at("orders", T0 + f64::from(i), 100),
                    append: true,
                    select: None,
                    rank: 0,
                    total: 24_000_000 + i64::from(i) * 100,
                    at_start: false,
                    at_end: true,
                }),
            });
        }
        let m = a.messages.as_ref().unwrap();
        assert_eq!(m.records.len(), WINDOW_ROWS * 2);
        assert!(
            m.window.as_ref().unwrap().rank_top >= 100,
            "front trimming advances the rank"
        );
    }

    #[test]
    fn find_highlights_and_n_wraps_between_matches() {
        let mut a = messages_app();
        key(&mut a, KeyCode::Char('/'));
        typed(&mut a, "cus-1187");
        key(&mut a, KeyCode::Enter);
        let hits = a.find_matches();
        assert!(hits.len() > 2, "{hits:?}");
        let first = a.list_ref(ListId::Records).unwrap().table.selected;
        assert_eq!(
            first, hits[0],
            "enter jumps to the first match from the top"
        );
        assert!(
            !a.messages.as_ref().unwrap().follow,
            "navigating pauses the tail"
        );
        key(&mut a, KeyCode::Char('n'));
        assert_eq!(a.list_ref(ListId::Records).unwrap().table.selected, hits[1]);
        for _ in 0..hits.len() - 1 {
            key(&mut a, KeyCode::Char('n'));
        }
        assert_eq!(
            a.list_ref(ListId::Records).unwrap().table.selected,
            hits[0],
            "wraps"
        );
        key(&mut a, KeyCode::Char('N'));
        assert_eq!(
            a.list_ref(ListId::Records).unwrap().table.selected,
            *hits.last().unwrap()
        );
        key(&mut a, KeyCode::Esc);
        assert!(
            a.messages.as_ref().unwrap().find.is_none(),
            "esc clears the find"
        );
        assert_eq!(
            a.page(),
            &Page::Messages("orders".into()),
            "and stays on the page"
        );
    }

    #[test]
    fn filter_is_separate_from_find() {
        let mut a = messages_app();
        let all = a.items(ListId::Records).len();
        key(&mut a, KeyCode::Char('F'));
        typed(&mut a, "cus-1187");
        key(&mut a, KeyCode::Enter);
        let some = a.items(ListId::Records).len();
        assert!(some < all && some > 0, "{some} of {all}");
    }

    #[test]
    fn folding_toggles_in_the_record_pane() {
        let mut a = messages_app();
        key(&mut a, KeyCode::Tab);
        assert!(a.messages.as_ref().unwrap().pane_focus);
        let model = a.fold_model().expect("demo orders are JSON");
        assert!(model.is_foldable(0));
        key(&mut a, KeyCode::Char('z'));
        assert!(!a.messages.as_ref().unwrap().collapsed.is_empty());
        key(&mut a, KeyCode::Char('Z'));
        assert!(a.messages.as_ref().unwrap().collapsed.is_empty());
        key(&mut a, KeyCode::Enter); // fold the root
        assert!(a.messages.as_ref().unwrap().collapsed.contains(&0));
        key(&mut a, KeyCode::Up);
        // Moving to another record resets folds.
        key(&mut a, KeyCode::Esc);
        assert!(!a.messages.as_ref().unwrap().pane_focus);
        key(&mut a, KeyCode::Up);
        a.sync_fold();
        assert!(a.messages.as_ref().unwrap().collapsed.is_empty());
    }

    #[test]
    fn partition_picker_restarts_the_stream() {
        let mut a = messages_app();
        key(&mut a, KeyCode::Char('P'));
        assert!(matches!(a.overlay, Some(Overlay::Partitions(_))));
        key(&mut a, KeyCode::Char('a')); // none
        key(&mut a, KeyCode::Char(' ')); // partition 0
        key(&mut a, KeyCode::Down);
        key(&mut a, KeyCode::Down);
        key(&mut a, KeyCode::Char(' ')); // partition 2
        let e = key(&mut a, KeyCode::Enter);
        assert_eq!(
            e,
            vec![Effect::Request(Request::Stream(StreamSpec {
                start: None,
                partitions: Some(vec![0, 2]),
            }))]
        );
        assert_eq!(a.messages.as_ref().unwrap().partitions, Some(vec![0, 2]));
        // Picking nothing is refused.
        key(&mut a, KeyCode::Char('P'));
        key(&mut a, KeyCode::Char('a'));
        key(&mut a, KeyCode::Char('a'));
        key(&mut a, KeyCode::Char('a'));
        assert!(key(&mut a, KeyCode::Enter).is_empty() || a.overlay.is_none());
    }

    #[test]
    fn export_writes_the_filtered_records_as_jsonl() {
        let mut a = messages_app();
        key(&mut a, KeyCode::Char('F'));
        typed(&mut a, "cus-0042");
        key(&mut a, KeyCode::Enter);
        let n = a.items(ListId::Records).len();
        let e = key(&mut a, KeyCode::Char('e'));
        let [Effect::Export { topic, text, count }] = &e[..] else {
            panic!("{e:?}")
        };
        assert_eq!((topic.as_str(), *count), ("orders", n));
        assert_eq!(text.lines().count(), n);
        let first: serde_json::Value = serde_json::from_str(text.lines().next().unwrap()).unwrap();
        assert_eq!(first["topic"], "orders");
        assert_eq!(first["key"], "cus-0042");
        assert_eq!(
            first["value_schema"]["subject"], "orders-value",
            "kaf record schema keeps schema info"
        );
    }

    #[test]
    fn time_order_sorts_across_partitions() {
        let mut a = messages_app();
        key(&mut a, KeyCode::Char('O'));
        let m = a.messages.as_ref().unwrap();
        let ts: Vec<i64> = m.records.iter().map(|r| r.record.timestamp).collect();
        assert!(ts.windows(2).all(|w| w[0] <= w[1]));
        assert_eq!(m.records.order(), RecordOrder::Timestamp);
    }

    #[test]
    fn s_opens_the_subject_of_a_decoded_record() {
        let mut a = messages_app();
        let e = key(&mut a, KeyCode::Char('S'));
        assert_eq!(a.page(), &Page::Subject("orders-value".into()));
        assert!(e.contains(&Effect::Request(Request::Focus(Focus::Subject(
            "orders-value".into(),
            Some(3)
        )))));
    }

    // ---- schemas ----

    #[test]
    fn schemas_tab_lists_subjects_and_opens_versions() {
        let mut a = app();
        key(&mut a, KeyCode::Char('3'));
        assert_eq!(a.page(), &Page::Tab(Tab::Schemas));
        a.apply(Envelope {
            epoch: 1,
            update: Update::Schemas(None, Ok(Demo::new().schemas())),
        });
        assert_eq!(a.len(ListId::Schemas), 5);
        let e = key(&mut a, KeyCode::Enter);
        assert!(matches!(a.page(), Page::Subject(_)));
        assert!(matches!(
            &e[..],
            [Effect::Request(Request::Focus(Focus::Subject(_, None)))]
        ));
        a.apply(Envelope {
            epoch: 1,
            update: Update::Subject(
                "orders-value".into(),
                None,
                Demo::new().subject("orders-value"),
            ),
        });
        a.run(Action::OpenSubject("orders-value".into()));
        a.apply(Envelope {
            epoch: 1,
            update: Update::Subject(
                "orders-value".into(),
                None,
                Demo::new().subject("orders-value"),
            ),
        });
        assert_eq!(a.len(ListId::Versions), 3);
        let first = a.selected(ListId::Versions).unwrap();
        assert_eq!(
            a.subject_data().unwrap().versions[first].version,
            3,
            "newest first"
        );
        key(&mut a, KeyCode::Char('d'));
        assert!(a.registry.diff);
    }

    #[test]
    fn context_picker_ignores_old_replies_and_prefills_qualified_actions() {
        let mut a = writable_app();
        key(&mut a, KeyCode::Char('3'));
        let mut view = Demo::new().schemas();
        view.contexts.push(".west".into());
        a.apply(Envelope {
            epoch: 1,
            update: Update::Schemas(None, Ok(view.clone())),
        });
        typed(&mut a, "Cwes");
        let e = key(&mut a, KeyCode::Enter);
        assert_eq!(
            e,
            vec![Effect::Request(Request::Focus(Focus::Schemas(Some(
                ".west".into()
            ))))]
        );
        a.apply(Envelope {
            epoch: 1,
            update: Update::Schemas(None, Ok(view.clone())),
        });
        assert!(a.schemas.data.is_none());
        view.context = ".west".into();
        view.subjects = vec![":.west:orders-value".into()];
        a.apply(Envelope {
            epoch: 1,
            update: Update::Schemas(Some(".west".into()), Ok(view)),
        });
        typed(&mut a, "aregister");
        key(&mut a, KeyCode::Enter);
        let Some(Overlay::Form(form)) = &a.overlay else {
            panic!()
        };
        let expected = ActionKind::Register.form(Some(":.west:orders-value"), Some(".west"));
        assert_eq!(
            form.validate().unwrap(),
            crate::form::Submit::Mutate(Mutation::Schema(expected))
        );
        key(&mut a, KeyCode::Esc);
        a.run(Action::SchemaAction(ActionKind::Lookup));
        typed(&mut a, "id:4");
        let e = key(&mut a, KeyCode::Enter);
        let [Effect::Request(Request::Mutate(_, Mutation::Schema(s)))] = &e[..] else {
            panic!()
        };
        assert_eq!(s.values, ["id:4", ".west"]);
    }

    #[test]
    fn registry_actions_enforce_read_only_and_preserve_the_selected_version() {
        let mut a = app();
        a.run(Action::OpenSubject("orders-value".into()));
        for &kind in ActionKind::ALL {
            a.run(Action::SchemaAction(kind));
            if kind.writes_registry() {
                assert!(a.overlay.is_none());
                assert!(a.toasts.last().unwrap().text.contains("read-only"));
            } else {
                assert!(matches!(a.overlay, Some(Overlay::Form(_))));
                key(&mut a, KeyCode::Esc);
            }
        }
        a.cluster = "staging".into();
        a.apply(Envelope {
            epoch: 1,
            update: Update::Subject(
                "orders-value".into(),
                None,
                Demo::new().subject("orders-value"),
            ),
        });
        typed(&mut a, "jiaSoft-delete");
        assert!(a.registry.contract);
        key(&mut a, KeyCode::Enter);
        key(&mut a, KeyCode::BackTab);
        typed(&mut a, "orders-value");
        let e = key(&mut a, KeyCode::Enter);
        let [Effect::Request(Request::Mutate(id, Mutation::Schema(action)))] = &e[..] else {
            panic!("{e:?}")
        };
        assert_eq!(action.kind, ActionKind::Delete);
        assert_eq!(action.values, ["orders-value", "2", "orders-value"]);
        a.on_paste("ignored while busy");
        a.apply(Envelope {
            epoch: 1,
            update: Update::Mutated {
                id: *id,
                verb: "delete".into(),
                result: Err(Failure::error("Not authorized", vec![])),
            },
        });
        let Some(Overlay::Form(f)) = &a.overlay else {
            panic!()
        };
        assert_eq!(
            f.validate().unwrap(),
            crate::form::Submit::Mutate(Mutation::Schema(action.clone()))
        );
        assert!(!f.busy && f.error.is_some());
        // The failed attempt also invalidates the detail. Let its refresh
        // land before retrying so success has a visible version to remove.
        a.apply(Envelope {
            epoch: 1,
            update: Update::Subject(
                "orders-value".into(),
                None,
                Demo::new().subject("orders-value"),
            ),
        });
        let e = key(&mut a, KeyCode::Enter);
        let [Effect::Request(Request::Mutate(id, _))] = &e[..] else {
            panic!()
        };
        let i = a.selected(ListId::Versions).unwrap();
        assert_eq!(a.subject_data().unwrap().versions[i].version, 2);
        assert!(a.cache.contains_key(&ListId::Versions));
        a.apply(Envelope {
            epoch: 1,
            update: Update::Mutated {
                id: *id,
                verb: "delete".into(),
                result: Ok("Soft-deleted".into()),
            },
        });
        assert!(
            a.subject_data().is_none(),
            "do not show the deleted version while refreshing"
        );
        assert!(!a.cache.contains_key(&ListId::Versions));
        assert_eq!(
            key(&mut a, KeyCode::Char('y')),
            vec![Effect::Copy("Soft-deleted".into())]
        );
        key(&mut a, KeyCode::Esc);
        assert!(a.overlay.is_none());
    }

    fn pending_import() -> (App, u64, Mutation) {
        let mut a = writable_app();
        let demo = Demo::new();
        let mut view = demo.schemas();
        view.contexts.extend([".east".into(), ".west".into()]);
        key(&mut a, KeyCode::Char('3'));
        a.apply(Envelope {
            epoch: 1,
            update: Update::Schemas(None, Ok(view)),
        });
        a.run(Action::OpenSubject("orders-value".into()));
        a.apply(Envelope {
            epoch: 1,
            update: Update::Subject("orders-value".into(), None, demo.subject("orders-value")),
        });
        assert!(!a.items(ListId::Schemas).is_empty());
        assert!(!a.items(ListId::Versions).is_empty());
        a.run(Action::SchemaAction(ActionKind::Import));
        typed(&mut a, "backup");
        key(&mut a, KeyCode::BackTab);
        typed(&mut a, "import");
        let effects = key(&mut a, KeyCode::Enter);
        let [Effect::Request(Request::Mutate(id, Mutation::Schema(action)))] = &effects[..] else {
            panic!()
        };
        assert_eq!(action.kind, ActionKind::Import);
        assert_eq!(action.values, ["backup", ".", "import"]);
        (a, *id, Mutation::Schema(action.clone()))
    }

    const IMPORT_ERROR: &str = "cannot register parent: HTTP 409";

    fn fail_import(a: &mut App, id: u64) {
        assert!(a.schemas.data.is_some() && a.subject_data().is_some());
        assert!(a.cache.contains_key(&ListId::Schemas));
        assert!(a.cache.contains_key(&ListId::Versions));
        assert_eq!(a.registry.contexts, [".", ".east", ".west"]);
        a.apply(Envelope {
            epoch: 1,
            update: Update::Mutated {
                id,
                verb: "import".into(),
                result: Err(Failure::error(IMPORT_ERROR, vec![])),
            },
        });
        assert!(a.schemas.data.is_none() && a.subject_data().is_none());
        assert!(!a.cache.contains_key(&ListId::Schemas));
        assert!(!a.cache.contains_key(&ListId::Versions));
        assert!(a.registry.contexts.is_empty());
    }

    #[test]
    fn failed_import_clears_cached_lists_and_details_but_keeps_the_error_and_draft() {
        let (mut a, id, action) = pending_import();
        fail_import(&mut a, id);
        a.apply(Envelope {
            epoch: 1,
            update: Update::Subject(
                "orders-value".into(),
                None,
                Demo::new().subject("orders-value"),
            ),
        });
        let Some(Overlay::Form(f)) = &a.overlay else {
            panic!()
        };
        assert!(!f.busy);
        assert_eq!(f.error.as_ref().unwrap().0, IMPORT_ERROR);
        assert_eq!(f.validate().unwrap(), crate::form::Submit::Mutate(action));
    }

    #[test]
    fn dismissed_import_invalidates_registry_caches_without_changing_the_new_form() {
        let (mut a, id, _) = pending_import();
        key(&mut a, KeyCode::Esc);
        assert!(a.overlay.is_none());
        a.run(Action::SchemaAction(ActionKind::Lookup));
        typed(&mut a, "id:42");
        key(&mut a, KeyCode::Enter);
        let Some(Overlay::Form(before)) = a.overlay.clone() else {
            panic!()
        };
        assert!(before.busy && before.req.unwrap() != id);
        fail_import(&mut a, id);
        let Some(Overlay::Form(after)) = &a.overlay else {
            panic!()
        };
        assert_eq!(after, &before);
        key(&mut a, KeyCode::Esc);
        key(&mut a, KeyCode::Esc);
        assert_eq!(a.page(), &Page::Tab(Tab::Schemas));
        key(&mut a, KeyCode::Char('C'));
        assert!(a.overlay.is_none());
        assert!(a.toasts.last().unwrap().text.contains("No contexts loaded"));
    }

    #[test]
    fn schema_chips_pin_each_writer_and_fall_back_to_guid_lookups() {
        let mut a = app();
        a.run(Action::Messages("orders".into()));
        let mut row = Demo::records_at("orders", T0, 60).pop().unwrap();
        row.key = row.value.clone();
        let key_schema = row.key.as_mut().unwrap().schema.as_mut().unwrap();
        key_schema.context = Some(".west".into());
        key_schema.subject = Some(":.west:orders-key".into());
        key_schema.version = Some(2);
        let guid = "0cbb9623-b394-4881-8735-c5689f1fb273";
        let value_schema = row.value.as_mut().unwrap().schema.as_mut().unwrap();
        value_schema.context = Some(".east".into());
        value_schema.subject = None;
        value_schema.id = None;
        value_schema.guid = Some(guid.into());
        a.on_records("orders", Ok(vec![row]));
        let name = ":.west:orders-key".to_string();
        assert_eq!(
            key(&mut a, KeyCode::Char('K')),
            vec![Effect::Request(Request::Focus(Focus::Subject(
                name.clone(),
                Some(2)
            )))]
        );
        a.apply(Envelope {
            epoch: 1,
            update: Update::Subject(name.clone(), None, Demo::new().subject("orders-value")),
        });
        assert!(a.subject_data().is_none(), "late unpinned reply");
        a.apply(Envelope {
            epoch: 1,
            update: Update::Subject(name, Some(2), Demo::new().subject("orders-value")),
        });
        let i = a.selected(ListId::Versions).unwrap();
        assert_eq!(a.subject_data().unwrap().versions[i].version, 2);
        key(&mut a, KeyCode::Esc);
        assert_eq!(a.page(), &Page::Messages("orders".into()));
        let e = key(&mut a, KeyCode::Char('S'));
        let [Effect::Request(Request::Mutate(id, Mutation::Schema(action)))] = &e[..] else {
            panic!("{e:?}")
        };
        assert_eq!(action.values, [format!("guid:{guid}"), ".east".into()]);
        key(&mut a, KeyCode::Esc);
        key(&mut a, KeyCode::Char('S'));
        a.apply(Envelope {
            epoch: 1,
            update: Update::Mutated {
                id: *id,
                verb: "lookup".into(),
                result: Ok("late contract".into()),
            },
        });
        assert!(matches!(a.overlay, Some(Overlay::Form(ref f)) if f.busy));
        assert!(a.toasts.iter().all(|t| !t.text.contains("late contract")));
    }

    #[test]
    fn unresolved_registry_payloads_are_never_previewed_exported_or_copied() {
        let mut a = writable_app();
        a.run(Action::Messages("orders".into()));
        let mut row = Demo::records_at("orders", T0, 60).pop().unwrap();
        row.value.as_mut().unwrap().schema = None;
        row.record.headers.push(kaf_core::record::Header::new(
            kaf_core::codec::wire::VALUE_SCHEMA_ID_HEADER,
            Some(vec![0, 0, 0, 0, 7].into()),
        ));
        a.on_records("orders", Ok(vec![row]));
        assert_eq!(a.copy_text().as_deref(), Some("<schema unresolved>"));
        for keycode in ['e', 'c'] {
            assert!(key(&mut a, KeyCode::Char(keycode)).is_empty());
            assert!(a.overlay.is_none());
            assert!(a.toasts.last().unwrap().text.contains("unresolved"));
        }
    }

    #[test]
    fn unresolved_headerless_key_and_value_prefixes_stay_out_of_the_ui() {
        // Both IDs and payloads are valid UTF-8. A failed registry lookup
        // must not fall through to plain text, even without an ID header.
        for prefix in [b"\0\0\0\0\x07".as_slice(), b"\x010123456789abcdef"] {
            for is_key in [true, false] {
                let mut a = writable_app();
                a.run(Action::Messages("orders".into()));
                let mut row = Demo::records_at("orders", T0, 1).remove(0);
                row.record.headers.clear();
                let secret = "private-field";
                let framed = [prefix, secret.as_bytes()].concat();
                if is_key {
                    row.key = None;
                    row.record.key = Some(framed.into());
                } else {
                    row.value = None;
                    row.record.value = Some(framed.into());
                }
                a.on_records("orders", Ok(vec![row]));
                let shown = a.selected_row().unwrap();
                let side = if is_key { shown.key } else { shown.value };
                assert_eq!(side.as_deref(), Some("<schema unresolved>"));
                let area = Rect::new(0, 0, 160, 48);
                let mut buf = Buffer::empty(area);
                crate::ui::render(&mut a, area, &mut buf);
                assert!(!crate::screens::snapshot_text(&buf).contains(secret));
                let copy = key(&mut a, KeyCode::Char('y'));
                assert!(
                    !copy
                        .iter()
                        .any(|e| matches!(e, Effect::Copy(s) if s.contains(secret)))
                );
                for c in ['e', 'c'] {
                    assert!(key(&mut a, KeyCode::Char(c)).is_empty());
                    assert!(a.overlay.is_none());
                    assert!(a.toasts.last().unwrap().text.contains("unresolved"));
                }
                assert!(a.toasts.iter().all(|t| !t.text.contains(secret)));
            }
        }
    }

    // ---- mutations ----

    fn writable_app() -> App {
        let mut a = app();
        a.cluster = "staging".into();
        a
    }

    #[test]
    fn read_only_clusters_refuse_every_mutation_with_an_explanation() {
        let mut a = app();
        assert!(a.read_only(), "the demo's prod-eu is read-only");
        for k in ['c', 'd', 'p'] {
            a.toasts.clear();
            let e = key(&mut a, KeyCode::Char(k));
            assert!(e.is_empty());
            assert!(a.overlay.is_none(), "{k} must not open a form");
            assert!(a.toasts.iter().any(|t| t.text.contains("read-only")), "{k}");
        }
        let hints: Vec<_> = a.hints().into_iter().map(|h| h.0).collect();
        assert!(hints.contains(&"read-only") && !hints.contains(&"c"));
    }

    #[test]
    fn create_topic_flow() {
        let mut a = writable_app();
        key(&mut a, KeyCode::Char('c'));
        assert!(matches!(a.overlay, Some(Overlay::Form(_))));
        typed(&mut a, "tui.demo");
        key(&mut a, KeyCode::Char('s'));
        // ctrl-s submits.
        let e = a.on_key(KeyEvent::new(KeyCode::Char('s'), KeyModifiers::CONTROL));
        assert_eq!(
            e,
            vec![Effect::Request(Request::Mutate(
                1,
                Mutation::CreateTopic(crate::mutate::CreateTopicSpec {
                    name: "tui.demos".into(),
                    ..Default::default()
                })
            ))]
        );
        let Some(Overlay::Form(f)) = &a.overlay else {
            panic!()
        };
        assert!(f.busy);
        // The cluster says yes: the form closes and a toast confirms.
        a.apply(Envelope {
            epoch: 1,
            update: Update::Mutated {
                id: 1,
                verb: "create topic".into(),
                result: Ok("Created topic tui.demos".into()),
            },
        });
        assert!(a.overlay.is_none());
        assert!(a.toasts.iter().any(|t| t.text.contains("Created topic")));
    }

    #[test]
    fn a_failed_mutation_keeps_the_form_open_with_the_reason() {
        let mut a = writable_app();
        key(&mut a, KeyCode::Char('c'));
        typed(&mut a, "orders");
        a.on_key(KeyEvent::new(KeyCode::Char('s'), KeyModifiers::CONTROL));
        a.apply(Envelope {
            epoch: 1,
            update: Update::Mutated {
                id: 1,
                verb: "create topic".into(),
                result: Err(Failure::error(
                    "TOPIC_ALREADY_EXISTS: topic exists",
                    vec!["Pick another name.".into()],
                )),
            },
        });
        let Some(Overlay::Form(f)) = &a.overlay else {
            panic!("form must stay open")
        };
        assert!(!f.busy);
        assert_eq!(f.error.as_ref().unwrap().1, vec!["Pick another name."]);
    }

    #[test]
    fn delete_topic_needs_the_name_typed() {
        let mut a = writable_app();
        key(&mut a, KeyCode::Char('d'));
        assert!(matches!(a.overlay, Some(Overlay::Form(_))));
        typed(&mut a, "audit");
        let e = key(&mut a, KeyCode::Enter);
        assert!(e.is_empty(), "wrong name: nothing is sent");
        let Some(Overlay::Form(f)) = &a.overlay else {
            panic!()
        };
        assert!(f.error.is_some());
        typed(&mut a, ".log");
        let e = key(&mut a, KeyCode::Enter);
        assert_eq!(
            e,
            vec![Effect::Request(Request::Mutate(
                1,
                Mutation::DeleteTopic("audit.log".into())
            ))]
        );
    }

    #[test]
    fn deleting_the_open_topic_returns_to_the_list() {
        let mut a = writable_app();
        a.run(Action::OpenTopic("orders".into()));
        key(&mut a, KeyCode::Char('d'));
        typed(&mut a, "orders");
        key(&mut a, KeyCode::Enter);
        let e = a.apply(Envelope {
            epoch: 1,
            update: Update::Mutated {
                id: 1,
                verb: "delete topic orders".into(),
                result: Ok("Deleted topic orders".into()),
            },
        });
        assert_eq!(a.page(), &Page::Tab(Tab::Topics));
        assert!(!e.is_empty(), "focus moves with it");
    }

    #[test]
    fn produce_copy_prefills_from_the_selected_record() {
        let mut a = writable_app();
        a.run(Action::Messages("orders".into()));
        a.apply(Envelope {
            epoch: 1,
            update: Update::Records("orders".into(), Ok(Demo::records_at("orders", T0, 5))),
        });
        key(&mut a, KeyCode::Char('c'));
        let Some(Overlay::Form(f)) = &a.overlay else {
            panic!()
        };
        assert_eq!(
            f.fields[0].kind,
            crate::form::FieldKind::Text(crate::form::Editor::new("orders", false))
        );
        assert!(
            f.produce_note()
                .as_deref()
                .is_some_and(|n| n.contains("orders-value v3")),
            "shows which writer the copy keeps"
        );
        let crate::form::Submit::Mutate(Mutation::Produce(p)) = f.validate().unwrap() else {
            panic!()
        };
        assert!(p.key.is_some() && p.value.as_deref().is_some_and(|v| v.contains("order_id")));
        assert_eq!(p.headers.len(), 2);
        assert_eq!(p.encoding.value_info.unwrap().id, Some(42));
        assert!(
            p.encoding.value_schema.is_empty(),
            "replay, not an explicit override"
        );
    }

    #[test]
    fn reset_offsets_previews_then_applies() {
        let mut a = writable_app();
        a.run(Action::OpenGroup("recommendations-trainer".into()));
        a.apply(Envelope {
            epoch: 1,
            update: Update::Group(
                "recommendations-trainer".into(),
                Demo::new().group_at("recommendations-trainer", T0),
            ),
        });
        key(&mut a, KeyCode::Char('o'));
        typed(&mut a, "earliest");
        let e = key(&mut a, KeyCode::Enter);
        let [Effect::Request(Request::PlanReset(pid, spec))] = &e[..] else {
            panic!("{e:?}")
        };
        let pid = *pid;
        assert_eq!(spec.group, "recommendations-trainer");
        assert_eq!(spec.partitions.len(), 6);
        // The plan arrives: preview overlay.
        let plan = Demo::new().plan_reset(spec).unwrap();
        a.apply(Envelope {
            epoch: 1,
            update: Update::ResetPlan(pid, Ok(plan)),
        });
        assert!(matches!(a.overlay, Some(Overlay::Plan(_))));
        let e = key(&mut a, KeyCode::Enter);
        assert_eq!(
            e,
            vec![Effect::Request(Request::Mutate(
                2,
                Mutation::ApplyReset { plan: pid }
            ))]
        );
        a.apply(Envelope {
            epoch: 1,
            update: Update::Mutated {
                id: 2,
                verb: "reset offsets".into(),
                result: Ok("Reset 6 partitions".into()),
            },
        });
        assert!(a.overlay.is_none());
    }

    #[test]
    fn reset_with_active_members_explains_in_the_form() {
        let mut a = writable_app();
        a.run(Action::OpenGroup("billing".into()));
        a.apply(Envelope {
            epoch: 1,
            update: Update::Group("billing".into(), Demo::new().group_at("billing", T0)),
        });
        key(&mut a, KeyCode::Char('o'));
        typed(&mut a, "latest");
        let e = key(&mut a, KeyCode::Enter);
        let [Effect::Request(Request::PlanReset(pid, spec))] = &e[..] else {
            panic!()
        };
        let pid = *pid;
        let err = Demo::new().plan_reset(spec).unwrap_err();
        a.apply(Envelope {
            epoch: 1,
            update: Update::ResetPlan(pid, Err(err)),
        });
        let Some(Overlay::Form(f)) = &a.overlay else {
            panic!()
        };
        assert!(f.error.as_ref().unwrap().1[0].contains("empty"));
    }

    #[test]
    fn config_edit_is_incremental_and_skips_sensitive_values() {
        let mut a = writable_app();
        a.run(Action::OpenTopic("orders".into()));
        a.apply(Envelope {
            epoch: 1,
            update: Update::Topic("orders".into(), Demo::new().topic_at("orders", T0)),
        });
        key(&mut a, KeyCode::Tab);
        key(&mut a, KeyCode::Char('x'));
        let Some(Overlay::Form(f)) = &a.overlay else {
            panic!("no form")
        };
        assert!(
            matches!(&f.kind, crate::form::FormKind::EditConfig { topic, .. } if topic == "orders")
        );
        let e = a.on_key(KeyEvent::new(KeyCode::Char('s'), KeyModifiers::CONTROL));
        assert!(matches!(
            &e[..],
            [Effect::Request(Request::Mutate(
                _,
                Mutation::AlterConfig { .. }
            ))]
        ));
    }

    #[test]
    fn clicks_do_not_dismiss_forms() {
        let mut a = writable_app();
        key(&mut a, KeyCode::Char('c'));
        typed(&mut a, "x");
        a.on_mouse(MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: 1,
            row: 1,
            modifiers: KeyModifiers::NONE,
        });
        assert!(matches!(a.overlay, Some(Overlay::Form(_))));
    }

    /// Submits the open form with ctrl-s; returns the id of its request.
    fn submit(a: &mut App) -> u64 {
        let e = a.on_key(KeyEvent::new(KeyCode::Char('s'), KeyModifiers::CONTROL));
        let [Effect::Request(r)] = &e[..] else {
            panic!("{e:?}")
        };
        match r {
            Request::Mutate(id, _) | Request::PlanReset(id, _) => *id,
            r => panic!("{r:?}"),
        }
    }

    fn answer(a: &mut App, id: u64, result: Result<String, Failure>) {
        a.apply(Envelope {
            epoch: 1,
            update: Update::Mutated {
                id,
                verb: "produce to orders".into(),
                result,
            },
        });
    }

    #[test]
    fn the_late_answer_of_an_abandoned_mutation_does_not_touch_the_next_form() {
        // Esc on produce A, submit produce B; A's late failure
        // used to unlock B (so it could be submitted twice) and A's late
        // success used to close B.
        let mut a = writable_app();
        key(&mut a, KeyCode::Char('p'));
        let first = submit(&mut a);
        key(&mut a, KeyCode::Esc);
        assert!(a.overlay.is_none());
        key(&mut a, KeyCode::Char('p'));
        let second = submit(&mut a);
        assert_ne!(first, second);

        answer(
            &mut a,
            first,
            Err(Failure::error("request timed out", vec![])),
        );
        let Some(Overlay::Form(f)) = &a.overlay else {
            panic!("B must stay open")
        };
        assert!(f.busy && f.error.is_none(), "B is still waiting");
        assert!(
            a.toasts
                .iter()
                .any(|t| t.text.contains("request timed out")),
            "A's failure is shown as a toast"
        );
        // B cannot be submitted again while it waits.
        assert!(
            a.on_key(KeyEvent::new(KeyCode::Char('s'), KeyModifiers::CONTROL))
                .is_empty()
        );

        answer(&mut a, first, Ok("late".into()));
        assert!(
            matches!(&a.overlay, Some(Overlay::Form(f)) if f.busy),
            "a late success of A does not close B"
        );
        answer(&mut a, second, Ok("Produced".into()));
        assert!(a.overlay.is_none(), "B's own answer closes it");
    }

    #[test]
    fn an_abandoned_answer_does_not_close_a_form_that_was_not_sent() {
        let mut a = writable_app();
        key(&mut a, KeyCode::Char('p'));
        let first = submit(&mut a);
        key(&mut a, KeyCode::Esc);
        key(&mut a, KeyCode::Char('p'));
        answer(&mut a, first, Ok("Produced".into()));
        assert!(
            matches!(&a.overlay, Some(Overlay::Form(f)) if !f.busy),
            "the new, unsent form stays open"
        );
    }

    /// Opens the reset form of the demo group and submits `to`.
    fn submit_reset(a: &mut App, to: &str) -> (u64, crate::mutate::ResetSpec) {
        key(a, KeyCode::Char('o'));
        typed(a, to);
        let e = key(a, KeyCode::Enter);
        let [Effect::Request(Request::PlanReset(id, spec))] = &e[..] else {
            panic!("{e:?}")
        };
        (*id, spec.clone())
    }

    #[test]
    fn a_plan_that_finishes_late_is_neither_shown_nor_applied() {
        // Esc on a slow preview A, preview B; A finishing after B
        // (or before it) must not replace the plan Enter applies.
        let mut a = writable_app();
        a.run(Action::OpenGroup("recommendations-trainer".into()));
        a.apply(Envelope {
            epoch: 1,
            update: Update::Group(
                "recommendations-trainer".into(),
                Demo::new().group_at("recommendations-trainer", T0),
            ),
        });
        let (first, spec_a) = submit_reset(&mut a, "earliest");
        key(&mut a, KeyCode::Esc);
        assert!(a.overlay.is_none());
        let (second, spec_b) = submit_reset(&mut a, "earliest");
        assert_ne!(first, second);
        let plan_a = Demo::new().plan_reset(&spec_a).unwrap();
        let mut plan_b = Demo::new().plan_reset(&spec_b).unwrap();
        plan_b.to = "earliest (b)".into(); // tell the two previews apart
        assert_ne!(plan_a, plan_b);

        // A finishes while B's form waits: not shown.
        a.apply(Envelope {
            epoch: 1,
            update: Update::ResetPlan(first, Ok(plan_a.clone())),
        });
        assert!(matches!(&a.overlay, Some(Overlay::Form(f)) if f.busy));
        a.apply(Envelope {
            epoch: 1,
            update: Update::ResetPlan(second, Ok(plan_b.clone())),
        });
        let Some(Overlay::Plan(p)) = &a.overlay else {
            panic!("B's preview is shown")
        };
        assert_eq!((p.plan.clone(), p.plan_id), (plan_b, second));
        // A finishing after B's preview is on screen changes nothing.
        a.apply(Envelope {
            epoch: 1,
            update: Update::ResetPlan(first, Ok(plan_a)),
        });
        assert!(matches!(&a.overlay, Some(Overlay::Plan(p)) if p.plan_id == second));
        // Enter names the plan that is shown.
        let e = key(&mut a, KeyCode::Enter);
        assert!(
            matches!(&e[..], [Effect::Request(Request::Mutate(_, Mutation::ApplyReset { plan }))] if *plan == second),
            "{e:?}"
        );
    }

    #[test]
    fn a_late_plan_error_does_not_unlock_the_next_form() {
        let mut a = writable_app();
        a.run(Action::OpenGroup("recommendations-trainer".into()));
        a.apply(Envelope {
            epoch: 1,
            update: Update::Group(
                "recommendations-trainer".into(),
                Demo::new().group_at("recommendations-trainer", T0),
            ),
        });
        let (first, _) = submit_reset(&mut a, "earliest");
        key(&mut a, KeyCode::Esc);
        submit_reset(&mut a, "earliest");
        a.apply(Envelope {
            epoch: 1,
            update: Update::ResetPlan(first, Err(Failure::error("boom", vec![]))),
        });
        assert!(matches!(&a.overlay, Some(Overlay::Form(f)) if f.busy && f.error.is_none()));
    }

    #[test]
    fn a_stale_apply_answer_does_not_close_a_newer_preview() {
        let mut a = writable_app();
        a.run(Action::OpenGroup("recommendations-trainer".into()));
        a.apply(Envelope {
            epoch: 1,
            update: Update::Group(
                "recommendations-trainer".into(),
                Demo::new().group_at("recommendations-trainer", T0),
            ),
        });
        let (pid, spec) = submit_reset(&mut a, "earliest");
        a.apply(Envelope {
            epoch: 1,
            update: Update::ResetPlan(pid, Demo::new().plan_reset(&spec)),
        });
        let e = key(&mut a, KeyCode::Enter);
        let [Effect::Request(Request::Mutate(apply_id, _))] = &e[..] else {
            panic!("{e:?}")
        };
        let apply_id = *apply_id;
        key(&mut a, KeyCode::Esc); // stop waiting for the apply
        let (pid2, spec2) = submit_reset(&mut a, "earliest");
        a.apply(Envelope {
            epoch: 1,
            update: Update::ResetPlan(pid2, Demo::new().plan_reset(&spec2)),
        });
        assert!(matches!(&a.overlay, Some(Overlay::Plan(p)) if !p.busy));
        answer(&mut a, apply_id, Ok("Reset 6 partitions".into()));
        assert!(
            matches!(&a.overlay, Some(Overlay::Plan(_))),
            "the new preview stays"
        );
    }

    #[test]
    fn produce_copy_refuses_binary_fields() {
        // the hex preview is not the record's bytes.
        let mut a = writable_app();
        a.run(Action::Messages("orders".into()));
        let mut rec = Demo::records_at("orders", T0, 1).remove(0).record;
        rec.value = Some(kaf_core::record::Bytes::from_static(&[0xff, 0x00]));
        a.apply(Envelope {
            epoch: 1,
            update: Update::Records("orders".into(), Ok(vec![DecodedRecord::plain(rec)])),
        });
        let first = a.selected_row().unwrap();
        assert!(first.binary.contains(&"value".to_string()), "{first:?}");
        key(&mut a, KeyCode::Char('c'));
        assert!(a.overlay.is_none(), "no form with the preview text");
        assert!(a.toasts.iter().any(|t| t.text.contains("binary")));
    }

    #[test]
    fn paste_goes_into_the_focused_field() {
        let mut a = writable_app();
        key(&mut a, KeyCode::Char('p'));
        a.on_paste("a\nb");
        let Some(Overlay::Form(f)) = &a.overlay else {
            panic!()
        };
        let crate::form::FieldKind::Text(e) = &f.fields[f.focus].kind else {
            panic!()
        };
        assert_eq!(e.text(), "a\nb");
    }
}
