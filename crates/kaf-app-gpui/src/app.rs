//! The app's single window: cluster sidebar, topic list, message browser,
//! detail pane, command palette.

use std::cell::RefCell;
use std::collections::HashSet;
use std::ops::Range;
use std::rc::Rc;
use std::time::{Duration, Instant};

use gpui::{
    Animation, AnimationExt, AnyElement, App, BoxShadow, ClickEvent, ClipboardItem, Context, Div,
    Entity, FocusHandle, Focusable, FontFeatures, FontWeight, HighlightStyle, Hsla, KeyBinding,
    MouseButton, Role, ScrollEvent, ScrollStrategy, SharedString, StyledText, Subscription, Task,
    Toggled, UniformListScrollHandle, Window, actions, canvas, div, ease_out_quint, point,
    prelude::*, pulsating_between, px, uniform_list,
};

mod clusters;
mod dropdown;
mod editor;
mod groups;
mod produce;
mod read;
mod registry;
mod schemas;
mod widgets;

use crate::assets::{Icon, icon};
use crate::input::{InputEvent, TextInput};
use crate::json::{self, Tok};
use crate::model::*;
use crate::source::{
    Backend, ClusterEntry, Cmd, Env, Msg, ReadRange, ReadSpec, Start, Status, StopReason, TopicRow,
};
use crate::store::{ChipLabel, Filter, Store, Term, fuzzy, human_bytes, human_count};
use crate::theme::{MONO_FONT, Mode, PILL_TINT, Theme, UI_FONT, size};
use clusters::{Manage, Notice};
use groups::{GroupDetailState, GroupsState};
use schemas::{SchemasState, SubjectState};

actions!(
    kaf,
    [
        Up,
        Down,
        PageUp,
        PageDown,
        First,
        Last,
        Confirm,
        Back,
        FocusFilter,
        EditRead,
        PrevPill,
        NextPill,
        ToggleLive,
        TogglePalette,
        ToggleTheme,
        CopyValue,
        Quit,
        ToggleDetail,
        GoTopics,
        GoGroups,
        GoSchemas,
        ResetOffsets,
        DeleteCommittedOffsets,
        DeleteGroupAction,
        Refresh,
        OpenSchema,
        OpenKeySchema,
        NextChange,
        ProduceOrPrevious,
        ProduceCopy,
        EditorNext,
        EditorPrev,
        Submit,
        ToggleTombstone,
        ToggleEmptyKey,
        CyclePlacement,
        FocusSchemas,
        SchemaActions,
        CopyResult,
        CycleContext,
        ToggleContract,
        ToggleSchemaHistory,
        CycleSchemaMode,
        ToggleDiffBaseline,
        ToggleDiffLines,
        SchemaPageUp,
        SchemaPageDown,
        SchemaStart,
        SchemaEnd,
        PreviousReference,
        NextReference,
        FocusSidebar,
        SidebarMark,
        SidebarMenu,
        ImportMarked,
        ImportAll,
        AddCluster,
        Rediscover
    ]
);

pub fn bind_keys(cx: &mut App) {
    let app = Some("KafApp");
    let editor = Some("Editor");
    let browse = Some("Browse && !TextInput");
    let subject = Some("SchemaSubject && !TextInput");
    let sidebar = Some("Sidebar && !TextInput");
    cx.bind_keys([
        KeyBinding::new(crate::platform_key("secondary-0"), FocusSidebar, None),
        KeyBinding::new("space", SidebarMark, sidebar),
        KeyBinding::new("space", Confirm, Some("Dropdown")),
        KeyBinding::new("shift-f10", SidebarMenu, sidebar),
        KeyBinding::new("i", ImportMarked, sidebar),
        KeyBinding::new("shift-i", ImportAll, sidebar),
        KeyBinding::new("a", AddCluster, sidebar),
        KeyBinding::new("r", Rediscover, sidebar),
        KeyBinding::new("up", Up, app),
        KeyBinding::new("down", Down, app),
        KeyBinding::new("pageup", PageUp, app),
        KeyBinding::new("pagedown", PageDown, app),
        KeyBinding::new("enter", Confirm, app),
        KeyBinding::new("escape", Back, app),
        KeyBinding::new(crate::platform_key("secondary-k"), TogglePalette, None),
        KeyBinding::new(
            crate::platform_key("secondary-shift-p"),
            TogglePalette,
            None,
        ),
        KeyBinding::new(crate::platform_key("secondary-shift-l"), ToggleTheme, None),
        KeyBinding::new(crate::platform_key("secondary-q"), Quit, None),
        KeyBinding::new(crate::platform_key("secondary-1"), GoTopics, None),
        KeyBinding::new(crate::platform_key("secondary-2"), GoGroups, None),
        KeyBinding::new(crate::platform_key("secondary-3"), GoSchemas, None),
        KeyBinding::new("o", ResetOffsets, browse),
        KeyBinding::new("shift-d", DeleteCommittedOffsets, browse),
        KeyBinding::new("d", DeleteGroupAction, browse),
        KeyBinding::new("r", Refresh, browse),
        KeyBinding::new("s", OpenSchema, browse),
        KeyBinding::new("n", NextChange, browse),
        KeyBinding::new("p", ProduceOrPrevious, browse),
        KeyBinding::new("c", ProduceCopy, browse),
        KeyBinding::new("shift-s", OpenSchema, browse),
        KeyBinding::new("shift-k", OpenKeySchema, browse),
        KeyBinding::new("a", SchemaActions, browse),
        KeyBinding::new("x", CycleContext, browse),
        KeyBinding::new("t", ToggleContract, subject),
        KeyBinding::new("h", ToggleSchemaHistory, subject),
        KeyBinding::new("m", CycleSchemaMode, subject),
        KeyBinding::new("b", ToggleDiffBaseline, subject),
        KeyBinding::new("v", ToggleDiffLines, subject),
        KeyBinding::new(
            crate::platform_key("secondary-c"),
            CopyResult,
            Some("RegistryResult"),
        ),
        KeyBinding::new("tab", EditorNext, editor),
        KeyBinding::new("shift-tab", EditorPrev, editor),
        KeyBinding::new(crate::platform_key("secondary-enter"), Submit, editor),
        KeyBinding::new("ctrl-t", ToggleTombstone, editor),
        KeyBinding::new("ctrl-e", ToggleEmptyKey, editor),
        KeyBinding::new("ctrl-i", CyclePlacement, editor),
        KeyBinding::new("ctrl-g", FocusSchemas, editor),
        KeyBinding::new("k", Up, browse),
        KeyBinding::new("j", Down, browse),
        KeyBinding::new("home", First, browse),
        KeyBinding::new("end", Last, browse),
        KeyBinding::new("g", First, browse),
        KeyBinding::new("shift-g", Last, browse),
        // On a subject, page through the text independently of the writer.
        KeyBinding::new("pageup", SchemaPageUp, subject),
        KeyBinding::new("pagedown", SchemaPageDown, subject),
        KeyBinding::new("home", SchemaStart, subject),
        KeyBinding::new("end", SchemaEnd, subject),
        KeyBinding::new("left", PreviousReference, subject),
        KeyBinding::new("right", NextReference, subject),
        KeyBinding::new("shift-pageup", PageUp, subject),
        KeyBinding::new("shift-pagedown", PageDown, subject),
        KeyBinding::new("/", FocusFilter, browse),
        KeyBinding::new("q", EditRead, browse),
        KeyBinding::new("alt-left", PrevPill, editor),
        KeyBinding::new("alt-right", NextPill, editor),
        KeyBinding::new("f", ToggleLive, browse),
        KeyBinding::new("y", CopyValue, browse),
        KeyBinding::new(crate::platform_key("secondary-c"), CopyValue, browse),
        KeyBinding::new("space", ToggleDetail, browse),
    ]);
}

impl gpui::Global for Theme {}

/// Longest an unattended benchmark waits for its data before failing.
const BENCH_START_TIMEOUT: Duration = Duration::from_secs(120);
const ROW_H: f32 = 28.0;
/// The message filter's syntax, as its placeholder.
const FILTER_HINT: &str = "text  k:key  v:value  v~regex  h:name=value  -v:exclude";
const TOPIC_ROW_H: f32 = 34.0;
const SIDEBAR_W: f32 = 248.0;
const DETAIL_W: f32 = 440.0;

fn tnum() -> FontFeatures {
    FontFeatures(std::sync::Arc::new(vec![
        ("tnum".into(), 1),
        ("cv11".into(), 1),
    ]))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Bench {
    None,
    Startup,
    Scroll,
    Tail,
}

/// Frame timing: interval between frames and CPU time from render to paint.
#[derive(Default)]
pub struct Perf {
    render_start: Option<Instant>,
    last_frame: Option<Instant>,
    pub intervals: Vec<f32>,
    pub cpu: Vec<f32>,
    recent_cpu: Vec<f32>,
    pub first_paint: Option<Duration>,
    pub recording: bool,
    /// Frames painted so far (tests assert that views render).
    pub frames: u64,
    /// Time spent building the element tree in render() (before layout and paint), ms.
    pub build: Vec<f32>,
    build_pending: f32,
}

impl Perf {
    fn begin(&mut self) {
        self.render_start = Some(Instant::now());
    }

    fn painted(&mut self, process_start: Instant) {
        let now = Instant::now();
        self.frames += 1;
        if self.first_paint.is_none() {
            self.first_paint = Some(process_start.elapsed());
        }
        if let Some(s) = self.render_start.take() {
            let cpu = (now - s).as_secs_f32() * 1000.0;
            self.recent_cpu.push(cpu);
            if self.recent_cpu.len() > 120 {
                self.recent_cpu.remove(0);
            }
            if self.recording {
                self.build.push(self.build_pending);
                self.cpu.push(cpu);
                if let Some(l) = self.last_frame {
                    self.intervals.push((now - l).as_secs_f32() * 1000.0);
                }
            }
        }
        self.last_frame = Some(now);
    }

    fn avg_cpu(&self) -> f32 {
        if self.recent_cpu.is_empty() {
            return 0.0;
        }
        self.recent_cpu.iter().sum::<f32>() / self.recent_cpu.len() as f32
    }
}

pub fn percentile(v: &[f32], p: f32) -> f32 {
    if v.is_empty() {
        return 0.0;
    }
    let mut s = v.to_vec();
    s.sort_by(|a, b| a.total_cmp(b));
    s[((s.len() - 1) as f32 * p).round() as usize]
}

pub fn rss_bytes() -> u64 {
    std::fs::read_to_string("/proc/self/statm")
        .ok()
        .and_then(|s| {
            s.split_whitespace()
                .nth(1)
                .and_then(|v| v.parse::<u64>().ok())
        })
        .map_or(0, |pages| pages * 4096)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum View {
    Topics,
    Messages,
    Groups,
    GroupDetail,
    Schemas,
    Subject,
}

/// Deferred navigation (needs a window): applied at the top of render().
enum Nav {
    Groups,
    Schemas,
    OpenGroup(String),
    OpenSubject(String, Option<i32>),
    Dialog,
}

/// Startup hooks for screenshots and tests (--view, --group, --subject, ...).
#[derive(Default, Clone)]
pub struct Initial {
    pub cluster: Option<String>,
    pub view: Option<String>,
    pub topic: Option<String>,
    pub group: Option<String>,
    pub subject: Option<(String, Option<i32>)>,
    pub dialog: Option<String>,
    pub reset_to: Option<String>,
    pub diff: Option<String>,
    pub palette: bool,
    pub theme: Option<Mode>,
}

struct RateMeter {
    window: Vec<(Instant, usize)>,
}

impl RateMeter {
    fn add(&mut self, n: usize) {
        let now = Instant::now();
        self.window.push((now, n));
        self.window
            .retain(|(t, _)| now - *t < Duration::from_secs(2));
    }

    fn rate(&self) -> f32 {
        let now = Instant::now();
        let n: usize = self
            .window
            .iter()
            .filter(|(t, _)| now - *t < Duration::from_secs(2))
            .map(|(_, n)| n)
            .sum();
        n as f32 / 2.0
    }
}

struct Detail {
    ix: usize,
    value: Option<serde_json::Value>,
    raw: String,
    folds: HashSet<u32>,
    lines: Vec<json::Line>,
    scroll: UniformListScrollHandle,
}

impl Detail {
    fn new(store: &Store, ix: usize) -> Option<Self> {
        let r = store.get(ix)?;
        let raw = r
            .value
            .map(|v| String::from_utf8_lossy(v).into_owned())
            .unwrap_or_default();
        let value: Option<serde_json::Value> = r.value.and_then(|v| serde_json::from_slice(v).ok());
        let folds = value
            .as_ref()
            .map(|v| json::default_folds(v, 3))
            .unwrap_or_default();
        let mut d = Self {
            ix,
            value,
            raw,
            folds,
            lines: Vec::new(),
            scroll: UniformListScrollHandle::new(),
        };
        d.rebuild();
        Some(d)
    }

    fn rebuild(&mut self) {
        self.lines = match &self.value {
            Some(v) => json::tree(v, &self.folds),
            None => self
                .raw
                .lines()
                .map(|l| json::Line {
                    depth: 0,
                    text: l.to_string(),
                    spans: Vec::new(),
                    fold: None,
                    summary: None,
                })
                .collect(),
        };
    }
}

impl Messages {
    /// Live tail is possible: a following read whose stream neither failed
    /// nor stopped.
    fn can_tail(&self) -> bool {
        self.read.follows() && self.error.is_none() && self.stopped.is_none()
    }

    /// The stream failed: keep the buffered records, show the error, never live.
    fn on_stream_error(&mut self, error: String) {
        self.error = Some(error);
        self.loaded = true;
        self.live = false;
    }

    /// The stream stopped without failing: same, with the reason as notice.
    fn on_stopped(&mut self, reason: StopReason) {
        self.stopped = Some(reason);
        self.loaded = true;
        self.live = false;
    }

    /// Unambiguous status of a dead stream, for the banner above the
    /// records; `None` while running.
    fn tail_notice(&self) -> Option<String> {
        if let Some(e) = &self.error {
            return Some(if !self.read.follows() {
                format!("Snapshot incomplete: {e}")
            } else {
                format!("Stream failed, tail stopped: {e}")
            });
        }
        Some(match self.stopped? {
            StopReason::Limit { records, bytes } => {
                let size = if bytes > 0 {
                    format!(" / {}", human_bytes(bytes as u64))
                } else {
                    String::new()
                };
                let status = if !self.read.follows() {
                    "snapshot incomplete"
                } else {
                    "tail stopped"
                };
                format!(
                    "Buffer limit reached ({} records{size}): {status}. Read fewer partitions or start later.",
                    human_count(records as u64)
                )
            }
            StopReason::Ended if !self.read.follows() => return None,
            StopReason::Ended => "Stream ended: tail stopped".to_string(),
        })
    }
}

/// A mutation answer waiting for a window to be applied.
struct PendingMutation {
    cluster: usize,
    kind: MutationKind,
    group: String,
    req: u64,
    result: Result<String, String>,
}

struct Messages {
    session: u64,
    topic: TopicRow,
    read: ReadSpec,
    /// Each partition's planned range, once the read resolved it.
    ranges: Vec<ReadRange>,
    /// The next offset per partition after the records received.
    next: std::collections::BTreeMap<i32, i64>,
    store: Store,
    filter: Filter,
    loaded: bool,
    error: Option<String>,
    /// The stream stopped without an error (limit reached, source ended).
    stopped: Option<StopReason>,
    sel: Option<usize>,
    scroll: UniformListScrollHandle,
    live: bool,
    follow: bool,
    unseen: usize,
    rate: RateMeter,
    detail: Option<Detail>,
    show_detail: bool,
    opened: Instant,
    load_time: Option<Duration>,
    /// Jumped here from a group partition: (partition, offset, group).
    focus: Option<(i32, i64, String)>,
    focus_done: bool,
    focus_scan: usize,
    /// The last record of the focus partition seen so far (the closest one
    /// before the wanted offset): what the jump selects when the stream ends
    /// without a record at or past the offset, e.g. a group with no lag.
    focus_best: Option<usize>,
}

impl Messages {
    /// Selects the record a jump from a group points at, as soon as it arrives.
    fn resolve_focus(&mut self) {
        let Some((p, o, _)) = self.focus.clone() else {
            return;
        };
        if self.focus_done {
            return;
        }
        let mut exact = false;
        while self.focus_scan < self.store.len() {
            let ix = self.focus_scan;
            self.focus_scan += 1;
            let Some(r) = self.store.get(ix) else { break };
            if r.meta.partition == p {
                self.focus_best = Some(ix);
                if r.meta.offset >= o {
                    exact = true;
                    break;
                }
            }
        }
        if let Some(ix) = self.focus_best
            && (exact || self.loaded)
        {
            self.focus_done = true;
            self.sel = Some(ix);
            self.detail = Detail::new(&self.store, ix);
            self.follow = false;
            if let Some(v) = self.store_to_visible(ix) {
                self.scroll.scroll_to_item(v, ScrollStrategy::Center);
            }
        } else if self.loaded {
            self.focus_done = true;
        }
    }

    /// Don't show the details of a filtered-out row, including when a seek
    /// preserves an active content filter and its matches arrive later.
    fn select_visible(&mut self) {
        if let Some(ix) = self.sel {
            // Not scanned yet is not filtered out (it may still match).
            if self.store_to_visible(ix).is_some()
                || (self.filter.is_active() && ix >= self.filter.scanned)
            {
                return;
            }
            self.sel = None;
            self.detail = None;
        }
        if self.visible_len() > 0 && (self.loaded || self.filter.is_active()) {
            let v = if self.live && self.follow {
                self.visible_len() - 1
            } else {
                0
            };
            let ix = self.visible_to_store(v);
            self.sel = Some(ix);
            self.detail = Detail::new(&self.store, ix);
        }
    }

    fn visible_len(&self) -> usize {
        if self.filter.is_active() {
            self.filter.matches.len()
        } else {
            self.store.len()
        }
    }

    fn visible_to_store(&self, v: usize) -> usize {
        if self.filter.is_active() {
            self.filter.matches[v] as usize
        } else {
            v
        }
    }

    fn store_to_visible(&self, ix: usize) -> Option<usize> {
        if self.filter.is_active() {
            self.filter.matches.binary_search(&(ix as u32)).ok()
        } else {
            Some(ix)
        }
    }
}

enum PaletteItem {
    Command(&'static str, PaletteCmd, Option<&'static str>),
    Topic(usize),
    Cluster(usize),
    Group(usize),
    Subject(usize),
}

#[derive(Clone, Copy)]
enum PaletteCmd {
    ToggleTheme,
    ToggleLive,
    GoTopics,
    GoGroups,
    GoSchemas,
    FocusFilter,
    ToggleDetail,
    Quit,
}

struct Palette {
    input: Entity<TextInput>,
    items: Vec<(PaletteItem, Vec<usize>)>,
    sel: usize,
    _sub: Subscription,
}

pub struct KafApp {
    focus: FocusHandle,
    browse_focus: FocusHandle,
    tx: tokio::sync::mpsc::UnboundedSender<Cmd>,
    clusters: Vec<ClusterEntry>,
    statuses: Vec<Status>,
    /// Slots whose entry left the config; a slot index is never reused.
    removed: Vec<bool>,
    /// The `--via` override, for entries the config gains.
    via: Option<String>,
    manage: Manage,
    sidebar_focus: FocusHandle,
    /// Focus a sheet's or the prompt's first field at the next frame.
    sheet_focus: bool,
    prompt_focus: bool,
    cluster: usize,
    topics: Vec<TopicRow>,
    topics_loading: bool,
    topics_error: Option<String>,
    topics_elapsed: Option<Duration>,
    topic_filter: Entity<TextInput>,
    topic_view: Vec<(u32, Vec<usize>)>,
    topic_sel: usize,
    topic_scroll: UniformListScrollHandle,
    view: View,
    msgs: Option<Messages>,
    msg_filter: Entity<TextInput>,
    read_pop: Option<read::Pop>,
    read_pills: read::Pills,
    /// Committed filter terms of the message browser (its chips).
    msg_terms: Vec<Term>,
    /// Why Enter could not turn the typed filter into terms.
    msg_filter_error: Option<String>,
    palette: Option<Palette>,
    producer: Option<produce::Editor>,
    registry_dialog: Option<registry::Dialog>,
    toast: Option<(SharedString, Instant)>,
    /// What the toast reports, with a second line; `None`: a copy confirmation.
    toast_notice: Option<(Notice, Option<SharedString>)>,
    theme_overridden: bool,
    synthetic: bool,
    session: u64,
    tz: jiff::tz::TimeZone,
    perf: Rc<RefCell<Perf>>,
    process_start: Instant,
    bench: Bench,
    bench_started: Option<Instant>,
    /// Topic to open once the topic list arrives (benchmarks, screenshots).
    pub auto_open: Option<String>,
    config_label: String,
    /// Last request failure per cluster while its connection was up at probe time:
    /// the sidebar and status bar show "offline" until a request succeeds again.
    offline: Vec<Option<String>>,
    /// Mutation answers not yet applied (they need a window), in arrival order.
    pending_mutations: Vec<PendingMutation>,
    /// Source of request ids for plan previews and mutations.
    next_req: u64,
    groups: GroupsState,
    group_detail: Option<GroupDetailState>,
    group_offsets_filter: Entity<TextInput>,
    schemas: SchemasState,
    subject: Option<SubjectState>,
    /// View to return to when leaving the message browser (jump from a group).
    return_to: Option<View>,
    pending: Vec<Nav>,
    initial: Initial,
    _ticker: Task<()>,
    _subs: Vec<Subscription>,
    _pump: Task<()>,
    _manage_pump: Option<Task<()>>,
    _toast_task: Option<Task<()>>,
}

impl KafApp {
    pub fn new(
        backend: Backend,
        synthetic: bool,
        bench: Bench,
        process_start: Instant,
        initial: Initial,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let Backend {
            config_label,
            clusters,
            tx,
            mut rx,
            via,
            manage: mut link,
        } = backend;
        let manage_events = link.as_mut().and_then(|l| l.events.take());
        let manage_pump = manage_events.map(|mut events| {
            cx.spawn(async move |this, cx| {
                while let Some(e) = events.recv().await {
                    if this.update(cx, |this, cx| this.on_manage(e, cx)).is_err() {
                        return;
                    }
                }
            })
        });
        let manage = Manage::new(link);
        let topic_filter = cx.new(|cx| TextInput::new("Filter topics", cx));
        let msg_filter = cx.new(|cx| TextInput::new(FILTER_HINT, cx));
        let group_filter = cx.new(|cx| TextInput::new("Filter groups", cx));
        let group_offsets_filter = cx.new(|cx| TextInput::new("Filter partitions or members", cx));
        let schema_filter = cx.new(|cx| TextInput::new("Filter subjects", cx));
        let subs = vec![
            cx.subscribe(&group_filter, |this, input, _: &InputEvent, cx| {
                let q = input.read(cx).text().to_string();
                this.groups.rebuild(&q);
                this.groups.scroll.scroll_to_item(0, ScrollStrategy::Top);
                cx.notify();
            }),
            cx.subscribe(&group_offsets_filter, |this, input, _: &InputEvent, cx| {
                let q = input.read(cx).text().to_string();
                if let Some(d) = this.group_detail.as_mut() {
                    d.rebuild(&q);
                    d.scroll.scroll_to_item(0, ScrollStrategy::Top);
                }
                cx.notify();
            }),
            cx.subscribe(&schema_filter, |this, input, _: &InputEvent, cx| {
                let q = input.read(cx).text().to_string();
                this.schemas.rebuild(&q);
                this.schemas.scroll.scroll_to_item(0, ScrollStrategy::Top);
                cx.notify();
            }),
            cx.subscribe(&topic_filter, |this, _, _: &InputEvent, cx| {
                this.refilter_topics(cx);
                cx.notify();
            }),
            cx.subscribe(&msg_filter, |this, _, _: &InputEvent, cx| {
                this.refilter_messages(cx)
            }),
            cx.observe_window_appearance(window, |this, window, cx| {
                if !this.theme_overridden {
                    cx.set_global(theme_for(window));
                    this.notify_inputs(cx);
                }
            }),
        ];
        let pump = cx.spawn(async move |this, cx| {
            while let Some(first) = rx.recv().await {
                let mut msgs = vec![first];
                while let Ok(m) = rx.try_recv() {
                    msgs.push(m);
                    if msgs.len() > 64 {
                        break;
                    }
                }
                if this
                    .update(cx, |this, cx| {
                        for m in msgs {
                            this.handle(m, cx);
                        }
                        cx.notify();
                    })
                    .is_err()
                {
                    return;
                }
                // Coalesce: at most ~120 UI updates per second.
                cx.background_executor()
                    .timer(Duration::from_millis(8))
                    .await;
            }
        });
        for i in 0..clusters.len() {
            let _ = tx.send(Cmd::Probe(i));
        }
        let browse_focus = cx.focus_handle();
        window.focus(&browse_focus, cx);
        let n = clusters.len();
        if bench != Bench::None {
            // A stalled worker may never trigger another render. The deadline
            // must run independently of incoming messages and animation frames.
            cx.spawn(async move |this, cx| {
                cx.background_executor().timer(BENCH_START_TIMEOUT).await;
                let _ = this.update(cx, |this, cx| {
                    if this.bench_started.is_none() {
                        this.fail_bench(
                            format!(
                                "benchmark data not ready after {}s",
                                BENCH_START_TIMEOUT.as_secs()
                            ),
                            cx,
                        );
                    }
                });
            })
            .detach();
        }
        let ticker = cx.spawn(async move |this, cx| {
            loop {
                cx.background_executor().timer(Duration::from_secs(1)).await;
                if this
                    .update(cx, |this, cx| {
                        // Repaint only when a request started (the "Refreshing…" label):
                        // an idle app must not redraw on a timer.
                        if this.tick_groups() {
                            cx.notify();
                        }
                        this.discover_if_stale(cx);
                    })
                    .is_err()
                {
                    return;
                }
            }
        });
        let start_cluster = initial
            .cluster
            .as_ref()
            .and_then(|n| clusters.iter().position(|c| &c.name == n))
            .unwrap_or(0);
        let schema_context = clusters
            .get(start_cluster)
            .and_then(|c| c.schema_context.clone());
        let mut app = Self {
            focus: cx.focus_handle(),
            browse_focus,
            tx,
            clusters,
            statuses: vec![Status::Connecting; n],
            removed: vec![false; n],
            via,
            manage,
            sidebar_focus: cx.focus_handle(),
            sheet_focus: false,
            prompt_focus: false,
            cluster: start_cluster,
            topics: Vec::new(),
            topics_loading: true,
            topics_error: None,
            topics_elapsed: None,
            topic_filter,
            topic_view: Vec::new(),
            topic_sel: 0,
            topic_scroll: UniformListScrollHandle::new(),
            view: View::Topics,
            msgs: None,
            msg_filter,
            palette: None,
            read_pop: None,
            read_pills: read::Pills::new(),
            msg_terms: Vec::new(),
            msg_filter_error: None,
            producer: None,
            registry_dialog: None,
            toast: None,
            toast_notice: None,
            theme_overridden: initial.theme.is_some() || crate::prefs::load().theme.is_some(),
            synthetic,
            session: 0,
            tz: jiff::tz::TimeZone::system(),
            perf: Rc::new(RefCell::new(Perf::default())),
            process_start,
            bench,
            bench_started: None,
            auto_open: initial.topic.clone().or_else(|| {
                (bench != Bench::None && initial.view.is_none() && initial.group.is_none())
                    .then(|| "orders".to_string())
            }),
            config_label,
            offline: vec![None; n],
            pending_mutations: Vec::new(),
            next_req: 0,
            groups: GroupsState::new(group_filter),
            group_detail: None,
            group_offsets_filter,
            schemas: SchemasState::new(schema_filter, schema_context),
            subject: None,
            return_to: None,
            pending: Vec::new(),
            initial,
            _ticker: ticker,
            _subs: subs,
            _pump: pump,
            _manage_pump: manage_pump,
            _toast_task: None,
        };
        app.rebuild_clusters();
        // The sidebar shows: discover in the background (cached, RFC 0011).
        app.discover_if_stale(cx);
        app
    }

    fn notify_inputs(&self, cx: &mut Context<Self>) {
        self.topic_filter.update(cx, |_, cx| cx.notify());
        self.msg_filter.update(cx, |_, cx| cx.notify());
        cx.notify();
    }

    fn handle(&mut self, msg: Msg, cx: &mut Context<Self>) {
        match msg {
            Msg::Status { cluster, status } => {
                let became_ok = matches!(status, Status::Ok { .. })
                    && !matches!(self.statuses[cluster], Status::Ok { .. });
                self.statuses[cluster] = status;
                if cluster == self.cluster {
                    if became_ok {
                        self.topics_loading = true;
                        let _ = self.tx.send(Cmd::ListTopics(cluster));
                        self.apply_initial_nav();
                    } else if let Status::Err(e) = &self.statuses[cluster] {
                        self.topics_loading = false;
                        self.topics_error = Some(e.clone());
                        // --view groups|schemas on a dead cluster shows that view's error state.
                        self.apply_initial_nav();
                        // An unattended benchmark can never start on a dead cluster.
                        let e = self.topics_error.clone().unwrap_or_default();
                        self.fail_bench(format!("cluster is not reachable: {e}"), cx);
                    }
                }
            }
            Msg::Topics {
                cluster,
                result,
                elapsed,
            } => {
                if cluster != self.cluster {
                    return;
                }
                self.topics_loading = false;
                self.topics_elapsed = Some(elapsed);
                match result {
                    Ok(t) => {
                        self.topics = t;
                        self.topics_error = None;
                    }
                    Err(e) => self.topics_error = Some(e),
                }
                self.refilter_topics(cx);
                if let Some(e) = self.topics_error.clone() {
                    // Interactive launches keep the target for a retry; a benchmark
                    // has nobody to retry, so it fails instead of idling.
                    if let Some(name) = self.auto_open.clone() {
                        self.fail_bench(format!("cannot list topics to open {name:?}: {e}"), cx);
                    }
                } else if let Some(name) = self.auto_open.take() {
                    if let Some(ix) = self.topics.iter().position(|t| t.name == name) {
                        self.open_topic(ix, cx);
                    } else {
                        self.show_toast(&format!("Topic {name:?} not found"), cx);
                        self.fail_bench(format!("topic {name:?} not found"), cx);
                    }
                }
            }
            Msg::Records { session, batch } => {
                let Some(m) = self.msgs.as_mut().filter(|m| m.session == session) else {
                    return;
                };
                let n = batch.recs.len();
                for r in &batch.recs {
                    let next = m.next.entry(r.partition).or_default();
                    *next = (*next).max(r.offset + 1);
                }
                m.store.append(batch);
                m.resolve_focus();
                if m.loaded {
                    m.rate.add(n);
                }
                if m.live && m.follow {
                    m.scroll.scroll_to_bottom();
                } else if m.loaded {
                    m.unseen += n;
                }
            }
            Msg::Ranges { session, ranges } => {
                if let Some(m) = self.msgs.as_mut().filter(|m| m.session == session) {
                    m.ranges = ranges;
                }
            }
            Msg::Loaded { session } => {
                let Some(m) = self.msgs.as_mut().filter(|m| m.session == session) else {
                    return;
                };
                m.loaded = true;
                m.load_time = Some(m.opened.elapsed());
                m.resolve_focus();
                m.select_visible();
                self.start_bench(cx);
            }
            Msg::StreamError { session, error } => {
                if let Some(m) = self.msgs.as_mut().filter(|m| m.session == session) {
                    let before_load = !m.loaded;
                    m.on_stream_error(error.clone());
                    if before_load {
                        self.fail_bench(format!("stream failed before loading: {error}"), cx);
                    }
                }
            }
            Msg::Stopped { session, reason } => {
                if let Some(m) = self.msgs.as_mut().filter(|m| m.session == session) {
                    let before_load = !m.loaded;
                    m.on_stopped(reason);
                    m.resolve_focus();
                    // No Loaded will follow: the benchmark would never start.
                    if before_load {
                        self.fail_bench(format!("stream stopped before loading: {reason:?}"), cx);
                    }
                }
            }
            Msg::Produced {
                cluster,
                req,
                result,
            } => self.on_produced(cluster, req, result),
            Msg::Groups { cluster, result } => self.on_groups(cluster, result, cx),
            Msg::GroupDetail {
                cluster,
                name,
                result,
            } => {
                let first = self
                    .group_detail
                    .as_ref()
                    .is_some_and(|d| d.detail.is_none());
                self.on_group_detail(cluster, name, result, cx);
                if first
                    && self
                        .group_detail
                        .as_ref()
                        .is_some_and(|d| d.detail.is_some())
                    && self.initial.dialog.is_some()
                {
                    self.pending.push(Nav::Dialog);
                }
            }
            Msg::Plan {
                cluster,
                group,
                req,
                result,
            } => self.on_plan(cluster, group, req, result),
            Msg::Mutation {
                cluster,
                kind,
                group,
                req,
                result,
            } => self.pending_mutations.push(PendingMutation {
                cluster,
                kind,
                group,
                req,
                result,
            }),
            Msg::SchemaResult {
                cluster,
                req,
                result,
            } => self.on_schema_result(cluster, req, result, cx),
            Msg::Subjects {
                cluster,
                req,
                context,
                result,
            } => self.on_subjects(cluster, req, context, result, cx),
            Msg::SubjectInfos {
                cluster,
                generation,
                infos,
            } => self.on_subject_infos(cluster, generation, infos, cx),
            Msg::SubjectDetail {
                cluster,
                req,
                name,
                result,
            } => self.on_subject_detail(cluster, req, name, result),
            Msg::ReferencedBy {
                cluster,
                req,
                name,
                version,
                result,
            } => self.on_referenced_by(cluster, req, name, version, result),
        }
    }

    /// A benchmark has nobody to retry or read a toast: record the failure and
    /// let the process exit nonzero. Interactive launches are unaffected.
    fn fail_bench(&mut self, message: String, cx: &mut Context<Self>) {
        let failed = cx.has_global::<crate::DesktopExit>()
            && cx.global::<crate::DesktopExit>().code() != std::process::ExitCode::SUCCESS;
        if self.bench == Bench::None || failed {
            return;
        }
        crate::fail_startup(cx, &message);
    }

    /// Screenshot and test hooks: queue the requested starting view. The startup
    /// targets belong to the cluster the app started on and are consumed once.
    fn apply_initial_nav(&mut self) {
        match self.initial.view.take().as_deref() {
            Some("groups") => self.pending.push(Nav::Groups),
            Some("schemas") => self.pending.push(Nav::Schemas),
            _ => {}
        }
        if let Some(g) = self.initial.group.take() {
            self.pending.push(Nav::OpenGroup(g));
        }
        if let Some((s, v)) = self.initial.subject.take() {
            self.pending.push(Nav::OpenSubject(s, v));
        }
    }

    /// The user chose another cluster: startup navigation (queued or not yet
    /// queued, with its dialog, reset target and diff mode) must not land there.
    fn cancel_startup_nav(&mut self) {
        self.auto_open = None;
        self.pending.clear();
        self.initial.view = None;
        self.initial.group = None;
        self.initial.subject = None;
        self.initial.dialog = None;
        self.initial.reset_to = None;
        self.initial.diff = None;
    }

    /// Applies queued navigation and mutation results that need a window.
    fn drain_pending(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.finish_produce(window, cx);
        self.apply_manage_focus(window, cx);
        // Scroll benchmark in the group and schema views: start once their data is in.
        if self.bench == Bench::Scroll && self.bench_started.is_none() {
            // A terminal load error never turns into data: fail instead of waiting.
            let failure = match self.view {
                View::Groups if self.groups.snapshot.is_none() => self
                    .groups
                    .error
                    .as_ref()
                    .map(|e| format!("cannot list groups: {e}")),
                View::GroupDetail => self
                    .group_detail
                    .as_ref()
                    .filter(|d| d.detail.is_none())
                    .and_then(|d| {
                        d.error
                            .clone()
                            .or_else(|| d.gone.clone())
                            .map(|e| format!("cannot read group {}: {e}", d.name))
                    }),
                View::Schemas if self.schemas.snapshot.is_none() => self
                    .schemas
                    .error
                    .as_ref()
                    .map(|e| format!("cannot list subjects: {}", e.message)),
                _ => None,
            };
            if let Some(f) = failure {
                self.fail_bench(f, cx);
                return;
            }
            let ready = match self.view {
                View::Groups => self.groups.snapshot.is_some(),
                View::GroupDetail => self
                    .group_detail
                    .as_ref()
                    .is_some_and(|d| d.detail.is_some()),
                View::Schemas => self
                    .schemas
                    .snapshot
                    .as_ref()
                    .is_some_and(|s| self.schemas.infos.len() >= s.subjects.len()),
                _ => false,
            };
            if ready {
                self.bench_started = Some(Instant::now());
                self.perf.borrow_mut().recording = true;
            }
        }
        for m in std::mem::take(&mut self.pending_mutations) {
            self.on_mutation(m, window, cx);
        }
        for nav in std::mem::take(&mut self.pending) {
            match nav {
                Nav::Groups => self.show_groups(window, cx),
                Nav::Schemas => self.show_schemas(window, cx),
                Nav::OpenGroup(g) => self.open_group(&g, window, cx),
                Nav::OpenSubject(s, v) => self.open_subject(&s, v, window, cx),
                Nav::Dialog => match self.initial.dialog.take().as_deref() {
                    Some("reset") => {
                        self.open_reset_dialog(window, cx);
                        if let Some(to) = self.initial.reset_to.take() {
                            self.dialog_set_target(&to, window, cx);
                        }
                    }
                    Some("delete-offsets") => self.open_delete_offsets_dialog(window, cx),
                    Some("delete-group") => self.open_delete_group_dialog(window, cx),
                    _ => {}
                },
            }
        }
        if self.subject.is_some()
            && let Some(mode) = self.initial.diff.take()
            && let Some(m) = self.subject.as_mut()
        {
            m.mode = if mode == "split" {
                schemas::SchemaMode::Split
            } else {
                schemas::SchemaMode::Unified
            };
        }
    }

    fn start_bench(&mut self, cx: &mut Context<Self>) {
        let m = self.msgs.as_ref().expect("open");
        match self.bench {
            Bench::None => {}
            Bench::Startup => {
                let perf = self.perf.borrow();
                eprintln!(
                    "bench startup: first_paint_ms={:.0} records={} load_ms={} rss_mib={:.0} buffer_mib={:.0} frames={}",
                    perf.first_paint.unwrap_or_default().as_secs_f64() * 1000.0,
                    m.store.len(),
                    m.load_time.unwrap_or_default().as_millis(),
                    rss_bytes() as f64 / 1048576.0,
                    m.store.heap_bytes() as f64 / 1048576.0,
                    perf.frames,
                );
                self.bench = Bench::None;
                cx.quit();
            }
            Bench::Scroll | Bench::Tail => {
                if self.bench == Bench::Tail {
                    self.set_live(true);
                }
                self.bench_started = Some(Instant::now());
                self.perf.borrow_mut().recording = true;
            }
        }
    }

    fn bench_tick(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let Some(started) = self.bench_started else {
            return;
        };
        let secs = if self.bench == Bench::Scroll {
            8.0
        } else {
            10.0
        };
        if started.elapsed().as_secs_f32() > secs {
            let p = self.perf.borrow();
            let records = self.msgs.as_ref().map_or(0, |m| m.store.len());
            let name = match (self.bench, self.view) {
                (Bench::Scroll, View::Groups) => "scroll-groups",
                (Bench::Scroll, View::GroupDetail) => "scroll-group-partitions",
                (Bench::Scroll, View::Schemas) => "scroll-subjects",
                (Bench::Scroll, _) => "scroll",
                _ => "tail",
            };
            eprintln!(
                "bench {name}: frames={} interval_ms p50={:.2} p95={:.2} p99={:.2} max={:.2} | cpu_ms p50={:.2} p95={:.2} p99={:.2} max={:.2} | build_ms(view fn) p50={:.2} p99={:.2} | records={} rss_mib={:.0}",
                p.intervals.len(),
                percentile(&p.intervals, 0.5),
                percentile(&p.intervals, 0.95),
                percentile(&p.intervals, 0.99),
                percentile(&p.intervals, 1.0),
                percentile(&p.cpu, 0.5),
                percentile(&p.cpu, 0.95),
                percentile(&p.cpu, 0.99),
                percentile(&p.cpu, 1.0),
                percentile(&p.build, 0.5),
                percentile(&p.build, 0.99),
                records,
                rss_bytes() as f64 / 1048576.0,
            );
            if let Ok(path) = std::env::var("KAF_FRAME_LOG") {
                let body: String = p
                    .intervals
                    .iter()
                    .zip(&p.cpu)
                    .map(|(i, c)| format!("{i:.3},{c:.3}\n"))
                    .collect();
                let _ = std::fs::write(path, format!("interval_ms,cpu_ms\n{body}"));
            }
            cx.quit();
            return;
        }
        let handle = match self.view {
            View::Messages => self.msgs.as_ref().map(|m| m.scroll.clone()),
            View::Groups => Some(self.groups.scroll.clone()),
            View::GroupDetail => self.group_detail.as_ref().map(|d| d.scroll.clone()),
            View::Schemas => Some(self.schemas.scroll.clone()),
            _ => None,
        };
        if self.bench == Bench::Scroll
            && let Some(h) = handle
        {
            // Constant-speed scroll through the list: 2400 px/s, bouncing at the ends.
            let t = started.elapsed().as_secs_f32();
            let base = h.0.borrow().base_handle.clone();
            let max = base.max_offset().y.as_f32().max(1.0);
            let pos = (t * 2400.0) % (2.0 * max);
            let y = if pos > max { 2.0 * max - pos } else { pos };
            base.set_offset(point(px(0.), px(-y)));
        }
        window.request_animation_frame();
    }

    fn refilter_topics(&mut self, cx: &App) {
        let q = self.topic_filter.read(cx).text().trim().to_string();
        if q.is_empty() {
            self.topic_view = (0..self.topics.len() as u32)
                .map(|i| (i, Vec::new()))
                .collect();
        } else {
            let mut scored: Vec<(i32, u32, Vec<usize>)> = self
                .topics
                .iter()
                .enumerate()
                .filter_map(|(i, t)| fuzzy(&q, &t.name).map(|(s, p)| (s, i as u32, p)))
                .collect();
            scored.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
            self.topic_view = scored.into_iter().map(|(_, i, p)| (i, p)).collect();
        }
        self.topic_sel = 0;
        self.topic_scroll.scroll_to_item(0, ScrollStrategy::Top);
    }

    // ---- navigation -------------------------------------------------------

    fn select_cluster(&mut self, i: usize, window: &mut Window, cx: &mut Context<Self>) {
        if self.manage.discovery_type().is_some() {
            self.manage.leave_discovery();
            window.focus(&self.browse_focus, cx);
            cx.notify();
        }
        if i == self.cluster && self.view == View::Topics {
            return;
        }
        self.show_cluster(i, cx);
        window.focus(&self.browse_focus, cx);
        cx.notify();
    }

    /// Shows cluster `i` from its topic list, also when it is the current
    /// one (its entry changed).
    fn show_cluster(&mut self, i: usize, cx: &mut Context<Self>) {
        if self.removed[i] {
            return;
        }
        self.close_topic();
        self.view = View::Topics;
        self.cluster = i;
        self.cancel_startup_nav();
        self.topics.clear();
        self.topic_view.clear();
        self.topics_error = None;
        self.topic_filter.update(cx, |t, cx| t.set_text("", cx));
        let gf = self.groups.filter.clone();
        let sf = self.schemas.filter.clone();
        gf.update(cx, |t, cx| t.set_text("", cx));
        sf.update(cx, |t, cx| t.set_text("", cx));
        self.groups = GroupsState::new(gf);
        self.schemas = SchemasState::new(sf, self.clusters[i].schema_context.clone());
        self.group_detail = None;
        self.subject = None;
        self.return_to = None;
        match &self.statuses[i] {
            Status::Ok { .. } => {
                self.topics_loading = true;
                let _ = self.tx.send(Cmd::ListTopics(i));
            }
            Status::Err(e) => {
                self.topics_loading = false;
                self.topics_error = Some(e.clone());
            }
            Status::Connecting => self.topics_loading = true,
        }
        cx.notify();
    }

    fn open_topic(&mut self, topic_ix: usize, cx: &mut Context<Self>) {
        let Some(topic) = self.topics.get(topic_ix).cloned() else {
            return;
        };
        self.start_messages(topic, None, cx);
    }

    /// Opens a topic by name (from a group partition): at `focus` = (partition,
    /// offset, group) reads only that partition from just before the offset.
    fn open_topic_at(
        &mut self,
        name: &str,
        partitions: i32,
        focus: Option<(i32, i64, String)>,
        cx: &mut Context<Self>,
    ) {
        let topic = self
            .topics
            .iter()
            .find(|t| t.name == name)
            .cloned()
            .unwrap_or_else(|| TopicRow {
                name: name.to_string(),
                partitions,
                replicas: 0,
                records: None,
                rate: None,
                spark: [0; 12],
            });
        if self.view != View::Messages {
            self.return_to = Some(self.view);
        }
        self.start_messages(topic, focus, cx);
    }

    fn start_messages(
        &mut self,
        topic: TopicRow,
        focus: Option<(i32, i64, String)>,
        cx: &mut Context<Self>,
    ) {
        let read = match &focus {
            // A little context before the group's next offset.
            Some((p, o, _)) => ReadSpec {
                start: Start::Offset((o - 200).max(0)),
                partitions: Some(vec![*p]),
                stop: crate::source::Stop::Follow,
            },
            // Scale tests explicitly request a full backfill.
            None if self.synthetic || self.bench != Bench::None => ReadSpec::from(Start::Earliest),
            None => read::recent(),
        };
        self.msg_terms.clear();
        self.msg_filter.update(cx, |t, cx| t.set_text("", cx));
        self.start_read(topic, read, focus, cx);
    }

    /// The filter of the message browser: the chips plus what is being typed
    /// (ignored while it does not parse).
    fn message_filter(&self, cx: &App) -> Filter {
        let mut terms = self.msg_terms.clone();
        terms.extend(Term::parse_all(self.msg_filter.read(cx).text()).unwrap_or_default());
        Filter::new(terms)
    }

    fn refilter_messages(&mut self, cx: &mut Context<Self>) {
        self.msg_filter_error = None;
        let hint = if self.msg_terms.is_empty() {
            FILTER_HINT
        } else {
            "add a filter"
        };
        self.msg_filter.update(cx, |t, cx| {
            t.set_placeholder(hint);
            cx.notify();
        });
        let filter = self.message_filter(cx);
        if let Some(m) = self.msgs.as_mut() {
            m.filter = filter;
            if m.filter.is_active() {
                m.follow = false;
            }
            m.scroll.scroll_to_item(0, ScrollStrategy::Top);
        }
        cx.notify();
    }

    /// Enter in the filter box: the typed terms become chips.
    fn commit_filter(&mut self, w: &mut Window, cx: &mut Context<Self>) {
        let text = self.msg_filter.read(cx).text().to_string();
        if text.trim().is_empty() {
            w.focus(&self.browse_focus, cx);
            cx.notify();
            return;
        }
        match Term::parse_all(&text) {
            Ok(terms) => {
                self.msg_terms.extend(terms);
                self.msg_filter.update(cx, |t, cx| t.set_text("", cx));
            }
            Err(e) => self.msg_filter_error = Some(e),
        }
        cx.notify();
    }

    fn remove_filter_term(&mut self, ix: Option<usize>, cx: &mut Context<Self>) {
        match ix {
            Some(ix) if ix < self.msg_terms.len() => {
                self.msg_terms.remove(ix);
            }
            Some(_) => return,
            None => self.msg_terms.clear(),
        }
        self.refilter_messages(cx);
    }

    /// (Re)starts reading `topic`: a new session, an empty buffer and the
    /// current filter. Batches of the previous session are ignored.
    fn start_read(
        &mut self,
        topic: TopicRow,
        read: ReadSpec,
        focus: Option<(i32, i64, String)>,
        cx: &mut Context<Self>,
    ) {
        self.session += 1;
        let live = read.starts_live();
        let _ = self.tx.send(Cmd::SetLive(live));
        let _ = self.tx.send(Cmd::Open {
            session: self.session,
            cluster: self.cluster,
            topic: topic.name.clone(),
            partitions: topic.partitions,
            read: read.clone(),
        });
        let show_detail = self
            .msgs
            .as_ref()
            .is_none_or(|m| m.topic.name != topic.name || m.show_detail);
        self.msgs = Some(Messages {
            session: self.session,
            topic,
            read,
            ranges: Vec::new(),
            next: Default::default(),
            store: Store::default(),
            filter: self.message_filter(cx),
            loaded: false,
            error: None,
            stopped: None,
            sel: None,
            scroll: UniformListScrollHandle::new(),
            live,
            follow: true,
            unseen: 0,
            rate: RateMeter { window: Vec::new() },
            detail: None,
            show_detail,
            opened: Instant::now(),
            load_time: None,
            focus,
            focus_done: false,
            focus_scan: 0,
            focus_best: None,
        });
        self.view = View::Messages;
        cx.notify();
    }

    /// Stops the record stream (leaving the message browser).
    fn leave_messages(&mut self) {
        self.read_pop = None;
        if self.msgs.take().is_some() {
            let _ = self.tx.send(Cmd::Close);
        }
    }

    /// Back from the message browser: to the group it was opened from, else the topic list.
    fn close_topic(&mut self) {
        self.leave_messages();
        self.view = self.return_to.take().unwrap_or(View::Topics);
    }

    fn set_live(&mut self, on: bool) {
        if let Some(m) = self.msgs.as_mut() {
            // A dead stream cannot be resumed by the toggle; never claim live.
            if on && !m.can_tail() {
                return;
            }
            m.live = on;
            m.follow = true;
            m.unseen = 0;
            if on {
                m.scroll.scroll_to_bottom();
            }
            let _ = self.tx.send(Cmd::SetLive(on));
        }
    }

    fn move_sel(&mut self, delta: isize, cx: &mut Context<Self>) {
        match self.view {
            View::Topics => {
                if self.topic_view.is_empty() {
                    return;
                }
                let n = self.topic_view.len() as isize;
                self.topic_sel = (self.topic_sel as isize + delta).clamp(0, n - 1) as usize;
                self.topic_scroll
                    .scroll_to_item(self.topic_sel, ScrollStrategy::Nearest);
            }
            View::Messages => {
                let Some(m) = self.msgs.as_mut() else { return };
                let n = m.visible_len() as isize;
                if n == 0 {
                    return;
                }
                let cur = m
                    .sel
                    .and_then(|s| m.store_to_visible(s))
                    .map_or(-1, |v| v as isize);
                let v = (cur + delta).clamp(0, n - 1) as usize;
                let ix = m.visible_to_store(v);
                m.sel = Some(ix);
                m.follow = v as isize == n - 1;
                m.scroll.scroll_to_item(v, ScrollStrategy::Nearest);
                m.detail = Detail::new(&m.store, ix);
            }
            View::Groups | View::GroupDetail => self.groups_move(delta),
            View::Schemas | View::Subject => self.schemas_move(delta),
        }
        cx.notify();
    }

    fn page(&self) -> isize {
        20
    }

    fn on_up(&mut self, _: &Up, _: &mut Window, cx: &mut Context<Self>) {
        self.move_sel(-1, cx);
    }
    fn on_down(&mut self, _: &Down, _: &mut Window, cx: &mut Context<Self>) {
        self.move_sel(1, cx);
    }
    fn on_page_up(&mut self, _: &PageUp, _: &mut Window, cx: &mut Context<Self>) {
        self.move_sel(-self.page(), cx);
    }
    fn on_page_down(&mut self, _: &PageDown, _: &mut Window, cx: &mut Context<Self>) {
        self.move_sel(self.page(), cx);
    }
    fn on_first(&mut self, _: &First, _: &mut Window, cx: &mut Context<Self>) {
        self.move_sel(isize::MIN / 2, cx);
    }
    fn on_last(&mut self, _: &Last, _: &mut Window, cx: &mut Context<Self>) {
        self.move_sel(isize::MAX / 2, cx);
        if let Some(m) = self.msgs.as_mut() {
            m.follow = true;
            m.unseen = 0;
        }
    }

    fn on_confirm(&mut self, _: &Confirm, window: &mut Window, cx: &mut Context<Self>) {
        match self.view {
            View::Topics => {
                if let Some((ix, _)) = self.topic_view.get(self.topic_sel) {
                    let ix = *ix as usize;
                    self.open_topic(ix, cx);
                    window.focus(&self.browse_focus, cx);
                }
            }
            View::Messages => {
                window.focus(&self.browse_focus, cx);
                if let Some(m) = self.msgs.as_mut() {
                    m.show_detail = true;
                }
                cx.notify();
            }
            View::Groups | View::GroupDetail => {
                if self.group_dialog_open() {
                    self.dialog_confirm(window, cx, false);
                } else {
                    self.groups_confirm(window, cx);
                }
            }
            View::Schemas | View::Subject => self.schemas_confirm(window, cx),
        }
        cx.notify();
    }

    fn group_dialog_open(&self) -> bool {
        self.group_detail
            .as_ref()
            .is_some_and(|d| d.dialog.is_some())
    }

    fn on_back(&mut self, _: &Back, window: &mut Window, cx: &mut Context<Self>) {
        if self.close_dialog(window, cx) {
            return;
        }
        let input = match self.view {
            View::Topics => &self.topic_filter,
            View::Messages => &self.msg_filter,
            View::Groups => &self.groups.filter,
            View::GroupDetail => &self.group_offsets_filter,
            View::Schemas | View::Subject => &self.schemas.filter,
        };
        let input = input.clone();
        let in_input = input.read(cx).focus_handle(cx).is_focused(window);
        if in_input {
            // Esc leaves the box (the filter text stays applied); list keys work again.
            window.focus(&self.browse_focus, cx);
        } else if !input.read(cx).text().is_empty() {
            // Esc on the list clears an active filter before navigating back.
            input.update(cx, |t, cx| t.set_text("", cx));
            if self.view == View::Messages {
                self.remove_filter_term(None, cx);
            }
        } else if self.view == View::Messages && !self.msg_terms.is_empty() {
            self.remove_filter_term(None, cx);
        } else if self.view == View::Messages {
            self.close_topic();
        } else if self.view == View::GroupDetail {
            self.view = View::Groups;
            self.request_groups();
        } else if self.view == View::Subject {
            self.show_schemas(window, cx);
        }
        cx.notify();
    }

    fn on_focus_filter(&mut self, _: &FocusFilter, window: &mut Window, cx: &mut Context<Self>) {
        let input = match self.view {
            View::Topics => self.topic_filter.clone(),
            View::Messages => self.msg_filter.clone(),
            View::Groups => self.groups.filter.clone(),
            View::GroupDetail => self.group_offsets_filter.clone(),
            View::Schemas | View::Subject => self.schemas.filter.clone(),
        };
        window.focus(&input.read(cx).focus_handle(cx), cx);
        cx.notify();
    }

    fn on_toggle_live(&mut self, _: &ToggleLive, _: &mut Window, cx: &mut Context<Self>) {
        let on = !self.msgs.as_ref().is_some_and(|m| m.live);
        self.set_live(on);
        cx.notify();
    }

    fn on_toggle_detail(&mut self, _: &ToggleDetail, _: &mut Window, cx: &mut Context<Self>) {
        if let Some(m) = self.msgs.as_mut() {
            m.show_detail = !m.show_detail;
        }
        cx.notify();
    }

    fn on_go_topics(&mut self, _: &GoTopics, window: &mut Window, cx: &mut Context<Self>) {
        self.manage.leave_discovery();
        self.leave_messages();
        self.return_to = None;
        self.view = View::Topics;
        window.focus(&self.browse_focus, cx);
        cx.notify();
    }

    fn on_go_groups(&mut self, _: &GoGroups, window: &mut Window, cx: &mut Context<Self>) {
        self.manage.leave_discovery();
        self.show_groups(window, cx);
    }

    fn on_go_schemas(&mut self, _: &GoSchemas, window: &mut Window, cx: &mut Context<Self>) {
        self.manage.leave_discovery();
        self.show_schemas(window, cx);
    }

    fn on_reset_offsets(&mut self, _: &ResetOffsets, window: &mut Window, cx: &mut Context<Self>) {
        self.open_reset_dialog(window, cx);
    }

    fn on_delete_offsets(
        &mut self,
        _: &DeleteCommittedOffsets,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.open_delete_offsets_dialog(window, cx);
    }

    fn on_delete_group(
        &mut self,
        _: &DeleteGroupAction,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        self.open_delete_group_dialog(window, cx);
    }

    fn on_next_change(&mut self, _: &NextChange, _: &mut Window, cx: &mut Context<Self>) {
        self.step_change(1, cx);
    }

    fn on_produce_or_previous(
        &mut self,
        _: &ProduceOrPrevious,
        w: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.view == View::Subject {
            self.step_change(-1, cx);
        } else {
            self.open_produce(false, w, cx);
        }
    }

    fn on_refresh(&mut self, _: &Refresh, _: &mut Window, cx: &mut Context<Self>) {
        match self.view {
            View::Messages => {
                if let Some(m) = self.msgs.as_ref() {
                    self.start_read(m.topic.clone(), m.read.clone(), m.focus.clone(), cx);
                }
            }
            View::Groups => self.request_groups(),
            View::GroupDetail => self.request_group_detail(),
            View::Schemas => {
                self.schemas.infos.clear();
                self.request_subjects();
            }
            View::Subject => self.request_subject(),
            _ => {}
        }
        cx.notify();
    }

    /// `s` on a record: open the schema it was decoded with.
    fn on_open_schema(&mut self, _: &OpenSchema, window: &mut Window, cx: &mut Context<Self>) {
        let chip = self.msgs.as_ref().and_then(|m| {
            m.sel.and_then(|ix| m.store.get(ix)).and_then(|r| {
                r.meta
                    .value_chip
                    .clone()
                    .or_else(|| r.meta.key_chip.clone())
            })
        });
        if self.view == View::Messages
            && let Some(c) = chip
        {
            self.open_chip_subject(&c, window, cx);
        }
    }

    fn on_open_key_schema(
        &mut self,
        _: &OpenKeySchema,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.view == View::Messages
            && let Some(m) = &self.msgs
            && let Some(c) = m
                .sel
                .and_then(|ix| m.store.get(ix))
                .and_then(|r| r.meta.key_chip.clone())
        {
            self.open_chip_subject(&c, window, cx);
        }
    }

    fn on_toggle_theme(&mut self, _: &ToggleTheme, _: &mut Window, cx: &mut Context<Self>) {
        self.toggle_theme(cx);
    }

    fn toggle_theme(&mut self, cx: &mut Context<Self>) {
        let next = match cx.global::<Theme>().mode {
            Mode::Dark => Theme::light(),
            Mode::Light => Theme::dark(),
        };
        self.theme_overridden = true;
        crate::prefs::save_theme(next.mode);
        cx.set_global(next);
        self.notify_inputs(cx);
    }

    fn on_copy(&mut self, _: &CopyValue, _: &mut Window, cx: &mut Context<Self>) {
        let Some(d) = self.msgs.as_ref().and_then(|m| m.detail.as_ref()) else {
            return;
        };
        let text = match &d.value {
            Some(v) => serde_json::to_string_pretty(v).unwrap_or_default(),
            None => d.raw.clone(),
        };
        cx.write_to_clipboard(ClipboardItem::new_string(text));
        self.show_toast("Value copied to clipboard", cx);
    }

    fn show_toast(&mut self, text: &str, cx: &mut Context<Self>) {
        self.toast_notice = None;
        self.toast_for(text, Duration::from_millis(1800), cx);
    }

    /// A notification of a finished job, a check or a problem, with an
    /// optional second line.
    fn notify(
        &mut self,
        kind: Notice,
        title: &str,
        detail: Option<String>,
        cx: &mut Context<Self>,
    ) {
        self.toast_notice = Some((kind, detail.map(Into::into)));
        let ms = match kind {
            Notice::Error => 8000,
            Notice::Done => 4000,
            Notice::Info => 2500,
        };
        self.toast_for(title, Duration::from_millis(ms), cx);
    }

    fn toast_for(&mut self, text: &str, shown: Duration, cx: &mut Context<Self>) {
        self.toast = Some((text.to_string().into(), Instant::now()));
        self._toast_task = Some(cx.spawn(async move |this, cx| {
            cx.background_executor().timer(shown).await;
            let _ = this.update(cx, |this, cx| {
                this.toast = None;
                this.toast_notice = None;
                cx.notify();
            });
        }));
        cx.notify();
    }

    // ---- palette ----------------------------------------------------------

    fn on_toggle_palette(
        &mut self,
        _: &TogglePalette,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.palette.take().is_some() {
            window.focus(&self.browse_focus, cx);
            cx.notify();
            return;
        }
        self.open_palette(window, cx);
    }

    pub fn open_palette(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let input = cx.new(|cx| TextInput::new("Search topics, clusters and commands", cx));
        let sub = cx.subscribe(&input, |this, _, _: &InputEvent, cx| {
            this.refilter_palette(cx);
            cx.notify();
        });
        window.focus(&input.read(cx).focus_handle(cx), cx);
        self.palette = Some(Palette {
            input,
            items: Vec::new(),
            sel: 0,
            _sub: sub,
        });
        self.refilter_palette(cx);
        cx.notify();
    }

    fn refilter_palette(&mut self, cx: &App) {
        let Some(p) = self.palette.as_mut() else {
            return;
        };
        let q = p.input.read(cx).text().trim().to_string();
        let commands: [(&'static str, PaletteCmd, Option<&'static str>); 8] = [
            (
                "Go to consumer groups",
                PaletteCmd::GoGroups,
                Some("Ctrl 2"),
            ),
            ("Go to schemas", PaletteCmd::GoSchemas, Some("Ctrl 3")),
            (
                "Toggle light/dark theme",
                PaletteCmd::ToggleTheme,
                Some("Ctrl Shift L"),
            ),
            ("Toggle live tail", PaletteCmd::ToggleLive, Some("F")),
            ("Go to topics", PaletteCmd::GoTopics, Some("Ctrl 1")),
            ("Filter records", PaletteCmd::FocusFilter, Some("/")),
            (
                "Toggle detail pane",
                PaletteCmd::ToggleDetail,
                Some("Space"),
            ),
            ("Quit kaf", PaletteCmd::Quit, Some("Ctrl Q")),
        ];
        let mut scored: Vec<(i32, PaletteItem, Vec<usize>)> = Vec::new();
        for (label, cmd, key) in commands {
            if let Some((s, pos)) = fuzzy(&q, label) {
                scored.push((s + 4, PaletteItem::Command(label, cmd, key), pos));
            }
        }
        for (i, c) in self.clusters.iter().enumerate() {
            if self.removed[i] {
                continue;
            }
            if let Some((s, pos)) = fuzzy(&q, &c.name) {
                scored.push((s + 2, PaletteItem::Cluster(i), pos));
            }
        }
        if !q.is_empty() {
            for (i, t) in self.topics.iter().enumerate() {
                if let Some((s, pos)) = fuzzy(&q, &t.name) {
                    scored.push((s, PaletteItem::Topic(i), pos));
                }
            }
        }
        if !q.is_empty() {
            if let Some(snap) = &self.groups.snapshot {
                for (i, g) in snap.rows.iter().enumerate() {
                    if let Some((s, pos)) = fuzzy(&q, &g.name) {
                        scored.push((s - 1, PaletteItem::Group(i), pos));
                    }
                }
            }
            if let Some(snap) = &self.schemas.snapshot {
                for (i, n) in snap.subjects.iter().enumerate() {
                    if let Some((s, pos)) = fuzzy(&q, n) {
                        scored.push((s - 2, PaletteItem::Subject(i), pos));
                    }
                }
            }
            scored.sort_by_key(|(s, _, _)| std::cmp::Reverse(*s));
        }
        scored.truncate(50);
        p.items = scored.into_iter().map(|(_, i, p)| (i, p)).collect();
        p.sel = 0;
    }

    fn palette_run(&mut self, ix: usize, window: &mut Window, cx: &mut Context<Self>) {
        let Some(p) = self.palette.take() else { return };
        window.focus(&self.browse_focus, cx);
        let Some((item, _)) = p.items.into_iter().nth(ix) else {
            return;
        };
        match item {
            PaletteItem::Topic(i) => self.open_topic(i, cx),
            PaletteItem::Cluster(i) => self.select_cluster(i, window, cx),
            PaletteItem::Group(i) => {
                let name = self
                    .groups
                    .snapshot
                    .as_ref()
                    .and_then(|s| s.rows.get(i))
                    .map(|r| r.name.clone());
                if let Some(n) = name {
                    self.open_group(&n, window, cx);
                }
            }
            PaletteItem::Subject(i) => {
                let name = self
                    .schemas
                    .snapshot
                    .as_ref()
                    .and_then(|s| s.subjects.get(i))
                    .cloned();
                if let Some(n) = name {
                    self.open_subject(&n, None, window, cx);
                }
            }
            PaletteItem::Command(_, cmd, _) => match cmd {
                PaletteCmd::GoGroups => self.show_groups(window, cx),
                PaletteCmd::GoSchemas => self.show_schemas(window, cx),
                PaletteCmd::ToggleTheme => self.toggle_theme(cx),
                PaletteCmd::ToggleLive => self.on_toggle_live(&ToggleLive, window, cx),
                PaletteCmd::GoTopics => self.on_go_topics(&GoTopics, window, cx),
                PaletteCmd::FocusFilter => self.on_focus_filter(&FocusFilter, window, cx),
                PaletteCmd::ToggleDetail => self.on_toggle_detail(&ToggleDetail, window, cx),
                PaletteCmd::Quit => cx.quit(),
            },
        }
        cx.notify();
    }
}

/// gpui reports "no preference" as Light, so only an explicit OS choice flips
/// the app to light; the default is dark (kaf's primary look).
fn theme_for(window: &Window) -> Theme {
    match window.appearance() {
        gpui::WindowAppearance::Dark | gpui::WindowAppearance::VibrantDark => Theme::dark(),
        _ => match crate::prefs::os_scheme() {
            Some(Mode::Light) => Theme::light(),
            _ => Theme::dark(),
        },
    }
}

/// Startup theme: --dark/--light > the user's saved choice > explicit OS preference > dark.
pub fn initial_theme(_window: &Window, forced: Option<Mode>) -> Theme {
    match crate::prefs::startup_theme(forced) {
        Mode::Dark => Theme::dark(),
        Mode::Light => Theme::light(),
    }
}

// ---- small building blocks ------------------------------------------------

fn kbd(t: &Theme, label: &str) -> Div {
    div()
        .px(px(5.))
        .h(px(18.))
        .flex()
        .items_center()
        .rounded(px(4.))
        .border_1()
        .border_color(t.border_strong)
        .bg(t.surface_raised)
        .text_size(px(size::XS))
        .text_color(t.text_muted)
        .child(label.to_string())
}

fn status_dot(color: Hsla) -> Div {
    div().size(px(7.)).rounded_full().bg(color).flex_none()
}

fn highlighted(text: &str, positions: &[usize], color: Hsla) -> StyledText {
    let hl: Vec<(Range<usize>, HighlightStyle)> = positions
        .iter()
        .filter_map(|&p| {
            text.get(p..)
                .and_then(|rest| rest.chars().next())
                .map(|c| p..p + c.len_utf8())
        })
        .map(|range| {
            (
                range,
                HighlightStyle {
                    color: Some(color),
                    font_weight: Some(FontWeight::SEMIBOLD),
                    ..Default::default()
                },
            )
        })
        .collect();
    StyledText::new(text.to_string()).with_highlights(hl)
}

fn tok_color(t: &Theme, k: Tok) -> Hsla {
    match k {
        Tok::Key => t.syn_key,
        Tok::Str => t.syn_string,
        Tok::Num => t.syn_number,
        Tok::Bool => t.syn_bool,
        Tok::Null => t.syn_null,
        Tok::Punct => t.syn_punct,
    }
}

fn json_text(
    t: &Theme,
    text: String,
    spans: &[(Range<usize>, Tok)],
    extra: Vec<(Range<usize>, HighlightStyle)>,
) -> StyledText {
    json_text_with(t, text, spans, extra, false)
}

fn json_text_with(
    t: &Theme,
    text: String,
    spans: &[(Range<usize>, Tok)],
    extra: Vec<(Range<usize>, HighlightStyle)>,
    muted_keys: bool,
) -> StyledText {
    let mut hl: Vec<(Range<usize>, HighlightStyle)> = spans
        .iter()
        .map(|(r, k)| {
            let color = if muted_keys && *k == Tok::Key {
                t.text_muted
            } else {
                tok_color(t, *k)
            };
            (
                r.clone(),
                HighlightStyle {
                    color: Some(color),
                    ..Default::default()
                },
            )
        })
        .collect();
    if !extra.is_empty() {
        // Merge match backgrounds into the color runs (highlights must not overlap).
        let mut out: Vec<(Range<usize>, HighlightStyle)> = Vec::new();
        let mut bounds: Vec<usize> = hl
            .iter()
            .flat_map(|(r, _)| [r.start, r.end])
            .chain(extra.iter().flat_map(|(r, _)| [r.start, r.end]))
            .collect();
        bounds.sort_unstable();
        bounds.dedup();
        for w in bounds.windows(2) {
            let (a, b) = (w[0], w[1]);
            let mut style = HighlightStyle::default();
            let mut any = false;
            for (r, s) in hl.iter().chain(extra.iter()) {
                if r.start <= a && b <= r.end {
                    style = style.highlight(*s);
                    any = true;
                }
            }
            if any {
                out.push((a..b, style));
            }
        }
        hl = out;
    }
    StyledText::new(text).with_highlights(hl)
}

fn human_ago(ms: i64) -> String {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0);
    let s = (now - ms).max(0) / 1000;
    match s {
        0..=4 => "just now".into(),
        5..=59 => format!("{s}s ago"),
        60..=3599 => format!("{}m ago", s / 60),
        3600..=86399 => format!("{}h ago", s / 3600),
        _ => format!("{}d ago", s / 86400),
    }
}

// ---- rendering --------------------------------------------------------------

impl Render for KafApp {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        self.perf.borrow_mut().begin();
        self.drain_pending(window, cx);
        self.bench_tick(window, cx);
        let t = cx.global::<Theme>().clone();
        // Advance an incremental filter within a frame budget; keep frames coming until done.
        if let Some(m) = self.msgs.as_mut() {
            if !m.filter.advance(&m.store, Duration::from_millis(6)) {
                window.request_animation_frame();
            }
            m.select_visible();
        }
        let perf = self.perf.clone();
        let start = self.process_start;
        let build_started = Instant::now();
        let main = self
            .render_discovery(&t, window, cx)
            .unwrap_or_else(|| match self.view {
                View::Topics => self.render_topics(&t, window, cx).into_any_element(),
                View::Messages => self.render_messages(&t, window, cx).into_any_element(),
                View::Groups => self.render_groups(&t, window, cx),
                View::GroupDetail => self.render_group_detail(&t, window, cx),
                View::Schemas => self.render_schemas(&t, window, cx),
                View::Subject => self.render_subject(&t, window, cx),
            });
        self.perf.borrow_mut().build_pending = build_started.elapsed().as_secs_f32() * 1000.0;
        let dialog = if self.manage.sheet.is_some() {
            self.render_sheet(&t, window, cx)
        } else if self.registry_dialog.is_some() {
            self.render_registry_dialog(&t, window, cx)
        } else if self.producer.is_some() {
            self.render_produce(&t, window, cx)
        } else if self.view == View::GroupDetail {
            self.render_dialog(&t, cx)
        } else {
            None
        };
        div()
            .id("kaf")
            .key_context("KafApp")
            .track_focus(&self.focus)
            .when(
                self.producer.is_none()
                    && self.read_pop.is_none()
                    && self.registry_dialog.is_none()
                    && self.manage.sheet.is_none(),
                |el| {
                    el.on_action(cx.listener(|this, _: &SchemaActions, w, cx| {
                        this.open_registry_dialog(w, cx)
                    }))
                    .on_action(cx.listener(|this, _: &CycleContext, _, cx| this.cycle_context(cx)))
                    .on_action(cx.listener(|this, _: &ToggleContract, _, cx| {
                        this.update_subject(cx, SubjectState::toggle_contract)
                    }))
                    .on_action(cx.listener(|this, _: &ToggleSchemaHistory, _, cx| {
                        this.toggle_schema_history(cx)
                    }))
                    .on_action(cx.listener(|this, _: &CycleSchemaMode, _, cx| {
                        this.update_subject(cx, SubjectState::cycle_mode)
                    }))
                    .on_action(cx.listener(|this, _: &ToggleDiffBaseline, _, cx| {
                        this.update_subject(cx, |s| s.set_baseline(!s.compare_latest))
                    }))
                    .on_action(cx.listener(|this, _: &ToggleDiffLines, _, cx| {
                        this.update_subject(cx, SubjectState::toggle_diff_lines)
                    }))
                    .on_action(cx.listener(|this, _: &PreviousReference, _, cx| {
                        this.update_subject(cx, |s| s.step_reference(-1))
                    }))
                    .on_action(cx.listener(|this, _: &NextReference, _, cx| {
                        this.update_subject(cx, |s| s.step_reference(1))
                    }))
                    .on_action(cx.listener(|this, _: &SchemaPageUp, _, cx| {
                        this.update_subject(cx, |s| s.page_content(-1))
                    }))
                    .on_action(cx.listener(|this, _: &SchemaPageDown, _, cx| {
                        this.update_subject(cx, |s| s.page_content(1))
                    }))
                    .on_action(cx.listener(|this, _: &SchemaStart, _, cx| {
                        this.update_subject(cx, |s| {
                            s.scroll.scroll_to_item_strict(0, ScrollStrategy::Top)
                        })
                    }))
                    .on_action(cx.listener(|this, _: &SchemaEnd, _, cx| {
                        this.update_subject(cx, |s| s.scroll.scroll_to_bottom())
                    }))
                    .on_action(cx.listener(Self::on_up))
                    .on_action(cx.listener(Self::on_down))
                    .on_action(cx.listener(Self::on_page_up))
                    .on_action(cx.listener(Self::on_page_down))
                    .on_action(cx.listener(Self::on_first))
                    .on_action(cx.listener(Self::on_last))
                    .on_action(cx.listener(Self::on_confirm))
                    .on_action(cx.listener(Self::on_back))
                    .on_action(cx.listener(Self::on_focus_filter))
                    .on_action(cx.listener(|this, _: &EditRead, w, cx| {
                        this.open_read(read::Kind::Start, w, cx)
                    }))
                    .on_action(cx.listener(Self::on_toggle_live))
                    .on_action(cx.listener(Self::on_toggle_palette))
                    .on_action(cx.listener(Self::on_toggle_theme))
                    .on_action(cx.listener(Self::on_toggle_detail))
                    .on_action(cx.listener(Self::on_copy))
                    .on_action(cx.listener(Self::on_go_topics))
                    .on_action(cx.listener(Self::on_go_groups))
                    .on_action(cx.listener(Self::on_go_schemas))
                    .on_action(cx.listener(Self::on_reset_offsets))
                    .on_action(cx.listener(Self::on_delete_offsets))
                    .on_action(cx.listener(Self::on_delete_group))
                    .on_action(cx.listener(Self::on_refresh))
                    .on_action(cx.listener(Self::on_next_change))
                    .on_action(cx.listener(Self::on_produce_or_previous))
                    .on_action(
                        cx.listener(|this, _: &ProduceCopy, w, cx| this.open_produce(true, w, cx)),
                    )
                    .on_action(cx.listener(Self::on_open_key_schema))
                    .on_action(cx.listener(Self::on_open_schema))
                },
            )
            .when(self.manage.discovery_type().is_some(), |el| {
                el.on_action(cx.listener(Self::on_go_topics))
                    .on_action(cx.listener(Self::on_go_groups))
                    .on_action(cx.listener(Self::on_go_schemas))
                    .on_action(cx.listener(Self::on_toggle_theme))
            })
            .on_action(cx.listener(|_, _: &Quit, _, cx| cx.quit()))
            .on_action(cx.listener(|this, _: &FocusSidebar, w, cx| {
                if this.read_pop.is_some() {
                    return;
                }
                w.focus(&this.sidebar_focus, cx);
                if this.manage.sel.is_none() {
                    this.sidebar_move(1, cx);
                }
                cx.notify();
            }))
            .when(
                matches!(
                    window.window_decorations(),
                    gpui::Decorations::Client { .. }
                ),
                |el| {
                    el.on_mouse_down(MouseButton::Left, |e, window, _| {
                        if let Some(edge) = resize_edge(e.position, window.viewport_size()) {
                            window.start_window_resize(edge);
                        }
                    })
                },
            )
            .size_full()
            .flex()
            .font_family(UI_FONT)
            .text_size(px(size::MD))
            .text_color(t.text)
            .bg(t.bg)
            .child(self.render_sidebar(&t, window, cx))
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .h_full()
                    .flex()
                    .flex_col()
                    .child(self.render_header(&t, window, cx))
                    .child(div().flex_1().min_h_0().flex().flex_col().child(main))
                    .when(self.manage.discovery_type().is_none(), |el| {
                        el.child(self.render_statusbar(&t))
                    }),
            )
            .children(dialog)
            .children(self.render_menu(&t, cx))
            .when(self.palette.is_some(), |el| {
                el.child(self.render_palette(&t, cx))
            })
            .when_some(self.toast.clone(), |el, (text, _)| {
                el.child(render_toast(&t, text, self.toast_notice.as_ref()))
            })
            .child(
                canvas(
                    |_, _, _| {},
                    move |_, _, _, _| perf.borrow_mut().painted(start),
                )
                .absolute()
                .size_0(),
            )
    }
}

fn render_toast(
    t: &Theme,
    text: SharedString,
    notice: Option<&(Notice, Option<SharedString>)>,
) -> AnyElement {
    let (ic, color) = match notice.map(|n| n.0) {
        None => (Icon::Copy, t.success),
        Some(Notice::Done) => (Icon::Check, t.success),
        Some(Notice::Error) => (Icon::Alert, t.danger),
        Some(Notice::Info) => (Icon::Activity, t.text_muted),
    };
    let detail = notice.and_then(|n| n.1.clone());
    div()
        .absolute()
        .bottom(px(44.))
        .left_0()
        .right_0()
        .flex()
        .justify_center()
        .child(
            div()
                .id("toast")
                .debug_selector(|| "toast".into())
                .role(if notice.is_some_and(|n| n.0 == Notice::Error) {
                    Role::Alert
                } else {
                    Role::Status
                })
                .max_w(px(640.))
                .px_3()
                .py_1p5()
                .min_h(px(32.))
                .flex()
                .items_center()
                .gap_2()
                .rounded(px(8.))
                .bg(t.surface_raised)
                .border_1()
                .border_color(t.border_strong)
                .shadow(vec![BoxShadow {
                    color: t.shadow,
                    offset: point(px(0.), px(6.)),
                    blur_radius: px(18.),
                    spread_radius: px(0.),
                    inset: false,
                }])
                .child(icon(ic, 13., color))
                .child(
                    div()
                        .flex()
                        .flex_col()
                        .min_w_0()
                        .child(text)
                        .children(detail.map(|d| {
                            div()
                                .text_size(px(size::XS))
                                .text_color(t.text_muted)
                                .child(d)
                        })),
                ),
        )
        .with_animation(
            "toast",
            Animation::new(Duration::from_millis(160)).with_easing(ease_out_quint()),
            |el, d| el.opacity(d).mb(px(-8. * (1. - d))),
        )
        .into_any_element()
}

impl KafApp {
    fn render_sidebar(&self, t: &Theme, w: &Window, cx: &mut Context<Self>) -> impl IntoElement {
        let section = |label: &str| {
            div()
                .px_4()
                .pt_4()
                .pb_1p5()
                .text_size(px(size::XS))
                .font_weight(FontWeight::MEDIUM)
                .text_color(t.text_faint)
                .child(label.to_string())
        };
        let clusters = self.render_cluster_items(t, w, cx);
        let nav = |id: &'static str,
                   ic: Icon,
                   label: &'static str,
                   active: bool,
                   count: Option<String>,
                   soon: bool| {
            let active = active && self.manage.discovery_type().is_none();
            div()
                .id(id)
                .mx_2()
                .px_2()
                .h(px(30.))
                .rounded(px(6.))
                .flex()
                .items_center()
                .gap_2p5()
                .role(Role::Link)
                .aria_label(label)
                .when(!soon, |el| el.cursor_pointer())
                .when(active, |el| el.bg(t.selection).text_color(t.text))
                .when(!active && !soon, |el| {
                    el.text_color(t.text_muted).hover(|s| s.bg(t.hover))
                })
                .when(soon, |el| el.text_color(t.text_faint))
                .child(icon(ic, 15., if active { t.accent } else { t.text_faint }))
                .child(div().flex_1().child(label))
                .children(count.map(|c| {
                    div()
                        .text_size(px(size::XS))
                        .text_color(t.text_muted)
                        .font_features(tnum())
                        .child(c)
                }))
                .when(soon, |el| {
                    el.child(
                        div()
                            .text_size(px(10.))
                            .text_color(t.text_faint)
                            .child("soon"),
                    )
                })
        };
        let in_topics = matches!(self.view, View::Topics)
            || (self.view == View::Messages
                && !matches!(self.return_to, Some(View::GroupDetail | View::Groups)));
        let in_groups = matches!(self.view, View::Groups | View::GroupDetail)
            || (self.view == View::Messages
                && matches!(self.return_to, Some(View::GroupDetail | View::Groups)));
        let in_schemas = matches!(self.view, View::Schemas | View::Subject);
        let group_count = self
            .groups
            .snapshot
            .as_ref()
            .map(|s| human_count(s.rows.len() as u64));
        let schema_count = self
            .schemas
            .snapshot
            .as_ref()
            .map(|s| human_count(s.subjects.len() as u64));
        let is_dark = t.mode == Mode::Dark;
        div()
            .w(px(SIDEBAR_W))
            .flex_none()
            .h_full()
            .flex()
            .flex_col()
            .bg(t.surface)
            .border_r_1()
            .border_color(t.border)
            .child(
                div()
                    .h(px(48.))
                    .flex_none()
                    .px_4()
                    .flex()
                    .items_center()
                    .justify_between()
                    .border_b_1()
                    .border_color(t.border)
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap_2()
                            .child(
                                gpui::img(crate::assets::logo(t.mode))
                                    .size(px(28.))
                                    .flex_none(),
                            )
                            .child(
                                div()
                                    .text_size(px(size::LG))
                                    .font_weight(FontWeight::SEMIBOLD)
                                    .child("kaf"),
                            ),
                    )
                    .child(
                        div()
                            .id("palette-btn")
                            .flex()
                            .items_center()
                            .gap_1()
                            .cursor_pointer()
                            .on_click(cx.listener(|this, _: &ClickEvent, window, cx| {
                                this.on_toggle_palette(&TogglePalette, window, cx)
                            }))
                            .child(kbd(t, "Ctrl"))
                            .child(kbd(t, "K")),
                    ),
            )
            .child(self.render_clusters_heading(t, cx))
            .child(
                self.sidebar_actions(
                    div()
                        .id("cluster-list")
                        .min_h(px(64.))
                        .overflow_y_scroll()
                        .pb_1()
                        .children(clusters),
                    cx,
                ),
            )
            .child(section("Browse"))
            .child(
                nav(
                    "nav-topics",
                    Icon::List,
                    "Topics",
                    in_topics,
                    Some(human_count(self.topics.len() as u64)),
                    false,
                )
                .on_click(
                    cx.listener(|this, _: &ClickEvent, w, cx| this.on_go_topics(&GoTopics, w, cx)),
                ),
            )
            .child(
                nav(
                    "nav-groups",
                    Icon::Users,
                    "Consumer groups",
                    in_groups,
                    group_count,
                    false,
                )
                .on_click(
                    cx.listener(|this, _: &ClickEvent, w, cx| this.on_go_groups(&GoGroups, w, cx)),
                ),
            )
            .child(
                nav(
                    "nav-schemas",
                    Icon::FileJson,
                    "Schemas",
                    in_schemas,
                    schema_count,
                    false,
                )
                .on_click(
                    cx.listener(|this, _: &ClickEvent, w, cx| {
                        this.on_go_schemas(&GoSchemas, w, cx)
                    }),
                ),
            )
            .child(nav("nav-nodes", Icon::Server, "Nodes", false, None, true))
            .child(div().flex_1())
            .child(
                div()
                    .px_4()
                    .py_2()
                    .border_t_1()
                    .border_color(t.border)
                    .flex()
                    .items_center()
                    .justify_between()
                    .child(
                        div()
                            .text_size(px(size::XS))
                            .text_color(t.text_faint)
                            .min_w_0()
                            .truncate()
                            .child(self.config_label.clone()),
                    )
                    .child(
                        div()
                            .id("theme")
                            .role(Role::Button)
                            .aria_label("Toggle light or dark theme")
                            .size(px(28.))
                            .rounded(px(6.))
                            .flex()
                            .items_center()
                            .justify_center()
                            .cursor_pointer()
                            .hover(|s| s.bg(t.hover))
                            .on_click(
                                cx.listener(|this, _: &ClickEvent, _, cx| this.toggle_theme(cx)),
                            )
                            .child(icon(
                                if is_dark { Icon::Sun } else { Icon::Moon },
                                15.,
                                t.text_muted,
                            )),
                    ),
            )
    }

    fn render_header(
        &self,
        t: &Theme,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        // Client-side decorations (e.g. GNOME): the header is the title bar.
        let csd = matches!(
            window.window_decorations(),
            gpui::Decorations::Client { .. }
        );
        let c = &self.clusters[self.cluster];
        let accent = match c.env {
            Env::Prod => t.danger,
            Env::Staging => t.warning,
            Env::Dev => t.accent,
        };
        let crumb = |label: String, strong: bool| {
            div()
                .when(strong, |el| {
                    el.text_color(t.text).font_weight(FontWeight::MEDIUM)
                })
                .when(!strong, |el| el.text_color(t.text_muted))
                .child(label)
        };
        let sep = || icon(Icon::ChevronRight, 13., t.text_faint);
        let mut bar = div()
            .flex()
            .items_center()
            .gap_1p5()
            .child(status_dot(accent))
            .child(crumb(c.name.clone(), false))
            .child(sep());
        let jumped =
            self.view == View::Messages && matches!(self.return_to, Some(View::GroupDetail));
        let (section, section_active) = match self.view {
            View::Topics | View::Messages if !jumped => ("Topics", self.view == View::Topics),
            View::Groups | View::GroupDetail | View::Messages => {
                ("Consumer groups", self.view == View::Groups)
            }
            View::Schemas | View::Subject => ("Schemas", self.view == View::Schemas),
            _ => ("Topics", false),
        };
        bar = bar.child(
            div()
                .id("crumb-section")
                .cursor_pointer()
                .on_click(cx.listener(|this, _: &ClickEvent, w, cx| match this.view {
                    View::Groups | View::GroupDetail => this.show_groups(w, cx),
                    View::Schemas | View::Subject => this.show_schemas(w, cx),
                    View::Messages if matches!(this.return_to, Some(View::GroupDetail)) => {
                        this.show_groups(w, cx)
                    }
                    _ => this.on_go_topics(&GoTopics, w, cx),
                }))
                .child(crumb(section.into(), section_active)),
        );
        if (matches!(self.view, View::GroupDetail) || jumped)
            && let Some(g) = &self.group_detail
        {
            bar = bar.child(sep()).child(
                div()
                    .id("crumb-group")
                    .cursor_pointer()
                    .on_click(cx.listener(|this, _: &ClickEvent, w, cx| {
                        this.leave_messages();
                        this.return_to = None;
                        this.view = View::GroupDetail;
                        window_focus_browse(this, w, cx);
                        cx.notify();
                    }))
                    .child(crumb(g.name.clone(), self.view == View::GroupDetail)),
            );
        }
        if self.view == View::Subject
            && let Some(sj) = &self.subject
        {
            bar = bar.child(sep()).child(crumb(sj.name.clone(), true));
        }
        if let (View::Messages, Some(m)) = (self.view, self.msgs.as_ref()) {
            bar = bar.child(sep()).child(crumb(m.topic.name.clone(), true));
        }
        let discovery = self.manage.discovery_type();
        if let Some(kind) = discovery {
            bar = div()
                .flex()
                .items_center()
                .gap_1p5()
                .child(crumb("Clusters".into(), false))
                .child(sep())
                .child(crumb(kaf_core::manage::view::type_label(kind).into(), true));
        }
        let live = self
            .msgs
            .as_ref()
            .filter(|_| self.view == View::Messages && discovery.is_none())
            .map(|m| {
                if !m.read.follows() {
                    return widgets::chip(t, Some(Icon::Database), "Snapshot").into_any_element();
                }
                let on = m.live && m.can_tail();
                div()
                    .id("live")
                    .role(Role::Switch)
                    .aria_label("Live tail")
                    .aria_toggled(if on { Toggled::True } else { Toggled::False })
                    .h(px(28.))
                    .px_2p5()
                    .rounded(px(6.))
                    .flex()
                    .items_center()
                    .gap_2()
                    .cursor_pointer()
                    .border_1()
                    .when(on, |el| {
                        el.bg(t.success.opacity(0.12))
                            .border_color(t.success.opacity(0.35))
                            .text_color(t.success)
                    })
                    .when(!on, |el| {
                        el.border_color(t.border_strong)
                            .text_color(t.text_muted)
                            .hover(|s| s.bg(t.hover))
                    })
                    .on_click(cx.listener(|this, _: &ClickEvent, window, cx| {
                        this.on_toggle_live(&ToggleLive, window, cx)
                    }))
                    .child(if on {
                        status_dot(t.success)
                            .with_animation(
                                "live-dot",
                                Animation::new(Duration::from_millis(1200))
                                    .repeat()
                                    .with_easing(pulsating_between(0.35, 1.0)),
                                |el, d| el.opacity(d),
                            )
                            .into_any_element()
                    } else {
                        icon(Icon::Play, 12., t.text_muted).into_any_element()
                    })
                    .child(div().font_weight(FontWeight::MEDIUM).child(if on {
                        "Live"
                    } else if !m.can_tail() {
                        "Tail stopped"
                    } else {
                        "Live tail"
                    }))
                    .child(kbd(t, "F"))
                    .into_any_element()
            });
        let control = |id: &'static str, ic: Icon, label: &'static str| {
            div()
                .id(id)
                .role(Role::Button)
                .aria_label(label)
                .size(px(28.))
                .rounded(px(6.))
                .flex()
                .items_center()
                .justify_center()
                .cursor_pointer()
                .hover(|s| s.bg(t.hover))
                .on_mouse_down(MouseButton::Left, |_, _, cx| cx.stop_propagation())
                .child(icon(ic, 14., t.text_muted))
        };
        let controls = csd.then(|| {
            div()
                .flex()
                .items_center()
                .gap_1()
                .ml_2()
                .child(
                    control("win-min", Icon::Minus, "Minimize")
                        .on_click(|_, window, _| window.minimize_window()),
                )
                .child(
                    control("win-max", Icon::Square, "Maximize")
                        .on_click(|_, window, _| window.zoom_window()),
                )
                .child(
                    control("win-close", Icon::X, "Close")
                        .on_click(|_, window, _| window.remove_window()),
                )
        });
        div()
            .id("header")
            .h(px(48.))
            .flex_none()
            .px_4()
            .flex()
            .items_center()
            .justify_between()
            .border_b_1()
            .border_color(t.border)
            .relative()
            .when(csd, |el| {
                el.on_mouse_down(MouseButton::Left, |e, window, _| {
                    if e.click_count == 2 {
                        window.zoom_window();
                    } else {
                        window.start_window_move();
                    }
                })
                .on_mouse_down(MouseButton::Right, |e, window, _| {
                    window.show_window_menu(e.position)
                })
            })
            .when(c.env == Env::Prod && discovery.is_none(), |el| {
                el.child(
                    div()
                        .absolute()
                        .top_0()
                        .left_0()
                        .right_0()
                        .h(px(2.))
                        .bg(accent),
                )
            })
            .child(bar)
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap_2()
                    .children(live)
                    .children(controls),
            )
    }

    fn render_statusbar(&self, t: &Theme) -> impl IntoElement {
        let perf = self.perf.borrow();
        let mut left: Vec<AnyElement> = Vec::new();
        let item = |dot: Hsla, label: String| {
            div()
                .flex()
                .items_center()
                .gap_1p5()
                .child(status_dot(dot))
                .child(label)
                .into_any_element()
        };
        left.push(match &self.statuses[self.cluster] {
            Status::Ok { .. } if self.offline[self.cluster].is_some() => item(
                t.danger,
                format!(
                    "Offline · {}",
                    self.offline[self.cluster].as_deref().unwrap_or("")
                ),
            ),
            Status::Ok {
                brokers,
                latency_ms,
            } => item(
                t.success,
                format!("Connected · {brokers} brokers · {latency_ms} ms"),
            ),
            Status::Connecting => item(t.warning, "Connecting…".into()),
            Status::Err(_) => item(t.danger, "Unreachable".into()),
        });
        if let (View::Messages, Some(m)) = (self.view, self.msgs.as_ref()) {
            left.push(
                div()
                    .child(format!("{} records", human_count(m.store.len() as u64)))
                    .into_any_element(),
            );
            left.push(
                div()
                    .child(human_bytes(m.store.heap_bytes() as u64))
                    .into_any_element(),
            );
            let r = m.rate.rate();
            if r > 0.0 {
                left.push(
                    div()
                        .child(format!("{}/s", human_count(r as u64)))
                        .into_any_element(),
                );
            }
            if let Some(lt) = m.load_time {
                left.push(
                    div()
                        .child(format!("loaded in {} ms", lt.as_millis()))
                        .into_any_element(),
                );
            }
        }
        div()
            .h(px(26.))
            .flex_none()
            .px_3()
            .flex()
            .items_center()
            .justify_between()
            .border_t_1()
            .border_color(t.border)
            .bg(t.surface)
            .text_size(px(size::XS))
            .text_color(t.text_muted)
            .font_features(tnum())
            .child(div().flex().items_center().gap_4().children(left))
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap_4()
                    .child(format!("frame {:.1} ms", perf.avg_cpu()))
                    .child(format!("RSS {}", human_bytes(rss_bytes()))),
            )
    }

    fn render_toolbar(
        &self,
        t: &Theme,
        input: &Entity<TextInput>,
        left: AnyElement,
        right: Option<AnyElement>,
        window: &Window,
        cx: &App,
    ) -> AnyElement {
        let focused = input.read(cx).focus_handle(cx).is_focused(window);
        div()
            .h(px(56.))
            .flex_none()
            .px_6()
            .flex()
            .items_center()
            .gap_3()
            .child(left)
            .child(div().flex_1())
            .children(right)
            .child(
                div()
                    .w(px(320.))
                    .h(px(30.))
                    .px_2p5()
                    .flex()
                    .items_center()
                    .gap_2()
                    .rounded(px(6.))
                    .border_1()
                    .bg(t.surface)
                    .when(focused, |el| {
                        el.border_color(t.accent).shadow(vec![BoxShadow {
                            color: t.accent.opacity(0.18),
                            offset: point(px(0.), px(0.)),
                            blur_radius: px(0.),
                            spread_radius: px(3.),
                            inset: false,
                        }])
                    })
                    .when(!focused, |el| el.border_color(t.border_strong))
                    .child(icon(Icon::Search, 14., t.text_faint))
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .line_height(px(18.))
                            .child(input.clone()),
                    )
                    .when(!focused && input.read(cx).text().is_empty(), |el| {
                        el.child(kbd(t, "/"))
                    }),
            )
            .into_any_element()
    }

    fn render_topics(
        &self,
        t: &Theme,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let title = div()
            .flex()
            .items_baseline()
            .gap_2()
            .child(
                div()
                    .text_size(px(size::XL))
                    .font_weight(FontWeight::SEMIBOLD)
                    .child("Topics"),
            )
            .child(div().text_color(t.text_muted).font_features(tnum()).child(
                if self.topic_view.len() == self.topics.len() {
                    format_thousands(self.topics.len() as u64)
                } else {
                    format!(
                        "{} of {}",
                        format_thousands(self.topic_view.len() as u64),
                        format_thousands(self.topics.len() as u64)
                    )
                },
            ))
            .when_some(self.topics_elapsed, |el, e| {
                el.child(
                    div()
                        .text_size(px(size::XS))
                        .text_color(t.text_faint)
                        .child(format!("listed in {} ms", e.as_millis())),
                )
            });
        let header = div()
            .h(px(30.))
            .flex_none()
            .px_4()
            .mx_2()
            .flex()
            .items_center()
            .gap_4()
            .border_b_1()
            .border_color(t.border)
            .text_size(px(size::XS))
            .font_weight(FontWeight::MEDIUM)
            .text_color(t.text_faint)
            .child(div().flex_1().pl(px(24.)).child("Name"))
            .child(div().w(px(80.)).text_right().child("Partitions"))
            .child(div().w(px(70.)).text_right().child("Replicas"))
            .child(div().w(px(90.)).text_right().child("Records"))
            .child(div().w(px(130.)).text_right().child("Throughput"));
        let body: AnyElement = if self.topics_loading {
            skeleton(t, 14).into_any_element()
        } else if let Some(e) = &self.topics_error {
            empty_state(t, Icon::Server, "Cannot reach this cluster", e, Some("Check the address and your network, then select the cluster again. kaf doctor diagnoses connection problems.")).into_any_element()
        } else if self.topics.is_empty() {
            empty_state(
                t,
                Icon::List,
                "No topics yet",
                "This cluster has no topics.",
                Some("Create one with: kaf topic create <name>"),
            )
            .into_any_element()
        } else if self.topic_view.is_empty() {
            empty_state(
                t,
                Icon::Search,
                "No matching topics",
                "Nothing matches this filter.",
                Some("Press Esc to clear it."),
            )
            .into_any_element()
        } else {
            uniform_list(
                "topics",
                self.topic_view.len(),
                cx.processor(|this, range: Range<usize>, _window, cx| {
                    let t = cx.global::<Theme>().clone();
                    range
                        .map(|vi| this.render_topic_row(&t, vi, cx))
                        .collect::<Vec<_>>()
                }),
            )
            .track_scroll(&self.topic_scroll)
            .flex_1()
            .into_any_element()
        };
        let toolbar = self.render_toolbar(
            t,
            &self.topic_filter,
            title.into_any_element(),
            Some(self.produce_button(t, false, cx)),
            window,
            cx,
        );
        div()
            .flex_1()
            .min_h_0()
            .flex()
            .flex_col()
            .child(toolbar)
            .child(
                div()
                    .id("topics-view")
                    .key_context("Browse")
                    .track_focus(&self.browse_focus)
                    .flex_1()
                    .min_h_0()
                    .flex()
                    .flex_col()
                    .child(header)
                    .child(
                        div()
                            .flex_1()
                            .min_h_0()
                            .flex()
                            .flex_col()
                            .pt_1()
                            .child(body),
                    ),
            )
    }

    fn render_topic_row(&self, t: &Theme, vi: usize, cx: &mut Context<Self>) -> AnyElement {
        let (ix, positions) = &self.topic_view[vi];
        let topic = &self.topics[*ix as usize];
        let selected = vi == self.topic_sel;
        let ix = *ix as usize;
        let rate = topic.rate;
        let row = div()
            .id(("topic", vi))
            .role(Role::Row)
            .aria_label(format!(
                "Topic {}, {} partitions",
                topic.name, topic.partitions
            ))
            .aria_selected(selected)
            .w_full()
            .h(px(TOPIC_ROW_H))
            .px_4()
            .flex()
            .items_center()
            .gap_4()
            .rounded(px(6.))
            .cursor_pointer()
            .when(selected, |el| el.bg(t.selection))
            .when(!selected, |el| el.hover(|s| s.bg(t.hover)))
            .on_click(cx.listener(move |this, e: &ClickEvent, window, cx| {
                this.topic_sel = vi;
                if e.click_count() >= 2 {
                    this.open_topic(ix, cx);
                }
                window.focus(&this.browse_focus, cx);
                cx.notify();
            }))
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .flex()
                    .items_center()
                    .gap_2p5()
                    .child(icon(
                        Icon::Hash,
                        14.,
                        if selected { t.accent } else { t.text_faint },
                    ))
                    .child(
                        div()
                            .truncate()
                            .child(highlighted(&topic.name, positions, t.accent)),
                    ),
            )
            .child(
                div()
                    .w(px(80.))
                    .text_right()
                    .font_features(tnum())
                    .text_color(t.text_muted)
                    .child(topic.partitions.to_string()),
            )
            .child(
                div()
                    .w(px(70.))
                    .text_right()
                    .font_features(tnum())
                    .when(topic.replicas < 2, |el| el.text_color(t.warning))
                    .when(topic.replicas >= 2, |el| el.text_color(t.text_muted))
                    .child(topic.replicas.to_string()),
            )
            .child(
                div()
                    .w(px(90.))
                    .text_right()
                    .font_features(tnum())
                    .child(topic.records.map_or("—".to_string(), human_count)),
            )
            .child(
                div()
                    .w(px(130.))
                    .flex()
                    .items_center()
                    .justify_end()
                    .gap_2()
                    .child(sparkline(t, &topic.spark, rate.unwrap_or(0.0) > 0.0))
                    .child(
                        div()
                            .w(px(52.))
                            .text_right()
                            .font_features(tnum())
                            .text_color(t.text_muted)
                            .child(rate.map_or("—".to_string(), |r| {
                                if r == 0.0 {
                                    "idle".into()
                                } else {
                                    format!("{}/s", human_count(r as u64))
                                }
                            })),
                    ),
            );
        div().w_full().px_2().child(row).into_any_element()
    }
}

fn format_thousands(n: u64) -> String {
    let s = n.to_string();
    let mut out = String::new();
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (s.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

fn sparkline(t: &Theme, v: &[u8; 12], active: bool) -> Div {
    div()
        .h(px(16.))
        .flex()
        .items_end()
        .gap(px(1.))
        .children(v.iter().map(|&h| {
            div()
                .w(px(3.))
                .h(px(2. + h as f32 * 2.))
                .rounded(px(1.))
                .bg(if active {
                    t.accent.opacity(0.35 + h as f32 * 0.09)
                } else {
                    t.border_strong
                })
        }))
}

fn skeleton(t: &Theme, rows: usize) -> Div {
    div()
        .px_6()
        .pt_2()
        .flex()
        .flex_col()
        .gap_3()
        .children((0..rows).map(|i| {
            div()
                .flex()
                .gap_4()
                .child(
                    div()
                        .h(px(12.))
                        .w(px(180. + (i * 37 % 160) as f32))
                        .rounded(px(4.))
                        .bg(t.surface_raised),
                )
                .child(div().flex_1())
                .child(
                    div()
                        .h(px(12.))
                        .w(px(60.))
                        .rounded(px(4.))
                        .bg(t.surface_raised),
                )
                .with_animation(
                    ("sk", i),
                    Animation::new(Duration::from_millis(1100))
                        .repeat()
                        .with_easing(pulsating_between(0.4, 1.0)),
                    |el, d| el.opacity(d),
                )
        }))
}

fn empty_state(t: &Theme, ic: Icon, title: &str, body: &str, hint: Option<&str>) -> Div {
    div().flex_1().flex().items_center().justify_center().child(
        div()
            .max_w(px(420.))
            .flex()
            .flex_col()
            .items_center()
            .gap_2()
            .child(
                div()
                    .size(px(44.))
                    .rounded(px(10.))
                    .bg(t.surface_raised)
                    .border_1()
                    .border_color(t.border)
                    .flex()
                    .items_center()
                    .justify_center()
                    .child(icon(ic, 20., t.text_muted)),
            )
            .child(
                div()
                    .pt_2()
                    .text_size(px(size::LG))
                    .font_weight(FontWeight::SEMIBOLD)
                    .child(title.to_string()),
            )
            .child(
                div()
                    .text_color(t.text_muted)
                    .text_center()
                    .debug_selector(|| body.to_string())
                    .child(body.to_string()),
            )
            .children(hint.map(|h| {
                div()
                    .text_size(px(size::SM))
                    .text_color(t.text_faint)
                    .text_center()
                    .debug_selector(|| h.to_string())
                    .child(h.to_string())
            })),
    )
}

fn fmt_time(tz: &jiff::tz::TimeZone, ms: i64) -> (String, String) {
    match jiff::Timestamp::from_millisecond(ms) {
        Ok(ts) => {
            let z = ts.to_zoned_datetime(tz.clone());
            (
                z.strftime("%m-%d").to_string(),
                format!("{}.{:03}", z.strftime("%H:%M:%S"), ms.rem_euclid(1000)),
            )
        }
        Err(_) => (String::new(), ms.to_string()),
    }
}

const MAX_DETAIL_HEADERS: usize = 100;

fn detail_header_value(h: &kaf_core::client::Header) -> String {
    match h.value.as_deref() {
        None => "∅ null".into(),
        Some(v) if kaf_core::record_codec::is_schema_header(&h.key) => {
            format!("{} bytes · schema ID", v.len())
        }
        Some(v) => preview(Some(v), 128).0,
    }
}

fn preview(bytes: Option<&[u8]>, max: usize) -> (String, bool) {
    match bytes {
        None => ("null".into(), false),
        Some(b) => {
            let cut = &b[..b.len().min(max)];
            let mut s = String::from_utf8_lossy(cut).into_owned();
            s = s.replace(['\n', '\r', '\t'], " ");
            let is_json = matches!(
                b.iter().find(|c| !c.is_ascii_whitespace()),
                Some(b'{' | b'[')
            );
            (s, is_json)
        }
    }
}

impl KafApp {
    fn render_messages(
        &mut self,
        t: &Theme,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> impl IntoElement {
        let tz = self.tz.clone();
        let m = self.msgs.as_mut().expect("messages view");
        if m.live && !m.follow && m.scroll.is_scrolled_to_end() == Some(true) {
            m.follow = true;
            m.unseen = 0;
        }
        let m = self.msgs.as_ref().expect("messages view");
        let chip = |ic: Icon, label: String| {
            div()
                .h(px(22.))
                .px_2()
                .flex()
                .items_center()
                .gap_1p5()
                .rounded(px(5.))
                .bg(t.surface_raised)
                .border_1()
                .border_color(t.border)
                .text_size(px(size::XS))
                .text_color(t.text_muted)
                .font_features(tnum())
                .child(icon(ic, 12., t.text_faint))
                .child(label)
        };
        let title = div()
            .min_w_0()
            .overflow_hidden()
            .whitespace_nowrap()
            .flex()
            .items_center()
            .gap_3()
            .child(
                div()
                    .truncate()
                    .text_size(px(size::XL))
                    .font_weight(FontWeight::SEMIBOLD)
                    .child(m.topic.name.clone()),
            )
            .children(m.focus.as_ref().map(|(p, o, g)| {
                div()
                    .h(px(22.))
                    .px_2()
                    .flex()
                    .items_center()
                    .gap_1p5()
                    .rounded(px(5.))
                    .bg(t.selection)
                    .border_1()
                    .border_color(t.selection_border)
                    .text_size(px(size::XS))
                    .text_color(t.text)
                    .font_features(tnum())
                    .child(icon(Icon::Users, 12., t.accent))
                    .child(format!(
                        "{g} at partition {p}, offset {}",
                        format_thousands(*o as u64)
                    ))
            }))
            .child(chip(
                Icon::Database,
                format!("{} buffered", human_count(m.store.len() as u64)),
            ))
            .when(!m.loaded, |el| {
                el.child(
                    div()
                        .text_size(px(size::XS))
                        .text_color(t.text_muted)
                        .child("Loading…")
                        .with_animation(
                            "loading",
                            Animation::new(Duration::from_millis(900))
                                .repeat()
                                .with_easing(pulsating_between(0.4, 1.0)),
                            |el, d| el.opacity(d),
                        ),
                )
            });
        let match_info = m.filter.is_active().then(|| {
            let done = m.filter.scanned >= m.store.len();
            let text = if done {
                format!(
                    "{} of {}",
                    format_thousands(m.filter.matches.len() as u64),
                    format_thousands(m.store.len() as u64)
                )
            } else {
                format!(
                    "{} matches · {}%",
                    format_thousands(m.filter.matches.len() as u64),
                    m.filter.scanned * 100 / m.store.len().max(1)
                )
            };
            div()
                .text_size(px(size::XS))
                .text_color(t.text_muted)
                .font_features(tnum())
                .child(text)
                .into_any_element()
        });
        let toolbar = div()
            .h(px(56.))
            .flex_none()
            .px_6()
            .flex()
            .items_center()
            .gap_3()
            .child(title)
            .child(div().flex_1())
            .child(self.produce_button(t, false, cx));
        let filter_row = self.filter_row(t, match_info, window, cx);

        let header = div()
            .h(px(30.))
            .flex_none()
            .px_4()
            .flex()
            .items_center()
            .gap_4()
            .border_b_1()
            .border_color(t.border)
            .text_size(px(size::XS))
            .font_weight(FontWeight::MEDIUM)
            .text_color(t.text_faint)
            .child(div().w(px(150.)).child("Time"))
            .child(div().w(px(36.)).child("Part"))
            .child(div().w(px(76.)).text_right().child("Offset"))
            .child(div().w(px(150.)).child("Key"))
            .when(m.store.chips > 0, |el| {
                el.child(div().w(px(100.)).flex_none().child("Schema"))
            })
            .child(div().flex_1().child("Value"));
        let count = m.visible_len();
        let body: AnyElement = if let Some(e) = m.error.as_ref().filter(|_| m.store.len() == 0) {
            empty_state(
                t,
                Icon::Radio,
                "Cannot read this topic",
                e,
                Some("Check ACLs (Read on topic) and that the cluster is reachable."),
            )
            .into_any_element()
        } else if count == 0 && !m.loaded {
            skeleton(t, 18).into_any_element()
        } else if count == 0 && m.store.len() > 0 && m.filter.is_active() {
            empty_state(
                t,
                Icon::Filter,
                "No matching records",
                if m.filter.scanned < m.store.len() {
                    "Still scanning…"
                } else {
                    "Nothing in the buffer matches this filter."
                },
                Some("Press Esc to clear the filter."),
            )
            .into_any_element()
        } else if count == 0 {
            empty_state(
                t,
                Icon::Radio,
                "No records",
                if m.live {
                    "Waiting for new records."
                } else {
                    "Nothing in the selected range."
                },
                Some("Press Q to read from elsewhere."),
            )
            .into_any_element()
        } else {
            uniform_list(
                "records",
                count,
                cx.processor(move |this, range: Range<usize>, _window, cx| {
                    let t = cx.global::<Theme>().clone();
                    range
                        .map(|vi| this.render_record_row(&t, &tz, vi, cx))
                        .collect::<Vec<_>>()
                }),
            )
            .track_scroll(&m.scroll)
            .flex_1()
            .into_any_element()
        };
        let jump = (m.live && !m.follow).then(|| {
            div()
                .absolute()
                .bottom(px(16.))
                .left_0()
                .right_0()
                .flex()
                .justify_center()
                .child(
                    div()
                        .id("jump")
                        .h(px(30.))
                        .px_3()
                        .flex()
                        .items_center()
                        .gap_2()
                        .rounded_full()
                        .bg(t.accent)
                        .text_color(t.accent_text)
                        .font_weight(FontWeight::MEDIUM)
                        .cursor_pointer()
                        .shadow(vec![BoxShadow {
                            color: t.shadow,
                            offset: point(px(0.), px(4.)),
                            blur_radius: px(14.),
                            spread_radius: px(0.),
                            inset: false,
                        }])
                        .on_click(cx.listener(|this, _: &ClickEvent, _, cx| {
                            if let Some(m) = this.msgs.as_mut() {
                                m.follow = true;
                                m.unseen = 0;
                                m.scroll.scroll_to_bottom();
                            }
                            cx.notify();
                        }))
                        .child(icon(Icon::ArrowDownToLine, 14., t.accent_text))
                        .child(if m.unseen > 0 {
                            format!("{} new · Jump to latest", human_count(m.unseen as u64))
                        } else {
                            "Jump to latest".into()
                        }),
                )
        });
        let table = div()
            .flex_1()
            .min_w_0()
            .flex()
            .flex_col()
            .relative()
            .on_scroll(cx.listener(|this, e: &ScrollEvent, _, cx| {
                if let Some(m) = this.msgs.as_mut()
                    && e.delta.pixel_delta(px(ROW_H)).y > px(0.)
                    && m.follow
                    && m.live
                {
                    m.follow = false;
                    cx.notify();
                }
            }))
            .child(header)
            .child(
                div()
                    .flex_1()
                    .min_h_0()
                    .flex()
                    .flex_col()
                    .when(count > 0, |el| el.font_family(MONO_FONT))
                    .text_size(px(size::SM))
                    .child(body),
            )
            .children(jump);
        let detail = (m.show_detail && count > 0).then(|| self.render_detail(t, cx));
        div()
            .flex_1()
            .min_h_0()
            .flex()
            .flex_col()
            .child(toolbar)
            .child(self.read_bar(m, t, window, cx))
            .child(filter_row)
            .children(
                m.tail_notice()
                    .filter(|_| m.error.is_none() || m.store.len() > 0)
                    .map(|notice| widgets::banner(t, t.warning, Icon::Radio, &notice, None)),
            )
            .child(
                div()
                    .id("messages-view")
                    .key_context("Browse")
                    .track_focus(&self.browse_focus)
                    .flex_1()
                    .min_h_0()
                    .flex()
                    .border_t_1()
                    .border_color(t.border)
                    .child(table)
                    .children(detail),
            )
    }

    fn render_record_row(
        &self,
        t: &Theme,
        tz: &jiff::tz::TimeZone,
        vi: usize,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let m = self.msgs.as_ref().expect("open");
        let ix = m.visible_to_store(vi);
        let Some(r) = m.store.get(ix) else {
            return div().into_any_element();
        };
        let selected = m.sel == Some(ix);
        let (date, time) = fmt_time(tz, r.meta.timestamp);
        let (key, _) = preview(r.key, 64);
        // ~170 characters fit the value column at 1080p; shaping more is wasted work, and
        // with a live tail every visible row is new each frame.
        let (val, is_json) = preview(r.value, 180);
        let mut extra = Vec::new();
        if let Some(re) = m.filter.regex() {
            for mm in re.find_iter(val.as_bytes()).take(8) {
                if val.is_char_boundary(mm.start()) && val.is_char_boundary(mm.end()) {
                    extra.push((mm.start()..mm.end(), t.match_highlight()));
                }
            }
        }
        let spans = if is_json {
            json::highlight(&val)
        } else {
            Vec::new()
        };
        let value_el = if r.value.is_none() {
            div()
                .text_color(t.text_faint)
                .italic()
                .child("null (tombstone)")
                .into_any_element()
        } else {
            json_text_with(t, val, &spans, extra, true).into_any_element()
        };
        let pc = t.partition_color(r.meta.partition);
        div()
            .id(("rec", vi))
            .role(Role::Row)
            .aria_label(format!(
                "Partition {} offset {}",
                r.meta.partition, r.meta.offset
            ))
            .aria_selected(selected)
            .w_full()
            .h(px(ROW_H))
            .px_4()
            .flex()
            .items_center()
            .gap_4()
            .cursor_pointer()
            .border_b_1()
            .border_color(t.border.opacity(0.5))
            .when(selected, |el| el.bg(t.selection))
            .when(!selected, |el| el.hover(|s| s.bg(t.hover)))
            .relative()
            .when(selected, |el| {
                el.child(
                    div()
                        .absolute()
                        .left_0()
                        .top_0()
                        .bottom_0()
                        .w(px(2.))
                        .bg(t.accent),
                )
            })
            .on_click(cx.listener(move |this, _: &ClickEvent, window, cx| {
                if let Some(m) = this.msgs.as_mut() {
                    m.sel = Some(ix);
                    m.detail = Detail::new(&m.store, ix);
                    m.show_detail = true;
                }
                window.focus(&this.browse_focus, cx);
                cx.notify();
            }))
            .child(
                div()
                    .w(px(150.))
                    .flex()
                    .gap_1p5()
                    .font_features(tnum())
                    .child(div().text_color(t.text_faint).child(date))
                    .child(div().text_color(t.text_muted).child(time)),
            )
            .child(
                div()
                    .w(px(36.))
                    .flex()
                    .items_center()
                    .gap_1p5()
                    .child(div().size(px(6.)).rounded(px(2.)).bg(pc))
                    .child(
                        div()
                            .text_color(t.text_muted)
                            .font_features(tnum())
                            .child(r.meta.partition.to_string()),
                    ),
            )
            .child(
                div()
                    .w(px(76.))
                    .text_right()
                    .font_features(tnum())
                    .text_color(t.text_muted)
                    .child(r.meta.offset.to_string()),
            )
            .child(
                div()
                    .w(px(150.))
                    .truncate()
                    .text_color(if r.key.is_some() {
                        t.text
                    } else {
                        t.text_faint
                    })
                    .child(key),
            )
            .when(m.store.chips > 0, |el| {
                el.child(
                    div().w(px(100.)).flex_none().flex().gap_1().children(
                        [("K", &r.meta.key_chip), ("V", &r.meta.value_chip)]
                            .into_iter()
                            .filter_map(|(side, c)| {
                                let c = c.as_ref()?;
                                let text =
                                    if r.meta.key_chip.is_some() && r.meta.value_chip.is_some() {
                                        format!(
                                            "{side} {}",
                                            if c.format == "protobuf" {
                                                "pb"
                                            } else {
                                                &c.format
                                            }
                                        )
                                    } else if side == "K" {
                                        format!("K {}", c.short())
                                    } else {
                                        c.short()
                                    };
                                let color = schemas::format_color(t, &c.format);
                                Some(
                                    div()
                                        .h(px(18.))
                                        .px_1()
                                        .rounded(px(4.))
                                        .bg(color.opacity(PILL_TINT))
                                        .text_color(color)
                                        .text_size(px(size::XS))
                                        .font_family(UI_FONT)
                                        .truncate()
                                        .child(text),
                                )
                            }),
                    ),
                )
            })
            .child(div().flex_1().min_w_0().truncate().child(value_el))
            .into_any_element()
    }

    fn render_detail(&self, t: &Theme, cx: &mut Context<Self>) -> AnyElement {
        let m = self.msgs.as_ref().expect("open");
        let shell = div()
            .w(px(DETAIL_W))
            .flex_none()
            .h_full()
            .flex()
            .flex_col()
            .border_l_1()
            .border_color(t.border)
            .bg(t.surface);
        let Some(d) = m.detail.as_ref() else {
            return shell
                .child(empty_state(
                    t,
                    Icon::Braces,
                    "No record selected",
                    "Select a record to see its key, headers and value.",
                    Some("Use ↑ ↓ or j k to move."),
                ))
                .into_any_element();
        };
        let Some(r) = m.store.get(d.ix) else {
            return shell.into_any_element();
        };
        let (date, time) = fmt_time(&self.tz, r.meta.timestamp);
        let row = |label: &str, value: AnyElement| {
            div()
                .flex()
                .items_start()
                .gap_3()
                .min_h(px(22.))
                .child(
                    div()
                        .w(px(84.))
                        .flex_none()
                        .text_color(t.text_faint)
                        .child(label.to_string()),
                )
                .child(div().flex_1().min_w_0().child(value))
        };
        let mono = |s: String| {
            div()
                .font_family(MONO_FONT)
                .text_size(px(size::SM))
                .font_features(tnum())
                .child(s)
                .into_any_element()
        };
        let pc = t.partition_color(r.meta.partition);
        let notice = |text: &'static str| {
            div()
                .text_color(t.warning)
                .debug_selector(|| text.to_string())
                .child(text)
        };
        let headers = r.meta.headers.as_ref().map(|h| {
            div()
                .flex()
                .flex_col()
                .gap_1()
                .children(h.iter().take(MAX_DETAIL_HEADERS).enumerate().map(|(i, h)| {
                    let v = detail_header_value(h);
                    div()
                        .debug_selector(|| format!("detail-header-{i}"))
                        .flex()
                        .gap_2()
                        .font_family(MONO_FONT)
                        .text_size(px(size::SM))
                        .child(
                            div()
                                .debug_selector(|| format!("detail-header-key-{i}"))
                                .text_color(t.syn_key)
                                .truncate()
                                .child(h.key.clone()),
                        )
                        .child(
                            div()
                                .debug_selector(|| format!("detail-header-value-{i}"))
                                .min_w_0()
                                .truncate()
                                .text_color(t.text_muted)
                                .child(v.clone()),
                        )
                }))
                .when(h.len() > MAX_DETAIL_HEADERS, |el| {
                    let more = h.len() - MAX_DETAIL_HEADERS;
                    let label = if more == 1 {
                        "… 1 more header".into()
                    } else {
                        format!("… {more} more headers")
                    };
                    el.child(div().debug_selector(|| label.clone()).child(label))
                })
        });
        let kind = if d.value.is_some() {
            "JSON"
        } else if r.value.is_none() {
            "null"
        } else {
            "text"
        };
        let size_bytes = r.value.map_or(0, |v| v.len());
        let btn = |id: &'static str, ic: Icon, label: &'static str| {
            div()
                .id(id)
                .h(px(24.))
                .px_2()
                .flex()
                .items_center()
                .gap_1p5()
                .rounded(px(5.))
                .text_size(px(size::XS))
                .text_color(t.text_muted)
                .cursor_pointer()
                .hover(|s| s.bg(t.hover).text_color(t.text))
                .child(icon(ic, 12., t.text_faint))
                .child(label)
        };
        let lines = d.lines.len();
        let tree = uniform_list(
            "json",
            lines,
            cx.processor(|this, range: Range<usize>, _window, cx| {
                let t = cx.global::<Theme>().clone();
                range
                    .map(|i| this.render_json_line(&t, i, cx))
                    .collect::<Vec<_>>()
            }),
        )
        .track_scroll(&d.scroll)
        .flex_1()
        .font_family(MONO_FONT)
        .text_size(px(size::SM));
        shell
            .child(
                div()
                    .h(px(44.))
                    .flex_none()
                    .px_4()
                    .flex()
                    .items_center()
                    .justify_between()
                    .border_b_1()
                    .border_color(t.border)
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap_2()
                            .child(div().font_weight(FontWeight::SEMIBOLD).child("Record"))
                            .child(div().size(px(6.)).rounded(px(2.)).bg(pc))
                            .child(div().text_color(t.text_muted).font_features(tnum()).child(
                                format!(
                                    "P{} · {}",
                                    r.meta.partition,
                                    format_thousands(r.meta.offset as u64)
                                ),
                            )),
                    )
                    .child(div().flex_1())
                    .child(self.produce_button(t, true, cx))
                    .child(
                        div()
                            .id("close-detail")
                            .role(Role::Button)
                            .aria_label("Close detail pane")
                            .size(px(24.))
                            .rounded(px(5.))
                            .flex()
                            .items_center()
                            .justify_center()
                            .cursor_pointer()
                            .hover(|s| s.bg(t.hover))
                            .on_click(cx.listener(|this, _: &ClickEvent, _, cx| {
                                if let Some(m) = this.msgs.as_mut() {
                                    m.show_detail = false;
                                }
                                cx.notify();
                            }))
                            .child(icon(Icon::X, 14., t.text_muted)),
                    ),
            )
            .child(
                div()
                    .id("record-metadata")
                    .max_h(px(320.))
                    .overflow_y_scroll()
                    .px_4()
                    .py_3()
                    .flex()
                    .flex_col()
                    .gap_1()
                    .border_b_1()
                    .border_color(t.border)
                    .child(row(
                        "Timestamp",
                        div()
                            .flex()
                            .gap_2()
                            .child(mono(format!("{date} {time}")))
                            .child(
                                div()
                                    .text_color(t.text_faint)
                                    .child(human_ago(r.meta.timestamp)),
                            )
                            .into_any_element(),
                    ))
                    .child(row(
                        "Key",
                        mono(
                            r.key
                                .map_or("null".into(), |k| String::from_utf8_lossy(k).into_owned()),
                        ),
                    ))
                    .child(row("Size", mono(human_bytes(size_bytes as u64))))
                    .when(r.meta.unresolved, |el| {
                        el.child(notice(
                            "Schema unresolved. Check your registry and context.",
                        ))
                    })
                    .children(
                        [
                            ("Key schema", "K", &r.meta.key_chip),
                            ("Value schema", "S", &r.meta.value_chip),
                        ]
                        .into_iter()
                        .filter_map(|(label, shortcut, chip)| {
                            let c = chip.as_ref()?;
                            let target = c.clone();
                            let color = schemas::format_color(t, &c.format);
                            Some(row(
                                label,
                                div()
                                    .id(label)
                                    .role(Role::Link)
                                    .aria_label(format!("Open {label}"))
                                    .flex()
                                    .flex_col()
                                    .gap_1()
                                    .cursor_pointer()
                                    .on_click(cx.listener(move |this, _: &ClickEvent, w, cx| {
                                        this.open_chip_subject(&target, w, cx)
                                    }))
                                    .child(
                                        div()
                                            .flex()
                                            .gap_2()
                                            .items_center()
                                            .child(
                                                div()
                                                    .px_1p5()
                                                    .rounded(px(4.))
                                                    .bg(color.opacity(PILL_TINT))
                                                    .text_color(color)
                                                    .text_size(px(size::XS))
                                                    .child(c.short()),
                                            )
                                            .children(c.source.clone().map(|s| {
                                                div()
                                                    .text_size(px(size::XS))
                                                    .text_color(t.text_muted)
                                                    .child(s)
                                            }))
                                            .child(kbd(t, shortcut)),
                                    )
                                    .children(
                                        c.subject_version()
                                            .map(|sv| div().text_color(t.accent).child(sv)),
                                    )
                                    .children(c.guid.clone().map(|guid| {
                                        div()
                                            .font_family(MONO_FONT)
                                            .text_size(px(size::XS))
                                            .text_color(t.text_muted)
                                            .child(guid)
                                    }))
                                    .children(c.message_type.clone().map(mono))
                                    .when(!c.encrypted.is_empty(), |el| {
                                        el.child(notice("Encrypted fields masked"))
                                    })
                                    .into_any_element(),
                            ))
                        }),
                    )
                    .child(row(
                        "Headers",
                        match headers {
                            Some(h) => h.into_any_element(),
                            None => div()
                                .text_color(t.text_faint)
                                .child("none")
                                .into_any_element(),
                        },
                    )),
            )
            .child(
                div()
                    .h(px(36.))
                    .flex_none()
                    .px_4()
                    .flex()
                    .items_center()
                    .justify_between()
                    .child(
                        div()
                            .flex()
                            .items_center()
                            .gap_2()
                            .child(div().font_weight(FontWeight::MEDIUM).child("Value"))
                            .child(
                                div()
                                    .text_size(px(size::XS))
                                    .text_color(t.text_faint)
                                    .child(format!("{kind} · {}", human_bytes(size_bytes as u64))),
                            ),
                    )
                    .child(
                        div()
                            .flex()
                            .gap_1()
                            .child(btn("expand", Icon::ChevronDown, "Expand").on_click(
                                cx.listener(|this, _: &ClickEvent, _, cx| {
                                    if let Some(d) =
                                        this.msgs.as_mut().and_then(|m| m.detail.as_mut())
                                    {
                                        d.folds.clear();
                                        d.rebuild();
                                    }
                                    cx.notify();
                                }),
                            ))
                            .child(btn("collapse", Icon::ChevronRight, "Collapse").on_click(
                                cx.listener(|this, _: &ClickEvent, _, cx| {
                                    if let Some(d) =
                                        this.msgs.as_mut().and_then(|m| m.detail.as_mut())
                                        && let Some(v) = &d.value
                                    {
                                        d.folds = json::default_folds(v, 1);
                                        d.rebuild();
                                    }
                                    cx.notify();
                                }),
                            ))
                            .child(btn("copy", Icon::Copy, "Copy").on_click(cx.listener(
                                |this, _: &ClickEvent, window, cx| {
                                    this.on_copy(&CopyValue, window, cx)
                                },
                            ))),
                    ),
            )
            .child(
                div()
                    .flex_1()
                    .min_h_0()
                    .flex()
                    .flex_col()
                    .px_2()
                    .pb_2()
                    .child(tree),
            )
            .into_any_element()
    }

    fn render_json_line(&self, t: &Theme, i: usize, cx: &mut Context<Self>) -> AnyElement {
        let Some(d) = self.msgs.as_ref().and_then(|m| m.detail.as_ref()) else {
            return div().into_any_element();
        };
        let line = &d.lines[i];
        let fold = line.fold;
        let guides = (0..line.depth).map(|_| {
            div()
                .w(px(14.))
                .h_full()
                .flex_none()
                .border_l_1()
                .border_color(t.border)
        });
        div()
            .id(("jl", i))
            .w_full()
            .h(px(20.))
            .flex()
            .items_center()
            .rounded(px(4.))
            .hover(|s| s.bg(t.hover))
            .when(fold.is_some(), |el| {
                el.cursor_pointer()
                    .on_click(cx.listener(move |this, _: &ClickEvent, _, cx| {
                        if let Some(d) = this.msgs.as_mut().and_then(|m| m.detail.as_mut())
                            && let Some((id, _)) = fold
                        {
                            if !d.folds.remove(&id) {
                                d.folds.insert(id);
                            }
                            d.rebuild();
                        }
                        cx.notify();
                    }))
            })
            .child(
                div()
                    .w(px(16.))
                    .flex_none()
                    .flex()
                    .justify_center()
                    .children(fold.map(|(_, folded)| {
                        icon(
                            if folded {
                                Icon::ChevronRight
                            } else {
                                Icon::ChevronDown
                            },
                            12.,
                            t.text_faint,
                        )
                    })),
            )
            .children(guides)
            .child(div().whitespace_nowrap().child(json_text(
                t,
                line.text.clone(),
                &line.spans,
                Vec::new(),
            )))
            .children(line.summary.clone().map(|s| {
                div()
                    .ml_2()
                    .text_size(px(size::XS))
                    .text_color(t.text_faint)
                    .font_family(UI_FONT)
                    .child(s)
            }))
            .into_any_element()
    }

    fn render_palette(&self, t: &Theme, cx: &mut Context<Self>) -> AnyElement {
        let p = self.palette.as_ref().expect("palette");
        let start = p.sel.saturating_sub(8);
        let items = p
            .items
            .iter()
            .enumerate()
            .skip(start)
            .take(9)
            .map(|(i, (item, pos))| {
                let selected = i == p.sel;
                let (ic, label, hint): (Icon, String, Option<AnyElement>) = match item {
                    PaletteItem::Command(label, _, key) => (
                        Icon::Command,
                        label.to_string(),
                        key.map(|k| kbd(t, k).into_any_element()),
                    ),
                    PaletteItem::Topic(ti) => (
                        Icon::Hash,
                        self.topics[*ti].name.clone(),
                        Some(
                            div()
                                .text_size(px(size::XS))
                                .text_color(t.text_faint)
                                .child("Topic")
                                .into_any_element(),
                        ),
                    ),
                    PaletteItem::Cluster(ci) => (
                        Icon::Server,
                        self.clusters[*ci].name.clone(),
                        Some(
                            div()
                                .text_size(px(size::XS))
                                .text_color(t.text_faint)
                                .child("Cluster")
                                .into_any_element(),
                        ),
                    ),
                    PaletteItem::Group(gi) => (
                        Icon::Users,
                        self.groups
                            .snapshot
                            .as_ref()
                            .and_then(|s| s.rows.get(*gi))
                            .map(|r| r.name.clone())
                            .unwrap_or_default(),
                        Some(
                            div()
                                .text_size(px(size::XS))
                                .text_color(t.text_faint)
                                .child("Group")
                                .into_any_element(),
                        ),
                    ),
                    PaletteItem::Subject(si) => (
                        Icon::FileJson,
                        self.schemas
                            .snapshot
                            .as_ref()
                            .and_then(|s| s.subjects.get(*si))
                            .cloned()
                            .unwrap_or_default(),
                        Some(
                            div()
                                .text_size(px(size::XS))
                                .text_color(t.text_faint)
                                .child("Subject")
                                .into_any_element(),
                        ),
                    ),
                };
                div()
                    .id(("pal", i))
                    .role(Role::ListBoxOption)
                    .aria_label(label.clone())
                    .aria_selected(selected)
                    .h(px(38.))
                    .mx_2()
                    .px_3()
                    .flex()
                    .items_center()
                    .gap_3()
                    .rounded(px(6.))
                    .cursor_pointer()
                    .when(selected, |el| el.bg(t.selection))
                    .when(!selected, |el| el.hover(|s| s.bg(t.hover)))
                    .on_click(cx.listener(move |this, _: &ClickEvent, window, cx| {
                        this.palette_run(i, window, cx)
                    }))
                    .child(icon(
                        ic,
                        15.,
                        if selected { t.accent } else { t.text_muted },
                    ))
                    .child(
                        div()
                            .flex_1()
                            .min_w_0()
                            .truncate()
                            .child(highlighted(&label, pos, t.accent)),
                    )
                    .children(hint)
            });
        let empty = p.items.is_empty().then(|| {
            div()
                .h(px(80.))
                .flex()
                .items_center()
                .justify_center()
                .text_color(t.text_muted)
                .child("No results")
        });
        let footer_key = |k: &str, label: &str| {
            div()
                .flex()
                .items_center()
                .gap_1p5()
                .child(kbd(t, k))
                .child(label.to_string())
        };
        div()
            .absolute()
            .inset_0()
            .bg(t.overlay)
            .flex()
            .justify_center()
            .pt(px(96.))
            .occlude()
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(|this, _, window, cx| {
                    this.palette = None;
                    window.focus(&this.browse_focus, cx);
                    cx.notify();
                }),
            )
            .child(
                div()
                    .id("palette")
                    .key_context("Palette")
                    .on_mouse_down(MouseButton::Left, |_, _, cx| cx.stop_propagation())
                    .on_action(cx.listener(|this, _: &Up, _, cx| {
                        if let Some(p) = this.palette.as_mut() {
                            p.sel = p.sel.saturating_sub(1);
                        }
                        cx.notify();
                    }))
                    .on_action(cx.listener(|this, _: &Down, _, cx| {
                        if let Some(p) = this.palette.as_mut() {
                            p.sel = (p.sel + 1).min(p.items.len().saturating_sub(1));
                        }
                        cx.notify();
                    }))
                    .on_action(cx.listener(|this, _: &Confirm, window, cx| {
                        let sel = this.palette.as_ref().map_or(0, |p| p.sel);
                        this.palette_run(sel, window, cx);
                    }))
                    .on_action(cx.listener(|this, _: &Back, window, cx| {
                        this.palette = None;
                        window.focus(&this.browse_focus, cx);
                        cx.notify();
                    }))
                    .w(px(620.))
                    .max_h(px(480.))
                    .flex()
                    .flex_col()
                    .rounded(px(10.))
                    .bg(t.surface_raised)
                    .border_1()
                    .border_color(t.border_strong)
                    .shadow(vec![
                        BoxShadow {
                            color: t.shadow,
                            offset: point(px(0.), px(24.)),
                            blur_radius: px(48.),
                            spread_radius: px(-8.),
                            inset: false,
                        },
                        BoxShadow {
                            color: t.shadow.opacity(0.5),
                            offset: point(px(0.), px(2.)),
                            blur_radius: px(6.),
                            spread_radius: px(0.),
                            inset: false,
                        },
                    ])
                    .overflow_hidden()
                    .child(
                        div()
                            .h(px(52.))
                            .px_4()
                            .flex()
                            .items_center()
                            .gap_3()
                            .border_b_1()
                            .border_color(t.border)
                            .text_size(px(size::LG))
                            .child(icon(Icon::Search, 17., t.text_muted))
                            .child(div().flex_1().line_height(px(22.)).child(p.input.clone())),
                    )
                    .child(
                        div()
                            .py_2()
                            .flex()
                            .flex_col()
                            .gap(px(2.))
                            .children(items)
                            .children(empty),
                    )
                    .child(
                        div()
                            .h(px(36.))
                            .px_4()
                            .flex()
                            .items_center()
                            .gap_4()
                            .border_t_1()
                            .border_color(t.border)
                            .bg(t.surface)
                            .text_size(px(size::XS))
                            .text_color(t.text_faint)
                            .child(footer_key("↑↓", "navigate"))
                            .child(footer_key("↵", "open"))
                            .child(footer_key("esc", "close")),
                    )
                    .with_animation(
                        "palette-in",
                        Animation::new(Duration::from_millis(150)).with_easing(ease_out_quint()),
                        |el, d| el.opacity(d).mt(px(-10. * (1. - d))),
                    ),
            )
            .into_any_element()
    }
}

/// Edge under the pointer for client-side-decoration resizing (6 px band).
fn resize_edge(
    p: gpui::Point<gpui::Pixels>,
    size: gpui::Size<gpui::Pixels>,
) -> Option<gpui::ResizeEdge> {
    use gpui::ResizeEdge::*;
    let b = px(6.);
    let (l, r, tp, bt) = (
        p.x < b,
        p.x > size.width - b,
        p.y < b,
        p.y > size.height - b,
    );
    Some(match (l, r, tp, bt) {
        (true, _, true, _) => TopLeft,
        (_, true, true, _) => TopRight,
        (true, _, _, true) => BottomLeft,
        (_, true, _, true) => BottomRight,
        (true, ..) => Left,
        (_, true, ..) => Right,
        (_, _, true, _) => Top,
        (.., true) => Bottom,
        _ => return None,
    })
}

fn window_focus_browse(this: &mut KafApp, w: &mut Window, cx: &mut Context<KafApp>) {
    w.focus(&this.browse_focus, cx);
}

/// Headless tests of the tail status (stopped / failed streams never claim live).
#[cfg(test)]
mod tail_tests {
    use super::*;

    fn messages() -> Messages {
        Messages {
            session: 1,
            read: read::recent(),
            ranges: Vec::new(),
            next: Default::default(),
            topic: TopicRow {
                name: "t".into(),
                partitions: 1,
                replicas: 1,
                records: None,
                rate: None,
                spark: [0; 12],
            },
            store: Store::default(),
            filter: Filter::new(Vec::new()),
            loaded: false,
            error: None,
            stopped: None,
            sel: None,
            scroll: UniformListScrollHandle::new(),
            live: true,
            follow: true,
            unseen: 0,
            rate: RateMeter { window: Vec::new() },
            detail: None,
            show_detail: true,
            opened: Instant::now(),
            load_time: None,
            focus: None,
            focus_done: false,
            focus_scan: 0,
            focus_best: None,
        }
    }

    #[test]
    fn limit_stops_tail_and_says_so() {
        let mut m = messages();
        assert!(m.can_tail() && m.tail_notice().is_none());
        m.on_stopped(StopReason::Limit {
            records: 1_000_000,
            bytes: 0,
        });
        assert!(!m.live && m.loaded && !m.can_tail());
        let n = m.tail_notice().unwrap();
        assert!(n.contains("limit") && n.contains("tail stopped"), "{n}");
    }

    #[test]
    fn error_stops_tail() {
        let mut m = messages();
        m.on_stream_error("boom".into());
        assert!(!m.live && !m.can_tail());
        assert!(m.tail_notice().unwrap().contains("boom"));
        let mut m = messages();
        m.on_stopped(StopReason::Ended);
        assert!(m.tail_notice().unwrap().contains("ended"));
    }

    // Review F8: a snapshot that stops early says so, never "tail".
    #[test]
    fn incomplete_snapshot_says_so() {
        let snapshot = || {
            let mut m = messages();
            m.read.stop = crate::source::Stop::End;
            m
        };
        let mut m = snapshot();
        assert!(!m.can_tail());
        m.on_stopped(StopReason::Limit {
            records: 10,
            bytes: 0,
        });
        let n = m.tail_notice().unwrap();
        assert!(
            n.contains("snapshot incomplete") && !n.contains("tail"),
            "{n}"
        );
        let mut m = snapshot();
        m.on_stream_error("boom".into());
        assert!(
            m.tail_notice()
                .unwrap()
                .starts_with("Snapshot incomplete: boom")
        );
        let mut m = snapshot();
        m.on_stopped(StopReason::Ended);
        assert!(m.tail_notice().is_none());
    }

    // Review F2: a new filter scans incrementally. A selected record past the
    // scan may still match and is kept until the scan reaches it.
    #[test]
    fn selection_past_the_scan_stays() {
        let mut m = messages();
        let mut b = crate::store::Batch::with_capacity(10_000, 1 << 16);
        for o in 0..10_000 {
            let v: &[u8] = if o % 2 == 0 { b"even" } else { b"odd" };
            b.push(o, 0, o, None, Some(v), None);
        }
        m.store.append(b);
        m.loaded = true;
        m.sel = Some(9_001);
        m.filter = Filter::new(Term::parse_all("odd").unwrap());
        m.select_visible();
        assert_eq!(m.sel, Some(9_001), "not scanned yet");
        while !m.filter.advance(&m.store, Duration::from_millis(5)) {}
        m.select_visible();
        assert_eq!(m.sel, Some(9_001), "it matches");
        m.filter = Filter::new(Term::parse_all("even").unwrap());
        while !m.filter.advance(&m.store, Duration::from_millis(5)) {}
        m.select_visible();
        assert_ne!(m.sel, Some(9_001), "filtered out");
    }
}

#[cfg(test)]
mod tests;
