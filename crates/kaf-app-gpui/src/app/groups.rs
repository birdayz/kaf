//! Consumer groups: list (state, type, members, lag, trend; filter, sort),
//! group detail (partitions with lag bars, members, streams tasks, lag chart),
//! offset reset with plan preview, delete offsets, delete group, jump to the
//! message browser at a committed offset.

use std::collections::HashMap;

use super::widgets::*;
use super::*;
use crate::model::*;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum GroupSort {
    Name,
    State,
    Members,
    Lag,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum StateFilter {
    All,
    Stable,
    Empty,
    Rebalancing,
}

impl StateFilter {
    fn matches(self, state: &str) -> bool {
        match self {
            StateFilter::All => true,
            StateFilter::Stable => state == "Stable",
            StateFilter::Empty => state == "Empty",
            StateFilter::Rebalancing => matches!(
                state,
                "PreparingRebalance" | "CompletingRebalance" | "Assigning" | "Reconciling"
            ),
        }
    }
}

pub struct GroupsState {
    pub snapshot: Option<GroupsSnapshot>,
    pub loading: bool,
    /// Error of the last refresh; old rows stay visible.
    pub error: Option<String>,
    pub requested: Option<Instant>,
    pub received: Option<Instant>,
    /// Consecutive failed refreshes (drives the retry backoff).
    pub fails: u32,
    pub filter: Entity<TextInput>,
    pub sort: GroupSort,
    pub desc: bool,
    pub state_filter: StateFilter,
    /// Indexes into snapshot.rows, with fuzzy match positions.
    pub view: Vec<(u32, Vec<usize>)>,
    pub sel: usize,
    pub sel_name: Option<String>,
    pub scroll: UniformListScrollHandle,
    pub hist: HashMap<String, Vec<f32>>,
    pub counts: [usize; 4],
}

const HIST_MAX: usize = 60;

impl GroupsState {
    pub fn new(filter: Entity<TextInput>) -> Self {
        Self {
            snapshot: None,
            loading: false,
            error: None,
            requested: None,
            received: None,
            fails: 0,
            filter,
            sort: GroupSort::Name,
            desc: false,
            state_filter: StateFilter::All,
            view: Vec::new(),
            sel: 0,
            sel_name: None,
            scroll: UniformListScrollHandle::new(),
            hist: HashMap::new(),
            counts: [0; 4],
        }
    }

    pub fn row(&self, vi: usize) -> Option<&GroupRow> {
        let (i, _) = self.view.get(vi)?;
        self.snapshot.as_ref()?.rows.get(*i as usize)
    }

    /// Applies a fresh snapshot: lag history, counts and the filtered, sorted view.
    pub fn apply(&mut self, mut snap: GroupsSnapshot, query: &str) {
        // Groups whose coordinator didn't answer keep their last known row, marked stale.
        if !snap.failed_brokers.is_empty()
            && let Some(old) = &self.snapshot
        {
            let have: std::collections::HashSet<String> =
                snap.rows.iter().map(|r| r.name.clone()).collect();
            for r in &old.rows {
                if snap.failed_brokers.contains(&r.coordinator) && !have.contains(&r.name) {
                    snap.rows.push(GroupRow {
                        stale: true,
                        ..r.clone()
                    });
                }
            }
            snap.rows.sort_by(|a, b| a.name.cmp(&b.name));
        }
        // Groups whose describe or lag failed this time keep their previous values (stale).
        if let Some(old) = &self.snapshot
            && snap.rows.iter().any(|r| r.unavailable.is_some())
        {
            let by_name: HashMap<&str, &GroupRow> =
                old.rows.iter().map(|r| (r.name.as_str(), r)).collect();
            for r in snap.rows.iter_mut().filter(|r| r.unavailable.is_some()) {
                if let Some(prev) = by_name.get(r.name.as_str())
                    && prev.unavailable.is_none()
                {
                    let why = r.unavailable.take();
                    *r = GroupRow {
                        stale: true,
                        unavailable: why,
                        ..(*prev).clone()
                    };
                }
            }
        }
        for r in &snap.rows {
            let h = self.hist.entry(r.name.clone()).or_default();
            if h.is_empty() && !r.history.is_empty() {
                h.extend(r.history.iter().copied());
            }
            if let Some(l) = r.lag {
                h.push(l.max(0) as f32);
            }
            if h.len() > HIST_MAX {
                h.drain(..h.len() - HIST_MAX);
            }
        }
        if self.hist.len() > snap.rows.len() * 2 + 64 {
            let live: std::collections::HashSet<&String> =
                snap.rows.iter().map(|r| &r.name).collect();
            self.hist.retain(|k, _| live.contains(k));
        }
        self.counts = [snap.rows.len(), 0, 0, 0];
        for r in &snap.rows {
            if StateFilter::Stable.matches(&r.state) {
                self.counts[1] += 1;
            } else if StateFilter::Empty.matches(&r.state) {
                self.counts[2] += 1;
            } else if StateFilter::Rebalancing.matches(&r.state) {
                self.counts[3] += 1;
            }
        }
        self.snapshot = Some(snap);
        self.rebuild(query);
    }

    pub fn rebuild(&mut self, query: &str) {
        let Some(snap) = &self.snapshot else {
            self.view.clear();
            return;
        };
        let q = query.trim();
        let mut v: Vec<(i32, u32, Vec<usize>)> = snap
            .rows
            .iter()
            .enumerate()
            .filter(|(_, r)| self.state_filter.matches(&r.state))
            .filter_map(|(i, r)| fuzzy(q, &r.name).map(|(s, p)| (s, i as u32, p)))
            .collect();
        let rows = &snap.rows;
        let desc = self.desc;
        let sort = self.sort;
        if !q.is_empty() && sort == GroupSort::Name && !desc {
            v.sort_by(|a, b| {
                b.0.cmp(&a.0)
                    .then(rows[a.1 as usize].name.cmp(&rows[b.1 as usize].name))
            });
        } else {
            v.sort_by(|a, b| {
                let (x, y) = (&rows[a.1 as usize], &rows[b.1 as usize]);
                let o = match sort {
                    GroupSort::Name => x.name.cmp(&y.name),
                    GroupSort::State => x.state.cmp(&y.state).then(x.name.cmp(&y.name)),
                    GroupSort::Members => x.members.cmp(&y.members).then(x.name.cmp(&y.name)),
                    GroupSort::Lag => x
                        .lag
                        .unwrap_or(-1)
                        .cmp(&y.lag.unwrap_or(-1))
                        .then(x.name.cmp(&y.name)),
                };
                if desc { o.reverse() } else { o }
            });
        }
        self.view = v.into_iter().map(|(_, i, p)| (i, p)).collect();
        // Keep the selection on the same group across refreshes and re-sorts.
        self.sel = self
            .sel_name
            .as_ref()
            .and_then(|n| {
                self.view
                    .iter()
                    .position(|(i, _)| &rows[*i as usize].name == n)
            })
            .unwrap_or_else(|| self.sel.min(self.view.len().saturating_sub(1)));
        self.sel_name = self
            .view
            .get(self.sel)
            .map(|(i, _)| rows[*i as usize].name.clone());
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum DetailTab {
    Partitions,
    Members,
    Tasks,
}

pub struct GroupDetailState {
    pub name: String,
    pub detail: Option<GroupDetail>,
    pub loading: bool,
    pub error: Option<String>,
    /// The group disappeared (deleted, or an empty group expired).
    pub gone: Option<String>,
    pub requested: Option<Instant>,
    pub received: Option<Instant>,
    /// Wall-clock time of the last successful refresh (static text: no ticking repaint).
    pub updated: String,
    /// Consecutive failed refreshes (drives the retry backoff).
    pub fails: u32,
    pub hist: Vec<f32>,
    pub tab: DetailTab,
    pub sel: usize,
    pub scroll: UniformListScrollHandle,
    pub member_scroll: UniformListScrollHandle,
    pub only_lagging: bool,
    /// Indexes into detail.offsets after filtering and sorting (lag desc).
    pub view: Vec<u32>,
    pub sel_key: Option<(String, i32)>,
    pub max_lag: i64,
    pub dialog: Option<Dialog>,
}

impl GroupDetailState {
    pub fn new(name: String) -> Self {
        Self {
            name,
            detail: None,
            loading: true,
            error: None,
            gone: None,
            requested: None,
            received: None,
            updated: "—".into(),
            fails: 0,
            hist: Vec::new(),
            tab: DetailTab::Partitions,
            sel: 0,
            scroll: UniformListScrollHandle::new(),
            member_scroll: UniformListScrollHandle::new(),
            only_lagging: false,
            view: Vec::new(),
            sel_key: None,
            max_lag: 1,
            dialog: None,
        }
    }

    pub fn offset(&self, vi: usize) -> Option<&OffsetRow> {
        let i = *self.view.get(vi)?;
        self.detail.as_ref()?.offsets.get(i as usize)
    }

    pub fn apply(&mut self, mut d: GroupDetail, query: &str) {
        if self.hist.is_empty() && !d.history.is_empty() {
            self.hist = std::mem::take(&mut d.history);
        }
        self.hist.push(d.total_lag().max(0) as f32);
        if self.hist.len() > 240 {
            self.hist.drain(..self.hist.len() - 240);
        }
        self.max_lag = d
            .offsets
            .iter()
            .filter_map(|o| o.lag)
            .max()
            .unwrap_or(0)
            .max(1);
        self.detail = Some(d);
        self.rebuild(query);
    }

    pub fn rebuild(&mut self, query: &str) {
        let Some(d) = &self.detail else {
            self.view.clear();
            return;
        };
        let q = query.trim().to_lowercase();
        let mut v: Vec<u32> = d
            .offsets
            .iter()
            .enumerate()
            .filter(|(_, o)| !self.only_lagging || o.lag.unwrap_or(0) > 0)
            .filter(|(_, o)| {
                q.is_empty() || {
                    let key = format!("{}-{}", o.topic, o.partition).to_lowercase();
                    q.split_whitespace().all(|w| {
                        key.contains(w)
                            || o.member
                                .as_deref()
                                .is_some_and(|m| m.to_lowercase().contains(w))
                    })
                }
            })
            .map(|(i, _)| i as u32)
            .collect();
        // Worst first; ties keep topic/partition order.
        v.sort_by(|a, b| {
            let (x, y) = (&d.offsets[*a as usize], &d.offsets[*b as usize]);
            y.lag
                .unwrap_or(0)
                .cmp(&x.lag.unwrap_or(0))
                .then((&x.topic, x.partition).cmp(&(&y.topic, y.partition)))
        });
        self.view = v;
        self.sel = self
            .sel_key
            .as_ref()
            .and_then(|k| {
                self.view.iter().position(|i| {
                    (
                        &d.offsets[*i as usize].topic,
                        d.offsets[*i as usize].partition,
                    ) == (&k.0, k.1)
                })
            })
            .unwrap_or_else(|| self.sel.min(self.view.len().saturating_sub(1)));
        self.sel_key = self.view.get(self.sel).map(|i| {
            (
                d.offsets[*i as usize].topic.clone(),
                d.offsets[*i as usize].partition,
            )
        });
    }
}

// ---- dialogs -----------------------------------------------------------------

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ResetPreset {
    Earliest,
    Latest,
    Offset,
    Time,
    Shift,
}

impl ResetPreset {
    fn placeholder(self) -> &'static str {
        match self {
            ResetPreset::Earliest | ResetPreset::Latest => "",
            ResetPreset::Offset => "Offset, e.g. 1500",
            ResetPreset::Time => "2026-01-02T15:04:05Z or -1h, -30m, -2d",
            ResetPreset::Shift => "+100 or -100 (relative to the committed offset)",
        }
    }
}

#[derive(Clone, PartialEq, Eq)]
pub enum Scope {
    All,
    Topic(String),
    Partition(String, i32),
}

pub enum PlanState {
    Idle,
    Loading,
    Ready(PlanView),
    Failed(String),
}

pub enum Dialog {
    Reset {
        preset: ResetPreset,
        value: Entity<TextInput>,
        scope: Scope,
        plan: PlanState,
        /// The newest preview request (0 = none yet). Only its answer is
        /// accepted, and only while `plan` is `Loading`: changing the target
        /// or scope sets the plan back to `Idle`, so older answers are dropped.
        req: u64,
        /// The input text the newest preview was made for.
        planned_text: String,
        applying: bool,
        /// The request of the apply in flight (valid while `applying`).
        apply_req: u64,
        /// Enter was pressed once on this plan id: the next Enter applies it.
        armed: Option<u64>,
        error: Option<String>,
        _sub: Subscription,
    },
    DeleteOffsets {
        scope: Scope,
        busy: bool,
        /// The request in flight (valid while `busy`).
        req: u64,
        armed: bool,
        error: Option<String>,
    },
    DeleteGroup {
        confirm: Entity<TextInput>,
        busy: bool,
        /// The request in flight (valid while `busy`).
        req: u64,
        error: Option<String>,
    },
}

// ---- KafApp: data flow ---------------------------------------------------------

impl KafApp {
    pub(super) fn request_groups(&mut self) {
        if self
            .groups
            .requested
            .is_some_and(|t| t.elapsed() < Duration::from_millis(400))
            && self.groups.loading
        {
            return;
        }
        self.groups.loading = true;
        self.groups.requested = Some(Instant::now());
        let _ = self.tx.send(Cmd::ListGroups(self.cluster));
    }

    pub(super) fn show_groups(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.leave_messages();
        self.view = View::Groups;
        if self.groups.snapshot.is_none()
            || self
                .groups
                .received
                .is_none_or(|t| t.elapsed() > Duration::from_secs(10))
        {
            self.request_groups();
        }
        window.focus(&self.browse_focus, cx);
        cx.notify();
    }

    pub(super) fn open_group(&mut self, name: &str, window: &mut Window, cx: &mut Context<Self>) {
        self.leave_messages();
        let filter = self.group_offsets_filter.clone();
        filter.update(cx, |t, cx| t.set_text("", cx));
        self.group_detail = Some(GroupDetailState::new(name.to_string()));
        self.view = View::GroupDetail;
        self.request_group_detail();
        window.focus(&self.browse_focus, cx);
        cx.notify();
    }

    pub(super) fn request_group_detail(&mut self) {
        let Some(d) = self.group_detail.as_mut() else {
            return;
        };
        d.requested = Some(Instant::now());
        let _ = self.tx.send(Cmd::GroupDetail(self.cluster, d.name.clone()));
    }

    pub(super) fn on_groups(
        &mut self,
        cluster: usize,
        result: Result<GroupsSnapshot, String>,
        cx: &mut Context<Self>,
    ) {
        if cluster != self.cluster {
            return;
        }
        self.groups.loading = false;
        match result {
            Ok(snap) => {
                self.groups.received = Some(Instant::now());
                self.groups.fails = 0;
                self.groups.error = None;
                // Brokers that didn't answer: their groups stay (stale) instead of vanishing.
                self.set_offline(cluster, None);
                let q = self.groups.filter.read(cx).text().to_string();
                self.groups.apply(snap, &q);
            }
            Err(e) => {
                // Keep the last good rows; show the error and mark the cluster offline.
                self.set_offline(cluster, Some(e.clone()));
                self.groups.fails += 1;
                self.groups.error = Some(e);
            }
        }
    }

    pub(super) fn set_offline(&mut self, cluster: usize, err: Option<String>) {
        if let Some(slot) = self.offline.get_mut(cluster) {
            *slot = err.map(|e| e.chars().take(80).collect());
        }
    }

    pub(super) fn on_group_detail(
        &mut self,
        cluster: usize,
        name: String,
        result: Result<GroupDetail, String>,
        cx: &mut Context<Self>,
    ) {
        if cluster != self.cluster {
            return;
        }
        let q = self.group_offsets_filter.read(cx).text().to_string();
        let Some(st) = self.group_detail.as_mut().filter(|s| s.name == name) else {
            return;
        };
        st.loading = false;
        st.received = Some(Instant::now());
        match result {
            Ok(d) => {
                st.error = None;
                st.gone = None;
                st.fails = 0;
                st.updated = jiff::Timestamp::now()
                    .to_zoned_datetime(jiff::tz::TimeZone::system())
                    .strftime("%H:%M:%S")
                    .to_string();
                st.apply(d, &q);
                self.set_offline(cluster, None);
            }
            Err(e) if e.contains("no longer exists") => st.gone = Some(e),
            Err(e) => {
                st.error = Some(e.clone());
                st.fails += 1;
                self.set_offline(cluster, Some(e));
            }
        }
    }

    pub(super) fn on_plan(
        &mut self,
        cluster: usize,
        group: String,
        req: u64,
        result: Result<PlanView, String>,
    ) {
        if cluster != self.cluster {
            return;
        }
        // Only the answer to the newest preview of this open dialog counts: a
        // superseded or late one (target or scope changed since) must not become
        // the plan that Apply sends.
        let Some(Dialog::Reset {
            plan, req: current, ..
        }) = self
            .group_detail
            .as_mut()
            .filter(|s| s.name == group)
            .and_then(|s| s.dialog.as_mut())
        else {
            return;
        };
        if *current != req || !matches!(plan, PlanState::Loading) {
            return;
        }
        *plan = match result {
            Ok(p) => PlanState::Ready(p),
            Err(e) => PlanState::Failed(e),
        };
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn on_mutation(
        &mut self,
        cluster: usize,
        kind: MutationKind,
        group: String,
        req: u64,
        result: Result<String, String>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let here = cluster == self.cluster;
        // The answer belongs to a dialog only while that dialog is still the one
        // that sent it (same cluster, group and request). A dialog that was
        // closed, replaced or reopened since never sees it.
        let own = here
            && self
                .group_detail
                .as_ref()
                .filter(|s| s.name == group)
                .and_then(|s| s.dialog.as_ref())
                .is_some_and(|d| match d {
                    Dialog::Reset {
                        applying: true,
                        apply_req,
                        ..
                    } => *apply_req == req,
                    Dialog::DeleteOffsets {
                        busy: true, req: r, ..
                    }
                    | Dialog::DeleteGroup {
                        busy: true, req: r, ..
                    } => *r == req,
                    _ => false,
                });
        let prefix = if here {
            String::new()
        } else {
            let name = self
                .clusters
                .get(cluster)
                .map_or("another cluster", |c| c.name.as_str());
            format!("{name}: ")
        };
        match result {
            Ok(text) => {
                if own && let Some(st) = self.group_detail.as_mut() {
                    st.dialog = None;
                }
                self.show_toast(&format!("{prefix}{text}"), cx);
                if here {
                    let on_screen = self.view == View::GroupDetail
                        && self.group_detail.as_ref().is_some_and(|s| s.name == group);
                    match kind {
                        MutationKind::DeleteGroup => {
                            if self.group_detail.as_ref().is_some_and(|s| s.name == group) {
                                self.group_detail = None;
                                if on_screen {
                                    self.view = View::Groups;
                                }
                            }
                            self.request_groups();
                        }
                        _ => {
                            if on_screen {
                                self.request_group_detail();
                            }
                            if self.view == View::Groups {
                                self.request_groups();
                            }
                        }
                    }
                    if matches!(self.view, View::Groups | View::GroupDetail) {
                        window.focus(&self.browse_focus, cx);
                    }
                }
            }
            Err(e) => {
                if own {
                    if let Some(st) = self.group_detail.as_mut() {
                        match st.dialog.as_mut() {
                            Some(Dialog::Reset {
                                applying, error, ..
                            }) => {
                                *applying = false;
                                *error = Some(e);
                            }
                            Some(
                                Dialog::DeleteOffsets { busy, error, .. }
                                | Dialog::DeleteGroup { busy, error, .. },
                            ) => {
                                *busy = false;
                                *error = Some(e);
                            }
                            None => {}
                        }
                    }
                } else {
                    // Its dialog is gone (closed or replaced): say what happened anyway.
                    self.show_toast(&format!("{prefix}{group}: {e}"), cx);
                }
            }
        }
        cx.notify();
    }

    /// Periodic refresh of the visible group views (called from the 1 s ticker).
    /// Retry delay after `fails` consecutive failures: 2 s, 4 s, 8 s, then 15 s.
    pub(super) fn backoff(fails: u32) -> Duration {
        Duration::from_secs((1u64 << fails.min(4)).min(15))
    }

    /// Periodic refresh of the visible group views (called from the 1 s ticker).
    /// Returns true when a request was started (the only reason to repaint).
    pub(super) fn tick_groups(&mut self) -> bool {
        match self.view {
            View::Groups => {
                let big = self
                    .groups
                    .snapshot
                    .as_ref()
                    .is_some_and(|s| s.rows.len() > 500);
                let every = if self.groups.fails > 0 {
                    Self::backoff(self.groups.fails)
                } else if big {
                    Duration::from_secs(30)
                } else {
                    Duration::from_secs(5)
                };
                if !self.groups.loading
                    && self.groups.requested.is_none_or(|t| t.elapsed() >= every)
                {
                    self.request_groups();
                    return true;
                }
            }
            View::GroupDetail => {
                let busy = self.group_detail.as_ref().is_some_and(|d| {
                    d.dialog.as_ref().is_some_and(|dl| {
                        matches!(
                            dl,
                            Dialog::Reset { applying: true, .. }
                                | Dialog::DeleteGroup { busy: true, .. }
                                | Dialog::DeleteOffsets { busy: true, .. }
                        )
                    })
                });
                let Some(d) = self.group_detail.as_ref() else {
                    return false;
                };
                let big = d.detail.as_ref().is_some_and(|x| x.offsets.len() > 1000);
                let every = if d.fails > 0 {
                    Self::backoff(d.fails)
                } else if big {
                    Duration::from_secs(10)
                } else {
                    Duration::from_secs(3)
                };
                if !busy && d.gone.is_none() && d.requested.is_none_or(|t| t.elapsed() >= every) {
                    self.request_group_detail();
                    return false;
                }
            }
            _ => {}
        }
        false
    }

    // ---- keyboard and navigation inside the group views ----

    pub(super) fn groups_move(&mut self, delta: isize) {
        match self.view {
            View::Groups => {
                let g = &mut self.groups;
                if g.view.is_empty() {
                    return;
                }
                let n = g.view.len() as isize;
                g.sel = (g.sel as isize + delta).clamp(0, n - 1) as usize;
                g.sel_name = g.row(g.sel).map(|r| r.name.clone());
                g.scroll.scroll_to_item(g.sel, ScrollStrategy::Nearest);
            }
            View::GroupDetail => {
                let Some(d) = self.group_detail.as_mut() else {
                    return;
                };
                if d.tab != DetailTab::Partitions || d.view.is_empty() {
                    return;
                }
                let n = d.view.len() as isize;
                d.sel = (d.sel as isize + delta).clamp(0, n - 1) as usize;
                d.sel_key = d.offset(d.sel).map(|o| (o.topic.clone(), o.partition));
                d.scroll.scroll_to_item(d.sel, ScrollStrategy::Nearest);
            }
            _ => {}
        }
    }

    pub(super) fn groups_confirm(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        match self.view {
            View::Groups => {
                if let Some(name) = self.groups.row(self.groups.sel).map(|r| r.name.clone()) {
                    self.open_group(&name, window, cx);
                }
            }
            View::GroupDetail => self.open_selected_partition(window, cx),
            _ => {}
        }
    }

    /// Jump from a partition row to the message browser at its committed offset.
    pub(super) fn open_selected_partition(&mut self, _window: &mut Window, cx: &mut Context<Self>) {
        let Some(d) = self.group_detail.as_ref() else {
            return;
        };
        let Some(o) = d.offset(d.sel) else { return };
        let (topic, p) = (o.topic.clone(), o.partition);
        // The committed offset is the next record the group reads; without a
        // commit, start of the log.
        let at = o
            .committed
            .unwrap_or(o.log_start)
            .clamp(o.log_start, o.end.max(o.log_start));
        let partitions = d.detail.as_ref().map_or(p + 1, |x| {
            x.offsets
                .iter()
                .filter(|r| r.topic == topic)
                .map(|r| r.partition + 1)
                .max()
                .unwrap_or(p + 1)
        });
        let group = d.name.clone();
        self.open_topic_at(&topic, partitions, Some((p, at, group)), cx);
    }

    pub(super) fn cycle_group_sort(&mut self, sort: GroupSort, cx: &mut Context<Self>) {
        let g = &mut self.groups;
        if g.sort == sort {
            g.desc = !g.desc;
        } else {
            g.sort = sort;
            g.desc = matches!(sort, GroupSort::Lag | GroupSort::Members);
        }
        let q = g.filter.read(cx).text().to_string();
        g.rebuild(&q);
        g.scroll.scroll_to_item(0, ScrollStrategy::Top);
        cx.notify();
    }

    // ---- dialogs ----

    fn scope_partitions(&self, scope: &Scope) -> Vec<(String, i32)> {
        let Some(d) = self.group_detail.as_ref().and_then(|d| d.detail.as_ref()) else {
            return Vec::new();
        };
        d.offsets
            .iter()
            .filter(|o| match scope {
                Scope::All => true,
                Scope::Topic(t) => &o.topic == t,
                Scope::Partition(t, p) => &o.topic == t && o.partition == *p,
            })
            .map(|o| (o.topic.clone(), o.partition))
            .collect()
    }

    pub(super) fn dialog_default_scope(&self) -> Scope {
        let Some(d) = self.group_detail.as_ref() else {
            return Scope::All;
        };
        match d.offset(d.sel) {
            Some(o)
                if d.tab == DetailTab::Partitions
                    && d.detail.as_ref().is_some_and(|x| x.offsets.len() > 1)
                    && false =>
            {
                Scope::Partition(o.topic.clone(), o.partition)
            }
            _ => Scope::All,
        }
    }

    pub(super) fn open_reset_dialog(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.view != View::GroupDetail
            || self
                .group_detail
                .as_ref()
                .is_none_or(|d| d.detail.is_none())
        {
            return;
        }
        if self.cluster_read_only() {
            self.show_toast("Read-only cluster: offsets can't be changed", cx);
            return;
        }
        let value = cx.new(|cx| TextInput::new("", cx));
        let sub = cx.subscribe(&value, |this, input, _: &InputEvent, cx| {
            let text = input.read(cx).text().trim().to_string();
            if let Some(Dialog::Reset {
                plan,
                error,
                planned_text,
                ..
            }) = this.group_detail.as_mut().and_then(|d| d.dialog.as_mut())
            {
                // A plan (ready or still in flight) stays only for exactly the text
                // it was made for; any other edit drops it, so a late answer for the
                // old text finds no plan to fill (see `on_plan`).
                let keep = matches!(plan, PlanState::Loading | PlanState::Ready(_))
                    && *planned_text == text;
                if !keep {
                    *plan = PlanState::Idle;
                }
                *error = None;
            }
            cx.notify();
        });
        let scope = self.dialog_default_scope();
        if let Some(d) = self.group_detail.as_mut() {
            d.dialog = Some(Dialog::Reset {
                preset: ResetPreset::Earliest,
                value,
                scope,
                plan: PlanState::Idle,
                req: 0,
                planned_text: String::new(),
                applying: false,
                apply_req: 0,
                armed: None,
                error: None,
                _sub: sub,
            });
        }
        self.dialog_preview(window, cx);
        window.focus(&self.browse_focus, cx);
        cx.notify();
    }

    pub(super) fn open_delete_offsets_dialog(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        if self.view != View::GroupDetail
            || self
                .group_detail
                .as_ref()
                .is_none_or(|d| d.detail.is_none())
        {
            return;
        }
        if self.cluster_read_only() {
            self.show_toast("Read-only cluster: offsets can't be deleted", cx);
            return;
        }
        let scope = self.dialog_default_scope();
        if let Some(d) = self.group_detail.as_mut() {
            d.dialog = Some(Dialog::DeleteOffsets {
                scope,
                busy: false,
                req: 0,
                armed: false,
                error: None,
            });
        }
        window.focus(&self.browse_focus, cx);
        cx.notify();
    }

    pub(super) fn open_delete_group_dialog(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.view != View::GroupDetail || self.group_detail.is_none() {
            return;
        }
        if self.cluster_read_only() {
            self.show_toast("Read-only cluster: groups can't be deleted", cx);
            return;
        }
        let confirm = cx.new(|cx| TextInput::new("Type the group name to confirm", cx));
        let sub_input = confirm.clone();
        if let Some(d) = self.group_detail.as_mut() {
            d.dialog = Some(Dialog::DeleteGroup {
                confirm,
                busy: false,
                req: 0,
                error: None,
            });
        }
        window.focus(&sub_input.read(cx).focus_handle(cx), cx);
        cx.notify();
    }

    pub(super) fn close_dialog(&mut self, window: &mut Window, cx: &mut Context<Self>) -> bool {
        let Some(d) = self.group_detail.as_mut() else {
            return false;
        };
        if d.dialog.take().is_some() {
            window.focus(&self.browse_focus, cx);
            cx.notify();
            true
        } else {
            false
        }
    }

    /// Switches the reset dialog's preset. The plan of the old preset is dropped
    /// (a late answer for it is ignored); Earliest and Latest preview at once,
    /// the others wait for a typed target.
    pub(super) fn set_reset_preset(
        &mut self,
        p: ResetPreset,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let mut focus = None;
        if let Some(Dialog::Reset {
            preset,
            plan,
            error,
            value,
            ..
        }) = self.group_detail.as_mut().and_then(|d| d.dialog.as_mut())
        {
            *preset = p;
            *plan = PlanState::Idle;
            *error = None;
            value.update(cx, |v, _| v.set_placeholder(p.placeholder()));
            if !matches!(p, ResetPreset::Earliest | ResetPreset::Latest) {
                focus = Some(value.read(cx).focus_handle(cx));
            }
        }
        match focus {
            Some(f) => window_focus(window, &f, cx),
            None => self.dialog_preview(window, cx),
        }
        cx.notify();
    }

    /// Computes the plan for the current preset, value and scope.
    pub(super) fn dialog_preview(&mut self, _window: &mut Window, cx: &mut Context<Self>) {
        let Some(st) = self.group_detail.as_ref() else {
            return;
        };
        let group = st.name.clone();
        let Some(Dialog::Reset {
            preset,
            value,
            scope,
            ..
        }) = st.dialog.as_ref()
        else {
            return;
        };
        let text = value.read(cx).text().trim().to_string();
        let planned = text.clone();
        let to = match preset {
            ResetPreset::Earliest => "earliest".to_string(),
            ResetPreset::Latest => "latest".to_string(),
            ResetPreset::Offset | ResetPreset::Time => text,
            ResetPreset::Shift => {
                if text.starts_with(['+', '-']) {
                    text
                } else {
                    format!("+{text}")
                }
            }
        };
        let partitions = self.scope_partitions(&scope.clone());
        if to.is_empty() {
            if let Some(Dialog::Reset { plan, .. }) =
                self.group_detail.as_mut().and_then(|d| d.dialog.as_mut())
            {
                *plan = PlanState::Failed("Enter a target first.".into());
            }
            return;
        }
        self.next_req += 1;
        let id = self.next_req;
        if let Some(Dialog::Reset {
            plan,
            error,
            req,
            planned_text,
            ..
        }) = self.group_detail.as_mut().and_then(|d| d.dialog.as_mut())
        {
            *plan = PlanState::Loading;
            *error = None;
            *req = id;
            *planned_text = planned;
        }
        let _ = self.tx.send(Cmd::PlanReset(
            self.cluster,
            id,
            ResetSpec {
                group,
                to,
                partitions,
            },
        ));
    }

    /// Fills the reset dialog from a target string (earliest, latest, 42, +10, -1h, ...).
    pub(super) fn dialog_set_target(
        &mut self,
        to: &str,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) {
        let lower = to.to_ascii_lowercase();
        let (preset, text) = match lower.as_str() {
            "earliest" | "oldest" => (ResetPreset::Earliest, String::new()),
            "latest" | "newest" => (ResetPreset::Latest, String::new()),
            _ if to.starts_with(['+'])
                || (to.starts_with('-')
                    && to[1..].chars().all(|c| c.is_ascii_digit())
                    && to.len() > 1) =>
            {
                (ResetPreset::Shift, to.to_string())
            }
            _ if to.chars().all(|c| c.is_ascii_digit()) => (ResetPreset::Offset, to.to_string()),
            _ => (ResetPreset::Time, to.to_string()),
        };
        if let Some(Dialog::Reset {
            preset: p, value, ..
        }) = self.group_detail.as_mut().and_then(|d| d.dialog.as_mut())
        {
            *p = preset;
            let v = value.clone();
            v.update(cx, |v, cx| {
                v.set_placeholder(preset.placeholder());
                v.set_text(&text, cx);
            });
        }
        self.dialog_preview(window, cx);
    }

    /// Enter or a click on the dialog's primary button. Enter on a reset plan or a
    /// delete-offsets scope only *arms* it (the button then says what the next Enter
    /// does); a click on the button is the explicit "Apply". Deleting a group needs
    /// its typed name either way.
    pub(super) fn dialog_confirm(
        &mut self,
        window: &mut Window,
        cx: &mut Context<Self>,
        explicit: bool,
    ) {
        let cluster = self.cluster;
        // Id for the mutation this call may send (ids are never reused).
        self.next_req += 1;
        let id = self.next_req;
        let Some(st) = self.group_detail.as_mut() else {
            return;
        };
        let group = st.name.clone();
        let mut preview = false;
        let mut cmd = None;
        match st.dialog.as_mut() {
            Some(Dialog::Reset {
                plan,
                applying,
                apply_req,
                armed,
                error,
                ..
            }) => match plan {
                PlanState::Ready(p) if !p.rows.is_empty() && !*applying => {
                    if explicit || *armed == Some(p.id) {
                        *applying = true;
                        *apply_req = id;
                        *error = None;
                        cmd = Some(Cmd::ApplyReset(cluster, id, p.id, group));
                    } else {
                        *armed = Some(p.id);
                    }
                }
                PlanState::Idle | PlanState::Failed(_) => preview = true,
                _ => {}
            },
            Some(Dialog::DeleteOffsets {
                scope,
                busy,
                req,
                armed,
                error,
            }) if !*busy => {
                if explicit || *armed {
                    *busy = true;
                    *req = id;
                    *error = None;
                    let scope = scope.clone();
                    let parts = self.scope_partitions(&scope);
                    cmd = Some(Cmd::DeleteOffsets(cluster, id, group, parts));
                } else {
                    *armed = true;
                }
            }
            Some(Dialog::DeleteGroup {
                confirm,
                busy,
                req,
                error,
            }) if !*busy => {
                if confirm.read(cx).text().trim() == group {
                    *busy = true;
                    *req = id;
                    *error = None;
                    cmd = Some(Cmd::DeleteGroup(cluster, id, group));
                } else {
                    *error = Some(format!("Type {group} exactly to confirm."));
                }
            }
            _ => {}
        }
        if preview {
            self.dialog_preview(window, cx);
        }
        if let Some(c) = cmd {
            let _ = self.tx.send(c);
        }
        cx.notify();
    }

    pub(super) fn cluster_read_only(&self) -> bool {
        self.clusters.get(self.cluster).is_some_and(|c| c.read_only)
    }
}

// ---- rendering: list ---------------------------------------------------------

fn range_text(ps: &[i32]) -> String {
    let mut v = ps.to_vec();
    v.sort_unstable();
    let mut out: Vec<String> = Vec::new();
    let mut i = 0;
    while i < v.len() {
        let mut j = i;
        while j + 1 < v.len() && v[j + 1] == v[j] + 1 {
            j += 1;
        }
        out.push(if j > i {
            format!("{}–{}", v[i], v[j])
        } else {
            v[i].to_string()
        });
        i = j + 1;
    }
    out.join(", ")
}

#[cfg(test)]
pub fn range_text_for_test(ps: &[i32]) -> String {
    range_text(ps)
}

fn kind_label(kind: &str) -> String {
    match kind {
        "consumer" => "KIP-848".into(),
        k => k.to_string(),
    }
}

impl KafApp {
    pub(super) fn render_groups(
        &mut self,
        t: &Theme,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let g = &self.groups;
        let total = g.snapshot.as_ref().map_or(0, |s| s.rows.len());
        let title = div()
            .flex()
            .items_baseline()
            .gap_2()
            .child(
                div()
                    .text_size(px(size::XL))
                    .font_weight(FontWeight::SEMIBOLD)
                    .child("Consumer groups"),
            )
            .child(div().text_color(t.text_muted).font_features(tnum()).child(
                if g.view.len() == total {
                    format_thousands(total as u64)
                } else {
                    format!(
                        "{} of {}",
                        format_thousands(g.view.len() as u64),
                        format_thousands(total as u64)
                    )
                },
            ))
            .when_some(g.snapshot.as_ref().map(|s| s.elapsed), |el, e| {
                el.child(
                    div()
                        .text_size(px(size::XS))
                        .text_color(t.text_faint)
                        .child(format!("listed in {} ms", e.as_millis())),
                )
            });
        let live = g.loading.then(|| {
            div()
                .text_size(px(size::XS))
                .text_color(t.text_muted)
                // Static on purpose: a looping animation would repaint every frame for as
                // long as a slow refresh runs (idle CPU, RFC 0003).
                .child("Refreshing…")
                .into_any_element()
        });
        let toolbar = self.render_toolbar(
            t,
            &self.groups.filter,
            title.into_any_element(),
            live,
            window,
            cx,
        );

        // State filter chips with counts.
        let opts = [
            (
                StateFilter::All,
                "All",
                format_thousands(g.counts[0] as u64),
            ),
            (
                StateFilter::Stable,
                "Stable",
                format_thousands(g.counts[1] as u64),
            ),
            (
                StateFilter::Empty,
                "Empty",
                format_thousands(g.counts[2] as u64),
            ),
            (
                StateFilter::Rebalancing,
                "Rebalancing",
                format_thousands(g.counts[3] as u64),
            ),
        ];
        let chips = segmented(t, "grp-state", &opts, g.state_filter, |v| {
            let l = cx.listener(move |this, _: &ClickEvent, _, cx| {
                this.groups.state_filter = v;
                let q = this.groups.filter.read(cx).text().to_string();
                this.groups.rebuild(&q);
                this.groups.scroll.scroll_to_item(0, ScrollStrategy::Top);
                cx.notify();
            });
            Box::new(l)
        });
        let hdr = |label: &'static str,
                   sort: GroupSort,
                   w: Option<f32>,
                   right: bool,
                   cx: &mut Context<Self>| {
            let active = self.groups.sort == sort;
            let arrow = if self.groups.desc {
                Icon::ArrowDown
            } else {
                Icon::ArrowUp
            };
            let mut el = div()
                .id(label)
                .flex()
                .items_center()
                .gap_1()
                .cursor_pointer()
                .when(right, |e| e.justify_end())
                .when(active, |e| e.text_color(t.text))
                .hover(|s| s.text_color(t.text))
                .on_click(
                    cx.listener(move |this, _: &ClickEvent, _, cx| this.cycle_group_sort(sort, cx)),
                )
                .child(label);
            el = match w {
                Some(w) => el.w(px(w)).flex_none(),
                None => el.flex_1(),
            };
            el.when(active, |e| e.child(icon(arrow, 10., t.accent)))
        };
        let header = div()
            .h(px(30.))
            .flex_none()
            .mx_2()
            .px_4()
            .flex()
            .items_center()
            .gap_4()
            .border_b_1()
            .border_color(t.border)
            .text_size(px(size::XS))
            .font_weight(FontWeight::MEDIUM)
            .text_color(t.text_faint)
            .child(hdr("Group", GroupSort::Name, None, false, cx))
            .child(div().w(px(76.)).flex_none().child("Type"))
            .child(hdr("State", GroupSort::State, Some(128.), false, cx))
            .child(hdr("Members", GroupSort::Members, Some(64.), true, cx))
            .child(div().w(px(56.)).flex_none().text_right().child("Parts"))
            .child(hdr("Lag", GroupSort::Lag, Some(84.), true, cx))
            .child(div().w(px(116.)).flex_none().text_right().child("Trend"));

        let body: AnyElement = if g.snapshot.is_none() && g.error.is_none() {
            skeleton(t, 14).into_any_element()
        } else if g.snapshot.is_none() {
            empty_state(t, Icon::Users, "Can't list consumer groups", g.error.as_deref().unwrap_or(""), Some("Check that the cluster is reachable; kaf doctor diagnoses connection problems.")).into_any_element()
        } else if total == 0 {
            empty_state(
                t,
                Icon::Users,
                "No consumer groups yet",
                "Nothing has committed offsets or joined a group on this cluster.",
                Some("Start a consumer with a group: kaf consume <topic> -g <group>"),
            )
            .into_any_element()
        } else if g.view.is_empty() {
            empty_state(
                t,
                Icon::Search,
                "No matching groups",
                "No group matches this filter.",
                Some("Press Esc to clear it, or pick All above."),
            )
            .into_any_element()
        } else {
            uniform_list(
                "groups",
                g.view.len(),
                cx.processor(|this, range: Range<usize>, _w, cx| {
                    let t = cx.global::<Theme>().clone();
                    range
                        .map(|vi| this.render_group_row(&t, vi, cx))
                        .collect::<Vec<_>>()
                }),
            )
            .track_scroll(&g.scroll)
            .flex_1()
            .into_any_element()
        };
        div()
            .flex_1()
            .min_h_0()
            .flex()
            .flex_col()
            .child(toolbar)
            .child(
                div()
                    .px_6()
                    .pb_2()
                    .flex()
                    .items_center()
                    .gap_3()
                    .child(chips),
            )
            .child(
                div()
                    .id("groups-view")
                    .key_context("Browse")
                    .track_focus(&self.browse_focus)
                    .flex_1()
                    .min_h_0()
                    .flex()
                    .flex_col()
                    .child(
                        div()
                            .px_6()
                            .flex()
                            .flex_col()
                            .gap_2()
                            .children(self.group_banners(t)),
                    )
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
            .into_any_element()
    }

    fn group_banners(&self, t: &Theme) -> Vec<AnyElement> {
        let g = &self.groups;
        let mut banners = Vec::new();
        if let Some(snap) = &g.snapshot
            && !snap.failures.is_empty()
        {
            banners.push(
                banner(
                    t,
                    t.warning,
                    Icon::Activity,
                    &format!(
                        "{} broker{} didn't answer; their groups are missing from this list",
                        snap.failures.len(),
                        if snap.failures.len() == 1 { "" } else { "s" }
                    ),
                    Some(&snap.failures.join(" · ")),
                )
                .into_any_element(),
            );
        }
        if let Some(snap) = &g.snapshot {
            let bad: Vec<&GroupRow> = snap
                .rows
                .iter()
                .filter(|r| r.unavailable.is_some())
                .collect();
            if let Some(first) = bad.first() {
                let kept = bad.iter().filter(|r| r.stale).count();
                banners.push(
                    banner(
                        t,
                        t.warning,
                        Icon::Activity,
                        &format!(
                            "Lag unavailable for {} group{}",
                            format_thousands(bad.len() as u64),
                            if bad.len() == 1 { "" } else { "s" }
                        ),
                        Some(&format!(
                            "{}: {}{}",
                            first.name,
                            first.unavailable.as_deref().unwrap_or(""),
                            if kept > 0 {
                                format!(" · showing last known values for {kept}")
                            } else {
                                String::new()
                            }
                        )),
                    )
                    .into_any_element(),
                );
            }
        }
        if let Some(e) = &g.error
            && g.snapshot.is_some()
        {
            banners.push(
                banner(
                    t,
                    t.danger,
                    Icon::Activity,
                    "Couldn't refresh groups; showing the last result",
                    Some(e),
                )
                .into_any_element(),
            );
        }
        banners
    }

    fn render_group_row(&self, t: &Theme, vi: usize, cx: &mut Context<Self>) -> AnyElement {
        let g = &self.groups;
        let (ri, pos) = &g.view[vi];
        let Some(r) = g.snapshot.as_ref().and_then(|s| s.rows.get(*ri as usize)) else {
            return div().into_any_element();
        };
        let selected = vi == g.sel;
        let name = r.name.clone();
        let sc = state_color(t, &r.state);
        let hist = g.hist.get(&r.name).cloned().unwrap_or_default();
        let lag_color = match r.lag {
            Some(l) if l > 100_000 => t.danger,
            Some(l) if l > 5_000 => t.warning,
            Some(0) => t.text_faint,
            _ => t.text,
        };
        let row =
            div()
                .id(("grp", vi))
                .role(Role::Row)
                .aria_label(format!(
                    "Group {}, {}, lag {}",
                    r.name,
                    r.state,
                    lag_text(r.lag)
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
                    this.groups.sel = vi;
                    this.groups.sel_name = Some(name.clone());
                    if e.click_count() >= 2 {
                        let n = name.clone();
                        this.open_group(&n, window, cx);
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
                            Icon::Users,
                            14.,
                            if selected { t.accent } else { t.text_faint },
                        ))
                        .child(div().truncate().child(highlighted(&r.name, pos, t.accent))),
                )
                .child(div().w(px(76.)).flex_none().flex().child(chip(
                    t,
                    None,
                    kind_label(&r.kind),
                )))
                .child(div().w(px(128.)).flex_none().flex().child(if r.stale {
                    pill(
                        t.text_faint,
                        if r.unavailable.is_some() {
                            "stale · lag unavailable"
                        } else {
                            "stale · broker down"
                        },
                    )
                } else {
                    pill(sc, state_label(&r.state))
                }))
                .child(
                    div()
                        .w(px(64.))
                        .flex_none()
                        .text_right()
                        .font_features(tnum())
                        .text_color(if r.members == 0 {
                            t.text_faint
                        } else {
                            t.text_muted
                        })
                        .child(r.members.to_string()),
                )
                .child(
                    div()
                        .w(px(56.))
                        .flex_none()
                        .text_right()
                        .font_features(tnum())
                        .text_color(t.text_faint)
                        .child(human_count(u64::from(r.partitions))),
                )
                .child(
                    div()
                        .w(px(84.))
                        .flex_none()
                        .text_right()
                        .font_features(tnum())
                        .text_color(lag_color)
                        .child(lag_text(r.lag)),
                )
                .child(div().w(px(116.)).h(px(18.)).flex_none().child(spark_path(
                    &hist,
                    if r.lag.unwrap_or(0) > 0 {
                        t.accent
                    } else {
                        t.text_faint
                    },
                    t.accent.opacity(0.14),
                )));
        div().w_full().px_2().child(row).into_any_element()
    }
}

// ---- rendering: detail -------------------------------------------------------

fn stat_tile(t: &Theme, label: &str, value: String, sub: Option<String>, color: Hsla) -> Div {
    div()
        .flex_1()
        .min_w(px(150.))
        .h(px(66.))
        .px_3()
        .py_2()
        .flex()
        .flex_col()
        .justify_between()
        .rounded(px(8.))
        .bg(t.surface)
        .border_1()
        .border_color(t.border)
        .child(
            div()
                .text_size(px(size::XS))
                .text_color(t.text_faint)
                .child(label.to_string()),
        )
        .child(
            div()
                .flex()
                .items_baseline()
                .gap_2()
                .child(
                    div()
                        .text_size(px(size::XL))
                        .font_weight(FontWeight::SEMIBOLD)
                        .font_features(tnum())
                        .text_color(color)
                        .child(value),
                )
                .children(sub.map(|s| {
                    div()
                        .text_size(px(size::XS))
                        .text_color(t.text_muted)
                        .child(s)
                })),
        )
}

impl KafApp {
    pub(super) fn render_group_detail(
        &mut self,
        t: &Theme,
        window: &Window,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let read_only = self.cluster_read_only();
        let cluster_name = self.clusters[self.cluster].name.clone();
        let Some(st) = self.group_detail.as_ref() else {
            return div().into_any_element();
        };
        let Some(d) = st.detail.as_ref() else {
            // First load, or the group is gone before we ever saw it.
            let body = match (&st.gone, &st.error) {
                (Some(g), _) => empty_state(
                    t,
                    Icon::Users,
                    "Group not found",
                    g,
                    Some(
                        "It may have been deleted, or it is an empty group whose offsets expired.",
                    ),
                )
                .into_any_element(),
                (_, Some(e)) => empty_state(
                    t,
                    Icon::Users,
                    "Can't describe this group",
                    e,
                    Some("Press Esc to go back to the list."),
                )
                .into_any_element(),
                _ => skeleton(t, 10).into_any_element(),
            };
            return div()
                .flex_1()
                .min_h_0()
                .flex()
                .flex_col()
                .child(
                    div()
                        .px_6()
                        .pt_4()
                        .text_size(px(size::XL))
                        .font_weight(FontWeight::SEMIBOLD)
                        .child(st.name.clone()),
                )
                .child(body)
                .into_any_element();
        };
        let name = st.name.clone();
        let sc = state_color(t, &d.state);
        let total_lag = d.total_lag();
        let topics = d.topics();
        let empty_group = d.is_empty();
        let tab = st.tab;
        let n_members = d.members.len();
        let n_parts = d.offsets.len();
        let streams = d.streams.is_some();
        let updated = st.updated.clone();

        let action =
            |id: &'static str, label: &'static str, ic: Icon, kind: BtnKind, key: &'static str| {
                let enabled = !read_only;
                button(t, id, label, Some(ic), kind, enabled)
                    .child(div().ml_1().opacity(0.7).child(kbd(t, key)))
            };
        let actions = div()
            .flex()
            .items_center()
            .gap_2()
            .child(
                action(
                    "reset",
                    "Reset offsets",
                    Icon::ArrowUp,
                    BtnKind::Default,
                    "O",
                )
                .on_click(cx.listener(|this, _: &ClickEvent, w, cx| this.open_reset_dialog(w, cx))),
            )
            .child(
                action("del-off", "Delete offsets", Icon::X, BtnKind::Default, "⇧D").on_click(
                    cx.listener(|this, _: &ClickEvent, w, cx| {
                        this.open_delete_offsets_dialog(w, cx)
                    }),
                ),
            )
            .child(
                action("del-grp", "Delete group", Icon::X, BtnKind::Danger, "D").on_click(
                    cx.listener(|this, _: &ClickEvent, w, cx| this.open_delete_group_dialog(w, cx)),
                ),
            );

        let title = div()
            .px_6()
            .pt_4()
            .pb_2()
            .flex()
            .items_center()
            .justify_between()
            .child(
                div()
                    .flex()
                    .items_center()
                    .gap_3()
                    .child(
                        div()
                            .text_size(px(size::XL))
                            .font_weight(FontWeight::SEMIBOLD)
                            .child(name.clone()),
                    )
                    .child(pill(sc, state_label(&d.state)))
                    .child(chip(t, None, kind_label(&d.kind)))
                    .children(
                        d.assignor
                            .clone()
                            .map(|a| chip(t, None, format!("assignor {a}"))),
                    )
                    .children(d.epoch.map(|e| chip(t, None, format!("epoch {e}")))),
            )
            .child(actions);

        let mut notes: Vec<AnyElement> = Vec::new();
        if read_only {
            notes.push(banner(t, t.warning, Icon::Key, &format!("{cluster_name} is read-only"), Some("Resetting offsets and deleting are disabled for this cluster (read-only: true in your kaf config).")).into_any_element());
        }
        if let Some(g) = &st.gone {
            notes.push(
                banner(
                    t,
                    t.danger,
                    Icon::Activity,
                    "This group no longer exists",
                    Some(g),
                )
                .into_any_element(),
            );
        } else if let Some(e) = &st.error {
            notes.push(
                banner(
                    t,
                    t.danger,
                    Icon::Activity,
                    "Couldn't refresh this group; showing the last result",
                    Some(e),
                )
                .into_any_element(),
            );
        }
        if d.kind == "share" {
            notes.push(banner(t, t.info, Icon::Radio, "Share group (KIP-932)", Some("Lag is measured from each share partition's start offset; offsets can't be reset for share groups.")).into_any_element());
        }
        if !d.warnings.is_empty() {
            let shown: Vec<String> = d.warnings.iter().take(3).cloned().collect();
            let more = d.warnings.len().saturating_sub(3);
            let body = if more > 0 {
                format!("{} (+{more} more)", shown.join(" · "))
            } else {
                shown.join(" · ")
            };
            notes.push(
                banner(
                    t,
                    t.warning,
                    Icon::Activity,
                    "Some offsets could not be read",
                    Some(&body),
                )
                .into_any_element(),
            );
        }

        // Chart + tiles
        let chart_vals = st.hist.clone();
        let chart = div()
            .flex_1()
            .min_w_0()
            .h(px(150.))
            .p_3()
            .flex()
            .flex_col()
            .gap_2()
            .rounded(px(8.))
            .bg(t.surface)
            .border_1()
            .border_color(t.border)
            .child(
                div()
                    .flex()
                    .justify_between()
                    .text_size(px(size::XS))
                    .text_color(t.text_faint)
                    .child("Total lag over time")
                    .child(div().font_features(tnum()).child(format!(
                        "max {}",
                        human_count(chart_vals.iter().cloned().fold(0.0f32, f32::max) as u64)
                    ))),
            )
            .child(
                div()
                    .flex_1()
                    .min_h_0()
                    .child(line_chart(t, &chart_vals, t.accent)),
            )
            .child(
                div()
                    .flex()
                    .justify_between()
                    .text_size(px(10.))
                    .text_color(t.text_faint)
                    .child(format!("{} samples", chart_vals.len()))
                    .child("now"),
            );
        let lag_color = if total_lag > 100_000 {
            t.danger
        } else if total_lag > 5_000 {
            t.warning
        } else {
            t.text
        };
        let tiles = div()
            .w(px(420.))
            .flex_none()
            .flex()
            .flex_col()
            .gap_2()
            .child(
                div()
                    .flex()
                    .gap_2()
                    .child(stat_tile(
                        t,
                        "Total lag",
                        format_thousands(total_lag.max(0) as u64),
                        None,
                        lag_color,
                    ))
                    .child(stat_tile(
                        t,
                        "Members",
                        n_members.to_string(),
                        if empty_group {
                            Some("none active".into())
                        } else {
                            None
                        },
                        if empty_group { t.text_muted } else { t.text },
                    )),
            )
            .child(
                div()
                    .flex()
                    .gap_2()
                    .child(stat_tile(
                        t,
                        "Partitions",
                        format_thousands(n_parts as u64),
                        Some(format!(
                            "{} topic{}",
                            topics.len(),
                            if topics.len() == 1 { "" } else { "s" }
                        )),
                        t.text,
                    ))
                    .child(stat_tile(t, "Updated", updated, None, t.text_muted)),
            );

        // Tabs + filter
        let tab_btn = |id: &'static str,
                       label: String,
                       active: bool,
                       which: DetailTab,
                       cx: &mut Context<Self>| {
            div()
                .id(id)
                .h(px(32.))
                .px_3()
                .flex()
                .items_center()
                .cursor_pointer()
                .border_b_2()
                .text_color(if active { t.text } else { t.text_muted })
                .font_weight(FontWeight::MEDIUM)
                .border_color(if active {
                    t.accent
                } else {
                    gpui::transparent_black()
                })
                .hover(|s| s.text_color(t.text))
                .on_click(cx.listener(move |this, _: &ClickEvent, _, cx| {
                    if let Some(d) = this.group_detail.as_mut() {
                        d.tab = which;
                    }
                    cx.notify();
                }))
                .child(label)
        };
        let lagging = st.only_lagging;
        let tabs = div()
            .px_6()
            .mt_3()
            .flex()
            .items_end()
            .justify_between()
            .border_b_1()
            .border_color(t.border)
            .child(
                div()
                    .flex()
                    .child(tab_btn(
                        "tab-parts",
                        format!("Partitions  {}", format_thousands(n_parts as u64)),
                        tab == DetailTab::Partitions,
                        DetailTab::Partitions,
                        cx,
                    ))
                    .child(tab_btn(
                        "tab-members",
                        format!("Members  {n_members}"),
                        tab == DetailTab::Members,
                        DetailTab::Members,
                        cx,
                    ))
                    .when(streams, |el| {
                        el.child(tab_btn(
                            "tab-tasks",
                            "Streams tasks".into(),
                            tab == DetailTab::Tasks,
                            DetailTab::Tasks,
                            cx,
                        ))
                    }),
            )
            .when(tab == DetailTab::Partitions, |el| {
                el.child(
                    div()
                        .pb_1()
                        .flex()
                        .items_center()
                        .gap_2()
                        .child(
                            button(
                                t,
                                "only-lag",
                                "Only lagging",
                                Some(Icon::Filter),
                                if lagging {
                                    BtnKind::Primary
                                } else {
                                    BtnKind::Default
                                },
                                true,
                            )
                            .on_click(cx.listener(
                                |this, _: &ClickEvent, _, cx| {
                                    let q = this.group_offsets_filter.read(cx).text().to_string();
                                    if let Some(d) = this.group_detail.as_mut() {
                                        d.only_lagging = !d.only_lagging;
                                        d.rebuild(&q);
                                    }
                                    cx.notify();
                                },
                            )),
                        )
                        .child(self.filter_box(t, &self.group_offsets_filter, 240., window, cx)),
                )
            });

        let body: AnyElement = match tab {
            DetailTab::Partitions => self.render_partitions_table(t, cx),
            DetailTab::Members => self.render_members_table(t, cx),
            DetailTab::Tasks => self.render_tasks(t),
        };

        div()
            .id("group-detail")
            .key_context("Browse")
            .track_focus(&self.browse_focus)
            .flex_1()
            .min_h_0()
            .flex()
            .flex_col()
            .child(title)
            .child(div().px_6().flex().flex_col().gap_2().children(notes))
            .child(div().px_6().py_2().flex().gap_3().child(chart).child(tiles))
            .child(tabs)
            .child(div().flex_1().min_h_0().flex().flex_col().child(body))
            .into_any_element()
    }

    /// A compact filter input (no title) used inside tables.
    pub(super) fn filter_box(
        &self,
        t: &Theme,
        input: &Entity<TextInput>,
        width: f32,
        window: &Window,
        cx: &App,
    ) -> Div {
        let focused = input.read(cx).focus_handle(cx).is_focused(window);
        div()
            .w(px(width))
            .h(px(28.))
            .px_2p5()
            .flex()
            .items_center()
            .gap_2()
            .rounded(px(6.))
            .border_1()
            .bg(t.surface)
            .when(focused, |el| el.border_color(t.accent))
            .when(!focused, |el| el.border_color(t.border_strong))
            .child(icon(Icon::Search, 13., t.text_faint))
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .line_height(px(18.))
                    .child(input.clone()),
            )
    }

    fn render_partitions_table(&self, t: &Theme, cx: &mut Context<Self>) -> AnyElement {
        let Some(st) = self.group_detail.as_ref() else {
            return div().into_any_element();
        };
        let header = div()
            .h(px(28.))
            .flex_none()
            .mx_6()
            .flex()
            .items_center()
            .gap_4()
            .text_size(px(size::XS))
            .font_weight(FontWeight::MEDIUM)
            .text_color(t.text_faint)
            .child(div().flex_1().child("Topic"))
            .child(div().w(px(44.)).flex_none().text_right().child("Part"))
            .child(
                div()
                    .w(px(104.))
                    .flex_none()
                    .text_right()
                    .child("Committed"),
            )
            .child(div().w(px(104.)).flex_none().text_right().child("End"))
            .child(div().w(px(230.)).flex_none().child("Lag"))
            .child(div().w(px(150.)).flex_none().child("Member"))
            .child(div().w(px(24.)).flex_none());
        let no_offsets = st.detail.as_ref().is_some_and(|d| d.offsets.is_empty());
        let body: AnyElement = if no_offsets {
            empty_state(
                t,
                Icon::Database,
                "No committed offsets",
                "This group has no committed offsets and no assigned partitions. Its topic may have been deleted, or its offsets expired.",
                Some("Nothing to reset. Delete the group if it is no longer needed."),
            )
            .into_any_element()
        } else if st.view.is_empty() {
            empty_state(
                t,
                Icon::Search,
                "No partitions to show",
                if st.only_lagging {
                    "No partition has lag."
                } else {
                    "No partition matches this filter."
                },
                Some("Clear the filter or turn off Only lagging."),
            )
            .into_any_element()
        } else {
            uniform_list(
                "group-parts",
                st.view.len(),
                cx.processor(|this, range: Range<usize>, _w, cx| {
                    let t = cx.global::<Theme>().clone();
                    range
                        .map(|vi| this.render_partition_row(&t, vi, cx))
                        .collect::<Vec<_>>()
                }),
            )
            .track_scroll(&st.scroll)
            .flex_1()
            .into_any_element()
        };
        div()
            .flex_1()
            .min_h_0()
            .flex()
            .flex_col()
            .child(header)
            .child(div().flex_1().min_h_0().flex().flex_col().child(body))
            .into_any_element()
    }

    fn render_partition_row(&self, t: &Theme, vi: usize, cx: &mut Context<Self>) -> AnyElement {
        let Some(st) = self.group_detail.as_ref() else {
            return div().into_any_element();
        };
        let Some(o) = st.offset(vi) else {
            return div().into_any_element();
        };
        let selected = vi == st.sel;
        let frac = (o.lag.unwrap_or(0).max(0) as f32 / st.max_lag as f32).clamp(0.0, 1.0);
        let bar_color = if o.lag.unwrap_or(0) == 0 {
            t.success
        } else if frac > 0.6 {
            t.danger
        } else if frac > 0.25 {
            t.warning
        } else {
            t.accent
        };
        let row = div()
            .id(("part", vi))
            .role(Role::Row)
            .aria_label(format!(
                "{} partition {}, lag {}",
                o.topic,
                o.partition,
                lag_text(o.lag)
            ))
            .aria_selected(selected)
            .w_full()
            .h(px(ROW_H))
            .px_0()
            .flex()
            .items_center()
            .gap_4()
            .rounded(px(5.))
            .cursor_pointer()
            .when(selected, |el| el.bg(t.selection))
            .when(!selected, |el| el.hover(|s| s.bg(t.hover)))
            .on_click(cx.listener(move |this, e: &ClickEvent, window, cx| {
                if let Some(d) = this.group_detail.as_mut() {
                    d.sel = vi;
                    d.sel_key = d.offset(vi).map(|o| (o.topic.clone(), o.partition));
                }
                if e.click_count() >= 2 {
                    this.open_selected_partition(window, cx);
                }
                window.focus(&this.browse_focus, cx);
                cx.notify();
            }))
            .child(
                div()
                    .flex_1()
                    .min_w_0()
                    .truncate()
                    .pl_2()
                    .child(o.topic.clone()),
            )
            .child(
                div()
                    .w(px(44.))
                    .flex_none()
                    .text_right()
                    .font_features(tnum())
                    .text_color(t.text_muted)
                    .child(o.partition.to_string()),
            )
            .child(
                div()
                    .w(px(104.))
                    .flex_none()
                    .text_right()
                    .font_features(tnum())
                    .child(match o.committed {
                        Some(c) => div()
                            .child(format_thousands(c.max(0) as u64))
                            .into_any_element(),
                        None => div()
                            .text_color(t.warning)
                            .child("no commit")
                            .into_any_element(),
                    }),
            )
            .child(
                div()
                    .w(px(104.))
                    .flex_none()
                    .text_right()
                    .font_features(tnum())
                    .text_color(t.text_muted)
                    .child(format_thousands(o.end.max(0) as u64)),
            )
            .child(
                div()
                    .w(px(230.))
                    .flex_none()
                    .flex()
                    .items_center()
                    .gap_2()
                    .child(
                        div()
                            .w(px(120.))
                            .h(px(6.))
                            .flex_none()
                            .rounded_full()
                            .bg(t.border)
                            .child(div().h_full().rounded_full().bg(bar_color).w(px(
                                120. * frac.max(if o.lag.unwrap_or(0) > 0 { 0.02 } else { 0.0 })
                            ))),
                    )
                    .child(
                        div()
                            .font_features(tnum())
                            .text_color(if o.lag.unwrap_or(0) == 0 {
                                t.text_faint
                            } else {
                                t.text
                            })
                            .child(lag_text(o.lag)),
                    )
                    .when(o.open_txn, |el| el.child(chip(t, None, "txn")))
                    .children(o.error.clone().map(|e| {
                        div()
                            .text_size(px(size::XS))
                            .text_color(t.danger)
                            .truncate()
                            .child(e)
                    })),
            )
            .child(
                div()
                    .w(px(150.))
                    .flex_none()
                    .truncate()
                    .text_color(t.text_muted)
                    .child(o.member.clone().unwrap_or_else(|| "—".into())),
            )
            .child(
                div()
                    .w(px(24.))
                    .flex_none()
                    .flex()
                    .justify_center()
                    .child(icon(
                        Icon::Enter,
                        13.,
                        if selected { t.accent } else { t.text_faint },
                    )),
            );
        div().w_full().px_6().child(row).into_any_element()
    }

    fn render_members_table(&self, t: &Theme, cx: &mut Context<Self>) -> AnyElement {
        let Some(st) = self.group_detail.as_ref() else {
            return div().into_any_element();
        };
        let Some(d) = st.detail.as_ref() else {
            return div().into_any_element();
        };
        if d.members.is_empty() {
            return empty_state(t, Icon::Users, "No active members", "This group has no consumers right now; its committed offsets are still shown on the Partitions tab.", Some("Offsets of an empty group can be reset.")).into_any_element();
        }
        let header = div()
            .h(px(28.))
            .flex_none()
            .mx_6()
            .flex()
            .items_center()
            .gap_4()
            .text_size(px(size::XS))
            .font_weight(FontWeight::MEDIUM)
            .text_color(t.text_faint)
            .child(div().w(px(180.)).flex_none().child("Client"))
            .child(div().w(px(230.)).flex_none().child("Member ID"))
            .child(div().w(px(130.)).flex_none().child("Host"))
            .child(div().w(px(70.)).flex_none().text_right().child("Assigned"))
            .child(div().flex_1().child("Assignment"));
        let list = uniform_list(
            "group-members",
            d.members.len(),
            cx.processor(|this, range: Range<usize>, _w, cx| {
                let t = cx.global::<Theme>().clone();
                let Some(d) = this.group_detail.as_ref().and_then(|s| s.detail.as_ref()) else {
                    return Vec::new();
                };
                range
                    .filter_map(|i| d.members.get(i).map(|m| (i, m)))
                    .map(|(i, m)| {
                        let assignment = match &m.assignment {
                            None => div()
                                .text_color(t.warning)
                                .child("not readable (embedded protocol)")
                                .into_any_element(),
                            Some(a) if a.is_empty() => div()
                                .text_color(t.text_faint)
                                .child("none")
                                .into_any_element(),
                            Some(a) => div()
                                .truncate()
                                .text_color(t.text_muted)
                                .child(
                                    a.iter()
                                        .map(|(tp, ps)| format!("{tp}: {}", range_text(ps)))
                                        .collect::<Vec<_>>()
                                        .join("   "),
                                )
                                .into_any_element(),
                        };
                        div()
                            .w_full()
                            .px_6()
                            .child(
                                div()
                                    .id(("member", i))
                                    .w_full()
                                    .h(px(36.))
                                    .flex()
                                    .items_center()
                                    .gap_4()
                                    .rounded(px(5.))
                                    .hover(|s| s.bg(t.hover))
                                    .child(
                                        div()
                                            .w(px(180.))
                                            .flex_none()
                                            .truncate()
                                            .pl_2()
                                            .font_weight(FontWeight::MEDIUM)
                                            .child(m.client_id.clone()),
                                    )
                                    .child(
                                        div()
                                            .w(px(230.))
                                            .flex_none()
                                            .truncate()
                                            .font_family(MONO_FONT)
                                            .text_size(px(size::XS))
                                            .text_color(t.text_muted)
                                            .child(m.member_id.clone()),
                                    )
                                    .child(
                                        div()
                                            .w(px(130.))
                                            .flex_none()
                                            .truncate()
                                            .text_color(t.text_muted)
                                            .child(m.host.clone()),
                                    )
                                    .child(
                                        div()
                                            .w(px(70.))
                                            .flex_none()
                                            .text_right()
                                            .font_features(tnum())
                                            .child(m.assigned_count().to_string()),
                                    )
                                    .child(
                                        div()
                                            .flex_1()
                                            .min_w_0()
                                            .flex()
                                            .items_center()
                                            .gap_2()
                                            .child(div().flex_1().min_w_0().child(assignment))
                                            .children(
                                                m.instance_id.clone().map(|x| chip(&t, None, x)),
                                            )
                                            .children(m.rack.clone().map(|x| chip(&t, None, x))),
                                    ),
                            )
                            .into_any_element()
                    })
                    .collect::<Vec<_>>()
            }),
        )
        .track_scroll(&st.member_scroll)
        .flex_1();
        div()
            .flex_1()
            .min_h_0()
            .flex()
            .flex_col()
            .child(header)
            .child(list)
            .into_any_element()
    }

    fn render_tasks(&self, t: &Theme) -> AnyElement {
        let Some(s) = self
            .group_detail
            .as_ref()
            .and_then(|s| s.detail.as_ref())
            .and_then(|d| d.streams.as_ref())
        else {
            return div().into_any_element();
        };
        div()
            .px_6()
            .py_3()
            .flex()
            .flex_col()
            .gap_4()
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap_1p5()
                    .child(
                        div()
                            .text_size(px(size::XS))
                            .text_color(t.text_faint)
                            .child(format!(
                                "Topology epoch {}",
                                s.topology_epoch.map_or("—".into(), |e| e.to_string())
                            )),
                    )
                    .children(s.subtopologies.iter().map(|(id, tps)| {
                        div()
                            .flex()
                            .items_center()
                            .gap_2()
                            .child(chip(t, None, format!("subtopology {id}")))
                            .child(div().text_color(t.text_muted).child(tps.join(", ")))
                    })),
            )
            .child(
                div()
                    .flex()
                    .flex_col()
                    .gap_1p5()
                    .children(s.members.iter().map(|(m, active, standby, warm)| {
                        div()
                            .flex()
                            .items_center()
                            .gap_3()
                            .child(
                                div()
                                    .w(px(230.))
                                    .truncate()
                                    .font_family(MONO_FONT)
                                    .text_size(px(size::XS))
                                    .text_color(t.text_muted)
                                    .child(m.clone()),
                            )
                            .child(chip(t, None, format!("{} active", active.len())))
                            .child(chip(t, None, format!("{} standby", standby.len())))
                            .child(chip(t, None, format!("{} warmup", warm.len())))
                            .child(
                                div()
                                    .truncate()
                                    .text_color(t.text_muted)
                                    .child(active.join("  ")),
                            )
                    })),
            )
            .into_any_element()
    }
}

// ---- rendering: dialogs ------------------------------------------------------

impl KafApp {
    pub(super) fn render_dialog(&self, t: &Theme, cx: &mut Context<Self>) -> Option<AnyElement> {
        let st = self.group_detail.as_ref()?;
        let dialog = st.dialog.as_ref()?;
        let d = st.detail.as_ref()?;
        let group = st.name.clone();
        let header = |title: &str, danger: bool, cx: &mut Context<Self>| {
            div()
                .h(px(52.))
                .flex_none()
                .px_5()
                .flex()
                .items_center()
                .justify_between()
                .border_b_1()
                .border_color(t.border)
                .child(
                    div()
                        .flex()
                        .items_center()
                        .gap_2p5()
                        .child(
                            div()
                                .text_size(px(size::LG))
                                .font_weight(FontWeight::SEMIBOLD)
                                .text_color(if danger { t.danger } else { t.text })
                                .child(title.to_string()),
                        )
                        .child(chip(t, Some(Icon::Users), group.clone())),
                )
                .child(
                    div()
                        .id("dlg-close")
                        .size(px(26.))
                        .rounded(px(6.))
                        .flex()
                        .items_center()
                        .justify_center()
                        .cursor_pointer()
                        .hover(|s| s.bg(t.hover))
                        .on_click(cx.listener(|this, _: &ClickEvent, w, cx| {
                            this.close_dialog(w, cx);
                        }))
                        .child(icon(Icon::X, 14., t.text_muted)),
                )
        };
        let footer = |buttons: Vec<AnyElement>| {
            div()
                .h(px(56.))
                .flex_none()
                .px_5()
                .flex()
                .items_center()
                .justify_end()
                .gap_2()
                .border_t_1()
                .border_color(t.border)
                .bg(t.surface)
                .children(buttons)
        };
        let cancel = button(t, "dlg-cancel", "Cancel", None, BtnKind::Ghost, true)
            .on_click(cx.listener(|this, _: &ClickEvent, w, cx| {
                this.close_dialog(w, cx);
            }))
            .child(div().ml_1().child(kbd(t, "Esc")))
            .into_any_element();
        let scope_chips = |scope: &Scope, is_reset: bool, cx: &mut Context<Self>| {
            let mut opts: Vec<(Scope, String)> = vec![(
                Scope::All,
                format!(
                    "All {} partitions",
                    format_thousands(d.offsets.len() as u64)
                ),
            )];
            let topics = d.topics();
            if topics.len() > 1 {
                for tp in topics.iter().take(6) {
                    opts.push((Scope::Topic(tp.clone()), tp.clone()));
                }
            }
            if let Some(o) = st.offset(st.sel) {
                opts.push((
                    Scope::Partition(o.topic.clone(), o.partition),
                    format!("Selected: {}-{}", o.topic, o.partition),
                ));
            }
            div()
                .flex()
                .flex_wrap()
                .gap_1p5()
                .children(opts.into_iter().enumerate().map(|(i, (sc, label))| {
                    let active = &sc == scope;
                    let target = sc.clone();
                    div()
                        .id(("scope", i))
                        .h(px(24.))
                        .px_2p5()
                        .flex()
                        .items_center()
                        .rounded(px(6.))
                        .cursor_pointer()
                        .border_1()
                        .text_size(px(size::XS))
                        .font_weight(FontWeight::MEDIUM)
                        .when(active, |el| {
                            el.bg(t.selection)
                                .border_color(t.selection_border)
                                .text_color(t.text)
                        })
                        .when(!active, |el| {
                            el.border_color(t.border_strong)
                                .text_color(t.text_muted)
                                .hover(|s| s.bg(t.hover))
                        })
                        .on_click(cx.listener(move |this, _: &ClickEvent, w, cx| {
                            let target = target.clone();
                            match this.group_detail.as_mut().and_then(|d| d.dialog.as_mut()) {
                                Some(Dialog::Reset {
                                    scope, plan, error, ..
                                }) => {
                                    *scope = target;
                                    *plan = PlanState::Idle;
                                    *error = None;
                                }
                                Some(Dialog::DeleteOffsets { scope, error, .. }) => {
                                    *scope = target;
                                    *error = None;
                                }
                                _ => {}
                            }
                            if is_reset {
                                this.dialog_preview(w, cx);
                            }
                            cx.notify();
                        }))
                        .child(label)
                }))
        };
        let card = match dialog {
            Dialog::Reset {
                preset,
                value,
                scope,
                plan,
                applying,
                armed,
                error,
                ..
            } => {
                let armed_now =
                    matches!((plan, armed), (PlanState::Ready(p), Some(id)) if p.id == *id);
                let preset = *preset;
                let presets = [
                    (ResetPreset::Earliest, "Earliest"),
                    (ResetPreset::Latest, "Latest"),
                    (ResetPreset::Offset, "Offset"),
                    (ResetPreset::Time, "Timestamp"),
                    (ResetPreset::Shift, "Shift"),
                ];
                let preset_row = div()
                    .flex()
                    .items_center()
                    .p(px(2.))
                    .gap(px(2.))
                    .rounded(px(7.))
                    .bg(t.surface)
                    .border_1()
                    .border_color(t.border)
                    .children(presets.iter().enumerate().map(|(i, (p, label))| {
                        let p = *p;
                        let active = p == preset;
                        div()
                            .id(("preset", i))
                            .h(px(24.))
                            .px_3()
                            .flex()
                            .items_center()
                            .rounded(px(5.))
                            .cursor_pointer()
                            .text_size(px(size::SM))
                            .font_weight(FontWeight::MEDIUM)
                            .when(active, |el| el.bg(t.selection).text_color(t.text))
                            .when(!active, |el| {
                                el.text_color(t.text_muted).hover(|s| s.bg(t.hover))
                            })
                            .on_click(cx.listener(move |this, _: &ClickEvent, w, cx| {
                                this.set_reset_preset(p, w, cx);
                            }))
                            .child(*label)
                    }));
                let needs_input = !matches!(preset, ResetPreset::Earliest | ResetPreset::Latest);
                let input_box = needs_input.then(|| {
                    div()
                        .h(px(32.))
                        .px_3()
                        .flex()
                        .items_center()
                        .rounded(px(6.))
                        .border_1()
                        .border_color(t.border_strong)
                        .bg(t.surface)
                        .child(
                            div()
                                .flex_1()
                                .min_w_0()
                                .line_height(px(18.))
                                .child(value.clone()),
                        )
                });
                let preview_area: AnyElement = match plan {
                    PlanState::Idle => div()
                        .h(px(120.))
                        .flex()
                        .items_center()
                        .justify_center()
                        .text_color(t.text_faint)
                        .child("Choose a target, then Preview to see exactly what changes.")
                        .into_any_element(),
                    PlanState::Loading => skeleton(t, 5).into_any_element(),
                    PlanState::Failed(e) => banner(
                        t,
                        t.danger,
                        Icon::Activity,
                        "Can't plan this reset",
                        Some(e),
                    )
                    .into_any_element(),
                    PlanState::Ready(p) => self.render_plan(t, p, cx),
                };
                let n = if let PlanState::Ready(p) = plan {
                    p.rows.len()
                } else {
                    0
                };
                let can_apply = matches!(plan, PlanState::Ready(_)) && n > 0 && !*applying;
                let members_warn = (!d.is_empty()).then(|| {
                    banner(t, t.warning, Icon::Activity, &format!("{} active member{}", d.members.len(), if d.members.len() == 1 { "" } else { "s" }), Some("Kafka only accepts offset changes while the group is empty. Stop its consumers first; the preview below will refuse otherwise."))
                });
                let body = div()
                    .flex_none()
                    .px_5()
                    .py_4()
                    .flex()
                    .flex_col()
                    .gap_3()
                    .children(members_warn)
                    .child(
                        div()
                            .flex()
                            .flex_col()
                            .gap_1p5()
                            .child(
                                div()
                                    .text_size(px(size::XS))
                                    .text_color(t.text_faint)
                                    .child("Move committed offsets to"),
                            )
                            .child(preset_row)
                            .children(input_box),
                    )
                    .child(
                        div()
                            .flex()
                            .flex_col()
                            .gap_1p5()
                            .child(
                                div()
                                    .text_size(px(size::XS))
                                    .text_color(t.text_faint)
                                    .child("Partitions"),
                            )
                            .child(scope_chips(scope, true, cx)),
                    )
                    .children(
                        error
                            .clone()
                            .map(|e| banner(t, t.danger, Icon::Activity, "Reset failed", Some(&e))),
                    )
                    .child(div().flex().flex_col().child(preview_area));
                let foot = footer(vec![
                    cancel,
                    button(
                        t,
                        "dlg-preview",
                        "Preview",
                        Some(Icon::Search),
                        BtnKind::Default,
                        !*applying,
                    )
                    .on_click(cx.listener(|this, _: &ClickEvent, w, cx| {
                        this.dialog_preview(w, cx);
                        cx.notify();
                    }))
                    .into_any_element(),
                    button(
                        t,
                        "dlg-apply",
                        &if *applying {
                            "Applying…".to_string()
                        } else if armed_now {
                            format!(
                                "Press Enter to reset {} partition{} of {}",
                                format_thousands(n as u64),
                                if n == 1 { "" } else { "s" },
                                group
                            )
                        } else if n > 0 {
                            format!(
                                "Apply to {} partition{}",
                                format_thousands(n as u64),
                                if n == 1 { "" } else { "s" }
                            )
                        } else {
                            "Apply".into()
                        },
                        Some(Icon::Enter),
                        BtnKind::Primary,
                        can_apply,
                    )
                    .when(can_apply, |b| {
                        b.on_click(cx.listener(|this, _: &ClickEvent, w, cx| {
                            this.dialog_confirm(w, cx, true)
                        }))
                    })
                    .into_any_element(),
                ]);
                div()
                    .flex()
                    .flex_col()
                    .child(header("Reset offsets", false, cx))
                    .child(body)
                    .child(foot)
                    .into_any_element()
            }
            Dialog::DeleteOffsets {
                scope,
                busy,
                armed,
                error,
                ..
            } => {
                let n = self.scope_partitions(scope).len();
                let subscribed = !d.members.is_empty();
                let body = div()
                    .px_5()
                    .py_4()
                    .flex()
                    .flex_col()
                    .gap_3()
                    .child(div().text_color(t.text_muted).child("Deletes the committed offsets of the selected partitions. The group forgets its position there; consumers that join later start from their auto.offset.reset policy."))
                    .child(div().flex().flex_col().gap_1p5().child(div().text_size(px(size::XS)).text_color(t.text_faint).child("Partitions")).child(scope_chips(scope, false, cx)))
                    .children(subscribed.then(|| banner(t, t.warning, Icon::Activity, "The group has active members", Some("Kafka refuses to delete offsets of topics a group is still subscribed to (GROUP_SUBSCRIBED_TO_TOPIC)."))))
                    .children(error.clone().map(|e| banner(t, t.danger, Icon::Activity, "Delete failed", Some(&e))));
                let foot = footer(vec![
                    cancel,
                    button(
                        t,
                        "dlg-delete",
                        &if *busy {
                            "Deleting…".to_string()
                        } else if *armed {
                            format!(
                                "Press Enter to delete offsets of {} partition{}",
                                format_thousands(n as u64),
                                if n == 1 { "" } else { "s" }
                            )
                        } else {
                            format!(
                                "Delete offsets of {} partition{}",
                                format_thousands(n as u64),
                                if n == 1 { "" } else { "s" }
                            )
                        },
                        Some(Icon::X),
                        BtnKind::Danger,
                        !*busy && n > 0,
                    )
                    .when(!*busy && n > 0, |b| {
                        b.on_click(cx.listener(|this, _: &ClickEvent, w, cx| {
                            this.dialog_confirm(w, cx, true)
                        }))
                    })
                    .into_any_element(),
                ]);
                div()
                    .flex()
                    .flex_col()
                    .child(header("Delete committed offsets", true, cx))
                    .child(body)
                    .child(foot)
                    .into_any_element()
            }
            Dialog::DeleteGroup {
                confirm,
                busy,
                error,
                ..
            } => {
                let typed = confirm.read(cx).text().trim() == group;
                let body = div()
                    .px_5()
                    .py_4()
                    .flex()
                    .flex_col()
                    .gap_3()
                    .child(div().text_color(t.text_muted).child(format!("Deletes group {group} and all its committed offsets. This can't be undone. Kafka refuses groups that still have active members.")))
                    .children((!d.is_empty()).then(|| banner(t, t.warning, Icon::Activity, &format!("{} active member{}", d.members.len(), if d.members.len() == 1 { "" } else { "s" }), Some("Stop the group's consumers first; the delete will be refused otherwise."))))
                    .child(
                        div()
                            .h(px(32.))
                            .px_3()
                            .flex()
                            .items_center()
                            .rounded(px(6.))
                            .border_1()
                            .border_color(if typed { t.danger } else { t.border_strong })
                            .bg(t.surface)
                            .child(div().flex_1().min_w_0().line_height(px(18.)).child(confirm.clone())),
                    )
                    .children(error.clone().map(|e| banner(t, t.danger, Icon::Activity, "Delete failed", Some(&e))));
                let foot = footer(vec![
                    cancel,
                    button(
                        t,
                        "dlg-delete-group",
                        &if *busy {
                            "Deleting…".to_string()
                        } else {
                            format!("Delete group {group}")
                        },
                        Some(Icon::X),
                        BtnKind::Danger,
                        typed && !*busy,
                    )
                    .when(typed && !*busy, |b| {
                        b.on_click(cx.listener(|this, _: &ClickEvent, w, cx| {
                            this.dialog_confirm(w, cx, true)
                        }))
                    })
                    .into_any_element(),
                ]);
                div()
                    .flex()
                    .flex_col()
                    .child(header("Delete group", true, cx))
                    .child(body)
                    .child(foot)
                    .into_any_element()
            }
        };
        Some(modal(t, 760., card).into_any_element())
    }

    fn render_plan(&self, t: &Theme, p: &PlanView, cx: &mut Context<Self>) -> AnyElement {
        let clamped = p.rows.iter().filter(|r| r.clamped).count();
        let moves = p
            .rows
            .iter()
            .filter(|r| r.delta.is_some_and(|d| d != 0) || r.current.is_none())
            .count();
        let summary = div()
            .flex()
            .items_center()
            .gap_2()
            .text_size(px(size::SM))
            .text_color(t.text_muted)
            .child(chip(
                t,
                Some(Icon::Layers),
                format!("{} partitions", format_thousands(p.rows.len() as u64)),
            ))
            .child(chip(
                t,
                None,
                format!("{} will change", format_thousands(moves as u64)),
            ))
            .when(clamped > 0, |el| {
                el.child(chip(t, None, format!("{clamped} clamped to log bounds")))
            })
            .children(p.state.clone().map(|s| chip(t, None, format!("group {s}"))))
            .child(div().flex_1())
            .child(div().text_color(t.text_faint).child(format!("to {}", p.to)));
        let header = div()
            .h(px(24.))
            .flex_none()
            .px_2()
            .flex()
            .items_center()
            .gap_3()
            .text_size(px(size::XS))
            .font_weight(FontWeight::MEDIUM)
            .text_color(t.text_faint)
            .child(div().flex_1().child("Topic"))
            .child(div().w(px(40.)).text_right().child("Part"))
            .child(div().w(px(96.)).text_right().child("Current"))
            .child(div().w(px(96.)).text_right().child("New"))
            .child(div().w(px(88.)).text_right().child("Change"))
            .child(div().w(px(130.)).text_right().child("Log range"));
        let rows = p.rows.clone();
        let list = uniform_list(
            "plan-rows",
            rows.len(),
            cx.processor(move |_this, range: Range<usize>, _w, cx| {
                let t = cx.global::<Theme>().clone();
                range
                    .filter_map(|i| rows.get(i).map(|r| (i, r)))
                    .map(|(i, r)| {
                        let (dtxt, dcol) = match r.delta {
                            Some(0) => ("no change".to_string(), t.text_faint),
                            Some(d) if d > 0 => {
                                (format!("+{}", format_thousands(d as u64)), t.warning)
                            }
                            Some(d) => (format!("−{}", format_thousands(d.unsigned_abs())), t.info),
                            None => ("new".to_string(), t.accent),
                        };
                        div()
                            .id(("plan", i))
                            .w_full()
                            .h(px(26.))
                            .px_2()
                            .flex()
                            .items_center()
                            .gap_3()
                            .rounded(px(4.))
                            .hover(|s| s.bg(t.hover))
                            .font_features(tnum())
                            .child(div().flex_1().min_w_0().truncate().child(r.topic.clone()))
                            .child(
                                div()
                                    .w(px(40.))
                                    .text_right()
                                    .text_color(t.text_muted)
                                    .child(r.partition.to_string()),
                            )
                            .child(
                                div()
                                    .w(px(96.))
                                    .text_right()
                                    .text_color(t.text_muted)
                                    .child(r.current.map_or("—".into(), |c| {
                                        format_thousands(c.max(0) as u64)
                                    })),
                            )
                            .child(
                                div()
                                    .w(px(96.))
                                    .text_right()
                                    .font_weight(FontWeight::MEDIUM)
                                    .child(format_thousands(r.new.max(0) as u64)),
                            )
                            .child(div().w(px(88.)).text_right().text_color(dcol).child(dtxt))
                            .child(
                                div()
                                    .w(px(130.))
                                    .text_right()
                                    .text_color(if r.clamped { t.warning } else { t.text_faint })
                                    .child(format!(
                                        "{}–{}",
                                        human_count(r.log_start.max(0) as u64),
                                        human_count(r.end.max(0) as u64)
                                    )),
                            )
                            .into_any_element()
                    })
                    .collect::<Vec<_>>()
            }),
        )
        .h(px(if p.rows.len() > 8 {
            232.
        } else {
            26. * p.rows.len() as f32 + 4.
        }));
        div()
            .flex()
            .flex_col()
            .gap_2()
            .child(summary)
            .child(
                div()
                    .rounded(px(8.))
                    .border_1()
                    .border_color(t.border)
                    .bg(t.bg)
                    .flex()
                    .flex_col()
                    .child(header)
                    .child(list),
            )
            .into_any_element()
    }
}

fn window_focus(w: &mut Window, f: &FocusHandle, cx: &mut App) {
    w.focus(f, cx);
}
