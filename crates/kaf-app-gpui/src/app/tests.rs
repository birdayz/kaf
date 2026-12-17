//! View-logic tests on gpui's headless TestAppContext: messages are fed to the
//! app the way the backend would, the commands it sends back are inspected.

use gpui::TestAppContext;
use tokio::sync::mpsc;

use super::groups::Dialog;
use super::*;
use crate::source::Backend;
use crate::store::{Batch, Chip};

mod manage;
mod partial_import;
mod read;
mod record_detail;
mod schema_keys;
mod startup;

pub(super) struct Rig {
    pub(super) view: Entity<KafApp>,
    cmds: mpsc::UnboundedReceiver<Cmd>,
}

fn entry(name: &str, read_only: bool) -> ClusterEntry {
    ClusterEntry {
        name: name.into(),
        detail: "test".into(),
        env: Env::Dev,
        read_only,
        has_registry: true,
        schema_context: None,
        source: None,
        partitioner: None,
    }
}

pub(super) fn setup<'a>(
    cx: &'a mut TestAppContext,
    cluster: &str,
) -> (Rig, &'a mut gpui::VisualTestContext) {
    let initial = Initial {
        cluster: Some(cluster.into()),
        ..Default::default()
    };
    setup_with(cx, initial, Bench::None)
}

/// [`setup`] with explicit startup options and benchmark mode.
pub(super) fn setup_with(
    cx: &mut TestAppContext,
    initial: Initial,
    bench: Bench,
) -> (Rig, &mut gpui::VisualTestContext) {
    let clusters = vec![entry("prod", true), entry("dev", false)];
    setup_backend(cx, clusters, None, initial, bench)
}

/// The app on `clusters`, managed by `manage` if given.
pub(super) fn setup_backend(
    cx: &mut TestAppContext,
    clusters: Vec<ClusterEntry>,
    manage: Option<crate::source::ManageLink>,
    initial: Initial,
    bench: Bench,
) -> (Rig, &mut gpui::VisualTestContext) {
    cx.update(|cx| {
        cx.set_global(Theme::dark());
        crate::input::bind_keys(cx);
        bind_keys(cx);
    });
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    let (_msg_tx, msg_rx) = mpsc::channel(8);
    let backend = Backend {
        config_label: "test".into(),
        clusters,
        tx: cmd_tx,
        rx: msg_rx,
        via: None,
        manage,
    };
    let initial = Initial {
        theme: Some(Mode::Dark),
        ..initial
    };
    let (view, vcx) = cx.add_window_view(|window, cx| {
        KafApp::new(backend, true, bench, Instant::now(), initial, window, cx)
    });
    (Rig { view, cmds: cmd_rx }, vcx)
}

impl Rig {
    #[cfg(debug_assertions)]
    pub(super) fn deliver(&self, cx: &mut gpui::VisualTestContext, msg: Msg) {
        self.view.update_in(cx, |app, _, cx| {
            app.handle(msg, cx);
            cx.notify();
        });
        cx.run_until_parked();
    }

    fn drain(&mut self) -> Vec<String> {
        let mut out = Vec::new();
        while let Ok(c) = self.cmds.try_recv() {
            out.push(format!("{c:?}"));
        }
        out
    }

    pub(super) fn drain_raw(&mut self) -> Vec<Cmd> {
        let mut out = Vec::new();
        while let Ok(c) = self.cmds.try_recv() {
            out.push(c);
        }
        out
    }
}

fn group_rows(n: usize) -> GroupsSnapshot {
    GroupsSnapshot {
        rows: (0..n)
            .map(|i| GroupRow {
                name: format!("g-{i:04}"),
                state: if i % 5 == 0 {
                    "Empty".into()
                } else {
                    "Stable".into()
                },
                kind: "classic".into(),
                members: (i % 5) as u32,
                topics: 1,
                partitions: 6,
                coordinator: (i % 3) as i32,
                stale: false,
                unavailable: None,
                lag: Some(i as i64 * 10),
                history: Vec::new(),
            })
            .collect(),
        failures: Vec::new(),
        failed_brokers: Vec::new(),
        elapsed: Duration::from_millis(5),
    }
}

fn offsets(topic: &str, parts: i32, members: bool) -> GroupDetail {
    GroupDetail {
        name: "g-0001".into(),
        state: if members {
            "Stable".into()
        } else {
            "Empty".into()
        },
        kind: "classic".into(),
        members: if members {
            vec![MemberRow {
                member_id: "m1".into(),
                client_id: "c1".into(),
                host: "/h".into(),
                ..Default::default()
            }]
        } else {
            Vec::new()
        },
        offsets: (0..parts)
            .map(|p| OffsetRow {
                topic: topic.into(),
                partition: p,
                committed: Some(100 + i64::from(p)),
                log_start: 0,
                end: 200 + i64::from(p) * 3,
                lag: Some(100 + i64::from(p) * 2),
                member: Some("c1".into()),
                open_txn: false,
                error: None,
            })
            .collect(),
        ..Default::default()
    }
}

fn open_detail(rig: &mut Rig, cx: &mut gpui::VisualTestContext, name: &str, d: GroupDetail) {
    rig.view.update_in(cx, |app, window, cx| {
        app.open_group(name, window, cx);
        app.handle(
            Msg::GroupDetail {
                cluster: app.cluster,
                name: name.into(),
                result: Ok(d),
            },
            cx,
        );
    });
}

#[gpui::test]
fn groups_filter_sort_and_selection_survive_refresh(cx: &mut TestAppContext) {
    let (rig, cx) = setup(cx, "dev");
    rig.view.update_in(cx, |app, w, cx| {
        let c = app.cluster;
        app.show_groups(w, cx);
        app.handle(
            Msg::Groups {
                cluster: c,
                result: Ok(group_rows(300)),
            },
            cx,
        );
        assert_eq!(app.groups.view.len(), 300);
        assert_eq!(app.groups.counts[0], 300);
        assert_eq!(app.groups.counts[2], 60, "every 5th group is Empty");
        // Sort by lag, descending: the biggest lag first.
        app.cycle_group_sort(groups::GroupSort::Lag, cx);
        assert_eq!(app.groups.row(0).unwrap().name, "g-0299");
        // The selection followed g-0000 to the bottom; jump to the top, then to the 4th row.
        app.groups.sel_name = None;
        app.groups.sel = 0;
        app.groups_move(3);
        let picked = app.groups.sel_name.clone().unwrap();
        assert_eq!(picked, "g-0296");
        let mut snap = group_rows(300);
        for r in &mut snap.rows {
            r.lag = r.lag.map(|l| 3000 - l);
        }
        app.handle(
            Msg::Groups {
                cluster: c,
                result: Ok(snap),
            },
            cx,
        );
        assert_eq!(app.groups.sel_name.as_deref(), Some("g-0296"));
        assert_eq!(app.groups.row(app.groups.sel).unwrap().name, "g-0296");
        assert_ne!(app.groups.sel, 3, "it moved with the new ordering");
        // State filter.
        app.groups.state_filter = groups::StateFilter::Empty;
        app.groups.rebuild("");
        assert_eq!(app.groups.view.len(), 60);
        app.groups.state_filter = groups::StateFilter::All;
        app.groups.sort = groups::GroupSort::Name;
        app.groups.desc = false;
        // Fuzzy text filter through the input subscription.
        app.groups
            .filter
            .update(cx, |t, cx| t.set_text("g-012", cx));
    });
    cx.run_until_parked();
    rig.view.read_with(cx, |app, _| {
        // Fuzzy: more rows match than the exact prefix, but the prefix matches rank first.
        assert!(app.groups.view.len() >= 10);
        for vi in 0..10 {
            assert!(
                app.groups.row(vi).unwrap().name.starts_with("g-012"),
                "{}",
                app.groups.row(vi).unwrap().name
            );
        }
    });
}

#[gpui::test]
fn group_detail_that_disappears_keeps_last_data(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    open_detail(&mut rig, cx, "g-0001", offsets("orders", 4, false));
    rig.view.update_in(cx, |app, w, cx| {
        let c = app.cluster;
        assert!(app.group_detail.as_ref().unwrap().gone.is_none());
        app.handle(
            Msg::GroupDetail {
                cluster: c,
                name: "g-0001".into(),
                result: Err("Group g-0001 no longer exists.".into()),
            },
            cx,
        );
        let st = app.group_detail.as_ref().unwrap();
        assert!(st.gone.is_some());
        assert!(st.detail.is_some(), "last data stays on screen");
        // A transient error keeps the view usable and is not 'gone'.
        app.group_detail.as_mut().unwrap().gone = None;
        app.handle(
            Msg::GroupDetail {
                cluster: c,
                name: "g-0001".into(),
                result: Err("timed out".into()),
            },
            cx,
        );
        assert_eq!(
            app.group_detail.as_ref().unwrap().error.as_deref(),
            Some("timed out")
        );
        // Esc goes back to the list.
        app.on_back(&Back, w, cx);
        assert!(app.view == View::Groups);
    });
    let sent = rig.drain();
    assert!(
        sent.iter().any(|c| c.contains("GroupDetail(")),
        "detail was requested: {sent:?}"
    );
}

#[gpui::test]
fn read_only_cluster_refuses_mutations(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "prod");
    open_detail(&mut rig, cx, "g-0001", offsets("orders", 2, false));
    rig.drain();
    rig.view.update_in(cx, |app, w, cx| {
        assert!(app.cluster_read_only());
        app.open_reset_dialog(w, cx);
        assert!(app.group_detail.as_ref().unwrap().dialog.is_none());
        app.open_delete_offsets_dialog(w, cx);
        app.open_delete_group_dialog(w, cx);
        assert!(app.group_detail.as_ref().unwrap().dialog.is_none());
        assert!(app.toast.is_some());
    });
    let sent = rig.drain();
    assert!(
        sent.iter()
            .all(|c| !c.contains("PlanReset") && !c.contains("Delete")),
        "{sent:?}"
    );
}

#[gpui::test]
fn reset_dialog_plans_then_applies_the_previewed_plan(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    open_detail(&mut rig, cx, "g-0001", offsets("orders", 3, false));
    rig.drain();
    rig.view
        .update_in(cx, |app, w, cx| app.open_reset_dialog(w, cx));
    let sent = rig.drain_raw();
    let Some(Cmd::PlanReset(_, _, spec)) =
        sent.into_iter().find(|c| matches!(c, Cmd::PlanReset(..)))
    else {
        panic!("plan requested")
    };
    assert_eq!(spec.to, "earliest");
    assert_eq!(spec.group, "g-0001");
    assert_eq!(spec.partitions.len(), 3, "all partitions by default");
    // Backend answers with a plan; applying sends exactly that plan.
    rig.view.update_in(cx, |app, w, cx| {
        let c = app.cluster;
        let plan = PlanView {
            id: 77,
            group: "g-0001".into(),
            to: "earliest".into(),
            state: Some("Empty".into()),
            rows: (0..3)
                .map(|p| PlanRow {
                    topic: "orders".into(),
                    partition: p,
                    current: Some(100),
                    new: 0,
                    delta: Some(-100),
                    log_start: 0,
                    end: 200,
                    clamped: false,
                })
                .collect(),
        };
        app.handle(
            Msg::Plan {
                cluster: c,
                group: "g-0001".into(),
                req: reset_req(app),
                result: Ok(plan),
            },
            cx,
        );
        app.dialog_confirm(w, cx, true);
    });
    let sent = rig.drain();
    assert!(
        sent.iter()
            .any(|c| c.contains("ApplyReset(") && c.contains("77")),
        "{sent:?}"
    );
    // The mutation result closes the dialog and refreshes the group.
    rig.view.update_in(cx, |app, w, cx| {
        let c = app.cluster;
        app.on_mutation(
            PendingMutation {
                cluster: c,
                kind: MutationKind::ResetOffsets,
                group: "g-0001".into(),
                req: mutation_req(app),
                result: Ok("Reset 3 partitions of g-0001".into()),
            },
            w,
            cx,
        );
        assert!(app.group_detail.as_ref().unwrap().dialog.is_none());
        assert!(app.toast.is_some());
    });
    assert!(rig.drain().iter().any(|c| c.contains("GroupDetail(")));
}

#[gpui::test]
fn reset_of_a_non_empty_group_shows_the_refusal(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    open_detail(&mut rig, cx, "g-0001", offsets("orders", 3, true));
    rig.view.update_in(cx, |app, w, cx| {
        app.open_reset_dialog(w, cx);
        let c = app.cluster;
        app.handle(
            Msg::Plan {
                cluster: c,
                group: "g-0001".into(),
                req: reset_req(app),
                result: Err(
                    "NON_EMPTY_GROUP: group g-0001 has 1 active member (state Stable)".into(),
                ),
            },
            cx,
        );
        match app.group_detail.as_ref().unwrap().dialog.as_ref().unwrap() {
            Dialog::Reset {
                plan: groups::PlanState::Failed(e),
                ..
            } => assert!(e.contains("NON_EMPTY_GROUP")),
            _ => panic!("plan should be Failed"),
        }
    });
}

#[gpui::test]
fn delete_group_needs_the_typed_name(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    open_detail(&mut rig, cx, "g-0001", offsets("orders", 2, false));
    rig.drain();
    rig.view.update_in(cx, |app, w, cx| {
        app.open_delete_group_dialog(w, cx);
        app.dialog_confirm(w, cx, true);
        match app.group_detail.as_ref().unwrap().dialog.as_ref().unwrap() {
            Dialog::DeleteGroup { error, busy, .. } => {
                assert!(error.is_some());
                assert!(!busy);
            }
            _ => panic!("delete dialog"),
        }
    });
    assert!(
        rig.drain().iter().all(|c| !c.contains("DeleteGroup")),
        "nothing sent for a wrong name"
    );
    rig.view.update_in(cx, |app, w, cx| {
        let Some(Dialog::DeleteGroup { confirm, .. }) =
            app.group_detail.as_ref().unwrap().dialog.as_ref()
        else {
            panic!()
        };
        confirm.update(cx, |t, cx| t.set_text("g-0001", cx));
        app.dialog_confirm(w, cx, true);
    });
    assert!(rig.drain().iter().any(|c| c.contains("DeleteGroup(")));
    // Deleting succeeded: back to the list.
    rig.view.update_in(cx, |app, w, cx| {
        let c = app.cluster;
        app.on_mutation(
            PendingMutation {
                cluster: c,
                kind: MutationKind::DeleteGroup,
                group: "g-0001".into(),
                req: mutation_req(app),
                result: Ok("Deleted group g-0001".into()),
            },
            w,
            cx,
        );
        assert!(app.view == View::Groups);
        assert!(app.group_detail.is_none());
    });
}

#[gpui::test]
fn partition_jump_opens_the_browser_at_the_committed_offset(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    open_detail(&mut rig, cx, "g-0001", offsets("orders", 4, false));
    rig.drain();
    rig.view.update_in(cx, |app, w, cx| {
        // Rows are sorted by lag desc: partition 3 has the biggest lag.
        assert_eq!(
            app.group_detail
                .as_ref()
                .unwrap()
                .offset(0)
                .unwrap()
                .partition,
            3
        );
        app.open_selected_partition(w, cx);
        assert!(app.view == View::Messages);
        assert!(matches!(app.return_to, Some(View::GroupDetail)));
    });
    let sent = rig.drain_raw();
    let Some(Cmd::Open {
        read: query,
        topic,
        partitions,
        ..
    }) = sent.into_iter().find(|c| matches!(c, Cmd::Open { .. }))
    else {
        panic!("open sent")
    };
    assert_eq!(topic, "orders");
    assert_eq!(partitions, 4);
    assert_eq!(query.partitions, Some(vec![3]));
    assert_eq!(query.start, crate::source::Start::Offset(0));
    // Records arrive; the committed record is selected and scrolled to.
    rig.view.update_in(cx, |app, _w, cx| {
        let session = app.session;
        let mut b = Batch::with_capacity(20, 1024);
        for o in 90..110 {
            b.push(o, 3, o, Some(b"k"), Some(b"{}"), None);
        }
        app.handle(Msg::Records { session, batch: b }, cx);
        let m = app.msgs.as_ref().unwrap();
        let ix = m.sel.expect("selected");
        assert_eq!(m.store.get(ix).unwrap().meta.offset, 103);
        assert!(m.focus_done);
        // Esc returns to the group, not the topic list.
        app.close_topic();
        assert!(app.view == View::GroupDetail);
    });
}

fn reset_req(app: &KafApp) -> u64 {
    match app.group_detail.as_ref().unwrap().dialog.as_ref() {
        Some(Dialog::Reset { req, .. }) => *req,
        _ => panic!("reset dialog expected"),
    }
}

/// The request id of the mutation the open dialog has in flight.
fn mutation_req(app: &KafApp) -> u64 {
    match app.group_detail.as_ref().unwrap().dialog.as_ref() {
        Some(Dialog::Reset { apply_req, .. }) => *apply_req,
        Some(Dialog::DeleteOffsets { req, .. } | Dialog::DeleteGroup { req, .. }) => *req,
        _ => panic!("dialog expected"),
    }
}

fn plan_id(app: &KafApp) -> Option<u64> {
    match app.group_detail.as_ref().unwrap().dialog.as_ref() {
        Some(Dialog::Reset {
            plan: groups::PlanState::Ready(p),
            ..
        }) => Some(p.id),
        _ => None,
    }
}

fn plan_idle(app: &KafApp) -> bool {
    matches!(
        app.group_detail.as_ref().unwrap().dialog.as_ref(),
        Some(Dialog::Reset {
            plan: groups::PlanState::Idle,
            ..
        })
    )
}

fn plan_view(id: u64, to: &str) -> PlanView {
    PlanView {
        id,
        group: "g-0001".into(),
        to: to.into(),
        state: Some("Empty".into()),
        rows: vec![PlanRow {
            topic: "orders".into(),
            partition: 0,
            current: Some(100),
            new: 0,
            delta: Some(-100),
            log_start: 0,
            end: 200,
            clamped: false,
        }],
    }
}

fn plan_msg(app: &KafApp, req: u64, id: u64, to: &str) -> Msg {
    Msg::Plan {
        cluster: app.cluster,
        group: "g-0001".into(),
        req,
        result: Ok(plan_view(id, to)),
    }
}

fn mutation_msg(
    app: &KafApp,
    kind: MutationKind,
    group: &str,
    req: u64,
    r: Result<&str, &str>,
) -> Msg {
    Msg::Mutation {
        cluster: app.cluster,
        kind,
        group: group.into(),
        req,
        result: r.map(String::from).map_err(String::from),
    }
}

fn toast_text(app: &KafApp) -> String {
    app.toast
        .as_ref()
        .map(|t| t.0.to_string())
        .unwrap_or_default()
}

#[gpui::test]
fn a_late_plan_never_replaces_a_changed_target(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    open_detail(&mut rig, cx, "g-0001", offsets("orders", 3, false));
    rig.drain();
    // Earliest is previewed on open (request A); the user then picks Offset.
    let a = rig.view.update_in(cx, |app, w, cx| {
        app.open_reset_dialog(w, cx);
        let a = reset_req(app);
        app.set_reset_preset(groups::ResetPreset::Offset, w, cx);
        assert!(plan_idle(app), "changing the preset drops the plan");
        a
    });
    rig.drain();
    // A's answer arrives late: it must not become the plan.
    rig.view.update_in(cx, |app, _w, cx| {
        let m = plan_msg(app, a, 1, "earliest");
        app.handle(m, cx);
        assert!(plan_idle(app));
    });
    // The user types a target.
    rig.view.update_in(cx, |app, _w, cx| {
        let Some(Dialog::Reset { value, .. }) = app.group_detail.as_ref().unwrap().dialog.as_ref()
        else {
            panic!()
        };
        value.update(cx, |t, cx| t.set_text("42", cx));
    });
    let b = rig.view.update_in(cx, |app, w, cx| {
        assert!(plan_idle(app));
        app.dialog_confirm(w, cx, false);
        reset_req(app)
    });
    assert_ne!(a, b);
    let sent = rig.drain_raw();
    let Some(Cmd::PlanReset(_, req, spec)) =
        sent.into_iter().find(|c| matches!(c, Cmd::PlanReset(..)))
    else {
        panic!("preview of the typed target")
    };
    assert_eq!((req, spec.to.as_str()), (b, "42"));
    rig.view.update_in(cx, |app, _w, cx| {
        let m = plan_msg(app, b, 2, "42");
        app.handle(m, cx);
        assert_eq!(plan_id(app), Some(2));
        // The old answer shows up again (duplicate or very late): still ignored.
        let m = plan_msg(app, a, 1, "earliest");
        app.handle(m, cx);
        assert_eq!(plan_id(app), Some(2));
    });
}

#[gpui::test]
fn editing_the_target_while_its_preview_loads_drops_the_answer(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    open_detail(&mut rig, cx, "g-0001", offsets("orders", 3, false));
    rig.drain();
    rig.view.update_in(cx, |app, w, cx| {
        app.open_reset_dialog(w, cx);
        app.set_reset_preset(groups::ResetPreset::Offset, w, cx);
    });
    let type_target = |rig: &mut Rig, cx: &mut gpui::VisualTestContext, text: &'static str| {
        rig.view.update_in(cx, |app, _w, cx| {
            let Some(Dialog::Reset { value, .. }) =
                app.group_detail.as_ref().unwrap().dialog.as_ref()
            else {
                panic!()
            };
            value.update(cx, |t, cx| t.set_text(text, cx));
        });
    };
    type_target(&mut rig, cx, "42");
    // Preview of 42 is in flight (request B)...
    let b = rig.view.update_in(cx, |app, w, cx| {
        app.dialog_confirm(w, cx, false);
        assert!(matches!(
            app.group_detail.as_ref().unwrap().dialog.as_ref(),
            Some(Dialog::Reset {
                plan: groups::PlanState::Loading,
                ..
            })
        ));
        reset_req(app)
    });
    rig.drain();
    // ...and the user edits the box before it answers.
    type_target(&mut rig, cx, "43");
    rig.view.update_in(cx, |app, w, cx| {
        assert!(plan_idle(app), "an edit drops the plan in flight");
        // B's answer carries the dialog's current request id but is for 42.
        let m = plan_msg(app, b, 7, "42");
        app.handle(m, cx);
        assert!(plan_idle(app));
        assert_eq!(plan_id(app), None);
        // Apply has nothing to send; it previews the new target instead.
        app.dialog_confirm(w, cx, true);
    });
    let sent = rig.drain_raw();
    assert!(
        sent.iter().all(|c| !matches!(c, Cmd::ApplyReset(..))),
        "{sent:?}"
    );
    assert!(
        sent.iter()
            .any(|c| matches!(c, Cmd::PlanReset(_, _, s) if s.to == "43")),
        "{sent:?}"
    );
}

#[gpui::test]
fn out_of_order_plans_keep_the_newest_preview(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    open_detail(&mut rig, cx, "g-0001", offsets("orders", 3, false));
    rig.drain();
    // Earliest (A) is previewed on open, then the user clicks Latest (B).
    let (a, b) = rig.view.update_in(cx, |app, w, cx| {
        app.open_reset_dialog(w, cx);
        let a = reset_req(app);
        app.set_reset_preset(groups::ResetPreset::Latest, w, cx);
        (a, reset_req(app))
    });
    assert_ne!(a, b);
    rig.view.update_in(cx, |app, w, cx| {
        // A answers while B is still loading: ignored, B stays pending.
        let m = plan_msg(app, a, 1, "earliest");
        app.handle(m, cx);
        assert_eq!(plan_id(app), None);
        // B answers, then A arrives after it.
        let m = plan_msg(app, b, 2, "latest");
        app.handle(m, cx);
        let m = plan_msg(app, a, 1, "earliest");
        app.handle(m, cx);
        assert_eq!(plan_id(app), Some(2), "latest stays");
        // Apply sends exactly B's plan.
        app.dialog_confirm(w, cx, true);
    });
    assert!(
        rig.drain_raw()
            .iter()
            .any(|c| matches!(c, Cmd::ApplyReset(_, _, 2, _))),
    );
}

#[gpui::test]
fn mutation_answers_only_reach_the_dialog_that_sent_them(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    open_detail(&mut rig, cx, "g-0001", offsets("orders", 3, false));
    rig.drain();
    // First delete (X) is started, then the dialog is closed with Esc while it runs.
    let x = rig.view.update_in(cx, |app, w, cx| {
        app.open_delete_offsets_dialog(w, cx);
        app.dialog_confirm(w, cx, true);
        let x = mutation_req(app);
        assert!(app.close_dialog(w, cx));
        x
    });
    // A second dialog starts its own delete (Y).
    let y = rig.view.update_in(cx, |app, w, cx| {
        app.open_delete_offsets_dialog(w, cx);
        app.dialog_confirm(w, cx, true);
        mutation_req(app)
    });
    assert_ne!(x, y);
    rig.drain();
    rig.view.update_in(cx, |app, w, cx| {
        // X fails late: Y's dialog is untouched, the failure is shown as a toast.
        let m = mutation_msg(app, MutationKind::DeleteOffsets, "g-0001", x, Err("boom"));
        app.handle(m, cx);
        app.drain_pending(w, cx);
        match app.group_detail.as_ref().unwrap().dialog.as_ref() {
            Some(Dialog::DeleteOffsets {
                busy, error, req, ..
            }) => {
                assert!(*busy && error.is_none() && *req == y);
            }
            _ => panic!("dialog stays"),
        }
        assert!(toast_text(app).contains("boom"), "{}", toast_text(app));
        // X succeeds late: Y's dialog stays open too.
        let m = mutation_msg(
            app,
            MutationKind::DeleteOffsets,
            "g-0001",
            x,
            Ok("Deleted offsets of g-0001"),
        );
        app.handle(m, cx);
        app.drain_pending(w, cx);
        assert!(matches!(
            app.group_detail.as_ref().unwrap().dialog.as_ref(),
            Some(Dialog::DeleteOffsets { busy: true, .. })
        ));
        // Y's own answer closes it.
        let m = mutation_msg(
            app,
            MutationKind::DeleteOffsets,
            "g-0001",
            y,
            Ok("Deleted offsets of g-0001"),
        );
        app.handle(m, cx);
        app.drain_pending(w, cx);
        assert!(app.group_detail.as_ref().unwrap().dialog.is_none());
    });
}

#[gpui::test]
fn deleting_a_group_you_left_does_not_pull_you_back(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    open_detail(&mut rig, cx, "g-0001", offsets("orders", 2, false));
    let req = rig.view.update_in(cx, |app, w, cx| {
        app.open_delete_group_dialog(w, cx);
        let Some(Dialog::DeleteGroup { confirm, .. }) =
            app.group_detail.as_ref().unwrap().dialog.as_ref()
        else {
            panic!()
        };
        confirm.update(cx, |t, cx| t.set_text("g-0001", cx));
        app.dialog_confirm(w, cx, true);
        mutation_req(app)
    });
    // Meanwhile the user opened another group.
    let mut other = offsets("orders", 2, false);
    other.name = "g-0002".into();
    open_detail(&mut rig, cx, "g-0002", other);
    rig.drain();
    rig.view.update_in(cx, |app, w, cx| {
        app.groups.loading = false;
        app.groups.requested = None;
        let m = mutation_msg(
            app,
            MutationKind::DeleteGroup,
            "g-0001",
            req,
            Ok("Deleted group g-0001"),
        );
        app.handle(m, cx);
        app.drain_pending(w, cx);
        assert!(app.view == View::GroupDetail);
        assert_eq!(app.group_detail.as_ref().unwrap().name, "g-0002");
        assert!(toast_text(app).contains("Deleted group g-0001"));
    });
    assert!(
        rig.drain().iter().any(|c| c.contains("ListGroups")),
        "the list is refreshed"
    );
}

#[gpui::test]
fn two_mutation_answers_in_one_batch_are_both_applied(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    open_detail(&mut rig, cx, "g-0001", offsets("orders", 2, false));
    rig.drain();
    rig.view.update_in(cx, |app, w, cx| {
        app.open_delete_offsets_dialog(w, cx);
        app.dialog_confirm(w, cx, true);
        let x = mutation_req(app);
        // Both answers arrive before the next frame: the dialog's own one, then
        // a failure of an earlier request nobody waits for any more.
        let m = mutation_msg(
            app,
            MutationKind::DeleteOffsets,
            "g-0001",
            x,
            Ok("Deleted offsets of g-0001"),
        );
        app.handle(m, cx);
        let m = mutation_msg(
            app,
            MutationKind::ResetOffsets,
            "g-0001",
            x + 100,
            Err("late failure"),
        );
        app.handle(m, cx);
        app.drain_pending(w, cx);
        assert!(app.group_detail.as_ref().unwrap().dialog.is_none());
        assert!(
            toast_text(app).contains("late failure"),
            "{}",
            toast_text(app)
        );
        // An answer for another cluster names it instead of vanishing.
        let other = (app.cluster + 1) % app.clusters.len();
        let name = app.clusters[other].name.clone();
        app.handle(
            Msg::Mutation {
                cluster: other,
                kind: MutationKind::DeleteGroup,
                group: "g-0001".into(),
                req: 1,
                result: Ok("Deleted group g-0001".into()),
            },
            cx,
        );
        app.drain_pending(w, cx);
        assert!(toast_text(app).starts_with(&name), "{}", toast_text(app));
        assert!(app.view == View::GroupDetail);
    });
}

#[gpui::test]
fn jump_from_a_group_without_lag_selects_the_last_record(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    let mut detail = offsets("orders", 1, false);
    detail.offsets[0].committed = Some(500);
    detail.offsets[0].end = 500;
    detail.offsets[0].lag = Some(0);
    open_detail(&mut rig, cx, "g-0001", detail);
    rig.drain();
    rig.view
        .update_in(cx, |app, w, cx| app.open_selected_partition(w, cx));
    let sent = rig.drain_raw();
    assert!(sent.iter().any(|c| matches!(
        c,
        Cmd::Open {
            read: crate::source::ReadSpec {
                partitions: Some(ps),
                start: crate::source::Start::Offset(300),
                stop: crate::source::Stop::Follow,
            },
            ..
        } if ps == &[0]
    )));
    rig.view.update_in(cx, |app, _w, cx| {
        let session = app.session;
        let mut b = Batch::with_capacity(200, 4096);
        for o in 300..500 {
            b.push(o, 0, o, Some(b"k"), Some(b"{}"), None);
        }
        app.handle(Msg::Records { session, batch: b }, cx);
        assert!(!app.msgs.as_ref().unwrap().focus_done, "waits for the end");
        app.handle(Msg::Loaded { session }, cx);
        let m = app.msgs.as_ref().unwrap();
        let ix = m.sel.expect("selected");
        assert_eq!(m.store.get(ix).unwrap().meta.offset, 499);
        assert!(m.focus_done && !m.follow);
    });
}

fn subjects(n: usize) -> SubjectsSnapshot {
    SubjectsSnapshot {
        url: "http://sr".into(),
        subjects: (0..n).map(|i| format!("s-{i:03}-value")).collect(),
        compatibility: Some("BACKWARD".into()),
        mode: Some("READWRITE".into()),
        contexts: vec![".".into()],
        elapsed: Duration::from_millis(3),
    }
}

fn schema_versions() -> SubjectDetail {
    let v = |n: i32, fields: &[&str], deleted: bool| SchemaVersion {
        version: n,
        id: 100 + n,
        format: "avro".into(),
        schema: format!(
            "{{\n  \"type\": \"record\",\n  \"fields\": [\n{}\n  ]\n}}",
            fields
                .iter()
                .map(|f| format!("    \"{f}\""))
                .collect::<Vec<_>>()
                .join(",\n")
        ),
        references: Vec::new(),
        referenced_by: ReverseReferences::Loaded(Ok(Vec::new())),
        deleted,
        ..Default::default()
    };
    SubjectDetail {
        compatibility: Some("BACKWARD".into()),
        mode: Some("READWRITE".into()),
        versions: vec![
            v(1, &["a"], false),
            v(2, &["a", "b"], true),
            v(3, &["a", "b", "c"], false),
        ],
        ..Default::default()
    }
}

#[tokio::test]
async fn schema_history_fetches_the_writer_and_real_predecessors_outside_the_window() {
    use kaf_core::codec::{RegistryClient, RegistryConfig};
    use serde_json::json;

    // Both sides of the gap have a soft-deleted predecessor. With Show deleted
    // off, Previous must use the preceding live version, not simply subtract 1.
    let mock = kaf_testkit::registry::serve_with(|method, target, _, body| {
        assert_eq!(method, "GET");
        assert!(body.is_empty());
        let data = match target {
            "/subjects/orders/versions" => json!((1..=100)
                .filter(|v| !matches!(v, 2 | 40))
                .collect::<Vec<_>>()),
            "/subjects/orders/versions?deleted=true" => json!((1..=100).collect::<Vec<_>>()),
            "/subjects/orders/versions/3/referencedby" => json!([42]),
            "/config/orders" => json!({"compatibilityLevel":"BACKWARD"}),
            "/mode/orders?defaultToGlobal=true" => json!({"mode":"READWRITE"}),
            _ => {
                let suffix = target.strip_prefix("/subjects/orders/versions/").unwrap();
                let number = suffix.trim_end_matches("?deleted=true").parse::<i32>().unwrap();
                let deleted = matches!(number, 2 | 40);
                assert_eq!(suffix.ends_with("?deleted=true"), deleted);
                assert!(matches!(number, 1..=3 | 39..=100), "unexpected fetch {number}");
                json!({
                    "subject":"orders", "version":number, "id":1000 + number,
                    "guid":format!("87fe77bd-55fa-45d2-8ab3-{number:012}"),
                    "schemaType":"JSON", "deleted":deleted, "ts":1797104255000_i64 + i64::from(number),
                    "schema":json!({"type":"object", "title": format!("writer-{number}")}).to_string()
                })
            }
        };
        (200, data.to_string(), vec![])
    }).await;
    let registry = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
    let (ctx, mut rx) = crate::it::ctx_for(None, Some(Ok(registry.into())), false);
    for (req, deleted, pin) in [(11, true, 3), (12, false, 3), (13, false, 2)] {
        crate::admin::subject_detail(ctx.clone(), req, "orders".into(), deleted, Some(pin)).await;
        let Some(Msg::SubjectDetail {
            req: echoed,
            result,
            ..
        }) = rx.recv().await
        else {
            panic!("missing detail");
        };
        assert_eq!(echoed, req);
        let detail = result.unwrap();
        assert_eq!(detail.mode.as_deref(), Some("READWRITE"));
        assert_eq!(detail.compatibility.as_deref(), Some("BACKWARD"));
        if deleted {
            let calls = mock.recorded.requests.lock().unwrap();
            // Exactly 60 recent versions plus the pin and two baselines, not
            // the entire history. Count the GETs before any cache reuse.
            assert_eq!(
                calls
                    .iter()
                    .filter(|r| r.starts_with("GET /subjects/orders/versions/")
                        && !r.contains("/referencedby"))
                    .count(),
                63
            );
        }
        assert_eq!(detail.version_count, if deleted { 100 } else { 98 });
        assert_eq!(detail.versions.last().unwrap().version, 100);
        let mut st = schemas::SubjectState::new("orders".into(), Some(pin));
        if pin == 2 {
            st.apply(detail);
            assert!(st.version().is_none());
            assert!(st.error.unwrap().message.contains("v2"));
            continue;
        }
        assert_eq!(detail.versions.len(), 61);
        assert_eq!(
            detail.versions[0].referenced_by,
            ReverseReferences::Loaded(Ok(vec![42]))
        );
        assert!(
            detail.versions[1..]
                .iter()
                .all(|v| v.referenced_by == ReverseReferences::Unrequested)
        );
        assert_eq!(detail.previous(0).unwrap().deleted, deleted);
        assert_eq!(detail.previous(1).unwrap().deleted, deleted);
        st.apply(detail);
        assert_eq!(st.version().unwrap().version, 3);
        for (i, writer, previous) in [
            (0, 3, if deleted { 2 } else { 1 }),
            (1, 41, if deleted { 40 } else { 39 }),
            (2, 42, 41),
        ] {
            st.sel = i;
            st.recompute();
            assert_eq!(st.version().unwrap().version, writer);
            assert!(st.diff_note.is_none());
            assert!(
                st.unified
                    .iter()
                    .any(|line| line.tag == similar::ChangeTag::Delete
                        && line.text.contains(&format!("\"writer-{previous}\""))),
                "wrong predecessor for v{writer}"
            );
        }
    }
}

/// Run one real registry operation, leaving reply delivery and ordering to the test.
pub(super) fn schema_worker<'a>(
    rt: &'a tokio::runtime::Runtime,
    url: &str,
) -> impl FnMut(Cmd) -> Msg + 'a {
    use kaf_core::codec::{RegistryClient, RegistryConfig};

    let registry = RegistryClient::new(RegistryConfig::new(url)).unwrap();
    let (mut worker, mut replies) = crate::it::ctx_for(None, Some(Ok(registry.into())), false);
    worker.cluster = 1;
    move |cmd| {
        match cmd {
            Cmd::SubjectDetail(1, req, name, deleted, pin) => {
                rt.block_on(crate::admin::subject_detail(
                    worker.clone(),
                    req,
                    name,
                    deleted,
                    pin,
                ));
            }
            Cmd::ReferencedBy(1, req, name, version) => {
                rt.block_on(crate::admin::referenced_by(
                    worker.clone(),
                    req,
                    name,
                    version,
                ));
            }
            Cmd::SchemaAction(1, req, action) => {
                rt.block_on(crate::admin::schema_action(worker.clone(), req, action));
            }
            _ => panic!("unexpected worker command: {cmd:?}"),
        }
        let msg = replies.try_recv().expect("missing worker reply");
        assert!(replies.is_empty(), "expected a single reply");
        msg
    }
}

#[gpui::test]
fn schema_refresh_after_delete_ignores_late_reads_and_enrichment(cx: &mut TestAppContext) {
    use kaf_core::schema_admin::ActionKind::{Delete, Purge};
    use serde_json::json;

    const SUBJECT: &str = "s-000-value";
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    // Like Confluent, the version DELETE returns a number (not the array
    // returned by subject deletion). Only v2 changes, never its live siblings.
    let state = std::sync::Mutex::new(None);
    let mock = rt.block_on(kaf_testkit::registry::serve_with(move |method, target, _, body| {
        let mut state = state.lock().unwrap();
        assert!(body.is_empty());
        let data = match (method, target) {
            ("DELETE", "/subjects/s-000-value/versions/2") if state.is_none() => {
                *state = Some(Delete);
                json!(2)
            }
            ("DELETE", "/subjects/s-000-value/versions/2?permanent=true") if *state == Some(Delete) => {
                *state = Some(Purge);
                json!(2)
            }
            ("GET", "/subjects/s-000-value/versions") if state.is_some() => json!([1, 3]),
            ("GET", "/subjects/s-000-value/versions?deleted=true") if *state == Some(Purge) => json!([1, 3]),
            ("GET", "/subjects/s-000-value/versions" | "/subjects/s-000-value/versions?deleted=true") => json!([1, 2, 3]),
            ("GET", "/subjects/s-000-value/versions/3/referencedby") => json!([]),
            ("GET", "/subjects/s-000-value/versions/2/referencedby") if *state != Some(Purge) => json!([]),
            ("GET", "/config/s-000-value") => json!({"compatibilityLevel":"BACKWARD"}),
            ("GET", "/mode/s-000-value?defaultToGlobal=true") => json!({"mode":"READWRITE"}),
            ("GET", path) => {
                let suffix = path.strip_prefix("/subjects/s-000-value/versions/").unwrap();
                let n = suffix.trim_end_matches("?deleted=true").parse::<i32>().unwrap();
                let deleted = n == 2 && *state == Some(Delete);
                assert!(matches!(n, 1..=3) && !(n == 2 && *state == Some(Purge)));
                assert_eq!(suffix.ends_with("?deleted=true"), deleted);
                json!({"subject":SUBJECT,"version":n,"id":100+n,"deleted":deleted,
                    "schemaType":"JSON","schema":json!({"type":"object","title":format!("v{n}")}).to_string()})
            }
            _ => panic!("unexpected {method} {target}"),
        };
        (200, data.to_string(), vec![])
    }));
    let mut run = schema_worker(&rt, &mock.url);
    let list = |req, n| Msg::Subjects {
        cluster: 1,
        req,
        context: None,
        result: Ok(subjects(n)),
    };
    let (mut rig, cx) = setup(cx, "dev");
    rig.drain();
    rig.view.update_in(cx, |app, w, cx| {
        app.synthetic = false;
        app.open_subject(SUBJECT, None, w, cx);
    });
    let [Cmd::ListSubjects(1, initial, None), read]: [Cmd; 2] = rig.drain_raw().try_into().unwrap()
    else {
        panic!("expected initial reads")
    };
    let first = run(read);
    rig.view.update_in(cx, |app, _, cx| {
        app.handle(list(initial, 1), cx);
        app.handle(first, cx);
    });
    cx.run_until_parked();
    rig.drain();
    for (kind, keys) in [
        (Delete, "a down down down down down"),
        (Purge, "a up up up up"),
    ] {
        let show_deleted = kind == Purge;
        if show_deleted {
            cx.simulate_keystrokes("h");
            let [read]: [Cmd; 1] = rig.drain_raw().try_into().unwrap();
            let history = run(read);
            rig.view.update_in(cx, |app, _, cx| app.handle(history, cx));
        }
        cx.simulate_keystrokes("down"); // v3 -> v2, not the latest
        let [lookup]: [Cmd; 1] = rig.drain_raw().try_into().unwrap();
        assert!(matches!(&lookup, Cmd::ReferencedBy(1, _, name, 2) if name == SUBJECT));
        let late_refs = run(lookup);
        let enrichment = rig.view.update_in(cx, |app, _, _| {
            let v = app.subject.as_ref().unwrap().version().unwrap();
            assert_eq!((v.version, v.deleted), (2, show_deleted));
            let enrichment = app.schemas.req;
            app.request_subjects();
            app.request_subject();
            enrichment
        });
        let [Cmd::ListSubjects(1, before_list, None), read]: [Cmd; 2] =
            rig.drain_raw().try_into().unwrap()
        else {
            panic!("missing pre-write refresh")
        };
        let late = run(read); // delay delivery until both post-write reads have arrived
        cx.simulate_keystrokes(keys);
        cx.simulate_keystrokes("tab tab");
        cx.simulate_input(SUBJECT);
        cx.simulate_keystrokes(crate::platform_key("secondary-enter"));
        let [write]: [Cmd; 1] = rig.drain_raw().try_into().unwrap();
        let Cmd::SchemaAction(1, _, action) = &write else {
            panic!("missing {kind:?}")
        };
        assert_eq!(action.kind, kind);
        assert_eq!(action.values, [SUBJECT, "2", SUBJECT]);
        let reply = run(write);
        let Msg::SchemaResult { result, .. } = &reply else {
            panic!("missing action result")
        };
        assert!(result.is_ok(), "{result:?}");
        rig.view.update_in(cx, |app, _, cx| app.handle(reply, cx));
        let [Cmd::ListSubjects(1, after_list, None), refresh]: [Cmd; 2] =
            rig.drain_raw().try_into().unwrap()
        else {
            panic!("expected both post-write refreshes")
        };
        assert!(after_list > before_list);
        assert!(
            matches!(&refresh, Cmd::SubjectDetail(1, req, name, deleted, Some(2))
            if *req > after_list && name == SUBJECT && *deleted == show_deleted)
        );
        let fresh = run(refresh);
        rig.view.update_in(cx, |app, _, cx| {
            app.handle(
                Msg::SubjectInfos {
                    cluster: 1,
                    generation: enrichment,
                    infos: vec![(
                        SUBJECT.into(),
                        SubjectInfo {
                            format: "json".into(),
                            latest: 3,
                            id: 103,
                            references: 0,
                        },
                    )],
                },
                cx,
            );
            assert!(app.schemas.infos.is_empty());
            app.handle(fresh, cx);
            app.handle(list(after_list, 1), cx);
            app.handle(list(before_list, 2), cx);
            app.handle(late, cx);
            app.handle(late_refs, cx);
            assert_eq!(app.schemas.view.len(), 1);
            let s = app.subject.as_ref().unwrap();
            assert!(!s.loading && s.error.is_none());
            let versions = &s.detail.as_ref().unwrap().versions;
            assert_eq!(
                versions
                    .iter()
                    .map(|v| (v.version, v.deleted))
                    .collect::<Vec<_>>(),
                [(1, false), (3, false)]
            );
            assert_eq!(s.version().unwrap().version, 3);
        });
        let [lookup, Cmd::EnrichSubjects(1, names, g)]: [Cmd; 2] =
            rig.drain_raw().try_into().unwrap()
        else {
            panic!("missing incoming IDs or list enrichment after delete")
        };
        assert_eq!(names, [SUBJECT]);
        assert_eq!(g, after_list);
        assert!(matches!(&lookup, Cmd::ReferencedBy(1, _, name, 3) if name == SUBJECT));
        let latest = run(lookup);
        rig.view.update_in(cx, |app, _, cx| app.handle(latest, cx));
        cx.run_until_parked();
        cx.simulate_keystrokes("escape escape");
    }
}

#[gpui::test]
fn schema_navigation_rejects_late_windows_and_errors_for_the_same_subject(cx: &mut TestAppContext) {
    let (rig, cx) = setup(cx, "dev");
    rig.view.update_in(cx, |app, w, cx| {
        let msg = |req, result| Msg::SubjectDetail {
            cluster: 1,
            req,
            name: "orders".into(),
            result,
        };
        app.open_subject("orders", None, w, cx);
        let first = app.subject.as_ref().unwrap().req;
        let old_list = app.schemas.req;
        app.open_subject("orders", Some(2), w, cx);
        let second = app.subject.as_ref().unwrap().req;
        app.request_subjects();
        app.open_subject("orders", Some(1), w, cx);
        let pinned = app.subject.as_ref().unwrap().req;
        assert!(first < second && second < pinned);
        let failure = Failure::error("stale", vec![]);
        app.handle(msg(second, Err(failure.clone())), cx);
        app.handle(
            Msg::Subjects {
                cluster: 1,
                req: old_list,
                context: None,
                result: Err(failure),
            },
            cx,
        );
        let s = app.subject.as_ref().unwrap();
        assert!(s.loading && s.error.is_none());
        assert!(app.schemas.loading && app.schemas.error.is_none());
        app.handle(msg(pinned, Ok(schema_versions())), cx);
        let mut stale = schema_versions();
        stale.versions.remove(0);
        app.handle(msg(first, Ok(stale)), cx);
        let s = app.subject.as_ref().unwrap();
        assert_eq!(s.version().unwrap().version, 1);
        assert!(!s.loading && s.error.is_none());
    });
}

#[gpui::test]
fn schemas_list_filters_by_format_and_opens_subject_diff(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    rig.view.update_in(cx, |app, w, cx| {
        let c = app.cluster;
        app.show_schemas(w, cx);
        app.handle(
            Msg::Subjects {
                cluster: c,
                req: app.schemas.req,
                context: None,
                result: Ok(subjects(50)),
            },
            cx,
        );
        assert_eq!(app.schemas.view.len(), 50);
        let gen_ = app.schemas.req;
        let infos = (0..50)
            .map(|i| {
                (
                    format!("s-{i:03}-value"),
                    SubjectInfo {
                        format: if i % 2 == 0 {
                            "avro".into()
                        } else {
                            "protobuf".into()
                        },
                        latest: 1 + (i % 4),
                        id: 500 - i,
                        references: 0,
                    },
                )
            })
            .collect();
        app.handle(
            Msg::SubjectInfos {
                cluster: c,
                generation: gen_,
                infos,
            },
            cx,
        );
        // Stale generation is ignored.
        app.handle(
            Msg::SubjectInfos {
                cluster: c,
                generation: gen_ + 5,
                infos: vec![(
                    "s-000-value".into(),
                    SubjectInfo {
                        format: "json".into(),
                        latest: 9,
                        id: 1,
                        references: 0,
                    },
                )],
            },
            cx,
        );
        assert_eq!(app.schemas.infos["s-000-value"].format, "avro");
        app.schemas.fmt = schemas::FormatFilter::Protobuf;
        app.schemas.rebuild("");
        assert_eq!(app.schemas.view.len(), 25);
        app.schemas.fmt = schemas::FormatFilter::All;
        app.cycle_subject_sort(schemas::SubjectSort::Id, cx);
        // Descending by ID first (largest = i 0).
        assert_eq!(app.schemas.name_at(0), Some("s-000-value"));
    });
    rig.drain();
    rig.view.update_in(cx, |app, w, cx| {
        let c = app.cluster;
        app.open_subject("s-000-value", Some(2), w, cx);
        app.handle(
            Msg::SubjectDetail {
                cluster: c,
                req: app.subject.as_ref().unwrap().req,
                name: "s-000-value".into(),
                result: Ok(schema_versions()),
            },
            cx,
        );
        let st = app.subject.as_mut().unwrap();
        assert_eq!(
            st.version().unwrap().version,
            2,
            "the requested version is selected"
        );
        // Diff v2 vs previous (v1): one inserted line.
        assert!(
            st.unified
                .iter()
                .any(|c| c.tag == similar::ChangeTag::Insert)
        );
        assert!(st.split.iter().any(|(l, r)| l.is_none() && r.is_some()));
        st.sel = 0;
        st.recompute();
        assert!(st.unified.is_empty());
        assert!(st.diff_note.as_deref().unwrap().contains("first version"));
        // Compare with latest from v1: lines added.
        st.compare_latest = true;
        st.recompute();
        assert!(
            st.unified
                .iter()
                .filter(|c| c.tag == similar::ChangeTag::Insert)
                .count()
                >= 2
        );
        // Toggling deleted versions re-requests the detail.
        st.show_deleted = true;
        app.request_subject();
    });
    let sent = rig.drain();
    assert!(
        sent.iter()
            .any(|c| c.contains("SubjectDetail(") && c.contains("true")),
        "{sent:?}"
    );
}

#[gpui::test]
fn schema_context_key_cycles_wraps_and_recovers_after_failure(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    rig.drain();
    cx.simulate_keystrokes(crate::platform_key("secondary-3"));
    let info = |generation| Msg::SubjectInfos {
        cluster: 1,
        generation,
        infos: vec![(
            ":.billing:orders".into(),
            SubjectInfo {
                format: "avro".into(),
                latest: 3,
                id: 8,
                references: 0,
            },
        )],
    };
    let mut previous = None;
    // All and the default context (.) are different targets. Fail in the
    // middle of the second cycle: x must still get back to All without a list.
    for (expected, fail) in [
        (None, false),
        (Some("."), false),
        (Some(".billing"), false),
        (Some(".sales"), false),
        (None, false),
        (Some("."), false),
        (Some(".billing"), true),
        (None, false),
    ] {
        if previous.is_some() {
            cx.simulate_keystrokes("x");
        }
        let [Cmd::ListSubjects(1, req, context)]: [Cmd; 1] = rig.drain_raw().try_into().unwrap()
        else {
            panic!("expected a subject list for {expected:?}")
        };
        assert_eq!(context.as_deref(), expected);
        rig.view.update_in(cx, |app, _, cx| {
            if let Some((old, context)) = previous.take() {
                assert_ne!(req, old);
                app.handle(
                    Msg::Subjects {
                        cluster: 1,
                        req: old,
                        context,
                        result: Ok(subjects(5)),
                    },
                    cx,
                );
                app.handle(info(old), cx);
            }
            let s = &app.schemas;
            assert_eq!(s.context, context);
            assert!(s.loading && s.snapshot.is_none() && s.error.is_none());
            assert!(s.view.is_empty() && s.infos.is_empty() && s.sel_name.is_none());
            assert_eq!(s.counts, [0; 4]);
            assert!(app.clusters[1].schema_context.is_none());

            let names = match expected {
                None => vec![":.billing:orders", ":.sales:leads", "users"],
                Some(".") => vec!["users"],
                Some(".billing") => vec![":.billing:orders"],
                _ => vec![":.sales:leads"],
            };
            let result = if fail {
                Err(Failure::error("Forbidden", vec![]))
            } else {
                Ok(SubjectsSnapshot {
                    contexts: vec![".".into(), ".billing".into(), ".sales".into()],
                    subjects: names.iter().copied().map(String::from).collect(),
                    ..Default::default()
                })
            };
            app.handle(
                Msg::Subjects {
                    cluster: 1,
                    req,
                    context: context.clone(),
                    result,
                },
                cx,
            );
            assert!(!app.schemas.loading);
            if fail {
                assert_eq!(app.schemas.error.as_ref().unwrap().message, "Forbidden");
            } else {
                assert_eq!(app.schemas.name_at(0), Some(names[0]));
                if expected.is_none() {
                    app.handle(info(req), cx);
                    assert_eq!(app.schemas.counts, [3, 1, 0, 0]);
                }
            }
        });
        if fail {
            assert!(rig.drain_raw().is_empty());
        } else {
            assert!(
                matches!(rig.drain_raw().as_slice(), [Cmd::EnrichSubjects(1, _, g)] if *g == req)
            );
        }
        previous = Some((req, context));
    }
}

#[gpui::test]
fn registry_failures_are_shown_not_swallowed(cx: &mut TestAppContext) {
    let (rig, cx) = setup(cx, "dev");
    rig.view.update_in(cx, |app, w, cx| {
        let c = app.cluster;
        app.show_schemas(w, cx);
        let f = Failure {
            kind: FailureKind::Auth,
            message: "schema registry: Unauthorized (HTTP 401)".into(),
            hints: vec!["Check credentials".into()],
        };
        app.handle(
            Msg::Subjects {
                cluster: c,
                req: app.schemas.req,
                context: None,
                result: Err(f.clone()),
            },
            cx,
        );
        assert_eq!(app.schemas.error.as_ref().unwrap().kind, FailureKind::Auth);
        assert!(app.schemas.snapshot.is_none());
        // A later success clears it.
        app.request_subjects();
        app.handle(
            Msg::Subjects {
                cluster: c,
                req: app.schemas.req,
                context: None,
                result: Ok(subjects(3)),
            },
            cx,
        );
        assert!(app.schemas.error.is_none());
        assert_eq!(app.schemas.view.len(), 3);
    });
}

#[gpui::test]
fn producer_editor_keys_schema_placement_and_request_guards(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    rig.view.update_in(cx, |app, _, cx| {
        app.synthetic = false;
        app.open_topic_at("orders", 1, None, cx);
    });
    cx.run_until_parked();
    rig.drain();
    cx.simulate_keystrokes("p");
    cx.simulate_input("null");
    cx.simulate_keystrokes("shift-tab");
    cx.simulate_input("42");
    cx.simulate_keystrokes("ctrl-g");
    cx.simulate_input("auto");
    cx.simulate_keystrokes("tab");
    cx.simulate_input("orders");
    cx.simulate_keystrokes("tab");
    cx.simulate_input("key");
    cx.simulate_keystrokes("tab");
    cx.simulate_input("event");
    cx.simulate_keystrokes("ctrl-i ctrl-i ctrl-i");
    cx.simulate_keystrokes(crate::platform_key("secondary-enter"));
    let [Cmd::Produce(1, req, draft)]: [Cmd; 1] = rig.drain_raw().try_into().unwrap() else {
        panic!("expected one produce request")
    };
    assert_eq!(draft.topic, "orders");
    assert_eq!(draft.record.key.as_deref(), Some(b"42".as_slice()));
    assert_eq!(
        draft.record.value.as_deref(),
        Some(b"null".as_slice()),
        "JSON null is data"
    );
    assert_eq!(draft.encoding.key_schema, "auto");
    assert_eq!(draft.encoding.value_schema, "orders");
    assert_eq!(draft.encoding.key_proto_type, "key");
    assert_eq!(draft.encoding.value_proto_type, "event");
    assert_eq!(draft.encoding.placement, "header");
    rig.view.update_in(cx, |app, _, cx| {
        for (cluster, id) in [(0, req), (1, req + 1)] {
            app.handle(
                Msg::Produced {
                    cluster,
                    req: id,
                    result: Ok("stale".into()),
                },
                cx,
            );
        }
    });
    cx.simulate_keystrokes("escape");
    cx.dispatch_action(Submit);
    assert!(
        rig.drain_raw().is_empty(),
        "busy send cannot close or repeat"
    );
    rig.view.update_in(cx, |app, _, cx| {
        assert!(app.producer.is_some());
        app.handle(
            Msg::Produced {
                cluster: 1,
                req,
                result: Err("wrong schema".into()),
            },
            cx,
        );
        cx.notify();
    });
    cx.run_until_parked();
    cx.simulate_keystrokes("ctrl-t");
    cx.dispatch_action(Submit);
    let [Cmd::Produce(1, retry, draft)]: [Cmd; 1] = rig.drain_raw().try_into().unwrap() else {
        panic!("expected retry")
    };
    assert_ne!(req, retry);
    assert!(draft.record.value.is_none(), "explicit tombstone");
    assert_eq!(
        draft.encoding.key_schema, "auto",
        "kept draft after failure"
    );
    rig.view.update_in(cx, |app, w, cx| {
        app.handle(
            Msg::Produced {
                cluster: 1,
                req: retry,
                result: Ok("sent".into()),
            },
            cx,
        );
        app.drain_pending(w, cx);
        assert!(app.producer.is_none());
        app.select_cluster(0, w, cx);
        app.open_topic_at("orders", 1, None, cx);
        app.open_produce(false, w, cx);
        assert!(app.producer.is_none(), "read-only");
    });
}

#[gpui::test]
fn producer_copy_keeps_writer_headers_and_key_navigation(cx: &mut TestAppContext) {
    use kaf_core::client::{Bytes, Header};
    let (mut rig, cx) = setup(cx, "dev");
    let key_id = Header::new(
        "__key_schema_id",
        Some(Bytes::from_static(&[0, 0, 0, 0, 255, 0])),
    );
    let key = Chip {
        format: "protobuf".into(),
        id: Some(255),
        subject: Some(":.ctx:key".into()),
        context: Some(".ctx".into()),
        source: Some("header".into()),
        message_type: Some("io.Key".into()),
        version: Some(2),
        ..Default::default()
    };
    let value = Chip {
        format: "json".into(),
        guid: Some("d387d963-080d-451a-a6ae-f564bad0839e".into()),
        source: Some("prefix-v1".into()),
        ..Default::default()
    };
    rig.view.update_in(cx, |app, _, cx| {
        app.synthetic = false;
        app.open_topic_at("orders", 4, None, cx);
        let session = app.session;
        let mut batch = Batch::with_capacity(1, 64);
        let r = batch.push(
            0,
            3,
            10,
            Some(b"{}"),
            Some(b"null"),
            Some(
                vec![
                    Header::new("h", None),
                    key_id.clone(),
                    Header::new("h", Some(Bytes::new())),
                ]
                .into_boxed_slice(),
            ),
        );
        r.key_chip = Some(key.clone().into());
        r.value_chip = Some(value.clone().into());
        app.handle(Msg::Records { session, batch }, cx);
        app.handle(Msg::Loaded { session }, cx);
    });
    cx.run_until_parked();
    rig.drain();
    cx.simulate_keystrokes("c");
    cx.dispatch_action(Submit);
    let [Cmd::Produce(1, req, draft)]: [Cmd; 1] = rig.drain_raw().try_into().unwrap() else {
        panic!("missing copy")
    };
    assert_eq!(draft.encoding.key_info, Some(key));
    assert_eq!(draft.encoding.value_info, Some(value));
    assert!(draft.encoding.key_schema.is_empty() && draft.encoding.value_schema.is_empty());
    assert!(draft.encoding.placement.is_empty());
    assert_eq!(draft.encoding.schema_headers, [key_id]);
    assert_eq!(
        draft.record.headers,
        [Header::new("h", None), Header::new("h", Some(Bytes::new()))]
    );
    assert_eq!(draft.record.partition, Some(3));
    assert_eq!(draft.record.value.as_deref(), Some(b"null".as_slice()));
    rig.view.update_in(cx, |app, w, cx| {
        app.handle(
            Msg::Produced {
                cluster: 1,
                req,
                result: Ok("sent".into()),
            },
            cx,
        );
        app.drain_pending(w, cx);
    });
    cx.run_until_parked();
    cx.simulate_keystrokes("shift-k");
    assert!(
        rig.drain_raw()
            .iter()
            .any(|c| matches!(c, Cmd::SubjectDetail(1,_,n,false,Some(2)) if n==":.ctx:key"))
    );
}

// Pin the user-visible limit independently of the editor's implementation.
const FIELD_BYTES: usize = 16 * 1024;
const FIELD_ERROR: &str = "Fields are limited to 16 KiB. Use kaf produce for larger records.";

#[test]
fn producer_copy_limits_raw_bytes_and_aggregate_headers() {
    use kaf_core::client::{Bytes, Header};

    let over = format!("{}x", "é".repeat(FIELD_BYTES / 2));
    let mut batch = Batch::with_capacity(4, over.len() * 2);
    batch.push(0, 0, 0, Some(over.as_bytes()), Some(b"v"), None);
    batch.push(0, 0, 1, None, Some(over.as_bytes()), None);
    // Each header costs its name, its value and eight bytes of overhead.
    let half = FIELD_BYTES / 2 - 1 - 8;
    for extra in [0, 1] {
        let header = |n| Header::new("h", Some(Bytes::from(vec![b'x'; n])));
        let headers = vec![header(half), header(half + extra)].into_boxed_slice();
        batch.push(0, 0, 2 + extra as i64, None, Some(b"v"), Some(headers));
    }
    let mut store = Store::default();
    store.append(batch);
    let copy = |ix| Produce::copy("t".into(), store.get(ix).unwrap());
    assert_eq!(copy(2).unwrap().record.headers.len(), 2);
    for ix in [0, 1, 3] {
        assert_eq!(copy(ix).unwrap_err(), FIELD_ERROR);
    }
}

#[gpui::test]
fn producer_copy_limits_escaped_headers_and_edited_fields(cx: &mut TestAppContext) {
    use kaf_core::client::{Bytes, Header};

    let (mut rig, cx) = setup(cx, "dev");
    let full = "é".repeat(FIELD_BYTES / 2);
    // JSON [["h",""]] adds ten bytes. Quotes double only after escaping.
    let quotes = "\"".repeat((FIELD_BYTES - 10) / 2);
    let mut batch = Batch::with_capacity(2, 2 * FIELD_BYTES);
    for (offset, suffix) in [(0, ""), (1, "x")] {
        let header = Header::new("h", Some(Bytes::from(format!("{quotes}{suffix}"))));
        batch.push(
            0,
            0,
            offset,
            Some(full.as_bytes()),
            Some(full.as_bytes()),
            Some(vec![header].into_boxed_slice()),
        );
    }
    rig.view.update_in(cx, |app, _, cx| {
        app.synthetic = false;
        app.open_topic_at("orders", 1, None, cx);
        let session = app.session;
        app.handle(Msg::Records { session, batch }, cx);
        app.handle(Msg::Loaded { session }, cx);
        let r = app.msgs.as_ref().unwrap().store.get(1).unwrap();
        Produce::copy("orders".into(), r).expect("fits before JSON escaping");
    });
    cx.run_until_parked();
    rig.drain();
    cx.simulate_keystrokes("end c");
    rig.view.update_in(cx, |app, _, _| {
        assert!(app.producer.is_none());
        assert_eq!(toast_text(app), FIELD_ERROR);
    });
    assert!(rig.drain_raw().is_empty());

    cx.simulate_keystrokes("home c");
    // Append one byte to the value, key, headers, then a pasted schema selector.
    for field in ["end", "shift-tab", "tab tab tab", "ctrl-g"] {
        cx.simulate_keystrokes(field);
        if field == "ctrl-g" {
            cx.write_to_clipboard(ClipboardItem::new_string(full.clone()));
            cx.simulate_keystrokes(crate::platform_key("secondary-v"));
        }
        cx.simulate_input("x");
        cx.dispatch_action(Submit);
        assert!(rig.drain_raw().is_empty());
        rig.view.update_in(cx, |app, _, _| {
            assert_eq!(
                app.producer.as_ref().unwrap().error.as_deref(),
                Some(FIELD_ERROR)
            );
        });
        cx.simulate_keystrokes("backspace");
    }
    cx.dispatch_action(Submit);
    let [Cmd::Produce(1, _, draft)]: [Cmd; 1] = rig.drain_raw().try_into().unwrap() else {
        panic!("expected a draft at the byte limit")
    };
    assert_eq!(draft.record.key.as_deref(), Some(full.as_bytes()));
    assert_eq!(draft.record.value.as_deref(), Some(full.as_bytes()));
    assert_eq!(draft.encoding.key_schema, full);
    assert_eq!(
        draft.record.headers,
        [Header::new("h", Some(Bytes::from(quotes)))]
    );
}

#[gpui::test]
fn producer_blank_key_is_null_until_ctrl_e_even_for_tombstones(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    rig.view.update_in(cx, |app, _, cx| {
        app.synthetic = false;
        app.open_topic_at("orders", 1, None, cx);
    });
    cx.run_until_parked();
    rig.drain();
    // Audit P1/P2: a zero-byte key hashes as a key and can identify a tombstone.
    let empty = Some(b"".as_slice());
    for (keys, key, value) in [
        ("p", None, empty),
        ("p ctrl-e", empty, empty),
        ("p ctrl-e ctrl-e ctrl-t", empty, None),
    ] {
        cx.simulate_keystrokes(keys);
        if value.is_none() {
            cx.dispatch_action(Submit);
            assert!(rig.drain_raw().is_empty());
            rig.view.update_in(cx, |app, _, _| {
                assert_eq!(
                    app.producer.as_ref().unwrap().error.as_deref(),
                    Some("A tombstone needs a key.")
                );
            });
            cx.simulate_keystrokes("ctrl-e");
        }
        cx.dispatch_action(Submit);
        let [Cmd::Produce(1, req, draft)]: [Cmd; 1] = rig.drain_raw().try_into().unwrap() else {
            panic!("expected a produce request for {keys}")
        };
        assert_eq!(draft.record.key.as_deref(), key);
        assert_eq!(draft.record.value.as_deref(), value);
        rig.view.update_in(cx, |app, w, cx| {
            app.handle(
                Msg::Produced {
                    cluster: 1,
                    req,
                    result: Ok("sent".into()),
                },
                cx,
            );
            app.drain_pending(w, cx);
        });
        cx.run_until_parked();
    }
}

#[test]
fn producer_copy_rejects_lossy_inputs() {
    use kaf_core::client::{Bytes, Header};
    let mut store = Store::default();
    let mut b = Batch::with_capacity(5, 64);
    b.push(0, 0, 0, Some(b"secret"), Some(b"{}"), None).key_chip = Some(
        Chip {
            encrypted: vec!["$".into()],
            ..Default::default()
        }
        .into(),
    );
    b.push(0, 0, 1, None, Some(b"secret"), None).unresolved = true;
    b.push(0, 0, 2, None, Some(b"\xff"), None);
    b.push(0, 0, 3, None, Some(b"a\nb"), None);
    b.push(
        0,
        0,
        4,
        None,
        Some(b"ok"),
        Some(vec![Header::new("bin", Some(Bytes::from_static(b"\xff")))].into_boxed_slice()),
    );
    store.append(b);
    for i in 0..store.len() {
        assert!(Produce::copy("t".into(), store.get(i).unwrap()).is_err());
    }
}

#[gpui::test]
fn schema_actions_bind_subject_context_and_reject_stale_replies(cx: &mut TestAppContext) {
    use kaf_core::schema_admin::ActionKind;
    let (mut rig, cx) = setup(cx, "dev");
    rig.view.update_in(cx, |app, w, cx| {
        app.synthetic = false;
        app.clusters[0].schema_context = Some(".billing".into());
        app.select_cluster(0, w, cx);
        app.show_schemas(w, cx);
        assert_eq!(app.schemas.context.as_deref(), Some(".billing"));
    });
    cx.run_until_parked();
    rig.drain();
    cx.simulate_keystrokes("a");
    cx.simulate_keystrokes("down down");
    cx.dispatch_action(Submit);
    assert!(
        rig.drain_raw().is_empty(),
        "registration on a read-only cluster"
    );
    cx.simulate_keystrokes("escape");
    rig.view.update_in(cx, |app, w, cx| {
        app.select_cluster(1, w, cx);
        app.schemas.context = Some(".billing".into());
        app.show_schemas(w, cx);
        app.handle(
            Msg::Subjects {
                cluster: 1,
                req: app.schemas.req,
                context: Some(".billing".into()),
                result: Ok(SubjectsSnapshot {
                    subjects: vec![":.billing:orders".into()],
                    contexts: vec![".".into(), ".billing".into()],
                    ..Default::default()
                }),
            },
            cx,
        );
    });
    cx.run_until_parked();
    rig.drain();
    cx.simulate_keystrokes("a");
    cx.simulate_keystrokes("down down");
    cx.simulate_keystrokes("tab");
    cx.simulate_input("order.avsc");
    // Open dropdowns consume arrows without changing the registry action.
    cx.simulate_keystrokes("tab space down enter tab tab enter down enter tab");
    cx.simulate_input(":.billing:orders");
    cx.dispatch_action(Submit);
    let [Cmd::SchemaAction(1, req, action)]: [Cmd; 1] = rig.drain_raw().try_into().unwrap() else {
        panic!("expected register")
    };
    assert_eq!(action.kind, ActionKind::Register);
    assert_eq!(
        action.values,
        [
            ":.billing:orders",
            "order.avsc",
            "avro",
            "",
            "yes",
            ":.billing:orders"
        ]
    );
    rig.view.update_in(cx, |app, _, cx| {
        for (cluster, id) in [(0, req), (1, req + 1)] {
            app.handle(
                Msg::SchemaResult {
                    cluster,
                    req: id,
                    result: Ok("stale".into()),
                },
                cx,
            );
        }
    });
    cx.simulate_keystrokes("down escape");
    cx.dispatch_action(Submit);
    assert!(
        rig.drain_raw().is_empty(),
        "ignore stale replies and repeat submissions"
    );
    rig.view.update_in(cx, |app, _, cx| {
        app.handle(
            Msg::SchemaResult {
                cluster: 1,
                req,
                result: Err("incompatible".into()),
            },
            cx,
        );
        assert!(app.registry_dialog.is_some());
    });
    cx.run_until_parked();
    rig.drain();
    cx.dispatch_action(Submit);
    let [Cmd::SchemaAction(1, retry, again)]: [Cmd; 1] = rig.drain_raw().try_into().unwrap() else {
        panic!("expected retry")
    };
    assert_ne!(retry, req);
    assert_eq!(again, action);
    rig.view.update_in(cx, |app, _, cx| {
        app.handle(
            Msg::SchemaResult {
                cluster: 1,
                req: retry,
                result: Ok("registered".into()),
            },
            cx,
        );
    });
    cx.run_until_parked();
    assert!(
        rig.drain_raw()
            .iter()
            .any(|c| matches!(c,Cmd::ListSubjects(1,_,Some(s)) if s==".billing"))
    );
    cx.simulate_keystrokes("escape");
    cx.simulate_keystrokes("escape");
    rig.view
        .update_in(cx, |app, _, _| assert!(app.registry_dialog.is_none()));
}

#[gpui::test]
fn schema_actions_require_fresh_confirmation_after_success(cx: &mut TestAppContext) {
    use kaf_core::codec::{RegistryClient, RegistryConfig};
    use kaf_core::schema_admin::ActionKind;
    use kaf_testkit::registry::{route, serve};

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mock = rt.block_on(serve(vec![
        route(
            "POST",
            "/subjects/orders/versions",
            200,
            r#"{"id":7,"version":1,"schemaType":"AVRO","schema":"\"string\""}"#,
        ),
        route("GET", "/subjects", 200, r#"["orders"]"#),
        route("GET", "/subjects/orders/versions", 200, "[1]"),
        route(
            "GET",
            "/subjects/orders/versions/1",
            200,
            r#"{"subject":"orders","id":7,"version":1,"schemaType":"AVRO","schema":"\"string\""}"#,
        ),
    ]));
    let registry = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
    let (mut worker, mut replies) = crate::it::ctx_for(None, Some(Ok(registry.into())), false);
    worker.cluster = 1;
    let requests = || mock.recorded.requests.lock().unwrap().len();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("orders.avsc"), r#""string""#).unwrap();
    let (mut rig, cx) = setup(cx, "dev");
    rig.view.update_in(cx, |app, w, cx| {
        app.synthetic = false;
        app.show_schemas(w, cx);
        app.handle(
            Msg::Subjects {
                cluster: 1,
                req: app.schemas.req,
                context: None,
                result: Ok(SubjectsSnapshot {
                    subjects: vec!["orders".into()],
                    ..Default::default()
                }),
            },
            cx,
        );
    });
    cx.run_until_parked();
    rig.drain();
    for (kind, keys, file, confirm) in [
        (
            ActionKind::Register,
            "a down down tab",
            "orders.avsc",
            "orders",
        ),
        (ActionKind::Export, "a up up up", "backup", "export"),
    ] {
        cx.simulate_keystrokes(keys);
        cx.write_to_clipboard(ClipboardItem::new_string(
            dir.path().join(file).display().to_string(),
        ));
        cx.simulate_keystrokes(crate::platform_key("secondary-v"));
        if kind == ActionKind::Register {
            cx.simulate_keystrokes("shift-tab");
        }
        cx.simulate_keystrokes("shift-tab");
        cx.simulate_input(confirm);
        for expected in [confirm, "", confirm] {
            let before = requests();
            cx.dispatch_action(Submit);
            let [Cmd::SchemaAction(1, req, action)]: [Cmd; 1] = rig.drain_raw().try_into().unwrap()
            else {
                panic!("expected {kind:?}")
            };
            assert_eq!(action.kind, kind);
            assert_eq!(action.values.last().unwrap(), expected);
            rt.block_on(crate::admin::schema_action(worker.clone(), req, action));
            let reply = replies.try_recv().unwrap();
            let Msg::SchemaResult { result, .. } = &reply else {
                panic!("expected action result")
            };
            if expected.is_empty() {
                assert!(
                    result
                        .as_ref()
                        .unwrap_err()
                        .contains("Confirmation does not match")
                );
                assert_eq!(requests(), before, "no registry access before confirmation");
            } else {
                assert!(result.is_ok(), "{result:?}");
                assert!(requests() > before);
            }
            rig.view.update_in(cx, |app, _, cx| app.handle(reply, cx));
            cx.run_until_parked();
            rig.drain(); // registration also refreshes the subject list
            if expected.is_empty() {
                cx.simulate_keystrokes("tab");
                if kind == ActionKind::Export {
                    cx.simulate_input("2"); // never overwrite the first backup
                }
                cx.simulate_keystrokes("shift-tab");
                cx.simulate_input(confirm);
            } else {
                cx.simulate_keystrokes("escape"); // return to the same draft
            }
        }
        cx.simulate_keystrokes("escape");
    }
    let recorded = mock.recorded.requests.lock().unwrap();
    let posts: Vec<_> = recorded
        .iter()
        .filter(|req| req.starts_with("POST "))
        .collect();
    assert_eq!(posts.len(), 2);
    for post in posts {
        assert!(post.starts_with("POST /subjects/orders/versions "));
        assert!(post.ends_with(r#"{"schema":"\"string\""}"#));
    }
    for backup in ["backup", "backup2"] {
        assert!(dir.path().join(backup).join("orders/v1.json").is_file());
    }
}

#[gpui::test]
fn guid_only_chip_looks_up_the_exact_identity_in_context(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    let guid = "d387d963-080d-451a-a6ae-f564bad0839e";
    rig.view.update_in(cx, |app, _, cx| {
        app.synthetic = false;
        app.open_topic_at("orders", 1, None, cx);
        let session = app.session;
        let mut batch = Batch::with_capacity(1, 64);
        batch.push(0, 0, 0, None, Some(b"{}"), None).value_chip = Some(
            Chip {
                format: "avro".into(),
                guid: Some(guid.into()),
                context: Some(".billing".into()),
                source: Some("header".into()),
                ..Default::default()
            }
            .into(),
        );
        app.handle(Msg::Records { session, batch }, cx);
        app.handle(Msg::Loaded { session }, cx);
    });
    cx.run_until_parked();
    rig.drain();
    cx.simulate_keystrokes("s");
    assert!(rig.drain_raw().iter().any(|cmd| matches!(cmd,
        Cmd::SchemaAction(1, _, a)
            if a.kind == kaf_core::schema_admin::ActionKind::Lookup
            && a.values == [format!("guid:{guid}"), ".billing".into()]
    )));
}

#[test]
fn missing_writer_version_is_not_replaced_by_latest() {
    let mut state = schemas::SubjectState::new("orders-value".into(), Some(4));
    state.apply(schema_versions());
    assert!(state.version().is_none());
    assert!(state.error.unwrap().message.contains("v4"));
}

#[gpui::test]
fn schema_chip_escape_retries_failed_list_and_discards_pending_detail(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    rig.view.update_in(cx, |app, _, cx| {
        app.open_topic_at("orders", 1, None, cx);
        let session = app.session;
        let mut batch = Batch::with_capacity(1, 64);
        batch.push(0, 0, 0, None, Some(b"{}"), None).value_chip = Some(
            Chip {
                format: "avro".into(),
                id: Some(103),
                subject: Some("orders-value".into()),
                version: Some(3),
                ..Default::default()
            }
            .into(),
        );
        app.handle(Msg::Records { session, batch }, cx);
        app.handle(Msg::Loaded { session }, cx);
    });
    cx.run_until_parked();
    rig.drain();
    cx.simulate_keystrokes("s");
    let [
        Cmd::Close,
        Cmd::ListSubjects(1, list, None),
        Cmd::SubjectDetail(1, detail, name, false, Some(3)),
    ]: [Cmd; 3] = rig.drain_raw().try_into().unwrap()
    else {
        panic!("expected a list and a pinned writer read")
    };
    assert_eq!(name, "orders-value");
    rig.view.update_in(cx, |app, _, cx| {
        app.handle(
            Msg::Subjects {
                cluster: 1,
                req: list,
                context: None,
                result: Err(Failure::error("Registry unavailable", vec![])),
            },
            cx,
        );
        assert!(app.view == View::Subject && app.subject.as_ref().unwrap().loading);
        assert!(!app.schemas.loading && app.schemas.error.is_some());
    });
    cx.simulate_keystrokes("escape");
    let [Cmd::ListSubjects(1, retry, None)]: [Cmd; 1] = rig.drain_raw().try_into().unwrap() else {
        panic!("Escape should retry the missing list")
    };
    assert!(retry > detail && retry > list);
    rig.view.update_in(cx, |app, _, cx| {
        assert!(app.view == View::Schemas && app.subject.is_none());
        assert!(app.schemas.loading);
        let mut writer = schema_versions();
        writer.versions.retain(|v| !v.deleted);
        writer.version_count = writer.versions.len();
        app.handle(
            Msg::SubjectDetail {
                cluster: 1,
                req: detail,
                name: name.clone(),
                result: Ok(writer),
            },
            cx,
        );
        assert!(app.view == View::Schemas && app.subject.is_none());
        assert!(app.schemas.loading && app.schemas.req == retry);
        app.handle(
            Msg::Subjects {
                cluster: 1,
                req: retry,
                context: None,
                result: Ok(SubjectsSnapshot {
                    subjects: vec![name],
                    ..subjects(0)
                }),
            },
            cx,
        );
        assert!(!app.schemas.loading && app.schemas.error.is_none());
        assert_eq!(app.schemas.name_at(0), Some("orders-value"));
    });
    assert!(
        matches!(rig.drain_raw().as_slice(), [Cmd::EnrichSubjects(1, names, g)]
        if names == &["orders-value"] && *g == retry)
    );
}

#[gpui::test]
fn missing_startup_topic_never_opens_the_first_topic(cx: &mut TestAppContext) {
    let (rig, cx) = setup(cx, "dev");
    rig.view.update_in(cx, |app, _, cx| {
        app.auto_open = Some("missing".into());
        app.handle(
            Msg::Topics {
                cluster: app.cluster,
                result: Ok(vec![TopicRow {
                    name: "orders".into(),
                    partitions: 1,
                    replicas: 1,
                    records: None,
                    rate: None,
                    spark: [0; 12],
                }]),
                elapsed: Duration::ZERO,
            },
            cx,
        );
        assert!(app.msgs.is_none() && app.view == View::Topics);
        assert!(app.toast.as_ref().unwrap().0.contains("missing"));
    });
}

#[gpui::test]
fn schema_chip_jumps_to_the_subject_version(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    rig.view.update_in(cx, |app, w, cx| {
        let c = app.cluster;
        app.handle(
            Msg::Topics {
                cluster: c,
                result: Ok(vec![TopicRow {
                    name: "orders".into(),
                    partitions: 1,
                    replicas: 1,
                    records: None,
                    rate: None,
                    spark: [0; 12],
                }]),
                elapsed: Duration::ZERO,
            },
            cx,
        );
        app.open_topic(0, cx);
        let session = app.session;
        let mut b = Batch::with_capacity(1, 64);
        let chip = std::sync::Arc::new(Chip {
            format: "avro".into(),
            id: Some(103),
            subject: Some("orders-value".into()),
            version: Some(2),
            ..Default::default()
        });
        b.push(1, 0, 0, None, Some(b"{}"), None).value_chip = Some(chip);
        app.handle(Msg::Records { session, batch: b }, cx);
        app.handle(Msg::Loaded { session }, cx);
        assert!(app.msgs.as_ref().unwrap().store.chips == 1);
        app.on_open_schema(&OpenSchema, w, cx);
        assert!(app.view == View::Subject);
        assert_eq!(app.subject.as_ref().unwrap().want_version, Some(2));
        app.handle(
            Msg::SubjectDetail {
                cluster: c,
                req: app.subject.as_ref().unwrap().req,
                name: "orders-value".into(),
                result: Ok(schema_versions()),
            },
            cx,
        );
    });
    cx.run_until_parked();
    cx.simulate_keystrokes("t");
    rig.view.update_in(cx, |app, _, _| {
        let st = app.subject.as_ref().unwrap();
        assert!(st.mode == schemas::SchemaMode::Contract);
        assert_eq!(st.version().unwrap().version, 2);
    });
    let sent = rig.drain();
    assert!(
        sent.iter()
            .any(|c| c.contains("SubjectDetail(") && c.contains("orders-value")),
        "{sent:?}"
    );
}

#[gpui::test]
fn sidebar_paints_the_brand_in_both_themes(cx: &mut TestAppContext) {
    let (_rig, cx) = setup(cx, "dev");
    cx.run_until_parked();
    cx.update(|w, cx| {
        assert!(w.has_image_atlas_entry(&crate::assets::logo(Mode::Dark)));
        assert!(!w.has_image_atlas_entry(&crate::assets::logo(Mode::Light)));
        cx.set_global(Theme::light());
        w.refresh();
    });
    cx.run_until_parked();
    cx.update(|w, _| assert!(w.has_image_atlas_entry(&crate::assets::logo(Mode::Light))));
}

#[gpui::test]
fn every_view_renders(cx: &mut TestAppContext) {
    let (rig, cx) = setup(cx, "dev");
    let frames = |rig: &Rig, cx: &mut gpui::VisualTestContext| {
        rig.view.read_with(cx, |a, _| a.perf.borrow().frames)
    };
    cx.run_until_parked();
    let mut last = frames(&rig, cx);
    let step = |rig: &Rig,
                cx: &mut gpui::VisualTestContext,
                f: &dyn Fn(&mut KafApp, &mut Window, &mut Context<KafApp>),
                last: &mut u64,
                what: &str| {
        rig.view.update_in(cx, |a, w, c| f(a, w, c));
        cx.run_until_parked();
        cx.update(|w, _| w.refresh());
        cx.run_until_parked();
        let now = rig.view.read_with(cx, |a, _| a.perf.borrow().frames);
        assert!(now > *last, "{what}: no frame was painted");
        *last = now;
    };
    step(&rig, cx, &|_, _, _| {}, &mut last, "topics");
    step(
        &rig,
        cx,
        &|a, w, cx| {
            let c = a.cluster;
            a.show_groups(w, cx);
            a.handle(
                Msg::Groups {
                    cluster: c,
                    result: Ok(group_rows(40)),
                },
                cx,
            );
        },
        &mut last,
        "groups",
    );
    step(
        &rig,
        cx,
        &|a, w, cx| {
            a.open_group("g-0001", w, cx);
            let c = a.cluster;
            a.handle(
                Msg::GroupDetail {
                    cluster: c,
                    name: "g-0001".into(),
                    result: Ok(offsets("orders", 12, false)),
                },
                cx,
            );
        },
        &mut last,
        "group detail",
    );
    step(
        &rig,
        cx,
        &|a, w, cx| a.open_reset_dialog(w, cx),
        &mut last,
        "reset dialog",
    );
    step(
        &rig,
        cx,
        &|a, w, cx| {
            a.close_dialog(w, cx);
            a.show_schemas(w, cx);
            let c = a.cluster;
            a.handle(
                Msg::Subjects {
                    cluster: c,
                    req: a.schemas.req,
                    context: None,
                    result: Ok(subjects(30)),
                },
                cx,
            );
        },
        &mut last,
        "schemas",
    );
    step(
        &rig,
        cx,
        &|a, w, cx| {
            a.open_subject("s-001-value", None, w, cx);
            let c = a.cluster;
            a.handle(
                Msg::SubjectDetail {
                    cluster: c,
                    req: a.subject.as_ref().unwrap().req,
                    name: "s-001-value".into(),
                    result: Ok(schema_versions()),
                },
                cx,
            );
            a.subject.as_mut().unwrap().mode = schemas::SchemaMode::Split;
        },
        &mut last,
        "subject diff",
    );
}

#[test]
fn range_text_compresses_runs() {
    assert_eq!(
        groups::range_text_for_test(&[0, 1, 2, 5, 7, 8]),
        "0–2, 5, 7–8"
    );
}

#[gpui::test]
fn groups_keep_their_rows_through_an_outage(cx: &mut TestAppContext) {
    let (_rig, cx) = setup(cx, "dev");
    _rig.view.update_in(cx, |app, w, cx| {
        let c = app.cluster;
        app.show_groups(w, cx);
        app.handle(
            Msg::Groups {
                cluster: c,
                result: Ok(group_rows(30)),
            },
            cx,
        );
        assert_eq!(app.groups.view.len(), 30);
        assert!(app.offline[c].is_none());
        // The broker goes down: the refresh fails.
        app.handle(
            Msg::Groups {
                cluster: c,
                result: Err(
                    "no broker answered the group list: broker 1: connection refused".into(),
                ),
            },
            cx,
        );
        assert_eq!(app.groups.view.len(), 30, "last good rows stay on screen");
        assert!(
            app.groups
                .error
                .as_deref()
                .unwrap()
                .contains("connection refused")
        );
        assert!(
            app.offline[c].is_some(),
            "the sidebar and status bar show the real state"
        );
        // It comes back.
        app.handle(
            Msg::Groups {
                cluster: c,
                result: Ok(group_rows(31)),
            },
            cx,
        );
        assert!(app.groups.error.is_none());
        assert!(app.offline[c].is_none());
        assert_eq!(app.groups.view.len(), 31);
        // One broker down: its groups stay, marked stale; the others refresh.
        let mut snap = group_rows(31);
        snap.rows.retain(|r| r.coordinator != 1);
        snap.failures = vec!["broker 1: timed out".into()];
        snap.failed_brokers = vec![1];
        app.handle(
            Msg::Groups {
                cluster: c,
                result: Ok(snap),
            },
            cx,
        );
        assert_eq!(app.groups.view.len(), 31, "nothing vanished");
        let stale = app
            .groups
            .snapshot
            .as_ref()
            .unwrap()
            .rows
            .iter()
            .filter(|r| r.stale)
            .count();
        assert!(stale >= 10, "{stale} stale rows");
    });
    cx.run_until_parked();
    cx.update(|w, _| w.refresh());
    cx.run_until_parked();
}

#[gpui::test]
fn group_without_offsets_gets_its_own_message_and_renders(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    let mut d = offsets("orders", 0, false);
    d.offsets.clear();
    open_detail(&mut rig, cx, "g-0001", d);
    cx.run_until_parked();
    cx.update(|w, _| w.refresh());
    cx.run_until_parked();
    rig.view.read_with(cx, |app, _| {
        let st = app.group_detail.as_ref().unwrap();
        assert!(st.detail.as_ref().unwrap().offsets.is_empty());
        assert!(st.view.is_empty() && !st.only_lagging);
    });
}

fn one_line_avro(fields: &[&str]) -> String {
    let f: Vec<String> = fields
        .iter()
        .map(|n| format!("{{\"name\":\"{n}\",\"type\":\"string\"}}"))
        .collect();
    format!(
        "{{\"type\":\"record\",\"name\":\"R\",\"fields\":[{}]}}",
        f.join(",")
    )
}

#[test]
fn minified_schemas_are_pretty_printed_and_diffed_by_line() {
    let versions = vec![
        SchemaVersion {
            version: 59,
            id: 59,
            format: "avro".into(),
            schema: one_line_avro(&["a", "b"]),
            ..Default::default()
        },
        SchemaVersion {
            version: 60,
            id: 60,
            format: "avro".into(),
            schema: one_line_avro(&["a", "b", "c"]),
            ..Default::default()
        },
    ];
    let mut st = schemas::SubjectState::new("s".into(), None);
    st.apply(SubjectDetail {
        versions,
        ..Default::default()
    });
    assert!(
        st.schema_lines.len() > 10,
        "pretty-printed over many lines, got {}",
        st.schema_lines.len()
    );
    assert!(st.schema_lines.iter().all(|c| c.text.len() < 80));
    // The diff is a handful of lines, not one huge +/- line.
    let changed: Vec<_> = st
        .unified
        .iter()
        .filter(|c| c.tag != similar::ChangeTag::Equal)
        .collect();
    assert!(
        !changed.is_empty() && changed.len() <= 8,
        "{} changed lines",
        changed.len()
    );
    assert!(changed.iter().any(|c| c.text.contains("\"c\"")));
    assert!(
        st.unified.len() > changed.len() * 2,
        "context lines are shown"
    );
    // Side by side lines up the same change.
    assert!(
        st.split
            .iter()
            .any(|(l, r)| l.is_none() && r.as_ref().is_some_and(|c| c.text.contains("\"c\"")))
    );
}

#[test]
fn replaced_lines_get_intra_line_highlights() {
    let a = SchemaVersion {
        version: 1,
        format: "json".into(),
        schema: r#"{"title":"Order v1","type":"object"}"#.into(),
        ..Default::default()
    };
    let b = SchemaVersion {
        version: 2,
        format: "json".into(),
        schema: r#"{"title":"Order v2","type":"object"}"#.into(),
        ..Default::default()
    };
    let mut st = schemas::SubjectState::new("s".into(), None);
    st.apply(SubjectDetail {
        versions: vec![a, b],
        ..Default::default()
    });
    let del = st
        .unified
        .iter()
        .find(|c| c.tag == similar::ChangeTag::Delete)
        .expect("a deleted line");
    let ins = st
        .unified
        .iter()
        .find(|c| c.tag == similar::ChangeTag::Insert)
        .expect("an inserted line");
    let (d, i) = (&del.emph[0], &ins.emph[0]);
    assert_eq!(&del.text[d.clone()], "1");
    assert_eq!(&ins.text[i.clone()], "2");
}

#[test]
fn very_long_lines_wrap_into_fixed_height_rows() {
    let long = format!("{{\"doc\":\"{}\"}}", "x".repeat(600));
    let v = SchemaVersion {
        version: 1,
        format: "json".into(),
        schema: long,
        ..Default::default()
    };
    let mut st = schemas::SubjectState::new("s".into(), None);
    st.apply(SubjectDetail {
        versions: vec![v],
        ..Default::default()
    });
    let cont = st.schema_lines.iter().filter(|c| c.no == 0).count();
    assert!(cont >= 3, "wrapped into continuation rows ({cont})");
    assert!(
        st.schema_lines
            .iter()
            .all(|c| c.text.chars().count() <= 170)
    );
    // Nothing is lost.
    let joined: String = st.schema_lines.iter().map(|c| c.text.as_str()).collect();
    assert!(joined.contains(&"x".repeat(600)));
}

#[test]
fn explicit_config_is_honoured() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("kaf-app-gpui-cfg.yaml");
    std::fs::write(&path, "current-cluster: b\nclusters:\n- name: a\n  brokers: [\"a:9092\"]\n- name: b\n  brokers: [\"b:9092\"]\n  read-only: true\n  schema-registry-url: http://sr:8081\n").unwrap();
    let (entries, profiles, label) = crate::source::kafka_clusters_for_test(path);
    assert_eq!(
        entries.iter().map(|e| e.name.as_str()).collect::<Vec<_>>(),
        ["a", "b"]
    );
    assert!(entries[1].read_only && entries[1].has_registry && !entries[0].has_registry);
    assert_eq!(profiles.len(), 2);
    assert!(label.contains("kaf-app-gpui-cfg"), "{label}");
}

fn named_groups(names: &[&str]) -> GroupsSnapshot {
    let mut s = group_rows(0);
    s.rows = names
        .iter()
        .enumerate()
        .map(|(i, n)| GroupRow {
            name: (*n).into(),
            state: "Stable".into(),
            kind: "classic".into(),
            members: 1,
            topics: 1,
            partitions: 3,
            coordinator: 0,
            stale: false,
            unavailable: None,
            lag: Some(i as i64),
            history: Vec::new(),
        })
        .collect();
    s
}

#[gpui::test]
fn filters_match_non_ascii_names(cx: &mut TestAppContext) {
    let (rig, cx) = setup(cx, "dev");
    rig.view.update_in(cx, |app, w, cx| {
        let c = app.cluster;
        app.show_groups(w, cx);
        app.handle(
            Msg::Groups {
                cluster: c,
                result: Ok(named_groups(&[
                    "qa-g-ünï-主题",
                    "plain-group",
                    "ÜBER-service",
                ])),
            },
            cx,
        );
        for (q, want) in [
            ("ünï", "qa-g-ünï-主题"),
            ("主题", "qa-g-ünï-主题"),
            ("über", "ÜBER-service"),
            ("qa-g-ün", "qa-g-ünï-主题"),
        ] {
            app.groups.filter.update(cx, |t, cx| t.set_text(q, cx));
            let q2 = app.groups.filter.read(cx).text().to_string();
            app.groups.rebuild(&q2);
            assert_eq!(app.groups.view.len(), 1, "{q}");
            assert_eq!(app.groups.row(0).unwrap().name, want, "{q}");
        }
        // Topics and the palette use the same matcher.
        app.topics = vec![TopicRow {
            name: "straße-événements".into(),
            partitions: 1,
            replicas: 1,
            records: None,
            rate: None,
            spark: [0; 12],
        }];
        app.topic_filter.update(cx, |t, cx| t.set_text("événe", cx));
        app.refilter_topics(cx);
        assert_eq!(app.topic_view.len(), 1);
    });
}

#[gpui::test]
fn failed_describe_keeps_last_values_and_says_so(cx: &mut TestAppContext) {
    let (rig, cx) = setup(cx, "dev");
    rig.view.update_in(cx, |app, w, cx| {
        let c = app.cluster;
        app.show_groups(w, cx);
        app.handle(
            Msg::Groups {
                cluster: c,
                result: Ok(group_rows(10)),
            },
            cx,
        );
        // At 2 s latency describe/lag time out for some groups: the refresh says so per group.
        let mut snap = group_rows(10);
        for r in snap.rows.iter_mut().take(4) {
            r.partitions = 0;
            r.lag = None;
            r.members = 0;
            r.unavailable = Some("timed out".into());
        }
        app.handle(
            Msg::Groups {
                cluster: c,
                result: Ok(snap),
            },
            cx,
        );
        let rows = &app.groups.snapshot.as_ref().unwrap().rows;
        let stale: Vec<_> = rows.iter().filter(|r| r.stale).collect();
        assert_eq!(stale.len(), 4, "the 4 failed rows keep their old values");
        assert!(
            stale.iter().all(|r| r.partitions == 6 && r.lag.is_some()),
            "last good values stay"
        );
        assert_eq!(
            rows.iter().filter(|r| r.unavailable.is_some()).count(),
            4,
            "all four are reported"
        );
        // A group that never had good values stays unavailable (lag —), still reported.
        let mut fresh = group_rows(10);
        fresh.rows.push(GroupRow {
            name: "new-group".into(),
            unavailable: Some("timed out".into()),
            lag: None,
            partitions: 0,
            ..fresh.rows[0].clone()
        });
        app.handle(
            Msg::Groups {
                cluster: c,
                result: Ok(fresh),
            },
            cx,
        );
        let new = app
            .groups
            .snapshot
            .as_ref()
            .unwrap()
            .rows
            .iter()
            .find(|r| r.name == "new-group")
            .unwrap()
            .clone();
        assert!(new.lag.is_none() && new.unavailable.is_some() && !new.stale);
    });
    cx.run_until_parked();
    cx.update(|w, _| w.refresh());
    cx.run_until_parked();
}

#[test]
fn retry_backoff_is_short_after_a_failure() {
    use std::time::Duration;
    assert_eq!(KafApp::backoff(1), Duration::from_secs(2));
    assert_eq!(KafApp::backoff(2), Duration::from_secs(4));
    assert_eq!(KafApp::backoff(3), Duration::from_secs(8));
    assert_eq!(KafApp::backoff(4), Duration::from_secs(15));
    assert_eq!(KafApp::backoff(30), Duration::from_secs(15));
}

#[gpui::test]
fn a_failed_refresh_is_retried_in_seconds_not_a_full_poll(cx: &mut TestAppContext) {
    let (rig, cx) = setup(cx, "dev");
    rig.view.update_in(cx, |app, w, cx| {
        let c = app.cluster;
        app.show_groups(w, cx);
        app.handle(
            Msg::Groups {
                cluster: c,
                result: Ok(group_rows(600)),
            },
            cx,
        );
        // 600 groups poll every 30 s; nothing is due right after a good refresh.
        app.groups.requested = Some(Instant::now());
        assert!(!app.tick_groups(), "idle: no request, no repaint");
        // The refresh fails: retry after 2 s, not 30 s.
        app.handle(
            Msg::Groups {
                cluster: c,
                result: Err("connection refused".into()),
            },
            cx,
        );
        assert_eq!(app.groups.fails, 1);
        app.groups.requested = Some(Instant::now() - Duration::from_millis(2500));
        assert!(app.tick_groups(), "retry started");
        app.handle(
            Msg::Groups {
                cluster: c,
                result: Ok(group_rows(600)),
            },
            cx,
        );
        assert_eq!(app.groups.fails, 0);
        assert!(
            app.offline[c].is_none(),
            "the offline marker clears on the first success"
        );
    });
}

#[gpui::test]
fn esc_leaves_the_filter_box_then_clears_then_goes_back(cx: &mut TestAppContext) {
    let (rig, cx) = setup(cx, "dev");
    rig.view.update_in(cx, |app, w, cx| {
        let c = app.cluster;
        app.show_groups(w, cx);
        app.handle(
            Msg::Groups {
                cluster: c,
                result: Ok(group_rows(20)),
            },
            cx,
        );
        app.on_focus_filter(&FocusFilter, w, cx);
        app.groups.filter.update(cx, |t, cx| t.set_text("g-00", cx));
        let focused = |app: &KafApp, w: &Window, cx: &App| {
            app.groups.filter.read(cx).focus_handle(cx).is_focused(w)
        };
        assert!(focused(app, w, cx));
        // Esc 1: back to the list, filter text stays applied.
        app.on_back(&Back, w, cx);
        assert!(!focused(app, w, cx), "list shortcuts work again");
        assert_eq!(app.groups.filter.read(cx).text(), "g-00");
        // Esc 2: clears the filter.
        app.on_back(&Back, w, cx);
        assert_eq!(app.groups.filter.read(cx).text(), "");
    });
}

fn long_schema(change_at: usize) -> SchemaVersion {
    let lines: Vec<String> = (0..60)
        .map(|i| {
            format!(
                "    \"field{i}\": \"{}\"",
                if i == change_at { "CHANGED" } else { "same" }
            )
        })
        .collect();
    SchemaVersion {
        version: 2,
        id: 2,
        format: "json".into(),
        schema: format!("{{\n{}\n}}", lines.join(",\n")),
        ..Default::default()
    }
}

#[test]
fn diff_shows_hunks_with_context_and_jumps_between_changes() {
    let mut a = long_schema(99);
    a.version = 1;
    // Two changes far apart: lines 5 and 50.
    let mut b = long_schema(5);
    b.schema = b
        .schema
        .replace("\"field50\": \"same\"", "\"field50\": \"ALSO\"");
    let mut st = schemas::SubjectState::new("s".into(), None);
    st.mode = schemas::SchemaMode::Unified;
    st.apply(SubjectDetail {
        versions: vec![a, b],
        ..Default::default()
    });
    // Hunks: far fewer rows than the 60+ line schema, with "unchanged lines" separators.
    assert!(st.unified.len() < 40, "{} rows", st.unified.len());
    assert!(
        st.unified
            .iter()
            .any(|c| c.fold && c.text.contains("unchanged")),
        "gaps are folded"
    );
    assert_eq!(st.change_starts.len(), 2, "two change blocks");
    // Context lines surround each change.
    let first = st.change_starts[0];
    assert!(st.unified[first.saturating_sub(1)].tag == similar::ChangeTag::Equal);
    // n / p wrap around.
    st.goto_change(1);
    assert_eq!(st.cur_change, 1);
    st.goto_change(1);
    assert_eq!(st.cur_change, 0);
    st.goto_change(-1);
    assert_eq!(st.cur_change, 1);
    // Everything on request.
    st.diff_full = true;
    st.apply_diff_view();
    assert!(st.unified.len() > 60 && st.unified.iter().all(|c| !c.fold));
    assert_eq!(st.change_starts.len(), 2);
}

#[gpui::test]
fn enter_arms_a_reset_and_the_button_applies(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    open_detail(&mut rig, cx, "g-0001", offsets("orders", 3, false));
    rig.drain();
    rig.view.update_in(cx, |app, w, cx| {
        app.open_reset_dialog(w, cx);
        let c = app.cluster;
        let plan = PlanView {
            id: 5,
            group: "g-0001".into(),
            to: "earliest".into(),
            state: Some("Empty".into()),
            rows: vec![PlanRow {
                topic: "orders".into(),
                partition: 0,
                current: Some(100),
                new: 0,
                delta: Some(-100),
                log_start: 0,
                end: 200,
                clamped: false,
            }],
        };
        app.handle(
            Msg::Plan {
                cluster: c,
                group: "g-0001".into(),
                req: reset_req(app),
                result: Ok(plan),
            },
            cx,
        );
        // First Enter only arms it: nothing is sent.
        app.dialog_confirm(w, cx, false);
    });
    assert!(
        rig.drain().iter().all(|c| !c.contains("ApplyReset")),
        "Enter alone does not rewrite offsets"
    );
    rig.view.update_in(cx, |app, w, cx| {
        // Second Enter confirms.
        app.dialog_confirm(w, cx, false);
    });
    assert!(
        rig.drain().iter().any(|c| c.contains("ApplyReset")),
        "second Enter applies"
    );
    // An explicit click on Apply applies at once.
    let (mut rig2, cx2) = (rig, cx);
    rig2.view.update_in(cx2, |app, w, cx| {
        let c = app.cluster;
        app.group_detail.as_mut().unwrap().dialog = None;
        app.open_reset_dialog(w, cx);
        let plan = PlanView {
            id: 6,
            group: "g-0001".into(),
            to: "earliest".into(),
            state: None,
            rows: vec![PlanRow {
                topic: "orders".into(),
                partition: 0,
                current: None,
                new: 0,
                delta: None,
                log_start: 0,
                end: 5,
                clamped: false,
            }],
        };
        app.handle(
            Msg::Plan {
                cluster: c,
                group: "g-0001".into(),
                req: reset_req(app),
                result: Ok(plan),
            },
            cx,
        );
        app.dialog_confirm(w, cx, true);
    });
    assert!(
        rig2.drain()
            .iter()
            .any(|c| c.contains("ApplyReset(") && c.contains('6'))
    );
}
