//! View-logic tests on gpui's headless TestAppContext: messages are fed to the
//! app the way the backend would, the commands it sends back are inspected.

use gpui::TestAppContext;
use tokio::sync::mpsc;

use super::groups::Dialog;
use super::*;
use crate::source::Backend;
use crate::store::{Batch, Chip};

struct Rig {
    view: Entity<KafApp>,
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
    }
}

fn setup<'a>(cx: &'a mut TestAppContext, cluster: &str) -> (Rig, &'a mut gpui::VisualTestContext) {
    cx.update(|cx| {
        cx.set_global(Theme::dark());
        crate::input::bind_keys(cx);
        bind_keys(cx);
    });
    let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
    let (_msg_tx, msg_rx) = mpsc::channel(8);
    let backend = Backend {
        config_label: "test".into(),
        clusters: vec![entry("prod", true), entry("dev", false)],
        tx: cmd_tx,
        rx: msg_rx,
    };
    let initial = Initial {
        cluster: Some(cluster.into()),
        theme: Some(Mode::Dark),
        ..Default::default()
    };
    let (view, vcx) = cx.add_window_view(|window, cx| {
        KafApp::new(
            backend,
            true,
            Bench::None,
            Instant::now(),
            initial,
            window,
            cx,
        )
    });
    (Rig { view, cmds: cmd_rx }, vcx)
}

impl Rig {
    fn drain(&mut self) -> Vec<String> {
        let mut out = Vec::new();
        while let Ok(c) = self.cmds.try_recv() {
            out.push(format!("{c:?}"));
        }
        out
    }

    fn drain_raw(&mut self) -> Vec<Cmd> {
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
        focus,
        topic,
        partitions,
        ..
    }) = sent.into_iter().find(|c| matches!(c, Cmd::Open { .. }))
    else {
        panic!("open sent")
    };
    assert_eq!(topic, "orders");
    assert_eq!(partitions, 4);
    assert_eq!(focus, Some((3, 103)));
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
            focus: Some((0, 500)),
            ..
        }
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

#[gpui::test]
fn schemas_list_filters_by_format_and_opens_subject_diff(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    rig.view.update_in(cx, |app, w, cx| {
        let c = app.cluster;
        app.show_schemas(w, cx);
        app.handle(
            Msg::Subjects {
                cluster: c,
                context: None,
                result: Ok(subjects(50)),
            },
            cx,
        );
        assert_eq!(app.schemas.view.len(), 50);
        let gen_ = app.schemas.enrich_gen;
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
                context: None,
                result: Err(f.clone()),
            },
            cx,
        );
        assert_eq!(app.schemas.error.as_ref().unwrap().kind, FailureKind::Auth);
        assert!(app.schemas.snapshot.is_none());
        // A later success clears it.
        app.handle(
            Msg::Subjects {
                cluster: c,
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
            .any(|c| matches!(c, Cmd::SubjectDetail(1,n,false,Some(2)) if n==":.ctx:key"))
    );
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
    cx.simulate_keystrokes("tab tab tab tab");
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
            "",
            "",
            "",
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
            .any(|c| matches!(c,Cmd::ListSubjects(1,Some(s)) if s==".billing"))
    );
    cx.simulate_keystrokes("escape");
    cx.simulate_keystrokes("escape");
    rig.view
        .update_in(cx, |app, _, _| assert!(app.registry_dialog.is_none()));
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
