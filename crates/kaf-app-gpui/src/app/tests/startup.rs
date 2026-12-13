//! Startup navigation and unattended benchmarks on the headless app: targets
//! belong to the cluster the app started on, and a benchmark that cannot start
//! fails instead of idling.

use super::*;

/// The process exit status the desktop launcher would return.
fn failed(cx: &App) -> bool {
    cx.has_global::<crate::DesktopExit>()
        && cx.global::<crate::DesktopExit>().code() != std::process::ExitCode::SUCCESS
}

fn ok() -> Status {
    Status::Ok {
        brokers: 1,
        latency_ms: 1,
    }
}

fn topic(name: &str) -> TopicRow {
    TopicRow {
        name: name.into(),
        partitions: 1,
        replicas: 1,
        records: None,
        rate: None,
        spark: [0; 12],
    }
}

fn topics(cluster: usize, names: &[&str]) -> Msg {
    Msg::Topics {
        cluster,
        result: Ok(names.iter().map(|n| topic(n)).collect()),
        elapsed: Duration::ZERO,
    }
}

fn started_on_dev(over: impl FnOnce(&mut Initial)) -> Initial {
    let mut i = Initial {
        cluster: Some("dev".into()),
        ..Default::default()
    };
    over(&mut i);
    i
}

#[gpui::test]
fn switching_before_the_probe_drops_group_subject_and_dialog(cx: &mut TestAppContext) {
    let initial = started_on_dev(|i| {
        i.group = Some("g".into());
        i.subject = Some(("orders-value".into(), Some(2)));
        i.dialog = Some("reset".into());
        i.reset_to = Some("earliest".into());
        i.diff = Some("split".into());
    });
    let (mut rig, cx) = setup_with(cx, initial, Bench::None);
    rig.view.update_in(cx, |app, w, cx| {
        // The user picks prod while dev's probe is still pending.
        app.select_cluster(0, w, cx);
        app.handle(
            Msg::Status {
                cluster: 0,
                status: ok(),
            },
            cx,
        );
        assert!(app.pending.is_empty(), "nothing queued on the new cluster");
        app.drain_pending(w, cx);
        assert!(app.group_detail.is_none() && app.subject.is_none());
        assert!(app.view == View::Topics);
        assert!(app.initial.dialog.is_none() && app.initial.diff.is_none());
        assert!(app.initial.reset_to.is_none());
    });
    let cmds = rig.drain();
    assert!(
        cmds.iter()
            .all(|c| c.starts_with("ListTopics") || c.starts_with("Probe")),
        "no group or subject read is requested: {cmds:?}"
    );
}

#[gpui::test]
fn queued_startup_navigation_is_cancelled_by_a_switch(cx: &mut TestAppContext) {
    let initial = started_on_dev(|i| i.group = Some("g".into()));
    let (_rig, cx) = setup_with(cx, initial, Bench::None);
    _rig.view.update_in(cx, |app, w, cx| {
        app.handle(
            Msg::Status {
                cluster: 1,
                status: ok(),
            },
            cx,
        );
        assert_eq!(app.pending.len(), 1, "queued for the starting cluster");
        app.select_cluster(0, w, cx);
        assert!(app.pending.is_empty());
        app.drain_pending(w, cx);
        assert!(app.group_detail.is_none());
    });
}

#[gpui::test]
fn startup_navigation_applies_once_on_the_starting_cluster(cx: &mut TestAppContext) {
    let initial = started_on_dev(|i| i.group = Some("g".into()));
    let (_rig, cx) = setup_with(cx, initial, Bench::None);
    _rig.view.update_in(cx, |app, _, cx| {
        let st = Status::Err("down".into());
        app.handle(
            Msg::Status {
                cluster: 1,
                status: st,
            },
            cx,
        );
        app.handle(
            Msg::Status {
                cluster: 1,
                status: ok(),
            },
            cx,
        );
        assert_eq!(app.pending.len(), 1, "a second status does not requeue");
    });
}

#[gpui::test]
fn open_target_opens_on_the_starting_cluster(cx: &mut TestAppContext) {
    let initial = started_on_dev(|i| i.topic = Some("orders".into()));
    let (_rig, cx) = setup_with(cx, initial, Bench::None);
    _rig.view.update_in(cx, |app, _, cx| {
        app.handle(topics(1, &["a", "orders"]), cx);
        assert_eq!(
            app.msgs.as_ref().map(|m| m.topic.name.as_str()),
            Some("orders")
        );
    });
}

#[gpui::test]
fn open_target_does_not_follow_a_cluster_switch(cx: &mut TestAppContext) {
    let initial = started_on_dev(|i| i.topic = Some("orders".into()));
    let (mut rig, cx) = setup_with(cx, initial, Bench::None);
    rig.view.update_in(cx, |app, w, cx| {
        app.select_cluster(0, w, cx);
        // The old cluster's reply is ignored, the new cluster's must not open it.
        app.handle(topics(1, &["orders"]), cx);
        app.handle(topics(0, &["orders"]), cx);
        assert!(app.msgs.is_none() && app.view == View::Topics);
        assert!(app.toast.is_none());
    });
    assert!(rig.drain().iter().all(|c| !c.starts_with("Open")));
}

#[gpui::test]
fn failed_topic_list_keeps_the_open_target_for_a_retry(cx: &mut TestAppContext) {
    let initial = started_on_dev(|i| i.topic = Some("orders".into()));
    let (_rig, cx) = setup_with(cx, initial, Bench::None);
    _rig.view.update_in(cx, |app, _, cx| {
        app.handle(
            Msg::Topics {
                cluster: 1,
                result: Err("boom".into()),
                elapsed: Duration::ZERO,
            },
            cx,
        );
        assert!(app.msgs.is_none() && !failed(cx));
        assert_eq!(app.auto_open.as_deref(), Some("orders"));
        app.handle(topics(1, &["orders"]), cx);
        assert!(app.msgs.is_some());
    });
}

#[gpui::test]
fn benchmark_fails_on_a_missing_topic(cx: &mut TestAppContext) {
    let initial = started_on_dev(|i| i.topic = Some("missing".into()));
    let (_rig, cx) = setup_with(cx, initial, Bench::Startup);
    _rig.view.update_in(cx, |app, _, cx| {
        app.handle(topics(1, &["orders"]), cx);
        assert!(app.msgs.is_none());
        assert!(failed(cx));
    });
}

#[gpui::test]
fn implicit_benchmark_target_fails_without_orders(cx: &mut TestAppContext) {
    let (_rig, cx) = setup_with(cx, started_on_dev(|_| {}), Bench::Startup);
    _rig.view.update_in(cx, |app, _, cx| {
        assert_eq!(app.auto_open.as_deref(), Some("orders"));
        app.handle(topics(1, &["other"]), cx);
        assert!(failed(cx));
    });
}

#[gpui::test]
fn benchmark_fails_on_a_failed_topic_list_or_dead_cluster(cx: &mut TestAppContext) {
    let initial = started_on_dev(|i| i.topic = Some("orders".into()));
    let (_rig, cx) = setup_with(cx, initial.clone(), Bench::Startup);
    _rig.view.update_in(cx, |app, _, cx| {
        app.handle(
            Msg::Topics {
                cluster: 1,
                result: Err("boom".into()),
                elapsed: Duration::ZERO,
            },
            cx,
        );
        assert!(failed(cx));
    });
    let (_rig, cx) = setup_with(cx, initial, Bench::Startup);
    cx.update(|_, cx| cx.set_global(crate::DesktopExit::default()));
    _rig.view.update_in(cx, |app, _, cx| {
        app.handle(
            Msg::Status {
                cluster: 1,
                status: Status::Err("refused".into()),
            },
            cx,
        );
        assert!(failed(cx));
    });
}

#[gpui::test]
fn interactive_launch_never_records_a_startup_failure(cx: &mut TestAppContext) {
    let initial = started_on_dev(|i| i.topic = Some("missing".into()));
    let (_rig, cx) = setup_with(cx, initial, Bench::None);
    _rig.view.update_in(cx, |app, _, cx| {
        app.handle(
            Msg::Status {
                cluster: 1,
                status: Status::Err("refused".into()),
            },
            cx,
        );
        app.handle(topics(1, &["orders"]), cx);
        assert!(!failed(cx));
    });
}

fn stream_open(app: &mut KafApp, cx: &mut Context<KafApp>) -> u64 {
    app.handle(topics(1, &["orders"]), cx);
    app.msgs.as_ref().expect("opened").session
}

#[gpui::test]
fn benchmark_fails_when_the_stream_errors_before_loading(cx: &mut TestAppContext) {
    let initial = started_on_dev(|i| i.topic = Some("orders".into()));
    let (_rig, cx) = setup_with(cx, initial, Bench::Startup);
    cx.update(|_, cx| cx.set_global(crate::DesktopExit::default()));
    _rig.view.update_in(cx, |app, _, cx| {
        let session = stream_open(app, cx);
        // Negative controls: a stale session and a Loaded stream do not fail it.
        app.handle(
            Msg::StreamError {
                session: session + 99,
                error: "stale".into(),
            },
            cx,
        );
        assert!(!failed(cx));
        app.handle(
            Msg::StreamError {
                session,
                error: "boom".into(),
            },
            cx,
        );
        assert!(failed(cx));
    });
}

#[gpui::test]
fn stream_error_after_loading_does_not_fail_a_running_benchmark(cx: &mut TestAppContext) {
    let initial = started_on_dev(|i| i.topic = Some("orders".into()));
    let (_rig, cx) = setup_with(cx, initial, Bench::Tail);
    cx.update(|_, cx| cx.set_global(crate::DesktopExit::default()));
    _rig.view.update_in(cx, |app, _, cx| {
        let session = stream_open(app, cx);
        app.handle(Msg::Loaded { session }, cx);
        app.handle(
            Msg::StreamError {
                session,
                error: "late".into(),
            },
            cx,
        );
        assert!(!failed(cx));
    });
}

#[gpui::test]
fn benchmark_fails_when_the_stream_stops_before_loading(cx: &mut TestAppContext) {
    for reason in [
        crate::source::StopReason::Ended,
        crate::source::StopReason::Limit {
            records: 1,
            bytes: 64,
        },
    ] {
        let initial = started_on_dev(|i| i.topic = Some("orders".into()));
        let (_rig, cx) = setup_with(cx, initial, Bench::Startup);
        cx.update(|_, cx| cx.set_global(crate::DesktopExit::default()));
        _rig.view.update_in(cx, |app, _, cx| {
            let session = stream_open(app, cx);
            app.handle(
                Msg::Stopped {
                    session: session + 1,
                    reason,
                },
                cx,
            );
            assert!(!failed(cx), "stale session");
            app.handle(Msg::Stopped { session, reason }, cx);
            assert!(failed(cx), "{reason:?}");
        });
    }
}

#[gpui::test]
fn scroll_benchmark_fails_on_schema_and_group_list_errors(cx: &mut TestAppContext) {
    for view in ["schemas", "groups"] {
        let initial = started_on_dev(|i| i.view = Some(view.into()));
        let (_rig, cx) = setup_with(cx, initial, Bench::Scroll);
        cx.update(|_, cx| cx.set_global(crate::DesktopExit::default()));
        _rig.view.update_in(cx, |app, w, cx| {
            app.handle(
                Msg::Status {
                    cluster: 1,
                    status: ok(),
                },
                cx,
            );
            app.drain_pending(w, cx);
            assert!(!failed(cx), "{view}: still loading is not a failure");
            if view == "groups" {
                app.handle(
                    Msg::Groups {
                        cluster: 1,
                        result: Err("denied".into()),
                    },
                    cx,
                );
            } else {
                let req = app.schemas.req;
                let ctx = app.schemas.context.clone();
                app.handle(
                    Msg::Subjects {
                        cluster: 1,
                        req,
                        context: ctx,
                        result: Err(Failure::error("registry down", Vec::new())),
                    },
                    cx,
                );
            }
            app.drain_pending(w, cx);
            assert!(failed(cx), "{view}");
        });
    }
}

#[gpui::test]
fn benchmark_times_out_when_its_data_never_completes(cx: &mut TestAppContext) {
    let initial = started_on_dev(|i| i.view = Some("schemas".into()));
    let (_rig, cx) = setup_with(cx, initial, Bench::Scroll);
    cx.update(|_, cx| cx.set_global(crate::DesktopExit::default()));
    // No worker replies and no new animation frames to poll a deadline.
    cx.run_until_parked();
    cx.executor()
        .advance_clock(BENCH_START_TIMEOUT - Duration::from_secs(1));
    cx.run_until_parked();
    cx.update(|_, cx| assert!(!failed(cx), "within the deadline"));
    cx.executor().advance_clock(Duration::from_secs(2));
    cx.run_until_parked();
    cx.update(|_, cx| assert!(failed(cx)));
}

#[gpui::test]
fn startup_view_follows_neither_a_switch_nor_a_reconnect(cx: &mut TestAppContext) {
    for view in ["groups", "schemas"] {
        // Switch before the probe completes: nothing is queued on the new cluster.
        let initial = started_on_dev(|i| i.view = Some(view.into()));
        let (mut rig, cx) = setup_with(cx, initial.clone(), Bench::None);
        rig.view.update_in(cx, |app, w, cx| {
            app.select_cluster(0, w, cx);
            app.handle(
                Msg::Status {
                    cluster: 0,
                    status: ok(),
                },
                cx,
            );
            assert!(app.pending.is_empty(), "{view}");
            app.drain_pending(w, cx);
            assert!(app.view == View::Topics, "{view}");
        });
        assert!(
            rig.drain()
                .iter()
                .all(|c| c.starts_with("ListTopics") || c.starts_with("Probe")),
            "{view}"
        );
        // Error then reconnect on the starting cluster: one navigation only.
        let (_rig, cx) = setup_with(cx, initial, Bench::None);
        _rig.view.update_in(cx, |app, w, cx| {
            let down = Status::Err("down".into());
            app.handle(
                Msg::Status {
                    cluster: 1,
                    status: down,
                },
                cx,
            );
            app.handle(
                Msg::Status {
                    cluster: 1,
                    status: ok(),
                },
                cx,
            );
            assert_eq!(app.pending.len(), 1, "{view}");
            app.drain_pending(w, cx);
            app.select_cluster(1, w, cx);
            app.handle(
                Msg::Status {
                    cluster: 1,
                    status: ok(),
                },
                cx,
            );
            assert!(app.pending.is_empty(), "{view}: not replayed");
        });
    }
}

#[gpui::test]
fn group_detail_failures_fail_a_scroll_benchmark_at_once(cx: &mut TestAppContext) {
    for (error, why) in [
        ("not authorized", "denied"),
        ("group g no longer exists", "gone"),
    ] {
        let initial = started_on_dev(|i| i.group = Some("g".into()));
        let (_rig, cx) = setup_with(cx, initial, Bench::Scroll);
        cx.update(|_, cx| cx.set_global(crate::DesktopExit::default()));
        _rig.view.update_in(cx, |app, w, cx| {
            app.handle(
                Msg::Status {
                    cluster: 1,
                    status: ok(),
                },
                cx,
            );
            app.drain_pending(w, cx);
            assert!(app.view == View::GroupDetail, "{why}");
            // Negative controls: still loading, and another group's answer.
            assert!(!failed(cx), "{why}: loading is not a failure");
            app.handle(
                Msg::GroupDetail {
                    cluster: 1,
                    name: "other".into(),
                    result: Err(error.into()),
                },
                cx,
            );
            app.drain_pending(w, cx);
            assert!(!failed(cx), "{why}: unrelated group");
            app.handle(
                Msg::GroupDetail {
                    cluster: 1,
                    name: "g".into(),
                    result: Err(error.into()),
                },
                cx,
            );
            app.drain_pending(w, cx);
            // No clock advance: the cause is reported immediately.
            assert!(failed(cx), "{why}");
        });
    }
}

#[gpui::test]
fn normal_completion_keeps_a_running_benchmark_successful(cx: &mut TestAppContext) {
    for (bench, name) in [(Bench::Scroll, "scroll"), (Bench::Tail, "tail")] {
        for reason in [
            crate::source::StopReason::Ended,
            crate::source::StopReason::Limit {
                records: 1,
                bytes: 64,
            },
        ] {
            let initial = started_on_dev(|i| i.topic = Some("orders".into()));
            let (_rig, cx) = setup_with(cx, initial, bench);
            cx.update(|_, cx| cx.set_global(crate::DesktopExit::default()));
            _rig.view.update_in(cx, |app, _, cx| {
                let session = stream_open(app, cx);
                app.handle(Msg::Loaded { session }, cx);
                assert!(app.bench_started.is_some(), "{name} started");
                app.handle(Msg::Stopped { session, reason }, cx);
                assert!(!failed(cx), "{name} {reason:?}");
            });
            // The startup watchdog no longer applies once the run started.
            cx.run_until_parked();
            cx.executor()
                .advance_clock(BENCH_START_TIMEOUT + Duration::from_secs(1));
            cx.run_until_parked();
            cx.update(|_, cx| assert!(!failed(cx), "{name} {reason:?} after the deadline"));
        }
    }
}
