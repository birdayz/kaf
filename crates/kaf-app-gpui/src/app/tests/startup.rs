//! Startup navigation and unattended benchmarks on the headless app: targets
//! belong to the cluster the app started on, and a benchmark that cannot start
//! fails instead of idling.

use super::*;

fn setup_with(
    cx: &mut TestAppContext,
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
        clusters: vec![entry("prod", true), entry("dev", false)],
        tx: cmd_tx,
        rx: msg_rx,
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
