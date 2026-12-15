//! Drive the real dropdowns, inputs and session hand-off without a broker.

use super::*;

fn open(cx: &mut TestAppContext, count: i32) -> (Rig, &mut gpui::VisualTestContext) {
    let (mut rig, cx) = setup(cx, "dev");
    rig.drain_raw(); // Startup probes.
    rig.view.update_in(cx, |app, _, cx| {
        app.synthetic = false;
        app.open_topic_at("orders", count, None, cx);
    });
    cx.run_until_parked();
    let (session, query) = opened(&mut rig);
    assert_eq!(session, 1);
    assert_eq!(query, MessageQuery::from(StartOffset::Tail(100))); // audit C6
    (rig, cx)
}

fn opened(rig: &mut Rig) -> (u64, MessageQuery) {
    let [Cmd::SetLive(live), Cmd::Open { session, query, .. }]: [Cmd; 2] =
        rig.drain_raw().try_into().unwrap()
    else {
        panic!("expected a new record stream")
    };
    assert_eq!(
        live,
        matches!(query.start, StartOffset::Tail(_) | StartOffset::Latest)
    );
    (session, query)
}

#[gpui::test]
fn seek_preserves_search_and_ignores_old_batches(cx: &mut TestAppContext) {
    let (mut rig, cx) = open(cx, 4);
    let batch = || {
        let mut b = Batch::with_capacity(3, 32);
        b.push(0, 1, 42, None, Some(b"{}"), None);
        b.push(1, 1, 43, Some(b"Needle"), None, None);
        b.push(2, 1, 44, None, Some(b"needle"), None);
        b
    };
    rig.view.update_in(cx, |app, _, cx| {
        app.handle(
            Msg::Records {
                session: 1,
                batch: batch(),
            },
            cx,
        );
        app.handle(Msg::Loaded { session: 1 }, cx);
        let m = app.msgs.as_ref().unwrap();
        assert!(m.live && m.follow);
        assert_eq!(m.sel, Some(2));
    });
    cx.simulate_keystrokes("/");
    cx.simulate_input("needle");
    cx.simulate_keystrokes("escape q enter down enter tab");
    // Multi-select partition 1 and 3. Esc closes only the dropdown.
    cx.simulate_keystrokes("enter down down enter down down enter escape tab");
    cx.simulate_input("-1");
    cx.simulate_keystrokes("enter");
    assert!(rig.drain_raw().is_empty());
    rig.view.read_with(cx, |app, _| {
        assert!(app.query_dialog.is_some());
        assert_eq!(app.msgs.as_ref().unwrap().store.len(), 3);
    });
    cx.simulate_keystrokes("backspace backspace");
    cx.simulate_input("42");
    cx.simulate_keystrokes("enter");
    let (session, query) = opened(&mut rig);
    assert_eq!(session, 2);
    assert_eq!(query.start, StartOffset::Offset(42));
    assert_eq!(query.partitions, Some(vec![1, 3]));
    rig.view.update_in(cx, |app, _, cx| {
        assert!(app.query_dialog.is_none());
        app.handle(
            Msg::Records {
                session: 1,
                batch: batch(),
            },
            cx,
        );
        app.handle(
            Msg::Stopped {
                session: 1,
                reason: StopReason::Ended,
            },
            cx,
        );
        let m = app.msgs.as_ref().unwrap();
        assert!(!m.loaded && !m.live && m.can_tail());
        assert_eq!(m.store.len(), 0);
        app.handle(
            Msg::Records {
                session,
                batch: batch(),
            },
            cx,
        );
        app.handle(Msg::Loaded { session }, cx);
        cx.notify();
    });
    cx.run_until_parked();
    rig.view.read_with(cx, |app, cx| {
        let m = app.msgs.as_ref().unwrap();
        assert_eq!(app.msg_filter.read(cx).text(), "needle");
        assert_eq!(m.filter.matches, [1, 2]);
        assert_eq!(m.sel, Some(1));
        assert_eq!(m.detail.as_ref().unwrap().ix, 1);
    });
    cx.simulate_keystrokes("q escape");
    assert!(rig.drain_raw().is_empty());
    cx.simulate_keystrokes("r");
    assert_eq!(opened(&mut rig), (3, query));
}

#[gpui::test]
fn time_range_validates_then_reads_a_snapshot(cx: &mut TestAppContext) {
    let (mut rig, cx) = open(cx, 500);
    cx.simulate_keystrokes("q enter down down enter tab");
    cx.simulate_input("7, 500");
    cx.simulate_keystrokes("tab");
    cx.simulate_input("2026-01-01T00:00:00Z");
    cx.simulate_keystrokes("tab");
    cx.simulate_input("1767225600000");
    cx.dispatch_action(Submit);
    assert!(rig.drain_raw().is_empty(), "empty interval");
    cx.simulate_keystrokes("backspace 1 enter");
    assert!(rig.drain_raw().is_empty(), "invalid partition");
    cx.simulate_keystrokes("shift-tab shift-tab");
    cx.simulate_keystrokes(crate::platform_key("secondary-a"));
    cx.simulate_input("7, 499, 7");
    cx.dispatch_action(Submit);
    let (session, query) = opened(&mut rig);
    assert_eq!(query.start, StartOffset::Timestamp(1_767_225_600_000));
    assert_eq!(query.until, Some(1_767_225_600_001));
    assert_eq!(query.partitions, Some(vec![7, 499]));
    cx.simulate_keystrokes("f");
    assert!(rig.drain_raw().is_empty(), "a snapshot cannot follow");
    rig.view.update_in(cx, |app, _, cx| {
        app.handle(
            Msg::Stopped {
                session,
                reason: StopReason::Ended,
            },
            cx,
        );
        let m = app.msgs.as_ref().unwrap();
        assert!(m.loaded && !m.can_tail() && m.tail_notice().is_none());
    });
    cx.simulate_keystrokes("q");
    cx.dispatch_action(Submit);
    assert_eq!(opened(&mut rig), (session + 1, query));
}

#[gpui::test]
fn relative_time_and_reset_are_drafts_until_applied(cx: &mut TestAppContext) {
    let (mut rig, cx) = open(cx, 2);
    cx.simulate_keystrokes("q enter down down enter tab tab");
    cx.simulate_input("1969-12-31T23:59:59.999Z");
    cx.dispatch_action(Submit);
    assert!(
        rig.drain_raw().is_empty(),
        "pre-epoch timestamps can act as Kafka selectors"
    );
    cx.simulate_keystrokes(crate::platform_key("secondary-a"));
    cx.simulate_input("-15m");
    let now = kaf_core::time::now_ms();
    cx.simulate_keystrokes("enter");
    let (_, query) = opened(&mut rig);
    let StartOffset::Timestamp(start) = query.start else {
        panic!("expected a time")
    };
    assert!((now..=kaf_core::time::now_ms()).contains(&(start + 900_000)));
    assert_eq!(query.until, None);
    rig.view.update_in(cx, |app, w, cx| {
        assert!(app.msgs.as_ref().unwrap().can_tail());
        app.open_query(true, w, cx);
    });
    cx.run_until_parked();
    assert!(rig.drain_raw().is_empty());
    cx.dispatch_action(Submit);
    assert_eq!(
        opened(&mut rig).1,
        MessageQuery::from(StartOffset::Tail(100))
    );
}

#[gpui::test]
fn recent_count_and_live_only(cx: &mut TestAppContext) {
    let (mut rig, cx) = open(cx, 2);
    cx.simulate_keystrokes("q tab tab");
    cx.simulate_keystrokes(crate::platform_key("secondary-a"));
    cx.simulate_input("0");
    cx.simulate_keystrokes("enter");
    assert!(rig.drain_raw().is_empty());
    cx.simulate_keystrokes("backspace 5 enter");
    assert_eq!(opened(&mut rig).1.start, StartOffset::Tail(5));
    cx.simulate_keystrokes("q enter up enter");
    cx.dispatch_action(Submit);
    assert_eq!(opened(&mut rig).1.start, StartOffset::Latest);
    cx.simulate_keystrokes("q enter up enter");
    cx.dispatch_action(Submit);
    assert_eq!(opened(&mut rig).1.start, StartOffset::Earliest);
}
