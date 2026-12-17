//! The Read bar and the filter chips, driven through the real popovers and
//! inputs without a broker.

use super::*;
use crate::source::{ReadRange, ReadSpec, Start, Stop};
use kaf_core::client::{Bytes, Header};

fn open(cx: &mut TestAppContext, count: i32) -> (Rig, &mut gpui::VisualTestContext) {
    let (mut rig, cx) = setup(cx, "dev");
    rig.drain_raw(); // Startup probes.
    rig.view.update_in(cx, |app, _, cx| {
        app.synthetic = false;
        app.open_topic_at("orders", count, None, cx);
    });
    cx.run_until_parked();
    let (session, read) = opened(&mut rig);
    assert_eq!(session, 1);
    assert_eq!(read, ReadSpec::from(Start::Tail(100))); // audit C6
    (rig, cx)
}

fn opened(rig: &mut Rig) -> (u64, ReadSpec) {
    let [Cmd::SetLive(live), Cmd::Open { session, read, .. }]: [Cmd; 2] =
        rig.drain_raw().try_into().unwrap()
    else {
        panic!("expected a new record stream")
    };
    assert_eq!(live, read.starts_live());
    (session, read)
}

fn batch() -> Batch {
    let mut b = Batch::with_capacity(3, 32);
    let h =
        |v: &'static [u8]| Some(vec![Header::new("source", Some(Bytes::from_static(v)))].into());
    b.push(0, 1, 42, None, Some(b"{}"), h(b"checkout"));
    b.push(1, 1, 43, Some(b"Needle"), None, None);
    b.push(2, 1, 44, None, Some(b"needle express"), h(b"backoffice"));
    b
}

fn terms(app: &KafApp) -> Vec<String> {
    app.msg_terms.iter().map(|t| t.text.clone()).collect()
}

#[gpui::test]
fn filter_terms_become_chips_and_survive_a_new_read(cx: &mut TestAppContext) {
    let (mut rig, cx) = open(cx, 4);
    rig.view.update_in(cx, |app, _, cx| {
        app.handle(
            Msg::Records {
                session: 1,
                batch: batch(),
            },
            cx,
        );
        app.handle(Msg::Loaded { session: 1 }, cx);
    });
    cx.simulate_keystrokes("/");
    cx.simulate_input("needle");
    cx.run_until_parked();
    rig.view.read_with(cx, |app, _| {
        assert!(app.msg_terms.is_empty(), "typing filters without a chip");
        assert_eq!(app.msgs.as_ref().unwrap().filter.matches, [1, 2]);
    });
    cx.simulate_keystrokes("enter");
    cx.simulate_input("h:source=checkout");
    cx.simulate_keystrokes("enter");
    cx.simulate_input("v~(");
    cx.simulate_keystrokes("enter");
    cx.run_until_parked();
    rig.view.read_with(cx, |app, cx| {
        assert_eq!(terms(app), ["needle", "h:source=checkout"]);
        assert!(app.msgs.as_ref().unwrap().filter.matches.is_empty());
        assert_eq!(
            app.msg_filter.read(cx).text(),
            "v~(",
            "a bad term stays to fix"
        );
        assert!(app.msg_filter_error.as_deref().unwrap().contains("v~("));
    });
    // Fixing it clears the error; backspace on an empty box removes the last chip.
    cx.simulate_keystrokes(crate::platform_key("secondary-a"));
    cx.simulate_keystrokes("backspace");
    cx.simulate_keystrokes("backspace");
    cx.run_until_parked();
    rig.view.read_with(cx, |app, cx| {
        assert_eq!(terms(app), ["needle"]);
        assert!(app.msg_filter_error.is_none());
        assert_eq!(app.msg_filter.read(cx).text(), "");
        assert_eq!(app.msgs.as_ref().unwrap().filter.matches, [1, 2]);
    });
    cx.simulate_input("-v:express");
    cx.simulate_keystrokes("enter escape");
    // A new read keeps the chips and ignores batches of the old session.
    cx.simulate_keystrokes("q down down enter");
    let (session, read) = opened(&mut rig);
    assert_eq!(session, 2);
    assert_eq!(read.start, Start::Offset(0));
    rig.view.update_in(cx, |app, _, cx| {
        assert!(app.read_pop.is_none());
        app.handle(
            Msg::Records {
                session: 1,
                batch: batch(),
            },
            cx,
        );
        assert_eq!(app.msgs.as_ref().unwrap().store.len(), 0);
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
    rig.view.read_with(cx, |app, _| {
        assert_eq!(terms(app), ["needle", "-v:express"]);
        assert_eq!(app.msgs.as_ref().unwrap().filter.matches, [1]);
    });
    // Esc on the list clears every term, then leaves the topic.
    cx.simulate_keystrokes("escape");
    rig.view.read_with(cx, |app, _| {
        assert!(app.msg_terms.is_empty());
        assert!(app.msgs.as_ref().unwrap().filter.matches.is_empty());
        assert!(app.view == View::Messages);
    });
}

#[gpui::test]
fn partitions_pill_selects_and_maps_keys(cx: &mut TestAppContext) {
    let (mut rig, cx) = open(cx, 4);
    rig.view.update_in(cx, |app, w, cx| {
        app.open_read(crate::app::read::Kind::Partitions, w, cx)
    });
    cx.run_until_parked();
    // Unselect partitions 0 and 2.
    rig.view.update_in(cx, |app, _, cx| {
        app.toggle_partition(Some(0), cx);
        app.toggle_partition(Some(2), cx);
    });
    cx.dispatch_action(Confirm);
    let (_, read) = opened(&mut rig);
    assert_eq!(read.partitions, Some(vec![1, 3]));
    assert_eq!(read.start, Start::Tail(100), "other parts are kept");
    // None selected is refused; All selects every partition (no list).
    rig.view.update_in(cx, |app, w, cx| {
        app.open_read(crate::app::read::Kind::Partitions, w, cx);
        app.toggle_partition(None, cx);
        app.toggle_partition(None, cx);
    });
    cx.dispatch_action(Confirm);
    assert!(rig.drain_raw().is_empty(), "no partition");
    rig.view
        .update_in(cx, |app, _, cx| app.toggle_partition(None, cx));
    cx.dispatch_action(Confirm);
    assert_eq!(opened(&mut rig).1.partitions, None);
    // A key maps to its partition with the java partitioner.
    rig.view.update_in(cx, |app, w, cx| {
        app.open_read(crate::app::read::Kind::Partitions, w, cx)
    });
    cx.simulate_keystrokes("tab");
    cx.simulate_input("order-1");
    let want = "java"
        .parse::<kaf_core::record::partitioner::Strategy>()
        .unwrap()
        .partition_for_key(b"order-1", 4)
        .unwrap();
    rig.view
        .update_in(cx, |app, _, cx| app.only_partition(want, cx));
    cx.dispatch_action(Confirm);
    assert_eq!(opened(&mut rig).1.partitions, Some(vec![want]));
}

#[gpui::test]
fn large_topics_take_partition_ids_as_text(cx: &mut TestAppContext) {
    let (mut rig, cx) = open(cx, 500);
    cx.simulate_keystrokes("q");
    rig.view.update_in(cx, |app, w, cx| {
        app.open_read(crate::app::read::Kind::Partitions, w, cx)
    });
    cx.simulate_input("7, 500");
    cx.dispatch_action(Confirm);
    assert!(rig.drain_raw().is_empty(), "invalid partition");
    cx.simulate_keystrokes("backspace backspace backspace 4 9 9 , space 7");
    cx.dispatch_action(Confirm);
    assert_eq!(opened(&mut rig).1.partitions, Some(vec![7, 499]));
}

#[gpui::test]
fn time_window_validates_then_reads_a_snapshot(cx: &mut TestAppContext) {
    let (mut rig, cx) = open(cx, 2);
    // From: Timestamp.
    cx.simulate_keystrokes("q down");
    cx.simulate_keystrokes(crate::platform_key("secondary-a"));
    cx.simulate_input("1969-12-31T23:59:59.999Z");
    cx.dispatch_action(Submit);
    assert!(
        rig.drain_raw().is_empty(),
        "pre-epoch timestamps can act as Kafka selectors"
    );
    cx.simulate_keystrokes(crate::platform_key("secondary-a"));
    cx.simulate_input("2026-01-01T00:00:00Z");
    cx.simulate_keystrokes("enter");
    let (_, read) = opened(&mut rig);
    assert_eq!(read.start, Start::Timestamp(1_767_225_600_000));
    assert_eq!(read.stop, Stop::Follow);
    // To: Before a time that is not later is refused.
    rig.view.update_in(cx, |app, w, cx| {
        app.open_read(crate::app::read::Kind::Stop, w, cx)
    });
    cx.simulate_keystrokes("down down");
    cx.simulate_keystrokes(crate::platform_key("secondary-a"));
    cx.simulate_input("1767225600000");
    cx.simulate_keystrokes("enter");
    assert!(rig.drain_raw().is_empty(), "empty window");
    cx.simulate_keystrokes("backspace 1 enter");
    let (session, read) = opened(&mut rig);
    assert_eq!(read.stop, Stop::Before(1_767_225_600_001));
    assert_eq!(read.start, Start::Timestamp(1_767_225_600_000));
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
    // R rereads the same window.
    cx.simulate_keystrokes("r");
    assert_eq!(opened(&mut rig), (session + 1, read));
}

#[gpui::test]
fn start_and_stop_modes(cx: &mut TestAppContext) {
    let (mut rig, cx) = open(cx, 2);
    cx.simulate_keystrokes("q");
    cx.simulate_keystrokes(crate::platform_key("secondary-a"));
    cx.simulate_input("0");
    cx.simulate_keystrokes("enter");
    assert!(
        rig.drain_raw().is_empty(),
        "q opened From with its count focused"
    );
    cx.simulate_keystrokes("backspace 5 enter");
    assert_eq!(opened(&mut rig).1.start, Start::Tail(5));
    // Up wraps to End (only new records), then Earliest.
    cx.simulate_keystrokes("q up enter");
    assert_eq!(opened(&mut rig).1.start, Start::Latest);
    cx.simulate_keystrokes("q up enter");
    assert_eq!(opened(&mut rig).1.start, Start::Earliest);
    // A consumer group needs a name.
    cx.simulate_keystrokes("q up");
    cx.simulate_keystrokes("enter");
    assert!(rig.drain_raw().is_empty());
    cx.simulate_input("billing");
    cx.simulate_keystrokes("enter");
    assert_eq!(opened(&mut rig).1.start, Start::Group("billing".into()));
    // Alt-Left/Right move between pills.
    cx.simulate_keystrokes("q alt-right");
    rig.view.read_with(cx, |app, _| {
        assert_eq!(
            app.read_pop.as_ref().unwrap().kind,
            crate::app::read::Kind::Stop
        );
    });
    cx.simulate_keystrokes("alt-right");
    rig.view.read_with(cx, |app, _| {
        assert_eq!(
            app.read_pop.as_ref().unwrap().kind,
            crate::app::read::Kind::Partitions
        );
    });
    cx.simulate_keystrokes("escape");
    // To: N offsets per partition; Esc discards a draft.
    rig.view.update_in(cx, |app, w, cx| {
        app.open_read(crate::app::read::Kind::Stop, w, cx)
    });
    cx.simulate_keystrokes("up");
    cx.simulate_keystrokes(crate::platform_key("secondary-a"));
    cx.simulate_input("50");
    cx.simulate_keystrokes("escape");
    assert!(rig.drain_raw().is_empty());
    rig.view.update_in(cx, |app, w, cx| {
        app.open_read(crate::app::read::Kind::Stop, w, cx)
    });
    cx.simulate_keystrokes("up");
    cx.simulate_keystrokes(crate::platform_key("secondary-a"));
    cx.simulate_input("50");
    cx.simulate_keystrokes("enter");
    let (_, read) = opened(&mut rig);
    assert_eq!(
        (read.start, read.stop),
        (Start::Group("billing".into()), Stop::Count(50))
    );
}

#[gpui::test]
fn ranges_and_progress(cx: &mut TestAppContext) {
    let (rig, cx) = open(cx, 4);
    let session = 1;
    let range = |p, start| ReadRange {
        partition: p,
        low: 0,
        high: 100,
        start,
        end: None,
    };
    rig.view.update_in(cx, |app, _, cx| {
        app.handle(
            Msg::Ranges {
                session: 0,
                ranges: vec![range(0, 0)],
            },
            cx,
        );
        assert!(app.msgs.as_ref().unwrap().ranges.is_empty(), "old session");
        app.handle(
            Msg::Ranges {
                session,
                ranges: vec![range(1, 0), range(3, 50)],
            },
            cx,
        );
        app.handle(
            Msg::Records {
                session,
                batch: batch(),
            },
            cx,
        );
        let m = app.msgs.as_ref().unwrap();
        assert_eq!(m.ranges.len(), 2);
        assert_eq!(m.next.get(&1), Some(&45));
    });
}
