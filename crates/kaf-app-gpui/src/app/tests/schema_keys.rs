//! Exercise the real key bindings, including the no-detail recovery surface.

use super::*;
use kaf_core::schema_admin::ActionKind;
use schemas::SchemaMode;

const SUBJECT: &str = ":.billing:orders";

#[gpui::test]
fn history_key_recovers_deleted_writers_and_opens_their_actions(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    let mut live = schema_versions();
    live.versions.retain(|v| !v.deleted);
    // Fully deleted (40401), empty list, and a missing pin among live siblings.
    for (pin, active) in [
        (Some(2), Err(Failure::error("subject not found", vec![]))),
        (None, Ok(SubjectDetail::default())),
        (Some(2), Ok(live)),
    ] {
        let mut history = schema_versions();
        if pin.is_none() || active.is_err() {
            for version in &mut history.versions {
                version.deleted = true;
            }
        }
        rig.view.update_in(cx, |app, w, cx| {
            app.synthetic = false;
            app.open_subject(SUBJECT, pin, w, cx);
            let req = app.subject.as_ref().unwrap().req;
            app.handle(
                Msg::SubjectDetail {
                    cluster: 1,
                    req,
                    name: SUBJECT.into(),
                    result: active,
                },
                cx,
            );
            let st = app.subject.as_ref().unwrap();
            assert!(st.version().is_none() && !st.show_deleted);
            assert_eq!(st.error.is_some(), pin.is_some());
        });
        cx.run_until_parked();
        rig.drain();
        cx.simulate_keystrokes("h");
        let [Cmd::SubjectDetail(1, req, name, true, want)]: [Cmd; 1] =
            rig.drain_raw().try_into().unwrap()
        else {
            panic!("expected a deleted-inclusive detail read");
        };
        assert_eq!(name, SUBJECT);
        assert_eq!(want, pin);
        let selected = pin.unwrap_or(3);
        rig.view.update_in(cx, |app, _, cx| {
            app.handle(
                Msg::SubjectDetail {
                    cluster: 1,
                    req,
                    name,
                    result: Ok(history),
                },
                cx,
            );
            let st = app.subject.as_ref().unwrap();
            assert!(st.show_deleted && st.error.is_none());
            let writer = st.version().unwrap();
            assert!(writer.deleted);
            assert_eq!(writer.version, selected);
        });
        cx.run_until_parked();
        cx.simulate_keystrokes("a");
        cx.simulate_keystrokes(crate::platform_key("secondary-enter"));
        let [Cmd::SchemaAction(1, req, action)]: [Cmd; 1] = rig.drain_raw().try_into().unwrap()
        else {
            panic!("expected writer lookup");
        };
        assert_eq!(action.kind, ActionKind::Lookup);
        assert_eq!(
            action.values,
            [format!("id:{}", 100 + selected), ".billing".into()]
        );
        rig.view.update_in(cx, |app, _, cx| {
            app.handle(
                Msg::SchemaResult {
                    cluster: 1,
                    req,
                    result: Ok("resolved".into()),
                },
                cx,
            );
        });
        cx.run_until_parked();
        cx.simulate_keystrokes("escape escape h");
        assert!(matches!(rig.drain_raw().as_slice(),
            [Cmd::SubjectDetail(1, _, name, false, Some(n))] if name == SUBJECT && *n == selected));
    }
}

#[cfg(debug_assertions)]
#[gpui::test]
fn narrow_subject_wraps_actions_instead_of_clipping_them(cx: &mut TestAppContext) {
    let (rig, cx) = setup(cx, "dev");
    let name = format!("{SUBJECT}.{}-value", "settled.".repeat(16));
    rig.view.update_in(cx, |app, w, cx| {
        app.open_subject(&name, Some(3), w, cx);
        let req = app.subject.as_ref().unwrap().req;
        app.handle(
            Msg::SubjectDetail {
                cluster: 1,
                req,
                name,
                result: Ok(schema_versions()),
            },
            cx,
        );
    });
    cx.run_until_parked();
    cx.simulate_keystrokes("m m m");
    let window = gpui::size(px(900.), px(560.));
    cx.simulate_resize(window);
    cx.run_until_parked();
    for id in ["show-deleted", "copy-schema", "diff-full"] {
        let bounds = cx.debug_bounds(id).expect(id);
        assert!(
            bounds.right() <= window.width && bounds.bottom() <= window.height,
            "{id}: {bounds:?}"
        );
    }
}

#[gpui::test]
fn split_paints_long_replacements_inside_each_half(cx: &mut TestAppContext) {
    let (rig, cx) = setup(cx, "dev");
    let version = |version, text: &str| SchemaVersion {
        id: version,
        version,
        format: "json".into(),
        schema: serde_json::json!({"title": text.repeat(175), "type":"object"}).to_string(),
        ..Default::default()
    };
    rig.view.update_in(cx, |app, w, cx| {
        app.open_subject(SUBJECT, Some(2), w, cx);
        let req = app.subject.as_ref().unwrap().req;
        app.handle(
            Msg::SubjectDetail {
                cluster: 1,
                req,
                name: SUBJECT.into(),
                result: Ok(SubjectDetail {
                    versions: vec![version(1, "A"), version(2, "B")],
                    ..Default::default()
                }),
            },
            cx,
        );
    });
    cx.simulate_resize(gpui::size(px(900.), px(560.)));
    cx.run_until_parked();
    cx.simulate_keystrokes("m m m");
    cx.run_until_parked();
    rig.view.update_in(cx, |app, window, cx| {
        let st = app.subject.as_ref().unwrap();
        assert!(st.mode == SchemaMode::Split);
        let t = cx.global::<Theme>();
        let viewport = st
            .scroll
            .0
            .borrow()
            .base_handle
            .bounds()
            .scale(window.scale_factor());
        let divider = viewport.center().x;
        let tolerance = px(1.).scale(window.scale_factor());
        // Intra-line highlights are painted by GPUI's text layout itself.
        // Both glyph runs are wider than their cells; the content masks, not
        // merely the row bounds, must hide the overhang at the divider.
        let quads = window.painted_quads();
        for (color, left, right) in [
            (t.danger, viewport.left(), divider),
            (t.success, divider, viewport.right()),
        ] {
            let mut overlong = false;
            for q in quads
                .iter()
                .filter(|q| q.background == color.opacity(0.32).into())
            {
                let mask = q.content_mask.bounds;
                assert!(
                    mask.left() >= left - tolerance && mask.right() <= right + tolerance,
                    "paint mask {mask:?} escaped {left:?}..{right:?}"
                );
                overlong |= q.bounds.right() > right + tolerance;
            }
            assert!(
                overlong,
                "expected highlighted text extending past {right:?}"
            );
        }
    });
}

#[gpui::test]
fn keyboard_reads_the_last_line_without_changing_the_writer(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    let writer = |n: i32| {
        // One contiguous replacement, rather than many changes that n/p can navigate.
        let mut schema = String::from("syntax = \"proto3\";\n");
        for line in 1..=95 {
            schema.push_str(&format!("// writer {n} line {line}\n"));
        }
        let props: serde_json::Map<_, _> = (0..120)
            .map(|i| {
                (
                    format!("key-{i:03}"),
                    serde_json::json!(format!("property-{i}")),
                )
            })
            .collect();
        SchemaVersion {
            id: n,
            version: n,
            format: "protobuf".into(),
            schema,
            contract: serde_json::to_string_pretty(
                &serde_json::json!({"metadata":{"properties":props}}),
            )
            .unwrap()
            .into(),
            ..Default::default()
        }
    };
    let scroll = rig.view.update_in(cx, |app, w, cx| {
        app.open_subject(SUBJECT, Some(2), w, cx);
        let req = app.subject.as_ref().unwrap().req;
        app.handle(
            Msg::SubjectDetail {
                cluster: 1,
                req,
                name: SUBJECT.into(),
                result: Ok(SubjectDetail {
                    versions: vec![writer(1), writer(2), writer(3)],
                    ..Default::default()
                }),
            },
            cx,
        );
        app.subject.as_ref().unwrap().scroll.clone()
    });
    cx.simulate_resize(gpui::size(px(900.), px(560.)));
    cx.run_until_parked();
    rig.drain();
    let base = scroll.0.borrow().base_handle.clone();
    for (keys, mode, last) in [
        ("", SchemaMode::Schema, "sl-95"),
        ("t", SchemaMode::Contract, "sl-125"),
        ("m", SchemaMode::Unified, "ul-190"),
        ("m", SchemaMode::Split, "spr-95"),
    ] {
        if !keys.is_empty() {
            cx.simulate_keystrokes(keys);
        }
        cx.run_until_parked();
        let viewport = base.bounds();
        assert_eq!(base.offset().y, px(0.));
        assert_eq!(scroll.is_scrolled_to_end(), Some(false));
        assert!(cx.debug_bounds(last).is_none());
        cx.simulate_keystrokes("pagedown");
        let step = -base.offset().y;
        assert!(
            step > px(0.) && step < viewport.size.height,
            "page must overlap: {step:?}, {viewport:?}"
        );
        cx.simulate_keystrokes("pageup");
        assert_eq!(base.offset().y, px(0.));
        cx.simulate_keystrokes("end");
        cx.run_until_parked();
        assert_eq!(scroll.is_scrolled_to_end(), Some(true), "{last}");
        if cfg!(debug_assertions) {
            let row = cx
                .debug_bounds(last)
                .expect("final content row must be painted");
            assert!(
                row.top() >= viewport.top() && row.bottom() <= viewport.bottom(),
                "final row {row:?} outside {viewport:?}"
            );
        }
        rig.view.update_in(cx, |app, _, _| {
            let st = app.subject.as_ref().unwrap();
            assert!(st.mode == mode);
            assert_eq!(st.version().unwrap().version, 2);
            if matches!(mode, SchemaMode::Unified | SchemaMode::Split) {
                assert_eq!(st.change_starts.len(), 1);
            }
        });
        cx.simulate_keystrokes("home");
        assert_eq!(base.offset().y, px(0.));
    }
    assert!(rig.drain_raw().is_empty());
    for (keys, expected) in [
        ("shift-g", 1),
        ("up", 2),
        ("g", 3),
        ("j", 2),
        ("shift-pageup", 3),
        ("shift-pagedown", 1),
    ] {
        cx.simulate_keystrokes(keys);
        rig.view.update_in(cx, |app, _, _| {
            assert_eq!(
                app.subject.as_ref().unwrap().version().unwrap().version,
                expected,
                "{keys}"
            );
        });
    }
}

#[gpui::test]
fn keyboard_diff_modes_baselines_and_folding_follow_the_selected_writer(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    let mut previous = long_schema(99);
    previous.version = 1;
    previous.id = 1;
    let mut writer = long_schema(5);
    writer.schema = writer
        .schema
        .replace("\"field50\": \"same\"", "\"field50\": \"SECOND\"");
    let mut latest = long_schema(12);
    latest.version = 3;
    latest.id = 3;
    latest.schema = latest.schema.replace("CHANGED", "LATEST");
    rig.view.update_in(cx, |app, w, cx| {
        app.open_subject(SUBJECT, Some(2), w, cx);
        let req = app.subject.as_ref().unwrap().req;
        app.handle(
            Msg::SubjectDetail {
                cluster: 1,
                req,
                name: SUBJECT.into(),
                result: Ok(SubjectDetail {
                    versions: vec![previous, writer, latest],
                    ..Default::default()
                }),
            },
            cx,
        );
    });
    cx.run_until_parked();
    rig.drain();
    cx.simulate_keystrokes("m b v");
    rig.view.update_in(cx, |app, _, _| {
        let st = app.subject.as_ref().unwrap();
        assert!(st.mode == SchemaMode::Contract);
        assert!(
            !st.compare_latest && !st.diff_full,
            "hidden diff controls stay inactive"
        );
    });
    cx.simulate_keystrokes("m n");
    rig.view.update_in(cx, |app, _, _| {
        let st = app.subject.as_ref().unwrap();
        assert!(st.mode == SchemaMode::Unified);
        assert_eq!(st.cur_change, 1);
        assert!(st.unified.iter().any(|c| c.fold));
        assert!(!st.unified.iter().any(|c| c.text.contains("LATEST")));
    });
    cx.simulate_keystrokes("b v");
    rig.view.update_in(cx, |app, _, _| {
        let st = app.subject.as_ref().unwrap();
        assert!(st.compare_latest && st.diff_full);
        assert_eq!(st.cur_change, 0);
        assert!(st.unified.iter().all(|c| !c.fold));
        assert!(st.unified.iter().any(|c| c.text.contains("LATEST")));
    });
    cx.simulate_keystrokes("m b v");
    rig.view.update_in(cx, |app, _, _| {
        let st = app.subject.as_ref().unwrap();
        assert!(st.mode == SchemaMode::Split);
        assert!(!st.compare_latest && !st.diff_full);
        assert_eq!(st.change_starts.len(), 2);
        assert!(
            st.split
                .iter()
                .any(|(l, _)| l.as_ref().is_some_and(|c| c.fold))
        );
        assert!(
            st.split
                .iter()
                .all(|(_, r)| r.as_ref().is_none_or(|c| !c.text.contains("LATEST")))
        );
    });
    cx.simulate_keystrokes("m");
    rig.view.update_in(cx, |app, _, _| {
        let st = app.subject.as_ref().unwrap();
        assert!(st.mode == SchemaMode::Schema);
        assert_eq!(st.version().unwrap().version, 2);
    });
    assert!(
        rig.drain_raw().is_empty(),
        "local comparisons do not fetch or write"
    );
}
