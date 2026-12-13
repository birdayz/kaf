//! Exercise the real key bindings, including the no-detail recovery surface.

use super::*;
use kaf_core::schema_admin::ActionKind;
use schemas::SchemaMode;

const SUBJECT: &str = ":.billing:orders";

fn open_writer(
    rig: &Rig,
    cx: &mut gpui::VisualTestContext,
    versions: Vec<SchemaVersion>,
) -> UniformListScrollHandle {
    open_schema_detail(
        rig,
        cx,
        SubjectDetail {
            version_count: versions.len(),
            versions,
            ..Default::default()
        },
    )
}

fn open_schema_detail(
    rig: &Rig,
    cx: &mut gpui::VisualTestContext,
    detail: SubjectDetail,
) -> UniformListScrollHandle {
    rig.view.update_in(cx, |app, w, cx| {
        app.open_subject(SUBJECT, Some(2), w, cx);
        let req = app.subject.as_ref().unwrap().req;
        app.handle(
            Msg::SubjectDetail {
                cluster: 1,
                req,
                name: SUBJECT.into(),
                result: Ok(detail),
            },
            cx,
        );
        app.subject.as_ref().unwrap().scroll.clone()
    })
}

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
fn empty_deleted_history_renders_the_same_hint_in_every_mode(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    let empty = |req| Msg::SubjectDetail {
        cluster: 1,
        req,
        name: SUBJECT.into(),
        result: Ok(SubjectDetail::default()),
    };
    rig.view.update_in(cx, |app, w, cx| {
        app.open_subject(SUBJECT, None, w, cx);
        app.handle(empty(app.subject.as_ref().unwrap().req), cx);
    });
    cx.run_until_parked();
    rig.drain();
    let active_body = "This subject has no active versions.";
    let active_hint = "Turn on Show deleted to see soft-deleted versions.";
    let history_body = "No versions were found, including soft-deleted versions.";
    let history_hint = "Check the subject and context. Versions may have been permanently deleted.";
    assert!(cx.debug_bounds(active_body).is_some());
    assert!(cx.debug_bounds(active_hint).is_some());
    cx.simulate_keystrokes("h");
    let [Cmd::SubjectDetail(1, req, name, true, None)]: [Cmd; 1] =
        rig.drain_raw().try_into().unwrap()
    else {
        panic!("expected a deleted-inclusive history read");
    };
    assert_eq!(name, SUBJECT);
    rig.view
        .update_in(cx, |app, _, cx| app.handle(empty(req), cx));
    for mode in [
        SchemaMode::Schema,
        SchemaMode::Contract,
        SchemaMode::Unified,
        SchemaMode::Split,
    ] {
        cx.run_until_parked();
        rig.view.update_in(cx, |app, _, _| {
            let st = app.subject.as_ref().unwrap();
            assert!(st.mode == mode && st.show_deleted && !st.loading);
        });
        let body = cx.debug_bounds(history_body).expect("empty history body");
        let hint = cx.debug_bounds(history_hint).expect("empty history hint");
        assert!(body.size.height > px(0.) && hint.size.height > px(0.));
        assert!(hint.top() >= body.bottom());
        assert!(cx.debug_bounds(active_body).is_none());
        assert!(cx.debug_bounds(active_hint).is_none());
        cx.simulate_keystrokes("m");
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

#[cfg(debug_assertions)]
#[gpui::test]
fn incoming_references_follow_the_selected_writer_and_snapshot(cx: &mut TestAppContext) {
    use kaf_core::codec::{RegistryClient, RegistryConfig};
    use serde_json::json;

    const ONE: &str = "References 1  ·  Referenced by 1";
    const NONE: &str = "References 1  ·  Referenced by 0";
    const FAILED: &str = "References 1  ·  Incoming references unavailable";
    const PENDING: &str = "References 1  ·  Loading incoming references…";
    const PARENT: &str = "ref:Referenced by schema #42";
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mock = rt.block_on(kaf_testkit::registry::serve_with(|method, target, _, body| {
        assert_eq!(method, "GET");
        assert!(body.is_empty());
        let data = match target {
            "/subjects/:.billing:orders/versions" => json!([1, 2, 3]),
            "/config/:.billing:orders" => json!({"compatibilityLevel":"BACKWARD"}),
            "/mode/:.billing:orders?defaultToGlobal=true" => json!({"mode":"READWRITE"}),
            "/subjects/:.billing:orders/versions/1/referencedby" => json!([42]),
            "/subjects/:.billing:orders/versions/2/referencedby" => json!([]),
            "/subjects/:.billing:orders/versions/3/referencedby" => {
                return (403, json!({"error_code":403, "message":"Forbidden"}).to_string(), vec![]);
            }
            path => {
                let n = path.strip_prefix("/subjects/:.billing:orders/versions/").unwrap().parse::<i32>().unwrap();
                assert!(matches!(n, 1..=3));
                json!({
                    "subject":SUBJECT, "version":n, "id":100+n, "schemaType":"PROTOBUF",
                    "guid":format!("87fe77bd-55fa-45d2-8ab3-{n:012}"),
                    "schema":format!("syntax = \"proto3\";\nimport \"money.proto\";\nmessage Order{n} {{ Money price = 1; }}"),
                    "references":[{"name":"money.proto", "subject":"money", "version":5}]
                })
            }
        };
        (200, data.to_string(), vec![])
    }));
    let registry = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
    let (mut worker, mut replies) = crate::it::ctx_for(None, Some(Ok(registry.into())), false);
    worker.cluster = 1;
    let mut run = |cmd| {
        match cmd {
            Cmd::SubjectDetail(1, req, name, false, pin) => {
                rt.block_on(crate::admin::subject_detail(
                    worker.clone(),
                    req,
                    name,
                    false,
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
            _ => panic!("unexpected worker command: {cmd:?}"),
        }
        replies.try_recv().unwrap()
    };
    let (mut rig, cx) = setup(cx, "dev");
    rig.drain();
    rig.view.update_in(cx, |app, w, cx| {
        app.synthetic = false;
        app.open_subject(SUBJECT, Some(1), w, cx);
    });
    let view = rig.view.clone();
    let deliver = |cx: &mut gpui::VisualTestContext, msg| {
        view.update_in(cx, |app, _, cx| {
            app.handle(msg, cx);
            cx.notify();
        });
        cx.run_until_parked();
    };
    let [Cmd::ListSubjects(..), first]: [Cmd; 2] = rig.drain_raw().try_into().unwrap() else {
        panic!("missing initial detail");
    };
    deliver(cx, run(first));
    assert!(cx.debug_bounds(ONE).is_some());
    assert!(cx.debug_bounds(PARENT).is_some());

    // Delay the pointer-selected v2 response until v3's denial has arrived.
    let v2 = cx.debug_bounds("schema-version-2").unwrap();
    cx.simulate_click(v2.center(), gpui::Modifiers::default());
    assert!(cx.debug_bounds(PENDING).is_some());
    assert!(cx.debug_bounds(PARENT).is_none());
    let [lookup]: [Cmd; 1] = rig.drain_raw().try_into().unwrap();
    let empty = run(lookup);
    cx.simulate_keystrokes("up");
    let [lookup]: [Cmd; 1] = rig.drain_raw().try_into().unwrap();
    let denied = run(lookup);
    assert!(matches!(&denied, Msg::ReferencedBy {
        version: 3,
        result: Err(failure),
        ..
    } if failure.kind == FailureKind::Auth));
    deliver(cx, denied);
    deliver(cx, empty);
    assert!(cx.debug_bounds(FAILED).is_some());
    assert!(cx.debug_bounds(NONE).is_none());
    cx.simulate_keystrokes("down");
    assert!(cx.debug_bounds(NONE).is_some());
    assert!(rig.drain_raw().is_empty());

    // Move from v2 to v1 during two consecutive refreshes. The old v1
    // response must not complete the new v1 lookup despite identical pins.
    let mut refresh = |rig: &mut Rig, cx: &mut gpui::VisualTestContext| {
        cx.simulate_keystrokes("r");
        let [read]: [Cmd; 1] = rig.drain_raw().try_into().unwrap();
        let detail = run(read);
        cx.simulate_keystrokes("down");
        deliver(cx, detail);
        let [lookup]: [Cmd; 1] = rig.drain_raw().try_into().unwrap();
        assert!(matches!(&lookup, Cmd::ReferencedBy(1, _, name, 1) if name == SUBJECT));
        run(lookup)
    };
    let stale = refresh(&mut rig, cx);
    cx.simulate_keystrokes("up");
    let current = refresh(&mut rig, cx);
    cx.simulate_keystrokes("right");
    deliver(cx, stale);
    assert!(cx.debug_bounds(PENDING).is_some());
    assert!(cx.debug_bounds(PARENT).is_none());
    deliver(cx, current);
    assert!(cx.debug_bounds(ONE).is_some());
    assert!(cx.debug_bounds(PARENT).is_some());
    let requests = mock.recorded.requests.lock().unwrap();
    let pins: Vec<_> = requests
        .iter()
        .filter_map(|request| {
            request
                .split_whitespace()
                .nth(1)?
                .strip_prefix("/subjects/:.billing:orders/versions/")?
                .strip_suffix("/referencedby")
        })
        .collect();
    assert_eq!(pins, ["1", "2", "3", "2", "1", "2", "1"]);
    // Appending IDs must not reset the outgoing keyboard selection.
    cx.simulate_keystrokes("enter");
    assert!(matches!(rig.drain_raw().as_slice(),
        [Cmd::SubjectDetail(1, _, name, false, Some(5))] if name == ":.billing:money"));
}

#[cfg(debug_assertions)]
#[gpui::test]
fn many_references_keep_text_and_long_links_reachable_at_minimum_size(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    let long_subject = format!(":.shared:{}-value", "regional-".repeat(18));
    let mut references = vec![("id.proto".to_owned(), ":.shared:ids".to_owned(), 3)];
    for i in 1..20 {
        references.push((
            format!("domain/orders/shipping/region_{i}.proto"),
            format!(":.shared:domain.orders.shipping-region-{i}-value"),
            i,
        ));
    }
    references.push((
        format!("{}tracking.proto", "regional/".repeat(17)),
        long_subject.clone(),
        42,
    ));
    let imports = references
        .iter()
        .map(|(name, _, _)| format!("import \"{name}\";\n"))
        .collect::<String>();
    let contract_refs: Vec<_> = references.iter().map(|(name, subject, version)| {
        serde_json::json!({"name":name, "subject":subject, "version":version})
    }).collect();
    let detail = SubjectDetail {
        versions: vec![
            SchemaVersion {id: 101, version: 1, format: "protobuf".into(), schema: "syntax = \"proto3\";\nmessage Order {\n  int32 id = 1;\n}".into(), referenced_by: ReverseReferences::Loaded(Ok(vec![])), ..Default::default()},
            SchemaVersion {
                id: 102,
                version: 2,
                format: "protobuf".into(),
                schema: format!("syntax = \"proto3\";\n{imports}message Order {{\n  string id = 1;\n}}"),
                references,
                referenced_by: ReverseReferences::Loaded(Ok((980..=999).collect())),
                contract: serde_json::to_string_pretty(&serde_json::json!({"subject":SUBJECT, "version":2, "id":102, "references":contract_refs})).unwrap().into(),
                ..Default::default()
            }
        ],
        version_count: 2,
        compatibility: Some("BACKWARD_TRANSITIVE".into()),
        mode: Some("READWRITE".into()),
        ..Default::default()
    };
    let scroll = open_schema_detail(&rig, cx, detail);
    let base = scroll.0.borrow().base_handle.clone();
    let window = gpui::size(px(900.), px(560.));
    cx.simulate_resize(window);
    cx.run_until_parked();
    rig.drain();
    for (keys, first, last) in [
        ("home", "sl-0", "sl:}"),
        ("t home", "sl-0", "sl:}"),
        ("m v home", "ul-0", "ul:}"),
        ("m home", "spr-0", "spr:}"),
    ] {
        cx.simulate_keystrokes(keys);
        let viewport = base.bounds();
        let panel = cx.debug_bounds("subject-refs").unwrap();
        assert!(viewport.size.height >= px(40.) && viewport.bottom() <= panel.top());
        assert!(panel.bottom() <= window.height && panel.right() <= window.width);
        let head = cx.debug_bounds(first).expect(first);
        assert!(head.top() >= viewport.top() && head.bottom() <= viewport.bottom());
        cx.simulate_keystrokes("pagedown");
        assert!(base.offset().y < px(0.));
        cx.simulate_keystrokes("end");
        assert_eq!(scroll.is_scrolled_to_end(), Some(true));
        let tail = cx.debug_bounds(last).expect(last);
        assert!(tail.top() >= viewport.top() && tail.bottom() <= viewport.bottom());
    }
    let panel = cx.debug_bounds("subject-refs").unwrap();
    let offset = base.offset();
    // Reverse IDs are readable but never trigger a lookup on Enter.
    let last = "ref:Referenced by schema #999";
    assert!(cx.debug_bounds(last).is_none());
    cx.simulate_keystrokes("left enter");
    let row = cx.debug_bounds(last).expect(last);
    assert!(row.top() >= panel.top() && row.bottom() <= panel.bottom());
    assert!(rig.drain_raw().is_empty());
    cx.simulate_keystrokes("right");
    assert!(cx.debug_bounds("ref:id.proto → :.shared:ids v3").is_some());
    assert!(cx.debug_bounds(last).is_none());
    assert_eq!(base.offset(), offset);
    // Mouse scrolling belongs to the reference list, not the schema. The old
    // keyboard selection is no longer visible and must not follow on Enter.
    let position = panel.center();
    cx.simulate_mouse_move(position, None, gpui::Modifiers::default());
    cx.simulate_event(ScrollEvent {
        position,
        delta: gpui::ScrollDelta::Pixels(point(px(0.), px(-180.))),
        ..Default::default()
    });
    cx.run_until_parked();
    assert!(cx.debug_bounds("ref:id.proto → :.shared:ids v3").is_none());
    assert!(cx.debug_bounds("selected-reference").is_none());
    assert_eq!(base.offset(), offset);
    cx.simulate_keystrokes("enter right");
    assert!(cx.debug_bounds("ref:id.proto → :.shared:ids v3").is_some());
    // Never open a stale link after switching writers.
    cx.simulate_keystrokes("down enter up enter");
    assert!(rig.drain_raw().is_empty());
    assert!(cx.debug_bounds("selected-reference").is_none());
    // Traverse all 20 reverse IDs to the final continuation of the long import.
    for _ in 0..21 {
        cx.simulate_keystrokes("left");
        let selected = cx.debug_bounds("selected-reference").unwrap();
        assert!(selected.top() >= panel.top() && selected.bottom() <= panel.bottom());
    }
    cx.simulate_keystrokes("enter");
    assert!(
        matches!(rig.drain_raw().as_slice(), [Cmd::SubjectDetail(1, _, name, false, Some(42))] if name == &long_subject)
    );
}

#[cfg(debug_assertions)]
#[gpui::test]
fn clicking_a_continuation_opens_the_full_reference(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    let subject = format!(":.shared:{}-value", "regional-".repeat(15));
    let version = SchemaVersion {
        id: 21,
        version: 2,
        format: "protobuf".into(),
        schema: "syntax = \"proto3\";\nimport \"amount.proto\";".into(),
        references: vec![("amount.proto".into(), subject.clone(), 7)],
        ..Default::default()
    };
    open_writer(&rig, cx, vec![version]);
    cx.simulate_resize(gpui::size(px(900.), px(560.)));
    cx.run_until_parked();
    rig.drain();
    let row = cx.debug_bounds("ref-1").expect("long subject must wrap");
    cx.simulate_click(row.center(), gpui::Modifiers::default());
    assert!(
        matches!(rig.drain_raw().as_slice(), [Cmd::SubjectDetail(1, _, name, false, Some(7))] if name == &subject)
    );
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
    open_writer(&rig, cx, vec![version(1, "A"), version(2, "B")]);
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
        // Both sides must paint multiple continuations. Check the actual
        // highlights as well as the masks: clipping alone loses text.
        let quads = window.painted_quads();
        for (color, left, right) in [
            (t.danger, viewport.left(), divider),
            (t.success, divider, viewport.right()),
        ] {
            let mut rows = 0;
            for q in quads
                .iter()
                .filter(|q| q.background == color.opacity(0.32).into())
            {
                let mask = q.content_mask.bounds;
                assert!(
                    mask.left() >= left - tolerance && mask.right() <= right + tolerance,
                    "paint mask {mask:?} escaped {left:?}..{right:?}"
                );
                assert!(
                    q.bounds.left() >= mask.left() - tolerance
                        && q.bounds.right() <= mask.right() + tolerance,
                    "highlight {:?} clipped by {mask:?}",
                    q.bounds
                );
                rows += 1;
            }
            assert!(
                rows > 1,
                "expected multiple visible highlighted rows per side"
            );
        }
    });
}

#[cfg(debug_assertions)]
#[gpui::test]
fn resizing_reflows_the_suffix_inside_each_text_pane(cx: &mut TestAppContext) {
    let (rig, cx) = setup(cx, "dev");
    let version = |version, suffix: &str| {
        SchemaVersion {
        id: version,
        version,
        format: "json".into(),
        schema: serde_json::json!({"title": format!("{} {suffix}", "a".repeat(90))}).to_string(),
        contract: serde_json::to_string_pretty(&serde_json::json!({
            "metadata":{"properties":{"note":format!("{} {} CONTRACT", "🌐".repeat(30), "a".repeat(90))}}
        })).unwrap().into(),
        ..Default::default()
    }
    };
    let scroll = open_writer(
        &rig,
        cx,
        vec![version(1, "ORIGINAL"), version(2, "REPLACED")],
    );
    let base = scroll.0.borrow().base_handle.clone();
    // These are selectors on the non-shrinking text elements themselves, not
    // their containing rows. In a wide window the entire source line fits.
    let wide = gpui::size(px(2400.), px(900.));
    for (mode, suffixes) in [
        (SchemaMode::Schema, &["sl:REPLACED\""][..]),
        (SchemaMode::Contract, &["sl:CONTRACT\""][..]),
        (SchemaMode::Unified, &["ul:ORIGINAL\"", "ul:REPLACED\""][..]),
        (SchemaMode::Split, &["spl:ORIGINAL\"", "spr:REPLACED\""][..]),
    ] {
        cx.simulate_resize(wide);
        cx.run_until_parked();
        assert!(cx.debug_bounds(suffixes[0]).is_none());
        cx.simulate_resize(gpui::size(px(900.), px(560.)));
        cx.run_until_parked();
        cx.simulate_keystrokes("end");
        let viewport = base.bounds();
        rig.view.update_in(cx, |app, _, _| {
            let st = app.subject.as_ref().unwrap();
            assert!(st.mode == mode);
            let joined =
                |lines: &[schemas::Cell]| lines.iter().map(|c| c.text.as_str()).collect::<String>();
            assert_eq!(
                joined(&st.schema_lines),
                schemas::pretty("json", &st.version().unwrap().schema).replace('\n', "")
            );
            let old: String = st
                .split
                .iter()
                .filter_map(|(l, _)| l.as_ref().map(|c| c.text.as_str()))
                .collect();
            let new: String = st
                .split
                .iter()
                .filter_map(|(_, r)| r.as_ref().map(|c| c.text.as_str()))
                .collect();
            assert_eq!(new, joined(&st.schema_lines));
            assert_eq!(old, new.replace("REPLACED", "ORIGINAL"));
        });
        for &suffix in suffixes {
            let bounds = cx.debug_bounds(suffix).expect(suffix);
            let left = if suffix.starts_with("spr:") {
                viewport.center().x
            } else {
                viewport.left()
            };
            let right = if suffix.starts_with("spl:") {
                viewport.center().x
            } else {
                viewport.right()
            };
            assert!(
                bounds.left() >= left
                    && bounds.right() <= right
                    && bounds.top() >= viewport.top()
                    && bounds.bottom() <= viewport.bottom(),
                "{suffix}: {bounds:?} outside {viewport:?}"
            );
        }
        cx.simulate_keystrokes("m");
    }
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
    let scroll = open_writer(&rig, cx, vec![writer(1), writer(2), writer(3)]);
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
        cx.simulate_keystrokes("pagedown");
        let next = -base.offset().y - step;
        assert!(
            next > px(0.) && next < viewport.size.height,
            "second page must advance and overlap: {next:?}"
        );
        cx.simulate_keystrokes("pageup");
        assert_eq!(-base.offset().y, step);
        rig.view.update_in(cx, |app, _, _| {
            assert_eq!(app.subject.as_ref().unwrap().version().unwrap().version, 2);
        });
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
fn writer_change_resets_text_but_diff_jumps_to_the_late_change(cx: &mut TestAppContext) {
    let (rig, cx) = setup(cx, "dev");
    let writer = |n| {
        let mut v = long_schema(45);
        v.schema = v.schema.replace("CHANGED", &format!("writer-{n}"));
        v.version = n;
        v.id = n;
        let props: serde_json::Value = serde_json::from_str(&v.schema).unwrap();
        v.contract =
            serde_json::to_string_pretty(&serde_json::json!({"metadata":{"properties":props}}))
                .unwrap()
                .into();
        v
    };
    let scroll = open_writer(&rig, cx, (1..=3).map(writer).collect());
    let base = scroll.0.borrow().base_handle.clone();
    cx.simulate_resize(gpui::size(px(900.), px(560.)));
    cx.run_until_parked();
    // Leave the full diff enabled: its first change is well below the fold.
    cx.simulate_keystrokes("m m v m m");
    for (mode, scroll, switch, version) in [
        (SchemaMode::Schema, "end", "up", 3),
        (SchemaMode::Contract, "t pagedown", "down", 2),
    ] {
        cx.simulate_keystrokes(scroll);
        assert!(base.offset().y < px(0.));
        cx.simulate_keystrokes(switch);
        rig.view.update_in(cx, |app, _, _| {
            let st = app.subject.as_ref().unwrap();
            assert!(st.mode == mode && st.diff_full);
            assert_eq!(st.version().unwrap().version, version);
            assert!(st.change_starts[0] > 30);
        });
        assert_eq!(base.offset().y, px(0.));
        if cfg!(debug_assertions) {
            assert_eq!(cx.debug_bounds("sl-0").unwrap().top(), base.bounds().top());
        }
    }
    for keys in ["m", "home n", "m", "home p"] {
        cx.simulate_keystrokes(keys);
        rig.view.update_in(cx, |app, w, cx| {
            let st = app.subject.as_ref().unwrap();
            assert!(st.diff_full && st.change_starts.len() == 1);
            assert!(-base.offset().y > base.bounds().size.height);
            let highlight = cx.global::<Theme>().success.opacity(0.32);
            let viewport = base.bounds().scale(w.scale_factor());
            assert!(
                w.painted_quads().iter().any(|q| {
                    q.background == highlight.into()
                        && q.bounds.top() >= viewport.top()
                        && q.bounds.bottom() <= viewport.bottom()
                }),
                "{keys}: expected replacement in view"
            );
        });
    }
}

#[gpui::test]
fn folded_diff_resizes_by_source_line_and_pads_uneven_replacements(cx: &mut TestAppContext) {
    let (rig, cx) = setup(cx, "dev");
    let before = format!("// before {}", "a".repeat(175));
    let after = format!("// after {}", "b".repeat(179));
    let short = "  string x = 1;";
    let long = format!("  string field_{} = 1;", "z".repeat(121));
    let next = "  int32 id = 2;";
    let prior = [before.as_str(), "message Order {", "  // name"];
    let following = [next, "  // notes", after.as_str()];
    let version = |version, field: &str| SchemaVersion {
        id: version,
        version,
        format: "protobuf".into(),
        schema: [
            "syntax = \"proto3\";",
            "package shop;",
            "// A",
            "// B",
            "// C",
        ]
        .into_iter()
        .chain(prior)
        .chain([field])
        .chain(following)
        .chain(["}", "// D", "// E", "// F"])
        .collect::<Vec<_>>()
        .join("\n"),
        ..Default::default()
    };
    open_writer(&rig, cx, vec![version(1, short), version(2, &long)]);
    cx.run_until_parked();
    cx.simulate_keystrokes("m m m");
    let mut counts = Vec::new();
    for width in [2400., 900., 2400.] {
        cx.simulate_resize(gpui::size(px(width), px(560.)));
        cx.run_until_parked();
        rig.view.update_in(cx, |app, _, _| {
            let st = app.subject.as_ref().unwrap();
            assert!(st.mode == SchemaMode::Split && !st.diff_full);
            let check = |cells: Vec<&schemas::Cell>, replacement: &str| {
                let folds: Vec<_> = cells
                    .iter()
                    .filter(|c| c.fold)
                    .map(|c| c.text.as_str())
                    .collect();
                assert_eq!(folds, ["⋯ 5 unchanged lines", "⋯ 4 unchanged lines"]);
                let content: String = cells
                    .iter()
                    .filter(|c| !c.fold)
                    .map(|c| c.text.as_str())
                    .collect();
                assert_eq!(
                    content,
                    format!("{}{replacement}{}", prior.concat(), following.concat())
                );
            };
            check(st.unified.iter().collect(), &format!("{short}{long}"));
            check(
                st.split.iter().filter_map(|(l, _)| l.as_ref()).collect(),
                short,
            );
            check(
                st.split.iter().filter_map(|(_, r)| r.as_ref()).collect(),
                &long,
            );
            let start = st.change_starts[0];
            assert_eq!(st.split[start].0.as_ref().unwrap().text, short);
            let aligned = st
                .split
                .iter()
                .position(|(l, _)| l.as_ref().is_some_and(|c| c.text == next))
                .unwrap();
            assert_eq!(st.split[aligned].1.as_ref().unwrap().text, next);
            assert!(aligned > start + 1);
            assert!(
                st.split[start + 1..aligned]
                    .iter()
                    .all(|(l, r)| l.is_none() && r.is_some())
            );
            counts.push(aligned - start);
        });
    }
    assert!(counts[1] > counts[0]);
    assert_eq!(counts[2], counts[0]);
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
    open_writer(&rig, cx, vec![previous, writer, latest]);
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
