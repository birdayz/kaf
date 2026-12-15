//! Record detail: schema shortcuts, headers and protection notices.

use kaf_core::client::{Bytes, Header};

use super::*;

fn chip(format: &str, subject: &str, version: i32) -> Chip {
    Chip {
        format: format.into(),
        id: Some(i64::from(version) * 10),
        subject: Some(subject.into()),
        version: Some(version),
        ..Default::default()
    }
}

/// Open a one-record topic and discard the initial fetch commands.
fn open_record(
    cx: &mut gpui::VisualTestContext,
    rig: &mut Rig,
    key: Option<Chip>,
    value: Option<Chip>,
) {
    rig.view.update_in(cx, |app, _, cx| {
        app.synthetic = false;
        app.open_topic_at("orders", 1, None, cx);
        let session = app.session;
        let mut batch = Batch::with_capacity(1, 64);
        let r = batch.push(0, 0, 0, Some(b"k"), Some(b"{}"), None);
        r.key_chip = key.map(Into::into);
        r.value_chip = value.map(Into::into);
        app.handle(Msg::Records { session, batch }, cx);
        app.handle(Msg::Loaded { session }, cx);
    });
    cx.run_until_parked();
    rig.drain();
}

fn opened(rig: &mut Rig) -> Vec<(String, Option<i32>)> {
    rig.drain_raw()
        .into_iter()
        .filter_map(|c| match c {
            Cmd::SubjectDetail(_, _, name, _, v) => Some((name, v)),
            _ => None,
        })
        .collect()
}

#[gpui::test]
fn value_and_key_shortcuts_open_their_own_subjects(cx: &mut TestAppContext) {
    // s and shift-s mean the value schema, shift-k the key schema.
    for (keys, want) in [
        ("s", ("orders-value", 7)),
        ("shift-s", ("orders-value", 7)),
        ("shift-k", ("orders-key", 3)),
    ] {
        let (mut rig, cx) = setup(cx, "dev");
        open_record(
            cx,
            &mut rig,
            Some(chip("avro", "orders-key", 3)),
            Some(chip("json", "orders-value", 7)),
        );
        cx.simulate_keystrokes(keys);
        assert_eq!(
            opened(&mut rig),
            [(want.0.to_string(), Some(want.1))],
            "{keys}"
        );
    }
}

#[gpui::test]
fn key_only_record_opens_the_key_schema_with_s_and_not_a_value(cx: &mut TestAppContext) {
    let (mut rig, cx) = setup(cx, "dev");
    open_record(cx, &mut rig, Some(chip("avro", "orders-key", 3)), None);
    cx.simulate_keystrokes("s");
    assert_eq!(opened(&mut rig), [("orders-key".to_string(), Some(3))]);
    cx.simulate_keystrokes("escape");
    rig.drain();
    // Negative control: a record without any chip opens nothing.
    open_record(cx, &mut rig, None, None);
    cx.simulate_keystrokes("s shift-k");
    assert!(opened(&mut rig).is_empty());
}

#[test]
fn detail_headers_distinguish_null_empty_and_schema_ids() {
    let show = |name, bytes| detail_header_value(&Header::new(name, bytes));
    assert_eq!(show("n", None), "∅ null");
    assert_eq!(show("e", Some(Bytes::new())), "");
    assert_eq!(show("t", Some(Bytes::from_static(b"a\nb"))), "a b");
    assert_eq!(
        show(
            "__value_schema_id",
            Some(Bytes::from_static(&[0, 0, 0, 1, 9]))
        ),
        "5 bytes · schema ID"
    );
}

// Debug selectors are no-ops without debug assertions (release test runs).
#[cfg(debug_assertions)]
#[gpui::test]
fn record_detail_renders_each_header_value_distinctly(cx: &mut TestAppContext) {
    let (rig, cx) = setup(cx, "dev");
    let raw_id = [0u8, 0, 0, 1, 9];
    rig.view.update_in(cx, |app, _, cx| {
        app.synthetic = false;
        app.open_topic_at("orders", 1, None, cx);
        let session = app.session;
        let mut batch = Batch::with_capacity(1, 64);
        batch.push(
            0,
            0,
            0,
            None,
            Some(b"{}"),
            Some(
                vec![
                    Header::new("n", None),
                    Header::new("ee", Some(Bytes::new())),
                    Header::new("ttt", Some(Bytes::from_static(b"a\nb"))),
                    Header::new("__value_schema_id", Some(Bytes::copy_from_slice(&raw_id))),
                ]
                .into_boxed_slice(),
            ),
        );
        app.handle(Msg::Records { session, batch }, cx);
        app.handle(Msg::Loaded { session }, cx);
    });
    cx.run_until_parked();
    // The stored key/value pairs are exactly what the widths below are checked against.
    rig.view.read_with(cx, |app, _| {
        let m = app.msgs.as_ref().unwrap();
        let h = m.store.get(0).unwrap().meta.headers.clone().unwrap();
        let pairs: Vec<_> = h
            .iter()
            .map(|h| (h.key.as_str(), h.value.as_deref()))
            .collect();
        assert_eq!(
            pairs,
            [
                ("n", None),
                ("ee", Some(&b""[..])),
                ("ttt", Some(&b"a\nb"[..])),
                ("__value_schema_id", Some(&raw_id[..])),
            ]
        );
    });
    // The rendered text child sizes its wrapper, so the wrapper's measured width
    // is the width of the text actually shown: compare it with the width of the
    // literal expected string shaped in the same font (and with other strings).
    let mut rendered = |sel: &'static str| -> f32 {
        cx.debug_bounds(sel)
            .unwrap_or_else(|| panic!("{sel} not rendered"))
            .size
            .width
            .as_f32()
    };
    let widths = [
        "detail-header-value-0",
        "detail-header-value-1",
        "detail-header-value-2",
        "detail-header-value-3",
    ]
    .map(&mut rendered);
    let keys = [
        "detail-header-key-0",
        "detail-header-key-1",
        "detail-header-key-2",
        "detail-header-key-3",
    ]
    .map(rendered);
    let mut shaped = |text: &str, family: &'static str| -> f32 {
        cx.update(|w, _| {
            let run = gpui::TextRun {
                len: text.len(),
                font: gpui::font(family),
                color: gpui::black(),
                background_color: None,
                underline: None,
                strikethrough: None,
            };
            w.text_system()
                .layout_line(text, px(size::SM), &[run], None)
                .width
                .as_f32()
        })
    };
    // Layout rounds text boxes up to whole pixels; one glyph is several pixels.
    let near = |a: f32, b: f32| (a - b).abs() < 1.0;
    let expected = ["∅ null", "", "a b", "5 bytes · schema ID"];
    let raw = String::from_utf8_lossy(&raw_id).into_owned();
    for (i, text) in expected.iter().enumerate() {
        assert!(
            near(widths[i], shaped(text, MONO_FONT)),
            "value {i} renders {text:?}: {} vs {}",
            widths[i],
            shaped(text, MONO_FONT)
        );
    }
    // Keys have distinct lengths, so interchanging two of them changes widths.
    for (i, key) in ["n", "ee", "ttt", "__value_schema_id"].iter().enumerate() {
        assert!(
            near(keys[i], shaped(key, MONO_FONT)),
            "key {i} renders {key:?}"
        );
    }
    // Negative controls: the text is distinguishable by width, so a placeholder,
    // a null drawn as empty, or the raw schema-ID bytes would not match.
    assert!(widths[1] < 0.5, "empty value draws nothing");
    assert!(widths[0] > widths[2], "null label is not the text value");
    assert!(
        !near(widths[3], shaped(&raw, MONO_FONT)),
        "raw ID not shown"
    );
    assert!(!near(widths[2], shaped("missing", MONO_FONT)));
    for (i, other) in [(0, "ee"), (1, "n"), (2, "ee"), (3, "ttt")] {
        assert!(
            !near(keys[i], shaped(other, MONO_FONT)),
            "key {i} not {other}"
        );
    }
}

#[cfg(debug_assertions)]
#[gpui::test]
fn record_detail_caps_headers_and_updates_notices_on_selection(cx: &mut TestAppContext) {
    let (rig, cx) = setup(cx, "dev");
    let headers = |n: usize| Some((0..n).map(|i| Header::new(format!("h{i}"), None)).collect());
    rig.view.update_in(cx, |app, _, cx| {
        app.synthetic = false;
        app.open_topic_at("orders", 1, None, cx);
        let session = app.session;
        let mut batch = Batch::with_capacity(3, 64);
        batch
            .push(0, 0, 0, None, Some(b"x"), headers(101))
            .unresolved = true;
        batch
            .push(0, 0, 1, None, Some(b"{}"), headers(250))
            .value_chip = Some(
            Chip {
                encrypted: vec!["$.ssn".into()],
                ..chip("json", "s", 1)
            }
            .into(),
        );
        batch
            .push(0, 0, 2, None, Some(b"{}"), headers(100))
            .value_chip = Some(chip("json", "s", 1).into());
        app.handle(Msg::Records { session, batch }, cx);
        app.handle(Msg::Loaded { session }, cx);
    });
    cx.run_until_parked();
    // Recent queries open at the end. Inspect the records in offset order.
    cx.simulate_keystrokes("home");
    for i in 0..3 {
        if i > 0 {
            cx.simulate_keystrokes("down");
        }
        let mut shows = |label| cx.debug_bounds(label).is_some();
        assert!(shows("detail-header-99"));
        assert!(!shows("detail-header-100"));
        assert_eq!(shows("… 1 more header"), i == 0);
        assert_eq!(shows("… 150 more headers"), i == 1);
        assert_eq!(
            shows("Schema unresolved. Check your registry and context."),
            i == 0
        );
        assert_eq!(shows("Encrypted fields masked"), i == 1);
    }
}
