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
                    Header::new("e", Some(Bytes::new())),
                    Header::new("t", Some(Bytes::from_static(b"a\nb"))),
                    Header::new("__value_schema_id", Some(Bytes::copy_from_slice(&raw_id))),
                ]
                .into_boxed_slice(),
            ),
        );
        app.handle(Msg::Records { session, batch }, cx);
        app.handle(Msg::Loaded { session }, cx);
    });
    cx.run_until_parked();
    // debug_bounds wants a 'static selector; leaking a few test strings is fine.
    let mut shows = |label: &str| {
        cx.debug_bounds(Box::leak(label.to_string().into_boxed_str()))
            .is_some()
    };
    for want in [
        "detail-header-key-0=n",
        "detail-header-value-0=∅ null",
        "detail-header-key-1=e",
        "detail-header-value-1=",
        "detail-header-key-2=t",
        "detail-header-value-2=a b",
        "detail-header-key-3=__value_schema_id",
        "detail-header-value-3=5 bytes · schema ID",
    ] {
        assert!(shows(want), "{want}");
    }
    // Negative controls: null is not shown as empty, the ID is not shown raw.
    assert!(!shows("detail-header-value-0="));
    let raw = String::from_utf8_lossy(&raw_id);
    assert!(!shows(&format!("detail-header-value-3={raw}")));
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
