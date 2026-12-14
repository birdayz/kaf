//! Reproducible screens for snapshot tests and visual review: every view in
//! a fixed state (demo data at a fixed time, fixed clock).

use std::fmt::Write as _;
use std::time::{Duration, Instant};

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
use kaf_design::{ColorDepth, ThemeKind};
use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use ratatui::style::{Color, Modifier};

use crate::app::{Action, App, Init, ToastKind};
use crate::demo::{Demo, T0};
use crate::model::{ConnState, Failure, Reach};
use crate::source::{Envelope, Update};
use crate::theme::Styles;

pub const NAMES: &[&str] = &[
    "clusters",
    "clusters_discovering",
    "providers",
    "form_import_credentials",
    "form_cluster_add",
    "form_cluster_remove",
    "form_provider_remove",
    "help_clusters",
    "topics",
    "topics_filtered",
    "topics_empty",
    "topics_loading",
    "connect_error",
    "nodes",
    "groups",
    "group",
    "group_members",
    "topic",
    "topic_config",
    "topic_consumers",
    "topic_unavailable",
    "messages",
    "messages_fold",
    "messages_find",
    "schemas",
    "schemas_unconfigured",
    "subject",
    "subject_diff",
    "subject_contract",
    "schema_actions",
    "form_produce",
    "form_produce_schemas",
    "form_produce_invalid",
    "form_create",
    "form_delete",
    "form_error",
    "plan",
    "partitions",
    "read_only",
    "palette",
    "help",
];

fn key(app: &mut App, code: KeyCode) {
    app.on_key(KeyEvent::new(code, KeyModifiers::NONE));
}

fn key_effects(app: &mut App, code: KeyCode) -> Vec<crate::app::Effect> {
    app.on_key(KeyEvent::new(code, KeyModifiers::NONE))
}

fn typed(app: &mut App, s: &str) {
    for c in s.chars() {
        key(app, KeyCode::Char(c));
    }
}

fn apply(app: &mut App, u: Update) {
    let epoch = app.epoch;
    app.apply(Envelope { epoch, update: u });
}

/// Answers the manager jobs among `effects` with the demo's providers.
fn manage(app: &mut App, effects: Vec<crate::app::Effect>) {
    for e in effects {
        if let crate::app::Effect::Manage(job) = e {
            for ev in Demo::manage(&job) {
                apply(app, Update::Manage(ev));
            }
        }
    }
}

fn select(app: &mut App, list: crate::app::ListId, key: &str) {
    app.list(list).key = Some(key.into());
}

/// Builds the app for screen `name`.
pub fn build(name: &str, kind: ThemeKind, depth: ColorDepth) -> App {
    build_with(name, Styles::new(kind, depth))
}

/// Like [`build`] with explicit styles (icon sets).
pub fn build_with(name: &str, styles: Styles) -> App {
    let now = Instant::now();
    let demo = Demo::new();
    let mut app = App::new(Init {
        styles,
        demo: true,
        clusters: Demo::clusters(),
        cluster: Demo::current_cluster().into(),
        now,
    });
    let loaded = !matches!(name, "topics_loading" | "connect_error" | "topics_empty");
    // Mutation screens need a cluster that allows changes.
    if name.starts_with("form_") || matches!(name, "plan") {
        app.cluster = "staging".into();
    }
    if loaded {
        for u in demo.updates_at(T0) {
            apply(&mut app, u);
        }
    }
    match name {
        "clusters" => {
            let e = app.run(Action::Tab(crate::app::Tab::Clusters));
            manage(&mut app, e);
            select(
                &mut app,
                crate::app::ListId::Clusters,
                "f:kind-dev:strimzi:analytics/events",
            );
            key(&mut app, KeyCode::Char(' '));
        }
        "clusters_discovering" => {
            app.run(Action::Tab(crate::app::Tab::Clusters));
            apply(
                &mut app,
                Update::Manage(crate::manage::Event::Providers(Demo::providers())),
            );
            apply(
                &mut app,
                Update::Manage(crate::manage::Event::Discovering("prod-k8s".into())),
            );
            app.tick(now + Duration::from_millis(400));
            apply(
                &mut app,
                Update::Manage(crate::manage::Event::Discovering("kind-dev".into())),
            );
            select(&mut app, crate::app::ListId::Clusters, "g:prod-k8s");
        }
        "providers" => {
            let e = app.run(Action::Providers);
            manage(&mut app, e);
            select(&mut app, crate::app::ListId::Providers, "p:prod-k8s");
        }
        "form_import_credentials" => {
            let e = app.run(Action::Tab(crate::app::Tab::Clusters));
            manage(&mut app, e);
            app.overlay = Some(crate::app::Overlay::Form(Box::new(
                crate::form::Form::import_credentials(
                    "kind-dev",
                    crate::manage::DiscKey {
                        kind: "redpanda".into(),
                        id: "redpanda/rp".into(),
                    },
                    "redpanda/rp",
                    kaf_core::provider::Missing::Password {
                        mechanism: "SCRAM-SHA-256".into(),
                    },
                ),
            )));
            typed(&mut app, "admin");
            key(&mut app, KeyCode::Tab);
            typed(&mut app, "hunter2");
        }
        "form_cluster_add" => {
            app.run(Action::Tab(crate::app::Tab::Clusters));
            app.overlay = Some(crate::app::Overlay::Form(Box::new(
                crate::form::Form::add_cluster(),
            )));
            typed(&mut app, "orders-dev");
            key(&mut app, KeyCode::Tab);
            typed(&mut app, "localhost:19092");
        }
        "form_cluster_remove" => {
            app.run(Action::Tab(crate::app::Tab::Clusters));
            app.overlay = Some(crate::app::Overlay::Form(Box::new(
                crate::form::Form::remove_cluster("k8s-dev", Some("kind-dev")),
            )));
            typed(&mut app, "k8s");
        }
        "form_provider_remove" => {
            let e = app.run(Action::Providers);
            manage(&mut app, e);
            app.overlay = Some(crate::app::Overlay::Form(Box::new(
                crate::form::Form::remove_provider("prod-k8s", 2),
            )));
        }
        "topics" => {
            for _ in 0..3 {
                key(&mut app, KeyCode::Down);
            }
        }
        "topics_filtered" => {
            key(&mut app, KeyCode::Char('/'));
            typed(&mut app, "ord");
        }
        "topics_empty" => {
            apply(&mut app, Update::Conn(ConnState::Connected { brokers: 1 }));
            apply(&mut app, Update::Topics(Ok(Vec::new())));
        }
        "topics_loading" => {
            app.tick(now + Duration::from_millis(400));
            app.started = now + Duration::from_millis(400);
        }
        "connect_error" => apply(
            &mut app,
            Update::Conn(ConnState::Failed(Failure::error(
                "network error: Connection refused (os error 111)",
                vec![
                    "Is a broker running at pkc-4r087.eu-central-1.aws.confluent.cloud:9092?"
                        .into(),
                    "Run `kaf doctor` for a step-by-step diagnosis.".into(),
                ],
            ))),
        ),
        "nodes" => {
            app.run(Action::Tab(crate::app::Tab::Nodes));
            app.toast(
                ToastKind::Success,
                "Copied b2-pkc-4r087.eu-central-1.aws.confluent.cloud:9092",
            );
        }
        "groups" => {
            app.run(Action::Tab(crate::app::Tab::Groups));
            key(&mut app, KeyCode::Char('s'));
            app.toasts.clear();
        }
        "group" | "group_members" => {
            let g = if name == "group" {
                "analytics"
            } else {
                "fraud-detector"
            };
            app.run(Action::OpenGroup(g.into()));
            apply(
                &mut app,
                Update::Group(g.into(), demo.group_with_history(g, T0)),
            );
            if name == "group_members" {
                key(&mut app, KeyCode::Tab);
            }
        }
        "topic" | "topic_config" | "topic_consumers" | "topic_unavailable" => {
            app.run(Action::OpenTopic("orders".into()));
            let detail = if name == "topic_unavailable" {
                Err(Failure::unavailable(
                    "Topic details (partitions, configs, consumers)",
                ))
            } else {
                demo.topic_at("orders", T0)
            };
            apply(&mut app, Update::Topic("orders".into(), detail));
            let tabs = match name {
                "topic_config" => 1,
                "topic_consumers" => 2,
                _ => 0,
            };
            for _ in 0..tabs {
                key(&mut app, KeyCode::Tab);
            }
            if name == "topic" {
                key(&mut app, KeyCode::Down);
            }
        }
        "messages" => {
            app.run(Action::Messages("orders".into()));
            apply(
                &mut app,
                Update::Records("orders".into(), Ok(Demo::records_at("orders", T0, 60))),
            );
            key(&mut app, KeyCode::Up);
            key(&mut app, KeyCode::Up);
        }
        "messages_fold" | "messages_find" => {
            app.run(Action::Messages("orders".into()));
            apply(
                &mut app,
                Update::Records("orders".into(), Ok(Demo::records_at("orders", T0, 60))),
            );
            key(&mut app, KeyCode::Up);
            key(&mut app, KeyCode::Up);
            if name == "messages_fold" {
                key(&mut app, KeyCode::Tab);
                key(&mut app, KeyCode::Down);
                key(&mut app, KeyCode::Down);
                key(&mut app, KeyCode::Down);
                key(&mut app, KeyCode::Down);
                key(&mut app, KeyCode::Down);
                key(&mut app, KeyCode::Enter);
                // Fold the shipping object too.
                for _ in 0..4 {
                    key(&mut app, KeyCode::Down);
                }
                key(&mut app, KeyCode::Enter);
            } else {
                key(&mut app, KeyCode::Char('/'));
                typed(&mut app, "cus-0042");
                key(&mut app, KeyCode::Enter);
                key(&mut app, KeyCode::Char('n'));
            }
        }
        "schemas" | "schemas_unconfigured" => {
            app.run(Action::Tab(crate::app::Tab::Schemas));
            if name == "schemas" {
                apply(&mut app, Update::Schemas(None, Ok(demo.schemas())));
                key(&mut app, KeyCode::Down);
            } else {
                apply(
                    &mut app,
                    Update::Schemas(
                        None,
                        Err(Failure::not_configured(
                            "This cluster has no Schema Registry configured.",
                            vec![
                                "Add schema-registry-url to the cluster in ~/.kaf/config.".into(),
                                "Confluent Cloud and Redpanda Cloud: `kaf config add` sets it up."
                                    .into(),
                            ],
                        )),
                    ),
                );
            }
        }
        "subject" | "subject_diff" | "subject_contract" | "schema_actions" => {
            app.run(Action::OpenSubject("orders-value".into()));
            apply(
                &mut app,
                Update::Subject("orders-value".into(), None, demo.subject("orders-value")),
            );
            match name {
                "subject_diff" => key(&mut app, KeyCode::Char('d')),
                "subject_contract" => key(&mut app, KeyCode::Char('i')),
                "schema_actions" => key(&mut app, KeyCode::Char('a')),
                _ => {}
            }
        }
        "form_produce" | "form_produce_schemas" => {
            app.run(Action::Messages("orders".into()));
            apply(
                &mut app,
                Update::Records("orders".into(), Ok(Demo::records_at("orders", T0, 60))),
            );
            key(&mut app, KeyCode::Char('c'));
            if name == "form_produce_schemas" {
                app.on_key(KeyEvent::new(KeyCode::Char('g'), KeyModifiers::CONTROL));
            }
        }
        "form_produce_invalid" => {
            app.run(Action::Messages("payments".into()));
            key(&mut app, KeyCode::Char('p'));
            typed(&mut app, "{\"id\": 7,");
        }
        "form_create" => {
            key(&mut app, KeyCode::Char('c'));
            typed(&mut app, "tui.shipments");
            key(&mut app, KeyCode::Tab);
            typed(&mut app, "6");
        }
        "form_delete" => {
            key(&mut app, KeyCode::Char('d'));
            typed(&mut app, "audit.lo");
        }
        "form_error" => {
            key(&mut app, KeyCode::Char('c'));
            typed(&mut app, "orders");
            let e = app.on_key(KeyEvent::new(KeyCode::Char('s'), KeyModifiers::CONTROL));
            let id = e.into_iter().find_map(|e| match e {
                crate::app::Effect::Request(crate::source::Request::Mutate(id, _)) => Some(id),
                _ => None,
            });
            apply(
                &mut app,
                Update::Mutated {
                    id: id.unwrap_or_default(),
                    verb: "create topic orders".into(),
                    result: Err(Failure::error(
                        "TOPIC_ALREADY_EXISTS: Topic 'orders' already exists.",
                        vec!["Pick another name, or open the existing topic from Topics.".into()],
                    )),
                },
            );
        }
        "plan" => {
            let g = "recommendations-trainer";
            app.run(Action::OpenGroup(g.into()));
            apply(
                &mut app,
                Update::Group(g.into(), demo.group_with_history(g, T0)),
            );
            key(&mut app, KeyCode::Char('o'));
            typed(&mut app, "-1h");
            let e = key_effects(&mut app, KeyCode::Enter);
            if let Some(crate::source::Request::PlanReset(id, spec)) =
                e.into_iter().find_map(|e| match e {
                    crate::app::Effect::Request(r) => Some(r),
                    _ => None,
                })
            {
                apply(
                    &mut app,
                    Update::ResetPlan(id, demo.plan_reset_at(&spec, T0)),
                );
            }
        }
        "partitions" => {
            app.run(Action::Messages("orders".into()));
            apply(
                &mut app,
                Update::Records("orders".into(), Ok(Demo::records_at("orders", T0, 30))),
            );
            key(&mut app, KeyCode::Char('P'));
            key(&mut app, KeyCode::Char('a'));
            key(&mut app, KeyCode::Char(' '));
            key(&mut app, KeyCode::Down);
            key(&mut app, KeyCode::Down);
            key(&mut app, KeyCode::Char(' '));
        }
        "read_only" => {
            key(&mut app, KeyCode::Char('d'));
        }
        "palette" => {
            app.on_key(KeyEvent::new(KeyCode::Char('k'), KeyModifiers::CONTROL));
            typed(&mut app, "pay");
        }
        "help" => {
            key(&mut app, KeyCode::Char('?'));
        }
        "help_clusters" => {
            let e = app.run(Action::Tab(crate::app::Tab::Clusters));
            manage(&mut app, e);
            select(
                &mut app,
                crate::app::ListId::Clusters,
                "f:kind-dev:redpanda:redpanda/rp",
            );
            key(&mut app, KeyCode::Char('?'));
        }
        _ => {}
    }
    if !matches!(name, "nodes" | "read_only") {
        app.toasts.clear();
    }
    if name == "clusters" {
        app.reach.insert("local".into(), Reach::Probing);
    }
    app
}

/// Renders screen `name` into a buffer of `width`×`height`.
pub fn render(name: &str, kind: ThemeKind, depth: ColorDepth, width: u16, height: u16) -> Buffer {
    let mut app = build(name, kind, depth);
    let area = Rect::new(0, 0, width, height);
    let mut buf = Buffer::empty(area);
    crate::ui::render(&mut app, area, &mut buf);
    // Second pass: views sync scroll positions during the first.
    let mut buf = Buffer::empty(area);
    crate::ui::render(&mut app, area, &mut buf);
    buf
}

fn color_name(c: Color) -> String {
    match c {
        Color::Rgb(r, g, b) => format!("#{r:02x}{g:02x}{b:02x}"),
        Color::Indexed(i) => format!("@{i}"),
        other => format!("{other:?}"),
    }
}

/// Text plus style runs, compact enough to review in a diff.
pub fn snapshot_text(buf: &Buffer) -> String {
    let a = buf.area;
    let mut out = String::new();
    for y in 0..a.height {
        let mut line = String::new();
        let mut skip = 0;
        for x in 0..a.width {
            if skip > 0 {
                skip -= 1;
                continue;
            }
            let sym = buf[(x, y)].symbol();
            skip = unicode_width::UnicodeWidthStr::width(sym).saturating_sub(1);
            line.push_str(sym);
        }
        let _ = writeln!(out, "{}", line.trim_end());
    }
    out.push_str("--- styles (row: from-to fg bg modifiers) ---\n");
    for y in 0..a.height {
        let mut runs: Vec<(u16, u16, String)> = Vec::new();
        for x in 0..a.width {
            let c = &buf[(x, y)];
            let mut st = format!("{} {}", color_name(c.fg), color_name(c.bg));
            if c.modifier != Modifier::empty() {
                let _ = write!(st, " {:?}", c.modifier);
            }
            match runs.last_mut() {
                Some((_, end, s)) if *s == st => *end = x,
                _ => runs.push((x, x, st)),
            }
        }
        if runs.len() == 1 && runs[0].2 == "Reset Reset" {
            continue;
        }
        let _ = write!(out, "{y:>2}:");
        for (from, to, st) in runs.iter().filter(|r| r.2 != "Reset Reset") {
            let _ = write!(out, " {from}-{to} {st};");
        }
        out.push('\n');
    }
    out
}

/// The buffer as an HTML page (for visual review in a browser).
pub fn to_html(buf: &Buffer, title: &str, page_bg: &str, page_fg: &str) -> String {
    let a = buf.area;
    let mut out = format!(
        "<section><h3>{title}</h3><pre style=\"background:{page_bg};color:{page_fg};font:14px/1.2 'JetBrains Mono',monospace;padding:8px;display:inline-block\">"
    );
    for y in 0..a.height {
        for x in 0..a.width {
            let c = &buf[(x, y)];
            let sym = c.symbol();
            if sym.is_empty() {
                continue;
            }
            let mut css = String::new();
            let fg = |col: Color| match col {
                Color::Rgb(r, g, b) => Some(format!("#{r:02x}{g:02x}{b:02x}")),
                Color::Reset => None,
                _ => Some("#ff00ff".into()),
            };
            let (mut f, mut b) = (fg(c.fg), fg(c.bg));
            if c.modifier.contains(Modifier::REVERSED) {
                std::mem::swap(&mut f, &mut b);
                f = f.or(Some(page_bg.into()));
                b = b.or(Some(page_fg.into()));
            }
            if let Some(f) = f {
                let _ = write!(css, "color:{f};");
            }
            if let Some(b) = b {
                let _ = write!(css, "background:{b};");
            }
            if c.modifier.contains(Modifier::BOLD) {
                css.push_str("font-weight:bold;");
            }
            if c.modifier.contains(Modifier::DIM) {
                css.push_str("opacity:.6;");
            }
            if c.modifier.contains(Modifier::ITALIC) {
                css.push_str("font-style:italic;");
            }
            if c.modifier.contains(Modifier::UNDERLINED) {
                css.push_str("text-decoration:underline;");
            }
            let esc = sym
                .replace('&', "&amp;")
                .replace('<', "&lt;")
                .replace('>', "&gt;");
            if css.is_empty() {
                out.push_str(&esc);
            } else {
                let _ = write!(out, "<span style=\"{css}\">{esc}</span>");
            }
        }
        out.push('\n');
    }
    out.push_str("</pre></section>");
    out
}
