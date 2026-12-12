//! The Clusters view: configured routes never show proxy passwords, and the
//! console hyperlink is only drawn where the whole address is visible.

use std::time::Instant;

use kaf_core::config::Config;
use kaf_design::{ColorDepth, ThemeKind};
use kaf_tui::app::{Action, App, Init, Tab};
use kaf_tui::model::Reach;
use kaf_tui::theme::Styles;
use ratatui::buffer::Buffer;
use ratatui::layout::Rect;

const CONFIG: &str = r#"
clusters:
  - name: cloud
    brokers: ["pkc-12345.us-east-1.aws.confluent.cloud:9092"]
    provider: confluent
    via: "socks5://me:s3cret@proxy.internal:1080"
  - name: broken
    brokers: ["localhost:9092"]
    via: "ftp://user:hunter2@somewhere"
  - name: plain
    brokers: ["localhost:9093"]
"#;

const CONSOLE: &str = "https://confluent.cloud/";

fn config() -> Config {
    Config::parse(CONFIG).expect("config")
}

fn app() -> App {
    let mut app = App::new(Init {
        styles: Styles::new(ThemeKind::Dark, ColorDepth::TrueColor),
        demo: false,
        clusters: kaf_tui::cluster_rows(&config()),
        cluster: "elsewhere".into(),
        now: Instant::now(),
    });
    app.links_enabled = true;
    app.reach.insert("cloud".into(), Reach::Tunneled);
    app.run(Action::Tab(Tab::Clusters));
    app
}

fn render(app: &mut App, width: u16, height: u16) -> Buffer {
    let area = Rect::new(0, 0, width, height);
    // Second pass: views settle their scroll position on the first.
    let mut buf = Buffer::empty(area);
    kaf_tui::ui::render(app, area, &mut buf);
    let mut buf = Buffer::empty(area);
    kaf_tui::ui::render(app, area, &mut buf);
    buf
}

/// The cell's character, and whether an OSC 8 hyperlink wraps it.
fn cell_char(sym: &str) -> (String, bool) {
    match sym.strip_prefix("\x1b]8;;") {
        Some(rest) => {
            let after = rest.split_once("\x1b\\").map_or("", |(_, s)| s);
            let ch = after.split("\x1b").next().unwrap_or_default();
            (ch.to_string(), true)
        }
        None => (sym.to_string(), false),
    }
}

/// Per row: the visible text and the characters inside hyperlinks.
fn rows(buf: &Buffer) -> Vec<(String, String)> {
    (0..buf.area.height)
        .map(|y| {
            let (mut text, mut linked) = (String::new(), String::new());
            for x in 0..buf.area.width {
                let (c, is_link) = cell_char(buf[(x, y)].symbol());
                text.push_str(&c);
                if is_link {
                    linked.push_str(&c);
                }
            }
            (text, linked)
        })
        .collect()
}

#[test]
fn cluster_rows_redact_proxy_passwords() {
    let rows = kaf_tui::cluster_rows(&config());
    assert_eq!(
        rows[0].via.as_deref(),
        Some("socks5://me:***@proxy.internal:1080")
    );
    // A route that does not parse is never echoed.
    assert_eq!(rows[1].via.as_deref(), Some("[invalid via]"));
    assert_eq!(rows[2].via, None);
    let dump = format!("{rows:?}");
    assert!(
        !dump.contains("s3cret") && !dump.contains("hunter2"),
        "{dump}"
    );
}

#[test]
fn the_clusters_view_never_shows_a_proxy_password() {
    let mut app = app();
    let mut shown = String::new();
    for width in [80, 120, 200] {
        for (text, _) in rows(&render(&mut app, width, 24)) {
            shown.push_str(&text);
            shown.push('\n');
        }
    }
    assert!(
        !shown.contains("s3cret") && !shown.contains("hunter2"),
        "{shown}"
    );
    assert!(
        shown.contains("me:***@proxy.internal:1080"),
        "the tunnel is shown, redacted:\n{shown}"
    );
}

#[test]
fn the_console_link_covers_exactly_the_visible_address() {
    let mut app = app();
    let (mut with_link, mut without_link) = (0, 0);
    for width in 40..=220 {
        let rows = rows(&render(&mut app, width, 24));
        let visible = rows.iter().any(|(text, _)| text.contains(CONSOLE));
        let linked: Vec<&str> = rows
            .iter()
            .map(|(_, linked)| linked.as_str())
            .filter(|l| !l.is_empty())
            .collect();
        if visible {
            // The hit box is exactly the address: no cell more or less.
            assert_eq!(linked, vec![CONSOLE], "width {width}");
            with_link += 1;
        } else {
            // A truncated address must not be a link (it would open a
            // wrong URL when clicked).
            assert!(linked.is_empty(), "width {width}: {linked:?}");
            without_link += 1;
        }
    }
    assert!(with_link > 0, "wide terminals link the console");
    assert!(without_link > 0, "narrow terminals drop it");
}
