//! Prints a screen as plain text: `cargo run -p kaf-tui --example screen_text -- topics 80 24 [light]`.

use kaf_design::{ColorDepth, ThemeKind};

fn main() {
    let a: Vec<String> = std::env::args().skip(1).collect();
    let name = a.first().map_or("topics", String::as_str);
    let w = a.get(1).and_then(|v| v.parse().ok()).unwrap_or(80);
    let h = a.get(2).and_then(|v| v.parse().ok()).unwrap_or(24);
    let kind = if a.get(3).is_some_and(|v| v == "light") {
        ThemeKind::Light
    } else {
        ThemeKind::Dark
    };
    let buf = kaf_tui::screens::render(name, kind, ColorDepth::TrueColor, w, h);
    let text = kaf_tui::screens::snapshot_text(&buf);
    print!("{}", text.split("--- styles").next().unwrap_or_default());
}
