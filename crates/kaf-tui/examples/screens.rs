//! Renders every screen in both themes at 80×24 and 160×48 to an HTML page
//! for visual review: `cargo run -p kaf-tui --example screens -- out.html`.

use kaf_design::{ColorDepth, DARK, LIGHT, ThemeKind};
use kaf_tui::screens;

fn main() -> std::io::Result<()> {
    let out = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "screens.html".into());
    let only: Vec<String> = std::env::args().skip(2).collect();
    let mut html =
        String::from("<!doctype html><meta charset=utf-8><body style=\"background:#888\">");
    for name in screens::NAMES {
        if !only.is_empty() && !only.iter().any(|o| o == name) {
            continue;
        }
        for (kind, t) in [(ThemeKind::Dark, &DARK), (ThemeKind::Light, &LIGHT)] {
            for (w, h) in [(80, 24), (160, 48)] {
                let buf = screens::render(name, kind, ColorDepth::TrueColor, w, h);
                html.push_str(&screens::to_html(
                    &buf,
                    &format!("{name} · {} · {w}×{h}", kind.as_str()),
                    &t.bg.rgb.hex(),
                    &t.text.rgb.hex(),
                ));
            }
        }
    }
    std::fs::write(&out, html)
}
