//! Snapshot tests of every view: styled buffers rendered with ratatui's
//! TestBackend, in the dark and light themes, at 80×24 and 160×48
//! (RFC 0003 "Testing"). Snapshots hold the text plus style runs (colors and
//! modifiers), so color regressions show up in review.
//!
//! Update with `INSTA_UPDATE=always cargo test -p kaf-tui --test snapshots`
//! (or `cargo insta review`).

use kaf_design::{ColorDepth, ThemeKind};
use kaf_tui::screens;
use ratatui::Terminal;
use ratatui::backend::TestBackend;

fn render(name: &str, kind: ThemeKind, depth: ColorDepth, w: u16, h: u16) -> String {
    let mut app = screens::build(name, kind, depth);
    let mut term = Terminal::new(TestBackend::new(w, h)).expect("test backend");
    // Two frames: views settle scroll positions on the first.
    for _ in 0..2 {
        term.draw(|f| {
            let area = f.area();
            kaf_tui::ui::render(&mut app, area, f.buffer_mut());
        })
        .expect("draw");
    }
    screens::snapshot_text(term.backend().buffer())
}

#[test]
fn every_view_in_both_themes_and_sizes() {
    let mut settings = insta::Settings::clone_current();
    settings.set_prepend_module_to_snapshot(false);
    settings.bind(|| {
        for name in screens::NAMES {
            for kind in [ThemeKind::Dark, ThemeKind::Light] {
                for (w, h) in [(80, 24), (160, 48)] {
                    let snap = render(name, kind, ColorDepth::TrueColor, w, h);
                    insta::assert_snapshot!(format!("{name}_{}_{w}x{h}", kind.as_str()), snap);
                }
            }
        }
    });
}

/// NO_COLOR and 16-color terminals stay usable (RFC 0003 accessibility).
#[test]
fn monochrome_and_ansi16() {
    let mut settings = insta::Settings::clone_current();
    settings.set_prepend_module_to_snapshot(false);
    settings.bind(|| {
        for name in ["topics", "group"] {
            let mono = render(name, ThemeKind::Dark, ColorDepth::None, 80, 24);
            assert!(!mono.contains('#'), "no truecolor in monochrome: {name}");
            insta::assert_snapshot!(format!("{name}_no_color_80x24"), mono);
            insta::assert_snapshot!(
                format!("{name}_ansi16_80x24"),
                render(name, ThemeKind::Dark, ColorDepth::Ansi16, 80, 24)
            );
        }
    });
}

#[test]
fn tiny_and_odd_sizes_never_panic() {
    for name in screens::NAMES {
        for (w, h) in [
            (1, 1),
            (20, 5),
            (39, 11),
            (40, 12),
            (60, 15),
            (81, 25),
            (300, 80),
        ] {
            let _ = render(name, ThemeKind::Dark, ColorDepth::TrueColor, w, h);
        }
    }
}
