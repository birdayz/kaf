//! Snapshot tests of every view: styled buffers rendered with ratatui's
//! TestBackend, in the dark and light themes, at 80×24 and 160×48
//! (RFC 0003 "Testing"). Snapshots hold the text plus style runs (colors and
//! modifiers), so color regressions show up in review.
//!
//! Update with `INSTA_UPDATE=always cargo test -p kaf-tui --test snapshots`
//! (or `cargo insta review`).

use kaf_design::{ColorDepth, ThemeKind};
use kaf_tui::screens;
use kaf_tui::theme::{IconSet, Styles};
use ratatui::Terminal;
use ratatui::backend::TestBackend;
use ratatui::buffer::{Buffer, CellWidth};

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

fn render_styles(name: &str, styles: Styles, w: u16, h: u16) -> Buffer {
    let mut app = screens::build_with(name, styles);
    let mut term = Terminal::new(TestBackend::new(w, h)).expect("test backend");
    for _ in 0..2 {
        term.draw(|f| {
            let area = f.area();
            kaf_tui::ui::render(&mut app, area, f.buffer_mut());
        })
        .expect("draw");
    }
    term.backend().buffer().clone()
}

/// `ui.icons: ascii` leaves only ASCII on screen (RFC 0003 "Iconography").
#[test]
fn ascii_icons_use_only_ascii() {
    let styles = Styles::new(ThemeKind::Dark, ColorDepth::TrueColor).with_icons(IconSet::Ascii);
    let mut settings = insta::Settings::clone_current();
    settings.set_prepend_module_to_snapshot(false);
    settings.bind(|| {
        for name in ["topics", "group", "messages", "subject_diff", "form_delete"] {
            let buf = render_styles(name, styles, 100, 30);
            let text = screens::snapshot_text(&buf);
            let screen = text.split("--- styles").next().unwrap_or_default();
            if let Some(bad) = screen.chars().find(|c| !c.is_ascii() && *c != '\n') {
                // Only user data may be non-ASCII; the demo has none.
                panic!("{name}: non-ASCII {bad:?} in ASCII mode\n{screen}");
            }
            insta::assert_snapshot!(format!("{name}_ascii_100x30"), screen);
        }
    });
}

/// Nerd Font glyphs are opt-in and only change icons, never the layout.
#[test]
fn nerd_icons_add_tab_glyphs() {
    let styles = Styles::new(ThemeKind::Dark, ColorDepth::TrueColor).with_icons(IconSet::Nerd);
    let buf = render_styles("topics", styles, 120, 30);
    let text = screens::snapshot_text(&buf);
    assert!(
        text.contains('\u{f1c0}') && text.contains('\u{f233}'),
        "{text}"
    );
    let plain = render_styles(
        "topics",
        Styles::new(ThemeKind::Dark, ColorDepth::TrueColor),
        120,
        30,
    );
    assert!(!screens::snapshot_text(&plain).contains('\u{f1c0}'));
}

/// OSC 8 links wrap the cells of a region and keep their width (so the frame
/// diff stays correct).
#[test]
fn hyperlinks_wrap_cells_when_enabled() {
    let styles = Styles::new(ThemeKind::Dark, ColorDepth::TrueColor);
    let mut app = screens::build_with("clusters", styles);
    app.links_enabled = true;
    let area = ratatui::layout::Rect::new(0, 0, 130, 30);
    let mut buf = Buffer::empty(area);
    kaf_tui::ui::render(&mut app, area, &mut buf);
    let linked: Vec<_> = buf
        .content()
        .iter()
        .filter(|c| c.symbol().starts_with("\x1b]8;;https://"))
        .collect();
    assert!(
        !linked.is_empty(),
        "the console link of the selected cluster"
    );
    assert!(
        linked
            .iter()
            .all(|c| c.symbol().ends_with("\x1b]8;;\x1b\\"))
    );
    assert!(
        linked.iter().all(|c| c.cell_width() == 1),
        "forced width keeps ratatui's diff aligned"
    );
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

fn draw(app: &mut kaf_tui::app::App, w: u16, h: u16) {
    let mut term = Terminal::new(TestBackend::new(w, h)).expect("test backend");
    for _ in 0..2 {
        term.draw(|f| {
            let area = f.area();
            kaf_tui::ui::render(app, area, f.buffer_mut());
        })
        .expect("draw");
    }
}

/// The empty palette drew ten rows past the popup on 12-14 rows.
#[test]
fn empty_palette_on_short_terminals_never_panics() {
    use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
    for h in 12..=16 {
        let mut app = screens::build("topics", ThemeKind::Dark, ColorDepth::TrueColor);
        app.on_key(KeyEvent::new(KeyCode::Char('k'), KeyModifiers::CONTROL));
        draw(&mut app, 40, h);
    }
}

/// The reset overlay and the group behind it must use the same demo time.
#[test]
fn plan_uses_the_offsets_on_screen() {
    let app = screens::build("plan", ThemeKind::Dark, ColorDepth::TrueColor);
    let Some(kaf_tui::app::Overlay::Plan(p)) = app.overlay else {
        panic!("expected a reset preview");
    };
    let group = app.group.unwrap().1.data.unwrap();
    assert_eq!(p.plan.group, group.name);
    assert_eq!(p.plan.rows.len(), group.offsets.len());
    assert!(!p.plan.rows.is_empty());
    for row in p.plan.rows {
        let offset = group
            .offsets
            .iter()
            .find(|o| o.topic == row.topic && o.partition == row.partition)
            .unwrap();
        assert_eq!(row.current, offset.committed);
        assert_eq!(row.end, offset.end);
    }
}

/// The plan's apply error wrote below the clamped popup.
#[test]
fn plan_with_error_on_short_terminals_never_panics() {
    for h in 12..=16 {
        let mut app = screens::build("plan", ThemeKind::Dark, ColorDepth::TrueColor);
        if let Some(kaf_tui::app::Overlay::Plan(p)) = &mut app.overlay {
            p.error = Some(("boom".into(), vec!["one".into(), "two".into()]));
        }
        draw(&mut app, 60, h);
    }
}
