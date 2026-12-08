//! kaf desktop app: gpui spike (RFC 0003 "Spikes"). Throwaway code.
//!
//! Usage: kaf-app-gpui [--synthetic] [--topics N] [--records N] [--rate N]
//!                     [--dark|--light] [--bench startup|scroll|tail]

mod app;
mod assets;
mod input;
mod json;
mod source;
mod store;
mod theme;

use std::time::Instant;

use gpui::{App, Bounds, WindowBounds, WindowOptions, prelude::*, px, size};

use crate::app::{Bench, KafApp};

/// gpui's `secondary-` modifier needs an OS at parse time that
/// `KeyBinding::new` does not pass, so map it here (Cmd on macOS, Ctrl elsewhere).
pub fn platform_key(k: &str) -> &'static str {
    let m = if cfg!(target_os = "macos") {
        "cmd"
    } else {
        "ctrl"
    };
    Box::leak(k.replace("secondary", m).into_boxed_str())
}
use crate::source::{Mode, SyntheticOpts};

fn main() {
    let process_start = Instant::now();
    let mut synthetic = false;
    let mut opts = SyntheticOpts {
        topics: 10_000,
        records: 1_000_000,
        rate: 5_000,
    };
    let mut forced = None;
    let mut bench = Bench::None;
    let mut open: Option<String> = None;
    let mut palette = false;
    let mut args = std::env::args().skip(1);
    while let Some(a) = args.next() {
        let mut num = |what: &str| -> usize {
            args.next()
                .and_then(|v| v.replace('_', "").parse().ok())
                .unwrap_or_else(|| {
                    eprintln!("kaf-app-gpui: {what} needs a number");
                    std::process::exit(2)
                })
        };
        match a.as_str() {
            "--synthetic" => synthetic = true,
            "--topics" => opts.topics = num("--topics"),
            "--records" => opts.records = num("--records"),
            "--rate" => opts.rate = num("--rate") as u32,
            "--open" => open = args.next(),
            "--palette" => palette = true,
            "--dark" => forced = Some(theme::Mode::Dark),
            "--light" => forced = Some(theme::Mode::Light),
            "--bench" => {
                bench = match args.next().as_deref() {
                    Some("startup") => Bench::Startup,
                    Some("scroll") => Bench::Scroll,
                    Some("tail") => Bench::Tail,
                    _ => {
                        eprintln!("kaf-app-gpui: --bench startup|scroll|tail");
                        std::process::exit(2)
                    }
                }
            }
            "-h" | "--help" => {
                println!(
                    "kaf-app-gpui [--synthetic] [--topics N] [--records N] [--rate N] [--dark|--light] [--bench startup|scroll|tail]"
                );
                return;
            }
            other => {
                eprintln!("kaf-app-gpui: unknown argument {other:?} (see --help)");
                std::process::exit(2)
            }
        }
    }
    let backend = source::start(if synthetic {
        Mode::Synthetic(opts)
    } else {
        Mode::Kafka
    });

    gpui_platform::application().run(move |cx: &mut App| {
        assets::load_fonts(cx);
        input::bind_keys(cx);
        app::bind_keys(cx);
        cx.set_global(theme::Theme::dark());
        let bounds = Bounds::centered(None, size(px(1440.), px(900.)), cx);
        let window = cx.open_window(
            WindowOptions {
                window_bounds: Some(WindowBounds::Windowed(bounds)),
                titlebar: Some(gpui::TitlebarOptions {
                    title: Some("kaf".into()),
                    ..Default::default()
                }),
                app_id: Some("kaf-app-gpui".into()),
                window_min_size: Some(size(px(900.), px(560.))),
                ..Default::default()
            },
            |window, cx| {
                cx.set_global(app::initial_theme(window, forced));
                cx.new(|cx| {
                    let mut app = KafApp::new(
                        backend,
                        synthetic,
                        bench,
                        process_start,
                        forced.is_some(),
                        window,
                        cx,
                    );
                    if open.is_some() {
                        app.auto_open = open;
                    }
                    if palette {
                        app.open_palette(window, cx);
                    }
                    app
                })
            },
        );
        if let Err(e) = window {
            eprintln!("kaf-app-gpui: cannot open window: {e:#}");
            cx.quit();
        }
        if std::env::var_os("KAF_DEBUG_KEYS").is_some() {
            cx.observe_keystrokes(|e, _, _| {
                eprintln!(
                    "key: {:?} action={:?}",
                    e.keystroke,
                    e.action.as_ref().map(|a| a.name())
                )
            })
            .detach();
        }
        cx.activate(true);
    });
}
