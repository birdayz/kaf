//! kaf desktop app: gpui spike (RFC 0003 "Spikes"). Throwaway code.
//!
//! Usage: kaf-app-gpui [--config PATH | KAF_CONFIG=PATH] [--synthetic] [--topics N] [--records N] [--rate N]
//!                     [--groups N] [--subjects N] [--registry-fault down|401|503|garbage|missing]
//!                     [--dark|--light] [--bench startup|scroll|tail]
//!                     [--via URL | KAF_VIA]
//!                     [--cluster NAME] [--view topics|groups|schemas] [--open TOPIC]
//!                     [--group NAME] [--subject NAME[@VERSION]] [--dialog reset|delete-offsets|delete-group]
//!                     [--reset-to TARGET] [--diff unified|split] [--palette]

mod admin;
mod app;
mod assets;
mod input;
#[cfg(test)]
mod it;
mod json;
mod model;
mod prefs;
mod source;
mod store;
mod synth;
mod theme;

use std::time::Instant;

use gpui::{App, Bounds, WindowBounds, WindowOptions, prelude::*, px, size};

use crate::app::{Bench, Initial, KafApp};
use crate::source::{Mode, SyntheticOpts};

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

const HELP: &str =
    "kaf-app-gpui [--via k8s://[ctx]/[ns]|ssh://[user@]host[:port]|socks5://host:port|direct] [--synthetic] [--topics N] [--records N] [--rate N] [--groups N] [--subjects N]
              [--registry-fault down|401|503|garbage|missing] [--dark|--light] [--bench startup|scroll|tail]
              [--cluster NAME] [--view topics|groups|schemas] [--open TOPIC] [--group NAME]
              [--subject NAME[@VERSION]] [--dialog reset|delete-offsets|delete-group]
              [--reset-to TARGET] [--diff unified|split] [--palette]";

fn main() {
    let process_start = Instant::now();
    let mut synthetic = false;
    let mut opts = SyntheticOpts {
        topics: 10_000,
        records: 1_000_000,
        rate: 5_000,
        groups: 5_200,
        subjects: 5_000,
        fault: None,
    };
    let mut bench = Bench::None;
    let mut config: Option<std::path::PathBuf> = std::env::var_os("KAF_CONFIG")
        .filter(|v| !v.is_empty())
        .map(Into::into);
    let mut via: Option<String> = std::env::var("KAF_VIA").ok().filter(|v| !v.is_empty());
    let mut initial = Initial::default();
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
            "--config" => {
                config = args.next().map(Into::into);
                if config.is_none() {
                    eprintln!("kaf-app-gpui: --config needs a path");
                    std::process::exit(2);
                }
            }
            "--via" => {
                via = args.next();
                if via.is_none() {
                    eprintln!("kaf-app-gpui: --via needs a URL");
                    std::process::exit(2);
                }
            }
            "--topics" => opts.topics = num("--topics"),
            "--records" => opts.records = num("--records"),
            "--rate" => opts.rate = num("--rate") as u32,
            "--groups" => opts.groups = num("--groups"),
            "--subjects" => opts.subjects = num("--subjects"),
            "--registry-fault" => {
                opts.fault = match args.next().as_deref() {
                    Some("down") => Some(admin::RegistryFault::Down),
                    Some("401") => Some(admin::RegistryFault::Unauthorized),
                    Some("missing") => Some(admin::RegistryFault::Missing),
                    Some("503") => Some(admin::RegistryFault::Unavailable),
                    Some("garbage") => Some(admin::RegistryFault::Garbage),
                    _ => {
                        eprintln!("kaf-app-gpui: --registry-fault down|401|503|garbage|missing");
                        std::process::exit(2)
                    }
                }
            }
            "--open" => initial.topic = args.next(),
            "--cluster" => initial.cluster = args.next(),
            "--view" => initial.view = args.next(),
            "--group" => initial.group = args.next(),
            "--dialog" => initial.dialog = args.next(),
            "--reset-to" => initial.reset_to = args.next(),
            "--diff" => initial.diff = args.next(),
            "--subject" => {
                initial.subject = args.next().map(|s| match s.rsplit_once('@') {
                    Some((n, v)) => (n.to_string(), v.parse().ok()),
                    None => (s, None),
                })
            }
            "--palette" => initial.palette = true,
            "--dark" => initial.theme = Some(theme::Mode::Dark),
            "--light" => initial.theme = Some(theme::Mode::Light),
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
                println!("{HELP}");
                return;
            }
            other => {
                eprintln!("kaf-app-gpui: unknown argument {other:?} (see --help)");
                std::process::exit(2)
            }
        }
    }
    // An unparsable --via must stop the app: it would otherwise be ignored per cluster.
    if let Some(v) = &via {
        if let Err(e) = v.parse::<kaf_core::via::Via>() {
            eprintln!("kaf-app-gpui: --via: {e}");
            std::process::exit(2);
        }
        if synthetic {
            eprintln!("kaf-app-gpui: --via has no effect with --synthetic");
            std::process::exit(2);
        }
    }
    let backend = source::start(
        if synthetic {
            Mode::Synthetic(opts)
        } else {
            Mode::Kafka
        },
        config,
        via,
    );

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
                cx.set_global(app::initial_theme(window, initial.theme));
                cx.new(|cx| {
                    let palette = initial.palette;
                    let mut app = KafApp::new(
                        backend,
                        synthetic,
                        bench,
                        process_start,
                        initial,
                        window,
                        cx,
                    );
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
