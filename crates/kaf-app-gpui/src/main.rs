//! Native kaf desktop app (GPUI, RFC 0003).
//!
//! Usage: kaf-desktop [--config PATH | KAF_CONFIG=PATH] [--synthetic] [--topics N] [--records N] [--rate N]
//!                     [--groups N] [--subjects N] [--registry-fault down|401|503|garbage|missing]
//!                     [--dark|--light] [--bench startup|scroll|tail]
//!                     [--via URL | KAF_VIA]  (see --help)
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

use std::cell::Cell;
use std::process::ExitCode;
use std::rc::Rc;
use std::time::Instant;

use clap::Parser as _;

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

/// Parses a count; `_` separators are allowed (`1_000_000`). Overflow is an error.
fn number<T: std::str::FromStr>(v: &str) -> Result<T, String> {
    let digits = v.replace('_', "");
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return Err(format!("{v:?} is not a non-negative number"));
    }
    digits.parse().map_err(|_| format!("{v:?} is out of range"))
}

fn non_empty(v: &str) -> Result<String, String> {
    if v.trim().is_empty() {
        Err("value must not be empty".into())
    } else {
        Ok(v.to_string())
    }
}

/// `NAME[@VERSION]`; VERSION is a number or `latest`.
fn subject(v: &str) -> Result<(String, Option<i32>), String> {
    let (name, version) = match v.rsplit_once('@') {
        Some((n, "latest")) => (n, None),
        Some((n, ver)) => (
            n,
            Some(
                ver.parse::<i32>()
                    .map_err(|_| format!("bad subject version {ver:?}"))?,
            ),
        ),
        None => (v, None),
    };
    non_empty(name).map(|n| (n, version))
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum FaultArg {
    Down,
    #[value(name = "401")]
    Unauthorized,
    #[value(name = "503")]
    Unavailable,
    Garbage,
    Missing,
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum BenchArg {
    Startup,
    Scroll,
    Tail,
}

/// Browse Kafka clusters, inspect records, produce messages and manage schemas.
///
/// Opens the current cluster from the kaf config. Use --synthetic to try the
/// desktop app without connecting to a broker.
#[derive(clap::Parser)]
#[command(name = "kaf-desktop", bin_name = "kaf-desktop", version)]
struct Cli {
    /// Print the licenses for bundled fonts and icons
    #[arg(long)]
    licenses: bool,
    /// Config file path (env: KAF_CONFIG)
    #[arg(long, value_name = "PATH", value_parser = non_empty)]
    config: Option<String>,
    /// Route: k8s://[ctx]/[ns], ssh://[user@]host[:port], socks5://host:port or direct (env: KAF_VIA)
    #[arg(long, value_name = "URL", value_parser = non_empty)]
    via: Option<String>,
    /// Use generated data instead of a real cluster
    #[arg(long)]
    synthetic: bool,
    /// Synthetic topics (underscores allowed)
    #[arg(long, value_name = "N", value_parser = number::<usize>, default_value = "10000")]
    topics: usize,
    /// Synthetic records
    #[arg(long, value_name = "N", value_parser = number::<usize>, default_value = "1000000")]
    records: usize,
    /// Synthetic live records per second
    #[arg(long, value_name = "N", value_parser = number::<u32>, default_value = "5000")]
    rate: u32,
    /// Synthetic consumer groups
    #[arg(long, value_name = "N", value_parser = number::<usize>, default_value = "5200")]
    groups: usize,
    /// Synthetic schema subjects
    #[arg(long, value_name = "N", value_parser = number::<usize>, default_value = "5000")]
    subjects: usize,
    /// Simulate a schema registry failure
    #[arg(long, value_name = "FAULT", value_enum)]
    registry_fault: Option<FaultArg>,
    /// Dark theme
    #[arg(long, conflicts_with = "light")]
    dark: bool,
    /// Light theme
    #[arg(long)]
    light: bool,
    /// Run a benchmark
    #[arg(long, value_name = "NAME", value_enum)]
    bench: Option<BenchArg>,
    /// Open this cluster (env: KAF_CLUSTER)
    #[arg(short = 'c', long, value_name = "NAME", value_parser = non_empty)]
    cluster: Option<String>,
    /// Start in this view: topics|groups|schemas
    #[arg(long, value_name = "VIEW", value_parser = ["topics", "groups", "schemas"])]
    view: Option<String>,
    /// Open this topic
    #[arg(long, value_name = "TOPIC", value_parser = non_empty)]
    open: Option<String>,
    /// Open this consumer group
    #[arg(long, value_name = "NAME", value_parser = non_empty)]
    group: Option<String>,
    /// Open this subject, NAME[@VERSION]
    #[arg(long, value_name = "NAME[@VERSION]", value_parser = subject)]
    subject: Option<(String, Option<i32>)>,
    /// Open a dialog: reset|delete-offsets|delete-group
    #[arg(long, value_name = "DIALOG", value_parser = ["reset", "delete-offsets", "delete-group"])]
    dialog: Option<String>,
    /// Offset reset target
    #[arg(long, value_name = "TARGET", value_parser = non_empty)]
    reset_to: Option<String>,
    /// Schema diff mode: unified|split
    #[arg(long, value_name = "MODE", value_parser = ["unified", "split"])]
    diff: Option<String>,
    /// Open the command palette
    #[arg(long)]
    palette: bool,
}

/// Parsed launch options.
struct Launch {
    synthetic: bool,
    opts: SyntheticOpts,
    bench: Bench,
    config: Option<std::path::PathBuf>,
    via: Option<String>,
    initial: Initial,
}

fn launch(cli: Cli, env: impl Fn(&str) -> Option<std::ffi::OsString>) -> Result<Launch, String> {
    // A dock or desktop entry can start the app without going through the CLI launcher.
    if !cli.synthetic {
        for name in [
            "KAF_BROKERS",
            "KAF_SCHEMA_REGISTRY",
            "KAF_KUBE_CONTEXT",
            "KAF_KUBE_NAMESPACE",
        ] {
            if env(name).is_some_and(|v| !v.is_empty()) {
                return Err(format!(
                    "unset {name} and use a saved cluster with --cluster NAME"
                ));
            }
        }
        if env("KAF_KUBECTL_PLUGIN").is_some_and(|v| v == "1") {
            return Err(
                "kaf desktop does not run as a kubectl plugin; run `kaf desktop` and import the cluster in its sidebar"
                    .into(),
            );
        }
    }
    // Never silently switch to the default cluster or route for invalid environment data.
    let setting = |arg: Option<String>, name: &str| {
        if arg.is_some() {
            return Ok(arg);
        }
        env(name)
            .filter(|v| !v.is_empty())
            .map(|v| {
                v.into_string()
                    .map_err(|_| format!("{name} must be valid UTF-8"))
            })
            .transpose()
    };
    let via = setting(cli.via, "KAF_VIA")?;
    // An unparsable --via must stop the app: it would otherwise be ignored per cluster.
    if let Some(v) = &via {
        v.parse::<kaf_core::via::Via>()
            .map_err(|e| format!("--via: {e}"))?;
        if cli.synthetic {
            return Err("--via has no effect with --synthetic".into());
        }
    }
    // Only the scroll benchmark can target something other than a topic.
    // Reject incompatible targets before opening a window that could never finish.
    if let Some(bench) = cli.bench {
        let other_view =
            matches!(cli.view.as_deref(), Some("groups" | "schemas")) || cli.group.is_some();
        if cli.subject.is_some()
            || cli.dialog.is_some()
            || (other_view && (cli.open.is_some() || !matches!(bench, BenchArg::Scroll)))
            || (cli.group.is_some() && matches!(cli.view.as_deref(), Some("topics" | "schemas")))
        {
            return Err("invalid benchmark target; use --open TOPIC, or --bench scroll with --view groups or --view schemas".into());
        }
    }
    let fault = cli.registry_fault.map(|f| match f {
        FaultArg::Down => admin::RegistryFault::Down,
        FaultArg::Unauthorized => admin::RegistryFault::Unauthorized,
        FaultArg::Unavailable => admin::RegistryFault::Unavailable,
        FaultArg::Garbage => admin::RegistryFault::Garbage,
        FaultArg::Missing => admin::RegistryFault::Missing,
    });
    Ok(Launch {
        synthetic: cli.synthetic,
        opts: SyntheticOpts {
            topics: cli.topics,
            records: cli.records,
            rate: cli.rate,
            groups: cli.groups,
            subjects: cli.subjects,
            fault,
        },
        bench: match cli.bench {
            None => Bench::None,
            Some(BenchArg::Startup) => Bench::Startup,
            Some(BenchArg::Scroll) => Bench::Scroll,
            Some(BenchArg::Tail) => Bench::Tail,
        },
        config: setting(cli.config, "KAF_CONFIG")?.map(Into::into),
        via,
        initial: Initial {
            cluster: setting(cli.cluster, "KAF_CLUSTER")?,
            // Topics is the default view, including the implicit benchmark topic.
            view: cli.view.filter(|view| view != "topics"),
            topic: cli.open,
            group: cli.group,
            subject: cli.subject,
            dialog: cli.dialog,
            reset_to: cli.reset_to,
            diff: cli.diff,
            palette: cli.palette,
            theme: match (cli.dark, cli.light) {
                (true, _) => Some(theme::Mode::Dark),
                (_, true) => Some(theme::Mode::Light),
                _ => None,
            },
        },
    })
}

/// GPUI runs the launch callback inside its event loop. Carry failures back
/// out to the launcher, including asynchronous errors in benchmark mode.
#[derive(Clone, Default)]
struct DesktopExit(Rc<Cell<bool>>);
impl gpui::Global for DesktopExit {}

impl DesktopExit {
    fn code(&self) -> ExitCode {
        if self.0.get() {
            ExitCode::FAILURE
        } else {
            ExitCode::SUCCESS
        }
    }
}

fn fail_startup(cx: &mut App, message: &str) {
    eprintln!("kaf-desktop: {message}");
    cx.default_global::<DesktopExit>().0.set(true);
    cx.quit();
}

fn open_desktop<T, E: std::fmt::Display>(
    cx: &mut App,
    status: DesktopExit,
    open: impl FnOnce(&mut App, WindowOptions) -> Result<T, E>,
) {
    cx.set_global(status);
    let bounds = Bounds::centered(None, size(px(1440.), px(900.)), cx);
    let options = WindowOptions {
        window_bounds: Some(WindowBounds::Windowed(bounds)),
        titlebar: Some(gpui::TitlebarOptions {
            title: Some("kaf".into()),
            ..Default::default()
        }),
        app_id: Some("kaf-desktop".into()),
        icon: Some(assets::window_icon()),
        window_min_size: Some(size(px(900.), px(560.))),
        ..Default::default()
    };
    match open(cx, options) {
        Ok(_) => cx.activate(true),
        Err(e) => fail_startup(cx, &format!("cannot open window: {e:#}")),
    }
}

fn main() -> ExitCode {
    let process_start = Instant::now();
    let cli = match Cli::try_parse() {
        Ok(c) => c,
        Err(e) => {
            let _ = e.print();
            return ExitCode::from(u8::try_from(e.exit_code()).unwrap_or(2));
        }
    };
    if cli.licenses {
        print!("{}", assets::third_party_licenses());
        return ExitCode::SUCCESS;
    }
    let Launch {
        synthetic,
        opts,
        bench,
        config,
        via,
        mut initial,
    } = match launch(cli, |key| std::env::var_os(key)) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("kaf-desktop: {e}");
            return ExitCode::from(2);
        }
    };
    let backend = match source::start(
        if synthetic {
            Mode::Synthetic(opts)
        } else {
            Mode::Kafka
        },
        config,
        via,
        &mut initial.cluster,
    ) {
        Ok(b) => b,
        Err(e) => {
            eprintln!("kaf-desktop: {e}");
            return ExitCode::from(2);
        }
    };

    let status = DesktopExit::default();
    let result = status.clone();
    gpui_platform::application().run(move |cx: &mut App| {
        assets::load_fonts(cx);
        input::bind_keys(cx);
        app::bind_keys(cx);
        cx.set_global(theme::Theme::dark());
        open_desktop(cx, status, |cx, options| {
            cx.open_window(options, |window, cx| {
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
            })
        });
    });
    result.code()
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    fn parse(args: &[&str]) -> Result<Launch, String> {
        let cli = Cli::try_parse_from(std::iter::once("kaf-desktop").chain(args.iter().copied()))
            .map_err(|e| e.to_string())?;
        launch(cli, |_| None)
    }

    #[gpui::test]
    fn window_matches_the_packaged_app_and_failure_reaches_the_launcher(
        cx: &mut gpui::TestAppContext,
    ) {
        let desktop = include_str!("../../../packaging/desktop/kaf-desktop.desktop");
        let status = DesktopExit::default();
        assert_eq!(status.code(), ExitCode::SUCCESS);
        cx.update(|cx| {
            open_desktop(cx, status.clone(), |_, options| {
                let app_id = options.app_id.as_deref().unwrap();
                assert_eq!(app_id, "kaf-desktop");
                for key in ["StartupWMClass", "Icon", "Exec"] {
                    assert!(
                        desktop
                            .lines()
                            .any(|line| line == format!("{key}={app_id}"))
                    );
                }
                assert_eq!(options.icon.unwrap(), assets::window_icon());
                Err::<(), _>("display unavailable")
            });
        });
        assert_eq!(status.code(), ExitCode::FAILURE);
    }

    #[test]
    fn explicit_connection_settings_override_the_launch_environment() {
        let cli = Cli::try_parse_from([
            "kaf-desktop",
            "--config",
            "saved",
            "-c",
            "dev",
            "--via",
            "direct",
        ])
        .unwrap();
        let from_env = |key: &str| match key {
            "KAF_CONFIG" => Some("env-config".into()),
            "KAF_CLUSTER" => Some("staging".into()),
            "KAF_VIA" => Some("ssh://bastion".into()),
            _ => None,
        };
        let l = launch(cli, from_env).unwrap();
        assert_eq!(l.config.unwrap(), std::path::Path::new("saved"));
        assert_eq!(l.initial.cluster.as_deref(), Some("dev"));
        assert_eq!(l.via.as_deref(), Some("direct"));
        let env = launch(Cli::try_parse_from(["kaf-desktop"]).unwrap(), from_env).unwrap();
        assert_eq!(env.config.unwrap(), std::path::Path::new("env-config"));
        assert_eq!(env.initial.cluster.as_deref(), Some("staging"));
        assert_eq!(env.via.as_deref(), Some("ssh://bastion"));
    }

    #[test]
    fn desktop_help_and_cluster_overrides() {
        let help = Cli::try_parse_from(["kaf-app-gpui", "--help"])
            .err()
            .unwrap()
            .to_string();
        assert!(help.contains("Usage: kaf-desktop"));
        assert!(!help.contains("kaf-app-gpui"));
        for (args, expected) in [(vec![], "staging"), (vec!["-c", "dev"], "dev")] {
            let cli = Cli::try_parse_from(std::iter::once("kaf-desktop").chain(args)).unwrap();
            let l = launch(cli, |k| (k == "KAF_CLUSTER").then(|| "staging".into())).unwrap();
            assert_eq!(l.initial.cluster.as_deref(), Some(expected));
        }
    }

    #[test]
    fn direct_launch_rejects_unsupported_connection_overrides() {
        for name in [
            "KAF_BROKERS",
            "KAF_SCHEMA_REGISTRY",
            "KAF_KUBE_CONTEXT",
            "KAF_KUBE_NAMESPACE",
            "KAF_KUBECTL_PLUGIN",
        ] {
            let cli = Cli::try_parse_from(["kaf-desktop"]).unwrap();
            let result = launch(cli, |k| (k == name).then(|| "1".into()));
            let err = result.err().unwrap_or_else(|| panic!("{name}"));
            if name == "KAF_KUBECTL_PLUGIN" {
                assert!(err.contains("import the cluster in its sidebar"), "{err}");
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn invalid_environment_does_not_fall_back_to_defaults() {
        use std::os::unix::ffi::OsStringExt;
        for name in ["KAF_CONFIG", "KAF_CLUSTER", "KAF_VIA"] {
            let cli = Cli::try_parse_from(["kaf-desktop"]).unwrap();
            let result = launch(cli, |k| {
                (k == name).then(|| std::ffi::OsString::from_vec(vec![0xff]))
            });
            assert_eq!(result.err(), Some(format!("{name} must be valid UTF-8")));
        }
    }

    #[test]
    fn numbers_accept_underscores() {
        let l = parse(&["--synthetic", "--topics", "1_000", "--rate", "2_500"]).unwrap();
        assert_eq!((l.opts.topics, l.opts.rate), (1000, 2500));
        assert_eq!(parse(&[]).unwrap().opts.records, 1_000_000);
    }

    #[test]
    fn bad_values_fail_closed() {
        for bad in [
            &["--rate", "4294967296"][..],
            &["--topics", "-1"],
            &["--topics", "_"],
            &["--topics"],
            &["--cluster"],
            &["--cluster", ""],
            &["--via"],
            &["--via", "bogus://x"],
            &["--registry-fault", "nope"],
            &["--bench", "nope"],
            &["--subject", "a@x"],
            &["--dark", "--light"],
            &["--nope"],
        ] {
            assert!(parse(bad).is_err(), "{bad:?} should fail");
        }
    }

    #[test]
    fn unattended_benchmarks_need_a_supported_target() {
        for args in [
            &["--bench", "startup", "--view", "groups"][..],
            &["--bench", "tail", "--group", "orders"],
            &["--bench", "scroll", "--subject", "orders-value"],
            &["--bench", "scroll", "--view", "schemas", "--open", "orders"],
            &["--bench", "scroll", "--view", "topics", "--group", "orders"],
        ] {
            assert!(parse(args).is_err(), "{args:?}");
        }
        assert!(
            parse(&["--bench", "startup", "--view", "topics"])
                .unwrap()
                .initial
                .view
                .is_none()
        );
        assert!(parse(&["--bench", "scroll", "--view", "groups"]).is_ok());
        // The dialog alone makes an otherwise valid group benchmark invalid.
        assert!(parse(&["--bench", "scroll", "--group", "orders"]).is_ok());
        assert!(
            parse(&[
                "--bench", "scroll", "--group", "orders", "--dialog", "reset"
            ])
            .is_err()
        );
        assert!(parse(&["--bench", "tail", "--open", "orders"]).is_ok());
    }

    #[test]
    fn via_and_synthetic_conflict() {
        assert!(parse(&["--synthetic", "--via", "direct"]).is_err());
        assert_eq!(
            parse(&["--via", "direct"]).unwrap().via.as_deref(),
            Some("direct")
        );
    }

    #[test]
    fn initial_options() {
        let l = parse(&[
            "--cluster",
            "c",
            "--open",
            "t",
            "--subject",
            "s@3",
            "--light",
            "--registry-fault",
            "401",
        ])
        .unwrap();
        assert_eq!(l.initial.cluster.as_deref(), Some("c"));
        assert_eq!(l.initial.topic.as_deref(), Some("t"));
        assert_eq!(l.initial.subject, Some(("s".into(), Some(3))));
        assert!(matches!(l.initial.theme, Some(theme::Mode::Light)));
        assert_eq!(l.opts.fault, Some(admin::RegistryFault::Unauthorized));
    }
}
