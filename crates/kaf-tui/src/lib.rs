//! `kaf ui`: the terminal UI (RFC 0003).
//!
//! Architecture: a tokio runtime runs one [`source::Session`] per cluster
//! that fetches data in the background and sends snapshots over a channel.
//! The UI loop owns [`app::App`] (pure state + input handling), applies
//! snapshots, and redraws only when something changed, at most 60 times a
//! second. Views render plain view models (`model`), never client types.

pub mod app;
pub mod demo;
pub mod fmt;
pub mod fold;
pub mod form;
pub mod fuzzy;
pub mod links;
mod live;
pub mod manage;
pub mod model;
pub mod msgs;
pub mod mutate;
pub mod records;
#[doc(hidden)]
pub mod screens;
pub mod source;
pub mod term;
pub mod theme;
pub mod ui;

pub use theme::IconSet;

use std::io::IsTerminal;
use std::time::{Duration, Instant};

use anyhow::Context;
use crossterm::event::{Event, EventStream};
use futures::StreamExt;
use kaf_core::config::Config;
use kaf_core::profile::{Overrides, Profile};
use kaf_design::{ColorDepth, ThemeKind, detect, motion};
use tokio::sync::mpsc::unbounded_channel;

use crate::app::{App, Effect, Init};
use crate::model::{ClusterRow, ConnState, Failure};
use crate::source::{Session, Target};
use crate::theme::Styles;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ThemeChoice {
    #[default]
    Auto,
    Dark,
    Light,
}

pub struct Options {
    pub config: Config,
    /// Where `config` was read from: cluster and provider changes are saved there.
    pub config_path: kaf_core::config::ConfigPath,
    pub overrides: Overrides,
    /// `--icons`; otherwise `KAF_ICONS`, then `ui.icons` in the config.
    pub icons: Option<theme::IconSet>,
    /// Sample data instead of a cluster, for reviewing views kaf-client cannot
    /// feed yet.
    pub demo: bool,
    pub theme: ThemeChoice,
}

/// Runs the TUI until the user quits.
pub fn run(opts: Options) -> anyhow::Result<()> {
    if !std::io::stdout().is_terminal() || !std::io::stdin().is_terminal() {
        anyhow::bail!(
            "kaf ui needs an interactive terminal; for scripts use commands like `kaf topics -o json`"
        );
    }
    let depth = detect::color_depth();
    let kind = match opts.theme {
        ThemeChoice::Dark => ThemeKind::Dark,
        ThemeChoice::Light => ThemeKind::Light,
        ThemeChoice::Auto => detect::background(Duration::from_millis(250)),
    };
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .context("cannot start the async runtime")?;
    let icons = icon_set(
        opts.icons,
        std::env::var("KAF_ICONS").ok().as_deref(),
        &opts.config,
    );
    rt.block_on(event_loop(opts, Styles::new(kind, depth).with_icons(icons)))
}

/// Icon set: flag, then environment, then `ui.icons` in the config file, then
/// Unicode. An invalid value falls back to Unicode rather than failing.
pub fn icon_set(
    flag: Option<theme::IconSet>,
    env: Option<&str>,
    config: &Config,
) -> theme::IconSet {
    if let Some(i) = flag {
        return i;
    }
    let from_config = || {
        config
            .extra
            .get("ui")
            .and_then(|ui| ui.get("icons"))
            .and_then(|v| v.as_str())
            .map(str::to_string)
    };
    env.map(str::to_string)
        .filter(|v| !v.is_empty())
        .or_else(from_config)
        .and_then(|v| v.parse().ok())
        .unwrap_or_default()
}

/// OSC 8 hyperlinks unless the terminal can't show them or the user opted
/// out with `KAF_HYPERLINKS=0`.
fn hyperlinks_enabled() -> bool {
    if std::env::var("KAF_HYPERLINKS").is_ok_and(|v| matches!(v.as_str(), "0" | "false" | "never"))
    {
        return false;
    }
    !matches!(std::env::var("TERM").as_deref(), Ok("dumb" | "linux"))
}

/// Clusters from the config, as the Clusters view shows them.
pub fn cluster_rows(config: &Config) -> Vec<ClusterRow> {
    config
        .clusters
        .iter()
        .map(|c| {
            let mech = c.sasl.as_ref().map(|s| {
                if s.mechanism.is_empty() {
                    "PLAIN".to_string()
                } else {
                    s.mechanism.to_ascii_uppercase()
                }
            });
            let protocol = if c.security_protocol.is_empty() {
                match (c.sasl.is_some(), c.tls.is_some()) {
                    (true, true) => "SASL_SSL",
                    (true, false) => "SASL_PLAINTEXT",
                    (false, true) => "SSL",
                    (false, false) => "PLAINTEXT",
                }
                .to_string()
            } else {
                c.security_protocol.to_ascii_uppercase()
            };
            ClusterRow {
                source: c.source.as_ref().map(|s| model::SourceRow {
                    provider: s.provider.clone(),
                    id: s.id.clone(),
                    kind: s.kind.clone(),
                }),
                schema_registry: Some(c.schema_registry_url.clone()).filter(|u| !u.is_empty()),
                username: c
                    .sasl
                    .as_ref()
                    .map(|s| s.username.clone())
                    .filter(|u| !u.is_empty()),
                name: c.name.clone(),
                brokers: c.brokers.clone(),
                provider: c
                    .provider
                    .clone()
                    .or_else(|| guess_provider(&c.brokers).map(str::to_string)),
                auth: match mech {
                    Some(m) => format!("{protocol} · {m}"),
                    None => protocol,
                },
                read_only: c.read_only,
                color: c
                    .extra
                    .get("color")
                    .and_then(|v| v.as_str())
                    .map(str::to_string),
                via: c.via.as_deref().map(kaf_core::via::redact_via),
            }
        })
        .collect()
}

/// Provider from well-known bootstrap host names.
pub fn guess_provider(brokers: &[String]) -> Option<&'static str> {
    let b = brokers.first()?.to_ascii_lowercase();
    Some(if b.contains("confluent.cloud") {
        "confluent"
    } else if b.contains("redpanda.com") {
        "redpanda"
    } else if b.contains(".kafka.") && b.contains("amazonaws.com") || b.contains("kafka-serverless")
    {
        "msk"
    } else if b.contains("servicebus.windows.net") {
        "eventhubs"
    } else if b.starts_with("localhost") || b.starts_with("127.0.0.1") || b.starts_with("[::1]") {
        "local"
    } else {
        return None;
    })
}

fn live_target(config: &Config, overrides: &Overrides) -> Result<(String, Target), Failure> {
    let profile = Profile::select(config, overrides).map_err(|e| {
        Failure::error(
            e.to_string(),
            vec!["Pick a configured cluster in Clusters (4).".into()],
        )
    })?;
    let name = profile
        .name
        .clone()
        .unwrap_or_else(|| profile.cluster.brokers.join(","));
    Ok((name, Target::Live(Box::new(profile))))
}

async fn event_loop(opts: Options, styles: Styles) -> anyhow::Result<()> {
    let rt = tokio::runtime::Handle::current();
    source::set_cache_config(opts.config.cache.clone());
    let (tx, mut rx) = unbounded_channel();
    let now = Instant::now();

    let (clusters, first) = if opts.demo {
        (
            demo::Demo::clusters(),
            Ok((demo::Demo::current_cluster().to_string(), Target::Demo)),
        )
    } else {
        (
            cluster_rows(&opts.config),
            live_target(&opts.config, &opts.overrides),
        )
    };
    let cluster = match &first {
        Ok((name, _)) => name.clone(),
        Err(_) => opts.overrides.cluster.clone().unwrap_or_else(|| "?".into()),
    };
    let mut app = App::new(Init {
        styles,
        demo: opts.demo,
        clusters,
        cluster,
        now,
    });
    app.links_enabled = hyperlinks_enabled();
    let manager = if opts.demo {
        None
    } else {
        let config = std::sync::Arc::new(opts.config.clone());
        app.config = Some(config.clone());
        Some(manage::Manager::spawn(
            &rt,
            manage::Env::system(opts.config_path.clone()),
            config,
            tx.clone(),
        ))
    };
    let mut session = match first {
        Ok((_, target)) => Some(Session::spawn(&rt, target, app.epoch, tx.clone())),
        Err(f) => {
            app.conn = ConnState::Failed(f);
            None
        }
    };
    for c in &app.clusters {
        app.reach.insert(c.name.clone(), model::Reach::Probing);
    }
    source::probe(&rt, &app.clusters, opts.demo, &tx);

    let mut term = Term::enter().context("cannot set up the terminal")?;
    let mut events = EventStream::new();
    let mut tick = tokio::time::interval(Duration::from_millis(motion::SPINNER_FRAME_MS));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let frame = Duration::from_millis(1000 / motion::MAX_FPS);
    let mut last_draw = Instant::now() - frame;
    let mut dirty = true;

    loop {
        if dirty && last_draw.elapsed() >= frame {
            app.tick(Instant::now());
            term.draw(|f| {
                let area = f.area();
                ui::render(&mut app, area, f.buffer_mut());
            })?;
            last_draw = Instant::now();
            dirty = false;
            if let (Some(s), Some(r)) = (&session, app.take_marks()) {
                s.send(r);
            }
        }
        let wait = frame.saturating_sub(last_draw.elapsed());
        let effects = tokio::select! {
            ev = events.next() => match ev {
                Some(Ok(Event::Key(k))) => { app.tick(Instant::now()); dirty = true; app.on_key(k) }
                Some(Ok(Event::Mouse(m))) => { app.tick(Instant::now()); dirty = true; app.on_mouse(m) }
                Some(Ok(Event::Paste(text))) => {
                    app.on_paste(&text);
                    dirty = true;
                    Vec::new()
                }
                Some(Ok(Event::Resize(..))) => { dirty = true; Vec::new() }
                Some(Ok(_)) => Vec::new(),
                Some(Err(e)) => return Err(e).context("cannot read terminal input"),
                None => break,
            },
            Some(env) = rx.recv() => {
                let mut effects = app.apply(env);
                while let Ok(env) = rx.try_recv() {
                    effects.extend(app.apply(env));
                }
                dirty = true;
                effects
            }
            _ = tick.tick() => {
                dirty |= app.tick(Instant::now());
                Vec::new()
            }
            _ = tokio::time::sleep(wait), if dirty => Vec::new(),
        };
        for e in effects {
            match e {
                Effect::Quit => return Ok(()),
                Effect::Request(r) => {
                    if let Some(s) = &session {
                        s.send(r);
                    }
                }
                Effect::Manage(job) => match &manager {
                    Some(m) => m.send(job),
                    None => {
                        for e in demo::Demo::manage(&job) {
                            let _ = tx.send(source::Envelope {
                                epoch: 0,
                                update: source::Update::Manage(e),
                            });
                        }
                    }
                },
                Effect::Probe(names) => {
                    let rows: Vec<ClusterRow> = app
                        .clusters
                        .iter()
                        .filter(|c| names.contains(&c.name))
                        .cloned()
                        .collect();
                    source::probe(&rt, &rows, opts.demo, &tx);
                }
                Effect::Switch { cluster, epoch } => {
                    let target = if opts.demo {
                        Ok(Target::Demo)
                    } else {
                        let o = Overrides {
                            cluster: Some(cluster.clone()),
                            ..Overrides::default()
                        };
                        let config = app.config.clone();
                        live_target(config.as_deref().unwrap_or(&opts.config), &o).map(|(_, t)| t)
                    };
                    session = None; // stop the old session first
                    match target {
                        Ok(t) => session = Some(Session::spawn(&rt, t, epoch, tx.clone())),
                        Err(f) => app.conn = ConnState::Failed(f),
                    }
                }
                Effect::Export { topic, text, count } => {
                    let tx = tx.clone();
                    tokio::spawn(async move {
                        let result = export(&topic, text, count).await;
                        let _ = tx.send(source::Envelope {
                            epoch: 0,
                            update: source::Update::Exported(result),
                        });
                    });
                }
                Effect::Copy(text) => {
                    if let Err(e) = term.copy(&text) {
                        app.toast(app::ToastKind::Error, format!("Copy failed: {e}"));
                    }
                }
            }
        }
    }
    Ok(())
}

use crate::term::Term;

/// Writes exported records to `kaf-TOPIC-YYYYMMDD-HHMMSS.jsonl` in the working
/// directory; returns the path.
async fn export(topic: &str, text: String, count: usize) -> Result<(String, usize), String> {
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64);
    let stamp: String = fmt::utc(now_ms)
        .chars()
        .filter(char::is_ascii_digit)
        .take(14)
        .collect();
    let safe: String = topic
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let name = format!("kaf-{safe}-{}-{}.jsonl", &stamp[..8], &stamp[8..]);
    tokio::fs::write(&name, text)
        .await
        .map_err(|e| format!("{e} (writing {name} in the current directory)"))?;
    let path =
        std::env::current_dir().map_or(name.clone(), |d| d.join(&name).display().to_string());
    Ok((path, count))
}

/// For tests and screenshots: a theme regardless of the terminal.
pub fn styles(kind: ThemeKind, depth: ColorDepth) -> Styles {
    Styles::new(kind, depth)
}
