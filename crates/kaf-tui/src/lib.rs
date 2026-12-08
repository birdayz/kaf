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
pub mod fuzzy;
mod live;
pub mod model;
#[doc(hidden)]
pub mod screens;
pub mod source;
pub mod term;
pub mod theme;
pub mod ui;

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
    pub overrides: Overrides,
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
    rt.block_on(event_loop(opts, Styles::new(kind, depth)))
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
                via: c.via.clone(),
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
        }
        let wait = frame.saturating_sub(last_draw.elapsed());
        let effects = tokio::select! {
            ev = events.next() => match ev {
                Some(Ok(Event::Key(k))) => { app.tick(Instant::now()); dirty = true; app.on_key(k) }
                Some(Ok(Event::Mouse(m))) => { app.tick(Instant::now()); dirty = true; app.on_mouse(m) }
                Some(Ok(Event::Resize(..))) => { dirty = true; Vec::new() }
                Some(Ok(_)) => Vec::new(),
                Some(Err(e)) => return Err(e).context("cannot read terminal input"),
                None => break,
            },
            Some(env) = rx.recv() => {
                app.apply(env);
                while let Ok(env) = rx.try_recv() {
                    app.apply(env);
                }
                dirty = true;
                Vec::new()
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
                Effect::Switch { cluster, epoch } => {
                    let target = if opts.demo {
                        Ok(Target::Demo)
                    } else {
                        let o = Overrides {
                            cluster: Some(cluster.clone()),
                            ..Overrides::default()
                        };
                        live_target(&opts.config, &o).map(|(_, t)| t)
                    };
                    session = None; // stop the old session first
                    match target {
                        Ok(t) => session = Some(Session::spawn(&rt, t, epoch, tx.clone())),
                        Err(f) => app.conn = ConnState::Failed(f),
                    }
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

/// For tests and screenshots: a theme regardless of the terminal.
pub fn styles(kind: ThemeKind, depth: ColorDepth) -> Styles {
    Styles::new(kind, depth)
}
