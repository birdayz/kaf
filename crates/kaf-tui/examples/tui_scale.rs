//! Headless scale test of the TUI message browser (RFC 0010 / RFC 0003):
//! drives the real `App` and a real `Session` against a broker, renders into
//! a ratatui buffer (no terminal, no GPU) and reports frame times, request
//! latencies and memory.
//!
//! ```text
//! KAF_CACHE_DIR=... cargo run --release -p kaf-tui --example tui_scale -- TOPIC [cold|warm]
//! ```

use std::time::{Duration, Instant};

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers, MouseButton, MouseEvent, MouseEventKind};
use kaf_core::cache::{CachedTopic, RecordCache};
use kaf_core::config::Config;
use kaf_core::profile::{Overrides, Profile};
use kaf_design::{ColorDepth, ThemeKind};
use kaf_tui::app::{Action, App, Effect, Hit, Init, ListId};
use kaf_tui::model::ConnState;
use kaf_tui::source::{Envelope, Request, Session, Target};
use ratatui::buffer::Buffer;
use ratatui::layout::Rect;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

fn rss_mib() -> f64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmRSS:"))
                .and_then(|l| l.split_whitespace().nth(1)?.parse::<f64>().ok())
        })
        .map_or(0.0, |kb| kb / 1024.0)
}

fn pct(v: &[f64], p: f64) -> f64 {
    let mut v = v.to_vec();
    v.sort_by(f64::total_cmp);
    v.get(((v.len().max(1) - 1) as f64 * p) as usize)
        .copied()
        .unwrap_or(0.0)
}

struct Harness {
    app: App,
    session: Session,
    rx: UnboundedReceiver<Envelope>,
    buf: Buffer,
    area: Rect,
    frames: Vec<f64>,
}

impl Harness {
    fn forward(&mut self, effects: Vec<Effect>) -> usize {
        let mut n = 0;
        for e in effects {
            if let Effect::Request(r) = e {
                if matches!(r, Request::Window(_)) {
                    n += 1;
                }
                self.session.send(r);
            }
        }
        n
    }

    /// Renders one frame; returns its time in ms.
    fn frame(&mut self) -> f64 {
        self.app.tick(Instant::now());
        let t = Instant::now();
        kaf_tui::ui::render(&mut self.app, self.area, &mut self.buf);
        let ms = t.elapsed().as_secs_f64() * 1000.0;
        self.frames.push(ms);
        ms
    }

    fn drain(&mut self) -> usize {
        let mut n = 0;
        while let Ok(env) = self.rx.try_recv() {
            let e = self.app.apply(env);
            n += self.forward(e);
        }
        n
    }

    /// Pumps updates and renders until `done`; returns the elapsed ms.
    async fn until(&mut self, what: &str, mut done: impl FnMut(&mut App) -> bool) -> f64 {
        let t = Instant::now();
        loop {
            self.drain();
            self.frame();
            if done(&mut self.app) {
                return t.elapsed().as_secs_f64() * 1000.0;
            }
            assert!(t.elapsed() < Duration::from_secs(300), "timed out: {what}");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    fn key(&mut self, c: KeyCode) -> usize {
        let e = self.app.on_key(KeyEvent::new(c, KeyModifiers::NONE));
        self.forward(e)
    }

    fn rows(&self) -> usize {
        self.app.messages.as_ref().map_or(0, |m| m.records.len())
    }

    fn selected(&mut self) -> String {
        self.app
            .selected_row()
            .map_or("-".into(), |r| format!("p{}@{}", r.partition, r.offset))
    }
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() {
    let topic = std::env::args().nth(1).expect("topic");
    let warm = std::env::args().nth(2).as_deref() == Some("warm");
    let brokers = std::env::var("KAF_BROKERS").unwrap_or_else(|_| "localhost:9092".into());
    let profile = Profile::select(
        &Config::default(),
        &Overrides {
            brokers: Some(vec![brokers]),
            ..Overrides::default()
        },
    )
    .expect("profile");

    if warm {
        // Everything cached first (what a previous session would have left).
        let dir = std::env::var("KAF_CACHE_DIR").expect("KAF_CACHE_DIR");
        let cache = RecordCache::open(dir, u64::MAX).expect("cache");
        let client = std::sync::Arc::new(
            kaf_core::client::Client::connect(&profile.connect_spec().expect("spec"))
                .await
                .expect("connect"),
        );
        let ct = CachedTopic::open(client, Some(cache), &topic, false)
            .await
            .expect("open");
        let b = ct.offsets().await.expect("offsets");
        let ranges: Vec<_> = b.iter().map(|b| (b.partition, b.low..b.high)).collect();
        let t = Instant::now();
        let done = ct.warm(&ranges, 12, &|_| {}).await.expect("warm");
        println!(
            "pre-warmed {} records in {:.0}s",
            done.records,
            t.elapsed().as_secs_f64()
        );
    }

    let (tx, rx) = unbounded_channel();
    let app = App::new(Init {
        styles: kaf_tui::styles(ThemeKind::Dark, ColorDepth::TrueColor),
        demo: false,
        clusters: vec![],
        cluster: "local".into(),
        now: Instant::now(),
    });
    let session = Session::spawn(
        &tokio::runtime::Handle::current(),
        Target::Live(Box::new(profile)),
        1,
        tx,
    );
    let area = Rect::new(0, 0, 200, 50);
    let mut h = Harness {
        app,
        session,
        rx,
        buf: Buffer::empty(area),
        area,
        frames: Vec::new(),
    };
    println!(
        "mode: {}; rss at start {:.0} MiB",
        if warm { "warm" } else { "cold" },
        rss_mib()
    );
    h.until("connection", |a| {
        matches!(a.conn, ConnState::Connected { .. })
    })
    .await;

    // Open the message browser.
    let e = h.app.run(Action::Messages(topic.clone()));
    h.forward(e);
    let t = h
        .until("first window", |a| {
            a.messages.as_ref().is_some_and(|m| m.window.is_some())
        })
        .await;
    let total = h
        .app
        .messages
        .as_ref()
        .and_then(|m| m.window.as_ref())
        .map_or(0, |w| w.total);
    println!(
        "open {topic} ({total} records): first window after {t:.0} ms; {} rows held; rss {:.0} MiB",
        h.rows(),
        rss_mib()
    );

    let report = |name: &str, ms: &[f64]| {
        println!(
            "{name}: p50 {:.2} ms  p95 {:.2} ms  p99 {:.2} ms  max {:.2} ms  (n={})",
            pct(ms, 0.5),
            pct(ms, 0.95),
            pct(ms, 0.99),
            pct(ms, 1.0),
            ms.len()
        );
    };
    let sel_idx = |h: &Harness| {
        h.app
            .list_ref(ListId::Records)
            .map_or(0, |l| l.table.selected)
    };

    // Idle frames at the end of a huge topic.
    h.frames.clear();
    for _ in 0..200 {
        h.frame();
    }
    report("frame (200x50, idle, window mode)", &h.frames.clone());

    // 1. Hold k (scroll up) at 30 keys/s: the window follows the selection.
    let mut key_ms = Vec::new();
    let mut stalls = 0;
    let mut reqs = 0;
    h.frames.clear();
    let started = Instant::now();
    for _ in 0..400 {
        let before = (sel_idx(&h), h.selected());
        let t0 = Instant::now();
        reqs += h.key(KeyCode::Char('k'));
        h.drain();
        h.frame();
        key_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
        tokio::time::sleep(Duration::from_millis(33)).await;
        h.drain();
        if before.1 == h.selected() && sel_idx(&h) == before.0 && before.0 == 0 {
            stalls += 1;
        }
    }
    report("key k + render", &key_ms);
    report("frame while scrolling", &h.frames.clone());
    println!(
        "scrolled up 400 rows at 30/s in {:.1}s: {reqs} window requests, {stalls} stalls at the buffer top; rows held {}; rss {:.0} MiB",
        started.elapsed().as_secs_f64(),
        h.rows(),
        rss_mib()
    );
    h.until("settle", |a| {
        !a.messages
            .as_ref()
            .and_then(|m| m.window.as_ref())
            .is_some_and(|w| w.pending)
    })
    .await;

    // 2. Page up/down in the middle of the topic.
    let mut page_ms = Vec::new();
    for i in 0..150 {
        let t0 = Instant::now();
        h.key(if i % 5 == 4 {
            KeyCode::PageDown
        } else {
            KeyCode::PageUp
        });
        h.drain();
        h.frame();
        page_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
        tokio::time::sleep(Duration::from_millis(60)).await;
        h.drain();
    }
    report("page key + render", &page_ms);

    // 3. Jumps anywhere: request to window applied.
    let jump = |h: &mut Harness, text: &str| {
        h.app
            .on_key(KeyEvent::new(KeyCode::Char('s'), KeyModifiers::NONE));
        for c in text.chars() {
            h.app
                .on_key(KeyEvent::new(KeyCode::Char(c), KeyModifiers::NONE));
        }
        let e = h
            .app
            .on_key(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE));
        h.forward(e)
    };
    for text in [
        "oldest",
        "5:9000000",
        "5:123456",
        "@1700000050000",
        "newest",
        "3:1500000",
    ] {
        h.until("idle", |a| {
            !a.messages
                .as_ref()
                .and_then(|m| m.window.as_ref())
                .is_some_and(|w| w.pending)
        })
        .await;
        let t0 = Instant::now();
        let n = jump(&mut h, text);
        let ms = h
            .until(text, |a| {
                !a.messages
                    .as_ref()
                    .and_then(|m| m.window.as_ref())
                    .is_some_and(|w| w.pending)
            })
            .await;
        let _ = (t0, n);
        println!(
            "jump to {text:<16} {ms:>8.1} ms  -> {}  rows {}",
            h.selected(),
            h.rows()
        );
    }

    // 4. Scrollbar clicks at 10%..90% of the track.
    let mut bar = Vec::new();
    for frac in [0.1, 0.25, 0.5, 0.75, 0.9, 0.33, 0.66] {
        h.until("idle", |a| {
            !a.messages
                .as_ref()
                .and_then(|m| m.window.as_ref())
                .is_some_and(|w| w.pending)
        })
        .await;
        h.frame();
        let Some((r, _)) = h
            .app
            .hits
            .iter()
            .find(|(_, x)| *x == Hit::Scrollbar)
            .cloned()
        else {
            println!("no scrollbar");
            break;
        };
        let y = r.y + (f64::from(r.height - 1) * frac) as u16;
        let t0 = Instant::now();
        let e = h.app.on_mouse(MouseEvent {
            kind: MouseEventKind::Down(MouseButton::Left),
            column: r.x,
            row: y,
            modifiers: KeyModifiers::NONE,
        });
        h.forward(e);
        let e = h.app.on_mouse(MouseEvent {
            kind: MouseEventKind::Up(MouseButton::Left),
            column: r.x,
            row: y,
            modifiers: KeyModifiers::NONE,
        });
        h.forward(e);
        h.until("scrollbar", |a| {
            !a.messages
                .as_ref()
                .and_then(|m| m.window.as_ref())
                .is_some_and(|w| w.pending)
        })
        .await;
        let ms = t0.elapsed().as_secs_f64() * 1000.0;
        bar.push(ms);
        let rank = h
            .app
            .messages
            .as_ref()
            .and_then(|m| m.window.as_ref())
            .map_or(0, |w| w.rank_top);
        println!(
            "scrollbar at {:>3.0}%: {ms:>8.1} ms  -> rank {rank} ({:.1}%)",
            frac * 100.0,
            rank as f64 * 100.0 / total.max(1) as f64
        );
    }
    report("scrollbar jump", &bar);

    if std::env::var_os("SKIP_FIND").is_some() {
        println!("final: rows held {}; rss {:.0} MiB", h.rows(), rss_mib());
        return;
    }
    // 5. Find across the whole topic.
    h.until("idle", |a| {
        !a.messages
            .as_ref()
            .and_then(|m| m.window.as_ref())
            .is_some_and(|w| w.pending)
    })
    .await;
    jump(&mut h, "oldest");
    h.until("start", |a| {
        !a.messages
            .as_ref()
            .and_then(|m| m.window.as_ref())
            .is_some_and(|w| w.pending)
    })
    .await;
    h.key(KeyCode::Char('/'));
    for c in "rare-needle".chars() {
        h.key(KeyCode::Char(c));
    }
    for i in 0..4 {
        let t0 = Instant::now();
        let before = h.selected();
        let reqs = if i == 0 {
            h.key(KeyCode::Enter)
        } else {
            h.key(KeyCode::Char('n'))
        };
        let mut max_frame = 0f64;
        let mut progress = None;
        loop {
            h.drain();
            max_frame = max_frame.max(h.frame());
            if let Some(p) = h
                .app
                .messages
                .as_ref()
                .and_then(|m| m.window.as_ref())
                .and_then(|w| w.searching)
            {
                progress = Some(p);
            }
            let searching = h
                .app
                .messages
                .as_ref()
                .and_then(|m| m.window.as_ref())
                .is_some_and(|w| w.searching.is_some());
            if !searching && h.selected() != before {
                break;
            }
            if t0.elapsed() > Duration::from_secs(300) {
                println!("find timed out");
                break;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        println!(
            "find #{i} 'rare-needle': {:.0} ms ({reqs} requests), selected {}, last progress {:?}, worst frame meanwhile {max_frame:.2} ms",
            t0.elapsed().as_secs_f64() * 1000.0,
            h.selected(),
            progress
        );
    }
    println!("final: rows held {}; rss {:.0} MiB", h.rows(), rss_mib());
    let all = h.frames.clone();
    report("all frames", &all);
}
