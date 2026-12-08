//! The message browser's session half (RFC 0010, RFC 0003 "Messages"): a
//! virtual window over the whole topic.
//!
//! The UI holds only the rows around its viewport. It asks for other places
//! with [`WindowCmd`] (scroll edge, jump to offset/time/scrollbar fraction,
//! find) and gets [`WindowUpdate`]s back; everything is read through the
//! record cache (`kaf_core::cache::ViewWindow`), the live tail is written
//! through to it, and decoded rows are kept in an LRU so scrolling back and
//! forth does not decode twice.

use std::sync::Arc;

use kaf_core::cache::{
    CachedTopic, Direction, Field, LiveWriter, RowCache, SearchEvent, SearchPattern, SearchSpec,
    ViewMode, ViewWindow, WindowLoad,
};
use kaf_core::client;
use kaf_core::record::StartOffset;
use kaf_core::record::format::DecodedRecord;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::task::JoinHandle;

use crate::source::{Envelope, Live, StreamSpec, Update, failure};

/// Rows the UI holds when it opens a topic (it asks for more as the screen
/// grows: [`WindowCmd`] carry their own sizes).
pub const WINDOW_ROWS: usize = 240;
/// Decoded rows kept for scrolling back and forth.
const DECODED_ROWS: usize = 4096;

/// What the UI asks of the window.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WindowCmd {
    /// Records around one record (the scroll edge was reached): `before` and
    /// `after` rows around it.
    Around {
        partition: i32,
        offset: i64,
        before: usize,
        after: usize,
    },
    Start {
        rows: usize,
    },
    End {
        rows: usize,
    },
    Time {
        ts: i64,
        rows: usize,
    },
    /// An offset; `None` partition is the single shown partition or the
    /// lowest one.
    Offset {
        partition: Option<i32>,
        offset: i64,
        rows: usize,
    },
    /// Scrollbar: this many millionths through the topic's records.
    Rank {
        micros: u32,
        rows: usize,
    },
    Find(FindSpec),
    CancelFind,
}

/// Find the next (or previous) record containing `text` (case-insensitive,
/// in key or value bytes) anywhere in the topic.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FindSpec {
    pub text: String,
    pub forward: bool,
    /// The selected record `(partition, offset, timestamp)`: search from it.
    pub anchor: Option<(i32, i64, i64)>,
    pub rows: usize,
}

/// New rows for the viewport.
#[derive(Debug)]
pub struct WindowUpdate {
    pub topic: String,
    pub rows: Vec<DecodedRecord>,
    /// Add `rows` after the ones on screen (live tail) instead of replacing
    /// them.
    pub append: bool,
    /// The record to select (a jump target); `None`: keep the selection.
    pub select: Option<(i32, i64)>,
    /// Records before `rows[0]` in the topic (replace only).
    pub rank: i64,
    pub total: i64,
    pub at_start: bool,
    pub at_end: bool,
}

#[derive(Debug)]
pub enum FindUpdate {
    Progress {
        done: i64,
        total: i64,
        matches: usize,
    },
    Found {
        partition: i32,
        offset: i64,
        wrapped: bool,
    },
    NotFound,
    Cancelled,
    Error(String),
}

enum Ev {
    Live(Vec<client::records::ConsumedRecord>),
    Found(Option<client::records::ConsumedRecord>, bool),
}

/// Starts the message session of `topic`.
pub(crate) fn spawn_messages(
    l: Live,
    topic: String,
    spec: StreamSpec,
    epoch: u64,
    out: UnboundedSender<Envelope>,
    mut cmds: UnboundedReceiver<WindowCmd>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let send = |u: Update| {
            let _ = out.send(Envelope { epoch, update: u });
        };
        let bootstrap = l.client.spec().bootstrap.join(",");
        let fail = |e: &client::Error| -> Update {
            Update::Records(topic.clone(), Err(failure(e, &bootstrap)))
        };
        let decoder = crate::live::decoder(l.registry.clone());
        let ct = match CachedTopic::open(l.client.clone(), l.cache.clone(), &topic, false).await {
            Ok(c) => Arc::new(c),
            Err(e) => {
                send(fail(&e));
                return;
            }
        };
        let mode = match spec.partitions.as_deref() {
            Some([p]) => ViewMode::Partition(*p),
            _ => ViewMode::Merged,
        };
        let mut vw =
            match ViewWindow::open(ct.clone(), mode, spec.partitions.clone(), WINDOW_ROWS).await {
                Ok(w) => w,
                Err(e) => {
                    send(fail(&e));
                    return;
                }
            };
        let mut rows_cache: RowCache<(i32, i64), DecodedRecord> = RowCache::new(DECODED_ROWS);
        let third = WINDOW_ROWS / 3;
        let first_partition = vw.bounds().first().map_or(0, |b| b.partition);
        let first = match spec.start {
            None | Some(StartOffset::Latest | StartOffset::Tail(_)) => {
                vw.load_end(WINDOW_ROWS).await
            }
            Some(StartOffset::Earliest) => vw.load_start(WINDOW_ROWS).await,
            Some(StartOffset::Offset(n)) => {
                vw.load_around(first_partition, n, third, WINDOW_ROWS - third)
                    .await
            }
            Some(StartOffset::Timestamp(ts)) => vw.load_time(ts, third, WINDOW_ROWS - third).await,
        };
        match first {
            Ok(load) => {
                let select = spec.start.is_some().then_some(load.anchor);
                send(Update::Window(
                    window_update(&topic, load, select, &mut rows_cache, &decoder).await,
                ));
            }
            Err(e) => {
                send(fail(&e));
                return;
            }
        }

        // Live tail: a stream from the end, written through to the cache.
        let (ev_tx, mut ev_rx) = unbounded_channel::<Ev>();
        let ranges: Vec<client::records::PartitionRange> = vw
            .bounds()
            .iter()
            .map(|b| client::records::PartitionRange {
                partition: b.partition,
                low: b.low,
                start: Some(b.high),
                end: None,
            })
            .collect();
        let starts: Vec<(i32, i64)> = vw.bounds().iter().map(|b| (b.partition, b.high)).collect();
        let live_task = match l.client.open_stream(&topic, ranges, true, false).await {
            Ok(mut stream) => {
                let ct = ct.clone();
                let tx = ev_tx.clone();
                Some(tokio::spawn(async move {
                    let mut writer = LiveWriter::new(ct, starts);
                    while let Ok(Some(batch)) = stream.next_batch_with_epochs().await {
                        if batch.is_empty() {
                            continue;
                        }
                        writer.push(&batch, &stream.positions().await).await;
                        if tx
                            .send(Ev::Live(batch.into_iter().map(|(r, _)| r).collect()))
                            .is_err()
                        {
                            break;
                        }
                    }
                }))
            }
            Err(e) => {
                send(fail(&e));
                None
            }
        };
        let mut find_task: Option<JoinHandle<()>> = None;

        loop {
            tokio::select! {
                cmd = cmds.recv() => {
                    let Some(cmd) = cmd else { break };
                    match cmd {
                        WindowCmd::CancelFind => {
                            if let Some(t) = find_task.take() {
                                t.abort();
                                send(Update::Find(topic.clone(), FindUpdate::Cancelled));
                            }
                        }
                        WindowCmd::Find(f) => {
                            if let Some(t) = find_task.take() {
                                t.abort();
                            }
                            find_task = Some(spawn_find(
                                ct.clone(),
                                vw.bounds().to_vec(),
                                f,
                                topic.clone(),
                                epoch,
                                out.clone(),
                                ev_tx.clone(),
                            ));
                        }
                        other => {
                            let result = run_cmd(&mut vw, other).await;
                            match result {
                                Ok((load, select)) => {
                                    send(Update::Window(
                                        window_update(&topic, load, select, &mut rows_cache, &decoder).await,
                                    ));
                                }
                                Err(e) => send(fail(&e)),
                            }
                        }
                    }
                }
                Some(ev) = ev_rx.recv() => match ev {
                    Ev::Live(recs) => {
                        let accepted = vw.accept_live(recs);
                        let mut rows = Vec::with_capacity(accepted.len());
                        for r in accepted {
                            rows.push(decode_cached(&mut rows_cache, &decoder, r).await);
                        }
                        send(Update::Window(WindowUpdate {
                            topic: topic.clone(),
                            rows,
                            append: true,
                            select: None,
                            rank: 0,
                            total: vw.total(),
                            at_start: false,
                            at_end: vw.at_end(),
                        }));
                    }
                    Ev::Found(found, wrapped) => {
                        find_task = None;
                        match found {
                            Some(r) => match vw.load_around(r.partition, r.offset, third, WINDOW_ROWS - third).await {
                                Ok(load) => {
                                    let mut u = window_update(&topic, load, None, &mut rows_cache, &decoder).await;
                                    u.select = Some((r.partition, r.offset));
                                    send(Update::Window(u));
                                    send(Update::Find(topic.clone(), FindUpdate::Found {
                                        partition: r.partition,
                                        offset: r.offset,
                                        wrapped,
                                    }));
                                }
                                Err(e) => send(Update::Find(topic.clone(), FindUpdate::Error(e.to_string()))),
                            },
                            None => send(Update::Find(topic.clone(), FindUpdate::NotFound)),
                        }
                    }
                },
            }
        }
        if let Some(t) = live_task {
            t.abort();
        }
        if let Some(t) = find_task {
            t.abort();
        }
    })
}

/// Runs a navigation command; returns the load and the row to select.
async fn run_cmd(
    vw: &mut ViewWindow,
    cmd: WindowCmd,
) -> client::Result<(WindowLoad, Option<usize>)> {
    Ok(match cmd {
        WindowCmd::Around {
            partition,
            offset,
            before,
            after,
        } => {
            let l = vw.load_around(partition, offset, before, after).await?;
            (l, None)
        }
        WindowCmd::Start { rows } => {
            vw.refresh_bounds().await?;
            let l = vw.load_start(rows).await?;
            (l, Some(0))
        }
        WindowCmd::End { rows } => {
            vw.refresh_bounds().await?;
            let l = vw.load_end(rows).await?;
            let last = l.rows.len().saturating_sub(1);
            (l, Some(last))
        }
        WindowCmd::Time { ts, rows } => {
            let l = vw.load_time(ts, rows / 3, rows - rows / 3).await?;
            let a = l.anchor;
            (l, Some(a))
        }
        WindowCmd::Offset {
            partition,
            offset,
            rows,
        } => {
            let p = partition
                .or_else(|| vw.bounds().first().map(|b| b.partition))
                .unwrap_or(0);
            let l = vw.load_around(p, offset, rows / 3, rows - rows / 3).await?;
            let a = l.anchor;
            (l, Some(a))
        }
        WindowCmd::Rank { micros, rows } => {
            vw.refresh_bounds().await?;
            let l = vw
                .load_rank(f64::from(micros) / 1e6, rows / 3, rows - rows / 3)
                .await?;
            let a = l.anchor;
            (l, Some(a))
        }
        WindowCmd::Find(_) | WindowCmd::CancelFind => {
            return Err(client::Error::Other(
                "find is not a navigation command".into(),
            ));
        }
    })
}

async fn decode_cached(
    cache: &mut RowCache<(i32, i64), DecodedRecord>,
    decoder: &kaf_core::record::decode::DecoderChain,
    r: client::records::ConsumedRecord,
) -> DecodedRecord {
    let key = (r.partition, r.offset);
    if let Some(d) = cache.get(&key) {
        return d.clone();
    }
    let d = DecodedRecord::decode(r, decoder).await;
    cache.insert(key, d.clone());
    d
}

async fn window_update(
    topic: &str,
    load: WindowLoad,
    select: Option<usize>,
    cache: &mut RowCache<(i32, i64), DecodedRecord>,
    decoder: &kaf_core::record::decode::DecoderChain,
) -> WindowUpdate {
    let select = select
        .and_then(|i| load.rows.get(i))
        .map(|r| (r.partition, r.offset));
    let mut rows = Vec::with_capacity(load.rows.len());
    for r in load.rows {
        rows.push(decode_cached(cache, decoder, r).await);
    }
    WindowUpdate {
        topic: topic.to_string(),
        rows,
        append: false,
        select,
        rank: load.rank,
        total: load.total,
        at_start: load.at_start,
        at_end: load.at_end,
    }
}

/// A case-insensitive search for `text` in key or value bytes.
fn find_pattern(text: &str) -> SearchPattern {
    match regex::bytes::Regex::new(&format!("(?i){}", regex::escape(text))) {
        Ok(re) => SearchPattern::Regex {
            re,
            field: Field::KeyOrValue,
        },
        Err(_) => SearchPattern::Substring {
            needle: text.as_bytes().to_vec(),
            field: Field::KeyOrValue,
        },
    }
}

/// The whole-topic find: cache-first, fetch-ahead, progress in the status
/// line. Picks the nearest hit after (or before) `anchor` in time order and,
/// when nothing is found, once more from the other end.
fn spawn_find(
    ct: Arc<CachedTopic>,
    bounds: Vec<client::records::PartitionOffsets>,
    f: FindSpec,
    topic: String,
    epoch: u64,
    out: UnboundedSender<Envelope>,
    ev: UnboundedSender<Ev>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let send = |u: FindUpdate| {
            let _ = out.send(Envelope {
                epoch,
                update: Update::Find(topic.clone(), u),
            });
        };
        let dir = if f.forward {
            Direction::Forward
        } else {
            Direction::Backward
        };
        // Per-partition start positions from the anchor.
        let mut from = std::collections::BTreeMap::new();
        if let Some((p, o, ts)) = f.anchor
            && let Ok(at) = ct.seek_time(ts, &bounds).await
        {
            for (b, &n) in bounds.iter().zip(&at.next) {
                from.insert(b.partition, n);
            }
            from.insert(p, if f.forward { o + 1 } else { o });
        }
        let mut wrapped = false;
        let mut from = Some(from);
        loop {
            let spec = SearchSpec {
                pattern: find_pattern(&f.text),
                direction: dir,
                partitions: bounds.iter().map(|b| b.partition).collect(),
                from: from.take().unwrap_or_default(),
                limit: bounds.len().max(1) * 2,
            };
            let mut rx = ct.search(spec);
            let mut hits = Vec::new();
            let mut prog: std::collections::BTreeMap<i32, (i64, i64)> = Default::default();
            let mut last_sent = (0i64, 0usize);
            let mut error = None;
            while let Some(e) = rx.recv().await {
                match e {
                    SearchEvent::Match(r) => hits.push(r),
                    SearchEvent::Progress(p) => {
                        prog.insert(p.partition, (p.done, p.total));
                        let done: i64 = prog.values().map(|v| v.0).sum();
                        let total: i64 = prog.values().map(|v| v.1).sum();
                        if (done, hits.len()) != last_sent {
                            last_sent = (done, hits.len());
                            send(FindUpdate::Progress {
                                done,
                                total,
                                matches: hits.len(),
                            });
                        }
                    }
                    SearchEvent::Error(e) => error = Some(e),
                    SearchEvent::Done => break,
                }
            }
            if let Some(e) = error {
                send(FindUpdate::Error(e));
                return;
            }
            // Nearest to the anchor in (time, partition, offset) order.
            let key = |r: &client::records::ConsumedRecord| (r.timestamp, r.partition, r.offset);
            let after_anchor = |r: &client::records::ConsumedRecord| match f.anchor {
                Some((p, o, ts)) if !wrapped => {
                    if f.forward {
                        key(r) > (ts, p, o)
                    } else {
                        key(r) < (ts, p, o)
                    }
                }
                _ => true,
            };
            hits.retain(after_anchor);
            let best = if f.forward {
                hits.into_iter().min_by_key(key)
            } else {
                hits.into_iter().max_by_key(key)
            };
            match best {
                Some(r) => {
                    let _ = ev.send(Ev::Found(Some(r), wrapped));
                    return;
                }
                None if !wrapped && f.anchor.is_some() => {
                    wrapped = true;
                    from = Some(Default::default());
                }
                None => {
                    let _ = ev.send(Ev::Found(None, wrapped));
                    return;
                }
            }
        }
    })
}
