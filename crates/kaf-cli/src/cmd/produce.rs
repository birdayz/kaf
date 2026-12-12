//! `kaf produce` (RFC 0002, RFC 0006 "Produce pipeline", RFC 0009 "Producing
//! from pipes"; audit P1-P10).

use std::collections::{BTreeMap, VecDeque};
use std::io::{self, IsTerminal, Write};

use clap::{Args, ValueEnum};
use kaf_core::client::{
    Acks, Bytes, Compression, Delivered, Header, PendingDelivery, ProducerOptions,
};
use kaf_core::record::input::{InputFormat, InputRecord, Split, Units, parse_unit};
use kaf_core::record::partitioner::Strategy;
use kaf_core::record::template::Templates;
use kaf_core::record::{RecordError, b64_decode};
use kaf_core::time::{now_ms, parse_timestamp};
use serde::Serialize;
use tokio::sync::mpsc;

use crate::Ctx;
use crate::cmd::codec_args::EncodeArgs;
use crate::output::Format;
use kaf_core::record_codec::RecordEncoder;

#[derive(Args)]
pub struct ProduceArgs {
    topic: String,
    /// Key for every record (default: null key)
    #[arg(short = 'k', long)]
    key: Option<String>,
    /// --key is base64; use the decoded bytes
    #[arg(long, requires = "key")]
    raw_key: bool,
    /// Send a null key even if the input has one
    #[arg(long, conflicts_with = "key")]
    null_key: bool,
    /// Header KEY:VALUE (repeatable); replaces headers from the input
    #[arg(short = 'H', long = "header", value_name = "KEY:VALUE")]
    headers: Vec<String>,
    /// Send each record N times
    #[arg(short = 'n', long, value_name = "N", default_value_t = 1)]
    repeat: u64,
    /// Partition to write to (overrides the partitioner and the input)
    #[arg(short = 'p', long, value_name = "P")]
    partition: Option<i32>,
    /// java (default), librdkafka, librdkafka-murmur2, sarama, sarama-reference,
    /// round-robin, random, sticky; kaf 0.2's jvm|rand|rr|hash also work
    #[arg(long, value_name = "NAME")]
    partitioner: Option<Strategy>,
    /// Record timestamp: RFC 3339, epoch ms, or relative (-1h)
    #[arg(long, value_name = "TIME", allow_hyphen_values = true)]
    timestamp: Option<String>,
    /// line: one record per line; full: all of stdin is one record
    #[arg(long, value_enum, default_value_t = InputMode::Line)]
    input_mode: InputMode,
    /// What each line contains
    #[arg(long, value_enum, default_value_t = InputArg::Lines)]
    input: InputArg,
    /// Maximum input line length in bytes [default: unlimited]
    #[arg(long, value_name = "BYTES")]
    line_length_limit: Option<usize>,
    /// Split each line into key and value at the first SEP (kcat -K)
    #[arg(short = 'K', long, value_name = "SEP")]
    key_separator: Option<String>,
    /// Records are NUL-separated instead of newline-separated
    #[arg(short = '0')]
    nul: bool,
    /// Send a tombstone (null value) for --key; reads no input
    #[arg(long, requires = "key")]
    tombstone: bool,
    /// Ignore partitions from --input jsonl and use the partitioner
    #[arg(long)]
    ignore_partition: bool,
    /// Compression of produced batches
    #[arg(long, value_enum, default_value_t = CompressionArg::None)]
    compression: CompressionArg,
    /// Acknowledgements to wait for before a record counts as sent
    #[arg(long, value_enum, default_value_t = AcksArg::All)]
    acks: AcksArg,
    /// Report failed records and keep going
    #[arg(long, conflicts_with = "transactional_id")]
    continue_on_error: bool,
    /// Write all records in one transaction under this ID: all of them become
    /// visible to read_committed readers, or none (any error aborts)
    #[arg(long, value_name = "ID")]
    transactional_id: Option<String>,
    /// Render each input as a MiniJinja template: {{ i }}, {{ line }},
    /// uuid(), now(), now_ms(), rand_int(a, b), env("NAME")
    #[arg(long)]
    template: bool,
    #[command(flatten)]
    encode: EncodeArgs,
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum InputMode {
    Line,
    Full,
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum InputArg {
    /// The value itself
    #[value(alias = "default")]
    Lines,
    /// Record objects: kaf record schema or kaf 0.2 json-each-row
    #[value(alias = "json-each-row", alias = "json")]
    Jsonl,
    Hex,
    Base64,
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum CompressionArg {
    None,
    Gzip,
    Snappy,
    Lz4,
    Zstd,
}

#[derive(Clone, Copy, PartialEq, Eq, ValueEnum)]
enum AcksArg {
    /// All in-sync replicas (idempotent)
    All,
    /// Leader only (disables idempotence)
    #[value(alias = "1")]
    Leader,
    /// No acknowledgement (disables idempotence)
    #[value(alias = "0")]
    None,
}

/// Records in flight before reading more input.
const MAX_IN_FLIGHT: usize = 10_000;
/// Records of one `--repeat` expanded and enqueued at a time.
const REPEAT_CHUNK: u64 = 1024;

/// Everything that turns an input unit into records.
struct Recipe {
    format: InputFormat,
    key_separator: Option<Vec<u8>>,
    key: Option<Option<Bytes>>,
    headers: Option<Vec<Header>>,
    partition: Option<i32>,
    ignore_partition: bool,
    timestamp: Option<i64>,
    tombstone: bool,
    templates: Option<Templates>,
    partitions: i32,
}

impl Recipe {
    /// The records of repeat indexes `range` of one input unit. `--repeat`
    /// is expanded a chunk at a time (see [`REPEAT_CHUNK`]), so `-n 1000000`
    /// never holds a million records.
    fn records(
        &self,
        line: u64,
        unit: &[u8],
        range: std::ops::Range<u64>,
    ) -> Result<Vec<InputRecord>, RecordError> {
        let mut out =
            Vec::with_capacity(range.end.saturating_sub(range.start).min(REPEAT_CHUNK) as usize);
        let mut parsed: Option<InputRecord> = None;
        for i in range {
            let input = match &self.templates {
                Some(t) => {
                    let src = std::str::from_utf8(unit).map_err(|_| RecordError::Input {
                        line,
                        message: "--template input must be UTF-8".into(),
                    })?;
                    Some(parse_unit(
                        t.render(src, i, line)?.as_bytes(),
                        self.format,
                        self.key_separator.as_deref(),
                        line,
                    )?)
                }
                None => None,
            };
            let r = match input {
                Some(r) => r,
                None => match &parsed {
                    Some(r) => r.clone(),
                    None => {
                        let r = parse_unit(unit, self.format, self.key_separator.as_deref(), line)?;
                        parsed = Some(r.clone());
                        r
                    }
                },
            };
            out.push(self.apply(r, line)?);
        }
        Ok(out)
    }

    /// Flags override the input (RFC 0009).
    fn apply(&self, mut input: InputRecord, line: u64) -> Result<InputRecord, RecordError> {
        let mut r = std::mem::take(&mut input.record);
        if let Some(k) = &self.key {
            r.key = k.clone();
            input.key_schema = None; // the input's key schema described another key
            r.headers
                .retain(|h| h.key != kaf_core::codec::wire::KEY_SCHEMA_ID_HEADER);
        } else if !input.has_key {
            r.key = None; // audit P1: no -k means a null key
        }
        if let Some(h) = &self.headers {
            r.headers = h.clone();
        }
        if self.ignore_partition {
            r.partition = None;
        }
        if self.partition.is_some() {
            r.partition = self.partition;
        }
        if self.timestamp.is_some() {
            r.timestamp = self.timestamp;
        }
        if self.tombstone {
            r.value = None;
        }
        if let Some(p) = r.partition
            && !(0..self.partitions).contains(&p)
        {
            return Err(RecordError::Input {
                line,
                message: format!(
                    "partition {p} does not exist (the topic has {} partitions); --ignore-partition re-partitions",
                    self.partitions
                ),
            });
        }
        input.record = r;
        Ok(input)
    }
}

#[derive(Serialize)]
struct Result_ {
    line: u64,
    partition: i32,
    offset: i64,
}

#[derive(Serialize)]
struct Failure {
    line: u64,
    error: String,
}

impl Failure {
    fn new(line: u64, e: &anyhow::Error) -> Self {
        Self {
            line,
            error: crate::exit::chain_message(e),
        }
    }
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "line {}: {}", self.line, self.error)
    }
}

pub async fn produce(ctx: &Ctx, a: ProduceArgs) -> anyhow::Result<()> {
    let per_record = match ctx.out.format {
        None => false,
        Some(Format::Jsonl | Format::JsonEachRow) => true,
        Some(f) => anyhow::bail!(
            "-o {} is not supported by produce; use -o jsonl for per-record results",
            f.name()
        ),
    };
    crate::cmd::topic::ensure_writable(ctx)?;
    if a.repeat == 0 {
        anyhow::bail!("--repeat must be at least 1");
    }
    let key = if a.null_key {
        Some(None)
    } else {
        match &a.key {
            Some(k) if a.raw_key => {
                Some(Some(Bytes::from(b64_decode(k).map_err(|e| {
                    anyhow::anyhow!("--raw-key: --key is not base64: {e}")
                })?)))
            }
            Some(k) => Some(Some(Bytes::copy_from_slice(k.as_bytes()))),
            None => None,
        }
    };
    let headers = if a.headers.is_empty() {
        None
    } else {
        Some(
            a.headers
                .iter()
                .map(|h| match h.split_once(':') {
                    Some((k, v)) if !k.is_empty() => {
                        Ok(Header::new(k, Some(Bytes::copy_from_slice(v.as_bytes()))))
                    }
                    _ => Err(anyhow::anyhow!("invalid header {h:?}: expected KEY:VALUE")),
                })
                .collect::<anyhow::Result<Vec<_>>>()?,
        )
    };
    let timestamp = a
        .timestamp
        .as_deref()
        .map(|t| parse_timestamp(t, now_ms()))
        .transpose()?;
    let strategy = match a.partitioner {
        Some(s) => s,
        None => match &ctx.profile()?.cluster.partitioner {
            Some(p) => p.parse()?,
            None => Strategy::default(),
        },
    };

    // Resolve schemas before connecting: typos and missing subjects fail fast.
    let encoder = a.encode.build(ctx, &a.topic).await?;
    let client = ctx.connect().await?;
    // Metadata-only check first: asking the producer waits out the whole metadata
    // timeout (60 s) for a topic that does not exist. A topic created a moment
    // ago may not be visible on every broker yet, so allow a short grace.
    let partitions = partition_count_with_grace(&client, &a.topic)
        .await
        .map_err(|e| match e {
            kaf_core::client::Error::TopicNotFound(_) => crate::exit::with_message(
                e.clone(),
                format!("{e}; create it with `kaf topic create {}`", a.topic),
            ),
            e => e.into(),
        })?;
    let producer = client
        .producer(&ProducerOptions {
            acks: match a.acks {
                AcksArg::All => Acks::All,
                AcksArg::Leader => Acks::Leader,
                AcksArg::None => Acks::None,
            },
            compression: match a.compression {
                CompressionArg::None => Compression::None,
                CompressionArg::Gzip => Compression::Gzip,
                CompressionArg::Snappy => Compression::Snappy,
                CompressionArg::Lz4 => Compression::Lz4,
                CompressionArg::Zstd => Compression::Zstd,
            },
            partitioner: strategy.record_partitioner(),
            linger: None,
            transactional_id: a.transactional_id.clone(),
        })
        .await?;

    let recipe = Recipe {
        format: match a.input {
            InputArg::Lines => InputFormat::Lines,
            InputArg::Jsonl => InputFormat::Jsonl,
            InputArg::Hex => InputFormat::Hex,
            InputArg::Base64 => InputFormat::Base64,
        },
        key_separator: a.key_separator.as_ref().map(|s| s.as_bytes().to_vec()),
        key,
        headers,
        partition: a.partition,
        ignore_partition: a.ignore_partition,
        timestamp,
        tombstone: a.tombstone,
        templates: a.template.then(Templates::new),
        partitions,
    };

    let diag = io::stderr().is_terminal();
    let rx = if a.tombstone {
        let (tx, rx) = mpsc::channel(1);
        tx.send(Ok((1, Vec::new()))).await.ok();
        rx
    } else {
        if io::stdin().is_terminal() && diag {
            eprintln!(
                "Reading records from stdin ({}); press Ctrl-D to send.",
                match (a.input_mode, a.nul) {
                    (InputMode::Full, _) => "all input is one record",
                    (_, true) => "NUL-separated",
                    _ => "one per line",
                }
            );
        }
        let split = match (a.input_mode, a.nul) {
            (InputMode::Full, _) => Split::Full,
            (_, true) => Split::Delimited { delimiter: 0 },
            _ => Split::Delimited { delimiter: b'\n' },
        };
        read_stdin(split, a.line_length_limit)
    };

    let mut stats = Stats::default();
    let transactional = a.transactional_id.is_some();
    // In a transaction, per-record results are held back until the commit:
    // offsets of an aborted transaction must not be reported as written.
    let mut held: Vec<u8> = Vec::new();
    let mut outcome = if transactional {
        pipeline(
            &producer,
            &a,
            &recipe,
            &encoder,
            rx,
            Sink {
                out: &mut held,
                stats: &mut stats,
                per_record,
            },
        )
        .await
    } else {
        let mut stdout = io::BufWriter::new(io::stdout());
        let r = pipeline(
            &producer,
            &a,
            &recipe,
            &encoder,
            rx,
            Sink {
                out: &mut stdout,
                stats: &mut stats,
                per_record,
            },
        )
        .await;
        stdout.flush()?;
        r
    };
    if transactional {
        if outcome.is_ok() && stats.failed == 0 {
            if let Err(e) = producer.commit().await {
                outcome = Err(commit_failed(&mut stats, &e));
            }
        } else {
            let aborted = producer.abort().await;
            if diag && stats.sent > 0 {
                eprintln!(
                    "Transaction aborted: none of the {} records sent are visible.",
                    stats.sent
                );
            }
            stats = Stats::default();
            if let Err(e) = aborted {
                eprintln!("warning: aborting the transaction: {e}");
            }
            held.clear();
        }
        if outcome.is_ok() {
            io::stdout().write_all(&held)?;
            io::stdout().flush()?;
        }
    }
    let closed = producer.close().await;
    if diag {
        stats.summary(&a.topic);
    }
    outcome?;
    closed?;
    if stats.failed > 0 {
        anyhow::bail!(
            "{} of {} records failed",
            stats.failed,
            stats.failed + stats.sent
        );
    }
    Ok(())
}

/// Reads stdin on its own thread, so the producer keeps sending while the
/// input is idle (interactive use, slow pipes).
fn read_stdin(
    split: Split,
    max_len: Option<usize>,
) -> mpsc::Receiver<Result<(u64, Vec<u8>), RecordError>> {
    let (tx, rx) = mpsc::channel(1024);
    std::thread::spawn(move || {
        let stdin = io::stdin();
        let units = Units::new(stdin.lock(), split, max_len);
        for u in units {
            let stop = u.is_err();
            if tx.blocking_send(u).is_err() || stop {
                break;
            }
        }
    });
    rx
}

/// A failed commit leaves the records invisible to read_committed readers, so the
/// "Sent N records" summary must not claim them (like the abort branch).
fn commit_failed(stats: &mut Stats, e: &dyn std::fmt::Display) -> anyhow::Error {
    *stats = Stats::default();
    anyhow::anyhow!("committing the transaction: {e}")
}

#[derive(Default)]
struct Stats {
    sent: u64,
    failed: u64,
    /// Offset range per partition.
    ranges: BTreeMap<i32, (i64, i64)>,
    last: Option<Delivered>,
}

impl Stats {
    fn record(&mut self, d: Delivered) {
        self.sent += 1;
        self.last = Some(d);
        if d.offset >= 0 {
            let e = self
                .ranges
                .entry(d.partition)
                .or_insert((d.offset, d.offset));
            e.0 = e.0.min(d.offset);
            e.1 = e.1.max(d.offset);
        }
    }

    fn summary(&self, topic: &str) {
        match (self.sent, self.last) {
            (0, _) => {}
            // The kaf 0.2 line.
            (1, Some(d)) => eprintln!(
                "Sent record to partition {} at offset {}.",
                d.partition, d.offset
            ),
            (n, _) => {
                let parts: Vec<String> = self
                    .ranges
                    .iter()
                    .map(|(p, (lo, hi))| {
                        if lo == hi {
                            format!("p{p} {lo}")
                        } else {
                            format!("p{p} {lo}–{hi}")
                        }
                    })
                    .collect();
                eprintln!("Sent {n} records to {topic}: {}", parts.join(", "));
            }
        }
        if self.failed > 0 {
            eprintln!("{} records failed.", self.failed);
        }
    }
}

enum Event {
    Unit(Option<Result<(u64, Vec<u8>), RecordError>>),
    /// The next chunk of the unit being repeated.
    Chunk,
    Delivered(anyhow::Result<Delivered>),
}

async fn front(q: &mut VecDeque<(u64, PendingDelivery)>) -> anyhow::Result<Delivered> {
    match q.front_mut() {
        Some((_, d)) => Ok(d.await?),
        None => std::future::pending().await,
    }
}

/// Enqueues records as input arrives and reports acknowledgements in input
/// order (audit P8: pipelined, not one round trip per record).
/// Where the pipeline reports.
struct Sink<'a> {
    out: &'a mut dyn Write,
    stats: &'a mut Stats,
    /// Print a result line per record on `out`.
    per_record: bool,
}

async fn pipeline(
    producer: &kaf_core::client::Producer,
    a: &ProduceArgs,
    recipe: &Recipe,
    encoder: &RecordEncoder,
    mut rx: mpsc::Receiver<Result<(u64, Vec<u8>), RecordError>>,
    sink: Sink<'_>,
) -> anyhow::Result<()> {
    let Sink {
        out,
        stats,
        per_record,
    } = sink;
    let mut queue: VecDeque<(u64, PendingDelivery)> = VecDeque::new();
    let mut input_done = false;
    let mut first_error: Option<anyhow::Error> = None;
    let fail = |line: u64,
                e: anyhow::Error,
                out: &mut dyn Write,
                stats: &mut Stats|
     -> anyhow::Result<()> {
        stats.failed += 1;
        let failure = Failure::new(line, &e);
        if per_record {
            serde_json::to_writer(&mut *out, &failure)?;
            writeln!(out)?;
        }
        if a.continue_on_error {
            eprintln!("error: {failure}");
            Ok(())
        } else {
            Err(e.context(format!("line {line}")))
        }
    };
    // The input unit being expanded by `--repeat`: (line, unit, next index).
    let mut repeating: Option<(u64, std::sync::Arc<Vec<u8>>, u64)> = None;
    loop {
        if input_done {
            repeating = None;
        }
        if input_done && queue.is_empty() {
            break;
        }
        let event = tokio::select! {
            biased;
            d = front(&mut queue), if !queue.is_empty() => Event::Delivered(d),
            () = std::future::ready(()), if repeating.is_some() && queue.len() < MAX_IN_FLIGHT => Event::Chunk,
            u = rx.recv(), if !input_done && repeating.is_none() && queue.len() < MAX_IN_FLIGHT => Event::Unit(u),
        };
        match event {
            Event::Delivered(result) => {
                let Some((line, _)) = queue.pop_front() else {
                    continue;
                };
                match result {
                    Ok(d) => {
                        stats.record(d);
                        if per_record {
                            serde_json::to_writer(
                                &mut *out,
                                &Result_ {
                                    line,
                                    partition: d.partition,
                                    offset: d.offset,
                                },
                            )?;
                            writeln!(out)?;
                        }
                    }
                    Err(e) => {
                        if let Err(e) = fail(line, e, &mut *out, stats) {
                            first_error.get_or_insert(e);
                            input_done = true;
                        }
                    }
                }
                if queue.is_empty() || per_record {
                    out.flush()?;
                }
            }
            Event::Unit(None) => input_done = true,
            Event::Unit(Some(Err(e))) => {
                // Unreadable input (I/O, line limit): stop reading.
                input_done = true;
                let line = match &e {
                    RecordError::Input { line, .. } => *line,
                    _ => 0,
                };
                let e = anyhow::Error::new(e);
                stats.failed += 1;
                first_error.get_or_insert(if line > 0 {
                    e
                } else {
                    e.context("reading stdin")
                });
            }
            Event::Unit(Some(Ok((line, unit)))) => {
                repeating = Some((line, std::sync::Arc::new(unit), 0));
            }
            Event::Chunk => {
                let Some((line, unit, from)) = repeating.take() else {
                    continue;
                };
                let to = (from + REPEAT_CHUNK).min(a.repeat);
                if to < a.repeat {
                    repeating = Some((line, std::sync::Arc::clone(&unit), to));
                }
                let records = match recipe.records(line, &unit, from..to) {
                    Ok(r) => r,
                    Err(e) => {
                        if let Err(e) = fail(
                            line,
                            anyhow::anyhow!(strip_line(&e, line)),
                            &mut *out,
                            stats,
                        ) {
                            first_error.get_or_insert(e);
                            input_done = true;
                        }
                        continue;
                    }
                };
                for input in records {
                    let mut r = input.record;
                    if let Err(e) = encoder
                        .encode(
                            &a.topic,
                            &mut r,
                            input.key_schema.as_ref(),
                            input.value_schema.as_ref(),
                        )
                        .await
                    {
                        if let Err(e) = fail(line, e.into(), &mut *out, stats) {
                            first_error.get_or_insert(e);
                            input_done = true;
                            break;
                        }
                        continue;
                    }
                    match producer.enqueue(&a.topic, r).await {
                        Ok(d) => queue.push_back((line, d)),
                        Err(e) => {
                            if let Err(e) = fail(line, e.into(), &mut *out, stats) {
                                first_error.get_or_insert(e);
                                input_done = true;
                                break;
                            }
                        }
                    }
                }
            }
        }
    }
    out.flush()?;
    match first_error {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// `line N: msg` → `msg`, since the caller adds the line itself.
fn strip_line(e: &RecordError, line: u64) -> String {
    let s = e.to_string();
    s.strip_prefix(&format!("line {line}: "))
        .map(str::to_string)
        .unwrap_or(s)
}

/// Partitions of `topic`; a missing topic is retried for a few seconds, since
/// metadata of a freshly created topic reaches the brokers asynchronously.
async fn partition_count_with_grace(
    client: &kaf_core::client::Client,
    topic: &str,
) -> Result<i32, kaf_core::client::Error> {
    const GRACE: std::time::Duration = std::time::Duration::from_secs(10);
    let start = std::time::Instant::now();
    loop {
        match client.partition_count(topic).await {
            Err(kaf_core::client::Error::TopicNotFound(_)) if start.elapsed() < GRACE => {
                tokio::time::sleep(std::time::Duration::from_millis(250)).await;
            }
            other => return other,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jsonl_and_diagnostic_share_one_copy_of_an_embedded_cause() {
        let e = anyhow::anyhow!("bad datum").context("encoding value: bad datum");
        let failure = Failure::new(3, &e);
        assert_eq!(failure.to_string(), "line 3: encoding value: bad datum");
        assert_eq!(
            serde_json::to_value(failure).unwrap(),
            serde_json::json!({"line": 3, "error": "encoding value: bad datum"})
        );
    }

    #[test]
    fn failed_commit_drops_the_sent_summary() {
        let mut stats = Stats {
            sent: 100,
            ..Stats::default()
        };
        stats.ranges.insert(0, (0, 99));
        let e = commit_failed(&mut stats, &"coordinator unavailable");
        assert_eq!(stats.sent, 0);
        assert!(stats.ranges.is_empty() && stats.last.is_none());
        assert!(e.to_string().contains("committing the transaction"), "{e}");
    }
}
