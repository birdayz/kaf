//! `kaf consume` and `kaf query` (RFC 0002, RFC 0006 "Key-routed lookups",
//! RFC 0009 "Records").

use std::collections::BTreeMap;
use std::io::{self, IsTerminal, Write};
use std::sync::Arc;

use clap::Args;
use kaf_core::cache::{RecordSource, cached_consume};
use kaf_core::client::{ConsumeOptions, GroupConsumeOptions, StartOffset};
use kaf_core::codec::Decoder;
use kaf_core::record::decode::DecoderChain;
use kaf_core::record::filter::{HeaderFilter, RecordFilter};
use kaf_core::record::format::DecodedRecord;
use kaf_core::record::offset::parse_start_offset;
use kaf_core::record::partitioner::Strategy;
use kaf_core::time::now_ms;

use crate::Ctx;
use crate::cmd::codec_args::{DecodeArgs, print_warnings};
use crate::record_out::{RecordFormat, RecordWriter, parse_delimiter, parse_template};

/// How records are printed: shared by `consume`, `query` and `group peek`.
#[derive(Args, Clone, Default)]
pub struct OutputArgs {
    /// kcat-style output: %t topic, %p partition, %o offset, %k key, %s value,
    /// %T timestamp (ms), %h headers, %K/%S key/value length, \n \t \0
    #[arg(long = "format", value_name = "FMT")]
    template: Option<String>,
    /// Separate records with NUL (for value, raw, hex, base64)
    #[arg(short = '0', conflicts_with = "delimiter")]
    nul: bool,
    /// Record separator for value, raw, hex, base64 [default: \n]
    #[arg(long, value_name = "SEP")]
    delimiter: Option<String>,
    /// With -o jsonl: never embed JSON, keep bytes exact
    #[arg(long)]
    exact: bool,
    /// Same as -o raw (kaf 0.2)
    #[arg(long, hide = true)]
    raw: bool,
}

impl OutputArgs {
    /// The record format and delimiter selected by `-o` and these flags.
    pub(crate) fn resolve(&self, ctx: &Ctx) -> anyhow::Result<(RecordFormat, Vec<u8>)> {
        let format = if let Some(t) = &self.template {
            RecordFormat::Template(parse_template(t)?)
        } else if self.raw && ctx.out.format.is_none() {
            RecordFormat::Raw
        } else {
            RecordFormat::from_output(ctx.out.format, ctx.out.tty)?
        };
        let delimiter = if self.nul {
            vec![0]
        } else {
            self.delimiter
                .as_deref()
                .map_or_else(|| b"\n".to_vec(), parse_delimiter)
        };
        Ok((format, delimiter))
    }
}

#[derive(Args)]
pub struct ConsumeArgs {
    topic: String,
    /// Where to start: oldest|earliest, newest|latest, an offset, a time
    /// (RFC 3339, @EPOCH_MS) or a relative time (-1h, -15m)
    #[arg(long, value_name = "WHERE", allow_hyphen_values = true)]
    offset: Option<String>,
    /// Keep reading new records until interrupted
    #[arg(short = 'f', long)]
    follow: bool,
    /// Start at the last N offsets of each partition
    #[arg(short = 'n', long, value_name = "N", conflicts_with = "offset")]
    tail: Option<u32>,
    /// Stop each partition after N records
    #[arg(short = 'l', long = "limit-messages", value_name = "N")]
    limit_messages: Option<u64>,
    /// Stop after N records in total
    #[arg(long, value_name = "N")]
    max_messages: Option<u64>,
    /// Partitions to read (comma separated or repeated)
    #[arg(
        short = 'p',
        long = "partitions",
        visible_alias = "partition",
        value_delimiter = ',',
        value_name = "P"
    )]
    partitions: Vec<i32>,
    /// Consume as a member of this consumer group
    #[arg(short = 'g', long, value_name = "GROUP")]
    group: Option<String>,
    /// Commit the group's offsets for records read (with -g)
    #[arg(long, requires = "group")]
    commit: bool,
    /// Skip records of aborted transactions; stop at the last stable offset
    #[arg(long)]
    read_committed: bool,
    #[command(flatten)]
    filter: FilterArgs,
    #[command(flatten)]
    output: OutputArgs,
    #[command(flatten)]
    decode: DecodeArgs,
    /// What `--cache auto` means for this command (RFC 0010); `None`: on for
    /// a terminal.
    #[arg(skip)]
    cache_auto: Option<bool>,
}

#[derive(Args)]
struct FilterArgs {
    /// Only records with this header (KEY:VALUE, or KEY for presence; repeatable, all must match)
    #[arg(long = "header", value_name = "KEY:VALUE")]
    headers: Vec<String>,
    /// Only records with this key; reads only the key's partition unless
    /// --all-partitions or -p
    #[arg(short = 'k', long)]
    key: Option<String>,
    /// Only records whose value matches this regex
    #[arg(long, value_name = "REGEX")]
    grep: Option<String>,
    /// With --key: scan every partition instead of the key's
    #[arg(long, requires = "key")]
    all_partitions: bool,
    /// Partitioner that routes --key (default: the cluster's, else java)
    #[arg(long, value_name = "NAME")]
    partitioner: Option<Strategy>,
}

#[derive(Args)]
pub struct QueryArgs {
    topic: String,
    /// Key to look up
    #[arg(short = 'k', long, required = true)]
    key: String,
    /// Only records whose value matches this regex
    #[arg(long, value_name = "REGEX")]
    grep: Option<String>,
    /// Scan every partition instead of the key's
    #[arg(long)]
    all_partitions: bool,
    /// Partitioner that routes the key (default: the cluster's, else java)
    #[arg(long, value_name = "NAME")]
    partitioner: Option<Strategy>,
    /// Skip records of aborted transactions
    #[arg(long)]
    read_committed: bool,
    #[command(flatten)]
    decode: DecodeArgs,
}

pub async fn query(ctx: &Ctx, a: QueryArgs) -> anyhow::Result<()> {
    // `query` is `consume --key` with C1 termination (audit C2).
    consume(
        ctx,
        ConsumeArgs {
            topic: a.topic,
            offset: None,
            follow: false,
            tail: None,
            limit_messages: None,
            max_messages: None,
            partitions: Vec::new(),
            group: None,
            commit: false,
            read_committed: a.read_committed,
            filter: FilterArgs {
                headers: Vec::new(),
                key: Some(a.key),
                grep: a.grep,
                all_partitions: a.all_partitions,
                partitioner: a.partitioner,
            },
            output: OutputArgs::default(),
            decode: a.decode,
            // Key lookups repeat; the key index makes them cheap (RFC 0010).
            cache_auto: Some(true),
        },
    )
    .await
}

/// Prints a finite stream of records (`group peek`) like `consume` does:
/// same formats (`-o`), decoders and C1 termination. Returns records printed.
pub async fn print_peek(
    ctx: &Ctx,
    mut stream: RecordSource,
    output: OutputArgs,
    decoder: &DecoderChain,
    codec: &Decoder,
) -> anyhow::Result<u64> {
    let (format, delimiter) = output.resolve(ctx)?;
    let writer = RecordWriter::new(format, delimiter, output.exact, &ctx.out);
    let filter = RecordFilter {
        key: None,
        headers: Vec::new(),
        grep: None,
    };
    let mut a = ConsumeArgs::peek();
    a.output = output;
    // Event Hubs AMQP-encoded header values (audit C9), as in consume.
    let event_hubs = !a.output.exact
        && kaf_core::record::amqp::is_event_hubs(ctx.profile()?.cluster.provider.as_deref());
    let printed = run(
        &mut stream,
        &writer,
        &filter,
        &a,
        decoder,
        codec,
        event_hubs,
    )
    .await;
    let closed = stream.close().await;
    let printed = printed?;
    closed?;
    Ok(printed)
}

impl ConsumeArgs {
    /// Defaults for reading a bounded range without commits or limits.
    fn peek() -> Self {
        Self {
            topic: String::new(),
            offset: None,
            follow: false,
            tail: None,
            limit_messages: None,
            max_messages: None,
            partitions: Vec::new(),
            group: None,
            commit: false,
            read_committed: false,
            filter: FilterArgs {
                headers: Vec::new(),
                key: None,
                grep: None,
                all_partitions: false,
                partitioner: None,
            },
            output: OutputArgs::default(),
            decode: DecodeArgs::default(),
            cache_auto: None,
        }
    }
}

/// kaf 0.2 read `--header` as a comma-separated list (`a:1,b:2`). A comma
/// starts a new filter only when followed by `KEY:`, so values may contain
/// commas (`a:x,y` is one filter).
fn split_header_filters(arg: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut start = 0;
    for (i, c) in arg.char_indices() {
        if c == ',' && starts_filter(&arg[i + 1..]) {
            parts.push(&arg[start..i]);
            start = i + 1;
        }
    }
    parts.push(&arg[start..]);
    parts
}

fn starts_filter(rest: &str) -> bool {
    rest.split_once(':')
        .is_some_and(|(k, _)| !k.is_empty() && !k.contains(|c: char| c == ',' || c.is_whitespace()))
}

pub async fn consume(ctx: &Ctx, mut a: ConsumeArgs) -> anyhow::Result<()> {
    let (format, delimiter) = a.output.resolve(ctx)?;
    let filter = RecordFilter {
        key: a.filter.key.as_ref().map(|k| k.as_bytes().to_vec()),
        headers: a
            .filter
            .headers
            .iter()
            .flat_map(|h| split_header_filters(h))
            .map(HeaderFilter::parse)
            .collect::<Result<_, _>>()?,
        grep: a
            .filter
            .grep
            .as_deref()
            .map(RecordFilter::grep)
            .transpose()?,
    };
    let start = match (a.tail, &a.offset) {
        (Some(n), _) => StartOffset::Tail(n.into()),
        (None, Some(o)) => parse_start_offset(o, now_ms())?,
        (None, None) => StartOffset::Earliest,
    };
    let diag = io::stderr().is_terminal();
    // Before connecting: bad .proto files or proto types fail fast.
    let (decoder, codec) = a.decode.build(ctx)?;
    // `-l 0` is "no limit", as in kaf 0.2 (the flag's default was 0 and only a
    // positive value limited), so a script that passes the default explicitly
    // keeps reading everything.
    if a.limit_messages == Some(0) {
        a.limit_messages = None;
    }
    // `--max-messages 0` (new in kaf 1.0) can never print anything, so even
    // --follow ends immediately, before connecting: no group is joined (which
    // would rebalance its members) and nothing is committed.
    if a.max_messages == Some(0) {
        return Ok(());
    }

    let client = Arc::new(ctx.connect().await?);
    let mut partitions = (!a.partitions.is_empty()).then(|| a.partitions.clone());
    let mut routed = None;
    if let Some(key) = &a.filter.key
        && partitions.is_none()
        && !a.filter.all_partitions
        && a.group.is_none()
    {
        let strategy = match a.filter.partitioner {
            Some(s) => s,
            None => match &ctx.profile()?.cluster.partitioner {
                Some(p) => p.parse()?,
                None => Strategy::default(),
            },
        };
        let n = client.partition_count(&a.topic).await?;
        if let Some(p) = strategy.partition_for_key(key.as_bytes(), n) {
            partitions = Some(vec![p]);
            routed = Some((p, strategy));
        }
    }

    let mut stream = match &a.group {
        Some(group) => {
            if !a.partitions.is_empty() {
                anyhow::bail!("-p cannot be combined with -g: the group assigns partitions");
            }
            let reset = match start {
                StartOffset::Earliest | StartOffset::Latest => start,
                _ => anyhow::bail!(
                    "with -g, records start at the group's committed offsets; --offset only accepts oldest or newest (for partitions without a commit). Move the group with `kaf group commit`"
                ),
            };
            // audit C5: joining a live group rebalances its consumers.
            if a.commit {
                crate::cmd::topic::ensure_writable(ctx)?;
            }
            let members = client.group_member_count(group).await?;
            if members > 0 {
                let question = format!(
                    "Group {group:?} has {members} active member{}; joining triggers a rebalance and takes partitions away from them. Join anyway?",
                    if members == 1 { "" } else { "s" }
                );
                if !crate::confirm::confirm(&question, ctx.yes)
                    .map_err(|e| anyhow::anyhow!("group {group:?} has active members: {e}"))?
                {
                    anyhow::bail!("not joining group {group:?}");
                }
            }
            if !a.commit && diag {
                eprintln!(
                    "note: consuming as group {group:?} without --commit; the group's offsets will not move"
                );
            }
            RecordSource::Plain(Box::new(
                client
                    .consume_group(&GroupConsumeOptions {
                        group: group.clone(),
                        topic: a.topic.clone(),
                        reset,
                        follow: a.follow,
                        read_committed: a.read_committed,
                    })
                    .await?,
            ))
        }
        None => {
            // RFC 0010: bounded reads go through the record cache (never
            // `-f`, which is unbounded and would only fill it).
            let cache = if a.follow {
                None
            } else {
                ctx.record_cache(a.cache_auto.unwrap_or_else(|| io::stdout().is_terminal()))?
            };
            let source = cached_consume(
                &client,
                cache,
                &ConsumeOptions {
                    topic: a.topic.clone(),
                    partitions,
                    start,
                    follow: a.follow,
                    read_committed: a.read_committed,
                },
            )
            .await?;
            match &a.filter.key {
                Some(k) => source.with_key(k.as_bytes()),
                None => source,
            }
        }
    };
    if let Some((p, strategy)) = routed
        && diag
        && format == RecordFormat::Pretty
    {
        eprintln!(
            "Reading partition {p} only, where the {strategy} partitioner puts this key; --all-partitions scans all."
        );
    }

    let writer = RecordWriter::new(format, delimiter, a.output.exact, &ctx.out);
    // Event Hubs AMQP-encoded header values (audit C9): that provider only.
    let event_hubs = !a.output.exact
        && kaf_core::record::amqp::is_event_hubs(ctx.profile()?.cluster.provider.as_deref());
    let result = run(
        &mut stream,
        &writer,
        &filter,
        &a,
        &decoder,
        &codec,
        event_hubs,
    )
    .await;
    print_warnings(&codec);
    let closed = stream.close().await;
    let printed = result?;
    closed?;
    if printed == 0 && diag && !a.follow {
        match routed {
            Some((p, strategy)) => eprintln!(
                "No matching records in partition {p} ({strategy} partitioner). If the key was written by another client or before the partition count changed, try --all-partitions or --partitioner."
            ),
            None => eprintln!("No records."),
        }
    }
    Ok(())
}

/// Reads until the end snapshot, a limit, or Ctrl-C; returns records printed.
async fn run(
    stream: &mut RecordSource,
    writer: &RecordWriter<'_>,
    filter: &RecordFilter,
    a: &ConsumeArgs,
    decoder: &DecoderChain,
    codec: &Decoder,
    event_hubs: bool,
) -> anyhow::Result<u64> {
    let decodes = writer.format.decodes() && !a.output.exact;
    let mut w = io::BufWriter::new(io::stdout());
    let mut printed = 0u64;
    let mut per_partition: BTreeMap<i32, u64> = BTreeMap::new();
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);
    'outer: loop {
        let batch = tokio::select! {
            b = stream.next_batch() => b?,
            _ = &mut ctrl_c => break,
        };
        let Some(batch) = batch else { break };
        // Next offset per partition, for --commit.
        let mut consumed: BTreeMap<i32, i64> = BTreeMap::new();
        let mut finished = Vec::new();
        for mut rec in batch {
            if event_hubs {
                kaf_core::record::amqp::normalize_headers(&mut rec.headers);
            }
            let p = rec.partition;
            let count = per_partition.entry(p).or_default();
            if a.limit_messages.is_some_and(|l| *count >= l) {
                continue;
            }
            consumed.insert(p, rec.offset + 1);
            let d = if decodes {
                DecodedRecord::decode(rec, decoder).await
            } else {
                DecodedRecord::plain(rec)
            };
            if !filter.matches(&d.record, d.value.as_ref().map(|v| v.json.get())) {
                continue;
            }
            writer.write(&mut w, &d)?;
            *count += 1;
            printed += 1;
            if a.limit_messages.is_some_and(|l| *count >= l) {
                finished.push(p);
            }
            if a.max_messages.is_some_and(|m| printed >= m) {
                w.flush()?;
                commit(stream, a, &consumed).await?;
                break 'outer;
            }
        }
        w.flush()?;
        print_warnings(codec);
        commit(stream, a, &consumed).await?;
        for p in finished {
            stream.finish_partition(p).await;
        }
    }
    w.flush()?;
    Ok(printed)
}

async fn commit(
    stream: &RecordSource,
    a: &ConsumeArgs,
    consumed: &BTreeMap<i32, i64>,
) -> anyhow::Result<()> {
    if a.commit && !consumed.is_empty() {
        let offsets: Vec<(i32, i64)> = consumed.iter().map(|(&p, &o)| (p, o)).collect();
        stream
            .commit(&offsets)
            .await
            .map_err(|e| anyhow::anyhow!("committing offsets of group: {e}"))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::split_header_filters;

    #[test]
    fn header_lists_of_kaf_0_2() {
        assert_eq!(split_header_filters("a:1,b:2"), ["a:1", "b:2"]);
        assert_eq!(split_header_filters("a:1"), ["a:1"]);
        assert_eq!(split_header_filters("a:x,y"), ["a:x,y"]);
        assert_eq!(split_header_filters("a:x,b:y,z"), ["a:x", "b:y,z"]);
        assert_eq!(split_header_filters("a"), ["a"]);
    }
}
