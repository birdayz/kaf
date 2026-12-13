//! consume, get_record, produce.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use kaf_core::cache::{RecordSource, cache_for_cluster, cached_consume};
use kaf_core::client::{
    Acks, Client, ConsumeOptions, PendingDelivery, ProduceRecord as ClientRecord, ProducerOptions,
};
use kaf_core::codec::{Decoder, DecoderOptions, SchemaSelector};
use kaf_core::record::decode::{Decoded, DecoderChain, JsonDecoder};
use kaf_core::record::filter::{HeaderFilter as CoreHeaderFilter, RecordFilter};
use kaf_core::record::format::{DecodedRecord, field};
use kaf_core::record::offset::parse_start_offset;
use kaf_core::record::partitioner::Strategy;
use kaf_core::record::{
    Bytes, Encoding as CoreEncoding, Header as CoreHeader, StartOffset, TimestampType, b64_decode,
    b64_encode,
};
use kaf_core::record_codec::{EncodeSettings, RecordEncoder, SchemaDecoder};
use kaf_core::time::{format_utc, now_ms};
use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use super::cluster::plural;
use super::{CONSUME_DEADLINE, Ctx, Output};
use crate::access::Tier;
use crate::error::{ErrorKind, ToolError};
use crate::scope::ScopedCluster;
use crate::util;

/// A record as returned to agents. Same field names as the kaf record schema
/// (RFC 0009 `-o jsonl`), plus truncation info.
#[derive(Debug, Serialize, JsonSchema)]
pub struct Record {
    pub partition: i32,
    pub offset: i64,
    /// RFC 3339, UTC.
    pub timestamp: String,
    /// create or log_append.
    pub timestamp_type: String,
    pub headers: Vec<Header>,
    /// Null for a null key. Embedded JSON, a UTF-8 string or base64, see key_encoding.
    pub key: Value,
    /// Null when the key is null.
    pub key_encoding: Option<Encoding>,
    /// Null for a tombstone. Embedded JSON, a UTF-8 string or base64, see value_encoding.
    pub value: Value,
    /// Null when the value is null.
    pub value_encoding: Option<Encoding>,
    /// Schema Registry info when the key was decoded with a registered schema.
    pub key_schema: Option<Value>,
    /// Size of the value in bytes before truncation.
    pub value_bytes: usize,
    /// The value was cut to max_value_bytes; use get_record for all of it.
    pub value_truncated: bool,
    /// Schema Registry info when the value was decoded with a registered schema.
    pub value_schema: Option<Value>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Header {
    pub key: String,
    pub value: Option<String>,
    /// Null when the value is null.
    pub encoding: Option<Encoding>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Encoding {
    Json,
    Utf8,
    Base64,
}

impl From<CoreEncoding> for Encoding {
    fn from(e: CoreEncoding) -> Self {
        match e {
            CoreEncoding::Json => Self::Json,
            CoreEncoding::Utf8 => Self::Utf8,
            CoreEncoding::Base64 => Self::Base64,
        }
    }
}

/// Bytes as text: UTF-8 if possible, else base64.
fn text(b: &[u8]) -> (String, Encoding) {
    match std::str::from_utf8(b) {
        Ok(s) => (s.to_string(), Encoding::Utf8),
        Err(_) => (b64_encode(b), Encoding::Base64),
    }
}

/// A key or value as a JSON field (kaf-core's record format), cut to
/// `max` bytes. A truncated value is never embedded JSON: it is the text of
/// the first `max` bytes (of the decoded document, if any).
fn bounded_field(
    bytes: Option<&[u8]>,
    decoded: Option<&Decoded>,
    exact: bool,
    max: usize,
) -> (Value, Option<Encoding>, bool) {
    let Some(b) = bytes else {
        return (Value::Null, None, false);
    };
    let source: &[u8] = match decoded {
        Some(d) if !exact => d.json.get().as_bytes(),
        _ => b,
    };
    if source.len() <= max {
        let (f, enc) = field(Some(b), decoded, exact);
        let v = serde_json::to_value(&f).unwrap_or(Value::Null);
        return (v, enc.map(Encoding::from), false);
    }
    let cut = &source[..max];
    // Don't split a UTF-8 character.
    let cut = match std::str::from_utf8(cut) {
        Ok(_) => cut,
        Err(e) if e.error_len().is_none() => &cut[..e.valid_up_to()],
        Err(_) => cut,
    };
    let (s, enc) = text(cut);
    (Value::String(s), Some(enc), true)
}

fn to_record(d: &DecodedRecord, exact: bool, max_value: usize) -> Record {
    let r = &d.record;
    let (key, key_encoding, _) = bounded_field(r.key.as_deref(), d.key.as_ref(), exact, usize::MAX);
    let (value, value_encoding, value_truncated) =
        bounded_field(r.value.as_deref(), d.value.as_ref(), exact, max_value);
    Record {
        partition: r.partition,
        offset: r.offset,
        timestamp: format_utc(r.timestamp),
        timestamp_type: match r.timestamp_type {
            TimestampType::Create => "create",
            TimestampType::LogAppend => "log_append",
        }
        .to_string(),
        headers: r
            .headers
            .iter()
            .map(|h| {
                let (value, encoding) = match h.value.as_deref() {
                    Some(b) => {
                        let (s, e) = text(b);
                        (Some(s), Some(e))
                    }
                    None => (None, None),
                };
                Header {
                    key: h.key.clone(),
                    value,
                    encoding,
                }
            })
            .collect(),
        key,
        key_encoding,
        value,
        value_encoding,
        key_schema: d
            .key
            .as_ref()
            .and_then(|k| k.schema.as_ref())
            .filter(|_| !exact)
            .and_then(|s| serde_json::to_value(s).ok()),
        value_bytes: r.value.as_ref().map_or(0, Bytes::len),
        value_truncated,
        value_schema: d
            .value
            .as_ref()
            .and_then(|v| v.schema.as_ref())
            .filter(|_| !exact)
            .and_then(|s| serde_json::to_value(s).ok()),
    }
}

/// Parses `start`: kaf-core's `consume --offset` grammar, except that `-N`
/// means the last N offsets of each partition (kaf 0.2's `-1`/`-2` aliases
/// would surprise agents).
pub fn parse_start(s: &str) -> Result<StartOffset, ToolError> {
    let t = s.trim();
    if let Some(n) = t.strip_prefix('-')
        && !n.is_empty()
        && n.bytes().all(|b| b.is_ascii_digit())
    {
        return n
            .parse()
            .map(StartOffset::Tail)
            .map_err(|_| ToolError::invalid(format!("invalid start {s:?}")));
    }
    parse_start_offset(t, now_ms()).map_err(|e| {
        ToolError::invalid(e.to_string()).hint(
            "use earliest, latest, an offset like 1500, -N for the last N offsets of \
             each partition, an RFC 3339 timestamp like 2026-01-31T12:00:00Z or a time ago like -1h",
        )
    })
}

/// The cluster's default partitioning strategy (RFC 0006).
fn strategy(c: &ScopedCluster) -> Result<Strategy, ToolError> {
    match &c.profile.cluster.partitioner {
        Some(p) => p.parse().map_err(|e| {
            ToolError::invalid(format!("cluster {}: {e}", c.name))
                .hint("the kaf config names an unknown partitioner; ask the user to fix it")
        }),
        None => Ok(Strategy::default()),
    }
}

/// How keys and values are decoded: JSON, plus the cluster's Schema Registry
/// (Avro, Protobuf, JSON Schema in all ID placements) when it has one.
#[derive(Default)]
struct Decoding {
    chain: DecoderChain,
    decoder: Option<Arc<Decoder>>,
    /// The cluster's configured schema context (spelling of emitted subjects).
    configured: String,
}

impl Decoding {
    fn new(ctx: &Ctx, c: &ScopedCluster) -> Result<Self, ToolError> {
        let Some(registry) = ctx.registry_of(c)? else {
            return Ok(Self::default());
        };
        let configured = registry.context().to_string();
        let decoder = Arc::new(
            Decoder::new(
                Some(registry),
                DecoderOptions {
                    resolve_subjects: true,
                    ..Default::default()
                },
            )
            .map_err(|e| ToolError::from_codec(e, &c.name))?,
        );
        Ok(Self {
            chain: DecoderChain(vec![
                Box::new(SchemaDecoder(decoder.clone())),
                Box::new(JsonDecoder),
            ]),
            decoder: Some(decoder),
            configured,
        })
    }

    /// Spells the schema subjects of a record for reuse in the schema tools.
    fn qualify(&self, r: &mut Record) {
        qualify_schema(&mut r.key_schema, &self.configured);
        qualify_schema(&mut r.value_schema, &self.configured);
    }

    /// Decoder problems seen so far (unknown schema IDs, registry errors).
    fn warnings(&self) -> Vec<String> {
        self.decoder
            .as_ref()
            .map(|d| d.take_warnings())
            .unwrap_or_default()
    }
}

fn qualify_schema(v: &mut Option<Value>, configured: &str) {
    let Some(Value::Object(o)) = v else { return };
    let ctx = o
        .get("context")
        .and_then(Value::as_str)
        .unwrap_or(".")
        .to_string();
    if let Some(Value::String(s)) = o.get_mut("subject") {
        *s = super::schemas::shown_name(s, &ctx, configured);
    }
}

// -------------------------------------------------------------------- consume

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ConsumeArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    pub topic: String,
    /// Where to start: "earliest" (default), "latest", an offset ("1500"), "-N"
    /// for the last N offsets of each partition, an RFC 3339 timestamp, or a
    /// time ago ("-1h", "-30m"). To continue, pass next_offset from positions
    /// with that partition.
    #[serde(default)]
    pub start: Option<String>,
    /// Only these partitions (default: all; with key, only the key's partition).
    #[serde(default)]
    pub partitions: Option<Vec<i32>>,
    /// Maximum records to return (default 20, max 500).
    #[serde(default)]
    #[schemars(range(min = 1, max = 500))]
    pub limit: Option<u32>,
    /// Only records with exactly this key. Reads only the partition the
    /// cluster's partitioner maps the key to, unless partitions is given.
    #[serde(default)]
    pub key: Option<String>,
    /// Only records whose value (raw or decoded) matches this regular expression.
    #[serde(default)]
    pub grep: Option<String>,
    /// Only records having all of these headers (key and exact value).
    #[serde(default)]
    pub headers: Vec<HeaderFilter>,
    /// Decode keys and values as JSON (and with the Schema Registry, when
    /// configured) where possible (default true). False returns raw UTF-8 or base64.
    #[serde(default)]
    pub decode: Option<bool>,
    /// Truncate each value to this many bytes (default 4096, max 1048576).
    #[serde(default)]
    #[schemars(range(min = 1, max = 1_048_576))]
    pub max_value_bytes: Option<u32>,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct HeaderFilter {
    pub key: String,
    pub value: String,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ConsumeOutput {
    pub cluster: String,
    pub topic: String,
    pub records: Vec<Record>,
    /// Per partition read: where to continue and where the log ended at start.
    pub positions: Vec<Position>,
    /// True when the limit or the time budget stopped reading before the end.
    pub truncated: bool,
    /// "cache" for a cache-backed read with no completed broker data fetch;
    /// "broker" for a plain read or any mix of cached and fetched records.
    pub source: String,
    /// Decoding problems, e.g. schemas the registry doesn't know; such values
    /// are returned undecoded.
    pub warnings: Vec<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Position {
    pub partition: i32,
    /// Pass as start (with this partition) to continue.
    pub next_offset: i64,
    /// End of the log when reading started.
    pub end_offset: Option<i64>,
}

impl Output for ConsumeOutput {
    fn summary(&self) -> String {
        format!(
            "{} record{} from {}{}",
            self.records.len(),
            plural(self.records.len()),
            self.topic,
            if self.truncated {
                " (stopped early; continue from positions)"
            } else {
                " (read to the end)"
            }
        )
    }
}

/// Time budget for reading, below the tool deadline so partial results
/// are returned instead of a timeout.
const READ_BUDGET: Duration = Duration::from_millis(CONSUME_DEADLINE.as_millis() as u64 * 8 / 10);

pub async fn consume(ctx: &Ctx, args: ConsumeArgs) -> Result<ConsumeOutput, ToolError> {
    let args = &args;
    consume_with(args, |start| async move {
        let (c, client) = ctx.client(args.cluster.as_deref(), Tier::Read).await?;
        let err = |e| ToolError::from_client(e, &c.name);
        let decoding = Decoding::new(ctx, c)?;
        let mut partitions = args.partitions.clone();
        if let (Some(key), None) = (&args.key, &partitions) {
            let n = client.partition_count(&args.topic).await.map_err(err)?;
            partitions = strategy(c)?
                .partition_for_key(key.as_bytes(), n)
                .map(|p| vec![p]);
        }
        let stream = Box::pin(cached_consume(
            &client,
            cache_for_cluster(ctx.scope.cache_config(), &c.profile.cluster),
            &ConsumeOptions {
                topic: args.topic.clone(),
                partitions,
                start,
                follow: false,
                read_committed: false,
            },
        ))
        .await
        .map_err(err)?;
        Ok((stream, decoding, c.name.clone()))
    })
    .await
}

/// Start the read clock before setup. A slow connection or partition lookup
/// must not push the read past the tool deadline and lose a partial result.
async fn consume_with<S: BatchSource, F>(
    args: &ConsumeArgs,
    open: impl FnOnce(StartOffset) -> F,
) -> Result<ConsumeOutput, ToolError>
where
    F: std::future::Future<Output = Result<(S, Decoding, String), ToolError>>,
{
    let deadline = tokio::time::Instant::now() + READ_BUDGET;
    let start = args
        .start
        .as_deref()
        .map(parse_start)
        .transpose()?
        .unwrap_or(StartOffset::Earliest);
    let limit = util::limit(args.limit, 20, 500);
    let max_value = args.max_value_bytes.unwrap_or(4096).clamp(1, 1_048_576) as usize;
    let filter = RecordFilter {
        key: args.key.as_ref().map(|k| k.as_bytes().to_vec()),
        headers: args
            .headers
            .iter()
            .map(|h| CoreHeaderFilter {
                key: h.key.clone(),
                value: Some(h.value.as_bytes().to_vec()),
            })
            .collect(),
        grep: args
            .grep
            .as_deref()
            .map(RecordFilter::grep)
            .transpose()
            .map_err(|e| ToolError::invalid(e.to_string()))?,
    };
    let exact = args.decode == Some(false);
    let (mut stream, decoding, cluster) = open(start).await?;
    let read = read_records(
        &mut stream,
        &filter,
        &decoding.chain,
        exact,
        max_value,
        limit,
        deadline,
    )
    .await;
    let source = stream.finish().await.to_string();
    let (mut records, next, truncated) = read.map_err(|e| ToolError::from_client(e, &cluster))?;
    records.iter_mut().for_each(|r| decoding.qualify(r));
    let positions = next
        .into_iter()
        .map(|(partition, (next_offset, end_offset))| Position {
            partition,
            next_offset,
            end_offset,
        })
        .collect();
    Ok(ConsumeOutput {
        cluster,
        topic: args.topic.clone(),
        records,
        positions,
        truncated,
        source,
        warnings: decoding.warnings(),
    })
}

type Positions = BTreeMap<i32, (i64, Option<i64>)>;

/// The stream lifecycle shared with the paused-clock tests, which simulate
/// both a slow open and slow batches without a real broker.
trait BatchSource {
    /// Report the final source (known only after reading the batches) and
    /// release the stream.
    async fn finish(self) -> &'static str;
    /// Next offset and end snapshot per partition before anything is read.
    fn initial_positions(&self) -> Positions;
    async fn next_batch(
        &mut self,
    ) -> Result<Option<Vec<kaf_core::record::Record>>, kaf_core::client::Error>;
}

impl BatchSource for RecordSource {
    async fn finish(self) -> &'static str {
        // A cold or partial cache miss is only known after next_batch.
        let source = self.source();
        // A failure releasing connections does not invalidate the read.
        let _ = self.close().await;
        source
    }

    fn initial_positions(&self) -> Positions {
        self.ranges()
            .iter()
            .map(|r| (r.partition, (r.start.unwrap_or(r.low), r.end)))
            .collect()
    }

    async fn next_batch(
        &mut self,
    ) -> Result<Option<Vec<kaf_core::record::Record>>, kaf_core::client::Error> {
        RecordSource::next_batch(self).await
    }
}

/// Reads until the end snapshot, `limit` matching records or the time budget.
async fn read_records<S: BatchSource>(
    stream: &mut S,
    filter: &RecordFilter,
    decoder: &DecoderChain,
    exact: bool,
    max_value: usize,
    limit: usize,
    deadline: tokio::time::Instant,
) -> Result<(Vec<Record>, Positions, bool), kaf_core::client::Error> {
    let mut next = stream.initial_positions();
    let mut out = Vec::new();
    loop {
        let Ok(batch) = tokio::time::timeout_at(deadline, stream.next_batch()).await else {
            return Ok((out, next, true));
        };
        let Some(batch) = batch? else {
            return Ok((out, next, false));
        };
        for rec in batch {
            // A ready future (or an exact read) may never yield to timeout_at.
            if tokio::time::Instant::now() >= deadline {
                return Ok((out, next, true));
            }
            let (partition, offset) = (rec.partition, rec.offset);
            let d = if exact {
                DecodedRecord::plain(rec)
            } else {
                // Decoding may fetch schemas from the registry: stay in budget.
                // The position is not advanced yet, so the interrupted record
                // is returned again on continuation.
                match tokio::time::timeout_at(deadline, DecodedRecord::decode(rec, decoder)).await {
                    Ok(d) => d,
                    Err(_) => return Ok((out, next, true)),
                }
            };
            if let Some(p) = next.get_mut(&partition) {
                p.0 = offset + 1;
            }
            if !filter.matches(&d.record, d.value.as_ref().map(|v| v.json.get())) {
                continue;
            }
            out.push(to_record(&d, exact, max_value));
            if out.len() >= limit {
                let more = next.values().any(|(n, end)| end.is_none_or(|e| *n < e));
                return Ok((out, next, more));
            }
        }
    }
}

// ----------------------------------------------------------------- get_record

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GetRecordArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    pub topic: String,
    #[schemars(range(min = 0))]
    pub partition: i32,
    #[schemars(range(min = 0))]
    pub offset: i64,
    /// Decode as JSON / with the Schema Registry where possible (default true).
    #[serde(default)]
    pub decode: Option<bool>,
    /// Cut the value to this many bytes (default: all of it, as long as the
    /// whole response stays under 1 MiB; records up to 10 MB exist, so ask
    /// for a prefix when value_bytes from consume says it is big).
    #[serde(default)]
    pub max_value_bytes: Option<u32>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct GetRecordOutput {
    pub cluster: String,
    pub topic: String,
    pub record: Record,
    /// "cache" when served from the local record cache, else "broker".
    pub source: String,
    /// Decoding problems, e.g. a schema the registry doesn't know.
    pub warnings: Vec<String>,
}

impl Output for GetRecordOutput {
    fn summary(&self) -> String {
        format!(
            "{}/{}@{}: {} byte value{}",
            self.topic,
            self.record.partition,
            self.record.offset,
            self.record.value_bytes,
            if self.record.value.is_null() {
                " (tombstone)"
            } else {
                ""
            }
        )
    }
}

pub async fn get_record(ctx: &Ctx, args: GetRecordArgs) -> Result<GetRecordOutput, ToolError> {
    let (c, client) = ctx.client(args.cluster.as_deref(), Tier::Read).await?;
    let err = |e| ToolError::from_client(e, &c.name);
    client
        .validate_partitions(std::iter::once((args.topic.as_str(), args.partition)))
        .await
        .map_err(err)?;
    let (found, source) = fetch_one(
        &client,
        cache_for_cluster(ctx.scope.cache_config(), &c.profile.cluster),
        &args.topic,
        args.partition,
        args.offset,
    )
    .await
    .map_err(err)?;
    let not_found = |why: String| ToolError::new(ErrorKind::NotFound, why);
    let rec = match found {
        Fetched::Record(r) if r.offset == args.offset => r,
        Fetched::Record(r) => {
            return Err(not_found(format!(
                "{}/{} has no record at offset {}; the next one is at {}",
                args.topic, args.partition, args.offset, r.offset
            ))
            .hint("the offset may have been compacted away or hold a transaction marker"));
        }
        Fetched::Before(low) => {
            return Err(not_found(format!(
                "offset {} of {}/{} was deleted; the log starts at {low}",
                args.offset, args.topic, args.partition
            )));
        }
        Fetched::End(end) => {
            return Err(not_found(format!(
                "offset {} of {}/{} is not written yet; the log ends at {end}",
                args.offset, args.topic, args.partition
            )));
        }
    };
    let exact = args.decode == Some(false);
    let decoding = Decoding::new(ctx, c)?;
    let d = if exact {
        DecodedRecord::plain(rec)
    } else {
        DecodedRecord::decode(rec, &decoding.chain).await
    };
    let mut record = to_record(
        &d,
        exact,
        args.max_value_bytes
            .map_or(usize::MAX, |m| m.max(1) as usize),
    );
    decoding.qualify(&mut record);
    Ok(GetRecordOutput {
        cluster: c.name.clone(),
        topic: args.topic,
        record,
        source,
        warnings: decoding.warnings(),
    })
}

enum Fetched {
    Record(kaf_core::record::Record),
    /// The offset is below the log start offset.
    Before(i64),
    /// No record at or after the offset (end offset given).
    End(i64),
}

async fn fetch_one(
    client: &Arc<Client>,
    cache: Option<kaf_core::cache::RecordCache>,
    topic: &str,
    partition: i32,
    offset: i64,
) -> Result<(Fetched, String), kaf_core::client::Error> {
    let mut stream = Box::pin(cached_consume(
        client,
        cache,
        &ConsumeOptions {
            topic: topic.to_string(),
            partitions: Some(vec![partition]),
            start: StartOffset::Offset(offset),
            follow: false,
            read_committed: false,
        },
    ))
    .await?;
    let range = stream.ranges().first().copied();
    let result = async {
        if let Some(r) = range {
            if offset < r.low {
                return Ok(Fetched::Before(r.low));
            }
            if r.end.is_some_and(|e| offset >= e) {
                return Ok(Fetched::End(r.end.unwrap_or(offset)));
            }
        }
        while let Some(batch) = stream.next_batch().await? {
            if let Some(r) = batch.into_iter().find(|r| r.offset >= offset) {
                return Ok(Fetched::Record(r));
            }
        }
        Ok(Fetched::End(range.and_then(|r| r.end).unwrap_or(offset)))
    }
    .await;
    let source = stream.source().to_string();
    let _ = stream.close().await;
    result.map(|r| (r, source))
}

// -------------------------------------------------------------------- produce

/// Max records per produce call (RFC 0004).
pub const MAX_PRODUCE: usize = 100;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProduceArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    pub topic: String,
    /// 1 to 100 records.
    #[schemars(length(min = 1, max = 100))]
    pub records: Vec<ProduceRecord>,
    /// Encode values with a registered schema: "SUBJECT", "SUBJECT@VERSION",
    /// "id:N", "guid:UUID" or "auto" (the latest version of the subject the
    /// cluster's naming strategy gives for this topic). Values must then be JSON
    /// documents matching the schema.
    #[serde(default)]
    pub schema: Option<String>,
    /// Like schema, for keys.
    #[serde(default)]
    pub key_schema: Option<String>,
    /// Validate and return the target partitions without writing.
    #[serde(default)]
    pub dry_run: bool,
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ProduceRecord {
    /// Record key; omit or null for no key.
    #[serde(default)]
    pub key: Option<String>,
    /// Record value. Required; null writes a tombstone.
    #[serde(deserialize_with = "nullable")]
    #[schemars(required)]
    pub value: Option<String>,
    /// How key, value and header values are written in this request:
    /// utf8 (default) or base64.
    #[serde(default)]
    pub encoding: Option<Encoding>,
    #[serde(default)]
    pub headers: Vec<HeaderFilter>,
    /// Explicit partition (default: the cluster's partitioner).
    #[serde(default)]
    #[schemars(range(min = 0))]
    pub partition: Option<i32>,
}

/// Makes an `Option` field required: `null` is `None`, a missing field is an error.
fn nullable<'de, D: Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
    Option::<String>::deserialize(d)
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ProduceOutput {
    pub cluster: String,
    pub topic: String,
    /// One per record, in order.
    pub results: Vec<Produced>,
    pub dry_run: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Produced {
    /// Null in dry runs for keyless records (the producer picks the partition).
    pub partition: Option<i32>,
    /// Null for dry runs, or when the broker reports none.
    pub offset: Option<i64>,
}

impl Output for ProduceOutput {
    fn summary(&self) -> String {
        let mut parts: Vec<i32> = self.results.iter().filter_map(|r| r.partition).collect();
        parts.sort_unstable();
        parts.dedup();
        format!(
            "{} {} record{} to {}{}",
            if self.dry_run {
                "would produce"
            } else {
                "produced"
            },
            self.results.len(),
            plural(self.results.len()),
            self.topic,
            if parts.is_empty() {
                String::new()
            } else {
                format!(
                    " (partition{} {})",
                    plural(parts.len()),
                    parts
                        .iter()
                        .map(i32::to_string)
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            }
        )
    }
}

fn bytes(s: &str, enc: Encoding, what: &str, i: usize) -> Result<Bytes, ToolError> {
    match enc {
        Encoding::Base64 => b64_decode(s)
            .map(Bytes::from)
            .map_err(|e| ToolError::invalid(format!("records[{i}].{what}: {e}"))),
        _ => Ok(Bytes::copy_from_slice(s.as_bytes())),
    }
}

pub async fn produce(ctx: &Ctx, args: ProduceArgs) -> Result<ProduceOutput, ToolError> {
    if args.records.is_empty() || args.records.len() > MAX_PRODUCE {
        return Err(ToolError::invalid(format!(
            "records must hold 1 to {MAX_PRODUCE} records, got {}",
            args.records.len()
        ))
        .hint("split larger batches into several calls"));
    }
    if args
        .records
        .iter()
        .any(|r| r.encoding == Some(Encoding::Json))
    {
        return Err(ToolError::invalid("encoding json is not valid for produce")
            .hint("JSON documents are utf8 text; pass them as strings"));
    }
    let schema_in_use = args.schema.is_some() || args.key_schema.is_some();
    if schema_in_use
        && args
            .records
            .iter()
            .any(|r| r.encoding == Some(Encoding::Base64))
    {
        return Err(
            ToolError::invalid("base64 records cannot be encoded with a schema")
                .hint("with schema or key_schema, send JSON documents as utf8 text"),
        );
    }
    let mut records: Vec<ClientRecord> = Vec::with_capacity(args.records.len());
    for (i, r) in args.records.iter().enumerate() {
        let enc = r.encoding.unwrap_or(Encoding::Utf8);
        records.push(ClientRecord {
            key: r
                .key
                .as_deref()
                .map(|k| bytes(k, enc, "key", i))
                .transpose()?,
            value: r
                .value
                .as_deref()
                .map(|v| bytes(v, enc, "value", i))
                .transpose()?,
            headers: r
                .headers
                .iter()
                .map(|h| {
                    Ok(CoreHeader::new(
                        h.key.clone(),
                        Some(bytes(&h.value, enc, "headers", i)?),
                    ))
                })
                .collect::<Result<_, ToolError>>()?,
            partition: r.partition,
            timestamp: None,
        });
    }
    let (c, client) = ctx.client(args.cluster.as_deref(), Tier::Write).await?;
    let err = |e| ToolError::from_client(e, &c.name);
    let strategy = strategy(c)?;
    if schema_in_use {
        let options = c.profile.encoder_options().map_err(|e| {
            ToolError::invalid(format!("cluster {}: {e}", c.name))
                .hint("the Schema Registry settings in the kaf config are invalid; ask the user")
        })?;
        let selector = |s: &Option<String>| {
            s.as_deref()
                .map(|s| {
                    SchemaSelector::parse(s, options.context.as_deref()).map_err(|e| {
                        ToolError::invalid(e).hint(
                            "use SUBJECT, SUBJECT@VERSION, id:N, guid:UUID or auto (see list_schemas)",
                        )
                    })
                })
                .transpose()
        };
        let (value_schema, key_schema) = (selector(&args.schema)?, selector(&args.key_schema)?);
        let registry = ctx.registry_of(c)?.ok_or_else(|| {
            ToolError::new(
                ErrorKind::NotFound,
                format!("cluster {} has no Schema Registry configured", c.name),
            )
            .hint("the user can set schema-registry-url for this cluster in the kaf config")
        })?;
        let encoder = RecordEncoder::new(
            Some(registry),
            &args.topic,
            EncodeSettings {
                key_schema,
                value_schema,
                options,
                ..Default::default()
            },
        )
        .await
        .map_err(|e| ToolError::from_codec(e, &c.name))?;
        for (i, r) in records.iter_mut().enumerate() {
            encoder
                .encode(&args.topic, r, None, None)
                .await
                .map_err(|e| {
                    let mut t = ToolError::from_codec(e, &c.name);
                    t.message = format!("records[{i}]: {}", t.message);
                    t
                })?;
        }
    }
    let n = client.partition_count(&args.topic).await.map_err(err)?;
    if let Some(e) = check_partitions(&args.topic, &records, n) {
        return Err(e);
    }
    let results = if args.dry_run {
        records
            .iter()
            .map(|r| Produced {
                partition: r.partition.or_else(|| {
                    r.key
                        .as_deref()
                        .and_then(|k| strategy.partition_for_key(k, n))
                }),
                offset: None,
            })
            .collect()
    } else {
        let producer = client
            .producer(&ProducerOptions {
                acks: Acks::All,
                partitioner: strategy.record_partitioner(),
                ..Default::default()
            })
            .await
            .map_err(err)?;
        let mut pending: Vec<PendingDelivery> = Vec::with_capacity(records.len());
        let mut failure = None;
        for r in records {
            match producer.enqueue(&args.topic, r).await {
                Ok(p) => pending.push(p),
                Err(e) => {
                    failure = Some(e);
                    break;
                }
            }
        }
        let flushed = producer.flush().await;
        let mut results = Vec::with_capacity(pending.len());
        for p in pending {
            let partition = p.partition();
            match p.await {
                Ok(d) => results.push(Produced {
                    partition: Some(d.partition),
                    offset: (d.offset >= 0).then_some(d.offset),
                }),
                Err(e) => {
                    failure.get_or_insert(e);
                    results.push(Produced {
                        partition: Some(partition),
                        offset: None,
                    });
                }
            }
        }
        let _ = producer.close().await;
        if let Some(e) = failure.or(flushed.err()) {
            let written = results.iter().filter(|r| r.offset.is_some()).count();
            return Err(err(e).hint(format!(
                "{written} of {} records were acknowledged before the failure; check with consume before retrying",
                args.records.len()
            )));
        }
        results
    };
    Ok(ProduceOutput {
        cluster: c.name.clone(),
        topic: args.topic,
        results,
        dry_run: args.dry_run,
    })
}

/// Rejects explicit partitions outside `0..n` before anything is written
/// (negative values used to pass and fail mid-batch).
fn check_partitions(topic: &str, records: &[ClientRecord], n: i32) -> Option<ToolError> {
    let p = records
        .iter()
        .filter_map(|r| r.partition)
        .find(|&p| !(0..n).contains(&p))?;
    Some(ToolError::invalid(if p < 0 {
        format!("partition {p} is negative; partitions start at 0")
    } else {
        format!(
            "topic {topic} has {n} partition{}; partition {p} does not exist",
            plural(n as usize)
        )
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_schema_subjects_keep_their_context() {
        let mut v = Some(serde_json::json!({"subject": "orders", "context": "."}));
        qualify_schema(&mut v, ".billing");
        assert_eq!(v.unwrap()["subject"], ":.:orders");
        let mut v = Some(serde_json::json!({"subject": "orders", "context": ".billing"}));
        qualify_schema(&mut v, ".billing");
        assert_eq!(v.unwrap()["subject"], ":.billing:orders");
        let mut v = Some(serde_json::json!({"subject": "orders", "context": "."}));
        qualify_schema(&mut v, ".");
        assert_eq!(v.unwrap()["subject"], "orders");
    }

    #[test]
    fn negative_and_out_of_range_partitions_are_rejected() {
        let rec = |p| ClientRecord {
            partition: p,
            ..ClientRecord::default()
        };
        assert!(check_partitions("t", &[rec(None), rec(Some(2))], 3).is_none());
        assert!(check_partitions("t", &[rec(None), rec(Some(-1))], 3).is_some());
        assert!(check_partitions("t", &[rec(Some(3))], 3).is_some());
    }

    /// Scripted source: each batch is delivered after its delay.
    struct Script {
        fetched: bool,
        positions: Positions,
        batches: std::collections::VecDeque<(Duration, Vec<kaf_core::record::Record>)>,
    }

    impl BatchSource for Script {
        async fn finish(self) -> &'static str {
            if self.fetched { "broker" } else { "cache" }
        }

        fn initial_positions(&self) -> Positions {
            self.positions.clone()
        }

        async fn next_batch(
            &mut self,
        ) -> Result<Option<Vec<kaf_core::record::Record>>, kaf_core::client::Error> {
            let Some((delay, batch)) = self.batches.pop_front() else {
                return Ok(None);
            };
            tokio::time::sleep(delay).await;
            self.fetched = true;
            Ok(Some(batch))
        }
    }

    fn rec(offset: i64, value: &'static [u8]) -> kaf_core::record::Record {
        kaf_core::record::Record {
            topic: "t".into(),
            partition: 0,
            offset,
            timestamp: 0,
            timestamp_type: TimestampType::Create,
            headers: Vec::new(),
            key: None,
            value: Some(Bytes::from_static(value)),
        }
    }

    fn script(batches: Vec<(Duration, Vec<kaf_core::record::Record>)>) -> Script {
        Script {
            fetched: false,
            positions: BTreeMap::from([(0, (5, Some(8)))]),
            batches: batches.into(),
        }
    }

    /// A schema lookup that never finishes for the value `slow`.
    struct SlowSchema;

    impl kaf_core::record::decode::ValueDecoder for SlowSchema {
        fn decode(&self, _: &str, _: &[CoreHeader], _: &[u8], _: bool) -> Option<Decoded> {
            None
        }

        fn prepare<'a>(
            &'a self,
            _: &'a str,
            _: &'a [CoreHeader],
            bytes: &'a [u8],
            _: bool,
        ) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send + 'a>> {
            Box::pin(async move {
                if bytes == b"slow" {
                    tokio::time::sleep(Duration::from_secs(3600)).await;
                }
            })
        }
    }

    #[tokio::test(start_paused = true)]
    async fn record_interrupted_by_a_slow_decode_is_returned_again_on_continuation() {
        let mut src = script(vec![(
            Duration::ZERO,
            vec![rec(5, b"ok"), rec(6, b"slow"), rec(7, b"ok")],
        )]);
        let chain = DecoderChain(vec![Box::new(SlowSchema)]);
        let deadline = tokio::time::Instant::now() + READ_BUDGET;
        let (out, next, truncated) = read_records(
            &mut src,
            &RecordFilter::default(),
            &chain,
            false,
            100,
            10,
            deadline,
        )
        .await
        .unwrap();
        assert!(truncated);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].offset, 5);
        // Offset 6 was cut off mid-decode: resume there, not after it.
        assert_eq!(next[&0].0, 6);
    }

    /// Decodes with a schema whose subject and context depend on the payload.
    struct SubjectSchema;

    impl kaf_core::record::decode::ValueDecoder for SubjectSchema {
        fn decode(&self, _: &str, _: &[CoreHeader], bytes: &[u8], _: bool) -> Option<Decoded> {
            use kaf_core::record::decode::SchemaInfo;
            let (subject, context) = match bytes {
                b"default" => ("orders", "."),
                b"other" => (":.other:orders", ".other"),
                _ => (":.billing:orders", ".billing"),
            };
            Some(Decoded::from_value(
                &serde_json::json!({"x": 1}),
                Some(SchemaInfo {
                    format: "avro".into(),
                    subject: Some(subject.into()),
                    context: Some(context.into()),
                    ..Default::default()
                }),
            ))
        }
    }

    /// Record construction as consume returns it: subjects of other contexts
    /// than the configured one stay reusable in the schema tools (default context under a named profile).
    #[tokio::test(start_paused = true)]
    async fn consumed_record_subjects_round_trip_under_a_named_context() {
        let args = serde_json::from_value(serde_json::json!({"topic":"t"})).unwrap();
        let out = consume_with(&args, |_| async {
            let src = script(vec![(
                Duration::ZERO,
                vec![rec(5, b"default"), rec(6, b"other"), rec(7, b"billing")],
            )]);
            let decoding = Decoding {
                chain: DecoderChain(vec![Box::new(SubjectSchema)]),
                decoder: None,
                configured: ".billing".into(),
            };
            Ok((src, decoding, "dev".to_owned()))
        })
        .await
        .unwrap();
        let subjects: Vec<_> = out
            .records
            .iter()
            .map(|r| r.value_schema.as_ref().unwrap()["subject"].clone())
            .collect();
        assert_eq!(
            subjects,
            [":.:orders", ":.other:orders", ":.billing:orders"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn setup_time_is_charged_to_the_read_budget() {
        let started = tokio::time::Instant::now();
        let three_s = Duration::from_secs(3);
        let args =
            serde_json::from_value(serde_json::json!({"topic":"t", "decode":false})).unwrap();
        let out = consume_with(&args, |_| async {
            tokio::time::sleep(three_s).await;
            let src = script(vec![
                (three_s, vec![rec(5, b"a")]),
                (three_s, vec![rec(6, b"b")]),
                (three_s, vec![rec(7, b"c")]),
            ]);
            Ok((src, Decoding::default(), "dev".to_owned()))
        })
        .await
        .unwrap();
        // Batch 1 arrives at 6 s; batch 2 would arrive at 9 s, after the
        // 8 s cutoff. A clock started after setup would have allowed it.
        assert!(out.truncated);
        assert_eq!(out.source, "broker");
        assert_eq!(out.records.len(), 1);
        assert_eq!(out.positions[0].next_offset, 6);
        assert!(tokio::time::Instant::now() - started <= CONSUME_DEADLINE);
    }

    #[tokio::test(start_paused = true)]
    async fn ready_records_cannot_overrun_the_budget() {
        let mut src = script(vec![(Duration::ZERO, vec![rec(5, b"a"), rec(6, b"b")])]);
        let deadline = tokio::time::Instant::now();
        let (out, next, truncated) = read_records(
            &mut src,
            &RecordFilter::default(),
            &DecoderChain::default(),
            true,
            100,
            10,
            deadline,
        )
        .await
        .unwrap();
        assert!(truncated);
        assert!(out.is_empty());
        assert_eq!(next[&0].0, 5);
    }

    #[test]
    fn starts() {
        assert_eq!(parse_start("earliest").unwrap(), StartOffset::Earliest);
        assert_eq!(parse_start("latest").unwrap(), StartOffset::Latest);
        assert_eq!(parse_start("42").unwrap(), StartOffset::Offset(42));
        assert_eq!(parse_start("-5").unwrap(), StartOffset::Tail(5));
        assert_eq!(parse_start("-1").unwrap(), StartOffset::Tail(1));
        assert!(matches!(
            parse_start("-2h").unwrap(),
            StartOffset::Timestamp(_)
        ));
        assert!(matches!(
            parse_start("1970-01-01T00:00:00.5Z").unwrap(),
            StartOffset::Timestamp(500)
        ));
        assert!(parse_start("yesterday").unwrap_err().hint.is_some());
    }

    #[test]
    fn produce_value_is_required_and_null_is_a_tombstone() {
        let r: ProduceRecord = serde_json::from_str(r#"{"value": null}"#).unwrap();
        assert_eq!(r.value, None);
        let r: ProduceRecord = serde_json::from_str(r#"{"key": "k", "value": "v"}"#).unwrap();
        assert_eq!(r.value.as_deref(), Some("v"));
        assert!(serde_json::from_str::<ProduceRecord>(r#"{"key": "k"}"#).is_err());
    }

    #[test]
    fn values_are_bounded_without_breaking_characters() {
        let (v, enc, cut) = bounded_field(Some("héllo".as_bytes()), None, false, 2);
        assert_eq!(
            (v, enc, cut),
            (Value::from("h"), Some(Encoding::Utf8), true)
        );
        let (v, enc, cut) = bounded_field(Some(br#"{"a":1}"#), None, false, 100);
        assert_eq!(v, serde_json::json!({"a": 1}));
        assert_eq!((enc, cut), (Some(Encoding::Json), false));
        let (v, enc, _) = bounded_field(Some(&[0xff, 0x00]), None, false, 100);
        assert_eq!((v, enc), (Value::from("/wA="), Some(Encoding::Base64)));
        assert_eq!(
            bounded_field(None, None, false, 1),
            (Value::Null, None, false)
        );
    }
}
