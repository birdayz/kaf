//! consume, get_record, produce.

use schemars::JsonSchema;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::Value;

use super::cluster::plural;
use super::{Ctx, Output};
use crate::access::Tier;
use crate::error::ToolError;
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
    pub key_encoding: Encoding,
    /// Null for a tombstone. Embedded JSON, a UTF-8 string or base64, see value_encoding.
    pub value: Value,
    pub value_encoding: Encoding,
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
    pub encoding: Encoding,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Encoding {
    Json,
    Utf8,
    Base64,
}

/// Where consume starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Start {
    Earliest,
    Latest,
    Offset(i64),
    /// The last N offsets of each partition.
    Last(i64),
    /// Milliseconds since the epoch.
    Timestamp(i64),
}

impl Start {
    pub fn parse(s: &str) -> Result<Self, ToolError> {
        let s = s.trim();
        let bad = || {
            ToolError::invalid(format!("invalid start {s:?}")).hint(
                "use earliest, latest, an offset like 1500, -N for the last N offsets of \
                 each partition, an RFC 3339 timestamp like 2026-01-31T12:00:00Z or a time ago like -1h",
            )
        };
        match s.to_ascii_lowercase().as_str() {
            "earliest" | "oldest" | "beginning" => return Ok(Self::Earliest),
            "latest" | "newest" | "end" => return Ok(Self::Latest),
            _ => {}
        }
        if let Some(n) = s.strip_prefix('-')
            && !n.is_empty()
            && n.bytes().all(|b| b.is_ascii_digit())
        {
            return n.parse().map(Self::Last).map_err(|_| bad());
        }
        if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) {
            return s.parse().map(Self::Offset).map_err(|_| bad());
        }
        util::parse_time_ms(s).map(Self::Timestamp).ok_or_else(bad)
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
    /// Where to start: "earliest" (default), "latest", an offset ("1500", needs
    /// partitions), "-N" for the last N offsets of each partition, an RFC 3339
    /// timestamp, or a time ago ("-1h", "-30m"). To continue, pass next_offset
    /// from positions as an offset.
    #[serde(default)]
    pub start: Option<String>,
    /// Only these partitions (default: all).
    #[serde(default)]
    pub partitions: Option<Vec<i32>>,
    /// Maximum records to return (default 20, max 500).
    #[serde(default)]
    #[schemars(range(min = 1, max = 500))]
    pub limit: Option<u32>,
    /// Only records with exactly this key (reads only the key's partition).
    #[serde(default)]
    pub key: Option<String>,
    /// Only records whose value contains this text.
    #[serde(default)]
    pub grep: Option<String>,
    /// Only records having all of these headers (key and exact value).
    #[serde(default)]
    pub headers: Vec<HeaderFilter>,
    /// Decode values with the Schema Registry and as JSON where possible
    /// (default true). False returns raw UTF-8 or base64.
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
    /// Per partition: where to continue and where the log ended when reading.
    pub positions: Vec<Position>,
    /// True when the limit stopped reading before the end of the log.
    pub truncated: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Position {
    pub partition: i32,
    /// Pass as start (with this partition) to continue.
    pub next_offset: i64,
    pub high_watermark: i64,
}

impl Output for ConsumeOutput {
    fn summary(&self) -> String {
        format!(
            "{} record{} from {}{}",
            self.records.len(),
            plural(self.records.len()),
            self.topic,
            if self.truncated {
                " (limit reached; continue from positions)"
            } else {
                " (reached the end)"
            }
        )
    }
}

pub async fn consume(ctx: &Ctx, args: ConsumeArgs) -> Result<ConsumeOutput, ToolError> {
    let start = args.start.as_deref().map(Start::parse).transpose()?;
    if matches!(start, Some(Start::Offset(_))) && args.partitions.is_none() {
        return Err(ToolError::invalid("an offset start needs partitions")
            .hint("offsets are per partition; pass partitions: [N]"));
    }
    let _limit = util::limit(args.limit, 20, 500);
    ctx.cluster(args.cluster.as_deref(), Tier::Read)?;
    // Adapter: kaf-core consume stream (no group, no commit; audit C1/C5) with the
    // end offsets snapshotted at start, collected into ConsumeOutput.
    Err(ToolError::unavailable("consume", "kaf consume"))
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
    /// Decode with the Schema Registry / as JSON where possible (default true).
    #[serde(default)]
    pub decode: Option<bool>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct GetRecordOutput {
    pub cluster: String,
    pub topic: String,
    pub record: Record,
}

impl Output for GetRecordOutput {
    fn summary(&self) -> String {
        format!(
            "{}/{}@{}: {} byte value",
            self.topic, self.record.partition, self.record.offset, self.record.value_bytes
        )
    }
}

pub async fn get_record(ctx: &Ctx, args: GetRecordArgs) -> Result<GetRecordOutput, ToolError> {
    ctx.cluster(args.cluster.as_deref(), Tier::Read)?;
    // Adapter: consume one record at (partition, offset); NotFound when compacted away.
    Err(ToolError::unavailable(
        "get_record",
        "kaf consume -p P --offset O -n 1",
    ))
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
    /// Encode values with this Schema Registry subject ("subject" or
    /// "subject@version"); values are then JSON documents.
    #[serde(default)]
    pub schema: Option<String>,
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
    /// How key and value are encoded in this request (default utf8).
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
    pub results: Vec<Produced>,
    pub dry_run: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Produced {
    pub partition: i32,
    /// Null for dry runs.
    pub offset: Option<i64>,
}

impl Output for ProduceOutput {
    fn summary(&self) -> String {
        format!(
            "{} {} record{} to {}",
            if self.dry_run {
                "would produce"
            } else {
                "produced"
            },
            self.results.len(),
            plural(self.results.len()),
            self.topic
        )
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
            .hint("use utf8 (JSON text is utf8) or base64"));
    }
    ctx.cluster(args.cluster.as_deref(), Tier::Write)?;
    // Adapter: kaf-core produce (RFC 0006 partitioning, null keys, tombstones).
    Err(ToolError::unavailable("produce", "kaf produce"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn starts() {
        assert_eq!(Start::parse("earliest").unwrap(), Start::Earliest);
        assert_eq!(Start::parse("latest").unwrap(), Start::Latest);
        assert_eq!(Start::parse("42").unwrap(), Start::Offset(42));
        assert_eq!(Start::parse("-5").unwrap(), Start::Last(5));
        assert_eq!(
            Start::parse("1970-01-01T00:00:00.5Z").unwrap(),
            Start::Timestamp(500)
        );
        assert!(matches!(Start::parse("-2h").unwrap(), Start::Timestamp(_)));
        assert!(Start::parse("+5").is_err());
        assert!(Start::parse("yesterday").is_err());
    }

    #[test]
    fn produce_value_is_required_and_null_is_a_tombstone() {
        let r: ProduceRecord = serde_json::from_str(r#"{"value": null}"#).unwrap();
        assert_eq!(r.value, None);
        let r: ProduceRecord = serde_json::from_str(r#"{"key": "k", "value": "v"}"#).unwrap();
        assert_eq!(r.value.as_deref(), Some("v"));
        assert!(serde_json::from_str::<ProduceRecord>(r#"{"key": "k"}"#).is_err());
    }
}
