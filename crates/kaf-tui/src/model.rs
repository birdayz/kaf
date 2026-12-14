//! View models: the plain data each view renders.
//!
//! Views depend only on these structs, never on kaf-client types, so wiring a
//! new data source (e.g. topic describe, group lag, consume streams being added
//! to kaf-client) means filling these in `source`; no view code changes.
//! `Option` fields are data a source may not provide; views hide what is
//! missing instead of showing placeholders.

use std::time::Duration;

/// A configured cluster (Clusters view).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ClusterRow {
    /// The provider instance it was imported from (`source:`), with the
    /// cluster's ID and kind there; `None` for hand-written entries.
    pub source: Option<SourceRow>,
    pub schema_registry: Option<String>,
    /// SASL username, if the entry has one.
    pub username: Option<String>,
    pub name: String,
    pub brokers: Vec<String>,
    /// confluent, redpanda, msk, eventhubs, local, ... (configured or guessed).
    pub provider: Option<String>,
    /// e.g. `SASL_SSL · SCRAM-SHA-256`.
    pub auth: String,
    pub read_only: bool,
    /// Per-cluster accent color name (`color:` in the cluster config).
    pub color: Option<String>,
    /// Tunnel (RFC 0007), if any.
    pub via: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SourceRow {
    pub provider: String,
    pub id: String,
    pub kind: String,
}

/// A provider instance (Providers screen, Clusters view groups): what the
/// config and local files say, no network.
#[derive(Clone, Debug, PartialEq)]
pub struct ProviderRow {
    pub name: String,
    pub type_id: String,
    /// Not in the config: the current kube context while no k8s provider is.
    pub implicit: bool,
    pub identity: String,
    pub login: Option<kaf_core::provider::Login>,
    pub expires: Option<String>,
    pub caps: kaf_core::provider::Caps,
    /// The configured settings (empty for implicit providers).
    pub settings: serde_yaml_ng::Mapping,
}

/// Whether a configured cluster answers (TCP connect to the first broker).
#[derive(Clone, Debug, PartialEq)]
pub enum Reach {
    Probing,
    Reachable(Duration),
    Unreachable(String),
    /// Behind a tunnel; not probed.
    Tunneled,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct TopicRow {
    pub name: String,
    pub partitions: i32,
    pub replication_factor: i32,
    /// Partitions have different replica counts.
    pub uneven_replication: bool,
    pub internal: bool,
    /// Approximate record count (sum of HWM − LWM, audit T6).
    pub records: Option<u64>,
    pub size_bytes: Option<u64>,
    /// Sum of high watermarks, the counter throughput is derived from.
    pub high_watermark_sum: Option<u64>,
    /// Records/s from watermark deltas (filled in by the session).
    pub rate: Option<f64>,
    pub rate_history: Vec<f64>,
    /// Partitions whose ISR is smaller than the replica set.
    pub under_replicated: Option<u32>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct NodesView {
    pub cluster_id: String,
    pub controller_id: i32,
    pub nodes: Vec<NodeRow>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct NodeRow {
    pub id: i32,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
    pub is_controller: bool,
    pub is_fenced: bool,
    /// Partitions this broker leads.
    pub leaders: Option<u32>,
    /// Replicas hosted on this broker.
    pub replicas: Option<u32>,
}

/// Topic detail (describe topic, configs, consumers).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TopicDetail {
    pub name: String,
    pub partitions: Vec<PartitionRow>,
    /// All configs; views show non-default ones unless asked for all.
    pub configs: Vec<ConfigRow>,
    pub consumers: Vec<ConsumerRow>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct PartitionRow {
    pub id: i32,
    /// `None` when the partition has no leader (offline).
    pub leader: Option<i32>,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    pub low: i64,
    pub high: i64,
    pub size_bytes: Option<u64>,
}

impl PartitionRow {
    pub fn records(&self) -> u64 {
        (self.high - self.low).max(0) as u64
    }
    pub fn under_replicated(&self) -> bool {
        self.isr.len() < self.replicas.len()
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ConfigRow {
    pub name: String,
    /// `None` for sensitive values (the broker never returns them).
    pub value: Option<String>,
    pub is_default: bool,
    pub sensitive: bool,
    /// Where the value comes from: `topic`, `broker`, `default`, ...
    pub source: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ConsumerRow {
    pub group: String,
    pub state: GroupState,
    pub members: u32,
    pub lag: i64,
}

/// Consumer group state, as Kafka names it (classic and KIP-848).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GroupState {
    Stable,
    PreparingRebalance,
    CompletingRebalance,
    Assigning,
    Reconciling,
    Empty,
    Dead,
    Unknown(String),
}

impl GroupState {
    pub fn label(&self) -> &str {
        match self {
            Self::Stable => "Stable",
            Self::PreparingRebalance => "PreparingRebalance",
            Self::CompletingRebalance => "CompletingRebalance",
            Self::Assigning => "Assigning",
            Self::Reconciling => "Reconciling",
            Self::Empty => "Empty",
            Self::Dead => "Dead",
            Self::Unknown(s) => s,
        }
    }

    /// Short label for narrow columns.
    pub fn short(&self) -> &str {
        match self {
            Self::PreparingRebalance | Self::CompletingRebalance => "Rebalancing",
            other => other.label(),
        }
    }

    pub fn parse(s: &str) -> Self {
        match s {
            "Stable" => Self::Stable,
            "PreparingRebalance" => Self::PreparingRebalance,
            "CompletingRebalance" => Self::CompletingRebalance,
            "Assigning" => Self::Assigning,
            "Reconciling" => Self::Reconciling,
            "Empty" => Self::Empty,
            "Dead" => Self::Dead,
            other => Self::Unknown(other.to_string()),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct GroupRow {
    pub name: String,
    pub state: GroupState,
    /// `consumer`, `classic`, `connect`, `streams`, ...
    pub kind: String,
    pub members: u32,
    pub topics: u32,
    /// Total lag; `None` when offsets could not be read.
    pub lag: Option<i64>,
    pub lag_history: Vec<f64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct GroupDetail {
    pub name: String,
    pub state: GroupState,
    pub kind: String,
    pub assignor: Option<String>,
    pub coordinator: Option<i32>,
    pub members: Vec<MemberRow>,
    pub offsets: Vec<GroupOffsetRow>,
    pub lag_history: Vec<f64>,
}

impl GroupDetail {
    pub fn total_lag(&self) -> i64 {
        self.offsets.iter().filter_map(|o| o.lag).sum()
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct MemberRow {
    pub member_id: String,
    pub client_id: String,
    pub host: String,
    /// Assigned partitions per topic.
    pub assignment: Vec<(String, Vec<i32>)>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct GroupOffsetRow {
    pub topic: String,
    pub partition: i32,
    /// `None`: nothing committed yet; lag then counts from the log start
    /// (audit G5) and the view says so.
    pub committed: Option<i64>,
    pub log_start: i64,
    pub end: i64,
    pub lag: Option<i64>,
    /// Client ID of the member the partition is assigned to.
    pub member: Option<String>,
}

/// One record in the message browser.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RecordRow {
    pub partition: i32,
    pub offset: i64,
    /// Milliseconds since the epoch.
    pub timestamp_ms: i64,
    /// `None` is a null key/value (tombstone for values), never empty.
    pub key: Option<String>,
    pub value: Option<String>,
    pub headers: Vec<(String, Option<String>)>,
    /// Schema Registry info of the decoded key / value, if any.
    pub key_schema: Option<SchemaChip>,
    pub value_schema: Option<SchemaChip>,
    /// Which of the key, value and headers are shown as a hex preview because
    /// the bytes are not UTF-8 (`key`, `value`, `header NAME`). Those texts are
    /// not the data, so the record is not copied into a produce form.
    pub binary: Vec<String>,
}

/// The schema a key or value was decoded with ("schema chip").
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SchemaChip {
    /// `avro`, `protobuf`, `json`, `msgpack`.
    pub format: String,
    pub id: Option<i64>,
    pub guid: Option<String>,
    pub source: Option<String>,
    pub message_type: Option<String>,
    pub context: Option<String>,
    pub subject: Option<String>,
    pub version: Option<i32>,
}

impl SchemaChip {
    /// `avro #42` for tables.
    pub fn short(&self) -> String {
        match self.id {
            Some(id) => format!("{} #{id}", self.format),
            None => match &self.guid {
                Some(g) => format!("{} {}", self.format, crate::fmt::truncate(g, 9)),
                None => self.format.clone(),
            },
        }
    }

    /// `orders-value v3` for the record pane.
    pub fn subject_version(&self) -> Option<String> {
        let s = self.subject.as_ref()?;
        Some(match self.version {
            Some(v) => format!("{s} v{v}"),
            None => s.clone(),
        })
    }
}

/// State of the session's connection, shown in the header.
#[derive(Clone, Debug, PartialEq)]
pub enum ConnState {
    Connecting,
    Connected { brokers: usize },
    Failed(Failure),
}

/// A failed or unavailable fetch, with a hint for what to do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    pub kind: FailureKind,
    pub message: String,
    pub hints: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureKind {
    /// Something went wrong (network, auth, broker error).
    Error,
    /// A feature that needs configuration (e.g. a Schema Registry).
    NotConfigured,
    /// This build can't provide the data yet; not an error of the cluster.
    Unavailable,
}

impl Failure {
    pub fn error(message: impl Into<String>, hints: Vec<String>) -> Self {
        Self {
            kind: FailureKind::Error,
            message: message.into(),
            hints,
        }
    }

    pub fn not_configured(message: impl Into<String>, hints: Vec<String>) -> Self {
        Self {
            kind: FailureKind::NotConfigured,
            message: message.into(),
            hints,
        }
    }

    pub fn unavailable(what: &str) -> Self {
        Self {
            kind: FailureKind::Unavailable,
            message: format!("{what} aren't available in this build of kaf yet."),
            hints: vec!["Run `kaf ui --demo` to preview this view with sample data.".into()],
        }
    }
}

/// Schema Registry subjects (Schemas view).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SchemasView {
    pub url: String,
    pub context: String,
    pub contexts: Vec<String>,
    pub subjects: Vec<String>,
    /// Compatibility level and mode in this context.
    pub compatibility: Option<String>,
    pub mode: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SubjectDetail {
    pub name: String,
    pub compatibility: Option<String>,
    pub mode: Option<String>,
    pub latest: Option<i32>,
    /// A bounded, contiguous window, oldest first.
    pub versions: Vec<SchemaVersion>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SchemaVersion {
    pub version: i32,
    pub id: i32,
    /// `avro`, `protobuf`, `json`.
    pub format: String,
    pub schema: String,
    pub guid: Option<String>,
    pub references: Vec<String>,
    /// Only public properties, tags and rule summaries. Never raw contracts.
    pub metadata: Option<serde_json::Value>,
    pub rule_set: Option<serde_json::Value>,
}
