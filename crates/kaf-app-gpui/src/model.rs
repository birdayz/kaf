//! Plain view models for the Consumer groups and Schemas views. Views depend
//! only on these, never on kaf-client / kaf-codec types, so the synthetic and
//! real backends fill the same structs (same idea as kaf-tui's model).

use std::time::Duration;

/// A failed or unavailable fetch, with hints for what to do (RFC 0003 "Errors":
/// inline and actionable).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Failure {
    pub kind: FailureKind,
    pub message: String,
    pub hints: Vec<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureKind {
    /// Anything else (404, bad request, invalid configuration).
    Error,
    /// A feature that needs configuration (no Schema Registry URL).
    NotConfigured,
    /// 401/403, or no OAuth token.
    Auth,
    /// Nothing answered: refused, DNS, timeout, TLS.
    Unreachable,
    /// The server answered with 5xx.
    Server,
    /// The server answered, but not with a Schema Registry response.
    Invalid,
}

impl Failure {
    pub fn error(message: impl Into<String>, hints: Vec<String>) -> Self {
        Self {
            kind: FailureKind::Error,
            message: message.into(),
            hints,
        }
    }
}

/// Detached from the editable form while the worker validates and sends it.
pub struct Produce {
    pub topic: String,
    pub record: kaf_core::client::ProduceRecord,
    pub encoding: kaf_core::record_codec::InteractiveEncoding,
}

impl std::fmt::Debug for Produce {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Produce")
            .field("topic", &self.topic)
            .finish_non_exhaustive()
    }
}

// ---- groups ----------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
pub struct GroupRow {
    pub name: String,
    pub state: String,
    /// classic, consumer (KIP-848), share, streams, connect, ...
    pub kind: String,
    pub members: u32,
    pub topics: u32,
    pub partitions: u32,
    /// Broker that coordinates the group.
    pub coordinator: i32,
    /// Carried over from the previous list because its coordinator didn't answer,
    /// or because describing it / reading its lag failed this time.
    pub stale: bool,
    /// Why describing this group or reading its lag failed in this refresh.
    pub unavailable: Option<String>,
    /// Sum of partition lags; None when offsets could not be read.
    pub lag: Option<i64>,
    /// Past total lags (oldest first) when the source has them (synthetic);
    /// otherwise the UI accumulates its own from refreshes.
    pub history: Vec<f32>,
}

#[derive(Clone, Debug, Default)]
pub struct GroupsSnapshot {
    pub rows: Vec<GroupRow>,
    /// Brokers that failed to list their groups: their groups are missing.
    pub failures: Vec<String>,
    /// Ids of those brokers (the UI keeps their groups from the last good list).
    pub failed_brokers: Vec<i32>,
    pub elapsed: Duration,
}

#[derive(Clone, Debug, Default)]
pub struct GroupDetail {
    pub name: String,
    pub state: String,
    pub kind: String,
    pub assignor: Option<String>,
    pub epoch: Option<i32>,
    pub members: Vec<MemberRow>,
    pub offsets: Vec<OffsetRow>,
    pub streams: Option<StreamsInfo>,
    /// Per-partition errors while reading offsets (shown, not hidden).
    pub warnings: Vec<String>,
    pub elapsed: Duration,
    pub history: Vec<f32>,
}

impl GroupDetail {
    pub fn total_lag(&self) -> i64 {
        self.offsets.iter().filter_map(|o| o.lag).sum()
    }

    /// Offsets can only be changed administratively while nobody is a member.
    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    pub fn topics(&self) -> Vec<String> {
        let mut t: Vec<String> = self.offsets.iter().map(|o| o.topic.clone()).collect();
        t.dedup();
        t
    }
}

#[derive(Clone, Debug, Default)]
pub struct MemberRow {
    pub member_id: String,
    pub client_id: String,
    pub host: String,
    pub instance_id: Option<String>,
    pub rack: Option<String>,
    pub subscribed: Option<Vec<String>>,
    /// Assigned partitions per topic; None when the assignment can't be
    /// decoded (Kafka Connect and other embedded protocols).
    pub assignment: Option<Vec<(String, Vec<i32>)>>,
}

impl MemberRow {
    pub fn assigned_count(&self) -> usize {
        self.assignment.iter().flatten().map(|(_, p)| p.len()).sum()
    }
}

#[derive(Clone, Debug, Default)]
pub struct OffsetRow {
    pub topic: String,
    pub partition: i32,
    /// None: nothing committed; lag then counts from the log start (audit G5).
    pub committed: Option<i64>,
    pub log_start: i64,
    pub end: i64,
    pub lag: Option<i64>,
    pub member: Option<String>,
    pub open_txn: bool,
    pub error: Option<String>,
}

/// member id, active, standby, warmup tasks
pub type StreamsMember = (String, Vec<String>, Vec<String>, Vec<String>);

#[derive(Clone, Debug, Default)]
pub struct StreamsInfo {
    pub topology_epoch: Option<i32>,
    pub subtopologies: Vec<(String, Vec<String>)>,
    /// member id → (active, standby, warmup) tasks
    pub members: Vec<StreamsMember>,
}

/// Where an offset reset goes. Parsed by the backend with the same grammar as
/// the CLI (earliest, latest, 42, +10, -10, 2026-01-02T15:04:05Z, -1h).
#[derive(Clone, Debug)]
pub struct ResetSpec {
    pub group: String,
    pub to: String,
    pub partitions: Vec<(String, i32)>,
}

#[derive(Clone, Debug)]
pub struct PlanRow {
    pub topic: String,
    pub partition: i32,
    pub current: Option<i64>,
    pub new: i64,
    pub delta: Option<i64>,
    pub log_start: i64,
    pub end: i64,
    pub clamped: bool,
}

#[derive(Clone, Debug)]
pub struct PlanView {
    /// Backend handle of the pending plan (applied as previewed).
    pub id: u64,
    pub group: String,
    pub to: String,
    pub state: Option<String>,
    pub rows: Vec<PlanRow>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MutationKind {
    ResetOffsets,
    DeleteOffsets,
    DeleteGroup,
}

// ---- schemas ---------------------------------------------------------------

#[derive(Clone, Debug, Default)]
pub struct SubjectsSnapshot {
    pub url: String,
    pub subjects: Vec<String>,
    pub compatibility: Option<String>,
    pub mode: Option<String>,
    pub contexts: Vec<String>,
    pub elapsed: Duration,
}

/// What the list shows besides the name; filled in lazily in the background.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubjectInfo {
    pub format: String,
    pub latest: i32,
    pub id: i32,
    pub references: usize,
}

#[derive(Clone, Debug, Default)]
pub struct SubjectDetail {
    pub compatibility: Option<String>,
    /// Level set on the subject itself (None: inherited from the global level).
    pub compatibility_own: bool,
    pub mode: Option<String>,
    /// Visible versions, oldest first (a pinned writer and the recent window).
    pub versions: Vec<SchemaVersion>,
    pub version_count: usize,
    /// A visible version's real predecessor when outside the visible window.
    /// At most two entries: the pinned writer and the oldest recent version.
    pub extra_previous: std::collections::HashMap<i32, SchemaVersion>,
    pub elapsed: Duration,
}

impl SubjectDetail {
    pub fn previous(&self, index: usize) -> Option<&SchemaVersion> {
        let current = self.versions.get(index)?;
        self.extra_previous
            .get(&current.version)
            .or_else(|| self.versions.get(index.checked_sub(1)?))
    }
}

/// Incoming schema IDs belong to one numbered writer, not the subject.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum ReverseReferences {
    #[default]
    Unrequested,
    Loading(u64),
    Loaded(Result<Vec<i32>, Failure>),
}

#[derive(Clone, Debug, Default)]
pub struct SchemaVersion {
    pub version: i32,
    pub id: i32,
    pub format: String,
    pub schema: String,
    pub references: Vec<(String, String, i32)>,
    pub referenced_by: ReverseReferences,
    /// Pretty-printed public contract details only (never rule parameters or sensitive properties).
    pub contract: std::sync::Arc<str>,
    pub deleted: bool,
}

// ---- formatting helpers shared by both views -------------------------------

pub fn lag_text(lag: Option<i64>) -> String {
    match lag {
        None => "—".into(),
        Some(l) => crate::store::human_count(l.max(0) as u64),
    }
}
