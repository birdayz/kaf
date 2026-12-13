//! What the UI can ask a session to change (RFC 0003 "Mutations"). Plain
//! data: forms build these, sessions execute them against kaf-client (or the
//! demo backend). Offset resets are two steps (plan, then apply the plan the
//! user saw), like the CLI.

/// A record to produce, as typed in the editor.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProduceSpec {
    pub topic: String,
    /// `None` is a null key.
    pub key: Option<String>,
    /// `None` is a null value (tombstone).
    pub value: Option<String>,
    pub headers: Vec<(String, Option<String>)>,
    /// `None`: the partitioner decides.
    pub partition: Option<i32>,
    /// Registry selectors and (on copy) the original writer identities.
    pub encoding: Box<kaf_core::record_codec::InteractiveEncoding>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CreateTopicSpec {
    pub name: String,
    /// `None`: broker default (audit T4).
    pub partitions: Option<i32>,
    pub replication_factor: Option<i16>,
    pub configs: Vec<(String, String)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ConfigEdit {
    Set {
        name: String,
        value: String,
    },
    /// Remove the topic's override so the default applies (incremental DELETE).
    Reset {
        name: String,
    },
}

impl ConfigEdit {
    pub fn name(&self) -> &str {
        match self {
            Self::Set { name, .. } | Self::Reset { name } => name,
        }
    }
}

/// An offset reset to preview: where each partition of a group goes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResetSpec {
    pub group: String,
    /// `earliest`, `latest`, an offset, `+10`, a timestamp or `-1h` (the
    /// `kaf group commit --offset` syntax), as typed.
    pub to: String,
    /// `(topic, partition)` to move.
    pub partitions: Vec<(String, i32)>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Mutation {
    Produce(ProduceSpec),
    /// Registry reads and writes share the form request/answer lifecycle.
    Schema(kaf_core::schema_admin::SchemaAction),
    CreateTopic(CreateTopicSpec),
    DeleteTopic(String),
    AlterConfig {
        topic: String,
        edit: ConfigEdit,
    },
    /// Apply the plan the preview request `plan` computed (the id of its
    /// [`Update::ResetPlan`](crate::source::Update)), not whichever finished last.
    ApplyReset {
        plan: u64,
    },
}

impl Mutation {
    /// What a toast calls it while failing: "Couldn't {verb}".
    pub fn verb(&self) -> String {
        match self {
            Self::Produce(p) => format!("produce to {}", p.topic),
            Self::Schema(action) => action.kind.title().to_lowercase(),
            Self::CreateTopic(c) => format!("create topic {}", c.name),
            Self::DeleteTopic(t) => format!("delete topic {t}"),
            Self::AlterConfig { topic, edit } => format!("change {} on {topic}", edit.name()),
            Self::ApplyReset { .. } => "reset offsets".into(),
        }
    }
}

/// One partition of an offset reset preview.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlanRow {
    pub topic: String,
    pub partition: i32,
    pub current: Option<i64>,
    pub new: i64,
    pub delta: Option<i64>,
    pub log_start: i64,
    pub end: i64,
    /// The target was outside the log and moved to the nearest bound.
    pub clamped: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlanView {
    pub group: String,
    pub to: String,
    pub state: Option<String>,
    pub rows: Vec<PlanRow>,
}

impl PlanView {
    /// Partitions whose offset actually changes.
    pub fn changes(&self) -> usize {
        self.rows
            .iter()
            .filter(|r| r.current != Some(r.new))
            .count()
    }
}
