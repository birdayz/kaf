//! Consumer group and Schema Registry operations for the app: the real
//! backends use kaf-client / kaf-codec through kaf-core (the same calls as the
//! CLI and TUI), the synthetic one serves scale-test data. Every function runs
//! on the backend runtime and answers with a [Msg].

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures::StreamExt;
use kaf_core::client::{Client, GroupDescription, LagBasis, OffsetPlan, OffsetTarget};
use kaf_core::codec::registry::RegistryError;
use kaf_core::codec::{RegistryClient, Subject, Version};
use kaf_core::plans::PlanStore;
use kaf_core::profile::Profile;
use kaf_core::record::partitioner::Strategy;
use kaf_core::schema_admin::SettingKind;
use kaf_core::schema_registry::{display_metadata, display_rules};
use tokio::sync::mpsc;

use crate::model::*;
use crate::source::Msg;
use crate::synth::{self, Overrides, SynthGroups, SynthRegistry};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RegistryFault {
    /// Connection refused.
    Down,
    /// HTTP 401.
    Unauthorized,
    /// No schema-registry-url configured.
    Missing,
    /// HTTP 503 from the registry.
    Unavailable,
    /// 200 with a body that is not a registry response.
    Garbage,
}

pub struct Synth {
    pub groups: SynthGroups,
    pub registry: SynthRegistry,
    pub started: Instant,
    pub overrides: Mutex<Overrides>,
    pub deleted_groups: Mutex<std::collections::HashSet<String>>,
    pub plans: PlanStore<PlanView>,
    pub fault: Option<RegistryFault>,
}

impl Synth {
    pub fn new(groups: usize, subjects: usize, fault: Option<RegistryFault>) -> Self {
        Self {
            groups: synth::build_groups(groups),
            registry: synth::build_registry(subjects),
            started: Instant::now(),
            overrides: Mutex::default(),
            deleted_groups: Mutex::default(),
            plans: PlanStore::default(),
            fault,
        }
    }

    pub fn now(&self) -> f64 {
        self.started.elapsed().as_secs_f64() + 600.0
    }
}

pub type RegistryHandle = Result<Arc<RegistryClient>, Failure>;

/// Everything an operation needs about one cluster.
#[derive(Clone)]
pub struct Ctx {
    pub tx: mpsc::Sender<Msg>,
    pub cluster: usize,
    pub cluster_name: String,
    pub read_only: bool,
    /// Synthetic mode: this cluster has no Schema Registry configured.
    pub no_registry: bool,
    pub synth: Option<Arc<Synth>>,
    pub client: Option<Arc<Client>>,
    pub registry: Option<RegistryHandle>,
    pub plans: Arc<PlanStore<OffsetPlan>>,
    pub next_plan: Arc<std::sync::atomic::AtomicU64>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn not_connected() -> String {
    "Not connected to this cluster. Check the cluster status in the sidebar.".into()
}

// ---- groups: list ------------------------------------------------------------

fn kind_of(group_type: &str, protocol_type: Option<&str>) -> String {
    match (group_type, protocol_type) {
        ("classic", Some(p)) if !p.is_empty() && p != "consumer" => p.to_string(),
        (t, _) => t.to_string(),
    }
}

pub async fn list_groups(ctx: Ctx) {
    let started = Instant::now();
    let result = if let Some(s) = &ctx.synth {
        tokio::time::sleep(Duration::from_millis(60)).await;
        Ok(synth::group_rows(
            &s.groups,
            s.now(),
            &lock(&s.deleted_groups),
        ))
    } else if let Some(c) = ctx.client.clone() {
        live_groups(&c).await.map_err(|e| e.to_string())
    } else {
        Err(not_connected())
    };
    let result = result.and_then(fail_if_outage).map(|mut s| {
        s.elapsed = started.elapsed();
        s
    });
    let _ = ctx
        .tx
        .send(Msg::Groups {
            cluster: ctx.cluster,
            result,
        })
        .await;
}

/// Every broker failing is an outage, not "no groups": the UI keeps its last rows.
pub(crate) fn fail_if_outage(s: GroupsSnapshot) -> Result<GroupsSnapshot, String> {
    if s.rows.is_empty() && !s.failures.is_empty() {
        return Err(format!(
            "no broker answered the group list: {}",
            s.failures.join("; ")
        ));
    }
    Ok(s)
}

async fn live_groups(c: &Client) -> kaf_core::client::Result<GroupsSnapshot> {
    let listings = c.list_groups().await?;
    let failures = listings
        .failures
        .iter()
        .map(|f| format!("broker {}: {}", f.broker, f.error))
        .collect();
    let failed_brokers: Vec<i32> = listings.failures.iter().map(|f| f.broker).collect();
    let described = c.describe_listed(&listings.groups).await?;
    // Per-group failures are kept, not swallowed: the UI keeps the previous values of
    // those groups, marks them stale and says how many (and why) in a banner.
    let mut unavailable: HashMap<String, String> = HashMap::new();
    let mut ok: Vec<GroupDescription> = Vec::new();
    let mut share: Vec<String> = Vec::new();
    for (l, d) in listings.groups.iter().zip(&described) {
        match d {
            Ok(d) if l.group_type == "share" => share.push(d.name.clone()),
            Ok(d) => ok.push(d.clone()),
            Err(e) => {
                unavailable.insert(l.name.clone(), e.to_string());
            }
        }
    }
    let lags = c.groups_lag(&ok, LagBasis::default()).await?;
    let mut lag_by_name: HashMap<String, (i64, u32, BTreeSet<String>)> = HashMap::new();
    for (d, l) in ok.iter().zip(lags) {
        match l {
            Ok(l) => {
                let topics = l.partitions.iter().map(|p| p.topic.clone()).collect();
                lag_by_name.insert(
                    l.group.clone(),
                    (l.total_lag, l.partitions.len() as u32, topics),
                );
            }
            Err(e) => {
                unavailable.insert(d.name.clone(), e.to_string());
            }
        }
    }
    for name in share {
        match c.share_group_lag(&name, LagBasis::default()).await {
            Ok(l) => {
                let topics = l.partitions.iter().map(|p| p.topic.clone()).collect();
                lag_by_name.insert(name, (l.total_lag, l.partitions.len() as u32, topics));
            }
            Err(e) => {
                unavailable.insert(name, e.to_string());
            }
        }
    }
    let rows = listings
        .groups
        .iter()
        .zip(described)
        .map(|(g, d)| {
            let d = d.ok();
            let lag = lag_by_name.get(&g.name);
            GroupRow {
                name: g.name.clone(),
                state: d
                    .as_ref()
                    .map(|d| d.state.clone())
                    .or_else(|| g.state.clone())
                    .unwrap_or_else(|| "Unknown".into()),
                kind: kind_of(&g.group_type, Some(&g.protocol_type)),
                members: d.as_ref().map_or(0, |d| d.members.len() as u32),
                topics: lag.map_or(0, |l| l.2.len() as u32),
                partitions: lag.map_or(0, |l| l.1),
                coordinator: g.coordinator,
                stale: false,
                unavailable: unavailable.get(&g.name).cloned(),
                lag: lag.map(|l| l.0),
                history: Vec::new(),
            }
        })
        .collect();
    Ok(GroupsSnapshot {
        rows,
        failures,
        failed_brokers,
        elapsed: Duration::ZERO,
    })
}

// ---- groups: detail ----------------------------------------------------------

pub async fn group_detail(ctx: Ctx, name: String) {
    let started = Instant::now();
    let result = if let Some(s) = &ctx.synth {
        tokio::time::sleep(Duration::from_millis(40)).await;
        if lock(&s.deleted_groups).contains(&name) {
            Err(format!("Group {name} no longer exists."))
        } else {
            let ov = lock(&s.overrides).clone();
            synth::group_detail(&s.groups, &name, s.now(), &ov)
                .ok_or_else(|| format!("Group {name} no longer exists."))
        }
    } else if let Some(c) = ctx.client.clone() {
        live_group_detail(&c, &name).await.map_err(|e| match e {
            kaf_core::client::Error::GroupNotFound(_) => format!(
                "Group {name} no longer exists. Redpanda and Kafka remove empty groups after their offset retention."
            ),
            e => e.to_string(),
        })
    } else {
        Err(not_connected())
    };
    let result = result.map(|mut d| {
        d.elapsed = started.elapsed();
        d
    });
    let _ = ctx
        .tx
        .send(Msg::GroupDetail {
            cluster: ctx.cluster,
            name,
            result,
        })
        .await;
}

async fn live_group_detail(c: &Client, name: &str) -> kaf_core::client::Result<GroupDetail> {
    let d = c.describe_group(name).await?;
    let lag = if d.group_type == "share" {
        c.share_group_lag(name, LagBasis::default()).await?
    } else {
        c.group_lag(&d, &[], LagBasis::default()).await?
    };
    let client_of: HashMap<&str, &str> = d
        .members
        .iter()
        .map(|m| (m.member_id.as_str(), m.client_id.as_str()))
        .collect();
    let mut warnings = Vec::new();
    let offsets = lag
        .partitions
        .iter()
        .map(|p| {
            if let Some(e) = &p.error {
                warnings.push(format!("{}-{}: {e}", p.topic, p.partition));
            }
            OffsetRow {
                topic: p.topic.clone(),
                partition: p.partition,
                committed: p.committed,
                log_start: p.log_start.unwrap_or(0),
                end: p.last_stable.or(p.high_watermark).unwrap_or(0),
                lag: p.lag,
                member: p
                    .member_id
                    .as_deref()
                    .map(|m| client_of.get(m).copied().unwrap_or(m).to_string()),
                open_txn: p.open_transaction(),
                error: p.error.clone(),
            }
        })
        .collect();
    if d.has_opaque_assignments() {
        warnings.push(
            "Some members use a protocol whose assignment kaf can't decode (e.g. Kafka Connect)."
                .into(),
        );
    }
    Ok(GroupDetail {
        name: d.name.clone(),
        state: d.state.clone(),
        kind: kind_of(&d.group_type, d.protocol_type.as_deref()),
        assignor: d.assignor.clone(),
        epoch: d.group_epoch,
        members: d
            .members
            .iter()
            .map(|m| MemberRow {
                member_id: m.member_id.clone(),
                client_id: m.client_id.clone(),
                host: m.client_host.clone(),
                instance_id: m.instance_id.clone(),
                rack: m.rack.clone(),
                subscribed: m.subscribed_topics.clone(),
                assignment: m.assignment.as_ref().map(|a| {
                    a.iter()
                        .map(|tp| (tp.topic.clone(), tp.partitions.clone()))
                        .collect()
                }),
            })
            .collect(),
        offsets,
        streams: d.streams.as_ref().map(|s| StreamsInfo {
            topology_epoch: s.topology_epoch,
            subtopologies: s
                .subtopologies
                .iter()
                .map(|t| (t.id.clone(), t.source_topics.clone()))
                .collect(),
            members: s
                .members
                .iter()
                .map(|m| {
                    (
                        m.member_id.clone(),
                        m.active.clone(),
                        m.standby.clone(),
                        m.warmup.clone(),
                    )
                })
                .collect(),
        }),
        warnings,
        elapsed: Duration::ZERO,
        history: Vec::new(),
    })
}

// ---- groups: mutations -------------------------------------------------------

fn read_only_error(ctx: &Ctx) -> String {
    format!(
        "Cluster {} is read-only in your kaf config; this change was not sent. Remove read-only: true from the cluster to allow changes.",
        ctx.cluster_name
    )
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// The CLI's wording: group X has 2 active members (state Stable); ... Stop its consumers first.
fn non_empty_message(group: &str, members: usize, state: &str) -> String {
    non_empty_for(group, members, state, "offsets can only be changed")
}

fn non_empty_for(group: &str, members: usize, state: &str, what: &str) -> String {
    format!(
        "group {group} has {members} active member{} (state {state}); {what} while the group is empty. Stop its consumers first.",
        if members == 1 { "" } else { "s" }
    )
}

pub async fn plan_reset_req(ctx: Ctx, req: u64, spec: ResetSpec) {
    let result = plan_reset_inner(&ctx, &spec).await;
    let _ = ctx
        .tx
        .send(Msg::Plan {
            cluster: ctx.cluster,
            group: spec.group.clone(),
            req,
            result,
        })
        .await;
}

async fn plan_reset_inner(ctx: &Ctx, spec: &ResetSpec) -> Result<PlanView, String> {
    if ctx.read_only {
        return Err(read_only_error(ctx));
    }
    let target = OffsetTarget::parse_at(&spec.to, now_ms()).map_err(|e| e.to_string())?;
    if spec.partitions.is_empty() {
        return Err("Select at least one partition to reset.".into());
    }
    if let Some(s) = &ctx.synth {
        let ov = lock(&s.overrides).clone();
        let d = synth::group_detail(&s.groups, &spec.group, s.now(), &ov)
            .ok_or_else(|| format!("Group {} no longer exists.", spec.group))?;
        if !d.is_empty() {
            return Err(non_empty_message(&d.name, d.members.len(), &d.state));
        }
        let wanted: std::collections::HashSet<_> = spec.partitions.iter().collect();
        let mut rows = Vec::new();
        for o in d
            .offsets
            .iter()
            .filter(|o| wanted.contains(&(o.topic.clone(), o.partition)))
        {
            let raw = match target {
                OffsetTarget::Earliest => o.log_start,
                OffsetTarget::Latest => o.end,
                OffsetTarget::Exact(n) => n,
                OffsetTarget::Shift(n) => {
                    o.committed.ok_or_else(|| {
                        format!(
                            "{}-{} has no committed offset to shift from.",
                            o.topic, o.partition
                        )
                    })? + n
                }
                OffsetTarget::Timestamp(ms) => {
                    // Synthetic logs: 1 offset per 10 ms, ending now.
                    let ago = (now_ms() - ms).max(0) / 10;
                    (o.end - ago).max(o.log_start)
                }
            };
            let new = raw.clamp(o.log_start, o.end);
            rows.push(PlanRow {
                topic: o.topic.clone(),
                partition: o.partition,
                current: o.committed,
                new,
                delta: o.committed.map(|c| new - c),
                log_start: o.log_start,
                end: o.end,
                clamped: new != raw,
            });
        }
        let id = ctx
            .next_plan
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let view = PlanView {
            id,
            group: spec.group.clone(),
            to: spec.to.clone(),
            state: Some(d.state),
            rows,
        };
        s.plans.insert(id, view.clone());
        return Ok(view);
    }
    let c = ctx.client.clone().ok_or_else(not_connected)?;
    let targets: Vec<(String, i32, OffsetTarget)> = spec
        .partitions
        .iter()
        .map(|(t, p)| (t.clone(), *p, target))
        .collect();
    let plan = c
        .plan_offset_commit(&spec.group, &targets)
        .await
        .map_err(|e| e.to_string())?;
    let view = PlanView {
        id: ctx
            .next_plan
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed),
        group: spec.group.clone(),
        to: spec.to.clone(),
        state: plan.state.clone(),
        rows: plan
            .offsets
            .iter()
            .map(|o| PlanRow {
                topic: o.topic.clone(),
                partition: o.partition,
                current: o.current,
                new: o.new,
                delta: o.delta,
                log_start: o.log_start,
                end: o.end,
                clamped: o.clamped,
            })
            .collect(),
    };
    ctx.plans.insert(view.id, plan);
    Ok(view)
}

pub async fn apply_reset_req(ctx: Ctx, req: u64, plan_id: u64, group: String) {
    let result = apply_reset_inner(&ctx, plan_id).await;
    let _ = ctx
        .tx
        .send(Msg::Mutation {
            cluster: ctx.cluster,
            kind: MutationKind::ResetOffsets,
            group,
            req,
            result,
        })
        .await;
}

async fn apply_reset_inner(ctx: &Ctx, plan_id: u64) -> Result<String, String> {
    if ctx.read_only {
        return Err(read_only_error(ctx));
    }
    if let Some(s) = &ctx.synth {
        let plan = s
            .plans
            .take(plan_id)
            .ok_or("The plan expired; preview it again.")?;
        let ov = lock(&s.overrides).clone();
        let d = synth::group_detail(&s.groups, &plan.group, s.now(), &ov)
            .ok_or_else(|| format!("Group {} no longer exists.", plan.group))?;
        if !d.is_empty() {
            return Err(non_empty_message(&d.name, d.members.len(), &d.state));
        }
        let mut ov = lock(&s.overrides);
        for r in &plan.rows {
            ov.insert(
                (plan.group.clone(), r.topic.clone(), r.partition),
                Some(r.new),
            );
        }
        return Ok(format!(
            "Reset {} partitions of {}",
            plan.rows.len(),
            plan.group
        ));
    }
    let c = ctx.client.clone().ok_or_else(not_connected)?;
    let plan = ctx
        .plans
        .take(plan_id)
        .ok_or("The plan expired; preview it again.")?;
    let outcomes = c
        .apply_offset_commit(&plan)
        .await
        .map_err(|e| e.to_string())?;
    summarize(&outcomes, "Reset", &plan.group)
}

fn summarize(
    outcomes: &[kaf_core::client::PartitionOutcome],
    verb: &str,
    group: &str,
) -> Result<String, String> {
    let failed: Vec<_> = outcomes.iter().filter(|o| o.error.is_some()).collect();
    if failed.is_empty() {
        Ok(format!("{verb} {} partitions of {group}", outcomes.len()))
    } else {
        let first = failed[0];
        Err(format!(
            "{} of {} partitions failed; first: {}-{}: {}",
            failed.len(),
            outcomes.len(),
            first.topic,
            first.partition,
            first.error.clone().unwrap_or_default()
        ))
    }
}

pub async fn delete_offsets_req(ctx: Ctx, req: u64, group: String, partitions: Vec<(String, i32)>) {
    let result = delete_offsets_inner(&ctx, &group, &partitions).await;
    let _ = ctx
        .tx
        .send(Msg::Mutation {
            cluster: ctx.cluster,
            kind: MutationKind::DeleteOffsets,
            group,
            req,
            result,
        })
        .await;
}

async fn delete_offsets_inner(
    ctx: &Ctx,
    group: &str,
    partitions: &[(String, i32)],
) -> Result<String, String> {
    if ctx.read_only {
        return Err(read_only_error(ctx));
    }
    if let Some(s) = &ctx.synth {
        let ov = lock(&s.overrides).clone();
        let d = synth::group_detail(&s.groups, group, s.now(), &ov)
            .ok_or_else(|| format!("Group {group} no longer exists."))?;
        let subscribed: BTreeSet<String> = d
            .members
            .iter()
            .flat_map(|m| m.subscribed.iter().flatten().cloned())
            .collect();
        if let Some((t, _)) = partitions.iter().find(|(t, _)| subscribed.contains(t)) {
            return Err(format!(
                "GROUP_SUBSCRIBED_TO_TOPIC: group {group} is still subscribed to {t}; offsets of subscribed topics can't be deleted. Stop its consumers first."
            ));
        }
        let mut ov = lock(&s.overrides);
        for (t, p) in partitions {
            ov.insert((group.to_string(), t.clone(), *p), None);
        }
        return Ok(format!(
            "Deleted offsets of {} partitions of {group}",
            partitions.len()
        ));
    }
    let c = ctx.client.clone().ok_or_else(not_connected)?;
    let outcomes = c
        .delete_committed_offsets(group, partitions)
        .await
        .map_err(|e| e.to_string())?;
    summarize(&outcomes, "Deleted offsets of", group)
}

pub async fn delete_group_req(ctx: Ctx, req: u64, group: String) {
    let result = delete_group_inner(&ctx, &group).await;
    let _ = ctx
        .tx
        .send(Msg::Mutation {
            cluster: ctx.cluster,
            kind: MutationKind::DeleteGroup,
            group,
            req,
            result,
        })
        .await;
}

async fn delete_group_inner(ctx: &Ctx, group: &str) -> Result<String, String> {
    if ctx.read_only {
        return Err(read_only_error(ctx));
    }
    if let Some(s) = &ctx.synth {
        let ov = lock(&s.overrides).clone();
        let d = synth::group_detail(&s.groups, group, s.now(), &ov)
            .ok_or_else(|| format!("Group {group} no longer exists."))?;
        if !d.is_empty() {
            return Err(non_empty_for(
                &d.name,
                d.members.len(),
                &d.state,
                "a group can only be deleted",
            ));
        }
        lock(&s.deleted_groups).insert(group.to_string());
        return Ok(format!("Deleted group {group}"));
    }
    let c = ctx.client.clone().ok_or_else(not_connected)?;
    // Say it in words before the broker answers "NON_EMPTY_GROUP: NonEmptyGroup".
    match c.describe_group(group).await {
        Ok(d) if !d.members.is_empty() => {
            return Err(non_empty_for(
                group,
                d.members.len(),
                &d.state,
                "a group can only be deleted",
            ));
        }
        Err(kaf_core::client::Error::GroupNotFound(_)) => {
            return Err(format!("Group {group} no longer exists."));
        }
        _ => {}
    }
    c.delete_group(group).await.map_err(|e| match e {
        // Raced with a member joining between the check and the delete.
        kaf_core::client::Error::Broker { code: 68, .. } => {
            format!("group {group} has active members; a group can only be deleted while the group is empty. Stop its consumers first.")
        }
        e => e.to_string(),
    })?;
    Ok(format!("Deleted group {group}"))
}

pub async fn produce(ctx: Ctx, profile: Option<Profile>, req: u64, draft: Produce) {
    let result = tokio::time::timeout(
        Duration::from_secs(30),
        send_record(&ctx, profile.as_ref(), draft),
    )
    .await
    .unwrap_or_else(|_| {
        Err("Timed out. Check the topic before retrying: delivery is unknown.".into())
    });
    let _ = ctx
        .tx
        .send(Msg::Produced {
            cluster: ctx.cluster,
            req,
            result,
        })
        .await;
}

async fn send_record(
    ctx: &Ctx,
    profile: Option<&Profile>,
    mut draft: Produce,
) -> Result<String, String> {
    if ctx.read_only || profile.is_some_and(|p| p.cluster.read_only) {
        return Err(read_only_error(ctx));
    }
    let profile = profile.ok_or("Choose a real cluster to produce records.")?;
    let client = ctx.client.as_ref().ok_or_else(not_connected)?;
    if draft.record.key.is_none() && draft.record.value.is_none() {
        return Err("A tombstone needs a key.".into());
    }
    let (registry, options) = if draft.encoding.uses_registry() {
        (
            Some(registry_of(ctx).map_err(|e| e.message)?),
            profile.encoder_options().map_err(|e| e.to_string())?,
        )
    } else {
        (None, Default::default())
    };
    draft
        .encoding
        .encode(registry, options, &draft.topic, &mut draft.record)
        .await
        .map_err(|e| e.to_string())?;
    // Partition the encoded key including its wire prefix (RFC 0006).
    let strategy: Strategy = profile
        .cluster
        .partitioner
        .as_deref()
        .unwrap_or("java")
        .parse::<Strategy>()
        .map_err(|e| e.to_string())?;
    let producer = client
        .producer(&kaf_core::client::ProducerOptions {
            partitioner: strategy.record_partitioner(),
            ..Default::default()
        })
        .await
        .map_err(|e| e.to_string())?;
    let delivered = async { producer.enqueue(&draft.topic, draft.record).await?.await }.await;
    let _ = producer.close().await;
    let d = delivered.map_err(|e| e.to_string())?;
    let mut message = format!("Produced to {} · partition {}", draft.topic, d.partition);
    if d.offset >= 0 {
        message.push_str(&format!(" · offset {}", d.offset));
    }
    Ok(message)
}

// ---- schemas -----------------------------------------------------------------

/// What went wrong, in the user's terms: unreachable, auth, server error, not a
/// registry, other (so the headline never says "can't reach" for a reached server).
fn registry_failure(e: &RegistryError, r: &RegistryClient) -> Failure {
    let url = r.url();
    let creds = "Check schema-registry-credentials of this cluster.".to_string();
    let doctor = "Run kaf doctor to see which step fails.".to_string();
    let (kind, hints) = match e {
        RegistryError::Transport { .. } => (
            FailureKind::Unreachable,
            vec![
                format!("Is the Schema Registry at {url} reachable?"),
                "Check schema-registry-url (and the VPN or tunnel) in ~/.kaf/config.".to_string(),
                doctor,
            ],
        ),
        RegistryError::OAuth { .. } => (
            FailureKind::Auth,
            vec![
                "Check client-id, client-secret and token-url in the schema-registry config."
                    .to_string(),
                doctor,
            ],
        ),
        RegistryError::InvalidResponse { .. } => (
            FailureKind::Invalid,
            vec![
                format!("Is {url} a Schema Registry? Check schema-registry-url."),
                "A proxy or login page in front of the registry can also cause this.".to_string(),
            ],
        ),
        RegistryError::Api {
            status: 401 | 403, ..
        } => (FailureKind::Auth, vec![creds, doctor]),
        RegistryError::Api { status, .. } if *status >= 500 => (
            FailureKind::Server,
            vec![
                format!("The registry at {url} is up but failing; try again in a moment."),
                "Check the registry's logs, or its Kafka storage topic.".to_string(),
            ],
        ),
        RegistryError::Api {
            status: 404,
            code: Some(40401),
            ..
        } => (
            FailureKind::Error,
            vec!["Check the subject and context.".into()],
        ),
        RegistryError::Api { status: 404, .. } => (
            FailureKind::Error,
            vec![format!(
                "Is {url} a Schema Registry? Check schema-registry-url."
            )],
        ),
        _ => (
            FailureKind::Error,
            vec!["Check schema-registry-url and credentials in ~/.kaf/config.".to_string()],
        ),
    };
    Failure {
        kind,
        message: e.to_string(),
        hints,
    }
}

fn no_registry_failure() -> Failure {
    Failure {
        kind: FailureKind::NotConfigured,
        message: "This cluster has no Schema Registry configured.".into(),
        hints: vec![
            "Add schema-registry-url to the cluster in ~/.kaf/config.".into(),
            "Confluent Cloud and Redpanda Cloud: kaf config add sets it up.".into(),
        ],
    }
}

fn synth_fault(s: &Synth, no_registry: bool) -> Option<Failure> {
    if no_registry {
        return Some(no_registry_failure());
    }
    match s.fault? {
        RegistryFault::Missing => Some(no_registry_failure()),
        RegistryFault::Down => Some(Failure {
            kind: FailureKind::Unreachable,
            message: "cannot reach schema registry at http://schema-registry.local:8081: connection refused; check schema-registry-url and that the registry is running".into(),
            hints: vec![
                "Is the Schema Registry at http://schema-registry.local:8081 reachable?".into(),
                "Check schema-registry-url (and the VPN or tunnel) in ~/.kaf/config.".into(),
            ],
        }),
        RegistryFault::Unavailable => Some(Failure {
            kind: FailureKind::Server,
            message: "schema registry: Service Unavailable (HTTP 503)".into(),
            hints: vec![
                "The registry at http://schema-registry.local:8081 is up but failing; try again in a moment.".into(),
                "Check the registry's logs, or its Kafka storage topic.".into(),
            ],
        }),
        RegistryFault::Garbage => Some(Failure {
            kind: FailureKind::Invalid,
            message: "unexpected response from schema registry at http://schema-registry.local:8081: expected value at line 1 column 1".into(),
            hints: vec![
                "Is http://schema-registry.local:8081 a Schema Registry? Check schema-registry-url.".into(),
                "A proxy or login page in front of the registry can also cause this.".into(),
            ],
        }),
        RegistryFault::Unauthorized => Some(Failure {
            kind: FailureKind::Auth,
            message: "schema registry: Unauthorized (HTTP 401); check schema-registry-credentials (or schema-registry.auth) for this cluster".into(),
            hints: vec![
                "Check schema-registry-credentials of this cluster.".into(),
                "Run kaf doctor to see which step fails.".into(),
            ],
        }),
    }
}

fn registry_of(ctx: &Ctx) -> Result<Arc<RegistryClient>, Failure> {
    match &ctx.registry {
        None => Err(no_registry_failure()),
        Some(Err(f)) => Err(f.clone()),
        Some(Ok(r)) => Ok(r.clone()),
    }
}

pub async fn schema_action(ctx: Ctx, req: u64, action: kaf_core::schema_admin::SchemaAction) {
    let result = if ctx.synth.is_some() {
        Err("Choose a real cluster to use schema actions.".into())
    } else if ctx.read_only && action.kind.writes_registry() {
        Err(read_only_error(&ctx))
    } else {
        match registry_of(&ctx) {
            Ok(r) => action.execute(&r, ctx.read_only).await,
            Err(f) => Err(f.message),
        }
    };
    let _ = ctx
        .tx
        .send(Msg::SchemaResult {
            cluster: ctx.cluster,
            req,
            result,
        })
        .await;
}

pub async fn list_subjects(ctx: Ctx, req: u64, context: Option<String>) {
    let started = Instant::now();
    let result = list_subjects_inner(&ctx, context.as_deref())
        .await
        .map(|mut s| {
            s.elapsed = started.elapsed();
            s
        });
    let _ = ctx
        .tx
        .send(Msg::Subjects {
            cluster: ctx.cluster,
            req,
            context,
            result,
        })
        .await;
}

async fn list_subjects_inner(
    ctx: &Ctx,
    context: Option<&str>,
) -> Result<SubjectsSnapshot, Failure> {
    if let Some(s) = &ctx.synth {
        tokio::time::sleep(Duration::from_millis(80)).await;
        if let Some(f) = synth_fault(s, ctx.no_registry) {
            return Err(f);
        }
        return Ok(s.registry.snapshot(context));
    }
    let r = registry_of(ctx)?;
    let fail = |e: RegistryError| registry_failure(&e, &r);
    let mut subjects = r.subjects(context, false).await.map_err(fail)?;
    subjects.sort();
    // Settings for a named context live on its root (:.ctx:). All and the
    // default context use the global endpoints. Some registries return 404
    // for an unset root despite defaultToGlobal; never fall back on denial.
    let root = context
        .map(Subject::context_root)
        .filter(|s| !s.is_default_context());
    let compatibility = SettingKind::Compat.effective(&r, root.as_ref()).await.ok();
    let mode = SettingKind::Mode.effective(&r, root.as_ref()).await.ok();
    Ok(SubjectsSnapshot {
        url: r.url(),
        subjects,
        compatibility,
        mode,
        contexts: r.contexts().await.unwrap_or_default(),
        elapsed: Duration::ZERO,
    })
}

/// Fills the list's type / latest version / id / references columns in the
/// background, in chunks, newest answers first on screen (the UI shows "—" and
/// a shimmer until a row arrives). Stops when the UI drops the generation.
pub async fn enrich_subjects(ctx: Ctx, names: Vec<String>, generation: u64) {
    const CHUNK: usize = 200;
    for chunk in names.chunks(CHUNK) {
        let infos: Vec<(String, SubjectInfo)> = if let Some(s) = &ctx.synth {
            chunk
                .iter()
                .filter_map(|n| s.registry.info(n).map(|i| (n.clone(), i)))
                .collect()
        } else if let Ok(r) = registry_of(&ctx) {
            futures::stream::iter(chunk.iter().cloned())
                .map(|n| {
                    let r = r.clone();
                    async move {
                        let subject = Subject::parse(&n, None);
                        let v = r.version(&subject, Version::Latest, false).await.ok()?;
                        Some((
                            n,
                            SubjectInfo {
                                format: v.schema_type.as_str().to_string(),
                                latest: v.version,
                                id: v.id,
                                references: v.references.len(),
                            },
                        ))
                    }
                })
                .buffer_unordered(24)
                .filter_map(|x| async move { x })
                .collect()
                .await
        } else {
            return;
        };
        if ctx
            .tx
            .send(Msg::SubjectInfos {
                cluster: ctx.cluster,
                generation,
                infos,
            })
            .await
            .is_err()
        {
            return;
        }
        if ctx.synth.is_some() {
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    }
}

pub async fn subject_detail(
    ctx: Ctx,
    req: u64,
    name: String,
    show_deleted: bool,
    want: Option<i32>,
) {
    let started = Instant::now();
    let result = subject_detail_inner(&ctx, &name, show_deleted, want)
        .await
        .map(|mut d| {
            d.elapsed = started.elapsed();
            d
        });
    let _ = ctx
        .tx
        .send(Msg::SubjectDetail {
            cluster: ctx.cluster,
            req,
            name,
            result,
        })
        .await;
}

async fn reverse_ids(
    registry: &RegistryClient,
    subject: &Subject,
    version: i32,
) -> Result<Vec<i32>, Failure> {
    registry
        .referenced_by(subject, Version::Number(version))
        .await
        .map_err(|e| registry_failure(&e, registry))
}

pub async fn referenced_by(ctx: Ctx, req: u64, name: String, version: i32) {
    let result = match registry_of(&ctx) {
        Ok(r) => reverse_ids(&r, &Subject::parse(&name, None), version).await,
        Err(f) => Err(f),
    };
    let _ = ctx
        .tx
        .send(Msg::ReferencedBy {
            cluster: ctx.cluster,
            req,
            name,
            version,
            result,
        })
        .await;
}

/// Number of recent versions shown alongside an optional pinned writer.
const MAX_VERSIONS: usize = 60;

async fn subject_detail_inner(
    ctx: &Ctx,
    name: &str,
    show_deleted: bool,
    want: Option<i32>,
) -> Result<SubjectDetail, Failure> {
    if let Some(s) = &ctx.synth {
        tokio::time::sleep(Duration::from_millis(30)).await;
        if let Some(f) = synth_fault(s, ctx.no_registry) {
            return Err(f);
        }
        return s.registry.detail(name, show_deleted).ok_or_else(|| {
            Failure::error(
                format!("Subject {name} was not found (it may have been deleted)."),
                vec!["Go back to the list; it refreshes when you open it.".into()],
            )
        });
    }
    let r = registry_of(ctx)?;
    let fail = |e: RegistryError| {
        let mut failure = registry_failure(&e, &r);
        if e.is_subject_not_found() {
            failure.hints.push(if show_deleted {
                "The subject may have been permanently deleted.".into()
            } else {
                "Use Show deleted to include soft-deleted versions.".into()
            });
        }
        failure
    };
    let subject = Subject::parse(name, None);
    let mut live = match r.versions(&subject, false).await {
        // After the last soft delete Confluent reports subject-not-found on
        // the active route. The deleted-inclusive read below is authoritative.
        Err(e) if show_deleted && e.is_subject_not_found() => Vec::new(),
        result => result.map_err(fail)?,
    };
    live.sort_unstable();
    let mut all = live.clone();
    if show_deleted {
        all = r.versions(&subject, true).await.map_err(fail)?;
        all.sort_unstable();
    }
    // Resolve incoming IDs only for the requested writer. Other versions'
    // incoming IDs load on selection, not for the entire history window.
    let selected = want.or_else(|| all.last().copied());
    let skip = all.len().saturating_sub(MAX_VERSIONS);
    // Resolve Previous against the full sorted list, not version - 1 (deleted
    // versions) or the preceding visible row (a pin may be far older).
    let visible = |i: usize| i >= skip || want == Some(all[i]);
    let mut versions = Vec::new();
    let mut extra_previous = HashMap::new();
    for (i, n) in all.iter().enumerate() {
        if !visible(i) && !visible(i + 1) {
            continue;
        }
        let deleted = live.binary_search(n).is_err();
        let v = r
            .version(&subject, Version::Number(*n), deleted)
            .await
            .map_err(fail)?;
        let row = SchemaVersion {
            version: v.version,
            id: v.id,
            format: v.schema_type.as_str().to_string(),
            schema: v.schema.clone(),
            references: v
                .references
                .iter()
                .map(|x| {
                    (
                        x.name.clone(),
                        Subject::parse(&x.subject, Some(&subject.context)).qualified(),
                        x.version,
                    )
                })
                .collect(),
            referenced_by: if selected == Some(*n) {
                ReverseReferences::Loaded(reverse_ids(&r, &subject, *n).await)
            } else {
                ReverseReferences::Unrequested
            },
            contract: serde_json::to_string_pretty(&serde_json::json!({
                "subject": subject.qualified(), "version": v.version, "id": v.id, "guid": v.guid,
                "references": v.references,
                "metadata": v.metadata.as_ref().map(display_metadata),
                "ruleSet": v.rule_set.as_ref().map(display_rules),
            }))
            .unwrap_or_default()
            .into(),
            deleted,
        };
        if visible(i) {
            versions.push(row);
        } else {
            extra_previous.insert(all[i + 1], row);
        }
    }
    let (compatibility, compatibility_own) = match SettingKind::Compat.own(&r, Some(&subject)).await
    {
        Ok(Some(own)) => (Some(own), true),
        Ok(None) => (
            SettingKind::Compat.effective(&r, Some(&subject)).await.ok(),
            false,
        ),
        Err(_) => (None, false),
    };
    Ok(SubjectDetail {
        compatibility,
        compatibility_own,
        mode: SettingKind::Mode.effective(&r, Some(&subject)).await.ok(),
        versions,
        version_count: all.len(),
        extra_previous,
        elapsed: Duration::ZERO,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registry() -> RegistryClient {
        RegistryClient::new(kaf_core::codec::registry::RegistryConfig::new(
            "http://sr.example:8081",
        ))
        .unwrap()
    }

    fn api(status: u16) -> RegistryError {
        RegistryError::Api {
            status,
            code: None,
            message: "x".into(),
            url: "http://sr.example:8081".into(),
        }
    }

    #[test]
    fn registry_errors_are_classified_for_the_headline() {
        let r = registry();
        let kind = |e: RegistryError| registry_failure(&e, &r).kind;
        assert_eq!(
            kind(RegistryError::Transport {
                url: "u".into(),
                message: "refused".into()
            }),
            FailureKind::Unreachable
        );
        assert_eq!(kind(api(401)), FailureKind::Auth);
        assert_eq!(kind(api(403)), FailureKind::Auth);
        assert_eq!(
            kind(api(503)),
            FailureKind::Server,
            "reached, but failing: not 'can't reach'"
        );
        assert_eq!(kind(api(500)), FailureKind::Server);
        assert_eq!(kind(api(404)), FailureKind::Error);
        assert_eq!(
            kind(RegistryError::InvalidResponse {
                url: "u".into(),
                message: "expected value".into()
            }),
            FailureKind::Invalid
        );
        assert_eq!(
            kind(RegistryError::OAuth {
                url: "u".into(),
                message: "bad".into()
            }),
            FailureKind::Auth
        );
        // Hints are actionable and mention what to check.
        let f = registry_failure(&api(503), &r);
        assert!(
            f.hints.iter().any(|h| h.contains("failing")),
            "{:?}",
            f.hints
        );
    }

    #[tokio::test]
    async fn deleting_an_active_group_says_so_in_words() {
        let synth = Arc::new(Synth::new(50, 10, None));
        let (tx, mut rx) = mpsc::channel(8);
        let ctx = Ctx {
            tx,
            cluster: 1,
            cluster_name: "dev".into(),
            read_only: false,
            no_registry: false,
            synth: Some(synth),
            client: None,
            registry: None,
            plans: Arc::default(),
            next_plan: Arc::new(std::sync::atomic::AtomicU64::new(1)),
        };
        // orders-projector has 6 live members in the synthetic cluster.
        delete_group_req(ctx.clone(), 0, "orders-projector".into()).await;
        let Some(Msg::Mutation { result: Err(e), .. }) = rx.recv().await else {
            panic!("refused")
        };
        assert!(e.contains("has 6 active members (state "), "{e}");
        assert!(e.contains("Stop its consumers first"), "{e}");
        assert!(!e.contains("NON_EMPTY"), "no raw broker code: {e}");
        // The empty group is deleted.
        delete_group_req(ctx, 0, "audit-archiver".into()).await;
        let Some(Msg::Mutation { result: Ok(m), .. }) = rx.recv().await else {
            panic!("deleted")
        };
        assert!(m.contains("Deleted group"));
    }

    #[tokio::test]
    async fn answers_echo_the_request_id() {
        let synth = Arc::new(Synth::new(50, 10, None));
        let (tx, mut rx) = mpsc::channel(8);
        let ctx = Ctx {
            tx,
            cluster: 1,
            cluster_name: "dev".into(),
            read_only: false,
            no_registry: false,
            synth: Some(synth),
            client: None,
            registry: None,
            plans: Arc::default(),
            next_plan: Arc::new(std::sync::atomic::AtomicU64::new(1)),
        };
        delete_group_req(ctx.clone(), 41, "audit-archiver".into()).await;
        let Some(Msg::Mutation { req, .. }) = rx.recv().await else {
            panic!("mutation answer")
        };
        assert_eq!(req, 41);
        plan_reset_req(
            ctx,
            42,
            ResetSpec {
                group: "audit-archiver".into(),
                to: "earliest".into(),
                partitions: Vec::new(),
            },
        )
        .await;
        let Some(Msg::Plan { req, .. }) = rx.recv().await else {
            panic!("plan answer")
        };
        assert_eq!(req, 42);
    }

    #[test]
    fn all_brokers_failing_is_an_error_not_an_empty_list() {
        let outage = GroupsSnapshot {
            rows: Vec::new(),
            failures: vec!["broker 1: connection refused".into()],
            failed_brokers: vec![1],
            elapsed: Duration::ZERO,
        };
        let e = fail_if_outage(outage).unwrap_err();
        assert!(e.contains("connection refused"), "{e}");
        // A genuinely empty cluster is fine.
        assert!(fail_if_outage(GroupsSnapshot::default()).is_ok());
    }
}
