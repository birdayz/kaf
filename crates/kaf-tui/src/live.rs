//! Live data: kaf-client results mapped to view models.

use std::collections::{BTreeSet, HashMap, HashSet};

use kaf_core::client::{self, Client, LagBasis};

use kaf_core::client::produce::{ProduceRecord, ProducerOptions};
use kaf_core::codec::registry::RegistryError;
use kaf_core::codec::{Decoder, DecoderOptions, RegistryClient, Subject, Version};
use kaf_core::record::decode::{DecoderChain, JsonDecoder};
use kaf_core::record::{Bytes, Header};
use kaf_core::record_codec::SchemaDecoder;
use kaf_core::schema_admin::SettingKind;
use kaf_core::schema_registry::{display_metadata, display_rules};

use crate::model::{
    ConfigRow, ConsumerRow, Failure, GroupDetail, GroupOffsetRow, GroupRow, GroupState, MemberRow,
    NodeRow, NodesView, PartitionRow, SchemaVersion, SchemasView, SubjectDetail, TopicDetail,
    TopicRow,
};
use crate::mutate::{ConfigEdit, Mutation, PlanRow, PlanView, ResetSpec};
use crate::source::failure;
use std::sync::Arc;

/// Up to this many topics, every topic gets watermarks on each poll (a few
/// batched ListOffsets requests). Above it only the topics in view do.
pub const MAX_WATERMARK_TOPICS: usize = 500;
/// Topics given watermarks before the UI has said which are in view.
const INITIAL_WATERMARK_TOPICS: usize = 100;

/// The topic list. Watermarks (records, throughput) are fetched for every
/// topic on small clusters and, above [`MAX_WATERMARK_TOPICS`], only for the
/// topics in `wanted` (the visible rows plus a margin, RFC 0010 "Huge
/// datasets"); the rest show only metadata.
pub async fn topics(c: &Client, wanted: &HashSet<String>) -> client::Result<Vec<TopicRow>> {
    let list = c.list_topics(true).await?;
    let all = list.len() <= MAX_WATERMARK_TOPICS;
    let want: Vec<(String, i32)> = if all {
        list.iter()
            .map(|t| (t.name.clone(), t.partitions))
            .collect()
    } else if wanted.is_empty() {
        list.iter()
            .take(INITIAL_WATERMARK_TOPICS)
            .map(|t| (t.name.clone(), t.partitions))
            .collect()
    } else {
        list.iter()
            .filter(|t| wanted.contains(&t.name))
            .map(|t| (t.name.clone(), t.partitions))
            .collect()
    };
    // Unreadable watermarks (no permission, offline leader) just leave the
    // columns empty; the list itself still shows.
    let marks: HashMap<String, (u64, u64)> = c
        .topic_watermark_sums(&want)
        .await
        .unwrap_or_default()
        .into_iter()
        .map(|(t, w)| (t, (w.low.max(0) as u64, w.high.max(0) as u64)))
        .collect();
    Ok(list
        .into_iter()
        .map(|t| {
            let m = marks.get(&t.name);
            TopicRow {
                records: m.map(|(l, h)| h.saturating_sub(*l)),
                high_watermark_sum: m.map(|(_, h)| *h),
                name: t.name,
                partitions: t.partitions,
                replication_factor: t.replication_factor,
                uneven_replication: t.uneven_replication,
                internal: t.is_internal,
                ..TopicRow::default()
            }
        })
        .collect())
}

pub async fn nodes(c: &Client) -> client::Result<NodesView> {
    let ci = c.describe_cluster().await?;
    Ok(NodesView {
        cluster_id: ci.cluster_id,
        controller_id: ci.controller_id,
        nodes: ci
            .brokers
            .into_iter()
            .map(|b| NodeRow {
                id: b.id,
                host: b.host,
                port: b.port,
                rack: b.rack,
                is_controller: b.is_controller,
                is_fenced: b.is_fenced,
                leaders: None,
                replicas: None,
            })
            .collect(),
    })
}

/// `classic` groups show their embedded protocol (`consumer`, `connect`).
fn kind(group_type: &str, protocol_type: Option<&str>) -> String {
    match (group_type, protocol_type) {
        ("classic", Some(p)) if !p.is_empty() && p != "consumer" => p.to_string(),
        (t, _) => t.to_string(),
    }
}

pub async fn groups(c: &Client) -> client::Result<Vec<GroupRow>> {
    let listings = c.list_groups().await?;
    let names: Vec<String> = listings
        .groups
        .iter()
        .filter(|g| g.group_type != "share")
        .map(|g| g.name.clone())
        .collect();
    let described = c.describe_groups(&names).await?;
    let ok: Vec<client::GroupDescription> = described
        .iter()
        .filter_map(|d| d.as_ref().ok().cloned())
        .collect();
    let lags = c.groups_lag(&ok, LagBasis::default()).await?;
    let lag_by_name: HashMap<String, client::GroupLag> = lags
        .into_iter()
        .filter_map(Result::ok)
        .map(|l| (l.group.clone(), l))
        .collect();
    let desc_by_name: HashMap<&str, &client::GroupDescription> =
        ok.iter().map(|d| (d.name.as_str(), d)).collect();
    Ok(listings
        .groups
        .iter()
        .map(|g| {
            let d = desc_by_name.get(g.name.as_str());
            let lag = lag_by_name.get(&g.name);
            let topics: BTreeSet<&str> = lag
                .map(|l| l.partitions.iter().map(|p| p.topic.as_str()).collect())
                .unwrap_or_default();
            GroupRow {
                name: g.name.clone(),
                state: GroupState::parse(
                    d.map(|d| d.state.as_str())
                        .or(g.state.as_deref())
                        .unwrap_or("Unknown"),
                ),
                kind: kind(&g.group_type, Some(&g.protocol_type)),
                members: d.map_or(0, |d| d.members.len() as u32),
                topics: topics.len() as u32,
                lag: lag.map(|l| l.total_lag),
                lag_history: Vec::new(),
            }
        })
        .collect())
}

pub async fn topic(c: &Client, name: &str) -> client::Result<TopicDetail> {
    let (detail, lag) = futures::join!(
        c.describe_topic(name),
        c.topic_lag(name, LagBasis::default())
    );
    let d = detail?;
    // Consumers are a bonus: a missing permission must not hide the topic.
    let consumers = lag
        .map(|l| {
            l.groups
                .into_iter()
                .map(|g| ConsumerRow {
                    group: g.group,
                    state: GroupState::parse(g.state.as_deref().unwrap_or("Unknown")),
                    members: g.members as u32,
                    lag: g.lag,
                })
                .collect()
        })
        .unwrap_or_default();
    Ok(TopicDetail {
        name: d.name,
        partitions: d
            .partitions
            .into_iter()
            .map(|p| PartitionRow {
                id: p.partition,
                leader: p.leader,
                replicas: p.replicas,
                isr: p.isr,
                low: p.low_watermark.unwrap_or(0),
                high: p.high_watermark.unwrap_or(0),
                size_bytes: p.size_bytes.map(|b| b.max(0) as u64),
            })
            .collect(),
        configs: d
            .configs
            .into_iter()
            .map(|c| ConfigRow {
                name: c.name,
                value: c.value,
                is_default: c.is_default,
                sensitive: c.is_sensitive,
                source: c.source.as_str().replace('_', " "),
            })
            .collect(),
        consumers,
    })
}

pub async fn group(c: &Client, name: &str) -> client::Result<GroupDetail> {
    let d = c.describe_group(name).await?;
    let lag = c.group_lag(&d, &[], LagBasis::default()).await?;
    let client_of: HashMap<&str, &str> = d
        .members
        .iter()
        .map(|m| (m.member_id.as_str(), m.client_id.as_str()))
        .collect();
    Ok(GroupDetail {
        name: d.name.clone(),
        state: GroupState::parse(&d.state),
        kind: kind(&d.group_type, d.protocol_type.as_deref()),
        assignor: d.assignor.clone(),
        coordinator: None,
        offsets: lag
            .partitions
            .iter()
            .map(|p| GroupOffsetRow {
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
            })
            .collect(),
        members: d
            .members
            .iter()
            .map(|m| MemberRow {
                member_id: m.member_id.clone(),
                client_id: m.client_id.clone(),
                host: m.client_host.clone(),
                assignment: m
                    .assignment
                    .iter()
                    .flatten()
                    .map(|tp| (tp.topic.clone(), tp.partitions.clone()))
                    .collect(),
            })
            .collect(),
        lag_history: Vec::new(),
    })
}

// ---- records ----

/// How message keys and values are decoded: with the Schema Registry when one
/// is configured (the first decoder that recognizes a value wins), else JSON.
pub fn decoder(registry: Option<Arc<RegistryClient>>) -> DecoderChain {
    let Some(registry) = registry else {
        return DecoderChain::default();
    };
    match Decoder::new(Some(registry), DecoderOptions::default()) {
        Ok(d) => DecoderChain(vec![
            Box::new(SchemaDecoder(Arc::new(d))),
            Box::new(JsonDecoder),
        ]),
        Err(_) => DecoderChain::default(),
    }
}

// ---- Schema Registry ----

fn registry_failure(e: &RegistryError, registry: &RegistryClient) -> Failure {
    let url = registry.url();
    let hints = if e.is_auth() {
        vec![
            "Check schema-registry-credentials of this cluster.".into(),
            "Run `kaf doctor` to see which step fails.".into(),
        ]
    } else if e.is_not_found() {
        vec!["Check the registry URL, context, subject and version.".into()]
    } else {
        vec![
            format!("Is the Schema Registry at {url} reachable?"),
            "Check schema-registry-url and credentials in ~/.kaf/config.".into(),
        ]
    };
    // Registry response bodies may echo sensitive contract properties.
    let message = match e {
        RegistryError::Api { status, code, .. } => {
            let code = code.map_or_else(String::new, |c| format!(", error {c}"));
            format!("Schema Registry request failed (HTTP {status}{code}).")
        }
        RegistryError::InvalidResponse { .. } => "Unexpected Schema Registry response.".into(),
        _ => e.to_string(),
    };
    Failure::error(message, hints)
}

fn no_registry(error: Option<&str>) -> Failure {
    match error {
        Some(e) => Failure::error(
            format!("Schema Registry config is invalid: {e}"),
            vec!["Fix schema-registry in ~/.kaf/config.".into()],
        ),
        None => Failure::not_configured(
            "This cluster has no Schema Registry configured.",
            vec![
                "Add schema-registry-url to the cluster in ~/.kaf/config.".into(),
                "Confluent Cloud and Redpanda Cloud: `kaf config add` sets it up.".into(),
            ],
        ),
    }
}

pub async fn schemas(
    registry: Option<&RegistryClient>,
    error: Option<&str>,
    selected: Option<&str>,
) -> Result<SchemasView, Failure> {
    use kaf_core::codec::subject::parse_context;
    let r = registry.ok_or_else(|| no_registry(error))?;
    let context = parse_context(selected.unwrap_or_else(|| r.context()))
        .map_err(|e| Failure::error(e, vec![]))?;
    let scope = (context != ".").then_some(context.as_str());
    let root = scope.map(Subject::context_root);
    // Older registries don't implement /contexts; /subjects also avoids a
    // literal '.' URL segment. Some return qualified names, others local.
    let (subjects, contexts, compatibility, mode) = tokio::join!(
        r.subjects(scope, false),
        r.contexts(),
        SettingKind::Compat.effective(r, root.as_ref()),
        SettingKind::Mode.effective(r, root.as_ref())
    );
    let mut contexts: BTreeSet<_> = contexts.unwrap_or_default().into_iter().collect();
    contexts.extend([".".into(), context.clone()]);
    let mut names = BTreeSet::new();
    for name in subjects.map_err(|e| registry_failure(&e, r))? {
        let subject = Subject::parse(&name, scope);
        if subject.context == context {
            names.insert(name);
        } else {
            contexts.insert(subject.context);
        }
    }
    Ok(SchemasView {
        url: r.url(),
        context,
        contexts: contexts.into_iter().collect(),
        subjects: names.into_iter().collect(),
        compatibility: compatibility.ok(),
        mode: mode.ok(),
    })
}

/// Versions loaded per subject (newest); older ones stay in the registry.
const MAX_VERSIONS: usize = 40;

pub async fn subject(
    registry: Option<&RegistryClient>,
    error: Option<&str>,
    name: &str,
    pin: Option<i32>,
) -> Result<SubjectDetail, Failure> {
    let r = registry.ok_or_else(|| no_registry(error))?;
    let subject = Subject::parse(name, None);
    let fail = |e: RegistryError| registry_failure(&e, r);
    let mut numbers = r.versions(&subject, false).await.map_err(fail)?;
    numbers.sort_unstable();
    // Keep an old chip's writer and its actual predecessor in the window,
    // without chasing every version or silently substituting the latest.
    let mut skip = numbers.len().saturating_sub(MAX_VERSIONS);
    if let Some(version) = pin {
        let index = numbers.binary_search(&version).map_err(|_| {
            Failure::error(
                format!("Version {version} of {name} isn't available."),
                vec!["Browse the subject in Schemas (3) for its active versions.".into()],
            )
        })?;
        skip = skip.min(index.saturating_sub(1));
    }
    let mut versions = Vec::with_capacity(MAX_VERSIONS);
    for n in numbers.iter().skip(skip).take(MAX_VERSIONS) {
        let v = r
            .version(&subject, Version::Number(*n), false)
            .await
            .map_err(fail)?;
        versions.push(SchemaVersion {
            version: v.version,
            id: v.id,
            format: v.schema_type.as_str().to_string(),
            schema: v.schema.clone(),
            guid: v.guid.clone(),
            references: v
                .references
                .iter()
                .map(|reference| {
                    let target = Subject::parse(&reference.subject, Some(&subject.context));
                    format!("{} → {target}@{}", reference.name, reference.version)
                })
                .collect(),
            metadata: v.metadata.as_ref().map(display_metadata),
            rule_set: v.rule_set.as_ref().map(display_rules),
        });
    }
    Ok(SubjectDetail {
        name: name.to_string(),
        latest: numbers.last().copied(),
        compatibility: SettingKind::Compat.effective(r, Some(&subject)).await.ok(),
        mode: SettingKind::Mode.effective(r, Some(&subject)).await.ok(),
        versions,
    })
}

// ---- mutations ----

fn bytes(s: &str) -> Bytes {
    Bytes::copy_from_slice(s.as_bytes())
}

pub type Plans = kaf_core::plans::PlanStore<client::OffsetPlan>;

pub async fn mutate(l: &crate::source::Live, m: Mutation) -> Result<String, Failure> {
    let read_only = l.profile.cluster.read_only;
    if read_only && !matches!(&m, Mutation::Schema(a) if !a.kind.writes_registry()) {
        return Err(Failure::error("This cluster is read-only.", vec![]));
    }
    let c = &l.client;
    let bootstrap = c.spec().bootstrap.join(",");
    let err = |e: client::Error| failure(&e, &bootstrap);
    match m {
        Mutation::Schema(action) => {
            let registry = l
                .registry
                .as_deref()
                .ok_or_else(|| no_registry(l.registry_error.as_deref()))?;
            action
                .execute(registry, read_only)
                .await
                .map_err(|e| Failure::error(e, vec![]))
        }
        Mutation::Produce(p) => {
            let mut record = ProduceRecord {
                key: p.key.as_deref().map(bytes),
                value: p.value.as_deref().map(bytes),
                headers: p
                    .headers
                    .iter()
                    .map(|(k, v)| Header::new(k.clone(), v.as_deref().map(bytes)))
                    .collect(),
                partition: p.partition,
                ..ProduceRecord::default()
            };
            let options = if p.encoding.uses_registry() {
                l.profile
                    .encoder_options()
                    .map_err(|e| Failure::error(e.to_string(), vec![]))?
            } else {
                Default::default()
            };
            // Validate and serialize both sides before opening a producer. The
            // partitioner hashes the final framed key (RFC 0006, audit P3).
            p.encoding
                .encode(l.registry.clone(), options, &p.topic, &mut record)
                .await
                .map_err(|e| match (&e, l.registry.as_deref()) {
                    (kaf_core::codec::CodecError::Registry(error), Some(reg)) => {
                        registry_failure(error, reg)
                    }
                    _ => Failure::error(e.to_string(), vec![]),
                })?;
            let strategy = l
                .profile
                .cluster
                .partitioner
                .as_deref()
                .unwrap_or("java")
                .parse::<kaf_core::record::partitioner::Strategy>()
                .map_err(|e| Failure::error(e.to_string(), vec![]))?;
            let producer = c
                .producer(&ProducerOptions {
                    partitioner: strategy.record_partitioner(),
                    ..Default::default()
                })
                .await
                .map_err(err)?;
            let delivered = async { producer.enqueue(&p.topic, record).await?.await }.await;
            let _ = producer.close().await;
            let d = delivered.map_err(err)?;
            Ok(if d.offset >= 0 {
                format!("Produced to {} [{}] @ {}", p.topic, d.partition, d.offset)
            } else {
                format!("Produced to {} [{}]", p.topic, d.partition)
            })
        }
        Mutation::CreateTopic(t) => {
            // Waits until metadata lists it, so the refreshed list shows it.
            c.create_topic_and_wait(
                &client::NewTopicSpec {
                    name: t.name.clone(),
                    partitions: t.partitions.unwrap_or(-1),
                    replication_factor: t.replication_factor.unwrap_or(-1),
                    configs: t.configs,
                },
                false,
            )
            .await
            .map_err(err)?;
            Ok(format!("Created topic {}", t.name))
        }
        Mutation::DeleteTopic(name) => {
            let results = c
                .delete_topics(std::slice::from_ref(&name))
                .await
                .map_err(err)?;
            for (_, r) in results {
                r.map_err(err)?;
            }
            Ok(format!("Deleted topic {name}"))
        }
        Mutation::AlterConfig { topic, edit } => {
            let change = match &edit {
                ConfigEdit::Set { name, value } => client::ConfigChange::Set {
                    name: name.clone(),
                    value: value.clone(),
                },
                ConfigEdit::Reset { name } => client::ConfigChange::Delete { name: name.clone() },
            };
            // Waits until the change shows in DescribeConfigs, so the view that
            // refreshes right after never shows the stale value.
            let altered = c
                .alter_topic_configs_and_wait(&topic, &[change], false)
                .await
                .map_err(err)?;
            let msg = match edit {
                ConfigEdit::Set { name, value } => format!("Set {name}={value} on {topic}"),
                ConfigEdit::Reset { name } => format!("Reset {name} on {topic}"),
            };
            Ok(if altered.settled {
                msg
            } else {
                format!("{msg} (accepted; not visible yet)")
            })
        }
        Mutation::ApplyReset { plan: id } => {
            let p = l.plan.take(id).ok_or_else(|| {
                Failure::error(
                    "There is no offset plan to apply.",
                    vec!["Preview the reset again with o.".into()],
                )
            })?;
            let outcomes = c.apply_offset_commit(&p).await.map_err(err)?;
            let failed: Vec<String> = outcomes
                .iter()
                .filter_map(|o| {
                    o.error
                        .as_ref()
                        .map(|e| format!("{}/{}: {e}", o.topic, o.partition))
                })
                .collect();
            if failed.is_empty() {
                Ok(format!(
                    "Reset {} partition{} of {}",
                    outcomes.len(),
                    if outcomes.len() == 1 { "" } else { "s" },
                    p.group
                ))
            } else {
                Err(Failure::error(
                    format!(
                        "{} of {} partitions failed: {}",
                        failed.len(),
                        outcomes.len(),
                        failed[0]
                    ),
                    vec!["Run `kaf group describe` to see where the group is now.".into()],
                ))
            }
        }
    }
}

/// What the demo backend says it did (it changes nothing).
pub fn describe_demo(m: &Mutation) -> String {
    match m {
        Mutation::Schema(_) => "Demo mode does not access files or Schema Registry.".into(),
        Mutation::Produce(p) => format!("Produced to {} [0] @ 1,204,992 (demo)", p.topic),
        Mutation::CreateTopic(t) => format!("Created topic {} (demo)", t.name),
        Mutation::DeleteTopic(n) => format!("Deleted topic {n} (demo)"),
        Mutation::AlterConfig { topic, edit } => {
            format!("Changed {} on {topic} (demo)", edit.name())
        }
        Mutation::ApplyReset { .. } => "Offsets reset (demo)".into(),
    }
}

pub async fn plan_reset(
    c: &Client,
    plans: &Plans,
    id: u64,
    spec: ResetSpec,
) -> Result<PlanView, Failure> {
    let bootstrap = c.spec().bootstrap.join(",");
    let err = |e: client::Error| failure(&e, &bootstrap);
    let target: client::OffsetTarget = spec.to.parse().map_err(err)?;
    let targets: Vec<(String, i32, client::OffsetTarget)> = spec
        .partitions
        .iter()
        .map(|(t, p)| (t.clone(), *p, target))
        .collect();
    let plan = c.plan_offset_commit(&spec.group, &targets).await.map_err(|e| {
        let mut f = failure(&e, &bootstrap);
        if e.to_string().contains("member") {
            f.hints = vec!["Stop the group's consumers first: offsets can only be reset while the group is empty.".into()];
        }
        f
    })?;
    let view = PlanView {
        group: spec.group,
        to: spec.to,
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
    plans.insert(id, plan);
    Ok(view)
}

#[cfg(test)]
mod tests {
    #[tokio::test]
    async fn scoped_contracts_are_qualified_bounded_and_redacted() {
        use kaf_core::codec::{RegistryClient, RegistryConfig};
        use kaf_testkit::registry::{route, serve};
        use serde_json::json;

        let mut routes = vec![
            route(
                "GET",
                "/contexts",
                200,
                r#"[".",".billing",":. :",".other "]"#,
            ),
            route(
                "GET",
                "/contexts/.billing/subjects",
                200,
                r#"["charge",":.billing:tax",":.other:wrong"]"#,
            ),
            route("GET", "/subjects", 200, r#"["charge",":.billing:charge"]"#),
            route(
                "GET",
                "/subjects/:.billing:charge/versions",
                200,
                &json!((1..=50).collect::<Vec<_>>()).to_string(),
            ),
        ];
        for version in 1..=50 {
            let response = json!({
                "subject": ":.billing:charge", "version":version, "id":version, "schemaType":"JSON", "schema":"{}",
                "guid":"6dc422cd-95ac-4c69-913e-601c5fb00b5f",
                "references":[{"name":"tax.json","subject":"tax","version":1}],
                "metadata":{"tags":{"$.id":["PII"]},"properties":{"owner":"team","token":"secret-data"},"sensitive":["token"]},
                "ruleSet":{"domainRules":[{"name":"mask","kind":"TRANSFORM","type":"ENCRYPT","mode":"WRITEREAD","params":{"key":"secret-data"}}]}
            });
            routes.push(route(
                "GET",
                &format!("/subjects/:.billing:charge/versions/{version}"),
                200,
                &response.to_string(),
            ));
        }
        let mock = serve(routes).await;
        let mut config = RegistryConfig::new(&mock.url);
        config.context = ".billing".into();
        let client = RegistryClient::new(config).unwrap();
        assert!(
            super::schemas(Some(&client), None, Some(":. :"))
                .await
                .is_err()
        );
        assert!(mock.recorded.requests.lock().unwrap().is_empty());
        let view = super::schemas(Some(&client), None, None).await.unwrap();
        assert_eq!(view.context, ".billing");
        assert_eq!(view.contexts, [".", ".billing"]);
        assert_eq!(view.subjects, [":.billing:charge", ":.billing:tax"]);
        let default = super::schemas(Some(&client), None, Some("."))
            .await
            .unwrap();
        assert_eq!(default.subjects, ["charge"]);
        let detail = super::subject(Some(&client), None, &view.subjects[0], Some(3))
            .await
            .unwrap();
        assert_eq!(detail.latest, Some(50));
        assert_eq!(detail.versions.len(), super::MAX_VERSIONS);
        let v = &detail.versions[1];
        assert_eq!(v.version, 3);
        assert_eq!(v.references, ["tax.json → :.billing:tax@1"]);
        assert_eq!(v.metadata.as_ref().unwrap()["properties"]["owner"], "team");
        assert_eq!(
            v.rule_set.as_ref().unwrap()["domainRules"][0]["type"],
            "ENCRYPT"
        );
        assert!(!format!("{detail:?}").contains("secret-data"));
        assert!(
            super::subject(Some(&client), None, &view.subjects[0], Some(51))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn context_settings_fall_back_to_global_only_on_missing_root() {
        use kaf_core::codec::{RegistryClient, RegistryConfig};
        use kaf_testkit::registry::{route, serve};

        let common = |ctx: &str| {
            vec![
                route("GET", "/contexts", 200, r#"["."]"#),
                route("GET", &format!("/contexts/{ctx}/subjects"), 200, "[]"),
                route("GET", "/subjects", 200, "[]"),
                route(
                    "GET",
                    "/config",
                    200,
                    r#"{"compatibilityLevel":"BACKWARD"}"#,
                ),
                route("GET", "/mode", 200, r#"{"mode":"READWRITE"}"#),
            ]
        };
        // A missing route is not evidence that the context inherits.
        let mock = serve(common(".unsupported")).await;
        let client = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
        let view = super::schemas(Some(&client), None, Some(".unsupported"))
            .await
            .unwrap();
        assert_eq!(view.compatibility, None);
        assert_eq!(view.mode, None);

        // Unset root despite defaultToGlobal: inherit the global values.
        let mut routes = common(".legacy");
        routes.push(route(
            "GET",
            "/config/:.legacy:",
            404,
            r#"{"error_code":40408,"message":"Not configured"}"#,
        ));
        routes.push(route(
            "GET",
            "/mode/:.legacy:",
            404,
            r#"{"error_code":40409,"message":"Not configured"}"#,
        ));
        let mock = serve(routes).await;
        let mut config = RegistryConfig::new(&mock.url);
        config.context = ".legacy".into();
        let client = RegistryClient::new(config).unwrap();
        let view = super::schemas(Some(&client), None, None).await.unwrap();
        assert_eq!(view.compatibility.as_deref(), Some("BACKWARD"));
        assert_eq!(view.mode.as_deref(), Some("READWRITE"));

        // Denied root: no fallback, nothing is claimed.
        let mut routes = common(".private");
        routes.push(route(
            "GET",
            "/config/:.private:",
            403,
            r#"{"error_code":40301,"message":"denied"}"#,
        ));
        routes.push(route(
            "GET",
            "/mode/:.private:",
            403,
            r#"{"error_code":40301,"message":"denied"}"#,
        ));
        let mock = serve(routes).await;
        let mut config = RegistryConfig::new(&mock.url);
        config.context = ".private".into();
        let client = RegistryClient::new(config).unwrap();
        let view = super::schemas(Some(&client), None, None).await.unwrap();
        assert_eq!(view.compatibility, None);
        assert_eq!(view.mode, None);
    }

    #[test]
    fn group_kinds() {
        assert_eq!(super::kind("classic", Some("connect")), "connect");
        assert_eq!(super::kind("classic", Some("consumer")), "classic");
        assert_eq!(super::kind("consumer", None), "consumer");
    }
}
