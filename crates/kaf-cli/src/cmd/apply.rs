//! `kaf apply -f` and `kaf delete -f` (RFC 0011, issue #6): declarative
//! YAML/JSON manifests for topics, ACLs and consumer groups.
//!
//! Apply is create-or-update: a missing topic is created, an existing one
//! gains partitions (only ever more) and the configs the manifest names;
//! a missing ACL binding is created; a consumer group's offsets are
//! committed when they differ. Delete removes what the manifest names.
//! Records (`produce`/`consume`) stay separate, as the issue asks them to.

use std::io::{IsTerminal, Read};
use std::path::PathBuf;

use anyhow::Context;
use clap::Args;
use kaf_core::client::{
    AclBinding, AclFilter, Client, ConfigChange, ConfigSource, Error as ClientError, NewTopicSpec,
    OffsetTarget,
};
use kaf_core::manifest::{GroupManifest, Manifest, TopicManifest, parse_manifests};
use serde::Serialize;

use super::topic::{ensure_writable, hint};
use crate::Ctx;
use crate::confirm::confirm;
use crate::output::{Cell, Column, Table};

#[derive(Args)]
pub struct ApplyArgs {
    /// Manifest file (YAML or JSON); repeatable, `-` reads stdin
    #[arg(short = 'f', long = "filename", required = true, value_name = "FILE")]
    files: Vec<PathBuf>,
    /// Validate and show what would change, without changing anything
    #[arg(long)]
    dry_run: bool,
}

#[derive(Args)]
pub struct DeleteArgs {
    /// Manifest file (YAML or JSON); repeatable, `-` reads stdin
    #[arg(short = 'f', long = "filename", required = true, value_name = "FILE")]
    files: Vec<PathBuf>,
    /// Show what would be deleted, delete nothing
    #[arg(long)]
    dry_run: bool,
}

#[derive(Serialize)]
struct ResultRow {
    kind: String,
    name: String,
    /// created | configured | unchanged | deleted | absent, with a
    /// "would " prefix on dry runs.
    action: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    partitions: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    replication_factor: Option<i32>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    configs: Vec<ConfigKv>,
    #[serde(skip_serializing_if = "Vec::is_empty", default)]
    offsets: Vec<OffsetRow>,
    #[serde(flatten)]
    acl: Option<AclBinding>,
    dry_run: bool,
}

#[derive(Serialize)]
struct ConfigKv {
    name: String,
    value: String,
}

#[derive(Serialize)]
struct OffsetRow {
    topic: String,
    partition: i32,
    offset: i64,
}

fn notice(msg: impl AsRef<str>) {
    if std::io::stderr().is_terminal() {
        eprintln!("{}", msg.as_ref());
    }
}

fn read_manifests(files: &[PathBuf]) -> anyhow::Result<Vec<Manifest>> {
    let mut out = Vec::new();
    for file in files {
        let (label, text) = if file.as_os_str() == "-" {
            let mut text = String::new();
            std::io::stdin()
                .read_to_string(&mut text)
                .context("cannot read manifests from stdin")?;
            ("<stdin>".to_string(), text)
        } else {
            let text = std::fs::read_to_string(file)
                .with_context(|| format!("cannot read manifest file {}", file.display()))?;
            (file.display().to_string(), text)
        };
        let parsed = parse_manifests(&text).map_err(|e| anyhow::anyhow!("{label}: {e}"))?;
        out.extend(parsed);
    }
    Ok(out)
}

fn result_table(rows: &[ResultRow]) -> Table {
    let mut t = Table::new(vec![
        Column::left("KIND"),
        Column::left("NAME"),
        Column::left("ACTION"),
        Column::right("PARTITIONS"),
        Column::right("REPLICATION"),
    ]);
    for r in rows {
        let num = |v: Option<i32>| match v {
            Some(n) => Cell::int(n.into()),
            None => Cell::text("-"),
        };
        t.row(vec![
            Cell::text(r.kind.clone()),
            Cell::text(r.name.clone()),
            Cell::text(r.action.clone()),
            num(r.partitions),
            num(r.replication_factor),
        ]);
    }
    t
}

fn emit_results(ctx: &Ctx, rows: &[ResultRow]) -> anyhow::Result<()> {
    let t = result_table(rows);
    ctx.out.list(rows, t, |r| {
        format!("{}/{}", r.kind.to_ascii_lowercase(), r.name)
    })?;
    Ok(())
}

pub async fn apply(ctx: &Ctx, args: ApplyArgs) -> anyhow::Result<()> {
    let manifests = read_manifests(&args.files)?;
    if !args.dry_run {
        ensure_writable(ctx)?;
    }
    let client = ctx.connect().await?;
    let mut rows: Vec<ResultRow> = Vec::new();
    for manifest in &manifests {
        match apply_one(ctx, &client, manifest, args.dry_run).await {
            Ok(row) => {
                notice(format!("{} {}", row.action, manifest.name_ref()));
                rows.push(row);
            }
            Err(e) => {
                if !rows.is_empty() {
                    // Automation gets the partial result; the exit code
                    // still reports the failure.
                    let _ = emit_results(ctx, &rows);
                }
                return Err(e);
            }
        }
    }
    emit_results(ctx, &rows)
}

pub async fn delete(ctx: &Ctx, args: DeleteArgs) -> anyhow::Result<()> {
    let manifests = read_manifests(&args.files)?;
    if !args.dry_run {
        ensure_writable(ctx)?;
    }
    if !args.dry_run {
        let listing = manifests
            .iter()
            .map(|m| m.name_ref())
            .collect::<Vec<_>>()
            .join("\n  ");
        if !confirm(&format!("Delete these objects?\n  {listing}\n"), ctx.yes)? {
            anyhow::bail!("aborted; nothing deleted");
        }
    }
    let client = ctx.connect().await?;
    let mut rows: Vec<ResultRow> = Vec::new();
    for manifest in &manifests {
        match delete_one(&client, manifest, args.dry_run).await {
            Ok(row) => {
                notice(format!("{} {}", row.action, manifest.name_ref()));
                rows.push(row);
            }
            Err(e) => {
                if !rows.is_empty() {
                    let _ = emit_results(ctx, &rows);
                }
                return Err(e);
            }
        }
    }
    emit_results(ctx, &rows)
}

async fn apply_one(
    ctx: &Ctx,
    client: &Client,
    manifest: &Manifest,
    dry_run: bool,
) -> anyhow::Result<ResultRow> {
    match manifest {
        Manifest::Topic(t) => apply_topic(client, t, dry_run).await,
        Manifest::Acl(b) => apply_acl(client, b, dry_run).await,
        Manifest::ConsumerGroup(g) => apply_group(ctx, client, g, dry_run).await,
    }
}

async fn apply_topic(
    client: &Client,
    t: &TopicManifest,
    dry_run: bool,
) -> anyhow::Result<ResultRow> {
    let existing = client
        .list_topics(true)
        .await?
        .into_iter()
        .find(|x| x.name == t.name);
    let Some(existing) = existing else {
        let spec = NewTopicSpec {
            name: t.name.clone(),
            partitions: t.partitions.unwrap_or(-1),
            replication_factor: t.replication_factor.unwrap_or(-1),
            configs: t.configs.clone(),
        };
        client
            .create_topic_and_wait(&spec, dry_run)
            .await
            .map_err(hint)?;
        let (partitions, replication_factor) = if dry_run {
            (t.partitions, t.replication_factor.map(i32::from))
        } else {
            effective_counts(client, &t.name)
                .await
                .unwrap_or((t.partitions, t.replication_factor.map(i32::from)))
        };
        return Ok(ResultRow {
            kind: "Topic".into(),
            name: t.name.clone(),
            action: action_word(dry_run, "create", "created"),
            partitions,
            replication_factor,
            configs: config_rows(&t.configs),
            offsets: Vec::new(),
            acl: None,
            dry_run,
        });
    };

    let current_partitions = existing.partitions;
    let current_rf = existing.replication_factor;
    if let Some(rf) = t.replication_factor
        && i32::from(rf) != current_rf
    {
        anyhow::bail!(
            "topic {} has replication factor {current_rf}, manifest wants {rf}; \
             apply does not change replication (existing partitions keep their replicas). \
             Use `kaf topic update {}` to reassign replicas",
            t.name,
            t.name
        );
    }
    if let Some(p) = t.partitions
        && p < current_partitions
    {
        anyhow::bail!(
            "topic {} has {current_partitions} partitions, manifest wants {p}; \
             partition counts can only grow",
            t.name
        );
    }
    let grow_to = t.partitions.filter(|p| *p > current_partitions);
    // Configs the manifest names whose topic override differs (or is
    // unreadable, in which case we set them all, as topic set-config does).
    let current_configs = client.topic_configs(&t.name).await.ok();
    let changes: Vec<ConfigChange> = t
        .configs
        .iter()
        .filter(|(name, value)| match &current_configs {
            Some(list) => !list.iter().any(|c| {
                &c.name == name
                    && c.source == ConfigSource::Topic
                    && c.value.as_ref() == Some(value)
            }),
            None => true,
        })
        .map(|(name, value)| ConfigChange::Set {
            name: name.clone(),
            value: value.clone(),
        })
        .collect();

    let changed = grow_to.is_some() || !changes.is_empty();
    if let Some(total) = grow_to {
        client
            .create_partitions(&t.name, total, None, dry_run)
            .await
            .map_err(hint)?;
    }
    if !changes.is_empty() {
        client
            .alter_topic_configs_and_wait(&t.name, &changes, dry_run)
            .await
            .map_err(hint)?;
    }
    let action = if changed {
        action_word(dry_run, "configure", "configured")
    } else {
        "unchanged".into()
    };
    Ok(ResultRow {
        kind: "Topic".into(),
        name: t.name.clone(),
        action,
        partitions: Some(t.partitions.unwrap_or(current_partitions)),
        replication_factor: Some(t.replication_factor.map_or(current_rf, i32::from)),
        configs: config_rows(&t.configs),
        offsets: Vec::new(),
        acl: None,
        dry_run,
    })
}

/// `create` on a dry run, `created` applied.
fn action_word(dry_run: bool, doing: &str, done: &str) -> String {
    if dry_run {
        format!("would {doing}")
    } else {
        done.to_string()
    }
}

async fn effective_counts(
    client: &Client,
    topic: &str,
) -> anyhow::Result<(Option<i32>, Option<i32>)> {
    let parts = client.describe_partitions(topic).await?;
    let rf = parts.iter().map(|p| p.replicas.len()).max();
    Ok((Some(parts.len() as i32), rf.map(|n| n as i32)))
}

fn config_rows(configs: &[(String, String)]) -> Vec<ConfigKv> {
    configs
        .iter()
        .map(|(name, value)| ConfigKv {
            name: name.clone(),
            value: value.clone(),
        })
        .collect()
}

async fn apply_acl(
    client: &Client,
    binding: &AclBinding,
    dry_run: bool,
) -> anyhow::Result<ResultRow> {
    let existing = client.describe_acls(&AclFilter::all()).await?;
    let missing = !existing.contains(binding);
    let action = if !missing {
        "unchanged"
    } else if dry_run {
        "would create"
    } else {
        "created"
    };
    if missing && !dry_run {
        let outcomes = client.create_acls(std::slice::from_ref(binding)).await?;
        if let Some(outcome) = outcomes.into_iter().next()
            && let Some(e) = outcome.error
        {
            anyhow::bail!("cannot create ACL {}: {e}", binding.describe());
        }
    }
    Ok(ResultRow {
        kind: "Acl".into(),
        name: binding.describe(),
        action: action.into(),
        partitions: None,
        replication_factor: None,
        configs: Vec::new(),
        offsets: Vec::new(),
        acl: Some(binding.clone()),
        dry_run,
    })
}

async fn apply_group(
    ctx: &Ctx,
    client: &Client,
    g: &GroupManifest,
    dry_run: bool,
) -> anyhow::Result<ResultRow> {
    if g.offsets.is_empty() {
        return match client.describe_group(&g.name).await {
            Ok(_) => Ok(group_row(g, "unchanged", dry_run)),
            Err(ClientError::GroupNotFound(_)) => Err(anyhow::anyhow!(
                "consumer group {} does not exist and the manifest commits no offsets; \
                 Kafka creates groups when a consumer joins (or when offsets are committed). \
                 Add spec.offsets to create it, or start a consumer with `kaf consume -g {}`",
                g.name,
                g.name
            )),
            Err(e) => Err(e.into()),
        };
    }
    let targets: Vec<(String, i32, OffsetTarget)> = g
        .offsets
        .iter()
        .map(|o| (o.topic.clone(), o.partition, OffsetTarget::Exact(o.offset)))
        .collect();
    // plan_offset_commit rejects groups with members (audit G1).
    let plan = client
        .plan_offset_commit(&g.name, &targets)
        .await
        .map_err(|e| anyhow::anyhow!("group {}: {e}", g.name))?;
    let changed = plan.offsets.iter().any(|o| o.current != Some(o.new));
    if !changed {
        return Ok(group_row(g, "unchanged", dry_run));
    }
    if dry_run {
        return Ok(group_row(g, "would configure", dry_run));
    }
    if !confirm(
        &format!(
            "Commit {} offset{} for group {}?",
            plan.offsets
                .iter()
                .filter(|o| o.current != Some(o.new))
                .count(),
            if plan.offsets.len() == 1 { "" } else { "s" },
            g.name
        ),
        ctx.yes,
    )? {
        anyhow::bail!("aborted; group {} offsets unchanged", g.name);
    }
    let outcomes = client.apply_offset_commit(&plan).await?;
    let failed: Vec<String> = outcomes
        .iter()
        .filter_map(|o| {
            o.error
                .as_ref()
                .map(|e| format!("{}/{}: {e}", o.topic, o.partition))
        })
        .collect();
    if !failed.is_empty() {
        anyhow::bail!(
            "{} of {} offsets of group {} not committed:\n  {}",
            failed.len(),
            outcomes.len(),
            g.name,
            failed.join("\n  ")
        );
    }
    Ok(group_row(g, "configured", dry_run))
}

fn group_row(g: &GroupManifest, action: &str, dry_run: bool) -> ResultRow {
    ResultRow {
        kind: "ConsumerGroup".into(),
        name: g.name.clone(),
        action: action.into(),
        partitions: None,
        replication_factor: None,
        configs: Vec::new(),
        offsets: g
            .offsets
            .iter()
            .map(|o| OffsetRow {
                topic: o.topic.clone(),
                partition: o.partition,
                offset: o.offset,
            })
            .collect(),
        acl: None,
        dry_run,
    }
}

async fn delete_one(
    client: &Client,
    manifest: &Manifest,
    dry_run: bool,
) -> anyhow::Result<ResultRow> {
    match manifest {
        Manifest::Topic(t) => delete_topic(client, t, dry_run).await,
        Manifest::Acl(b) => delete_acl(client, b, dry_run).await,
        Manifest::ConsumerGroup(g) => delete_group(client, g, dry_run).await,
    }
}

async fn delete_topic(
    client: &Client,
    t: &TopicManifest,
    dry_run: bool,
) -> anyhow::Result<ResultRow> {
    let exists = client
        .list_topics(true)
        .await?
        .iter()
        .any(|x| x.name == t.name);
    if !exists {
        return Ok(ResultRow {
            kind: "Topic".into(),
            name: t.name.clone(),
            action: "absent".into(),
            partitions: t.partitions,
            replication_factor: t.replication_factor.map(i32::from),
            configs: Vec::new(),
            offsets: Vec::new(),
            acl: None,
            dry_run,
        });
    }
    if !dry_run {
        let results = client.delete_topics(std::slice::from_ref(&t.name)).await?;
        for (name, r) in &results {
            r.as_ref()
                .map_err(|e| anyhow::anyhow!("cannot delete topic {name}: {e}"))?;
        }
    }
    Ok(ResultRow {
        kind: "Topic".into(),
        name: t.name.clone(),
        action: action_word(dry_run, "delete", "deleted"),
        partitions: t.partitions,
        replication_factor: t.replication_factor.map(i32::from),
        configs: Vec::new(),
        offsets: Vec::new(),
        acl: None,
        dry_run,
    })
}

async fn delete_acl(
    client: &Client,
    binding: &AclBinding,
    dry_run: bool,
) -> anyhow::Result<ResultRow> {
    let existing = client.describe_acls(&AclFilter::all()).await?;
    if !existing.contains(binding) {
        return Ok(acl_row(binding, "absent", dry_run));
    }
    if !dry_run {
        let mut outcomes = client.delete_acls(std::slice::from_ref(binding)).await?;
        let outcome = outcomes.remove(0);
        if let Some(e) = outcome.error {
            anyhow::bail!("cannot delete ACL {}: {e}", binding.describe());
        }
        if outcome.deleted.is_empty() {
            anyhow::bail!(
                "ACL {} was listed but the broker deleted nothing",
                binding.describe()
            );
        }
    }
    Ok(acl_row(
        binding,
        &action_word(dry_run, "delete", "deleted"),
        dry_run,
    ))
}

fn acl_row(binding: &AclBinding, action: &str, dry_run: bool) -> ResultRow {
    ResultRow {
        kind: "Acl".into(),
        name: binding.describe(),
        action: action.into(),
        partitions: None,
        replication_factor: None,
        configs: Vec::new(),
        offsets: Vec::new(),
        acl: Some(binding.clone()),
        dry_run,
    }
}

async fn delete_group(
    client: &Client,
    g: &GroupManifest,
    dry_run: bool,
) -> anyhow::Result<ResultRow> {
    let desc = match client.describe_group(&g.name).await {
        Ok(d) => d,
        Err(ClientError::GroupNotFound(_)) => {
            return Ok(group_row(g, "absent", dry_run));
        }
        Err(e) => return Err(e.into()),
    };
    if !desc.is_empty() {
        anyhow::bail!(
            "group {} has {} active member{} (state {}); Kafka only deletes empty groups. \
             Stop its consumers first",
            g.name,
            desc.members.len(),
            if desc.members.len() == 1 { "" } else { "s" },
            desc.state
        );
    }
    if !dry_run {
        client.delete_group(&g.name).await?;
    }
    Ok(group_row(
        g,
        &action_word(dry_run, "delete", "deleted"),
        dry_run,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifests_from_a_file_and_stdin_shape() {
        // File reading is exercised end-to-end by the CLI tests; here the
        // missing-file error must name the path (and never connect).
        let e = read_manifests(&[PathBuf::from("/nonexistent/kaf-manifest.yaml")])
            .unwrap_err()
            .to_string();
        assert!(e.contains("/nonexistent/kaf-manifest.yaml"), "{e}");
        assert!(e.contains("cannot read"), "{e}");
    }

    #[test]
    fn result_table_and_actions() {
        let rows = vec![ResultRow {
            kind: "Topic".into(),
            name: "orders".into(),
            action: "created".into(),
            partitions: Some(3),
            replication_factor: Some(1),
            configs: Vec::new(),
            offsets: Vec::new(),
            acl: None,
            dry_run: false,
        }];
        let t = result_table(&rows);
        assert_eq!(t.rows[0][0].exact, "Topic");
        assert_eq!(t.rows[0][2].exact, "created");
    }
}
