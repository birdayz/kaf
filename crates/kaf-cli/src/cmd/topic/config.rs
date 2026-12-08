//! `kaf topic add-config | rm-config | set-config`: IncrementalAlterConfigs
//! SET/DELETE, so configs that are not named stay untouched (audit T1, T2, T3).

use clap::Args;
use kaf_core::client::{Client, ConfigChange, ConfigSource, Error as ClientError, TopicConfig};
use kaf_core::topics::{delete_changes, parse_config_names, parse_set_config_args, set_changes};
use serde::Serialize;

use super::{emit, ensure_writable, hint, notice};
use crate::Ctx;

#[derive(Args)]
pub struct AddConfigArgs {
    topic: String,
    /// Config name, e.g. retention.ms
    key: String,
    /// Value, taken verbatim (may contain `,` and `=`)
    value: String,
    /// Let the broker validate the change without applying it
    #[arg(long)]
    dry_run: bool,
}

#[derive(Args)]
pub struct RmConfigArgs {
    topic: String,
    /// Config names, comma-separated and/or as several arguments
    #[arg(required = true, value_name = "NAME[,NAME...]")]
    names: Vec<String>,
    /// Let the broker validate the change without applying it
    #[arg(long)]
    dry_run: bool,
}

/// Each argument is split on its first `=`. In the kaf 0.2 form
/// `k1=v1,k2=v2` a comma starts a new pair only when it is followed by
/// `name=`; otherwise it is part of the value, so
/// `cleanup.policy=compact,delete` sets one config. Use `add-config` for a
/// value that contains `,name=`.
#[derive(Args)]
pub struct SetConfigArgs {
    topic: String,
    /// KEY=VALUE pairs: k=v[,k=v] and/or several arguments
    #[arg(required = true, value_name = "KEY=VALUE")]
    configs: Vec<String>,
    /// Let the broker validate the change without applying it
    #[arg(long)]
    dry_run: bool,
}

pub async fn add(ctx: &Ctx, a: AddConfigArgs) -> anyhow::Result<()> {
    let pair = kaf_core::topics::parse_config_pair(&format!("{}={}", a.key, a.value))?;
    apply(ctx, &a.topic, set_changes(vec![pair]), a.dry_run).await
}

pub async fn rm(ctx: &Ctx, a: RmConfigArgs) -> anyhow::Result<()> {
    let names = parse_config_names(&a.names)?;
    apply(ctx, &a.topic, delete_changes(names), a.dry_run).await
}

pub async fn set(ctx: &Ctx, a: SetConfigArgs) -> anyhow::Result<()> {
    let pairs = parse_set_config_args(&a.configs)?;
    apply(ctx, &a.topic, set_changes(pairs), a.dry_run).await
}

#[derive(Serialize)]
struct Applied {
    topic: String,
    dry_run: bool,
    changes: Vec<ChangeRow>,
}

#[derive(Serialize)]
struct ChangeRow {
    #[serde(flatten)]
    change: ConfigChange,
    /// Effective value and source before the change (`None` if unknown).
    before: Option<ConfigState>,
    /// Effective value and source after the change (`None` on dry runs).
    after: Option<ConfigState>,
}

#[derive(Serialize)]
struct ConfigState {
    value: Option<String>,
    source: ConfigSource,
    is_sensitive: bool,
}

impl ConfigState {
    fn of(c: &TopicConfig) -> Self {
        Self {
            value: c.value.clone(),
            source: c.source,
            is_sensitive: c.is_sensitive,
        }
    }

    fn show(&self) -> String {
        let v = if self.is_sensitive {
            "(sensitive)".to_string()
        } else {
            self.value.clone().unwrap_or_else(|| "(null)".into())
        };
        format!("{v} ({})", self.source.as_str())
    }
}

async fn apply(
    ctx: &Ctx,
    topic: &str,
    changes: Vec<ConfigChange>,
    dry_run: bool,
) -> anyhow::Result<()> {
    if !dry_run {
        ensure_writable(ctx)?;
    }
    let client = ctx.connect().await?;
    // Reading configs first also gives a clear "topic not found"; without
    // DescribeConfigs permission the change still goes ahead.
    let before = current(&client, topic).await?;
    if let Some(before) = &before {
        for c in &changes {
            if let ConfigChange::Delete { name } = c {
                match before.iter().find(|b| &b.name == name) {
                    Some(b) if b.source == ConfigSource::Topic => {}
                    Some(b) => eprintln!(
                        "warning: {name} is not set on topic {topic} (value from {}); nothing to remove",
                        b.source.as_str()
                    ),
                    None => eprintln!("warning: {name} is not a known config of topic {topic}"),
                }
            }
        }
    }
    client
        .alter_topic_configs(topic, &changes, dry_run)
        .await
        .map_err(hint)?;
    let after = if dry_run {
        None
    } else {
        settled(&client, topic, &changes).await?
    };

    let find = |list: &Option<Vec<TopicConfig>>, name: &str| {
        list.as_ref()
            .and_then(|l| l.iter().find(|c| c.name == name))
            .map(ConfigState::of)
    };
    let rows: Vec<ChangeRow> = changes
        .into_iter()
        .map(|change| ChangeRow {
            before: find(&before, change.name()),
            after: find(&after, change.name()),
            change,
        })
        .collect();

    let verb = if dry_run {
        "Dry run: would update"
    } else {
        "Updated"
    };
    notice(format!("{verb} topic {topic}:"));
    for r in &rows {
        let what = match &r.change {
            ConfigChange::Set { name, value } => format!("set {name}={value}"),
            ConfigChange::Delete { name } => format!("remove {name}"),
        };
        let transition = match (&r.before, &r.after) {
            (Some(b), Some(a)) => format!("  {} → {}", b.show(), a.show()),
            (Some(b), None) => format!("  was {}", b.show()),
            _ => String::new(),
        };
        notice(format!("  {what}{transition}"));
    }
    emit(
        ctx,
        &Applied {
            topic: topic.to_string(),
            dry_run,
            changes: rows,
        },
    )?;
    Ok(())
}

/// Configs after a change. Brokers apply config changes asynchronously
/// (KRaft metadata log), so poll briefly until the change is visible.
async fn settled(
    client: &Client,
    topic: &str,
    changes: &[ConfigChange],
) -> anyhow::Result<Option<Vec<TopicConfig>>> {
    let visible = |configs: &[TopicConfig]| {
        changes.iter().all(|c| {
            let e = configs.iter().find(|e| e.name == c.name());
            match c {
                ConfigChange::Set { value, .. } => e.is_some_and(|e| {
                    e.source == ConfigSource::Topic
                        && (e.is_sensitive || e.value.as_ref() == Some(value))
                }),
                ConfigChange::Delete { .. } => e.is_none_or(|e| e.source != ConfigSource::Topic),
            }
        })
    };
    let mut last = None;
    for _ in 0..20 {
        last = current(client, topic).await?;
        match &last {
            Some(c) if !visible(c) => {
                tokio::time::sleep(std::time::Duration::from_millis(100)).await
            }
            _ => break,
        }
    }
    Ok(last)
}

/// The topic's configs, or `None` when they cannot be read for a reason other
/// than the topic not existing (e.g. missing DescribeConfigs ACL).
async fn current(client: &Client, topic: &str) -> anyhow::Result<Option<Vec<TopicConfig>>> {
    match client.topic_configs(topic).await {
        Ok(c) => Ok(Some(c)),
        Err(e @ ClientError::TopicNotFound(_)) => Err(hint(e)),
        Err(ClientError::Broker { code: 3, .. }) => {
            Err(hint(ClientError::TopicNotFound(topic.to_string())))
        }
        Err(_) => Ok(None),
    }
}
