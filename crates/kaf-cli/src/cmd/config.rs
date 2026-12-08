use clap::{Args, Subcommand};
use kaf_core::config::{Cluster, Credentials};
use serde::Serialize;

use crate::Ctx;
use crate::output::{Cell, Column, Style, Table};

#[derive(Subcommand)]
pub enum ConfigCmd {
    /// List clusters in the config
    #[command(visible_alias = "ls")]
    GetClusters,
    /// Print the current cluster
    CurrentContext,
    /// Set the current cluster
    UseCluster { name: String },
    /// Add a cluster
    AddCluster(AddCluster),
    /// Remove a cluster
    RemoveCluster { name: String },
    /// Print the config with secrets redacted
    View,
}

#[derive(Args)]
pub struct AddCluster {
    name: String,
    /// Ignored; broker versions are negotiated (kaf 0.2 compatibility)
    #[arg(long, hide = true)]
    broker_version: Option<String>,
    /// Schema Registry URL
    #[arg(long)]
    schema_registry: Option<String>,
    /// Make it the current cluster
    #[arg(long)]
    use_it: bool,
}

#[derive(Serialize)]
struct ClusterRow {
    name: String,
    current: bool,
    brokers: Vec<String>,
    security_protocol: String,
    sasl_mechanism: Option<String>,
    provider: Option<String>,
}

pub fn run(ctx: &mut Ctx, cmd: ConfigCmd) -> anyhow::Result<()> {
    match cmd {
        ConfigCmd::GetClusters => get_clusters(ctx),
        ConfigCmd::CurrentContext => {
            if ctx.config.current_cluster.is_empty() {
                anyhow::bail!("no current cluster set; run `kaf config use-cluster NAME`");
            }
            println!("{}", ctx.config.current_cluster);
            Ok(())
        }
        ConfigCmd::UseCluster { name } => {
            ctx.config.use_cluster(&name)?;
            ctx.config.save(&ctx.config_path)?;
            eprintln!("Switched to cluster {name:?}.");
            Ok(())
        }
        ConfigCmd::AddCluster(a) => {
            let brokers =
                ctx.overrides.brokers.clone().ok_or_else(|| {
                    anyhow::anyhow!("--brokers is required, e.g. -b localhost:9092")
                })?;
            ctx.config.add_cluster(Cluster {
                name: a.name.clone(),
                brokers,
                schema_registry_url: a.schema_registry.unwrap_or_default(),
                ..Default::default()
            })?;
            if a.use_it || ctx.config.current_cluster.is_empty() {
                ctx.config.use_cluster(&a.name)?;
            }
            ctx.config.save(&ctx.config_path)?;
            eprintln!("Added cluster {:?}.", a.name);
            Ok(())
        }
        ConfigCmd::RemoveCluster { name } => {
            ctx.config.remove_cluster(&name)?;
            ctx.config.save(&ctx.config_path)?;
            eprintln!("Removed cluster {name:?}.");
            Ok(())
        }
        ConfigCmd::View => {
            let mut c = ctx.config.clone();
            for cl in &mut c.clusters {
                if let Some(s) = &mut cl.sasl {
                    for v in [&mut s.password, &mut s.client_secret, &mut s.token] {
                        redact(v);
                    }
                }
                if let Some(Credentials { password, .. }) = &mut cl.schema_registry_credentials {
                    redact(password);
                }
            }
            print!("{}", serde_yaml_ng::to_string(&c)?);
            Ok(())
        }
    }
}

/// Inline secrets are hidden; references (env:, cmd:, ...) are shown as-is.
fn redact(v: &mut String) {
    let is_ref = ["env:", "cmd:", "keyring:", "k8s-secret:"]
        .iter()
        .any(|p| v.starts_with(p));
    if !v.is_empty() && !is_ref {
        *v = "REDACTED".into();
    }
}

fn get_clusters(ctx: &Ctx) -> anyhow::Result<()> {
    let rows: Vec<ClusterRow> = ctx
        .config
        .clusters
        .iter()
        .map(|c| ClusterRow {
            name: c.name.clone(),
            current: c.name == ctx.config.current_cluster,
            brokers: c.brokers.clone(),
            security_protocol: if c.security_protocol.is_empty() {
                "-".into()
            } else {
                c.security_protocol.clone()
            },
            sasl_mechanism: c.sasl.as_ref().map(|s| {
                if s.mechanism.is_empty() {
                    "PLAIN".into()
                } else {
                    s.mechanism.clone()
                }
            }),
            provider: c.provider.clone(),
        })
        .collect();
    let mut t = Table::new(vec![
        Column::left("CURRENT"),
        Column::left("NAME"),
        Column::left("BROKERS").priority(2),
        Column::left("AUTH").priority(1),
    ]);
    for r in &rows {
        let style = if r.current {
            Style::Accent
        } else {
            Style::Normal
        };
        t.row(vec![
            Cell::text(if r.current { "*" } else { "" }).style(style),
            Cell::text(r.name.clone()).style(style),
            Cell::text(r.brokers.join(",")),
            Cell::text(match &r.sasl_mechanism {
                Some(m) => format!("{} {m}", r.security_protocol),
                None => r.security_protocol.clone(),
            }),
        ]);
    }
    ctx.out.list(&rows, t, |r| r.name.clone())?;
    Ok(())
}
