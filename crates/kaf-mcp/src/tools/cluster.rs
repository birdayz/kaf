//! list_clusters, cluster_info, diagnose.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::{Ctx, Output};
use crate::access::Tier;
use crate::error::ToolError;

#[derive(Debug, Default, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ListClustersArgs {}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ListClustersOutput {
    pub clusters: Vec<ClusterEntry>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ClusterEntry {
    /// Name to pass as `cluster` to other tools.
    pub name: String,
    /// Used when a tool call has no `cluster` argument.
    pub default: bool,
    /// The kaf config's current cluster.
    pub current: bool,
    pub brokers: Vec<String>,
    /// PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL (as configured; empty = inferred).
    pub security_protocol: String,
    pub sasl_mechanism: Option<String>,
    /// confluent, redpanda, msk, eventhubs, ... when configured.
    pub provider: Option<String>,
    /// Effective MCP access tier for this cluster.
    pub access: Tier,
    pub read_only: bool,
    pub schema_registry: bool,
}

impl Output for ListClustersOutput {
    fn summary(&self) -> String {
        let names: Vec<String> = self
            .clusters
            .iter()
            .map(|c| {
                let mut tags = vec![c.access.as_str()];
                if c.default {
                    tags.insert(0, "default");
                }
                format!("{} ({})", c.name, tags.join(", "))
            })
            .collect();
        format!(
            "{} cluster{}: {}",
            self.clusters.len(),
            plural(self.clusters.len()),
            names.join(", ")
        )
    }
}

pub async fn list_clusters(
    ctx: &Ctx,
    _args: ListClustersArgs,
) -> Result<ListClustersOutput, ToolError> {
    let default = ctx.scope.default_cluster().name.clone();
    let clusters = ctx
        .scope
        .clusters()
        .iter()
        .map(|c| {
            let cl = &c.profile.cluster;
            ClusterEntry {
                name: c.name.clone(),
                default: c.name == default,
                current: c.current,
                // Broker addresses are not secret; credentials are never included.
                brokers: cl.brokers.clone(),
                security_protocol: cl.security_protocol.clone(),
                sasl_mechanism: cl.sasl.as_ref().map(|s| {
                    if s.mechanism.is_empty() {
                        "PLAIN".to_string()
                    } else {
                        s.mechanism.to_ascii_uppercase()
                    }
                }),
                provider: cl.provider.clone(),
                access: c.tier,
                read_only: cl.read_only,
                schema_registry: !cl.schema_registry_url.is_empty(),
            }
        })
        .collect();
    Ok(ListClustersOutput { clusters })
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ClusterInfoArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ClusterInfoOutput {
    pub cluster: String,
    pub cluster_id: String,
    pub controller_id: i32,
    pub brokers: Vec<Broker>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Broker {
    pub id: i32,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
    pub is_controller: bool,
    pub is_fenced: bool,
}

impl Output for ClusterInfoOutput {
    fn summary(&self) -> String {
        let fenced = self.brokers.iter().filter(|b| b.is_fenced).count();
        format!(
            "cluster {} (id {}): {} broker{}, controller {}{}",
            self.cluster,
            self.cluster_id,
            self.brokers.len(),
            plural(self.brokers.len()),
            self.controller_id,
            if fenced > 0 {
                format!(", {fenced} fenced")
            } else {
                String::new()
            }
        )
    }
}

pub async fn cluster_info(
    ctx: &Ctx,
    args: ClusterInfoArgs,
) -> Result<ClusterInfoOutput, ToolError> {
    let (c, client) = ctx.client(args.cluster.as_deref(), Tier::Read).await?;
    let info = client
        .describe_cluster()
        .await
        .map_err(|e| ToolError::from_client(e, &c.name))?;
    Ok(ClusterInfoOutput {
        cluster: c.name.clone(),
        cluster_id: info.cluster_id,
        controller_id: info.controller_id,
        brokers: info
            .brokers
            .into_iter()
            .map(|b| Broker {
                id: b.id,
                host: b.host,
                port: b.port,
                rack: b.rack,
                is_controller: b.is_controller,
                is_fenced: b.is_fenced,
            })
            .collect(),
    })
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DiagnoseArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct DiagnoseOutput {
    pub cluster: String,
    /// True when every check passed.
    pub ok: bool,
    pub checks: Vec<Check>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct Check {
    /// dns, tcp, tls, sasl, api_versions, metadata, acl, ...
    pub name: String,
    pub status: CheckStatus,
    pub detail: String,
    pub hint: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum CheckStatus {
    Ok,
    Warn,
    Fail,
    Skipped,
}

impl Output for DiagnoseOutput {
    fn summary(&self) -> String {
        match self
            .checks
            .iter()
            .find(|c| matches!(c.status, CheckStatus::Fail))
        {
            None => format!(
                "cluster {}: all {} checks passed",
                self.cluster,
                self.checks.len()
            ),
            Some(f) => format!("cluster {}: {} failed: {}", self.cluster, f.name, f.detail),
        }
    }
}

pub async fn diagnose(ctx: &Ctx, args: DiagnoseArgs) -> Result<DiagnoseOutput, ToolError> {
    ctx.cluster(args.cluster.as_deref(), Tier::Read)?;
    // Adapter: kaf-core's doctor report (`kaf doctor`), mapped to DiagnoseOutput.
    Err(ToolError::unavailable("diagnose", "kaf doctor"))
}

pub(super) fn plural(n: usize) -> &'static str {
    if n == 1 { "" } else { "s" }
}
