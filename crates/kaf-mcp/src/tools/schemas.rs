//! Schema Registry tools.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use super::cluster::plural;
use super::{Ctx, Output};
use crate::access::Tier;
use crate::error::{ErrorKind, ToolError};
use crate::scope::ScopedCluster;
use crate::util;

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ListSchemasArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    /// Subject filter: a glob with * and ?, or plain text matching any part.
    #[serde(default)]
    pub filter: Option<String>,
    /// Maximum subjects to return (default 200, max 1000).
    #[serde(default)]
    #[schemars(range(min = 1, max = 1000))]
    pub limit: Option<u32>,
    /// next_cursor from a previous call, to get the next page.
    #[serde(default)]
    pub cursor: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct ListSchemasOutput {
    pub cluster: String,
    pub subjects: Vec<SubjectEntry>,
    pub total: usize,
    pub truncated: bool,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct SubjectEntry {
    pub subject: String,
    pub latest_version: i32,
    /// AVRO, PROTOBUF or JSON.
    pub schema_type: String,
    pub id: i32,
}

impl Output for ListSchemasOutput {
    fn summary(&self) -> String {
        format!(
            "{} subject{} in the Schema Registry of {}",
            self.total,
            plural(self.total),
            self.cluster
        )
    }
}

fn registry(c: &ScopedCluster) -> Result<(), ToolError> {
    if c.profile.cluster.schema_registry_url.is_empty() {
        return Err(ToolError::new(
            ErrorKind::NotFound,
            format!("cluster {} has no Schema Registry configured", c.name),
        )
        .hint("the user can set schema-registry-url for this cluster in the kaf config"));
    }
    Ok(())
}

pub async fn list_schemas(
    ctx: &Ctx,
    args: ListSchemasArgs,
) -> Result<ListSchemasOutput, ToolError> {
    let _limit = util::limit(args.limit, 200, 1000);
    registry(ctx.cluster(args.cluster.as_deref(), Tier::Read)?)?;
    // Adapter: kaf-codec registry client: list subjects with latest version.
    Err(ToolError::unavailable("list_schemas", "kaf schemas"))
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GetSchemaArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    pub subject: String,
    /// Version number or "latest" (default).
    #[serde(default)]
    pub version: Option<String>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct GetSchemaOutput {
    pub cluster: String,
    pub subject: String,
    pub version: i32,
    pub id: i32,
    pub schema_type: String,
    /// The schema text (Avro JSON, .proto source or JSON Schema).
    pub schema: String,
    pub references: Vec<SchemaReference>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct SchemaReference {
    pub name: String,
    pub subject: String,
    pub version: i32,
}

impl Output for GetSchemaOutput {
    fn summary(&self) -> String {
        format!(
            "{} version {} ({}, id {})",
            self.subject, self.version, self.schema_type, self.id
        )
    }
}

pub async fn get_schema(ctx: &Ctx, args: GetSchemaArgs) -> Result<GetSchemaOutput, ToolError> {
    if let Some(v) = args.version.as_deref()
        && v != "latest"
        && v.parse::<u32>().is_err()
    {
        return Err(ToolError::invalid(format!("invalid version {v:?}"))
            .hint("use a version number or \"latest\""));
    }
    registry(ctx.cluster(args.cluster.as_deref(), Tier::Read)?)?;
    // Adapter: kaf-codec registry client: get subject version.
    Err(ToolError::unavailable("get_schema", "kaf schema describe"))
}
