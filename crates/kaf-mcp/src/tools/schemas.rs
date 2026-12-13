//! Schema Registry tools (RFC 0005 "Front ends").

use std::collections::BTreeSet;

use futures::stream::{self, StreamExt};
use kaf_core::codec::SchemaType;
use kaf_core::codec::registry::{
    DeleteDisposition, DeleteError, NewSchema, Reference, RegistryClient, RegistryError,
};
use kaf_core::codec::{Subject, Version};
use kaf_core::schema_registry::{display_metadata, display_rules};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::cluster::plural;
use super::{Ctx, Output, yes};
use crate::access::Tier;
use crate::error::{ErrorKind, ToolError};
use crate::util;

/// Concurrent registry requests per call.
const CONCURRENCY: usize = 8;

/// Schema format.
#[derive(Debug, Clone, Copy, Default, Deserialize, JsonSchema)]
#[serde(rename_all = "lowercase")]
pub enum SchemaKind {
    #[default]
    Avro,
    Protobuf,
    Json,
}

impl From<SchemaKind> for SchemaType {
    fn from(k: SchemaKind) -> Self {
        match k {
            SchemaKind::Avro => Self::Avro,
            SchemaKind::Protobuf => Self::Protobuf,
            SchemaKind::Json => Self::Json,
        }
    }
}

/// A reference from a schema to another subject version (imports, named types).
#[derive(Debug, Clone, Deserialize, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SchemaReference {
    /// Import name: Protobuf file name, Avro full name or JSON Schema URL.
    pub name: String,
    pub subject: String,
    pub version: i32,
}

fn new_schema(
    owner: &Subject,
    kind: SchemaKind,
    text: String,
    refs: Vec<SchemaReference>,
) -> Result<NewSchema, ToolError> {
    // Same spelling rule as the top-level subject: no surrounding whitespace.
    if refs.iter().any(|r| r.subject.trim() != r.subject) {
        return Err(ToolError::invalid(
            "ambiguous subject: remove surrounding whitespace from reference subjects",
        ));
    }
    let schema = NewSchema {
        schema_type: kind.into(),
        schema: text,
        references: refs
            .into_iter()
            .map(|r| Reference {
                name: r.name,
                subject: r.subject,
                version: r.version,
            })
            .collect(),
        ..Default::default()
    };
    // Invalid references must fail before any settings I/O.
    schema
        .validate_subjects(owner)
        .map_err(ToolError::invalid)?;
    Ok(schema)
}

fn subject(reg: &RegistryClient, s: &str) -> Result<Subject, ToolError> {
    if s.trim().is_empty() {
        return Err(ToolError::invalid("subject must not be empty"));
    }
    if s.trim() != s {
        return Err(ToolError::invalid(
            "ambiguous subject: remove surrounding whitespace",
        ));
    }
    Subject::parse_checked(s, Some(reg.context())).map_err(ToolError::invalid)
}

/// How a subject is shown at the MCP boundary. When the cluster's configured
/// context is not the default one, bare names mean "in the configured context"
/// on input, so default-context subjects are written `:.:name` to round-trip.
fn shown(s: &Subject, configured: &str) -> String {
    use kaf_core::codec::subject::{DEFAULT_CONTEXT, normalize_context};
    if s.is_default_context() && normalize_context(configured) != DEFAULT_CONTEXT {
        format!(":.:{}", s.name)
    } else {
        s.qualified()
    }
}

/// [`shown`] for a name the registry returned from `context`.
pub(crate) fn shown_name(name: &str, context: &str, configured: &str) -> String {
    // An ambiguous spelling (e.g. a nested default qualifier) is kept as the
    // registry sent it rather than normalized into another subject.
    Subject::parse_checked(name, Some(context))
        .map(|s| shown(&s, configured))
        .unwrap_or_else(|_| name.to_string())
}

/// A reference returned by the registry: relative to the owning schema's
/// context, so it is shown with that context's spelling. An explicit default
/// qualifier (`:.:dep`) is kept whenever the owner or the configured context
/// is named: a bare `dep` would be resolved relative to that context.
fn shown_reference(r: Reference, owner_context: &str, configured: &str) -> SchemaReference {
    use kaf_core::codec::subject::{DEFAULT_CONTEXT, normalize_context};
    let named = |c: &str| normalize_context(c) != DEFAULT_CONTEXT;
    let explicit_default = r.subject.starts_with(":.:")
        && Subject::parse_checked(&r.subject, Some(owner_context))
            .is_ok_and(|s| s.is_default_context());
    let subject = if explicit_default && (named(owner_context) || named(configured)) {
        r.subject.clone()
    } else {
        shown_name(&r.subject, owner_context, configured)
    };
    SchemaReference {
        subject,
        name: r.name,
        version: r.version,
    }
}

fn version(v: Option<&str>) -> Result<Version, ToolError> {
    v.map_or(Ok(Version::Latest), |v| {
        v.parse()
            .map_err(|e: String| ToolError::invalid(e).hint("use a version number or \"latest\""))
    })
}

// ---------------------------------------------------------------- list_schemas

/// The context to list: the argument, else the cluster's configured context
/// when it isn't the default one, so listed names resolve in get_schema,
/// register_schema and delete_schema (which use the configured context).
fn list_scope(arg: Option<&str>, configured: &str) -> Result<Option<String>, ToolError> {
    use kaf_core::codec::subject::{DEFAULT_CONTEXT, parse_context};
    let scope = parse_context(arg.unwrap_or(configured)).map_err(ToolError::invalid)?;
    Ok((arg.is_some() || scope != DEFAULT_CONTEXT).then_some(scope))
}

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ListSchemasArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    /// Subject filter: a glob with * and ?, or plain text matching any part.
    #[serde(default)]
    pub filter: Option<String>,
    /// Only subjects of this schema context (default: the configured context,
    /// or what the registry lists).
    #[serde(default)]
    pub context: Option<String>,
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
    /// avro, protobuf or json.
    pub schema_type: String,
    pub id: i32,
    pub guid: Option<String>,
    pub references: usize,
}

impl Output for ListSchemasOutput {
    fn summary(&self) -> String {
        let names: Vec<&str> = self
            .subjects
            .iter()
            .take(10)
            .map(|s| s.subject.as_str())
            .collect();
        format!(
            "{} subject{} in the Schema Registry of {}{}{}",
            self.total,
            plural(self.total),
            self.cluster,
            if self.truncated {
                format!(
                    ", showing {} (more: pass next_cursor as cursor)",
                    self.subjects.len()
                )
            } else {
                String::new()
            },
            if names.is_empty() {
                String::new()
            } else {
                format!(
                    ": {}{}",
                    names.join(", "),
                    if self.subjects.len() > names.len() {
                        ", …"
                    } else {
                        ""
                    }
                )
            }
        )
    }
}

pub async fn list_schemas(
    ctx: &Ctx,
    args: ListSchemasArgs,
) -> Result<ListSchemasOutput, ToolError> {
    let (c, reg) = ctx.registry(args.cluster.as_deref(), Tier::Read)?;
    let err = |e| ToolError::from_registry(e, &c.name);
    let scope = list_scope(args.context.as_deref(), reg.context())?;
    let mut names = reg.subjects(scope.as_deref(), false).await.map_err(err)?;
    // The registry client already returns distinct names.
    names.sort();
    if let Some(f) = args.filter.as_deref().filter(|f| !f.is_empty()) {
        // Match the raw name and the spelling list_schemas returns.
        names.retain(|n| {
            util::matches_filter(f, n)
                || util::matches_filter(
                    f,
                    &shown(&Subject::parse(n, scope.as_deref()), reg.context()),
                )
        });
    }
    let page = util::paginate(
        names,
        |n| n,
        args.cursor.as_deref(),
        util::limit(args.limit, 200, 1000),
    );
    // Futures are built before streaming them so the call stays Send.
    let parsed: Vec<Subject> = page
        .items
        .iter()
        .map(|n| Subject::parse(n, scope.as_deref()))
        .collect();
    let lookups: Vec<_> = parsed
        .iter()
        .map(|s| reg.version(s, Version::Latest, false))
        .collect();
    let found = stream::iter(lookups)
        .buffered(CONCURRENCY)
        .collect::<Vec<_>>()
        .await;
    let mut subjects = Vec::with_capacity(found.len());
    for (subj, r) in parsed.iter().zip(found) {
        match r {
            Ok(v) => subjects.push(SubjectEntry {
                subject: shown(subj, reg.context()),
                latest_version: v.version,
                schema_type: v.schema_type.as_str().to_string(),
                id: v.id,
                guid: v.guid.clone(),
                references: v.references.len(),
            }),
            // Deleted between listing and lookup: only the registry's own
            // subject-not-found counts; a proxy 404 or another code is a failure.
            Err(e) if e.is_subject_not_found() => {}
            Err(e) => return Err(err(e)),
        }
    }
    Ok(ListSchemasOutput {
        cluster: c.name.clone(),
        subjects,
        total: page.total,
        truncated: page.next_cursor.is_some(),
        next_cursor: page.next_cursor,
    })
}

// ------------------------------------------------------------------ get_schema

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GetSchemaArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    /// Subject name (see list_schemas). Give this or id.
    #[serde(default)]
    pub subject: Option<String>,
    /// Version number or "latest" (default), with subject.
    #[serde(default)]
    pub version: Option<String>,
    /// Look a schema up by its registry ID (as found in record payloads)
    /// instead of by subject.
    #[serde(default)]
    #[schemars(range(min = 1))]
    pub id: Option<i32>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct GetSchemaOutput {
    pub cluster: String,
    /// Null when looked up by id.
    pub subject: Option<String>,
    /// Null when looked up by id.
    pub version: Option<i32>,
    pub id: Option<i32>,
    pub guid: Option<String>,
    /// avro, protobuf or json.
    pub schema_type: String,
    /// The schema text as registered: Avro JSON, .proto source or JSON Schema.
    pub schema: String,
    pub references: Vec<SchemaReference>,
    /// Data contract metadata, if any.
    pub metadata: Option<Value>,
    /// Data contract rules, if any (shown, never executed).
    pub rule_set: Option<Value>,
    /// With subject: all active versions. Null if unavailable or looked up by ID.
    pub versions: Option<Vec<i32>>,
    /// With ID: the subject versions using this schema. Null if unavailable or looked up by subject.
    pub used_by: Option<Vec<SubjectVersionRef>>,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct SubjectVersionRef {
    pub subject: String,
    pub version: i32,
}

impl Output for GetSchemaOutput {
    fn summary(&self) -> String {
        let what = match (&self.subject, self.version) {
            (Some(s), Some(v)) => format!("{s} version {v}"),
            _ => format!("schema {}", self.id.unwrap_or_default()),
        };
        let unavailable = match self.subject {
            Some(_) if self.versions.is_none() => "; version list unavailable",
            None if self.used_by.is_none() => "; subject list unavailable",
            _ => "",
        };
        format!(
            "{what} ({}, id {}, {} bytes, {} reference{}){unavailable}",
            self.schema_type,
            self.id.unwrap_or_default(),
            self.schema.len(),
            self.references.len(),
            plural(self.references.len())
        )
    }
}

/// Budget of one optional enrichment (compatibility level, version list,
/// owner list). The tool's own deadline is 30 s; an optional lookup that is
/// throttled or stalled must leave the rest of it for the answer itself.
const OPTIONAL_BUDGET: std::time::Duration = std::time::Duration::from_secs(5);

/// Time kept back for everything after an optional lookup (the verdict, or
/// building the reply) when the tool is already late.
const RESERVE: std::time::Duration = std::time::Duration::from_secs(5);

/// The budget of an optional lookup started `elapsed` into a call: the usual
/// one, but never more than what is left of the tool's deadline minus the
/// reserve, so a slow first read cannot let an optional one eat the deadline.
fn optional_budget(elapsed: std::time::Duration) -> std::time::Duration {
    super::DEFAULT_DEADLINE
        .saturating_sub(elapsed)
        .saturating_sub(RESERVE)
        .min(OPTIONAL_BUDGET)
}

/// The result of an optional lookup, or None when it used up its budget.
async fn within_budget<T>(
    started: std::time::Instant,
    lookup: impl std::future::Future<Output = T>,
) -> Option<T> {
    tokio::time::timeout(optional_budget(started.elapsed()), lookup)
        .await
        .ok()
}

// Reading a schema need not grant permission to list its versions or
// owners, and the list may be slow. Preserve that distinction (null, not an
// empty list) without accepting malformed data.
fn schema_list<T>(
    list: Option<Result<Vec<T>, RegistryError>>,
    cluster: &str,
) -> Result<Option<Vec<T>>, ToolError> {
    match list {
        None => Ok(None),
        Some(Ok(items)) => Ok(Some(items)),
        Some(Err(
            RegistryError::Api { .. }
            | RegistryError::Transport { .. }
            | RegistryError::OAuth { .. },
        )) => Ok(None),
        Some(Err(error)) => Err(ToolError::from_registry(error, cluster)),
    }
}

pub async fn get_schema(ctx: &Ctx, args: GetSchemaArgs) -> Result<GetSchemaOutput, ToolError> {
    match (&args.subject, args.id) {
        (None, None) => {
            return Err(
                ToolError::invalid("pass subject or id").hint("call list_schemas to find subjects")
            );
        }
        (Some(_), Some(_)) => return Err(ToolError::invalid("pass subject or id, not both")),
        _ => {}
    }
    if args.id.is_some() && args.version.is_some() {
        return Err(ToolError::invalid("version only goes with subject"));
    }
    let started = std::time::Instant::now();
    let ver = version(args.version.as_deref())?;
    let (c, reg) = ctx.registry(args.cluster.as_deref(), Tier::Read)?;
    let err = |e: RegistryError| {
        let hint = if args.id.is_some() && e.is_schema_not_found() {
            "no such schema ID; call list_schemas to see the subjects"
        } else if args.subject.is_some() && e.is_subject_not_found() {
            "no such subject; call list_schemas to see the subjects"
        } else if matches!(ver, Version::Number(_))
            && e.is_not_found()
            && e.error_code() == Some(40402)
        {
            "no such version; call get_schema without a version for the latest"
        } else {
            return ToolError::from_registry(e, &c.name);
        };
        ToolError::new(ErrorKind::NotFound, format!("cluster {}: {e}", c.name)).hint(hint)
    };
    if let Some(id) = args.id {
        let inspection = reg
            .inspect_id_with_fallback(reg.context(), id)
            .await
            .map_err(err)?;
        // The owner list is optional and has its own budget, but only the
        // list request is bounded: the writer is returned after the same
        // revision checks whether or not the list arrived.
        let details = inspection
            .details_within(Some(optional_budget(started.elapsed())))
            .await
            .map_err(err)?;
        let context = details.context;
        let s = details.schema;
        let used_by = schema_list(Some(details.subjects), &c.name)?.map(|v| {
            v.into_iter()
                .map(|r| SubjectVersionRef {
                    subject: shown_name(&r.subject, &context, reg.context()),
                    version: r.version,
                })
                .collect()
        });
        return Ok(GetSchemaOutput {
            cluster: c.name.clone(),
            subject: None,
            version: None,
            id: Some(id),
            guid: s.guid.clone(),
            schema_type: s.schema_type.as_str().to_string(),
            schema: s.schema.clone(),
            references: s
                .references
                .iter()
                .cloned()
                .map(|r| shown_reference(r, &context, reg.context()))
                .collect(),
            metadata: s.metadata.as_ref().map(display_metadata),
            rule_set: s.rule_set.as_ref().map(display_rules),
            versions: None,
            used_by,
        });
    }
    let subject = subject(&reg, args.subject.as_deref().unwrap_or_default())?;
    let (info, versions) = tokio::join!(
        reg.version(&subject, ver, false),
        within_budget(started, reg.versions(&subject, false))
    );
    let info = info.map_err(err)?;
    // A confirmed subject miss contradicts even a cached numbered writer.
    // An unavailable list says nothing about the writer's existence.
    let versions = match versions {
        Some(Err(e)) if e.is_subject_not_found() => return Err(err(e)),
        other => schema_list(other, &c.name)?,
    };
    // The reads are concurrent. A newly registered head can make the latest
    // snapshot stale even when the old writer is still active.
    let conflict = match (&versions, ver) {
        (Some(list), Version::Latest) if list.iter().max() != Some(&info.version) => {
            Some("is not the latest active version")
        }
        (Some(list), Version::Number(_)) if !list.contains(&info.version) => {
            Some("is not in the version list")
        }
        _ => None,
    };
    if let Some(reason) = conflict {
        return Err(ToolError::new(
            ErrorKind::Registry,
            format!(
                "cluster {}: subject {} changed while it was being read (version {} {reason}); retry",
                c.name,
                args.subject.as_deref().unwrap_or_default(),
                info.version
            ),
        ));
    }
    Ok(GetSchemaOutput {
        cluster: c.name.clone(),
        subject: Some(shown_name(&info.subject, &subject.context, reg.context())),
        version: Some(info.version),
        id: Some(info.id),
        guid: info.guid.clone(),
        schema_type: info.schema_type.as_str().to_string(),
        schema: info.schema.clone(),
        references: info
            .references
            .iter()
            .cloned()
            .map(|r| shown_reference(r, &subject.context, reg.context()))
            .collect(),
        metadata: info.metadata.as_ref().map(display_metadata),
        rule_set: info.rule_set.as_ref().map(display_rules),
        versions,
        used_by: None,
    })
}

// ----------------------------------------------------------- check_compatibility

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CheckCompatibilityArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    pub subject: String,
    /// The new schema text (Avro JSON, .proto source or JSON Schema).
    pub schema: String,
    /// Format of schema (default avro).
    #[serde(default)]
    pub schema_type: SchemaKind,
    /// Schemas this one refers to.
    #[serde(default)]
    pub references: Vec<SchemaReference>,
    /// Version to check against: a number or "latest" (default). The subject's
    /// compatibility level decides which versions matter.
    #[serde(default)]
    pub version: Option<String>,
    /// Normalize the schema before checking.
    #[serde(default)]
    pub normalize: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct CheckCompatibilityOutput {
    pub cluster: String,
    pub subject: String,
    /// The version checked against ("latest" or a number).
    pub against: String,
    pub compatible: bool,
    /// Why the schema is incompatible, when the registry says.
    pub messages: Vec<String>,
    /// The subject's compatibility level (BACKWARD, FULL, NONE, ...), if readable.
    pub level: Option<String>,
}

impl Output for CheckCompatibilityOutput {
    fn summary(&self) -> String {
        let level = self
            .level
            .as_deref()
            .map(|l| format!(" ({l})"))
            .unwrap_or_default();
        if self.compatible {
            format!("compatible with {}@{}{level}", self.subject, self.against)
        } else {
            format!(
                "NOT compatible with {}@{}{level}: {}",
                self.subject,
                self.against,
                if self.messages.is_empty() {
                    "no details from the registry".to_string()
                } else {
                    self.messages.join("; ")
                }
            )
        }
    }
}

pub async fn check_compatibility(
    ctx: &Ctx,
    args: CheckCompatibilityArgs,
) -> Result<CheckCompatibilityOutput, ToolError> {
    let started = std::time::Instant::now();
    let ver = version(args.version.as_deref())?;
    let (c, reg) = ctx.registry(args.cluster.as_deref(), Tier::Read)?;
    let err = |e| ToolError::from_registry(e, &c.name);
    let subject = subject(&reg, &args.subject)?;
    let schema = new_schema(&subject, args.schema_type, args.schema, args.references)?;
    // The level is informational and may be unreadable (no permission, an
    // older registry): that never fails the check. It is read first so the
    // compatibility verdict is the last registry call. A verdict computed
    // before waiting on the level could be about a latest version that
    // another call through this session has since replaced.
    // It also gets a short budget of its own (a throttled settings route must
    // not eat the time the verdict needs); expiring leaves the level unknown.
    let level = within_budget(
        started,
        kaf_core::schema_admin::SettingKind::Compat.effective(&reg, Some(&subject)),
    )
    .await;
    let check = reg
        .check_compatibility(&subject, ver, &schema, args.normalize)
        .await;
    let check = check.map_err(|e| {
        let new_subject = e.is_subject_not_found() && ver == Version::Latest;
        let t = err(e);
        if new_subject {
            t.hint("the subject has no versions yet, so there is nothing to be incompatible with; register_schema creates it")
        } else {
            t
        }
    })?;
    Ok(CheckCompatibilityOutput {
        cluster: c.name.clone(),
        subject: shown(&subject, reg.context()),
        against: ver.to_string(),
        compatible: check.is_compatible,
        messages: check.messages,
        level: level.and_then(Result::ok),
    })
}

// ------------------------------------------------------------- register_schema

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct RegisterSchemaArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    pub subject: String,
    /// The schema text (Avro JSON, .proto source or JSON Schema).
    pub schema: String,
    /// Format of schema (default avro).
    #[serde(default)]
    pub schema_type: SchemaKind,
    /// Schemas this one refers to.
    #[serde(default)]
    pub references: Vec<SchemaReference>,
    /// Normalize the schema before registering.
    #[serde(default)]
    pub normalize: bool,
    /// Only report whether it exists already and whether it is compatible;
    /// register nothing.
    #[serde(default)]
    pub dry_run: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct RegisterSchemaOutput {
    pub cluster: String,
    pub subject: String,
    /// Null for dry runs of new schemas.
    pub id: Option<i32>,
    pub version: Option<i32>,
    pub guid: Option<String>,
    /// The identical schema was registered before; nothing changed.
    pub already_registered: bool,
    /// For dry runs: the compatibility check against the latest version
    /// (null for new subjects or already registered schemas).
    pub compatible: Option<bool>,
    pub messages: Vec<String>,
    pub dry_run: bool,
    pub registered: bool,
}

impl Output for RegisterSchemaOutput {
    fn summary(&self) -> String {
        let at = match (self.version, self.id) {
            (Some(v), Some(id)) => format!(" as {}@{v} (id {id})", self.subject),
            _ => String::new(),
        };
        if self.already_registered {
            format!("already registered{at}")
        } else if self.registered {
            format!("registered{at}")
        } else {
            match self.compatible {
                Some(false) => format!(
                    "dry run: would be rejected, incompatible with {}: {}",
                    self.subject,
                    self.messages.join("; ")
                ),
                Some(true) => format!("dry run: new version of {}, compatible", self.subject),
                None => format!("dry run: would create subject {}", self.subject),
            }
        }
    }
}

pub async fn register_schema(
    ctx: &Ctx,
    args: RegisterSchemaArgs,
) -> Result<RegisterSchemaOutput, ToolError> {
    let started = std::time::Instant::now();
    let (c, reg) = ctx.registry(args.cluster.as_deref(), Tier::Write)?;
    let err = |e| ToolError::from_registry(e, &c.name);
    let subject = subject(&reg, &args.subject)?;
    let schema = new_schema(&subject, args.schema_type, args.schema, args.references)?;
    let mut out = RegisterSchemaOutput {
        cluster: c.name.clone(),
        subject: shown(&subject, reg.context()),
        id: None,
        version: None,
        guid: None,
        already_registered: false,
        compatible: None,
        messages: Vec::new(),
        dry_run: args.dry_run,
        registered: false,
    };
    match reg.lookup(&subject, &schema, args.normalize).await {
        Ok(found) => {
            out.already_registered = true;
            out.id = Some(found.id);
            out.version = Some(found.version);
            out.guid = found.guid;
            return Ok(out);
        }
        Err(e) if e.is_lookup_miss() => {}
        Err(e) => return Err(err(e)),
    }
    if args.dry_run {
        match reg
            .check_compatibility(&subject, Version::Latest, &schema, args.normalize)
            .await
        {
            Ok(check) => {
                out.compatible = Some(check.is_compatible);
                out.messages = check.messages;
            }
            Err(e) if e.is_subject_not_found() => {}
            Err(e) => return Err(err(e)),
        }
        return Ok(out);
    }
    let r = reg
        .register(&subject, &schema, args.normalize)
        .await
        .map_err(err)?;
    // The registration is done; its version is a follow-up lookup that may be
    // unavailable (the ID alone is a valid answer). A slow one gets the same
    // bounded budget as other optional lookups instead of costing the whole
    // result at the tool deadline. A contradiction, or a writer or dependency
    // retired meanwhile, still fails the call.
    let version = reg
        .registration_version_within(
            &subject,
            &schema,
            args.normalize,
            &r,
            optional_budget(started.elapsed()),
        )
        .await
        .map_err(err)?;
    out.id = Some(r.id);
    out.version = version;
    out.guid = r.guid;
    out.registered = true;
    Ok(out)
}

// --------------------------------------------------------------- delete_schema

#[derive(Debug, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeleteSchemaArgs {
    /// Cluster name (see list_clusters). Default: the server's default cluster.
    #[serde(default)]
    pub cluster: Option<String>,
    pub subject: String,
    /// Delete only this version (a number or "latest"). Default: all versions
    /// of the subject.
    #[serde(default)]
    pub version: Option<String>,
    /// Remove for good. Without it the delete is soft: the versions can still
    /// be read with deleted=true and the subject's IDs keep decoding records.
    #[serde(default)]
    pub permanent: bool,
    /// Only report what would be deleted. Set to false to delete.
    #[serde(default = "yes")]
    pub dry_run: bool,
}

#[derive(Debug, Serialize, JsonSchema)]
pub struct DeleteSchemaOutput {
    pub cluster: String,
    pub subject: String,
    /// Versions deleted or selected for deletion, in ascending order. If truncated, only the first 20.
    pub versions: Vec<i32>,
    /// Number of distinct versions in the complete receipt or preview.
    pub total: usize,
    /// True if the full list exceeded the response limit. A missing number then means unknown, not absent.
    pub truncated: bool,
    pub permanent: bool,
    pub dry_run: bool,
    pub deleted: bool,
}

impl Output for DeleteSchemaOutput {
    fn summary(&self) -> String {
        format!(
            "{} {} {} version{} {}{}",
            if self.deleted {
                "deleted"
            } else {
                "would delete"
            },
            if self.permanent {
                "permanently"
            } else {
                "(soft)"
            },
            self.subject,
            plural(self.total),
            version_summary(&self.versions, self.total),
            if self.truncated && self.dry_run {
                "; partial list: preview an explicit version number before deleting it"
            } else if self.truncated {
                "; partial receipt"
            } else if self.dry_run {
                "; call again with dry_run=false to delete"
            } else {
                ""
            }
        )
    }
}

/// Recovery advice when a DELETE may have been applied (deadline, lost reply,
/// 5xx): repeating "latest" would select, and delete, another version.
pub(crate) const DELETE_UNCERTAIN_HINT: &str = "the delete may already have been applied; preview with delete_schema (permanent=true, dry_run=true) with no version to include soft-deleted versions, or with one explicit version number to check it (a long list may be partial, and an omitted version is not proof it is gone); never repeat \"latest\" or the same call blindly";

const PURGE_RECOVERY: &str = "preview with delete_schema (permanent=true, dry_run=true) with no version to include soft-deleted versions. If the list is partial, preview an omitted version by number to check it. For further deletions use explicit version numbers, never \"latest\"";

const SHOWN: usize = 20;

fn version_list(list: &[i32]) -> String {
    let mut sorted = list.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    version_summary(&sorted, sorted.len())
}

fn version_summary(sorted: &[i32], total: usize) -> String {
    let mut out: Vec<String> = sorted.iter().take(SHOWN).map(i32::to_string).collect();
    if total > SHOWN {
        out.push(format!("and {} more ({total} in all)", total - SHOWN));
    }
    out.join(", ")
}

/// Adds the receipt of an earlier, completed soft delete to a later failure:
/// repeating "latest" would no longer select those versions.
fn with_progress(mut out: ToolError, soft: &[i32], subject: &str) -> ToolError {
    if soft.is_empty() {
        return out;
    }
    out.message = format!(
        "{}; the soft delete of {subject} versions {} was confirmed earlier in this call",
        out.message,
        version_list(soft)
    );
    // The uncertain-delete advice already says to use explicit versions.
    if out.hint.as_deref() != Some(DELETE_UNCERTAIN_HINT) {
        out.hint = Some(match out.hint.take() {
            Some(h) => format!("{h}; {PURGE_RECOVERY}"),
            None => PURGE_RECOVERY.into(),
        });
    }
    out
}

fn preflight_timeout(subject: &str) -> ToolError {
    ToolError::new(
        ErrorKind::Timeout,
        format!(
            "delete_schema ran out of time reading the versions of {subject}; no DELETE was sent and nothing was deleted"
        ),
    )
    .hint("retry once, or call diagnose")
}

/// The call budget ended around a DELETE: before it was sent (nothing changed
/// by that step) or while it was in flight (it may have been applied).
fn budget_timeout(subject: &str, sent: bool, soft: &[i32]) -> ToolError {
    let out = if sent {
        ToolError::new(
            ErrorKind::Timeout,
            format!(
                "delete_schema ran out of time during a DELETE of {subject}; the registry may have applied it"
            ),
        )
        .hint(DELETE_UNCERTAIN_HINT)
    } else {
        let out = ToolError::new(
            ErrorKind::Timeout,
            format!(
                "delete_schema ran out of time before sending the DELETE of {subject}; nothing was changed by that step"
            ),
        );
        // After a confirmed soft delete repeating the call would select
        // another version: only the recovery advice below applies.
        if soft.is_empty() {
            out.hint("retry once, or call diagnose")
        } else {
            out
        }
    };
    with_progress(out, soft, subject)
}

/// An error of a DELETE, by what the registry client knows of the attempt:
/// `NotSent` and `Refused` changed nothing; only `Uncertain` may have been
/// applied. `soft` lists versions an earlier step of this call already
/// soft-deleted, which repeating "latest" would no longer select.
fn delete_error(e: DeleteError, cluster: &str, soft: &[i32], subject: &str) -> ToolError {
    let msg = format!("cluster {cluster}: {}", e.source);
    let out = match (&e.disposition, &e.source) {
        (DeleteDisposition::Uncertain, _) => {
            ToolError::new(ErrorKind::Registry, msg).hint(DELETE_UNCERTAIN_HINT)
        }
        // Refused because other schemas reference this one.
        (
            _,
            RegistryError::Api {
                status: 422,
                code: Some(42206),
                ..
            },
        ) => ToolError::new(ErrorKind::Registry, msg).hint(
            "check GET /subjects/{subject}/versions/{version}/referencedby and update the referencing schemas before deleting this version",
        ),
        // The usual 409 and 422 hints are for registering a schema.
        (_, RegistryError::Api { status: 409 | 422, .. }) => ToolError::new(ErrorKind::Registry, msg),
        _ => ToolError::from_registry(e.source, cluster),
    };
    with_progress(out, soft, subject)
}

/// One DELETE within the call budget. The tool deadline would drop the whole
/// call and with it the receipt of earlier steps, so `delete` must be built
/// with the same `deadline` (the registry client then reports whether the
/// DELETE had been sent when the budget ended).
async fn timed_delete<T>(
    deadline: tokio::time::Instant,
    delete: impl std::future::Future<Output = Result<T, DeleteError>>,
    cluster: &str,
    soft: &[i32],
    subject: &str,
) -> Result<T, ToolError> {
    if tokio::time::Instant::now() >= deadline {
        return Err(budget_timeout(subject, false, soft));
    }
    match delete.await {
        Ok(v) => Ok(v),
        // A definite refusal stays one even if it arrives at the deadline.
        Err(e)
            if e.disposition != DeleteDisposition::Refused
                && tokio::time::Instant::now() >= deadline =>
        {
            Err(budget_timeout(
                subject,
                e.disposition == DeleteDisposition::Uncertain,
                soft,
            ))
        }
        Err(e) => Err(delete_error(e, cluster, soft, subject)),
    }
}

pub async fn delete_schema(
    ctx: &Ctx,
    args: DeleteSchemaArgs,
) -> Result<DeleteSchemaOutput, ToolError> {
    delete_schema_within(ctx, args, ctx.scaled(super::DELETE_BUDGET)).await
}

async fn delete_schema_within(
    ctx: &Ctx,
    args: DeleteSchemaArgs,
    budget: std::time::Duration,
) -> Result<DeleteSchemaOutput, ToolError> {
    let deadline = tokio::time::Instant::now() + budget;
    let (c, reg) = ctx.registry(args.cluster.as_deref(), Tier::Admin)?;
    let err = |e| ToolError::from_registry(e, &c.name);
    let subject = subject(&reg, &args.subject)?;
    let label = shown(&subject, reg.context());
    // Reserve room for the flags, count and twenty i32s before committing
    // to a delete. The registry may return more versions than preflight saw.
    if serde_json::to_vec(&(&c.name, &label))
        .is_ok_and(|v| v.len() + 1024 > super::MAX_RESPONSE_BYTES)
    {
        return Err(ToolError::new(
            ErrorKind::TooLarge,
            "cluster and subject names are too long for a delete receipt; no DELETE was sent",
        ));
    }
    let preflight = tokio::time::timeout_at(deadline, async {
        let all = reg.versions(&subject, true).await?;
        let active: BTreeSet<i32> = match reg.versions(&subject, false).await {
            Ok(v) => v.into_iter().collect(),
            Err(e) if e.is_subject_not_found() => BTreeSet::new(),
            Err(e) => return Err(e),
        };
        Ok((all, active))
    })
    .await;
    let (all, active) = match preflight {
        Ok(r) => r.map_err(err)?,
        Err(_) => return Err(preflight_timeout(&label)),
    };
    let explicit = args.version.is_some();
    let mut targets: Vec<i32> = if explicit {
        let v = match version(args.version.as_deref())? {
            Version::Number(n) => n,
            Version::Latest => *active.iter().next_back().ok_or_else(|| {
                ToolError::new(
                    ErrorKind::NotFound,
                    format!(
                        "subject {} has no active versions",
                        shown(&subject, reg.context())
                    ),
                )
            })?,
        };
        if !all.contains(&v) {
            return Err(ToolError::new(
                ErrorKind::NotFound,
                format!(
                    "subject {} has no version {v}",
                    shown(&subject, reg.context())
                ),
            )
            .hint(if args.permanent {
                PURGE_RECOVERY
            } else {
                "call get_schema to see the versions"
            }));
        }
        if !args.permanent && !active.contains(&v) {
            return Err(ToolError::invalid(format!(
                "{}@{v} is already soft-deleted",
                shown(&subject, reg.context())
            ))
            .hint("pass permanent=true to remove it for good"));
        }
        vec![v]
    } else if args.permanent {
        all
    } else if active.is_empty() {
        return Err(ToolError::invalid(format!(
            "subject {} is already soft-deleted",
            shown(&subject, reg.context())
        ))
        .hint("pass permanent=true to remove it for good"));
    } else {
        active.iter().copied().collect()
    };
    if !args.dry_run {
        // The registry only deletes permanently what is soft-deleted already.
        let cluster = &c.name;
        // What the registry reports as soft-deleted by an earlier step.
        let mut soft: Vec<i32> = Vec::new();
        if explicit {
            let v = Version::Number(targets[0]);
            if args.permanent && active.contains(&targets[0]) {
                let delete = reg.delete_version_detailed_within(&subject, v, false, deadline);
                soft.push(timed_delete(deadline, delete, cluster, &[], &label).await?);
            }
            let delete = reg.delete_version_detailed_within(&subject, v, args.permanent, deadline);
            targets = vec![timed_delete(deadline, delete, cluster, &soft, &label).await?];
        } else {
            if args.permanent && !active.is_empty() {
                let delete = reg.delete_subject_detailed_within(&subject, false, deadline);
                soft = timed_delete(deadline, delete, cluster, &[], &label).await?;
            }
            let delete = reg.delete_subject_detailed_within(&subject, args.permanent, deadline);
            targets = timed_delete(deadline, delete, cluster, &soft, &label).await?;
        }
    }
    targets.sort_unstable();
    targets.dedup();
    let mut receipt = DeleteSchemaOutput {
        cluster: c.name.clone(),
        subject: label,
        total: targets.len(),
        truncated: false,
        versions: targets,
        permanent: args.permanent,
        dry_run: args.dry_run,
        deleted: !args.dry_run,
    };
    // A confirmed deletion is a success even if the full receipt would
    // become a generic size error in Reply::new. Keep previews usable too.
    if serde_json::to_vec(&receipt).is_ok_and(|v| v.len() > super::MAX_RESPONSE_BYTES) {
        receipt.versions.truncate(SHOWN);
        receipt.truncated = true;
    }
    Ok(receipt)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scope::{Scope, Selection};
    use crate::tools::DEFAULT_DEADLINE;
    use kaf_testkit::registry::{Mock, serve_with, stall_reply};
    use std::time::Duration;

    /// Optional lookups never get more than their budget, nor more than what
    /// the tool's deadline leaves after the reserve.
    #[test]
    fn optional_budget_is_capped_by_the_remaining_deadline() {
        let s = Duration::from_secs;
        assert_eq!(optional_budget(s(0)), OPTIONAL_BUDGET);
        // Exactly enough time left for the full budget plus the reserve.
        assert_eq!(
            optional_budget(DEFAULT_DEADLINE - OPTIONAL_BUDGET - RESERVE),
            OPTIONAL_BUDGET
        );
        // One second less: the budget shrinks by one second.
        assert_eq!(
            optional_budget(DEFAULT_DEADLINE - OPTIONAL_BUDGET - RESERVE + s(1)),
            OPTIONAL_BUDGET - s(1)
        );
        // Only the reserve is left, or the deadline has passed: nothing.
        assert_eq!(optional_budget(DEFAULT_DEADLINE - RESERVE), Duration::ZERO);
        assert_eq!(optional_budget(DEFAULT_DEADLINE), Duration::ZERO);
        assert_eq!(optional_budget(DEFAULT_DEADLINE + s(60)), Duration::ZERO);
    }

    async fn ctx(registry: &Mock) -> Ctx {
        let cfg = format!(
            "current-cluster: dev\nclusters:\n  - name: dev\n    brokers: ['127.0.0.1:1']\n    schema-registry-url: '{}'\n",
            registry.url
        );
        let config = kaf_core::config::Config::parse(&cfg).unwrap();
        Ctx::new(Scope::build(&config, &Selection::default(), Tier::Admin).unwrap())
    }

    fn purge(version: Option<&str>) -> DeleteSchemaArgs {
        let mut args =
            serde_json::json!({"subject": "orders", "permanent": true, "dry_run": false});
        if let Some(v) = version {
            args["version"] = serde_json::json!(v);
        }
        serde_json::from_value(args).unwrap()
    }

    /// History [1,2], active [1,2]; `delete` answers DELETEs (target incl. query).
    async fn registry(
        history: &'static str,
        delete: impl Fn(&str) -> kaf_testkit::registry::Response + Send + Sync + 'static,
    ) -> Mock {
        serve_with(move |method, target, _, _| match method {
            "GET" => (200, history.into(), vec![]),
            _ => delete(target),
        })
        .await
    }

    fn deletes(m: &Mock) -> usize {
        m.recorded
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|r| r.starts_with("DELETE "))
            .count()
    }

    #[test]
    fn version_lists_are_exact_when_short_and_bounded_when_long() {
        assert_eq!(version_list(&[4, 1, 2]), "1, 2, 4");
        assert_eq!(version_list(&[1, 2, 3, 4]), "1, 2, 3, 4");
        let long: Vec<i32> = (1..=100).collect();
        let text = version_list(&long);
        assert!(text.starts_with("1, 2, 3"), "{text}");
        assert!(text.ends_with("20, and 80 more (100 in all)"), "{text}");
    }

    #[tokio::test]
    async fn delete_reserves_space_for_the_encoded_names_before_any_request() {
        use kaf_core::config::{Cluster, Config};

        let m = registry("[1]", |_| (200, "[1]".into(), vec![])).await;
        let room = crate::tools::MAX_RESPONSE_BYTES - 1024;
        let overhead = serde_json::to_vec(&("", "orders")).unwrap().len();
        // Same raw length: escaping the final quote puts us one byte over.
        for last in ['"', 'x'] {
            let mut name = "a".repeat(room - overhead - 1);
            name.push(last);
            let config = Config {
                current_cluster: name.clone(),
                clusters: vec![Cluster {
                    name,
                    brokers: vec!["127.0.0.1:1".into()],
                    schema_registry_url: m.url.clone(),
                    ..Cluster::default()
                }],
                ..Config::default()
            };
            let ctx = Ctx::new(Scope::build(&config, &Selection::default(), Tier::Admin).unwrap());
            let mut args = purge(None);
            args.permanent = false;
            let result = delete_schema(&ctx, args).await;
            if last == '"' {
                let Err(error) = result else {
                    panic!("oversized receipt accepted");
                };
                assert_eq!(error.kind, ErrorKind::TooLarge);
                assert!(error.message.contains("no DELETE was sent"));
                assert!(m.recorded.requests.lock().unwrap().is_empty());
            } else {
                let receipt = result.unwrap();
                assert!(receipt.deleted);
                assert_eq!(receipt.versions, [1]);
                assert!(crate::tools::Reply::new(&receipt).is_ok());
                assert_eq!(deletes(&m), 1);
            }
        }
    }

    #[tokio::test]
    async fn a_timeout_while_reading_versions_says_nothing_was_sent() {
        let m = serve_with(|_, _, _, _| stall_reply()).await;
        let e = delete_schema_within(
            &ctx(&m).await,
            purge(Some("latest")),
            Duration::from_millis(300),
        )
        .await
        .unwrap_err();
        assert!(e.message.contains("no DELETE was sent"), "{}", e.text());
        assert!(!e.text().contains("may have"), "{}", e.text());
        assert_eq!(deletes(&m), 0);
    }

    #[tokio::test]
    async fn a_timeout_after_the_soft_step_keeps_its_receipt() {
        let m = registry("[1,2]", |target| {
            if target.contains("permanent=true") {
                stall_reply()
            } else {
                (200, "2".into(), vec![])
            }
        })
        .await;
        let e = delete_schema_within(
            &ctx(&m).await,
            purge(Some("latest")),
            Duration::from_secs(2),
        )
        .await
        .unwrap_err();
        let text = e.text();
        assert!(text.contains("during a DELETE of orders"), "{text}");
        assert!(
            text.contains("versions 2 was confirmed earlier in this call"),
            "{text}"
        );
        assert!(text.contains("never repeat \"latest\""), "{text}");
        assert_eq!(deletes(&m), 2);
    }

    #[tokio::test]
    async fn a_spent_budget_sends_no_further_delete() {
        let spent = tokio::time::Instant::now();
        let e = timed_delete(
            spent,
            async { Ok::<_, DeleteError>(1) },
            "dev",
            &[2],
            "orders",
        )
        .await
        .unwrap_err();
        assert!(
            e.message.contains("before sending the DELETE of orders"),
            "{}",
            e.text()
        );
        assert!(
            e.message
                .contains("versions 2 was confirmed earlier in this call"),
            "{}",
            e.text()
        );
        assert!(!e.text().contains("may have been applied"), "{}", e.text());
        // Repeating the call would select another version: no retry advice.
        assert!(!e.text().contains("retry"), "{}", e.text());
        assert!(e.text().contains("dry_run=true) with no version"));
    }

    #[test]
    fn listing_defaults_to_the_configured_context() {
        assert_eq!(list_scope(None, ".").unwrap(), None);
        assert_eq!(
            list_scope(None, ".billing").unwrap().as_deref(),
            Some(".billing")
        );
        assert_eq!(
            list_scope(None, "billing").unwrap().as_deref(),
            Some(".billing")
        );
        assert_eq!(
            list_scope(Some("ops"), ".billing").unwrap().as_deref(),
            Some(".ops")
        );
        assert_eq!(
            list_scope(Some("."), ".billing").unwrap().as_deref(),
            Some(".")
        );
        for bad in ["", " ", " .billing", ":. :", ":.ops :"] {
            assert!(list_scope(Some(bad), ".billing").is_err());
        }
    }

    #[test]
    fn default_subjects_are_explicit_under_a_named_context() {
        let d = Subject::new("orders");
        assert_eq!(shown(&d, "."), "orders");
        assert_eq!(shown(&d, ".billing"), ":.:orders");
        assert_eq!(
            shown(&Subject::in_context("orders", "billing"), ".billing"),
            ":.billing:orders"
        );
        assert_eq!(shown_name("orders", ".", "billing"), ":.:orders");
        // Ambiguous nested qualifiers are preserved, never normalized.
        assert_eq!(shown_name(":.::.other:dep", ".", "."), ":.::.other:dep");
        let back = Subject::parse(":.:orders", Some(".billing"));
        assert!(back.is_default_context() && back.name == "orders");
    }

    #[test]
    fn versions_parse() {
        assert_eq!(version(None).unwrap(), Version::Latest);
        assert_eq!(version(Some("latest")).unwrap(), Version::Latest);
        assert_eq!(version(Some("3")).unwrap(), Version::Number(3));
        assert!(version(Some("0")).unwrap_err().hint.is_some());
        assert!(version(Some("x")).is_err());
    }

    #[test]
    fn schema_kinds() {
        let a: CheckCompatibilityArgs =
            serde_json::from_str(r#"{"subject": "s", "schema": "{}", "schema_type": "protobuf"}"#)
                .unwrap();
        assert_eq!(SchemaType::from(a.schema_type), SchemaType::Protobuf);
        assert!(
            serde_json::from_str::<CheckCompatibilityArgs>(
                r#"{"subject": "s", "schema": "{}", "schema_type": "thrift"}"#
            )
            .is_err()
        );
    }
}
