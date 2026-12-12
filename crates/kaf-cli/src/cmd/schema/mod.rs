//! `kaf schema` / `kaf schemas`: Schema Registry browsing and management (RFC 0005).

mod highlight;
mod transfer;

use std::collections::{BTreeMap, BTreeSet};
use std::io::{IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context as _, anyhow, bail};
use clap::{Args, Subcommand};
use futures::{StreamExt, TryStreamExt, stream};
use kaf_core::codec::registry::{
    Compatibility, NewSchema, Reference, RegistryClient, RegistryError, SchemaType,
    SubjectVersionInfo, SubjectVersionRef,
};
use kaf_core::codec::subject::{
    DEFAULT_CONTEXT, Subject, SubjectVersion, Version, glob_match, normalize_context,
};
use kaf_core::codec::wire::SchemaId;
use kaf_core::codec::{CodecError, Compiled};
use kaf_core::schema_admin::{COMPAT_LEVELS, MODES};
use kaf_core::schema_registry::{display_metadata, display_rules};
use serde::Serialize;
use serde_json::Value;

use crate::Ctx;
use crate::cmd::topic::ensure_writable;
use crate::confirm::confirm;
use crate::output::{Cell, Column, Format, Out, Style, Table};

/// Concurrent registry requests for list views.
const CONCURRENCY: usize = 16;

#[derive(Args)]
pub struct ListArgs {
    /// Only subjects matching this glob (e.g. 'orders-*')
    pattern: Option<String>,
    /// Include soft-deleted subjects
    #[arg(long)]
    deleted: bool,
}

/// `kaf schemas`
#[derive(Args)]
pub struct SchemasArgs {
    #[command(flatten)]
    list: ListArgs,
    /// Schema context (e.g. .billing) [default: what the registry lists]
    #[arg(long)]
    context: Option<String>,
}

#[derive(Args)]
pub struct SchemaArgs {
    /// Schema context for subjects and IDs (e.g. .billing)
    #[arg(long, global = true)]
    context: Option<String>,
    #[command(subcommand)]
    cmd: SchemaCmd,
}

#[derive(Args)]
struct SchemaFileArgs {
    /// Schema file (.avsc, .proto, .json)
    #[arg(short = 'f', long, value_name = "FILE")]
    file: PathBuf,
    /// Schema type [default: from the file extension/content]
    #[arg(long = "type", value_name = "avro|protobuf|json")]
    schema_type: Option<SchemaType>,
    /// Reference to another subject version (repeatable), e.g. --ref common/money.proto=money@1
    #[arg(long = "ref", value_name = "NAME=SUBJECT[@VERSION]")]
    refs: Vec<String>,
    /// Let the registry normalize the schema before comparing/registering
    #[arg(long)]
    normalize: bool,
}

#[derive(Subcommand)]
enum SchemaCmd {
    /// List subjects with their latest version, type and ID
    #[command(visible_alias = "list")]
    Ls(ListArgs),
    /// Show a schema version: text, references, metadata, rules, compatibility
    Describe {
        /// SUBJECT[@VERSION|@latest]
        subject: String,
        /// Allow soft-deleted versions
        #[arg(long)]
        deleted: bool,
    },
    /// List the versions of a subject
    Versions {
        subject: String,
        /// Include soft-deleted versions
        #[arg(long)]
        deleted: bool,
    },
    /// Look up a schema by ID or GUID and the subjects using it
    Get {
        /// id:N or guid:UUID (a bare number is an ID)
        id: String,
    },
    /// Register a schema under a subject
    Register {
        subject: String,
        #[command(flatten)]
        file: SchemaFileArgs,
        /// Check compatibility and whether it exists, without registering
        #[arg(long)]
        dry_run: bool,
    },
    /// Check a schema's compatibility against a subject version (default: latest)
    Check {
        /// SUBJECT[@VERSION]
        subject: String,
        #[command(flatten)]
        file: SchemaFileArgs,
    },
    /// Show the differences between two schema versions
    Diff {
        /// SUBJECT@VERSION (alone: compare with the previous version)
        from: String,
        /// SUBJECT@VERSION, or just a VERSION of the same subject
        to: Option<String>,
    },
    /// Show or set the compatibility level (global/context level without SUBJECT)
    Compat {
        subject: Option<String>,
        /// BACKWARD, BACKWARD_TRANSITIVE, FORWARD, FORWARD_TRANSITIVE, FULL, FULL_TRANSITIVE, NONE
        #[arg(long, value_name = "LEVEL")]
        set: Option<String>,
        /// Remove the subject-level setting (inherit again)
        #[arg(long, conflicts_with = "set", requires = "subject")]
        unset: bool,
    },
    /// Show or set the registry mode (global/context level without SUBJECT)
    Mode {
        subject: Option<String>,
        /// READWRITE, READONLY, READONLY_OVERRIDE, IMPORT
        #[arg(long, value_name = "MODE")]
        set: Option<String>,
        /// Remove the subject-level setting (inherit again)
        #[arg(long, conflicts_with = "set", requires = "subject")]
        unset: bool,
        /// Allow IMPORT mode on a non-empty registry
        #[arg(long)]
        force: bool,
    },
    /// Delete a subject or one version (soft; --permanent to remove for good)
    Delete {
        /// SUBJECT or SUBJECT@VERSION
        subject: String,
        /// Permanently delete (soft-deletes first when needed)
        #[arg(long)]
        permanent: bool,
        /// Show what would be deleted
        #[arg(long)]
        dry_run: bool,
    },
    /// List schema contexts
    Contexts,
    /// Subjects a topic uses: those of the schemas its records carry (sampled)
    /// plus subjects named after it
    ForTopic {
        topic: String,
        /// Records to sample from the end of the topic (0: names only)
        #[arg(long, value_name = "N", default_value_t = 100)]
        sample: u64,
    },
    /// Export versions to fresh subject directories (includes full contracts; keep private)
    Export {
        dir: PathBuf,
        /// Only subjects matching this glob
        pattern: Option<String>,
        /// Include soft-deleted versions
        #[arg(long)]
        deleted: bool,
    },
    /// Register exported subjects (references first) into the registry
    Import {
        dir: PathBuf,
        /// Show what would be registered
        #[arg(long)]
        dry_run: bool,
    },
}

/// Registry access plus the context unqualified subjects live in.
struct Sr<'a> {
    ctx: &'a Ctx,
    reg: Arc<RegistryClient>,
    /// Explicit --context, else the cluster's configured context.
    context: Option<String>,
}

impl Sr<'_> {
    fn subject(&self, s: &str) -> Subject {
        Subject::parse(s, self.context.as_deref())
    }

    fn subject_version(&self, s: &str) -> anyhow::Result<SubjectVersion> {
        SubjectVersion::parse(s, self.context.as_deref()).map_err(|e| anyhow!(e))
    }

    fn id_context(&self) -> String {
        self.context
            .clone()
            .unwrap_or_else(|| self.reg.context().to_string())
    }

    fn out(&self) -> &Out {
        &self.ctx.out
    }
}

fn connect<'a>(ctx: &'a Ctx, context: Option<&str>) -> anyhow::Result<Sr<'a>> {
    let profile = ctx.profile()?;
    let reg = ctx.registry()?.ok_or_else(|| {
        anyhow!(
            "no schema registry configured for cluster {}; set schema-registry-url in the config or pass --schema-registry URL",
            profile.display_name()
        )
    })?;
    let context = match context {
        Some(c) => Some(normalize_context(c)),
        None if reg.context() != DEFAULT_CONTEXT => Some(reg.context().to_string()),
        None => None,
    };
    Ok(Sr { ctx, reg, context })
}

pub async fn run(ctx: &Ctx, args: SchemaArgs) -> anyhow::Result<()> {
    let sr = connect(ctx, args.context.as_deref())?;
    match args.cmd {
        SchemaCmd::Ls(a) => list_subjects(&sr, a).await,
        SchemaCmd::Describe { subject, deleted } => describe(&sr, &subject, deleted).await,
        SchemaCmd::Versions { subject, deleted } => versions(&sr, &subject, deleted).await,
        SchemaCmd::Get { id } => get(&sr, &id).await,
        SchemaCmd::Register {
            subject,
            file,
            dry_run,
        } => register(&sr, &subject, &file, dry_run).await,
        SchemaCmd::Check { subject, file } => check(&sr, &subject, &file).await,
        SchemaCmd::Diff { from, to } => diff(&sr, &from, to.as_deref()).await,
        SchemaCmd::Compat {
            subject,
            set,
            unset,
        } => compat(&sr, subject.as_deref(), set, unset).await,
        SchemaCmd::Mode {
            subject,
            set,
            unset,
            force,
        } => mode(&sr, subject.as_deref(), set, unset, force).await,
        SchemaCmd::Delete {
            subject,
            permanent,
            dry_run,
        } => delete(&sr, &subject, permanent, dry_run).await,
        SchemaCmd::Contexts => contexts(&sr).await,
        SchemaCmd::ForTopic { topic, sample } => for_topic(&sr, &topic, sample).await,
        SchemaCmd::Export {
            dir,
            pattern,
            deleted,
        } => transfer::export(&sr, &dir, pattern.as_deref(), deleted).await,
        SchemaCmd::Import { dir, dry_run } => transfer::import(&sr, &dir, dry_run).await,
    }
}

/// `kaf schemas`
pub async fn list(ctx: &Ctx, args: SchemasArgs) -> anyhow::Result<()> {
    let sr = connect(ctx, args.context.as_deref())?;
    list_subjects(&sr, args.list).await
}

// ---- ls ----

#[derive(Serialize)]
struct SubjectRow {
    subject: String,
    context: String,
    version: i32,
    id: i32,
    #[serde(skip_serializing_if = "Option::is_none")]
    guid: Option<String>,
    schema_type: SchemaType,
    references: usize,
    deleted: bool,
}

async fn list_subjects(sr: &Sr<'_>, args: ListArgs) -> anyhow::Result<()> {
    // Without a context the registry decides (Confluent lists all contexts);
    // --context or a configured context scopes the list.
    let scope = sr.context.as_deref();
    let mut names = sr.reg.subjects(scope, args.deleted).await?;
    names.sort();
    if let Some(p) = &args.pattern {
        names.retain(|n| glob_match(p, n) || glob_match(p, &Subject::parse(n, None).name));
    }
    let active: BTreeSet<String> = if args.deleted {
        sr.reg.subjects(scope, false).await?.into_iter().collect()
    } else {
        BTreeSet::new()
    };
    let reg = &sr.reg;
    let rows: Vec<Option<SubjectRow>> = stream::iter(names.iter())
        .map(|name| {
            let deleted = args.deleted && !active.contains(name);
            async move {
                let subject = Subject::parse(name, None);
                match reg.version(&subject, Version::Latest, deleted).await {
                    Ok(v) => Ok(Some(SubjectRow {
                        subject: name.clone(),
                        context: subject.context.clone(),
                        version: v.version,
                        id: v.id,
                        guid: v.guid.clone(),
                        schema_type: v.schema_type,
                        references: v.references.len(),
                        deleted,
                    })),
                    // Deleted between listing and lookup.
                    Err(e) if e.is_not_found() => Ok(None),
                    Err(e) => Err(e),
                }
            }
        })
        .buffered(CONCURRENCY)
        .try_collect()
        .await?;
    let rows: Vec<SubjectRow> = rows.into_iter().flatten().collect();
    if rows.is_empty() && sr.out().tty && is_human(sr.out()) {
        eprintln!(
            "No subjects{}.",
            args.pattern
                .map(|p| format!(" matching {p:?}"))
                .unwrap_or_default()
        );
        return Ok(());
    }
    let mut t = Table::new(vec![
        Column::left("SUBJECT"),
        Column::left("TYPE"),
        Column::right("VERSION"),
        Column::right("ID"),
        Column::right("REFS").priority(2),
        Column::left("GUID").wide_only(),
    ]);
    for r in &rows {
        let style = if r.deleted {
            Style::Muted
        } else {
            Style::Normal
        };
        t.row(vec![
            Cell::text(r.subject.clone()).style(style),
            Cell::text(r.schema_type.as_str()).style(type_style(r.schema_type)),
            Cell::int(r.version.into()),
            Cell::int(r.id.into()),
            Cell::int(r.references as i64),
            Cell::text(r.guid.clone().unwrap_or_default()),
        ]);
    }
    sr.out().list(&rows, t, |r| r.subject.clone())?;
    Ok(())
}

// ---- describe ----

#[derive(Serialize)]
struct Described {
    #[serde(flatten)]
    info: SubjectVersionInfo,
    context: String,
    versions: Vec<i32>,
    compatibility: Option<String>,
    mode: Option<String>,
    referenced_by: Vec<i32>,
}

async fn describe(sr: &Sr<'_>, s: &str, deleted: bool) -> anyhow::Result<()> {
    let sv = sr.subject_version(s)?;
    let reg = &sr.reg;
    let info = reg
        .version(&sv.subject, sv.version, deleted)
        .await
        .map_err(|e| not_found_hint(e, &sv.subject))?;
    let num = Version::Number(info.version);
    let (versions, compat, mode, refby) = tokio::join!(
        reg.versions(&sv.subject, deleted),
        reg.compatibility_level(Some(&sv.subject), true),
        reg.mode(Some(&sv.subject), true),
        reg.referenced_by(&sv.subject, num),
    );
    let d = Described {
        info: SubjectVersionInfo {
            metadata: info.metadata.as_ref().map(display_metadata),
            rule_set: info.rule_set.as_ref().map(display_rules),
            ..(*info).clone()
        },
        context: sv.subject.context.clone(),
        versions: versions.unwrap_or_default(),
        compatibility: compat.ok(),
        mode: mode.ok(),
        referenced_by: refby.unwrap_or_default(),
    };
    let out = sr.out();
    if !is_human(out) {
        out.object(&d, |_| Ok(()))?;
        return Ok(());
    }
    let mut w = std::io::stdout().lock();
    if !out.tty {
        // Piped: the schema text exactly as registered, e.g. for "> x.avsc".
        writeln!(w, "{}", d.info.schema)?;
        return Ok(());
    }
    let i = &d.info;
    let title = format!(
        "v{} · id {} · {}{}",
        i.version,
        i.id,
        i.schema_type,
        if i.deleted { " · deleted" } else { "" }
    );
    heading(out, &mut w, &i.subject, &title)?;
    let mut kv: Vec<(&str, String)> = vec![("Versions", join(&d.versions))];
    if let Some(g) = &i.guid {
        kv.push(("GUID", g.clone()));
    }
    if let Some(c) = &d.compatibility {
        kv.push(("Compat", c.clone()));
    }
    if let Some(m) = &d.mode {
        kv.push(("Mode", m.clone()));
    }
    for r in &i.references {
        kv.push((
            "Reference",
            format!("{} → {}@{}", r.name, r.subject, r.version),
        ));
    }
    if !d.referenced_by.is_empty() {
        kv.push(("Used by", format!("schema ids {}", join(&d.referenced_by))));
    }
    if let Some(m) = &i.metadata {
        kv.push(("Metadata", m.to_string()));
    }
    if let Some(r) = &i.rule_set {
        kv.push(("Rules", format!("{r} (shown, not executed by kaf)")));
    }
    key_values(out, &mut w, &kv)?;
    writeln!(w)?;
    writeln!(w, "{}", render_schema(out, i.schema_type, &i.schema))?;
    Ok(())
}

// ---- versions ----

#[derive(Serialize)]
struct VersionRow {
    subject: String,
    version: i32,
    id: i32,
    schema_type: SchemaType,
    references: usize,
    deleted: bool,
}

/// Active (not soft-deleted) versions of a subject. Only "not found" means
/// there are none; any other failure is an error, so a transient registry
/// problem cannot mark live versions as deleted.
pub(super) async fn active_versions(
    reg: &RegistryClient,
    subject: &Subject,
) -> anyhow::Result<Vec<i32>> {
    absent_is_empty(reg.versions(subject, false).await)
        .map_err(|e| not_found_hint(e, subject).context("cannot list the active versions"))
}

fn absent_is_empty(r: Result<Vec<i32>, RegistryError>) -> Result<Vec<i32>, RegistryError> {
    match r {
        Err(e) if e.is_not_found() => Ok(Vec::new()),
        other => other,
    }
}

async fn versions(sr: &Sr<'_>, s: &str, deleted: bool) -> anyhow::Result<()> {
    let subject = sr.subject(s);
    let reg = &sr.reg;
    let all = reg
        .versions(&subject, deleted)
        .await
        .map_err(|e| not_found_hint(e, &subject))?;
    let active: BTreeSet<i32> = if deleted {
        active_versions(reg, &subject).await?.into_iter().collect()
    } else {
        all.iter().copied().collect()
    };
    let rows: Vec<VersionRow> = stream::iter(all)
        .map(|v| {
            let subject = &subject;
            let is_deleted = !active.contains(&v);
            async move {
                let i = reg.version(subject, Version::Number(v), is_deleted).await?;
                Ok::<_, RegistryError>(VersionRow {
                    subject: subject.qualified(),
                    version: i.version,
                    id: i.id,
                    schema_type: i.schema_type,
                    references: i.references.len(),
                    deleted: is_deleted,
                })
            }
        })
        .buffered(CONCURRENCY)
        .try_collect()
        .await?;
    let mut t = Table::new(vec![
        Column::right("VERSION"),
        Column::right("ID"),
        Column::left("TYPE"),
        Column::right("REFS").priority(1),
        Column::left("DELETED").priority(2),
    ]);
    for r in &rows {
        let style = if r.deleted {
            Style::Muted
        } else {
            Style::Normal
        };
        t.row(vec![
            Cell::int(r.version.into()).style(style),
            Cell::int(r.id.into()).style(style),
            Cell::text(r.schema_type.as_str()).style(type_style(r.schema_type)),
            Cell::int(r.references as i64),
            Cell::text(r.deleted.to_string())
                .human(if r.deleted { "deleted" } else { "" })
                .style(Style::Warn),
        ]);
    }
    sr.out().list(&rows, t, |r| r.version.to_string())?;
    Ok(())
}

// ---- get ----

#[derive(Serialize)]
struct GotSchema {
    id: Option<i32>,
    guid: Option<String>,
    context: String,
    schema_type: SchemaType,
    schema: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    references: Vec<Reference>,
    #[serde(skip_serializing_if = "Option::is_none")]
    metadata: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rule_set: Option<Value>,
    used_by: Vec<SubjectVersionRef>,
}

async fn get(sr: &Sr<'_>, id: &str) -> anyhow::Result<()> {
    let reg = &sr.reg;
    let (schema, context, num, guid) = if let Some(g) = id.strip_prefix("guid:") {
        let g = uuid::Uuid::parse_str(g).map_err(|e| anyhow!("invalid GUID {g:?}: {e}"))?;
        let (context, s) = Compiled::guid_in_context(reg, g, &sr.id_context()).await?;
        let num = s.id;
        (s, context, num, Some(g.to_string()))
    } else {
        let n: i32 = id
            .strip_prefix("id:")
            .unwrap_or(id)
            .parse()
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| {
                anyhow!("invalid schema reference {id:?}: expected id:N or guid:UUID")
            })?;
        let ctx = sr.id_context();
        let s = reg.schema_by_id(&ctx, n).await.map_err(|e| {
            if e.is_not_found() {
                let message = format!("{e}; schema IDs are unique per context, try --context");
                crate::exit::with_message(e, message)
            } else {
                e.into()
            }
        })?;
        let guid = s.guid.clone();
        (s, ctx, Some(n), guid)
    };
    let used_by = match num {
        Some(n) => reg.subjects_for_id(&context, n).await.unwrap_or_else(|e| {
            eprintln!("warning: cannot list subjects for schema ID {n} in {context}: {e}");
            Vec::new()
        }),
        None => {
            eprintln!(
                "warning: no verified numeric ID for {id} in {context}; cannot list subjects"
            );
            Vec::new()
        }
    };
    let g = GotSchema {
        id: num,
        guid,
        context,
        schema_type: schema.schema_type,
        schema: schema.schema.clone(),
        references: schema.references.clone(),
        metadata: schema.metadata.as_ref().map(display_metadata),
        rule_set: schema.rule_set.as_ref().map(display_rules),
        used_by,
    };
    let out = sr.out();
    if !is_human(out) {
        out.object(&g, |_| Ok(()))?;
        return Ok(());
    }
    let mut w = std::io::stdout().lock();
    if !out.tty {
        writeln!(w, "{}", g.schema)?;
        return Ok(());
    }
    let title = match (g.id, &g.guid) {
        (Some(i), _) => format!("schema id {i}"),
        (None, Some(gu)) => format!("schema guid {gu}"),
        _ => "schema".into(),
    };
    heading(out, &mut w, &title, g.schema_type.as_str())?;
    let mut kv = Vec::new();
    if let (Some(_), Some(gu)) = (g.id, &g.guid) {
        kv.push(("GUID", gu.clone()));
    }
    if g.context != DEFAULT_CONTEXT {
        kv.push(("Context", g.context.clone()));
    }
    kv.push((
        "Used by",
        if g.used_by.is_empty() {
            "-".into()
        } else {
            g.used_by
                .iter()
                .map(|v| format!("{}@{}", v.subject, v.version))
                .collect::<Vec<_>>()
                .join(", ")
        },
    ));
    if let Some(m) = &g.metadata {
        kv.push(("Metadata", m.to_string()));
    }
    if let Some(r) = &g.rule_set {
        kv.push(("Rules", format!("{r} (shown, not executed by kaf)")));
    }
    for r in &g.references {
        kv.push((
            "Reference",
            format!("{} → {}@{}", r.name, r.subject, r.version),
        ));
    }
    key_values(out, &mut w, &kv)?;
    writeln!(w)?;
    writeln!(w, "{}", render_schema(out, g.schema_type, &g.schema))?;
    Ok(())
}

// ---- register / check ----

/// Reads a schema file, infers its type and resolves --ref arguments.
async fn load_schema(sr: &Sr<'_>, a: &SchemaFileArgs) -> anyhow::Result<NewSchema> {
    let text = std::fs::read_to_string(&a.file)
        .with_context(|| format!("cannot read {}", a.file.display()))?;
    let schema_type = match a.schema_type {
        Some(t) => t,
        None => infer_type(&a.file, &text)?,
    };
    let mut references = Vec::new();
    for r in &a.refs {
        let (name, target) = r
            .split_once('=')
            .ok_or_else(|| anyhow!("invalid --ref {r:?}: expected NAME=SUBJECT[@VERSION]"))?;
        let sv = sr.subject_version(target)?;
        let version = match sv.version {
            Version::Number(n) => n,
            Version::Latest => {
                sr.reg
                    .version(&sv.subject, Version::Latest, false)
                    .await
                    .map_err(|e| not_found_hint(e, &sv.subject))?
                    .version
            }
        };
        references.push(Reference {
            name: name.to_string(),
            subject: sv.subject.qualified(),
            version,
        });
    }
    let schema = NewSchema {
        schema_type,
        schema: text,
        references,
        ..Default::default()
    };
    // Compile locally first: precise errors with positions instead of a bare 422.
    let what = a.file.display().to_string();
    match Compiled::from_registry(
        &sr.reg,
        schema_type,
        &schema.schema,
        &schema.references,
        &sr.id_context(),
        &what,
    )
    .await
    {
        Ok(_) => Ok(schema),
        Err(CodecError::Registry(e)) => Err(e.into()),
        Err(e) => Err(anyhow!("{e}")),
    }
}

pub(crate) fn infer_type(path: &Path, text: &str) -> anyhow::Result<SchemaType> {
    match path
        .extension()
        .and_then(|e| e.to_str())
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("avsc") => return Ok(SchemaType::Avro),
        Some("proto") => return Ok(SchemaType::Protobuf),
        _ => {}
    }
    let undecided = || {
        anyhow!(
            "cannot tell the schema type of {}; pass --type avro|protobuf|json",
            path.display()
        )
    };
    let v: Value = match serde_json::from_str(text) {
        Ok(v) => v,
        Err(_) if text.contains("syntax") || text.contains("message ") => {
            return Ok(SchemaType::Protobuf);
        }
        Err(_) => return Err(undecided()),
    };
    match &v {
        Value::Object(o)
            if o.contains_key("$schema")
                || o.contains_key("properties")
                || o.contains_key("$id") =>
        {
            Ok(SchemaType::Json)
        }
        Value::Object(o) => match o.get("type").and_then(Value::as_str) {
            Some("record" | "enum" | "fixed") => Ok(SchemaType::Avro),
            Some("object") => Ok(SchemaType::Json),
            _ => Err(undecided()),
        },
        Value::Array(_) => Ok(SchemaType::Avro),
        _ => Err(undecided()),
    }
}

#[derive(Serialize)]
struct RegisterResult {
    subject: String,
    id: Option<i32>,
    version: Option<i32>,
    #[serde(skip_serializing_if = "Option::is_none")]
    guid: Option<String>,
    schema_type: SchemaType,
    /// The identical schema was already registered (nothing changed).
    existing: bool,
    dry_run: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    compatibility: Option<Compatibility>,
}

async fn register(sr: &Sr<'_>, s: &str, a: &SchemaFileArgs, dry_run: bool) -> anyhow::Result<()> {
    let subject = sr.subject(s);
    if !dry_run {
        ensure_writable(sr.ctx)?;
    }
    let schema = load_schema(sr, a).await?;
    let existing = match sr.reg.lookup(&subject, &schema, a.normalize).await {
        Ok(v) => Some(v),
        Err(e) if e.is_not_found() => None,
        Err(e) => return Err(e.into()),
    };
    let mut res = RegisterResult {
        subject: subject.qualified(),
        id: existing.as_ref().map(|v| v.id),
        version: existing.as_ref().map(|v| v.version),
        guid: existing.as_ref().and_then(|v| v.guid.clone()),
        schema_type: schema.schema_type,
        existing: existing.is_some(),
        dry_run,
        compatibility: None,
    };
    if dry_run {
        if existing.is_none() {
            res.compatibility =
                Some(compatibility(sr, &subject, Version::Latest, &schema, a.normalize).await?);
        }
    } else if existing.is_none() {
        let r = sr.reg.register(&subject, &schema, a.normalize).await?;
        res.id = Some(r.id);
        res.guid = r.guid.clone();
        res.version = sr
            .reg
            .registration_version(&subject, &schema, a.normalize, &r)
            .await
            .ok();
    }
    let out = sr.out();
    out.object(&res, |w| {
        let v = res
            .version
            .map(|v| format!("version {v}"))
            .unwrap_or_else(|| "a new version".into());
        let id = res.id.map(|i| format!(" (id {i})")).unwrap_or_default();
        match (res.existing, dry_run, &res.compatibility) {
            (true, _, _) => writeln!(
                w,
                "{} already has this schema as {v}{id}; nothing to do",
                res.subject
            ),
            (false, true, Some(c)) if c.is_compatible => writeln!(
                w,
                "{} would register {} as a new version (compatible)",
                out.paint("✓", Style::Good),
                res.subject
            ),
            (false, true, Some(c)) => {
                writeln!(
                    w,
                    "{} {} would reject this schema as incompatible:",
                    out.paint("✗", Style::Bad),
                    res.subject
                )?;
                for m in &c.messages {
                    writeln!(w, "  - {m}")?;
                }
                Ok(())
            }
            _ => writeln!(
                w,
                "{} registered {} {v}{id}",
                out.paint("✓", Style::Good),
                res.subject
            ),
        }
    })?;
    if let Some(c) = &res.compatibility
        && !c.is_compatible
    {
        bail!("schema is not compatible with {}", res.subject);
    }
    Ok(())
}

/// Compatibility against a version; a subject without versions accepts anything.
async fn compatibility(
    sr: &Sr<'_>,
    subject: &Subject,
    version: Version,
    schema: &NewSchema,
    normalize: bool,
) -> anyhow::Result<Compatibility> {
    match sr
        .reg
        .check_compatibility(subject, version, schema, normalize)
        .await
    {
        Ok(c) => Ok(c),
        Err(e) if e.error_code() == Some(40401) && version == Version::Latest => {
            Ok(Compatibility {
                is_compatible: true,
                messages: vec![format!(
                    "subject {subject} has no versions yet; any schema is accepted"
                )],
            })
        }
        Err(e) => Err(not_found_hint(e, subject)),
    }
}

#[derive(Serialize)]
struct CheckResult {
    subject: String,
    version: String,
    #[serde(flatten)]
    result: Compatibility,
}

async fn check(sr: &Sr<'_>, s: &str, a: &SchemaFileArgs) -> anyhow::Result<()> {
    let sv = sr.subject_version(s)?;
    let schema = load_schema(sr, a).await?;
    let result = compatibility(sr, &sv.subject, sv.version, &schema, a.normalize).await?;
    let res = CheckResult {
        subject: sv.subject.qualified(),
        version: sv.version.to_string(),
        result,
    };
    let out = sr.out();
    out.object(&res, |w| {
        if res.result.is_compatible {
            writeln!(
                w,
                "{} compatible with {}@{}",
                out.paint("✓", Style::Good),
                res.subject,
                res.version
            )?;
        } else {
            writeln!(
                w,
                "{} not compatible with {}@{}:",
                out.paint("✗", Style::Bad),
                res.subject,
                res.version
            )?;
        }
        for m in &res.result.messages {
            writeln!(w, "  - {m}")?;
        }
        Ok(())
    })?;
    if !res.result.is_compatible {
        bail!(
            "schema is not compatible with {}@{}",
            res.subject,
            res.version
        );
    }
    Ok(())
}

// ---- diff ----

#[derive(Serialize)]
struct DiffSide {
    subject: String,
    version: i32,
    id: i32,
}

#[derive(Serialize)]
struct DiffResult {
    from: DiffSide,
    to: DiffSide,
    identical: bool,
    unified: String,
}

async fn diff(sr: &Sr<'_>, from: &str, to: Option<&str>) -> anyhow::Result<()> {
    let a = sr.subject_version(from)?;
    let reg = &sr.reg;
    let fetch = |sv: SubjectVersion| async move {
        reg.version(&sv.subject, sv.version, true)
            .await
            .map_err(|e| not_found_hint(e, &sv.subject))
    };
    let (ai, bi) = match to {
        Some(t) => {
            // A bare number or "latest" is another version of the same subject.
            let b = if t.parse::<i32>().is_ok() || t == "latest" {
                SubjectVersion {
                    subject: a.subject.clone(),
                    version: t.parse().map_err(|e: String| anyhow!(e))?,
                }
            } else {
                sr.subject_version(t)?
            };
            (fetch(a).await?, fetch(b).await?)
        }
        None => {
            let subject = a.subject.clone();
            let bi = fetch(a).await?;
            let prev = reg
                .versions(&subject, false)
                .await?
                .into_iter()
                .filter(|v| *v < bi.version)
                .max()
                .ok_or_else(|| {
                    anyhow!(
                        "{subject}@{} has no previous version to compare with",
                        bi.version
                    )
                })?;
            let ai = fetch(SubjectVersion {
                subject,
                version: Version::Number(prev),
            })
            .await?;
            (ai, bi)
        }
    };
    let ta = diffable(ai.schema_type, &ai.schema);
    let tb = diffable(bi.schema_type, &bi.schema);
    let la = format!("{}@{}", ai.subject, ai.version);
    let lb = format!("{}@{}", bi.subject, bi.version);
    let unified = similar::TextDiff::from_lines(&ta, &tb)
        .unified_diff()
        .context_radius(3)
        .header(&la, &lb)
        .to_string();
    let res = DiffResult {
        from: DiffSide {
            subject: ai.subject.clone(),
            version: ai.version,
            id: ai.id,
        },
        to: DiffSide {
            subject: bi.subject.clone(),
            version: bi.version,
            id: bi.id,
        },
        identical: ta == tb,
        unified,
    };
    let out = sr.out();
    out.object(&res, |w| {
        if res.identical {
            if out.tty {
                writeln!(
                    w,
                    "{la} and {lb} are identical (ids {} and {})",
                    res.from.id, res.to.id
                )?;
            }
            return Ok(());
        }
        for line in res.unified.lines() {
            let style = if line.starts_with("+++") || line.starts_with("---") {
                Style::Strong
            } else if line.starts_with('+') {
                Style::Good
            } else if line.starts_with('-') {
                Style::Bad
            } else if line.starts_with("@@") {
                Style::Accent
            } else {
                Style::Normal
            };
            writeln!(w, "{}", out.paint(line, style))?;
        }
        Ok(())
    })?;
    Ok(())
}

/// Structural form for diffs: JSON schemas pretty-printed (formatting-only
/// changes vanish), Protobuf text as is.
fn diffable(t: SchemaType, text: &str) -> String {
    let mut s = match t {
        SchemaType::Avro | SchemaType::Json => match serde_json::from_str::<Value>(text) {
            Ok(v) => serde_json::to_string_pretty(&v).unwrap_or_else(|_| text.to_string()),
            Err(_) => text.to_string(),
        },
        SchemaType::Protobuf => text.to_string(),
    };
    if !s.ends_with('\n') {
        s.push('\n');
    }
    s
}

// ---- compat / mode ----

#[derive(Serialize)]
struct Setting {
    /// Subject, or null for the global/context level.
    subject: Option<String>,
    context: String,
    value: String,
    /// Where the effective value is set: subject, context or global.
    source: String,
}

#[derive(Clone, Copy)]
enum SettingKind {
    Compat,
    Mode,
}

fn validate_choice(
    v: Option<String>,
    choices: &[&str],
    what: &str,
) -> anyhow::Result<Option<String>> {
    v.map(|l| {
        let up = l.to_ascii_uppercase();
        if choices.contains(&up.as_str()) {
            Ok(up)
        } else {
            Err(anyhow!(
                "unknown {what} {l:?}; expected one of {}",
                choices.join(", ")
            ))
        }
    })
    .transpose()
}

async fn compat(
    sr: &Sr<'_>,
    subject: Option<&str>,
    set: Option<String>,
    unset: bool,
) -> anyhow::Result<()> {
    let set = validate_choice(set, COMPAT_LEVELS, "compatibility level")?;
    setting(sr, SettingKind::Compat, subject, set, unset, false).await
}

async fn mode(
    sr: &Sr<'_>,
    subject: Option<&str>,
    set: Option<String>,
    unset: bool,
    force: bool,
) -> anyhow::Result<()> {
    let set = validate_choice(set, MODES, "mode")?;
    setting(sr, SettingKind::Mode, subject, set, unset, force).await
}

async fn read_setting(
    reg: &RegistryClient,
    kind: SettingKind,
    target: Option<&Subject>,
    inherit: bool,
) -> Result<String, RegistryError> {
    match kind {
        SettingKind::Compat => reg.compatibility_level(target, inherit).await,
        SettingKind::Mode => reg.mode(target, inherit).await,
    }
}

async fn setting(
    sr: &Sr<'_>,
    kind: SettingKind,
    subject: Option<&str>,
    set: Option<String>,
    unset: bool,
    force: bool,
) -> anyhow::Result<()> {
    let reg = &sr.reg;
    // Without a subject: the context level with a context, else global.
    let target = match subject {
        Some(s) => Some(sr.subject(s)),
        None => sr.context.as_deref().map(Subject::context_root),
    };
    let level = |t: Option<&Subject>| match t {
        Some(s) if !s.name.is_empty() => "subject",
        Some(s) if !s.is_default_context() => "context",
        _ => "global",
    };
    let what = match kind {
        SettingKind::Compat => "compatibility",
        SettingKind::Mode => "mode",
    };
    if set.is_some() || unset {
        ensure_writable(sr.ctx)?;
    }
    let (value, source) = if let Some(v) = &set {
        let value = match kind {
            SettingKind::Compat => reg.set_compatibility_level(target.as_ref(), v).await?,
            SettingKind::Mode => reg.set_mode(target.as_ref(), v, force).await?,
        };
        (value, level(target.as_ref()))
    } else {
        if unset && let Some(t) = &target {
            let r = match kind {
                SettingKind::Compat => reg.delete_compatibility_level(t).await,
                SettingKind::Mode => reg.delete_mode(t).await,
            };
            match r {
                Ok(()) => {}
                Err(e) if e.is_not_found() => {}
                Err(e) => return Err(e.into()),
            }
        }
        // The effective value and where it comes from.
        match read_setting(reg, kind, target.as_ref(), false).await {
            Ok(v) => (v, level(target.as_ref())),
            Err(e) if e.is_not_found() && target.is_some() => {
                match read_setting(reg, kind, target.as_ref(), true).await {
                    Ok(v) => (v, "global"),
                    Err(e) if e.is_not_found() => {
                        (read_setting(reg, kind, None, false).await?, "global")
                    }
                    Err(e) => return Err(e.into()),
                }
            }
            Err(e) => return Err(e.into()),
        }
    };
    let res = Setting {
        subject: target
            .as_ref()
            .filter(|t| !t.name.is_empty())
            .map(Subject::qualified),
        context: target
            .as_ref()
            .map(|t| t.context.clone())
            .unwrap_or_else(|| DEFAULT_CONTEXT.into()),
        value,
        source: source.to_string(),
    };
    let out = sr.out();
    out.object(&res, |w| {
        let scope = match &res.subject {
            Some(s) => s.clone(),
            None if res.context != DEFAULT_CONTEXT => format!("context {}", res.context),
            None => "global".into(),
        };
        if set.is_some() {
            writeln!(
                w,
                "{} {scope} {what} set to {}",
                out.paint("✓", Style::Good),
                out.paint(&res.value, Style::Strong)
            )
        } else if !out.tty {
            writeln!(w, "{}", res.value)
        } else {
            let inherited = res.subject.is_some() && res.source != "subject";
            let note = if inherited {
                out.paint(&format!(" (inherited from {})", res.source), Style::Muted)
            } else {
                String::new()
            };
            writeln!(
                w,
                "{scope} {what}: {}{note}",
                out.paint(&res.value, Style::Strong)
            )
        }
    })?;
    Ok(())
}

// ---- delete ----

#[derive(Serialize)]
struct DeleteResult {
    subject: String,
    versions: Vec<i32>,
    permanent: bool,
    dry_run: bool,
}

async fn delete(sr: &Sr<'_>, s: &str, permanent: bool, dry_run: bool) -> anyhow::Result<()> {
    let sv = sr.subject_version(s)?;
    let subject = &sv.subject;
    let reg = &sr.reg;
    let all = reg
        .versions(subject, true)
        .await
        .map_err(|e| not_found_hint(e, subject))?;
    let active: Vec<i32> = match reg.versions(subject, false).await {
        Ok(v) => v,
        Err(e) if e.is_not_found() => Vec::new(),
        Err(e) => return Err(e.into()),
    };
    // A version was given when parsing consumed an "@VERSION" suffix.
    let explicit = sv.subject.name != Subject::parse(s, sr.context.as_deref()).name;
    let targets: Vec<i32> = if explicit {
        let v = match sv.version {
            Version::Number(n) => n,
            Version::Latest => *active
                .iter()
                .max()
                .ok_or_else(|| anyhow!("subject {subject} has no active versions"))?,
        };
        if !all.contains(&v) {
            bail!(
                "subject {subject} has no version {v}; run 'kaf schema versions {subject} --deleted'"
            );
        }
        if !permanent && !active.contains(&v) {
            bail!("{subject}@{v} is already soft-deleted; use --permanent to remove it for good");
        }
        vec![v]
    } else if permanent {
        all.clone()
    } else {
        if active.is_empty() {
            bail!(
                "subject {subject} is already soft-deleted; use --permanent to remove it for good"
            );
        }
        active.clone()
    };
    let plural = if targets.len() == 1 { "" } else { "s" };
    let list = join(&targets);
    let how = if permanent {
        "permanently delete"
    } else {
        "soft-delete"
    };
    let res = DeleteResult {
        subject: subject.qualified(),
        versions: targets.clone(),
        permanent,
        dry_run,
    };
    let out = sr.out();
    if dry_run {
        out.object(&res, |w| {
            writeln!(w, "Would {how} {subject} version{plural} {list}")
        })?;
        return Ok(());
    }
    ensure_writable(sr.ctx)?;
    let mut question = format!("{how} {subject} version{plural} {list}?");
    question[..1].make_ascii_uppercase();
    if !confirm(&question, sr.ctx.yes)? {
        eprintln!("Aborted.");
        return Ok(());
    }
    if explicit {
        let v = Version::Number(targets[0]);
        if permanent && active.contains(&targets[0]) {
            reg.delete_version(subject, v, false).await?;
        }
        reg.delete_version(subject, v, permanent).await?;
    } else {
        if permanent && !active.is_empty() {
            reg.delete_subject(subject, false).await?;
        }
        reg.delete_subject(subject, permanent).await?;
    }
    out.object(&res, |w| {
        let kind = if permanent {
            "permanently deleted"
        } else {
            "soft-deleted (recoverable until deleted with --permanent)"
        };
        writeln!(
            w,
            "{} {subject} version{plural} {list} {kind}",
            out.paint("✓", Style::Good)
        )
    })?;
    Ok(())
}

// ---- contexts / for-topic ----

#[derive(Serialize)]
struct ContextRow {
    context: String,
    default: bool,
}

async fn contexts(sr: &Sr<'_>) -> anyhow::Result<()> {
    let rows: Vec<ContextRow> = sr
        .reg
        .contexts()
        .await?
        .into_iter()
        .map(|c| ContextRow {
            default: c == DEFAULT_CONTEXT,
            context: c,
        })
        .collect();
    let mut t = Table::new(vec![Column::left("CONTEXT"), Column::left("DEFAULT")]);
    for r in &rows {
        t.row(vec![
            Cell::text(r.context.clone()),
            Cell::text(r.default.to_string())
                .human(if r.default { "default" } else { "" })
                .style(Style::Muted),
        ]);
    }
    sr.out().list(&rows, t, |r| r.context.clone())?;
    Ok(())
}

#[derive(Serialize)]
struct TopicSubject {
    subject: String,
    role: &'static str,
    strategy: &'static str,
    version: i32,
    id: i32,
    schema_type: SchemaType,
    /// Records of the sample that use this schema (null: found by name only).
    #[serde(skip_serializing_if = "Option::is_none")]
    records: Option<u64>,
    /// How it was found: `sample` (used by sampled records) or `name`.
    found_by: &'static str,
}

/// Where a schema ID of a sampled record was found.
type Seen = BTreeMap<(&'static str, SchemaId), u64>;

/// Reads the last `n` offsets of every partition and counts the schema IDs
/// of keys and values (headers and prefixes), without decoding anything.
async fn sample_ids(ctx: &Ctx, topic: &str, n: u64) -> anyhow::Result<(Seen, u64)> {
    use kaf_core::client::{ConsumeOptions, StartOffset};
    use kaf_core::codec::wire;
    let client = ctx.connect().await?;
    let mut stream = client
        .consume(&ConsumeOptions {
            topic: topic.to_string(),
            partitions: None,
            start: StartOffset::Tail(i64::try_from(n).unwrap_or(i64::MAX)),
            follow: false,
            read_committed: false,
        })
        .await?;
    let mut seen = Seen::new();
    let mut records = 0u64;
    'read: while let Some(batch) = stream.next_batch().await? {
        for r in batch {
            records += 1;
            let headers: Vec<(&str, Option<&[u8]>)> = r
                .headers
                .iter()
                .map(|h| (h.key.as_str(), h.value.as_deref()))
                .collect();
            for (role, bytes, is_key) in [("key", &r.key, true), ("value", &r.value, false)] {
                if let Some(b) = bytes
                    && let wire::Prefix::Registry(f) = wire::find_frame(&headers, b, is_key)
                {
                    *seen.entry((role, f.id)).or_default() += 1;
                }
            }
            if records >= n {
                break 'read;
            }
        }
    }
    let _ = stream.close().await;
    Ok((seen, records))
}

fn sample_summary(sampled: u64, framed: bool) -> String {
    let plural = if sampled == 1 { "" } else { "s" };
    let framing = if framed { "" } else { ", none registry-framed" };
    format!("{sampled} record{plural} sampled{framing}")
}

async fn for_topic(sr: &Sr<'_>, topic: &str, sample: u64) -> anyhow::Result<()> {
    let reg = &sr.reg;
    let strategy_of = |bare: &str, role: &str| -> &'static str {
        if bare == format!("{topic}-{role}") {
            "topic"
        } else if bare.starts_with(&format!("{topic}-")) {
            "topic-record"
        } else {
            "record"
        }
    };
    let mut rows: Vec<TopicSubject> = Vec::new();

    // 1. Subjects of the schemas the records actually use.
    let mut sampled = 0;
    let mut framed = false;
    if sample > 0 {
        match sample_ids(sr.ctx, topic, sample).await {
            Ok((seen, n)) => {
                sampled = n;
                framed = !seen.is_empty();
                // Numeric and GUID frames can identify one subject version.
                // Count by verified local identity before listing subjects.
                let mut counts = BTreeMap::new();
                for ((role, id), count) in seen {
                    let ctx = sr.id_context();
                    let resolved = match id {
                        SchemaId::Id(i) => reg
                            .schema_by_id_in_context(&ctx, i)
                            .await
                            .map(|(ctx, s)| (ctx, Some(i), s.schema_type))
                            .map_err(CodecError::from),
                        SchemaId::Guid(g) => Compiled::guid_in_context(reg, g, &ctx)
                            .await
                            .map(|(ctx, s)| (ctx, s.id, s.schema_type)),
                    };
                    let (context, id_num, schema_type) = match resolved {
                        Ok((context, Some(n), ty)) => (context, n, ty),
                        Ok((context, None, _)) => {
                            eprintln!(
                                "warning: no verified numeric ID for schema {id} in {context}; cannot list subjects"
                            );
                            continue;
                        }
                        Err(e) => {
                            eprintln!("warning: cannot resolve schema {id} for {topic}: {e}");
                            continue;
                        }
                    };
                    let (_, total) = counts
                        .entry((role, context, id_num))
                        .or_insert((schema_type, 0u64));
                    *total += count;
                }
                for ((role, context, id_num), (schema_type, count)) in counts {
                    let id = SchemaId::Id(id_num);
                    let versions = match reg.subjects_for_id(&context, id_num).await {
                        Ok(v) => v,
                        Err(e) => {
                            eprintln!(
                                "warning: cannot list subjects for schema {id} in {context}: {e}"
                            );
                            continue;
                        }
                    };
                    // Subjects named after the topic win over other subjects sharing the schema.
                    let named: Vec<&SubjectVersionRef> = versions
                        .iter()
                        .filter(|v| {
                            Subject::parse(&v.subject, None)
                                .name
                                .starts_with(&format!("{topic}-"))
                        })
                        .collect();
                    let chosen: Vec<&SubjectVersionRef> = if named.is_empty() {
                        versions.iter().collect()
                    } else {
                        named
                    };
                    if chosen.is_empty() {
                        eprintln!(
                            "warning: records of {topic} use schema {id} but no subject has it"
                        );
                    }
                    for v in chosen {
                        let bare = Subject::parse(&v.subject, None).name;
                        rows.push(TopicSubject {
                            strategy: strategy_of(&bare, role),
                            subject: v.subject.clone(),
                            role,
                            version: v.version,
                            id: id_num,
                            schema_type,
                            records: Some(count),
                            found_by: "sample",
                        });
                    }
                }
            }
            Err(e) => eprintln!(
                "warning: cannot sample records of {topic} ({}); showing subjects found by name only",
                crate::exit::chain_message(&e)
            ),
        }
    }

    // 2. Subjects named after the topic that the sample did not show.
    let names = reg.subjects(sr.context.as_deref(), false).await?;
    let mut by_name: Vec<(String, &'static str)> = Vec::new();
    for n in names {
        let bare = Subject::parse(&n, None).name;
        if bare == format!("{topic}-key") {
            by_name.push((n, "key"));
        } else if bare == format!("{topic}-value") {
            by_name.push((n, "value"));
        } else if bare.starts_with(&format!("{topic}-")) {
            by_name.push((n, "record"));
        }
    }
    by_name.sort();
    for (n, role) in by_name {
        if rows.iter().any(|r| r.subject == n) {
            continue;
        }
        let bare = Subject::parse(&n, None).name;
        let v = reg
            .version(&Subject::parse(&n, None), Version::Latest, false)
            .await?;
        rows.push(TopicSubject {
            strategy: strategy_of(&bare, role),
            subject: n,
            role,
            version: v.version,
            id: v.id,
            schema_type: v.schema_type,
            records: None,
            found_by: "name",
        });
    }
    rows.sort_by(|a, b| (a.role, &a.subject, a.version).cmp(&(b.role, &b.subject, b.version)));

    if rows.is_empty() && is_human(sr.out()) {
        if std::io::stderr().is_terminal() {
            eprintln!(
                "No subjects found for topic {topic}: {}, and no subject is named {topic}-key, {topic}-value or {topic}-<record>.",
                sample_summary(sampled, framed)
            );
        }
        return Ok(());
    }
    let mut t = Table::new(vec![
        Column::left("SUBJECT"),
        Column::left("ROLE"),
        Column::left("TYPE"),
        Column::right("VERSION"),
        Column::right("ID"),
        Column::right("RECORDS"),
        Column::left("FOUND BY").priority(1),
        Column::left("STRATEGY").priority(2),
    ]);
    for r in &rows {
        t.row(vec![
            Cell::text(r.subject.clone()),
            Cell::text(r.role),
            Cell::text(r.schema_type.as_str()).style(type_style(r.schema_type)),
            Cell::int(r.version.into()),
            Cell::int(r.id.into()),
            match r.records {
                Some(n) => Cell::int(n as i64),
                None => Cell::text("").human("-").style(Style::Muted),
            },
            Cell::text(r.found_by).style(Style::Muted),
            Cell::text(r.strategy).style(Style::Muted),
        ]);
    }
    sr.out().list(&rows, t, |r| r.subject.clone())?;
    Ok(())
}

// ---- rendering helpers ----

/// Human rendering (no -o, or a table format).
fn is_human(out: &Out) -> bool {
    matches!(out.format, None | Some(Format::Table | Format::Wide))
}

fn type_style(t: SchemaType) -> Style {
    match t {
        SchemaType::Avro => Style::Accent,
        SchemaType::Protobuf => Style::Good,
        SchemaType::Json => Style::Warn,
    }
}

fn join(v: &[i32]) -> String {
    v.iter().map(i32::to_string).collect::<Vec<_>>().join(", ")
}

/// Pretty and (with colors) highlighted schema text.
fn render_schema(out: &Out, t: SchemaType, text: &str) -> String {
    match t {
        SchemaType::Avro | SchemaType::Json => {
            let pretty = serde_json::from_str::<Value>(text)
                .ok()
                .and_then(|v| serde_json::to_string_pretty(&v).ok())
                .unwrap_or_else(|| text.to_string());
            if out.color {
                highlight::json(out, &pretty)
            } else {
                pretty
            }
        }
        SchemaType::Protobuf => {
            let t = text.trim_end();
            if out.color {
                highlight::proto(out, t)
            } else {
                t.to_string()
            }
        }
    }
}

fn heading(out: &Out, w: &mut dyn Write, title: &str, right: &str) -> std::io::Result<()> {
    use unicode_width::UnicodeWidthStr;
    let width = out.width.unwrap_or(80).min(100);
    let gap = width.saturating_sub(title.width() + right.width()).max(3);
    writeln!(
        w,
        "{}{}{}",
        out.paint(title, Style::Strong),
        " ".repeat(gap),
        out.paint(right, Style::Muted)
    )?;
    writeln!(w, "{}", out.paint(&"─".repeat(width), Style::Muted))
}

fn key_values(out: &Out, w: &mut dyn Write, kv: &[(&str, String)]) -> std::io::Result<()> {
    let lw = kv.iter().map(|(k, _)| k.len()).max().unwrap_or(0);
    for (k, v) in kv {
        writeln!(
            w,
            " {}   {v}",
            out.paint(&format!("{k:<lw$}"), Style::Muted)
        )?;
    }
    Ok(())
}

fn not_found_hint(e: RegistryError, subject: &Subject) -> anyhow::Error {
    match e.error_code() {
        Some(40401) => {
            let message = format!(
                "{e}; run 'kaf schemas' to list subjects{}",
                if subject.is_default_context() {
                    ""
                } else {
                    " (with --context)"
                }
            );
            crate::exit::with_message(e, message)
        }
        Some(40402) => {
            let message = format!("{e}; run 'kaf schema versions {subject}'");
            crate::exit::with_message(e, message)
        }
        _ => e.into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn api(status: u16) -> RegistryError {
        RegistryError::Api {
            status,
            code: None,
            message: "x".into(),
            url: "u".into(),
        }
    }

    #[test]
    fn only_not_found_means_no_active_versions() {
        assert_eq!(absent_is_empty(Ok(vec![1, 2])).unwrap(), [1, 2]);
        assert!(absent_is_empty(Err(api(404))).unwrap().is_empty());
        for status in [429, 500, 503] {
            assert!(absent_is_empty(Err(api(status))).is_err(), "{status}");
        }
        let transport = RegistryError::Transport {
            url: "u".into(),
            message: "timeout".into(),
        };
        assert!(absent_is_empty(Err(transport)).is_err());
    }

    #[test]
    fn unresolved_frames_are_not_described_as_unframed() {
        assert_eq!(sample_summary(1, true), "1 record sampled");
        assert_eq!(
            sample_summary(2, false),
            "2 records sampled, none registry-framed"
        );
    }

    #[test]
    fn infers_schema_types() {
        let p = |n: &str| PathBuf::from(n);
        assert_eq!(infer_type(&p("a.avsc"), "").unwrap(), SchemaType::Avro);
        assert_eq!(infer_type(&p("a.proto"), "").unwrap(), SchemaType::Protobuf);
        assert_eq!(
            infer_type(&p("a.json"), r#"{"type":"record","name":"R","fields":[]}"#).unwrap(),
            SchemaType::Avro
        );
        assert_eq!(
            infer_type(&p("a.json"), r#"{"$schema":"x","type":"object"}"#).unwrap(),
            SchemaType::Json
        );
        assert_eq!(
            infer_type(&p("a.json"), r#"{"type":"object"}"#).unwrap(),
            SchemaType::Json
        );
        assert_eq!(
            infer_type(&p("a.txt"), "syntax = \"proto3\"; message M {}").unwrap(),
            SchemaType::Protobuf
        );
        assert!(infer_type(&p("a.json"), r#""string""#).is_err());
    }

    #[test]
    fn diffable_ignores_formatting() {
        assert_eq!(
            diffable(SchemaType::Avro, r#"{"type":"string"}"#),
            diffable(SchemaType::Avro, "{\n  \"type\" : \"string\"\n}")
        );
        assert!(diffable(SchemaType::Protobuf, "x").ends_with('\n'));
    }
}
