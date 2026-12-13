//! Schema Registry actions shared by the terminal and desktop clients.
//! Editors own the draft. The session worker validates it again, including
//! the cluster's write policy, before accessing files or the registry.

use std::fmt::Write as _;
use std::path::Path;

use kaf_codec::registry::{PreparedSchema, RegistryClient, RegistryError};
use kaf_codec::subject::normalize_context;
use kaf_codec::{CodecError, SchemaSelector, SchemaType, Subject, Version};

use crate::schema_file;
use crate::schema_registry::{display_metadata, display_rules};
use crate::schema_transfer;

pub const COMPAT_LEVELS: &[&str] = &[
    "BACKWARD",
    "BACKWARD_TRANSITIVE",
    "FORWARD",
    "FORWARD_TRANSITIVE",
    "FULL",
    "FULL_TRANSITIVE",
    "NONE",
];
pub const MODES: &[&str] = &["READWRITE", "READONLY", "READONLY_OVERRIDE", "IMPORT"];

/// A registry override. The two endpoints have different not-configured
/// codes; a missing resource or route is not an instruction to inherit.
#[derive(Clone, Copy)]
pub enum SettingKind {
    Compat,
    Mode,
}

impl SettingKind {
    fn unset(self, e: &RegistryError) -> bool {
        let code = match self {
            Self::Compat => 40408,
            Self::Mode => 40409,
        };
        e.is_not_found() && e.error_code() == Some(code)
    }

    /// Reset an override, including one that is already absent.
    pub async fn clear(self, reg: &RegistryClient, target: &Subject) -> Result<(), RegistryError> {
        let result = match self {
            Self::Compat => reg.delete_compatibility_level(target).await,
            Self::Mode => reg.delete_mode(target).await,
        };
        match result {
            Err(e) if self.unset(&e) => Ok(()),
            other => other,
        }
    }

    async fn read(
        self,
        reg: &RegistryClient,
        target: Option<&Subject>,
        inherit: bool,
    ) -> Result<String, RegistryError> {
        match self {
            Self::Compat => reg.compatibility_level(target, inherit).await,
            Self::Mode => reg.mode(target, inherit).await,
        }
    }

    /// Read only this level. None means the registry confirmed no override.
    pub async fn own(
        self,
        reg: &RegistryClient,
        target: Option<&Subject>,
    ) -> Result<Option<String>, RegistryError> {
        match self.read(reg, target, false).await {
            Err(e) if target.is_some() && self.unset(&e) => Ok(None),
            other => other.map(Some),
        }
    }

    /// Older registries can return the missing-override code despite
    /// defaultToGlobal. Retry the global level only in that case.
    pub async fn effective(
        self,
        reg: &RegistryClient,
        target: Option<&Subject>,
    ) -> Result<String, RegistryError> {
        match self.read(reg, target, true).await {
            Err(e) if target.is_some() && self.unset(&e) => self.read(reg, None, false).await,
            other => other,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActionKind {
    Lookup,
    Check,
    Register,
    Compatibility,
    Mode,
    Delete,
    Purge,
    Export,
    PlanImport,
    Import,
}

/// The fields of a single form, in the order returned by [ActionKind::fields].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaAction {
    pub kind: ActionKind,
    pub values: Vec<String>,
}

type Field = (&'static str, &'static str);
const SUBJECT: Field = ("Subject", "Name or :.context:name");
const FILE: Field = ("File", "Local .avsc, .proto or .json file");
const FORMAT: Field = (
    "Format",
    "avro, protobuf or json; blank uses file extension",
);
const REFS: Field = ("References", "name=subject@version, ... (optional)");
const NORMALIZE: Field = ("Normalize", "yes or no (default no)");
const SCOPE: Field = ("Scope", "subject, context or global");
const TARGET: Field = ("Target", "Subject, .context or global");
const CONFIRM: Field = ("Confirm", "Repeat the exact target");
const VERSION: Field = ("Version", "Positive number or all");
const DIR: Field = ("Directory", "Local schema backup directory");
const DEST: Field = ("Context", ".name or .; blank keeps original contexts");

impl ActionKind {
    pub const ALL: &'static [Self] = &[
        Self::Lookup,
        Self::Check,
        Self::Register,
        Self::Compatibility,
        Self::Mode,
        Self::Delete,
        Self::Purge,
        Self::Export,
        Self::PlanImport,
        Self::Import,
    ];

    pub fn title(self) -> &'static str {
        match self {
            Self::Lookup => "Look up schema",
            Self::Check => "Check compatibility",
            Self::Register => "Register schema",
            Self::Compatibility => "Set compatibility",
            Self::Mode => "Set mode",
            Self::Delete => "Soft-delete schema",
            Self::Purge => "Permanently delete schema",
            Self::Export => "Export schemas",
            Self::PlanImport => "Preview import",
            Self::Import => "Import schemas",
        }
    }

    pub fn writes_registry(self) -> bool {
        !matches!(
            self,
            Self::Lookup | Self::Check | Self::Export | Self::PlanImport
        )
    }

    pub fn fields(self) -> &'static [Field] {
        match self {
            Self::Lookup => &[
                ("Schema", "id:42 or guid:UUID"),
                ("Context", ".name or . for the default context"),
            ],
            Self::Check => &[
                SUBJECT,
                FILE,
                FORMAT,
                REFS,
                NORMALIZE,
                ("Version", "Number or latest (default)"),
            ],
            Self::Register => &[
                SUBJECT,
                FILE,
                FORMAT,
                REFS,
                NORMALIZE,
                ("Confirm", "Repeat the subject to register"),
            ],
            Self::Compatibility => &[
                SCOPE,
                TARGET,
                ("Level", "BACKWARD, FULL, NONE, FORWARD, … or inherit"),
                CONFIRM,
            ],
            Self::Mode => &[
                SCOPE,
                TARGET,
                ("Mode", "READWRITE, READONLY, IMPORT, … or inherit"),
                ("Force", "Allow IMPORT on a nonempty target? yes or no"),
                CONFIRM,
            ],
            Self::Delete => &[
                SUBJECT,
                VERSION,
                ("Confirm", "Repeat the subject to soft-delete"),
            ],
            Self::Purge => &[
                SUBJECT,
                VERSION,
                ("Confirm", "Repeat the subject to purge deleted versions"),
            ],
            Self::Export => &[
                DIR,
                ("Context", ".name or .; blank lists all contexts"),
                ("Pattern", "Subject glob (blank for all)"),
                ("Deleted", "Include deleted versions? yes or no"),
                ("Confirm", "Type export to save full contracts locally"),
            ],
            Self::PlanImport => &[DIR, DEST],
            Self::Import => &[
                DIR,
                DEST,
                ("Confirm", "Type import to register all active versions"),
            ],
        }
    }

    /// Registry lists already contain qualified subject names. When no name
    /// is selected, make the current context explicit and editable in the form.
    pub fn form(self, subject: Option<&str>, context: Option<&str>) -> SchemaAction {
        let mut values = vec![String::new(); self.fields().len()];
        let ctx = context.map(normalize_context);
        let name = subject.map(str::to_owned).unwrap_or_else(|| {
            ctx.as_deref()
                .filter(|c| *c != ".")
                .map_or_else(String::new, |c| format!(":{c}:"))
        });
        match self {
            Self::Lookup => {
                // Prefill the default only for an absent selection. Preserve an
                // explicitly blank field so submitting it requires a choice.
                if context != Some("") {
                    values[1] = ctx.unwrap_or_else(|| ".".into());
                }
            }
            Self::Export | Self::PlanImport | Self::Import => values[1] = ctx.unwrap_or_default(),
            Self::Mode | Self::Compatibility => {
                values[0] = "subject".into();
                values[1] = name;
            }
            _ => values[0] = name,
        }
        SchemaAction { kind: self, values }
    }
}

fn confirmed(actual: &str, expected: &str) -> Result<(), String> {
    if actual.is_empty() || actual != expected {
        return Err("Confirmation does not match. Check the target and try again.".into());
    }
    Ok(())
}

fn yes(text: &str) -> Result<bool, String> {
    match text.to_ascii_lowercase().as_str() {
        "yes" => Ok(true),
        "no" | "" => Ok(false),
        _ => Err("Enter yes or no.".into()),
    }
}

fn subject(name: &str) -> Result<Subject, String> {
    let target = Subject::parse_checked(name, None)?;
    if target.name.trim().is_empty() || name.trim() != name {
        return Err("Enter a subject name, not a context.".into());
    }
    Ok(target)
}

fn context(s: &str) -> Result<Option<&str>, String> {
    // Blank means all/original contexts in the transfer forms. A settings
    // target must be canonical so a default alias cannot become global.
    if s.is_empty() || (s.starts_with('.') && kaf_codec::subject::parse_context(s).is_ok()) {
        Ok(optional(s))
    } else {
        Err("Enter a context such as .billing or . for the default context.".into())
    }
}

fn codec_error(e: CodecError) -> String {
    match e {
        CodecError::Registry(e) => error(e),
        _ => e.to_string(),
    }
}

fn error(e: RegistryError) -> String {
    // Registry error bodies can echo schemas, rules and sensitive properties.
    match e {
        RegistryError::Api { status, code, .. } => {
            let hint = match status {
                401 | 403 => "Check registry credentials and permissions.",
                404 => "Check the context, subject and version.",
                409 => "Check the subject's compatibility level.",
                422 => "Check the schema, references and registry mode.",
                _ => "Check registry availability and settings.",
            };
            let code = code.map_or_else(String::new, |c| format!(", error {c}"));
            format!("Schema Registry request failed (HTTP {status}{code}). {hint}")
        }
        RegistryError::InvalidResponse { .. } => {
            "Unexpected registry response. Check the registry URL.".into()
        }
        _ => e.to_string(),
    }
}

impl SchemaAction {
    /// Call on the background worker with the *session's* write policy.
    pub async fn execute(&self, reg: &RegistryClient, read_only: bool) -> Result<String, String> {
        use ActionKind::*;
        if read_only && self.kind.writes_registry() {
            return Err("This cluster is read-only.".into());
        }
        if self.values.len() != self.kind.fields().len()
            || self.values.iter().any(|s| s.chars().any(char::is_control))
        {
            return Err("Invalid schema action. Use one line per field.".into());
        }
        let values = self.values.iter().map(String::as_str).collect::<Vec<_>>();
        match (self.kind, values.as_slice()) {
            (Lookup, [selector, ctx]) => {
                let ctx = context(ctx)?.ok_or("Enter a context; use . for the default context.")?;
                lookup(reg, selector, ctx).await
            }
            (Check | Register, [name, path, format, refs, normalize, last]) => {
                let target = subject(name)?;
                let normalize = yes(normalize)?;
                let version = if self.kind == Register {
                    confirmed(last, name)?;
                    None
                } else if last.is_empty() {
                    Some(Version::Latest)
                } else {
                    Some(last.parse::<Version>()?)
                };
                let schema = load_file(reg, &target, path, format, refs).await?;
                if let Some(version) = version {
                    match reg
                        .check_compatibility_prepared(&target, version, &schema, normalize)
                        .await
                    {
                        Ok(c) if c.is_compatible => {
                            Ok(format!("Compatible with {target}@{version}."))
                        }
                        Ok(c) => Ok(format!(
                            "Incompatible with {target}@{version}.\n{}",
                            c.messages.join("\n")
                        )),
                        Err(e) if e.is_subject_not_found() && version == Version::Latest => {
                            Ok(format!("No existing versions of {target}."))
                        }
                        Err(e) => Err(error(e)),
                    }
                } else {
                    let result = reg
                        .register_prepared(&target, &schema, normalize)
                        .await
                        .map_err(error)?;
                    let v = reg
                        .registration_version_prepared(&target, &schema, normalize, &result)
                        .await
                        .map_err(error)?
                        .map_or_else(String::new, |v| format!(" v{v}"));
                    let guid = result
                        .guid
                        .map_or_else(String::new, |g| format!(" · GUID {g}"));
                    Ok(format!("Registered {target}{v} · ID {}{guid}", result.id))
                }
            }
            (Mode | Compatibility, [scope, name, value, rest @ ..]) => {
                let (force, confirm) = match rest {
                    [force, confirm] => (yes(force)?, *confirm),
                    [confirm] => (false, *confirm),
                    _ => return Err("Incomplete setting.".into()),
                };
                setting(reg, self.kind, scope, name, value, force, confirm).await
            }
            (Delete | Purge, [name, version, confirm]) => {
                let target = subject(name)?;
                confirmed(confirm, name)?;
                let permanent = self.kind == Purge;
                let deleted = if *version == "all" {
                    reg.delete_subject(&target, permanent)
                        .await
                        .map_err(error)?
                } else {
                    let Version::Number(v) = version.parse::<Version>()? else {
                        return Err("Specify an exact version or all.".into());
                    };
                    vec![
                        reg.delete_version(&target, Version::Number(v), permanent)
                            .await
                            .map_err(error)?,
                    ]
                };
                let how = if permanent {
                    "Permanently deleted"
                } else {
                    "Soft-deleted"
                };
                Ok(format!("{how} {target} versions {deleted:?}."))
            }
            (Export, [dir, ctx, pattern, deleted, confirm]) => {
                confirmed(confirm, "export")?;
                let rows = schema_transfer::export(
                    reg,
                    context(ctx)?,
                    directory(dir)?,
                    optional(pattern),
                    yes(deleted)?,
                )
                .await
                .map_err(|e| e.to_string())?;
                Ok(format!(
                    "Exported {} versions to {dir}. Keep this directory private: backups contain full contracts.",
                    rows.len()
                ))
            }
            (PlanImport | Import, [dir, ctx, rest @ ..]) => {
                let preview = self.kind == PlanImport;
                if !preview {
                    confirmed(rest[0], "import")?;
                }
                let rows = schema_transfer::import(reg, context(ctx)?, directory(dir)?, preview)
                    .await
                    .map_err(|e| e.to_string())?;
                let mut summary = format!("{} active versions", rows.len());
                for r in rows.iter().take(100) {
                    let _ = write!(
                        summary,
                        "\n{} · {} (source v{})",
                        r.status, r.subject, r.source_version
                    );
                    if let Some(version) = r.version {
                        let _ = write!(summary, " → v{version}");
                    }
                }
                if rows.len() > 100 {
                    let _ = write!(summary, "\n… and {} more", rows.len() - 100);
                }
                Ok(summary)
            }
            _ => Err("Incomplete schema action.".into()),
        }
    }
}

fn optional(s: &str) -> Option<&str> {
    (!s.is_empty()).then_some(s)
}

fn directory(s: &str) -> Result<&Path, String> {
    if s.trim().is_empty() {
        return Err("Enter the backup directory.".into());
    }
    Ok(Path::new(s))
}

async fn setting(
    reg: &RegistryClient,
    kind: ActionKind,
    scope: &str,
    name: &str,
    value: &str,
    force: bool,
    confirm: &str,
) -> Result<String, String> {
    let target = match scope {
        "subject" => Some(subject(name)?),
        "context" if context(name)?.is_some() && name != "." => Some(Subject::context_root(name)),
        "global" if name == "global" => None,
        _ => {
            return Err(
                "Use a subject name, a named context (.name), or global as both scope and target."
                    .into(),
            );
        }
    };
    confirmed(confirm, name)?;
    let target = target.as_ref();
    let mode = kind == ActionKind::Mode;
    let choices = if mode { MODES } else { COMPAT_LEVELS };
    let value = value.to_ascii_uppercase();
    if force && value != "IMPORT" {
        return Err("Force applies only to IMPORT mode.".into());
    }
    if value == "INHERIT" {
        let t = target.ok_or("A global setting cannot inherit.")?;
        let setting = if mode {
            SettingKind::Mode
        } else {
            SettingKind::Compat
        };
        setting.clear(reg, t).await.map_err(error)?;
        return Ok(format!("{scope} {name} now inherits its setting."));
    }
    if !choices.contains(&value.as_str()) {
        return Err(format!("Choose {} or inherit.", choices.join(", ")));
    }
    let actual = if mode {
        reg.set_mode(target, &value, force).await
    } else {
        reg.set_compatibility_level(target, &value).await
    }
    .map_err(error)?;
    Ok(format!("{scope} {name}: {actual}"))
}

async fn lookup(reg: &RegistryClient, selector: &str, ctx: &str) -> Result<String, String> {
    let inspection = match SchemaSelector::parse(selector, None)? {
        SchemaSelector::Id(n) => reg.inspect_id(ctx, n).await.map_err(error)?,
        SchemaSelector::Guid(g) => reg.inspect_guid(g, ctx).await.map_err(codec_error)?,
        _ => return Err("Enter id:NUMBER or guid:UUID.".into()),
    };
    // The writer and owner list must be inspected together. A local conflict
    // is not a registry URL problem, and retrying this read is safe.
    let details = inspection.details().await.map_err(
        |_| "The schema or its subjects may have changed. Repeat the lookup to refresh them.",
    )?;
    let ctx = details.context;
    let schema = details.schema;
    let mut out = format!("{} · context {ctx}", schema.schema_type);
    if let Some(guid) = &schema.guid {
        let _ = write!(out, "\nGUID {guid}");
    }
    if let Some(id) = details.id {
        let _ = write!(out, "\nID {id}");
        match details.subjects {
            Ok(uses) => {
                for v in uses {
                    let _ = write!(out, "\n{}@{}", v.subject, v.version);
                }
            }
            Err(e) => {
                let _ = write!(out, "\nCannot list subjects: {}", error(e));
            }
        }
    } else {
        out.push_str("\nNo verified numeric ID in this context.");
    }
    for r in &schema.references {
        let _ = write!(out, "\n{} → {}@{}", r.name, r.subject, r.version);
    }
    if let Some(m) = &schema.metadata {
        let _ = write!(out, "\nMetadata: {}", display_metadata(m));
    }
    if let Some(r) = &schema.rule_set {
        let _ = write!(out, "\nRules: {}", display_rules(r));
    }
    let _ = write!(out, "\n\n{}", schema.schema);
    Ok(out)
}

async fn load_file(
    reg: &RegistryClient,
    target: &Subject,
    path: &str,
    format: &str,
    refs: &str,
) -> Result<PreparedSchema, String> {
    let file = std::path::PathBuf::from(path);
    let kind = if format.is_empty() {
        file.extension()
            .and_then(|x| x.to_str())
            .ok_or("Select a schema format.")?
            .parse::<SchemaType>()?
    } else {
        format.parse::<SchemaType>()?
    };
    let text = tokio::task::spawn_blocking(move || {
        if !file.is_file() {
            return Err("Choose a regular schema file.".to_owned());
        }
        std::fs::read_to_string(file).map_err(|e| format!("Cannot read schema file: {e}"))
    })
    .await
    .map_err(|_| "Cannot load schema file.")??;
    schema_file::prepare(
        reg,
        target,
        kind,
        text,
        refs.split_terminator(',').map(str::trim),
        path,
    )
    .await
    .map_err(|e| match e {
        schema_file::Error::Invalid(reason) => reason,
        schema_file::Error::Latest { source, .. } => error(source),
        schema_file::Error::Compile(source) => codec_error(source),
    })
}
