//! Back up or migrate Schema Registry subjects with all versions (RFC 0005).
//!
//! Layout: one directory per subject (file-name safe), one `v<N>.json` per
//! version with subject, version, id, type, schema, references, metadata and
//! rules. Import registers versions in order, references first, and rewrites
//! reference versions to the numbers the target registry assigned.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fs;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use kaf_codec::Compiled;
use kaf_codec::registry::{
    NewSchema, Reference, Registered, RegistryClient, RegistryError, SchemaType, SubjectVersionInfo,
};
use kaf_codec::subject::{Subject, Version, glob_match};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::schema_file::reference;
use crate::schema_registry::{display_metadata, display_rules};

#[derive(Debug, thiserror::Error)]
pub enum TransferError {
    #[error("{action}: {source}")]
    Registry {
        action: String,
        #[source]
        source: RegistryError,
    },
    #[error("cannot {action} {}: {source}", path.display())]
    File {
        action: &'static str,
        path: PathBuf,
        #[source]
        source: io::Error,
    },
    #[error("{0}")]
    Invalid(String),
    #[error("schema backup worker stopped; retry the transfer")]
    Worker,
}

use TransferError::Invalid;

fn file(action: &'static str, path: &Path) -> impl FnOnce(io::Error) -> TransferError {
    move |source| TransferError::File {
        action,
        path: path.into(),
        source,
    }
}

// A registry may echo a full contract in an error or malformed response. Keep
// the typed HTTP status and API code for front ends, but not the response text.
fn registry(action: String, mut source: RegistryError) -> TransferError {
    match &mut source {
        RegistryError::Api { message, .. } | RegistryError::InvalidResponse { message, .. } => {
            *message = "check the registry logs for details".into();
        }
        _ => {}
    }
    TransferError::Registry { action, source }
}

/// One subject version. Only the files contain complete contracts; the rows
/// returned by [`export`] have the same redactions as the schema inspector.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Exported {
    pub subject: String,
    pub version: i32,
    pub id: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub guid: Option<String>,
    pub schema_type: SchemaType,
    pub schema: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub references: Vec<Reference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rule_set: Option<Value>,
    #[serde(default)]
    pub deleted: bool,
}

/// File-name-safe directory name for a subject (percent-encoding).
///
/// Readable for ordinary names, injective, and safe on case-insensitive and
/// Windows file systems: upper-case letters are encoded (so `Orders` and
/// `orders` differ when case is folded), a leading or trailing `.` is encoded
/// (Win32 strips trailing periods; no name is `.`, `..` or hidden), DOS device
/// names (`con`, `nul`, `com1`, also with an extension such as `con.txt`) get
/// their first letter encoded, and the empty subject becomes `%empty`
/// (a `%` is otherwise always followed by two hex digits).
fn dir_name(subject: &str) -> String {
    if subject.is_empty() {
        return "%empty".into();
    }
    let last = subject.len() - 1;
    let mut s = String::new();
    for (i, b) in subject.bytes().enumerate() {
        let plain = b.is_ascii_lowercase()
            || b.is_ascii_digit()
            || matches!(b, b'-' | b'_')
            || (b == b'.' && i > 0 && i < last);
        if plain {
            s.push(b as char);
        } else {
            s.push_str(&format!("%{b:02X}"));
        }
    }
    let stem = s.split('.').next().unwrap_or_default();
    if is_dos_device(stem) {
        // The stem is lower-case ASCII here, so its first byte is one char.
        let first = s.as_bytes()[0];
        s = format!("%{first:02X}{}", &s[1..]);
    }
    s
}

/// Windows reserved device names, matched on the stem before the first dot.
fn is_dos_device(stem: &str) -> bool {
    matches!(stem, "con" | "prn" | "aux" | "nul" | "conin$" | "conout$")
        || ["com", "lpt"].iter().any(|p| {
            stem.strip_prefix(p)
                .is_some_and(|n| matches!(n.as_bytes(), [b'0'..=b'9']))
        })
}

/// Back up matching subjects, optionally including soft-deleted versions.
/// Each subject gets a fresh directory; an existing backup is never overwritten.
pub async fn export(
    reg: &RegistryClient,
    context: Option<&str>,
    dir: &Path,
    pattern: Option<&str>,
    deleted: bool,
) -> Result<Vec<Exported>, TransferError> {
    let mut names = reg
        .subjects(context, deleted)
        .await
        .map_err(|e| registry("cannot list subjects".into(), e))?;
    names.sort();
    if let Some(p) = pattern {
        names.retain(|n| glob_match(p, n) || glob_match(p, &Subject::parse(n, None).name));
    }
    if names.is_empty() {
        return Err(Invalid("no subjects to export".into()));
    }
    let mut exported = Vec::new();
    for name in &names {
        let subject = Subject::parse(name, context);
        let active = match reg.versions(&subject, false).await {
            // A fully soft-deleted subject has no active versions. Never
            // mistake transport failures or permission errors for deletion.
            Err(e) if deleted && e.is_subject_not_found() => Vec::new(),
            Err(e) => {
                return Err(registry(
                    format!("cannot list the active versions of {subject}"),
                    e,
                ));
            }
            Ok(versions) => versions,
        };
        let versions = if deleted {
            reg.versions(&subject, true)
                .await
                .map_err(|e| registry(format!("cannot list versions of {subject}"), e))?
        } else {
            active.clone()
        };
        for v in versions {
            let is_deleted = deleted && !active.contains(&v);
            let i = reg
                .version(&subject, Version::Number(v), is_deleted)
                .await
                .map_err(|e| registry(format!("cannot export {subject}@{v}"), e))?;
            exported.push(Exported {
                subject: subject.qualified(),
                version: i.version,
                id: i.id,
                guid: i.guid.clone(),
                schema_type: i.schema_type,
                schema: i.schema.clone(),
                references: i.references.clone(),
                metadata: i.metadata.clone(),
                rule_set: i.rule_set.clone(),
                deleted: is_deleted,
            });
        }
    }
    // Collect first: a failed registry lookup must not leave a partial backup.
    let dir = dir.to_owned();
    tokio::task::spawn_blocking(move || write_export(&dir, exported))
        .await
        .map_err(|_| TransferError::Worker)?
}

fn private_dir(recursive: bool) -> fs::DirBuilder {
    let mut builder = fs::DirBuilder::new();
    builder.recursive(recursive);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        builder.mode(0o700);
    }
    builder
}

fn checked_type(path: &Path) -> Result<fs::FileType, TransferError> {
    // Normalize trailing slashes and '/.' before checking for a link.
    let path = path.components().collect::<PathBuf>();
    let kind = fs::symlink_metadata(&path)
        .map_err(file("inspect", &path))?
        .file_type();
    if kind.is_symlink() {
        return Err(Invalid(format!(
            "refusing symlink {}; use a real backup directory and regular files",
            path.display()
        )));
    }
    Ok(kind)
}

fn write_export(dir: &Path, mut rows: Vec<Exported>) -> Result<Vec<Exported>, TransferError> {
    private_dir(true).create(dir).map_err(file("create", dir))?;
    checked_type(dir)?;
    for versions in rows.chunk_by_mut(|a, b| a.subject == b.subject) {
        let sub = dir.join(dir_name(&versions[0].subject));
        // Exclusive creation rejects both pre-existing symlinks and collisions
        // on case-insensitive filesystems. Backups can contain secrets (audit S5).
        private_dir(false).create(&sub).map_err(|e| {
            if e.kind() == io::ErrorKind::AlreadyExists {
                Invalid(format!(
                    "refusing to overwrite {}; export to a fresh directory",
                    sub.display()
                ))
            } else {
                file("create", &sub)(e)
            }
        })?;
        for e in versions {
            let path = sub.join(format!("v{}.json", e.version));
            let mut opts = fs::OpenOptions::new();
            opts.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt;
                opts.mode(0o600);
            }
            let mut data = serde_json::to_vec_pretty(e)
                .map_err(|_| Invalid(format!("cannot serialize {}", path.display())))?;
            data.push(b'\n');
            opts.open(&path)
                .and_then(|mut f| f.write_all(&data))
                .map_err(file("write", &path))?;
            e.metadata = e.metadata.as_ref().map(display_metadata);
            e.rule_set = e.rule_set.as_ref().map(display_rules);
        }
    }
    Ok(rows)
}

fn read_export(dir: &Path) -> Result<Vec<Exported>, TransferError> {
    checked_type(dir)?;
    let mut out = Vec::new();
    for sub in fs::read_dir(dir).map_err(file("read", dir))? {
        let sub = sub.map_err(file("read", dir))?.path();
        if !checked_type(&sub)?.is_dir() {
            continue;
        }
        for f in fs::read_dir(&sub).map_err(file("read", &sub))? {
            let f = f.map_err(file("read", &sub))?.path();
            if f.extension().is_some_and(|e| e == "json") {
                if !checked_type(&f)?.is_file() {
                    return Err(Invalid(format!("{} is not a regular file", f.display())));
                }
                let data = fs::read(&f).map_err(file("read", &f))?;
                // Deserialization errors can quote private values from the backup.
                let e: Exported = serde_json::from_slice(&data).map_err(|err| {
                    Invalid(format!(
                        "{} is not a kaf schema export (line {}, column {})",
                        f.display(),
                        err.line(),
                        err.column()
                    ))
                })?;
                out.push(e);
            }
        }
    }
    if out.is_empty() {
        return Err(Invalid(format!(
            "no exported schemas in {}; expected <subject>/v<N>.json files from 'kaf schema export'",
            dir.display()
        )));
    }
    Ok(out)
}

fn invalid_subject(_: String) -> TransferError {
    Invalid("ambiguous subject or reference in backup; check the context and subject name".into())
}

// Validate the destination as well: relocation can change the context.
fn checked_subject(subject: Subject) -> Result<Subject, TransferError> {
    subject.validate().map_err(invalid_subject)?;
    Ok(subject)
}

/// Orders versions so that every reference inside the set comes first, and
/// versions of a subject ascend.
fn import_order(items: Vec<Exported>) -> Result<Vec<Exported>, TransferError> {
    let mut pending = BTreeMap::new();
    for mut e in items.into_iter().filter(|e| !e.deleted) {
        // Resolve relative subjects in the source context before ordering
        // or moving them. A default-context subject may have the same name.
        let owner = Subject::parse_checked(&e.subject, None).map_err(invalid_subject)?;
        for reference in &mut e.references {
            reference.subject = Subject::parse_checked(&reference.subject, Some(&owner.context))
                .map_err(invalid_subject)?
                .qualified();
        }
        e.subject = owner.qualified();
        if let Some(other) = pending.insert((e.subject.clone(), e.version), e) {
            return Err(Invalid(format!(
                "duplicate export for {}@{}; keep just one version file",
                other.subject, other.version
            )));
        }
    }
    let mut done: Vec<Exported> = Vec::new();
    while !pending.is_empty() {
        let ready: Vec<(String, i32)> = pending
            .iter()
            .filter(|((s, v), e)| {
                let earlier = pending.keys().any(|(s2, v2)| s2 == s && v2 < v);
                let refs_pending = e
                    .references
                    .iter()
                    .any(|r| pending.contains_key(&(r.subject.clone(), r.version)));
                !earlier && !refs_pending
            })
            .map(|(k, _)| k.clone())
            .collect();
        if ready.is_empty() {
            return Err(Invalid(format!(
                "exported schemas have circular references: {}",
                pending
                    .keys()
                    .map(|(s, v)| format!("{s}@{v}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        }
        for k in ready {
            if let Some(e) = pending.remove(&k) {
                done.push(e);
            }
        }
    }
    Ok(done)
}

/// One imported version and the identity assigned by the destination.
#[derive(Clone, Debug, Serialize)]
pub struct Imported {
    pub subject: String,
    pub source_version: i32,
    pub version: Option<i32>,
    pub id: Option<i32>,
    pub status: &'static str,
}

// Multiple source versions can collapse to one destination version. Keep one
// verified writer per destination pin, not just its number in the source map.
struct DestinationPin<'a> {
    id: i32,
    guid: Option<Uuid>,
    schema_type: SchemaType,
    schema: &'a str,
    references: Vec<Reference>,
}

impl DestinationPin<'_> {
    async fn agrees(
        &mut self,
        reg: &RegistryClient,
        context: &str,
        submitted: &NewSchema,
        registered: Option<&Registered>,
        lookup: Option<&SubjectVersionInfo>,
    ) -> bool {
        // Missing GUIDs neither contradict nor erase an earlier observation.
        for guid in [
            registered.and_then(|r| r.guid.as_deref()),
            lookup.and_then(|v| v.guid.as_deref()),
        ]
        .into_iter()
        .flatten()
        {
            let Ok(guid) = Uuid::parse_str(guid) else {
                return false;
            };
            if *self.guid.get_or_insert(guid) != guid {
                return false;
            }
        }
        let mut texts = HashSet::new();
        for (kind, text, refs) in [
            Some((
                submitted.schema_type,
                submitted.schema.as_str(),
                submitted.references.as_slice(),
            )),
            registered.map(|r| r.writer_binding(submitted)),
            lookup.map(|v| (v.schema_type, v.schema.as_str(), v.references.as_slice())),
        ]
        .into_iter()
        .flatten()
        {
            if kind != self.schema_type || !same_bindings(context, &self.references, refs) {
                return false;
            }
            if text != self.schema {
                texts.insert(text);
            }
        }
        // Registries can normalize schema text. Avoid compiling or fetching
        // references for exact matches and JSON formatting differences.
        if !texts.is_empty() && self.schema_type != SchemaType::Protobuf {
            let Ok(root) = serde_json::from_str::<Value>(self.schema) else {
                return false;
            };
            texts.retain(|text| !serde_json::from_str::<Value>(text).is_ok_and(|v| v == root));
        }
        if texts.is_empty() || self.schema_type == SchemaType::Json {
            return texts.is_empty();
        }
        let Ok(refs) = reg.resolve_references(&self.references, context).await else {
            return false;
        };
        let compile = |text| Compiled::compile(self.schema_type, text, &refs, "import");
        let Ok(root) = compile(self.schema) else {
            return false;
        };
        texts
            .into_iter()
            .all(|text| compile(text).is_ok_and(|other| root.same_writer(&other)))
    }
}

// Reference order and relative spelling can change; names, qualified subjects
// and the remapped version numbers must not.
fn same_bindings(context: &str, a: &[Reference], b: &[Reference]) -> bool {
    fn bindings<'a>(context: &str, refs: &'a [Reference]) -> Option<Vec<(&'a str, Subject, i32)>> {
        let mut bindings = Vec::with_capacity(refs.len());
        for r in refs {
            let subject = Subject::parse_checked(&r.subject, Some(context)).ok()?;
            bindings.push((r.name.as_str(), subject, r.version));
        }
        bindings.sort_unstable();
        Some(bindings)
    }
    a == b || (a.len() == b.len() && bindings(context, a) == bindings(context, b))
}

/// Register non-deleted versions, or only look them up for a dry run. Passing
/// a context relocates subjects; otherwise they keep their original context.
/// Callers must check the profile's write policy before applying an import.
pub async fn import(
    reg: &RegistryClient,
    context: Option<&str>,
    dir: &Path,
    dry_run: bool,
) -> Result<Vec<Imported>, TransferError> {
    let dir = dir.to_owned();
    let ordered = tokio::task::spawn_blocking(move || import_order(read_export(&dir)?))
        .await
        .map_err(|_| TransferError::Worker)??;
    // Validate the entire plan, including external dependencies, before the
    // first HTTP request. A later invalid row must not leave a partial import.
    let mut targets = HashMap::new();
    for e in &ordered {
        for name in std::iter::once(&e.subject).chain(e.references.iter().map(|r| &r.subject)) {
            let mut target = Subject::parse(name, None);
            if let Some(context) = context {
                target = Subject::in_context(target.name, context);
            }
            targets.insert(name, checked_subject(target)?);
        }
    }
    // An ID-only registration succeeds even if the lookup fails, unless a
    // dependent needs that exact destination version. Keys retain the source
    // context even when a target context was specified.
    let required: HashSet<_> = ordered
        .iter()
        .flat_map(|e| &e.references)
        .map(|r| (r.subject.as_str(), r.version))
        .collect();
    let mut versions = HashMap::new();
    let mut pins = HashMap::new();
    let mut results = Vec::new();
    for e in &ordered {
        let key = (e.subject.as_str(), e.version);
        let subject = &targets[&e.subject];
        let mut references = Vec::new();
        let mut planned_dependency = false;
        for r in &e.references {
            let version = match versions.get(&(r.subject.as_str(), r.version)) {
                None => r.version, // external reference, not in this backup
                Some(Some(v)) => *v,
                Some(None) => {
                    // Dry run: Confluent validates references even on lookup.
                    // The source number might name a different writer.
                    planned_dependency = true;
                    break;
                }
            };
            references.push(reference(subject, &r.name, &targets[&r.subject], version));
        }
        let schema = NewSchema {
            schema_type: e.schema_type,
            schema: e.schema.clone(),
            references,
            metadata: e.metadata.clone(),
            rule_set: e.rule_set.clone(),
        };
        let mut lookup = if planned_dependency {
            None
        } else {
            match reg.lookup(subject, &schema, false).await {
                Ok(v) => Some(v),
                Err(err) if err.is_lookup_miss() => None,
                Err(err) => {
                    return Err(registry(
                        format!("cannot look up {}@{} as {subject}", e.subject, e.version),
                        err,
                    ));
                }
            }
        };
        let (status, version, id, registered) = match (lookup.as_ref(), dry_run) {
            (Some(v), _) => ("exists", Some(v.version), Some(v.id), None),
            (None, true) => ("would-register", None, None, None),
            (None, false) => {
                let r = reg.register(subject, &schema, false).await.map_err(|err| {
                    registry(
                        format!("cannot register {}@{} as {subject}", e.subject, e.version),
                        err,
                    )
                })?;
                if r.version.is_none() {
                    // Retain the follow-up writer and GUID, not just its number.
                    lookup = match reg.lookup_registered(subject, &schema, false, &r).await {
                        Ok(v) => Some(v),
                        Err(err) if required.contains(&key) => {
                            return Err(registry(
                                format!(
                                    "destination version of {}@{} is unknown; check the registered dependency and retry",
                                    e.subject, e.version
                                ),
                                err,
                            ));
                        }
                        Err(_) => None,
                    };
                }
                let version = r.version.or_else(|| lookup.as_ref().map(|v| v.version));
                ("registered", version, Some(r.id), Some(r))
            }
        };
        if let (Some(version), Some(id)) = (version, id) {
            let pin = pins
                .entry((subject, version))
                .or_insert_with(|| DestinationPin {
                    id,
                    guid: None,
                    schema_type: e.schema_type,
                    schema: &e.schema,
                    references: schema.references.clone(),
                });
            if pin.id != id
                || !pin
                    .agrees(
                        reg,
                        &subject.context,
                        &schema,
                        registered.as_ref(),
                        lookup.as_ref(),
                    )
                    .await
            {
                return Err(Invalid(format!(
                    "conflicting writers for destination {subject}@{version}; check the registry and context"
                )));
            }
        }
        versions.insert(key, version);
        results.push(Imported {
            subject: subject.qualified(),
            source_version: e.version,
            version,
            id,
            status,
        });
    }
    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use kaf_codec::registry::RegistryConfig;
    use kaf_testkit::registry::{route, serve};
    use serde_json::json;

    fn ex(subject: &str, version: i32, refs: &[(&str, i32)]) -> Exported {
        Exported {
            subject: subject.into(),
            version,
            id: 1,
            guid: None,
            schema_type: SchemaType::Avro,
            schema: "\"string\"".into(),
            references: refs
                .iter()
                .map(|(s, v)| Reference {
                    name: format!("{s}.avsc"),
                    subject: s.to_string(),
                    version: *v,
                })
                .collect(),
            metadata: None,
            rule_set: None,
            deleted: false,
        }
    }

    #[test]
    fn references_first_versions_ascending() {
        let order = import_order(vec![
            ex("a", 2, &[("c", 1)]),
            ex("a", 1, &[]),
            ex("c", 1, &[("d", 3)]),
            ex("b", 1, &[("a", 2)]),
        ])
        .unwrap();
        let names: Vec<String> = order
            .iter()
            .map(|e| format!("{}@{}", e.subject, e.version))
            .collect();
        let pos = |n: &str| names.iter().position(|x| x == n).unwrap();
        assert!(pos("a@1") < pos("a@2"));
        assert!(pos("c@1") < pos("a@2"));
        assert!(pos("a@2") < pos("b@1"));
        assert!(import_order(vec![ex("x", 1, &[("y", 1)]), ex("y", 1, &[("x", 1)])]).is_err());
    }

    #[tokio::test]
    async fn ambiguous_destinations_abort_the_entire_plan_before_lookup() {
        let server = serve(vec![]).await;
        let client = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
        for (row, context) in [
            (ex(":..:orders", 1, &[]), None),
            (ex(":..billing:orders", 1, &[]), Some(".dst")),
            (ex(":.src:orders", 1, &[(":..:dep", 1)]), Some(".dst")),
            (ex(":.src:orders", 1, &[(":..billing:dep", 1)]), None),
            (ex(":.src::.other:orders", 1, &[]), None),
            (ex(":.src:orders", 1, &[(":.src::.other:dep", 1)]), None),
            (ex(":.src::.other:orders", 1, &[]), Some(".")),
            (
                ex(":.src:orders", 1, &[(":.src::.other:dep", 1)]),
                Some("."),
            ),
            (ex(":.::.other:orders", 1, &[]), None),
            (ex(":.src:orders", 1, &[(":.::.other:dep", 1)]), None),
            (ex(":.src:orders", 1, &[]), Some(".dst:unexpected")),
            (ex(":.src:", 1, &[]), Some(".")),
            (ex(":.src:.", 1, &[]), Some(".")),
            (ex(":.src:..", 1, &[]), Some(".")),
            (ex(":.src:orders", 1, &[(":.src:", 1)]), Some(".")),
            (ex(":.src:orders", 1, &[(":.src:.", 1)]), Some(".")),
            (ex(":.src:orders", 1, &[(":.src:..", 1)]), Some(".")),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let first = ex(":.a:valid", 1, &[]);
            write_export(tmp.path(), vec![first, row]).unwrap();
            for dry_run in [true, false] {
                let err = import(&client, context, tmp.path(), dry_run)
                    .await
                    .unwrap_err();
                assert!(
                    err.to_string().contains("ambiguous subject or reference"),
                    "{err}"
                );
                assert!(server.recorded.requests.lock().unwrap().is_empty());
            }
        }
    }

    #[test]
    fn no_overwrite_or_disclosure_on_invalid_input() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let sub = dir.join("orders");
        fs::create_dir(&sub).unwrap();
        let path = sub.join("v1.json");
        let data = r#"{"schema_type":"private-value"}"#;
        fs::write(&path, data).unwrap();
        let error = write_export(dir, vec![ex("orders", 1, &[])]).unwrap_err();
        assert!(error.to_string().contains("export to a fresh directory"));
        assert_eq!(fs::read_to_string(path).unwrap(), data);
        assert!(!format!("{:?}", read_export(dir).unwrap_err()).contains("private-value"));
        assert!(import_order(vec![ex("s", 1, &[]), ex(":.:s", 1, &[])]).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn refuses_linked_directories_and_files() {
        use std::os::unix::fs::symlink;
        let tmp = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let path = outside.path().join("v1.json");
        let row = ex("s", 1, &[]);
        let data = serde_json::to_vec(&row).unwrap();
        fs::write(&path, &data).unwrap();
        let dir = tmp.path();
        let sub = dir.join("s");
        symlink(outside.path(), &sub).unwrap();
        assert!(write_export(dir, vec![row.clone()]).is_err());
        assert!(write_export(&sub.join("."), vec![row]).is_err());
        assert!(read_export(dir).is_err());
        assert_eq!(fs::read(&path).unwrap(), data);
        fs::remove_file(&sub).unwrap();
        fs::create_dir(&sub).unwrap();
        symlink(path, sub.join("v1.json")).unwrap();
        assert!(read_export(dir).is_err());
    }

    #[tokio::test]
    async fn missing_version_is_not_a_fully_deleted_subject() {
        for (code, absent) in [(40402, false), (404, false), (40401, true)] {
            let mock = kaf_testkit::registry::serve_with(move |method, target, _, _| {
                let (status, body) = match (method, target) {
                    ("GET", "/subjects?deleted=true") => (200, json!(["orders"])),
                    ("GET", "/subjects/orders/versions") => (404, json!({"error_code":code})),
                    ("GET", "/subjects/orders/versions?deleted=true") => (200, json!([1])),
                    ("GET", "/subjects/orders/versions/1?deleted=true") => (
                        200,
                        json!({"subject":"orders", "id":7, "version":1, "schema":"\"string\""}),
                    ),
                    _ => panic!("unexpected request {method} {target}"),
                };
                (status, body.to_string(), vec![])
            })
            .await;
            let reg = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
            let tmp = tempfile::tempdir().unwrap();
            let dir = tmp.path().join("backup");
            let result = export(&reg, None, &dir, None, true).await;
            if absent {
                let rows = result.unwrap();
                assert_eq!(rows.len(), 1);
                assert!(rows[0].deleted);
                assert!(read_export(&dir).unwrap()[0].deleted);
            } else {
                let err = result.unwrap_err();
                assert!(
                    err.to_string().contains("cannot list the active versions"),
                    "{err}"
                );
                assert!(!dir.exists());
                assert_eq!(mock.recorded.requests.lock().unwrap().len(), 2);
            }
        }
    }

    #[tokio::test]
    async fn import_requires_a_schema_or_subject_miss_before_registering() {
        let tmp = tempfile::tempdir().unwrap();
        write_export(tmp.path(), vec![ex("dep", 1, &[])]).unwrap();
        for (status, body, missing) in [
            (
                404,
                r#"{"error_code":40401,"message":"Subject not found"}"#,
                true,
            ),
            (
                404,
                r#"{"error_code":40403,"message":"Schema not found"}"#,
                true,
            ),
            (
                404,
                r#"{"error_code":40402,"message":"Version not found"}"#,
                false,
            ),
            (404, "no such route", false),
            (403, r#"{"error_code":40401,"message":"Denied"}"#, false),
        ] {
            let mock = serve(vec![
                route("POST", "/subjects/dep", status, body),
                route(
                    "POST",
                    "/subjects/dep/versions",
                    200,
                    r#"{"id":7,"version":1}"#,
                ),
            ])
            .await;
            let client = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
            for dry_run in [true, false] {
                let result = import(&client, None, tmp.path(), dry_run).await;
                if missing {
                    let rows = result.unwrap();
                    assert_eq!(
                        rows[0].status,
                        if dry_run {
                            "would-register"
                        } else {
                            "registered"
                        }
                    );
                } else {
                    let err = result.unwrap_err();
                    assert!(err.to_string().contains("cannot look up dep@1"), "{err}");
                }
                let requests = std::mem::take(&mut *mock.recorded.requests.lock().unwrap());
                assert_eq!(
                    requests.len(),
                    1 + usize::from(missing && !dry_run),
                    "{requests:?}"
                );
                assert!(requests[0].starts_with("POST /subjects/dep "));
                if missing && !dry_run {
                    assert!(requests[1].starts_with("POST /subjects/dep/versions "));
                }
            }
        }
    }

    #[tokio::test]
    async fn private_contract_round_trips_only_through_the_backup() {
        let metadata =
            json!({"properties":{"token":"private-token","team":"qa"},"sensitive":["token"]});
        let rules = json!({"domainRules":[{"name":"check","type":"CEL","kind":"CONDITION","mode":"WRITE","expr":"private-expression"}]});
        let version = json!({"subject":":.src:orders","id":9,"version":1,"schema":"\"string\"",
            "metadata":metadata,"ruleSet":rules});
        let mock = serve(vec![
            route(
                "GET",
                "/contexts/.src/subjects",
                200,
                r#"[":.src:orders",":.src:other"]"#,
            ),
            route("GET", "/subjects/:.src:orders/versions", 200, "[1]"),
            route(
                "GET",
                "/subjects/:.src:orders/versions/1",
                200,
                &version.to_string(),
            ),
            route(
                "POST",
                "/subjects/:.dst:orders",
                404,
                r#"{"error_code":40401}"#,
            ),
            route(
                "POST",
                "/subjects/:.dst:orders/versions",
                200,
                r#"{"id":5,"version":2}"#,
            ),
            route(
                "POST",
                "/subjects/:.deny:orders",
                403,
                r#"{"error_code":40301,"message":"private-token"}"#,
            ),
        ])
        .await;
        let reg = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("backup");
        let rows = export(&reg, Some(".src"), &dir, Some("ord*"), false)
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].metadata.as_ref().unwrap()["properties"]["team"],
            "qa"
        );
        assert!(!format!("{rows:?}").contains("private-"));
        let sub = dir.join(dir_name(":.src:orders"));
        let path = sub.join("v1.json");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            for p in [&dir, &sub, &path] {
                assert_eq!(fs::metadata(p).unwrap().permissions().mode() & 0o077, 0);
            }
        }
        let disk: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
        assert_eq!(disk["metadata"], metadata);
        assert_eq!(disk["rule_set"], rules);
        let rows = import(&reg, Some("dst"), &dir, false).await.unwrap();
        assert_eq!(rows[0].version, Some(2));
        assert!(!format!("{rows:?}").contains("private-"));
        let err = import(&reg, Some("deny"), &dir, false).await.unwrap_err();
        assert!(!format!("{err:?}").contains("private-"));
        let cause = std::error::Error::source(&err)
            .unwrap()
            .downcast_ref::<RegistryError>()
            .unwrap();
        assert!(cause.is_auth());
        assert_eq!(cause.error_code(), Some(40301));
        let requests = mock.recorded.requests.lock().unwrap();
        let (_, body) = requests[4].split_once("\r\n\r\n").unwrap();
        let registered: Value = serde_json::from_str(body).unwrap();
        assert_eq!(registered["metadata"], metadata);
        assert_eq!(registered["ruleSet"], rules);
    }

    #[tokio::test]
    async fn leaf_import_keeps_the_registered_id_even_when_the_version_cannot_be_verified() {
        let tmp = tempfile::tempdir().unwrap();
        write_export(tmp.path(), vec![ex(":.src:orders", 5, &[])]).unwrap();
        let found =
            |id| json!({"subject":":.dst:orders","id":id,"version":7,"schema":"\"string\""});
        // Unlike a dependency, no later registration needs this version.
        for (code, response, version) in [
            (
                403,
                json!({"error_code":40301,"message":"private-value"}),
                None,
            ),
            (200, found(41), None),
            (200, found(42), Some(7)),
        ] {
            let mut lookup = route(
                "POST",
                "/subjects/:.dst:orders",
                404,
                r#"{"error_code":40401,"message":"Subject ':.dst:orders' not found."}"#,
            );
            lookup
                .responses
                .push_back((code, response.to_string(), vec![]));
            let server = serve(vec![
                lookup,
                route(
                    "POST",
                    "/subjects/:.dst:orders/versions",
                    200,
                    r#"{"id":42}"#,
                ),
            ])
            .await;
            let reg = RegistryClient::new(RegistryConfig::new(&server.url)).unwrap();
            let rows = import(&reg, Some("dst"), tmp.path(), false).await.unwrap();
            assert_eq!(
                json!(rows),
                json!([{
                    "subject":":.dst:orders", "status":"registered", "source_version":5,
                    "id":42, "version":version
                }])
            );
            let requests = server.recorded.requests.lock().unwrap();
            assert_eq!(requests.len(), 3);
            for (request, suffix) in requests.iter().zip(["", "/versions", ""]) {
                assert!(request.starts_with(&format!("POST /subjects/:.dst:orders{suffix} ")));
                assert!(request.ends_with(r#"{"schema":"\"string\""}"#));
            }
        }
    }

    #[tokio::test]
    async fn import_distinguishes_same_version_in_two_contexts_and_verifies_zero() {
        let tmp = tempfile::tempdir().unwrap();
        let mut local = ex(":.src:leaf", 1, &[]);
        local.schema = r#"{"type":"record","name":"Local","fields":[]}"#.into();
        let mut default = ex("leaf", 1, &[]);
        default.schema = r#"{"type":"record","name":"Global","fields":[]}"#.into();
        let mut child = ex(":.src:child", 1, &[("leaf", 1), (":.:leaf", 1)]);
        child.references[0].name = "Local".into();
        child.references[1].name = "Global".into();
        child.schema = json!({"type":"record","name":"Child","fields":[
            {"name":"a","type":"Local"},{"name":"b","type":"Global"}
        ]})
        .to_string();
        // Both references start at leaf@1. The default writer exists as v5;
        // the named one gets a zero from registration and needs confirmation.
        let found = |e: &Exported, version: i32| {
            json!({
                "subject":e.subject, "version":version, "id":42, "schema":e.schema
            })
            .to_string()
        };
        let mut lookup = route(
            "POST",
            "/subjects/:.src:leaf",
            404,
            r#"{"error_code":40401}"#,
        );
        lookup.responses.push_back((200, found(&local, 7), vec![]));
        let mock = serve(vec![
            lookup,
            route(
                "POST",
                "/subjects/:.src:leaf/versions",
                200,
                r#"{"id":42,"version":0}"#,
            ),
            route("POST", "/subjects/leaf", 200, &found(&default, 5)),
            route(
                "POST",
                "/subjects/:.src:child",
                404,
                r#"{"error_code":40401}"#,
            ),
            route(
                "POST",
                "/subjects/:.src:child/versions",
                200,
                r#"{"id":43,"version":1}"#,
            ),
        ])
        .await;
        write_export(tmp.path(), vec![child, default, local]).unwrap();
        let reg = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
        let rows = import(&reg, None, tmp.path(), false).await.unwrap();
        assert_eq!(rows.len(), 3);
        let requests = mock.recorded.requests.lock().unwrap();
        let paths: Vec<_> = requests
            .iter()
            .map(|r| r.split_whitespace().nth(1).unwrap())
            .collect();
        assert_eq!(
            paths,
            [
                "/subjects/:.src:leaf",
                "/subjects/:.src:leaf/versions",
                "/subjects/:.src:leaf",
                "/subjects/leaf",
                "/subjects/:.src:child",
                "/subjects/:.src:child/versions",
            ]
        );
        for request in &requests[4..] {
            let (_, body) = request.split_once("\r\n\r\n").unwrap();
            let schema: Value = serde_json::from_str(body).unwrap();
            assert_eq!(
                schema["references"],
                json!([
                    {"name":"Local","subject":":.src:leaf","version":7},
                    {"name":"Global","subject":":.:leaf","version":5}
                ])
            );
        }
    }

    #[tokio::test]
    async fn import_stops_on_a_wrong_subject_or_zero_version_in_the_first_lookup() {
        let tmp = tempfile::tempdir().unwrap();
        let leaf = ex(":.src:leaf", 1, &[]);
        let child = ex(":.src:child", 1, &[("leaf", 1)]);
        write_export(tmp.path(), vec![leaf, child]).unwrap();
        for (subject, version) in [(":.other:leaf", 1), (":.src:leaf", 0)] {
            let wrong = json!({"subject":subject,"version":version,"id":42,"schema":"\"string\""});
            let mock = serve(vec![route(
                "POST",
                "/subjects/:.src:leaf",
                200,
                &wrong.to_string(),
            )])
            .await;
            let reg = RegistryClient::new(RegistryConfig::new(&mock.url)).unwrap();
            let err = import(&reg, None, tmp.path(), false).await.unwrap_err();
            let message = err.to_string();
            assert!(
                message.contains(":.src:leaf") && message.contains("unexpected response"),
                "{message}"
            );
            let requests = mock.recorded.requests.lock().unwrap();
            assert_eq!(requests.len(), 1);
            assert!(requests[0].starts_with("POST /subjects/:.src:leaf "));
        }
    }

    #[tokio::test]
    #[ignore = "requires Confluent Schema Registry with GUIDs; run in CI"]
    async fn confluent_transfer_remaps_active_versions_and_skips_deleted() {
        let Some(url) = std::env::var("KAF_TEST_SCHEMA_REGISTRY")
            .ok()
            .filter(|s| !s.is_empty())
        else {
            eprintln!("KAF_TEST_SCHEMA_REGISTRY not set; skipping");
            return;
        };
        let cleanup = kaf_testkit::Cleanup::registry_only(&url);
        let reg = RegistryClient::new(RegistryConfig::new(&url)).unwrap();
        let name = kaf_testkit::unique("schema-it-transfer");
        let src = format!(".{name}-src");
        let dst = format!(".{name}-dst");
        let subjects = |ctx: &str| {
            // Delete the referencing subject first.
            let writer = Subject::in_context("invoice", ctx);
            let dep = Subject::in_context("address", ctx);
            cleanup.subject(writer.qualified());
            cleanup.subject(dep.qualified());
            (writer, dep)
        };
        let (writer, dep) = subjects(&src);
        let (copy, mapped) = subjects(&dst);
        let address = name.replace('-', "_");
        for fields in [
            json!([]),
            json!([{"name":"city","type":"string","default":""}]),
        ] {
            let schema = json!({"type":"record","name":address,"fields":fields});
            let schema = NewSchema::new(SchemaType::Avro, schema.to_string());
            reg.register(&dep, &schema, false).await.unwrap();
        }
        reg.delete_version(&dep, Version::Number(1), false)
            .await
            .unwrap();
        let invoice = json!({"type":"record","name":format!("Invoice_{address}"),
            "fields":[{"name":"to","type":address}]});
        let mut schema = NewSchema::new(SchemaType::Avro, invoice.to_string());
        schema.references.push(Reference {
            name: address,
            subject: dep.qualified(),
            version: 2,
        });
        reg.register(&writer, &schema, false).await.unwrap();
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path();
        let backup = export(&reg, Some(&src), dir, None, true).await.unwrap();
        assert_eq!(backup.len(), 3);
        assert_eq!(backup.iter().filter(|e| e.deleted).count(), 1);
        let original = backup
            .iter()
            .find(|e| e.subject == writer.qualified())
            .unwrap();
        assert!(original.guid.is_some());
        for (plan, status) in [
            (true, "would-register"),
            (false, "registered"),
            (false, "exists"),
        ] {
            let rows = import(&reg, Some(&dst), dir, plan).await.unwrap();
            assert_eq!(rows.len(), 2);
            assert!(rows.iter().all(|r| r.status == status));
            assert_eq!(rows[0].subject, mapped.qualified());
            assert_eq!(rows[0].source_version, 2);
            assert_eq!(rows[0].version, (!plan).then_some(1));
        }
        let result = reg.version(&copy, Version::Latest, false).await.unwrap();
        assert!(result.guid.is_some());
        assert_ne!(result.guid, original.guid);
        assert_eq!(result.references[0].subject, mapped.qualified());
        assert_eq!(result.references[0].version, 1);
    }

    #[test]
    fn safe_dir_names() {
        assert_eq!(dir_name("orders-value"), "orders-value");
        assert_eq!(dir_name(":.ctx:a/b"), "%3A.ctx%3Aa%2Fb");
    }

    #[test]
    fn dir_names_are_injective_even_when_case_is_folded() {
        // Case-insensitive file systems (macOS, Windows) must not merge these.
        assert_ne!(
            dir_name("Orders-value").to_ascii_lowercase(),
            dir_name("orders-value").to_ascii_lowercase()
        );
        assert_eq!(dir_name("Orders"), "%4Frders");
        // '.' and '..' never become path components; dots inside names stay.
        assert_eq!(dir_name("."), "%2E");
        assert_eq!(dir_name(".hidden"), "%2Ehidden");
        assert_eq!(dir_name("a.b"), "a.b");
        // Win32 strips trailing periods: they must not survive.
        assert_eq!(dir_name("a."), "a%2E");
        assert_eq!(dir_name(".."), "%2E%2E");
        assert_eq!(dir_name("a.."), "a.%2E");
        // DOS device names, with or without extension, are defused.
        assert_eq!(dir_name("con"), "%63on");
        assert_eq!(dir_name("nul.txt"), "%6Eul.txt");
        assert_eq!(dir_name("com1"), "%63om1");
        assert_eq!(dir_name("lpt9.v1"), "%6Cpt9.v1");
        assert_eq!(dir_name("aux"), "%61ux");
        assert_eq!(dir_name("CON"), "%43%4F%4E");
        // Similar but legal names stay readable.
        assert_eq!(dir_name("console"), "console");
        assert_eq!(dir_name("com10"), "com10");
        assert_eq!(dir_name("com"), "com");
        assert_eq!(dir_name("my.con"), "my.con");
        assert_eq!(dir_name(""), "%empty");
        // '%' itself is encoded, so an encoded name cannot be forged.
        assert_eq!(dir_name("%4Frders"), "%254%46rders");
        let names = [
            "a",
            "A",
            "%41",
            ".",
            "..",
            "...",
            "%2E",
            "a.b",
            "a%2Eb",
            "a.",
            "a..",
            "é",
            "%C3%A9",
            "",
            "%empty",
            "con",
            "%63on",
            "con.txt",
            "%63on.txt",
            "nul",
            "com1",
            "lpt1.x",
        ];
        let mut seen = std::collections::HashSet::new();
        for n in names {
            let d = dir_name(n);
            assert!(!matches!(d.as_str(), "" | "." | ".."), "{n}");
            assert!(
                !d.ends_with('.') && !is_dos_device(d.split('.').next().unwrap_or("")),
                "{n}: {d}"
            );
            assert!(seen.insert(d.to_ascii_lowercase()), "collision for {n}");
        }
    }
}
