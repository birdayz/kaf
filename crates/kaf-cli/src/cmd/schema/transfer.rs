//! `kaf schema export` / `import`: back up or migrate subjects with all versions.
//!
//! Layout: one directory per subject (file-name safe), one `v<N>.json` per
//! version with subject, version, id, type, schema, references, metadata and
//! rules. Import registers versions in order, references first, and rewrites
//! reference versions to the numbers the target registry assigned.

use std::collections::{BTreeMap, HashMap};
use std::io::IsTerminal;
use std::path::{Path, PathBuf};

use anyhow::{Context as _, anyhow, bail};
use kaf_core::codec::registry::{NewSchema, Reference, SchemaType};
use kaf_core::codec::subject::{Subject, Version, glob_match};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{Sr, ensure_writable};
use crate::output::{Cell, Column, Style, Table};

/// One exported subject version.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Exported {
    subject: String,
    version: i32,
    id: i32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    guid: Option<String>,
    schema_type: SchemaType,
    schema: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    references: Vec<Reference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    metadata: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rule_set: Option<Value>,
    #[serde(default)]
    deleted: bool,
}

/// File-name-safe directory name for a subject (percent-encoding).
///
/// Injective and safe on case-insensitive file systems: upper-case letters
/// are encoded too (so `Orders` and `orders` differ even when case is folded),
/// and a leading `.` is encoded so no name is `.`, `..` or hidden.
fn dir_name(subject: &str) -> String {
    let mut s = String::new();
    for (i, b) in subject.bytes().enumerate() {
        let plain = b.is_ascii_lowercase()
            || b.is_ascii_digit()
            || matches!(b, b'-' | b'_')
            || (b == b'.' && i > 0);
        if plain {
            s.push(b as char);
        } else {
            s.push_str(&format!("%{b:02X}"));
        }
    }
    s
}

pub(super) async fn export(
    sr: &Sr<'_>,
    dir: &Path,
    pattern: Option<&str>,
    deleted: bool,
) -> anyhow::Result<()> {
    let reg = &sr.reg;
    let mut names = reg.subjects(sr.context.as_deref(), deleted).await?;
    names.sort();
    if let Some(p) = pattern {
        names.retain(|n| glob_match(p, n) || glob_match(p, &Subject::parse(n, None).name));
    }
    if names.is_empty() {
        bail!("no subjects to export");
    }
    let mut exported = Vec::new();
    // Directory names (case-folded) already taken, so subjects never share one.
    let mut taken: HashMap<String, &str> = HashMap::new();
    for name in &names {
        let subject = Subject::parse(name, None);
        let dname = dir_name(name);
        if let Some(other) = taken.insert(dname.to_ascii_lowercase(), name) {
            bail!("subjects {other:?} and {name:?} map to the same export directory {dname:?}");
        }
        let active = super::active_versions(reg, &subject).await?;
        let versions = reg.versions(&subject, deleted).await?;
        let sub_dir = dir.join(dname);
        std::fs::create_dir_all(&sub_dir)
            .with_context(|| format!("cannot create {}", sub_dir.display()))?;
        for v in versions {
            let is_deleted = !active.contains(&v);
            let i = reg
                .version(&subject, Version::Number(v), is_deleted)
                .await?;
            let e = Exported {
                subject: name.clone(),
                version: i.version,
                id: i.id,
                guid: i.guid.clone(),
                schema_type: i.schema_type,
                schema: i.schema.clone(),
                references: i.references.clone(),
                metadata: i.metadata.clone(),
                rule_set: i.rule_set.clone(),
                deleted: is_deleted,
            };
            let path = sub_dir.join(format!("v{}.json", i.version));
            std::fs::write(&path, serde_json::to_string_pretty(&e)? + "\n")
                .with_context(|| format!("cannot write {}", path.display()))?;
            exported.push(e);
        }
    }
    let mut t = Table::new(vec![
        Column::left("SUBJECT"),
        Column::right("VERSION"),
        Column::right("ID"),
        Column::left("TYPE"),
    ]);
    for e in &exported {
        t.row(vec![
            Cell::text(e.subject.clone()),
            Cell::int(e.version.into()),
            Cell::int(e.id.into()),
            Cell::text(e.schema_type.as_str()),
        ]);
    }
    if super::is_human(sr.out()) {
        if std::io::stderr().is_terminal() {
            eprintln!(
                "Exported {} versions of {} subjects to {}",
                exported.len(),
                names.len(),
                dir.display()
            );
        }
        return Ok(());
    }
    sr.out().list(&exported, t, |e| e.subject.clone())?;
    Ok(())
}

fn read_export(dir: &Path) -> anyhow::Result<Vec<(PathBuf, Exported)>> {
    let mut out = Vec::new();
    let entries =
        std::fs::read_dir(dir).with_context(|| format!("cannot read {}", dir.display()))?;
    for sub in entries {
        let sub = sub?.path();
        if !sub.is_dir() {
            continue;
        }
        for f in std::fs::read_dir(&sub)? {
            let f = f?.path();
            if f.extension().is_some_and(|e| e == "json") {
                let text = std::fs::read_to_string(&f)
                    .with_context(|| format!("cannot read {}", f.display()))?;
                let e: Exported = serde_json::from_str(&text)
                    .with_context(|| format!("{} is not a kaf schema export", f.display()))?;
                out.push((f, e));
            }
        }
    }
    if out.is_empty() {
        bail!(
            "no exported schemas in {}; expected <subject>/v<N>.json files from 'kaf schema export'",
            dir.display()
        );
    }
    Ok(out)
}

/// Orders versions so that every reference inside the set comes first, and
/// versions of a subject ascend.
fn import_order(items: Vec<Exported>) -> anyhow::Result<Vec<Exported>> {
    let mut pending: BTreeMap<(String, i32), Exported> = items
        .into_iter()
        .filter(|e| !e.deleted)
        .map(|e| ((e.subject.clone(), e.version), e))
        .collect();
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
            bail!(
                "exported schemas have circular references: {}",
                pending
                    .keys()
                    .map(|(s, v)| format!("{s}@{v}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        }
        for k in ready {
            if let Some(e) = pending.remove(&k) {
                done.push(e);
            }
        }
    }
    Ok(done)
}

#[derive(Serialize)]
struct Imported {
    subject: String,
    source_version: i32,
    version: Option<i32>,
    id: Option<i32>,
    status: &'static str,
}

pub(super) async fn import(sr: &Sr<'_>, dir: &Path, dry_run: bool) -> anyhow::Result<()> {
    if !dry_run {
        ensure_writable(sr.ctx)?;
    }
    let items: Vec<Exported> = read_export(dir)?.into_iter().map(|(_, e)| e).collect();
    let ordered = import_order(items)?;
    let reg = &sr.reg;
    // --context moves subjects into that context; otherwise names stay as exported.
    let target = |s: &str| -> Subject {
        let parsed = Subject::parse(s, None);
        match &sr.context {
            Some(c) => Subject::in_context(parsed.name, c),
            None => parsed,
        }
    };
    let mut versions: HashMap<(String, i32), i32> = HashMap::new();
    let mut results = Vec::new();
    for e in &ordered {
        let subject = target(&e.subject);
        let references = e
            .references
            .iter()
            .map(|r| {
                let t = target(&r.subject);
                let version = versions
                    .get(&(r.subject.clone(), r.version))
                    .copied()
                    .unwrap_or(r.version);
                Reference {
                    name: r.name.clone(),
                    subject: t.qualified(),
                    version,
                }
            })
            .collect();
        let schema = NewSchema {
            schema_type: e.schema_type,
            schema: e.schema.clone(),
            references,
            metadata: e.metadata.clone(),
            rule_set: e.rule_set.clone(),
        };
        let existing = match reg.lookup(&subject, &schema, false).await {
            Ok(v) => Some(v),
            Err(err) if err.is_not_found() => None,
            Err(err) => return Err(anyhow!("{}@{}: {err}", e.subject, e.version)),
        };
        let (status, version, id) = match (existing, dry_run) {
            (Some(v), _) => ("exists", Some(v.version), Some(v.id)),
            (None, true) => ("would-register", None, None),
            (None, false) => {
                let r = reg
                    .register(&subject, &schema, false)
                    .await
                    .map_err(|err| anyhow!("{}@{}: {err}", e.subject, e.version))?;
                let v = match r.version {
                    Some(v) => Some(v),
                    None => reg
                        .lookup(&subject, &schema, false)
                        .await
                        .ok()
                        .map(|v| v.version),
                };
                ("registered", v, Some(r.id))
            }
        };
        if let Some(v) = version {
            versions.insert((e.subject.clone(), e.version), v);
        }
        results.push(Imported {
            subject: subject.qualified(),
            source_version: e.version,
            version,
            id,
            status,
        });
    }
    let mut t = Table::new(vec![
        Column::left("SUBJECT"),
        Column::right("FROM"),
        Column::right("VERSION"),
        Column::right("ID"),
        Column::left("STATUS"),
    ]);
    for r in &results {
        let opt = |v: Option<i32>| {
            v.map(|v| Cell::int(v.into()))
                .unwrap_or_else(|| Cell::text("-"))
        };
        t.row(vec![
            Cell::text(r.subject.clone()),
            Cell::int(r.source_version.into()),
            opt(r.version),
            opt(r.id),
            Cell::text(r.status).style(match r.status {
                "registered" => Style::Good,
                "exists" => Style::Muted,
                _ => Style::Warn,
            }),
        ]);
    }
    sr.out().list(&results, t, |r| r.subject.clone())?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert_eq!(dir_name(".."), "%2E.");
        assert_eq!(dir_name(".hidden"), "%2Ehidden");
        assert_eq!(dir_name("a.b"), "a.b");
        // '%' itself is encoded, so an encoded name cannot be forged.
        assert_eq!(dir_name("%4Frders"), "%254%46rders");
        let names = [
            "a", "A", "%41", ".", "..", "%2E", "a.b", "a%2Eb", "é", "%C3%A9",
        ];
        let mut seen = std::collections::HashSet::new();
        for n in names {
            let d = dir_name(n);
            assert!(!matches!(d.as_str(), "" | "." | ".."), "{n}");
            assert!(seen.insert(d.to_ascii_lowercase()), "collision for {n}");
        }
    }
}
