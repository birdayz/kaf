//! Render the shared Schema Registry backup and migration operations.

use std::io::IsTerminal;
use std::path::Path;

use kaf_core::schema_transfer;

use super::{Sr, ensure_writable};
use crate::output::{Cell, Column, Style, Table};

pub(super) async fn export(
    sr: &Sr<'_>,
    dir: &Path,
    pattern: Option<&str>,
    deleted: bool,
) -> anyhow::Result<()> {
    let exported =
        schema_transfer::export(&sr.reg, sr.context.as_deref(), dir, pattern, deleted).await?;
    if super::is_human(sr.out()) {
        if std::io::stderr().is_terminal() {
            eprintln!(
                "Exported {} versions of {} subjects to {}",
                exported.len(),
                exported.chunk_by(|a, b| a.subject == b.subject).count(),
                dir.display()
            );
        }
        return Ok(());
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
    sr.out().list(&exported, t, |e| e.subject.clone())?;
    Ok(())
}

pub(super) async fn import(sr: &Sr<'_>, dir: &Path, dry_run: bool) -> anyhow::Result<()> {
    if !dry_run {
        ensure_writable(sr.ctx)?;
    }
    let results = schema_transfer::import(&sr.reg, sr.context.as_deref(), dir, dry_run).await?;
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
