//! `kaf clusters`: managing cluster entries, by hand and from providers
//! (RFC 0011 "CLI"). The `config` spellings of kaf 0.2 stay as aliases and
//! run the same code.

use std::io::{IsTerminal, Write};

use anyhow::{Context, bail};
use clap::{Args, Subcommand};
use kaf_core::config::Cluster;
use kaf_core::onboarding::{self, Imported};
use kaf_core::provider::{
    self, Discovered, EntryChoice, EntryCredentials, Outcome, Registry, SyncScope,
};
use serde::Serialize;

use crate::Ctx;
use crate::cmd::config::add::{AddCommon, AuthArgs, warn};
use crate::cmd::provider::find;
use crate::output::{Cell, Column, Style, Table};

#[derive(Args)]
#[command(args_conflicts_with_subcommands = true)]
pub struct ClustersArgs {
    #[command(subcommand)]
    cmd: Option<ClustersCmd>,
}

impl ClustersArgs {
    /// Commands that may create a config file that doesn't exist yet.
    pub fn creates_config(&self) -> bool {
        matches!(self.cmd, Some(ClustersCmd::Import(_) | ClustersCmd::Add(_)))
    }
}

#[derive(Subcommand)]
pub enum ClustersCmd {
    /// List configured clusters, grouped by provider (the default)
    #[command(visible_alias = "list")]
    Ls,
    /// Clusters the providers see, with the entry each was imported as
    Discover(DiscoverArgs),
    /// Add clusters a provider discovered to the config
    Import(Box<ImportArgs>),
    /// Add a cluster: the wizard, or NAME with -b HOST:PORT and auth flags
    Add(Box<AddArgs>),
    /// Edit a cluster entry in $EDITOR
    Edit {
        /// Cluster name
        name: String,
    },
    /// Rename a cluster entry
    Rename {
        /// Current name
        old: String,
        /// New name
        new: String,
    },
    /// Remove a cluster (and the secrets kaf stored for it in the OS keychain)
    #[command(visible_alias = "rm")]
    Remove {
        /// Cluster name
        name: String,
    },
    /// Set the current cluster
    Use {
        /// Cluster name
        name: String,
    },
    /// Refresh imported clusters from their providers
    Sync(SyncArgs),
}

#[derive(Args)]
pub struct DiscoverArgs {
    /// Provider [default: all, including the current kube context]
    provider: Option<String>,
    /// Only clusters of this kind, e.g. strimzi
    #[arg(long, value_name = "KIND")]
    kind: Option<String>,
}

#[derive(Args)]
pub struct ImportArgs {
    /// Provider (see `kaf provider ls`; a kube context works without one)
    provider: String,
    /// Clusters to import: PATH (e.g. kafka/my-cluster), entry name or cluster name [default: the only one]
    clusters: Vec<String>,
    /// Import every cluster the provider sees
    #[arg(long)]
    all: bool,
    /// Only clusters of this kind, e.g. strimzi
    #[arg(long, value_name = "KIND")]
    kind: Option<String>,
    /// Name of the entry [default: the provider's, e.g. k8s/NAMESPACE/NAME]; one cluster only
    #[arg(long, value_name = "NAME")]
    name: Option<String>,
    /// Listener to use [default: the provider's choice]
    #[arg(long, value_name = "NAME")]
    listener: Option<String>,
    /// SASL user with --password; alone, a user the provider knows (e.g. a Strimzi KafkaUser) whose secret holds the credentials
    #[arg(long, visible_alias = "username", value_name = "NAME")]
    user: Option<String>,
    /// SASL password or reference (env:, cmd:, keyring:, k8s-secret:ns/name#key)
    #[arg(long, value_name = "SECRET", requires = "user")]
    password: Option<String>,
    /// Network to connect over, for clusters with several: public or private [default: public]
    #[arg(long, value_name = "NETWORK", value_parser = ["public", "private"])]
    network: Option<String>,
    /// Make it the current cluster
    #[arg(long = "use")]
    use_it: bool,
    #[command(flatten)]
    common: AddCommon,
}

#[derive(Args)]
pub struct AddArgs {
    /// Name for the new cluster entry [default: run the wizard]
    name: Option<String>,
    /// Schema Registry URL
    #[arg(long)]
    schema_registry: Option<String>,
    /// Make it the current cluster
    #[arg(long)]
    use_it: bool,
    #[command(flatten)]
    auth: AuthArgs,
    #[command(flatten)]
    common: AddCommon,
}

#[derive(Args)]
pub struct SyncArgs {
    /// Cluster to refresh [default: every imported cluster]
    #[arg(conflicts_with = "provider")]
    names: Vec<String>,
    /// Only the clusters imported from this provider
    #[arg(long, value_name = "NAME")]
    provider: Option<String>,
    /// Show what would change without saving
    #[arg(long)]
    dry_run: bool,
}

pub async fn run(ctx: &mut Ctx, args: ClustersArgs) -> anyhow::Result<()> {
    match args.cmd.unwrap_or(ClustersCmd::Ls) {
        ClustersCmd::Ls => ls(ctx),
        ClustersCmd::Discover(a) => discover(ctx, a).await,
        ClustersCmd::Import(a) => import(ctx, *a).await,
        ClustersCmd::Add(a) => {
            let a = *a;
            match a.name {
                Some(name) => {
                    crate::cmd::config::add_cluster(
                        ctx,
                        name,
                        a.schema_registry,
                        a.use_it,
                        a.auth,
                        &a.common,
                    )
                    .await
                }
                None => crate::cmd::config::wizard(ctx, &a.common).await,
            }
        }
        ClustersCmd::Edit { name } => edit(ctx, &name),
        ClustersCmd::Rename { old, new } => rename(ctx, &old, &new),
        ClustersCmd::Remove { name } => crate::cmd::config::remove_cluster(ctx, &name),
        ClustersCmd::Use { name } => crate::cmd::config::use_cluster(ctx, &name),
        ClustersCmd::Sync(a) => sync(ctx, a).await,
    }
}

#[derive(Serialize)]
struct ClusterRow {
    name: String,
    current: bool,
    /// The provider instance it was imported from; none for hand-written entries.
    provider: Option<String>,
    kind: Option<String>,
    brokers: Vec<String>,
    auth: String,
}

fn auth(c: &Cluster) -> String {
    let protocol = if c.security_protocol.is_empty() {
        "-"
    } else {
        c.security_protocol.as_str()
    };
    match &c.sasl {
        Some(s) if s.mechanism.is_empty() => format!("{protocol} PLAIN"),
        Some(s) => format!("{protocol} {}", s.mechanism),
        None => protocol.to_string(),
    }
}

/// Configured providers first (config order), then other sources (implicit
/// kube contexts), then hand-written entries.
fn ls(ctx: &Ctx) -> anyhow::Result<()> {
    let config = &ctx.config;
    let group = |c: &Cluster| -> (usize, usize) {
        match &c.source {
            Some(s) => match config.providers.iter().position(|p| p.name == s.provider) {
                Some(i) => (0, i),
                None => (
                    1,
                    config
                        .clusters
                        .iter()
                        .position(|o| o.source.as_ref().is_some_and(|x| x.provider == s.provider))
                        .unwrap_or(0),
                ),
            },
            None => (2, 0),
        }
    };
    let mut clusters: Vec<&Cluster> = config.clusters.iter().collect();
    clusters.sort_by_key(|c| group(c));
    let rows: Vec<ClusterRow> = clusters
        .iter()
        .map(|c| ClusterRow {
            name: c.name.clone(),
            current: c.name == config.current_cluster,
            provider: c.source.as_ref().map(|s| s.provider.clone()),
            kind: c
                .source
                .as_ref()
                .map(|s| s.kind.clone())
                .filter(|k| !k.is_empty()),
            brokers: c.brokers.clone(),
            auth: auth(c),
        })
        .collect();
    let mut t = Table::new(vec![
        Column::left("PROVIDER"),
        Column::left("CURRENT"),
        Column::left("NAME"),
        Column::left("KIND").priority(2),
        Column::left("BROKERS").priority(3),
        Column::left("AUTH").priority(1),
    ]);
    for r in &rows {
        let style = if r.current {
            Style::Accent
        } else {
            Style::Normal
        };
        t.row(vec![
            Cell::text(r.provider.clone().unwrap_or_else(|| "-".into())),
            Cell::text(if r.current { "*" } else { "" }).style(style),
            Cell::text(r.name.clone()).style(style),
            Cell::text(r.kind.clone().unwrap_or_else(|| "-".into())),
            Cell::text(r.brokers.join(",")),
            Cell::text(r.auth.clone()),
        ]);
    }
    if rows.is_empty() && ctx.out.human_table() {
        eprintln!(
            "No clusters configured. Add one with `kaf clusters add`, or see `kaf clusters discover`."
        );
        return Ok(());
    }
    ctx.out.list(&rows, t, |r| r.name.clone())?;
    Ok(())
}

#[derive(Serialize)]
struct DiscoverRow<'a> {
    #[serde(flatten)]
    cluster: &'a Discovered,
    /// The config entry imported from it, if any.
    added: Option<String>,
}

async fn discover(ctx: &Ctx, a: DiscoverArgs) -> anyhow::Result<()> {
    let registry = Registry::builtin();
    let targets = match &a.provider {
        Some(n) => vec![find(ctx, n)?],
        None => provider::instances(&ctx.config),
    };
    if targets.is_empty() {
        bail!(
            "no providers configured and no current kube context; add one with `kaf provider add k8s`"
        );
    }
    let mut found: Vec<Discovered> = Vec::new();
    let mut failed = 0;
    for cfg in &targets {
        let result = match registry.open(cfg) {
            Ok(p) => p.discover().await,
            Err(e) => Err(e),
        };
        match result {
            Ok(d) => {
                for w in &d.warnings {
                    warn(ctx, &format!("{}: {w}", cfg.name));
                }
                found.extend(d.clusters);
            }
            Err(e) if a.provider.is_some() => return Err(e.into()),
            Err(e) => {
                failed += 1;
                warn(ctx, &e.to_string());
            }
        }
    }
    if failed == targets.len() {
        bail!("no provider could be asked; see the warnings above or `kaf provider status`");
    }
    found.retain(|d| a.kind.as_deref().is_none_or(|k| d.kind == k));
    let rows: Vec<DiscoverRow> = found
        .iter()
        .map(|d| DiscoverRow {
            cluster: d,
            added: provider::added(&ctx.config, d).map(|c| c.name.clone()),
        })
        .collect();
    let mut t = Table::new(vec![
        Column::left("PROVIDER"),
        Column::left("PATH"),
        Column::left("KIND"),
        Column::left("STATE").priority(2),
        Column::left("NETWORK").priority(3),
        Column::left("AUTH").priority(2),
        Column::left("BOOTSTRAP").priority(1),
        Column::left("ADDED"),
    ]);
    for r in &rows {
        let d = r.cluster;
        let state = match d.state.as_str() {
            "ready" => Cell::text("ready").style(Style::Good),
            "not-ready" => Cell::text("not-ready").style(Style::Bad),
            s => Cell::text(s).style(Style::Muted),
        };
        t.row(vec![
            Cell::text(d.provider.clone()),
            Cell::text(d.path.clone()).style(Style::Strong),
            Cell::text(d.kind.clone()),
            state,
            Cell::text(d.network.clone()),
            Cell::text(d.auth.clone()),
            Cell::text(d.bootstrap.clone()),
            Cell::text(r.added.clone().unwrap_or_else(|| "-".into())),
        ]);
    }
    if rows.is_empty() && ctx.out.human_table() {
        eprintln!("No clusters found.");
        return Ok(());
    }
    ctx.out.list(&rows, t, |r| r.cluster.name.clone())?;
    if ctx.out.human_table()
        && std::io::stderr().is_terminal()
        && let Some(r) = rows.iter().find(|r| r.added.is_none())
    {
        eprintln!(
            "\nImport one with: kaf clusters import {} {}",
            r.cluster.provider, r.cluster.path
        );
    }
    Ok(())
}

async fn import(ctx: &mut Ctx, a: ImportArgs) -> anyhow::Result<()> {
    let registry = Registry::builtin();
    let cfg = find(ctx, &a.provider)?;
    let p = registry.open(&cfg)?;
    let found = p.discover().await?;
    for w in &found.warnings {
        warn(ctx, &format!("{}: {w}", cfg.name));
    }
    let picks = provider::select(
        &cfg.name,
        &found.clusters,
        &a.clusters,
        a.all,
        a.kind.as_deref(),
    )?;
    if a.name.is_some() && picks.len() != 1 {
        bail!(
            "--name needs exactly one cluster; {} were picked",
            picks.len()
        );
    }
    let choice = EntryChoice {
        name: a.name.clone(),
        listener: a.listener.clone(),
        credentials: match (a.user, a.password) {
            (Some(username), Some(password)) => EntryCredentials::Password { username, password },
            (Some(user), None) => EntryCredentials::User(user),
            _ => EntryCredentials::Auto,
        },
        network: a.network.clone(),
    };
    let mut imported = Vec::new();
    for d in &picks {
        match p.entry(d, &choice) {
            Ok(e) => imported.push(Imported {
                cluster: e.cluster,
                warnings: e.notes,
            }),
            Err(e) if a.all => warn(ctx, &format!("skipped {}: {e}", d.path)),
            Err(e) => return Err(e.into()),
        }
    }
    if imported.is_empty() {
        bail!("nothing imported");
    }
    let names: Vec<String> = imported.iter().map(|i| i.cluster.name.clone()).collect();
    let fresh: Vec<Cluster> = imported.iter().map(|i| i.cluster.clone()).collect();
    if let Some(dup) = provider::duplicate_name(&fresh) {
        bail!(
            "two of the clusters would be saved as {dup:?} (same path, different kinds); pass --kind, or import them one at a time with --name"
        );
    }
    // Re-importing the same cluster replaces its entry (audit S7); an entry of
    // that name from anywhere else is kept unless --force.
    crate::cmd::config::add::upsert(ctx, imported, &a.common, a.use_it, |existing| {
        fresh
            .iter()
            .any(|n| n.name == existing.name && provider::same_import(existing, n))
    })
    .await?;
    if let [one] = names.as_slice()
        && std::io::stderr().is_terminal()
    {
        eprintln!("Try: kaf -c {one} topics");
    }
    Ok(())
}

fn rename(ctx: &mut Ctx, old: &str, new: &str) -> anyhow::Result<()> {
    if new.trim().is_empty() {
        bail!("the new name is empty");
    }
    let Some(pos) = ctx.config.clusters.iter().position(|c| c.name == old) else {
        bail!("cluster {old:?} not found in config; run `kaf clusters`");
    };
    let mut c = ctx.config.clusters[pos].clone();
    c.name = new.to_string();
    replace_entry(ctx, old, c)?;
    eprintln!("Renamed cluster {old:?} to {new:?}.");
    Ok(())
}

/// Replaces the entry `old` (rename or edit) and reports moved keychain secrets.
fn replace_entry(ctx: &mut Ctx, old: &str, cluster: Cluster) -> anyhow::Result<()> {
    let new = cluster.name.clone();
    let r = onboarding::replace_cluster(&mut ctx.config, &ctx.config_path, old, cluster).map_err(
        |e| match e {
            onboarding::AddError::Onboarding(e) => anyhow::anyhow!(
                "cannot move the keychain secrets of {old:?}; nothing was changed: {e}"
            ),
            onboarding::AddError::Config(e) => e.into(),
            e => anyhow::anyhow!("{e}"),
        },
    )?;
    if r.moved > 0 {
        eprintln!(
            "Moved {} secret{} in the OS keychain to {new:?}.",
            r.moved,
            if r.moved == 1 { "" } else { "s" }
        );
    }
    for (k, e) in &r.leftover {
        warn(ctx, &format!("could not delete {}: {e}", k.reference()));
    }
    Ok(())
}

/// Edits one entry as YAML; saves it only once it parses and is valid.
fn edit(ctx: &mut Ctx, name: &str) -> anyhow::Result<()> {
    let Some(pos) = ctx.config.clusters.iter().position(|c| c.name == name) else {
        bail!("cluster {name:?} not found in config; run `kaf clusters`");
    };
    if !std::io::stdin().is_terminal() {
        bail!(
            "`kaf clusters edit` needs a terminal; edit {} directly",
            ctx.config_path.path.display()
        );
    }
    let original = serde_yaml_ng::to_string(&ctx.config.clusters[pos])?;
    let mut tmp = tempfile::Builder::new()
        .prefix(".cluster.edit.")
        .suffix(".yaml")
        .tempfile()
        .context("cannot create a temporary file")?;
    tmp.write_all(original.as_bytes())?;
    tmp.flush()?;
    let editor = std::env::var("VISUAL")
        .or_else(|_| std::env::var("EDITOR"))
        .unwrap_or_else(|_| {
            if cfg!(windows) {
                "notepad".into()
            } else {
                "vi".into()
            }
        });
    loop {
        let status = crate::cmd::config::editor_command(&editor, tmp.path())
            .status()
            .with_context(|| format!("cannot start editor {editor:?}; set $EDITOR"))?;
        if !status.success() {
            bail!("editor {editor:?} exited with {status}; cluster unchanged");
        }
        let text = std::fs::read_to_string(tmp.path())?;
        if text == original {
            eprintln!("No changes.");
            return Ok(());
        }
        match edited(&ctx.config, pos, &text) {
            Ok(cluster) => {
                let new = cluster.name.clone();
                replace_entry(ctx, name, cluster)?;
                eprintln!("Saved cluster {new:?}.");
                return Ok(());
            }
            Err(e) => {
                eprintln!(
                    "{} {}",
                    ctx.out.paint("error:", Style::Bad),
                    crate::exit::chain_message(&e)
                );
                let again = inquire::Confirm::new("Edit again? (no discards your changes)")
                    .with_default(true)
                    .prompt()
                    .unwrap_or(false);
                if !again {
                    bail!("cluster unchanged");
                }
            }
        }
    }
}

/// The edited entry at `pos`, if it parses, is valid and its name is free.
fn edited(config: &kaf_core::config::Config, pos: usize, text: &str) -> anyhow::Result<Cluster> {
    let cluster: Cluster = serde_yaml_ng::from_str(text).context("invalid YAML")?;
    if cluster.name.trim().is_empty() {
        bail!("the cluster has no name");
    }
    if config
        .clusters
        .iter()
        .enumerate()
        .any(|(i, c)| i != pos && c.name == cluster.name)
    {
        bail!("cluster {:?} already exists", cluster.name);
    }
    onboarding::validate(&cluster).map_err(|e| anyhow::anyhow!("{e}"))?;
    Ok(cluster)
}

#[derive(Serialize)]
struct SyncRow<'a> {
    #[serde(flatten)]
    synced: &'a provider::Synced,
    /// Written to the config (false with --dry-run).
    saved: bool,
}

async fn sync(ctx: &mut Ctx, a: SyncArgs) -> anyhow::Result<()> {
    let scope = match (a.names.is_empty(), a.provider) {
        (false, _) => SyncScope::Clusters(a.names),
        (true, Some(p)) => SyncScope::Provider(p),
        (true, None) => SyncScope::All,
    };
    let registry = Registry::builtin();
    let synced = provider::sync(&ctx.config, &registry, &scope).await?;
    if synced.is_empty() {
        eprintln!("Nothing to sync: no cluster was imported from a provider.");
        return Ok(());
    }
    let changed = if a.dry_run {
        0
    } else {
        provider::apply(&mut ctx.config, &synced)
    };
    if changed > 0 {
        ctx.config.save(&ctx.config_path)?;
    }
    let rows: Vec<SyncRow> = synced
        .iter()
        .map(|s| SyncRow {
            synced: s,
            saved: changed > 0 && matches!(s.outcome, Outcome::Changed { .. }),
        })
        .collect();
    let mut t = Table::new(vec![
        Column::left("NAME"),
        Column::left("PROVIDER"),
        Column::left("RESULT"),
        Column::left("DETAILS").priority(1),
    ]);
    for r in &rows {
        let (result, details) = match &r.synced.outcome {
            Outcome::Unchanged => (Cell::text("unchanged").style(Style::Muted), String::new()),
            Outcome::Changed { changes, .. } => (
                Cell::text("changed").style(Style::Accent),
                changes
                    .iter()
                    .map(|c| c.field.as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
            ),
            Outcome::Gone => (
                Cell::text("gone").style(Style::Warn),
                "no longer in its provider; entry kept".into(),
            ),
            Outcome::Failed { error } => (Cell::text("failed").style(Style::Bad), error.clone()),
        };
        t.row(vec![
            Cell::text(r.synced.name.clone()).style(Style::Strong),
            Cell::text(r.synced.provider.clone()),
            result,
            Cell::text(details),
        ]);
    }
    ctx.out.list(&rows, t, |r| r.synced.name.clone())?;
    let pending = synced
        .iter()
        .filter(|s| matches!(s.outcome, Outcome::Changed { .. }))
        .count();
    if a.dry_run && pending > 0 {
        eprintln!(
            "Dry run: {pending} cluster{} would change; nothing was saved.",
            if pending == 1 { "" } else { "s" }
        );
    } else if changed > 0 {
        eprintln!(
            "Updated {changed} cluster{}.",
            if changed == 1 { "" } else { "s" }
        );
    }
    for s in &synced {
        if matches!(s.outcome, Outcome::Gone) {
            eprintln!(
                "{:?} no longer exists in provider {:?}; remove it with `kaf clusters remove {}`",
                s.name, s.provider, s.name
            );
        }
    }
    let failed = synced
        .iter()
        .filter(|s| matches!(s.outcome, Outcome::Failed { .. }))
        .count();
    if failed > 0 {
        bail!(
            "{failed} cluster{} could not be refreshed (see DETAILS)",
            if failed == 1 { "" } else { "s" }
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edited_entries_must_be_valid_and_keep_names_unique() {
        let config = kaf_core::config::Config::parse(
            "clusters: [{name: a, brokers: [x:1]}, {name: b, brokers: [y:1]}]\n",
        )
        .unwrap();
        assert_eq!(
            edited(&config, 0, "name: z\nbrokers: [x:2]\n")
                .unwrap()
                .name,
            "z"
        );
        for (text, want) in [
            ("name: b\nbrokers: [x:1]\n", "already exists"),
            ("brokers: [x:1]\n", "missing field `name`"),
            ("name: ' '\nbrokers: [x:1]\n", "no name"),
            ("name: a\nbrokers: []\n", "no brokers"),
            ("name: [", "invalid YAML"),
        ] {
            let e = crate::exit::chain_message(&edited(&config, 0, text).unwrap_err());
            assert!(e.contains(want), "{text}: {e}");
        }
    }
}
