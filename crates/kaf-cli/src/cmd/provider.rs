//! `kaf provider`: setting up cluster providers (RFC 0011 "CLI").

use std::io::IsTerminal;
use std::time::Duration;

use anyhow::{Context, bail};
use clap::{Args, Subcommand};
use kaf_core::provider::{
    self, Caps, Login, LoginFlow, LoginStep, ProviderConfig, Registry, SetupInput, Status, Summary,
};
use serde::Serialize;
use serde_yaml_ng::{Mapping, Value};

use crate::Ctx;
use crate::output::{Cell, Column, Style, Table};

/// How long `ls` and `status` wait for one provider's API.
const STATUS_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Subcommand)]
pub enum ProviderCmd {
    /// List providers (offline; `status` checks reachability)
    #[command(visible_alias = "list")]
    Ls,
    /// Add a provider: k8s or redpanda-cloud (msk follows)
    #[command(subcommand)]
    Add(AddCmd),
    /// Identity, login state and reachability; never a token
    Status {
        /// Provider [default: all]
        name: Option<String>,
    },
    /// Change a provider's name or settings
    Edit(EditArgs),
    /// Remove a provider; its clusters stay (without source:) unless --with-clusters
    #[command(visible_alias = "rm")]
    Remove(RemoveArgs),
}

impl ProviderCmd {
    /// Commands that may create a config file that doesn't exist yet.
    pub fn creates_config(&self) -> bool {
        matches!(self, Self::Add(_))
    }
}

#[derive(Subcommand)]
pub enum AddCmd {
    /// A kube context: Strimzi, Redpanda Operator, Confluent for Kubernetes and Kafka Services
    K8s(K8sArgs),
    /// A Redpanda Cloud organization's serverless clusters, through your rpk login
    #[command(
        name = "redpanda-cloud",
        after_help = "Log in with `rpk cloud login` first; kaf asks rpk for the token (`rpk cloud auth token`, KAF_RPK sets the rpk binary).\nDedicated and BYOC clusters are not listed: add them by hand with a SCRAM user,\n  kaf config add redpanda NAME --bootstrap HOST:PORT --user USER --password PASSWORD"
    )]
    RedpandaCloud(RedpandaArgs),
}

#[derive(Args)]
pub struct RedpandaArgs {
    /// Provider name [default: from the organization name]
    name: Option<String>,
    /// Organization ID or name [default: picked on a terminal, else rpk's current login]
    #[arg(long, value_name = "ID|NAME")]
    org: Option<String>,
    /// Browser login (not available yet: kaf has no Redpanda Cloud OAuth client)
    #[arg(long)]
    sso: bool,
}

#[derive(Args)]
pub struct K8sArgs {
    /// Provider name [default: the context name]
    name: Option<String>,
    /// Kube context [default: the current context]
    #[arg(long, value_name = "NAME")]
    context: Option<String>,
    /// Namespace to discover in, repeatable [default: all namespaces]
    #[arg(
        short = 'n',
        long = "namespace",
        value_name = "NAME",
        conflicts_with = "all_namespaces"
    )]
    namespaces: Vec<String>,
    /// Discover in all namespaces (the default)
    #[arg(short = 'A', long)]
    all_namespaces: bool,
    /// Kind to discover, repeatable: strimzi, redpanda, confluent, service [default: all]
    #[arg(long = "kind", value_name = "KIND")]
    kinds: Vec<String>,
}

#[derive(Args)]
pub struct EditArgs {
    /// Provider name
    name: String,
    /// New name; clusters imported from it follow
    #[arg(long, value_name = "NAME")]
    rename: Option<String>,
    /// Set a setting, e.g. --set namespaces=[kafka,redpanda] (the value is YAML)
    #[arg(long = "set", value_name = "KEY=VALUE")]
    set: Vec<String>,
    /// Remove a setting
    #[arg(long = "unset", value_name = "KEY")]
    unset: Vec<String>,
}

#[derive(Args)]
pub struct RemoveArgs {
    /// Provider name
    name: String,
    /// Also remove the clusters imported from it (and their keychain secrets)
    #[arg(long)]
    with_clusters: bool,
}

pub async fn run(ctx: &mut Ctx, cmd: ProviderCmd) -> anyhow::Result<()> {
    match cmd {
        ProviderCmd::Ls => ls(ctx),
        ProviderCmd::Add(AddCmd::K8s(a)) => add_k8s(ctx, a).await,
        ProviderCmd::Add(AddCmd::RedpandaCloud(a)) => add_redpanda(ctx, a).await,
        ProviderCmd::Status { name } => status(ctx, name).await,
        ProviderCmd::Edit(a) => edit(ctx, a),
        ProviderCmd::Remove(a) => remove(ctx, a),
    }
}

/// The provider called `name`: configured, or the implicit one of a kube context.
pub fn find(ctx: &Ctx, name: &str) -> anyhow::Result<ProviderConfig> {
    provider::find(&ctx.config, name).with_context(|| {
        format!(
            "provider {name:?} is not configured and is no kube context; see `kaf provider ls` or add one with `kaf provider add k8s`"
        )
    })
}

/// A row of `provider ls`: what the config and local files say, no network.
#[derive(Serialize)]
struct ProviderRow {
    name: String,
    #[serde(rename = "type")]
    type_id: String,
    /// Not in the config: a kube context while no k8s provider is configured.
    implicit: bool,
    /// Identity, and login state and token expiry only where known locally.
    #[serde(flatten)]
    summary: Summary,
    clusters: usize,
    caps: Caps,
}

/// Status of each provider, concurrently, each within [`STATUS_TIMEOUT`].
async fn statuses(registry: &Registry, cfgs: &[ProviderConfig]) -> Vec<Result<Status, String>> {
    futures::future::join_all(cfgs.iter().map(|cfg| async move {
        let p = registry.open(cfg).map_err(|e| e.to_string())?;
        match tokio::time::timeout(STATUS_TIMEOUT, p.status()).await {
            Ok(r) => r.map_err(|e| e.to_string()),
            Err(_) => Err(format!("no answer within {}s", STATUS_TIMEOUT.as_secs())),
        }
    }))
    .await
}

fn login_label(l: Option<Login>) -> &'static str {
    match l {
        Some(Login::LoggedIn) => "logged-in",
        Some(Login::LoggedOut) => "logged-out",
        Some(Login::Expired) => "expired",
        Some(Login::Delegated) => "delegated",
        None => "-",
    }
}

fn reachable_cell(r: Option<bool>) -> Cell {
    match r {
        Some(true) => Cell::text("true").human("yes").style(Style::Good),
        Some(false) => Cell::text("false").human("no").style(Style::Bad),
        None => Cell::text("-").style(Style::Muted),
    }
}

/// Offline and instant: `provider status` asks the platforms.
fn ls(ctx: &Ctx) -> anyhow::Result<()> {
    let registry = Registry::builtin();
    let rows: Vec<ProviderRow> = provider::instances(&ctx.config)
        .iter()
        .map(|cfg| {
            let summary = registry.open(cfg).map_or_else(
                |_| Summary {
                    identity: "-".into(),
                    login: None,
                    expires_at: None,
                },
                |p| p.summary(),
            );
            ProviderRow {
                name: cfg.name.clone(),
                type_id: cfg.type_id.clone(),
                implicit: ctx.config.provider(&cfg.name).is_none(),
                summary,
                clusters: provider::imported(&ctx.config, &cfg.name).count(),
                caps: registry
                    .get(&cfg.type_id)
                    .map(|t| t.caps())
                    .unwrap_or_default(),
            }
        })
        .collect();
    let mut t = Table::new(vec![
        Column::left("NAME"),
        Column::left("TYPE"),
        Column::left("IDENTITY").priority(2),
        Column::left("LOGIN").priority(1),
        Column::left("EXPIRES").priority(3),
        Column::right("CLUSTERS"),
        Column::left("CAPABILITIES").wide_only(),
    ]);
    for r in &rows {
        let name = if r.implicit {
            Cell::text(r.name.clone()).human(format!("{} (implicit)", r.name))
        } else {
            Cell::text(r.name.clone())
        };
        t.row(vec![
            name.style(Style::Strong),
            Cell::text(r.type_id.clone()),
            Cell::text(r.summary.identity.clone()),
            Cell::text(login_label(r.summary.login)),
            Cell::text(
                r.summary
                    .expires_at
                    .map_or_else(|| "-".to_string(), |t| t.to_string()),
            ),
            Cell::int(r.clusters as i64),
            Cell::text(r.caps.names().join(",")),
        ]);
    }
    if rows.is_empty() && ctx.out.human_table() {
        eprintln!("No providers. Add one with: kaf provider add k8s");
        return Ok(());
    }
    ctx.out.list(&rows, t, |r| r.name.clone())?;
    Ok(())
}

async fn status(ctx: &Ctx, name: Option<String>) -> anyhow::Result<()> {
    let registry = Registry::builtin();
    let cfgs = match &name {
        Some(n) => vec![find(ctx, n)?],
        None => provider::instances(&ctx.config),
    };
    let mut rows = Vec::new();
    for (cfg, s) in cfgs.iter().zip(statuses(&registry, &cfgs).await) {
        match s {
            Ok(s) => rows.push(s),
            Err(e) if name.is_some() => bail!("provider {:?}: {e}", cfg.name),
            Err(e) => crate::cmd::config::add::warn(ctx, &format!("provider {:?}: {e}", cfg.name)),
        }
    }
    let mut t = Table::new(vec![
        Column::left("NAME"),
        Column::left("TYPE"),
        Column::left("IDENTITY").priority(2),
        Column::left("LOGIN"),
        Column::left("EXPIRES").priority(1),
        Column::left("REACHABLE"),
        Column::left("NOTES").priority(3),
    ]);
    for s in &rows {
        t.row(vec![
            Cell::text(s.provider.clone()).style(Style::Strong),
            Cell::text(s.type_id.clone()),
            Cell::text(s.identity.clone()),
            Cell::text(login_label(Some(s.login))),
            Cell::text(
                s.expires_at
                    .map_or_else(|| "-".to_string(), |t| t.to_string()),
            ),
            reachable_cell(s.reachable),
            Cell::text(s.notes.join("; ")),
        ]);
    }
    ctx.out.list(&rows, t, |s| s.provider.clone())?;
    Ok(())
}

async fn add_k8s(ctx: &mut Ctx, a: K8sArgs) -> anyhow::Result<()> {
    let mut settings = Mapping::new();
    if let Some(c) = a.context {
        settings.insert("context".into(), c.into());
    }
    let list = |v: Vec<String>| Value::Sequence(v.into_iter().map(Value::String).collect());
    if !a.namespaces.is_empty() {
        settings.insert("namespaces".into(), list(a.namespaces));
    }
    if !a.kinds.is_empty() {
        settings.insert("kinds".into(), list(a.kinds));
    }
    add(
        ctx,
        "k8s",
        SetupInput {
            name: a.name,
            settings,
        },
    )
    .await
}

async fn add_redpanda(ctx: &mut Ctx, a: RedpandaArgs) -> anyhow::Result<()> {
    let mut settings = Mapping::new();
    let login = if a.sso { "sso" } else { "rpk" };
    settings.insert("login".into(), login.into());
    let org = match a.org {
        Some(o) => Some(o),
        None if login == "rpk"
            && std::io::stdin().is_terminal()
            && std::io::stderr().is_terminal() =>
        {
            pick_rpk_org()?
        }
        None => None,
    };
    if let Some(org) = org {
        settings.insert("org".into(), org.into());
    }
    add(
        ctx,
        "redpanda-cloud",
        SetupInput {
            name: a.name,
            settings,
        },
    )
    .await
}

/// Asks which of rpk's organizations to add when rpk is logged in to several;
/// `None` leaves the choice to the provider type (rpk's current login).
fn pick_rpk_org() -> anyhow::Result<Option<String>> {
    let Some(path) = kaf_core::onboarding::rpk_config_path() else {
        return Ok(None);
    };
    let Ok(orgs) = provider::redpanda::rpk_orgs(&path) else {
        return Ok(None);
    };
    if orgs.len() < 2 {
        return Ok(None);
    }
    let labels: Vec<String> = orgs
        .iter()
        .map(|o| {
            let current = if o.current {
                ", rpk's current login"
            } else {
                ""
            };
            format!("{} ({}{current})", o.name, o.id)
        })
        .collect();
    match inquire::Select::new("Redpanda Cloud organization", labels.clone()).prompt() {
        Ok(picked) => {
            let i = labels.iter().position(|l| *l == picked).unwrap_or_default();
            Ok(Some(orgs[i].id.clone()))
        }
        Err(
            inquire::InquireError::OperationCanceled | inquire::InquireError::OperationInterrupted,
        ) => bail!("cancelled; nothing was added"),
        Err(e) => Err(e.into()),
    }
}

/// Runs the type's login and saves the instance it yields.
async fn add(ctx: &mut Ctx, type_id: &str, how: SetupInput) -> anyhow::Result<()> {
    let registry = Registry::builtin();
    let t = registry
        .get(type_id)
        .with_context(|| format!("provider type {type_id:?} is not built in"))?;
    let cfg = login(t.setup(how)?).await?;
    let name = cfg.name.clone();
    provider::add(&mut ctx.config, &registry, cfg)?;
    ctx.config.save(&ctx.config_path)?;
    eprintln!("Added provider {name:?} ({type_id}).");
    if std::io::stderr().is_terminal() {
        eprintln!("Find its clusters with: kaf clusters discover {name}");
    }
    Ok(())
}

/// Drives a [`LoginFlow`] to its end. Delegated logins are done at once;
/// browser logins show the URL and code, then poll.
async fn login(mut flow: Box<dyn LoginFlow>) -> anyhow::Result<ProviderConfig> {
    let mut step = flow.start().await?;
    let mut shown = false;
    loop {
        match step {
            LoginStep::Done(cfg) => return Ok(cfg),
            LoginStep::Pending(code) => {
                if !shown {
                    eprintln!(
                        "Open {} and enter the code {} to log in.",
                        code.verification_url, code.user_code
                    );
                    shown = true;
                }
                tokio::time::sleep(code.poll_interval).await;
                step = flow.poll().await?;
            }
        }
    }
}

fn not_configured(ctx: &Ctx, name: &str) -> anyhow::Error {
    if provider::find(&ctx.config, name).is_some() {
        anyhow::anyhow!(
            "provider {name:?} is the implicit provider of a kube context, not in the config; add it with `kaf provider add k8s {name} --context {name}` to change it"
        )
    } else {
        anyhow::anyhow!("provider {name:?} is not configured; see `kaf provider ls`")
    }
}

fn edit(ctx: &mut Ctx, a: EditArgs) -> anyhow::Result<()> {
    if ctx.config.provider(&a.name).is_none() {
        return Err(not_configured(ctx, &a.name));
    }
    if a.rename.is_none() && a.set.is_empty() && a.unset.is_empty() {
        bail!("nothing to change; pass --rename, --set KEY=VALUE or --unset KEY");
    }
    let mut set = Vec::new();
    for s in &a.set {
        let (k, v) = s
            .split_once('=')
            .with_context(|| format!("--set {s:?}: expected KEY=VALUE"))?;
        if matches!(k, "name" | "type") {
            bail!("--set {k}: use --rename to change the name; the type can't change");
        }
        let value: Value = serde_yaml_ng::from_str(v)
            .with_context(|| format!("--set {k}: {v:?} is no YAML value"))?;
        set.push((k.to_string(), value));
    }
    let registry = Registry::builtin();
    let rewritten = provider::update(&mut ctx.config, &registry, &a.name, |p| {
        for (k, v) in set {
            p.settings.insert(k.into(), v);
        }
        for k in &a.unset {
            p.settings.remove(k.as_str());
        }
        if let Some(n) = &a.rename {
            p.name = n.clone();
        }
    })?;
    ctx.config.save(&ctx.config_path)?;
    match &a.rename {
        Some(n) if *n != a.name => eprintln!(
            "Renamed provider {:?} to {n:?}; {rewritten} cluster{} follow{}.",
            a.name,
            if rewritten == 1 { "" } else { "s" },
            if rewritten == 1 { "s" } else { "" }
        ),
        _ => eprintln!("Updated provider {:?}.", a.name),
    }
    Ok(())
}

fn remove(ctx: &mut Ctx, a: RemoveArgs) -> anyhow::Result<()> {
    let name = &a.name;
    if ctx.config.provider(name).is_none() {
        return Err(not_configured(ctx, name));
    }
    let n = provider::imported(&ctx.config, name).count();
    let clusters = |n: usize| format!("{n} cluster{}", if n == 1 { "" } else { "s" });
    let question = match (a.with_clusters, n) {
        (_, 0) => format!("Remove provider {name:?}?"),
        (true, n) => format!(
            "Remove provider {name:?} and the {} imported from it?",
            clusters(n)
        ),
        (false, n) => format!(
            "Remove provider {name:?}? Its {} stay and lose their source: link.",
            clusters(n)
        ),
    };
    if !crate::confirm::confirm(&question, ctx.yes)? {
        eprintln!("Cancelled; nothing was removed.");
        return Ok(());
    }
    let removed = provider::remove(&mut ctx.config, name, a.with_clusters)?;
    ctx.config.save(&ctx.config_path)?;
    eprintln!("Removed provider {name:?}.");
    for c in &removed.clusters {
        eprintln!("Removed cluster {:?}.", c.name);
        crate::cmd::config::remove_keyring_secrets(ctx, c);
    }
    if !removed.detached.is_empty() {
        eprintln!(
            "Kept {} without a source: link: {}.",
            if removed.detached.len() == 1 {
                "cluster"
            } else {
                "clusters"
            },
            removed.detached.join(", ")
        );
    }
    crate::cmd::config::delete_keyring(ctx, removed.keyring_refs());
    Ok(())
}
