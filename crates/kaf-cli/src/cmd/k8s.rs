//! `kaf k8s ...` and `kaf config add k8s` (RFC 0007).

use std::io::IsTerminal;

use anyhow::{anyhow, bail};
use clap::{Args, Subcommand};
use kaf_core::config::{Cluster, Sasl, Tls};
use kaf_k8s::access::{self, Permission};
use kaf_k8s::{Auth, DiscoveredCluster, KubeContext, Listener, Scope};

use crate::Ctx;
use crate::cmd::config::add::{self as config_add, AddCommon};
use crate::output::{Cell, Column, Style, Table};

#[derive(Subcommand)]
pub enum K8sCmd {
    /// List Kafka clusters discovered in Kubernetes
    #[command(visible_alias = "list")]
    Ls(LsArgs),
}

#[derive(Args, Clone)]
pub struct KubeArgs {
    /// Kube context [default: current context]
    #[arg(long, value_name = "NAME")]
    context: Option<String>,
    /// Namespace [default: the context's namespace]
    #[arg(short = 'n', long, value_name = "NAME")]
    namespace: Option<String>,
}

#[derive(Args)]
pub struct LsArgs {
    #[command(flatten)]
    kube: KubeArgs,
    /// Search all namespaces
    #[arg(short = 'A', long)]
    all_namespaces: bool,
}

pub async fn run(ctx: &Ctx, cmd: K8sCmd) -> anyhow::Result<()> {
    match cmd {
        K8sCmd::Ls(a) => ls(ctx, a).await,
    }
}

async fn ls(ctx: &Ctx, a: LsArgs) -> anyhow::Result<()> {
    let kube = KubeContext::connect(a.kube.context.as_deref(), a.kube.namespace.as_deref()).await?;
    let scope = if a.all_namespaces {
        Scope::All
    } else {
        Scope::Namespace(kube.namespace().to_string())
    };
    let found = kaf_k8s::discover(&kube, &scope).await?;
    for w in &found.warnings {
        eprintln!("warning: {w}");
    }

    let mut t = Table::new(vec![
        Column::left("NAMESPACE"),
        Column::left("NAME"),
        Column::left("SOURCE").priority(3),
        Column::left("LISTENER").priority(2),
        Column::left("BOOTSTRAP").priority(1),
        Column::left("AUTH"),
        Column::left("TLS"),
        Column::left("READY").priority(2),
    ]);
    for c in &found.clusters {
        let ready = match c.ready {
            Some(true) => Cell::text("true").human("✓").style(Style::Good),
            Some(false) => Cell::text("false").human("✗").style(Style::Bad),
            None => Cell::text("-").style(Style::Muted),
        };
        let none = [None];
        let listeners: Vec<Option<&Listener>> = if c.listeners.is_empty() {
            none.to_vec()
        } else {
            c.listeners.iter().map(Some).collect()
        };
        for l in listeners {
            t.row(vec![
                Cell::text(c.namespace.clone()),
                Cell::text(c.name.clone()).style(Style::Strong),
                Cell::text(c.source.as_str()).style(Style::Muted),
                Cell::text(l.map_or("-", |l| l.name.as_str())),
                Cell::text(l.map_or("-", |l| l.bootstrap.as_str())),
                l.map_or(Cell::text("-"), |l| auth_cell(&l.auth)),
                Cell::text(l.map_or("-", |l| if l.tls { "true" } else { "false" }))
                    .human(l.map_or("-", |l| if l.tls { "yes" } else { "no" })),
                ready.clone(),
            ]);
        }
    }
    // On a terminal, an empty table is just noise; the hint below says it.
    let human_table =
        ctx.out.tty && matches!(ctx.out.format, None | Some(crate::output::Format::Table));
    if !(found.clusters.is_empty() && human_table) {
        ctx.out
            .list(&found.clusters, t, DiscoveredCluster::config_name)?;
    }

    if std::io::stderr().is_terminal() && ctx.out.tty {
        let where_ = match &scope {
            Scope::Namespace(ns) => format!("namespace {ns}"),
            Scope::All => "any namespace".into(),
        };
        match found.clusters.as_slice() {
            [] if !a.all_namespaces => eprintln!(
                "No Kafka clusters found in {where_} (context {}). Try --all-namespaces.",
                kube.context().unwrap_or("in-cluster")
            ),
            [] => eprintln!(
                "No Kafka clusters found (context {}).",
                kube.context().unwrap_or("in-cluster")
            ),
            [c, ..] => eprintln!(
                "\nAdd one with: kaf config add k8s {}/{}",
                c.namespace, c.name
            ),
        }
    }
    Ok(())
}

fn auth_cell(a: &Auth) -> Cell {
    let c = Cell::text(a.as_str());
    match a {
        Auth::Unknown => c.human("?").style(Style::Muted),
        Auth::None => c.style(Style::Muted),
        _ => c,
    }
}

#[derive(Args)]
pub struct AddArgs {
    /// Cluster to add: NAME or NAMESPACE/NAME (see `kaf k8s ls`) [default: the only one found]
    cluster: Option<String>,
    #[command(flatten)]
    kube: KubeArgs,
    /// Listener to use [default: internal, preferring SCRAM/no auth]
    #[arg(long, value_name = "NAME")]
    listener: Option<String>,
    /// Kafka user resource (Strimzi KafkaUser / Redpanda User) whose secret holds the password
    #[arg(long, value_name = "NAME")]
    user: Option<String>,
    /// SASL username, for listeners without discoverable users
    #[arg(long, value_name = "NAME", requires = "password")]
    username: Option<String>,
    /// SASL password or reference (env:, cmd:, k8s-secret:ns/name#key)
    #[arg(long, value_name = "SECRET", requires = "username")]
    password: Option<String>,
    /// Name of the config entry [default: k8s/<namespace>/<cluster>]
    #[arg(long, value_name = "NAME")]
    name: Option<String>,
    /// Make it the current cluster
    #[arg(long = "use")]
    use_it: bool,
    #[command(flatten)]
    common: AddCommon,
}

pub async fn add(ctx: &mut Ctx, a: AddArgs) -> anyhow::Result<()> {
    let (arg_ns, arg_name) = match a.cluster.as_deref().map(|c| c.trim_start_matches("k8s/")) {
        Some(c) => match c.split_once('/') {
            Some((ns, name)) => (Some(ns.to_string()), Some(name.to_string())),
            None => (None, Some(c.to_string())),
        },
        None => (None, None),
    };
    let ns_hint = arg_ns.clone().or_else(|| a.kube.namespace.clone());
    let kube = KubeContext::connect(a.kube.context.as_deref(), ns_hint.as_deref()).await?;

    let cluster = pick_cluster(&kube, ns_hint.is_some(), arg_name.as_deref()).await?;
    let listener = match &a.listener {
        Some(name) => cluster
            .listeners
            .iter()
            .find(|l| &l.name == name)
            .ok_or_else(|| {
                anyhow!(
                    "{} has no listener {name:?}; listeners: {}",
                    cluster.config_name(),
                    names(cluster.listeners.iter().map(|l| l.name.as_str()))
                )
            })?,
        None => cluster
            .preferred_listener()
            .ok_or_else(|| anyhow!("{} has no listeners", cluster.config_name()))?,
    };
    let context = kube.context().ok_or_else(|| {
        anyhow!("in-cluster configuration has no kube context name; use --context")
    })?;

    let sasl = sasl_for(&cluster, listener, &a)?;
    let entry_name = a.name.clone().unwrap_or_else(|| cluster.config_name());
    let entry = Cluster {
        name: entry_name.clone(),
        brokers: vec![listener.bootstrap.clone()],
        via: Some(format!("k8s://{context}/{}", cluster.namespace)),
        security_protocol: listener.security_protocol().to_string(),
        sasl,
        tls: listener.tls.then(|| Tls {
            cafile: listener
                .ca
                .as_ref()
                .map(ToString::to_string)
                .unwrap_or_default(),
            ..Default::default()
        }),
        schema_registry_url: cluster.schema_registry.clone().unwrap_or_default(),
        ..Default::default()
    };
    if ctx.config.cluster(&entry_name).is_some() && !a.common.force {
        bail!(
            "cluster {entry_name:?} already exists in the config; pass --force to replace it or --name to pick another name"
        );
    }

    // Name every missing RBAC permission up front (RFC 0007).
    if !a.common.no_check {
        let mut perms = access::tunnel_permissions(&cluster.namespace);
        let secrets = [
            entry.sasl.as_ref().map(|s| s.password.as_str()),
            entry.tls.as_ref().map(|t| t.cafile.as_str()),
        ];
        for s in secrets.into_iter().flatten() {
            if s.starts_with(kaf_k8s::SecretKeyRef::PREFIX)
                && let Ok(r) = s.parse::<kaf_k8s::SecretKeyRef>()
            {
                perms
                    .push(Permission::new("get", "", "secrets", Some(&r.namespace)).named(&r.name));
            }
        }
        access::require(&kube, &perms).await?;
    }

    eprintln!(
        "Using {} cluster {}/{}, listener {} ({}), via k8s://{context}/{}.",
        cluster.source.as_str(),
        cluster.namespace,
        cluster.name,
        listener.name,
        listener.bootstrap,
        cluster.namespace
    );
    // Saves, selects and runs the connectivity check through the tunnel.
    config_add::add(ctx, entry, &a.common, &[], a.use_it).await?;
    if std::io::stderr().is_terminal() {
        eprintln!("Try: kaf -c {entry_name} topics");
    }
    Ok(())
}

/// Finds the cluster to add: by name in the namespace (or everywhere when no
/// namespace was given and it isn't in the context's namespace), or the only one.
async fn pick_cluster(
    kube: &KubeContext,
    ns_given: bool,
    name: Option<&str>,
) -> anyhow::Result<DiscoveredCluster> {
    let local = kaf_k8s::discover(kube, &Scope::Namespace(kube.namespace().to_string())).await?;
    let mut found = local.clusters;
    let mut warnings = local.warnings;
    let matches = |c: &DiscoveredCluster| name.is_none_or(|n| c.name == n);
    if !ns_given && !found.iter().any(matches) {
        let all = kaf_k8s::discover(kube, &Scope::All).await?;
        found = all.clusters;
        warnings.extend(all.warnings);
    }
    for w in &warnings {
        eprintln!("warning: {w}");
    }
    let mut candidates: Vec<DiscoveredCluster> =
        found.iter().filter(|c| matches(c)).cloned().collect();
    let listing = || names(found.iter().map(|c| c.config_name()));
    match (candidates.len(), name) {
        (1, _) => Ok(candidates.remove(0)),
        (0, Some(n)) => bail!(
            "no Kafka cluster named {n:?} found ({}); found: {}",
            kube.describe(),
            listing()
        ),
        (0, None) => bail!(
            "no Kafka clusters found ({}); see `kaf k8s ls --all-namespaces`",
            kube.describe()
        ),
        (_, _) => bail!(
            "several clusters match; name one as NAMESPACE/NAME: {}",
            names(
                candidates
                    .iter()
                    .map(|c| format!("{}/{}", c.namespace, c.name))
            )
        ),
    }
}

/// SASL settings with secret references, never secret values.
fn sasl_for(
    cluster: &DiscoveredCluster,
    l: &Listener,
    a: &AddArgs,
) -> anyhow::Result<Option<Sasl>> {
    let mechanism = match &l.auth {
        Auth::None => return Ok(None),
        Auth::Unknown => {
            if a.username.is_none() {
                eprintln!(
                    "note: authentication of {} is unknown; assuming none (pass --username/--password for SASL/PLAIN)",
                    cluster.config_name()
                );
                return Ok(None);
            }
            "PLAIN"
        }
        Auth::Tls => bail!(
            "listener {:?} uses mutual TLS, which `kaf config add k8s` can't set up yet; choose another with --listener ({})",
            l.name,
            names(cluster.listeners.iter().map(|l| format!("{} ({})", l.name, l.auth)))
        ),
        other => other.sasl_mechanism().ok_or_else(|| {
            anyhow!(
                "listener {:?} uses {other} authentication, which kaf doesn't support yet; choose another with --listener",
                l.name
            )
        })?,
    };
    let (username, password) = match (&a.username, &a.password, &a.user) {
        (Some(u), Some(p), _) => (u.clone(), p.clone()),
        (_, _, Some(user)) => {
            let u = cluster
                .users
                .iter()
                .find(|u| &u.name == user)
                .ok_or_else(|| {
                    anyhow!(
                        "{} has no user {user:?}; users: {}",
                        cluster.config_name(),
                        names(cluster.users.iter().map(|u| u.name.as_str()))
                    )
                })?;
            let p = u.password.as_ref().ok_or_else(|| {
                anyhow!(
                    "user {user:?} authenticates with {}, not a password",
                    u.auth
                )
            })?;
            (u.username.clone(), p.to_string())
        }
        _ => {
            let usable: Vec<_> = cluster
                .users
                .iter()
                .filter(|u| u.password.is_some() && u.auth.sasl_mechanism() == Some(mechanism))
                .collect();
            match usable.as_slice() {
                [only] => {
                    let p = only
                        .password
                        .as_ref()
                        .map(ToString::to_string)
                        .unwrap_or_default();
                    (only.username.clone(), p)
                }
                [] => bail!(
                    "listener {:?} needs {mechanism} credentials and no matching users were found; pass --username and --password (e.g. k8s-secret:{}/NAME#password)",
                    l.name,
                    cluster.namespace
                ),
                many => bail!(
                    "listener {:?} needs {mechanism} credentials; pick a user with --user: {}",
                    l.name,
                    names(many.iter().map(|u| u.name.as_str()))
                ),
            }
        }
    };
    Ok(Some(Sasl {
        mechanism: mechanism.into(),
        username,
        password,
        ..Default::default()
    }))
}

fn names<S: AsRef<str>>(it: impl Iterator<Item = S>) -> String {
    let v: Vec<String> = it.map(|s| s.as_ref().to_string()).collect();
    if v.is_empty() {
        "none".into()
    } else {
        v.join(", ")
    }
}
