pub mod add;
mod wizard;

use std::io::{IsTerminal, Write};

use anyhow::{Context, bail};
use clap::{Args, Subcommand};
use kaf_core::config::{Cluster, Config, Credentials};
use kaf_core::onboarding;
use kaf_core::profile::Profile;
use kaf_core::secret;
use kaf_core::sr_probe;
use serde::Serialize;

use self::add::{AddCommon, AddProvider, AuthArgs, ImportCmd};
use crate::Ctx;
use crate::output::{Cell, Column, Style, Table};

#[derive(Subcommand)]
pub enum ConfigCmd {
    /// List clusters in the config
    GetClusters,
    /// Pick the current cluster interactively (lists clusters when not on a terminal)
    #[command(visible_alias = "ls")]
    SelectCluster,
    /// Print the current cluster
    CurrentContext,
    /// Set the current cluster
    UseCluster { name: String },
    /// Add a cluster: interactive wizard, or `add PROVIDER NAME ...` for scripts
    Add(Box<AddCmd>),
    /// Add a cluster by brokers (-b) and optional auth flags
    AddCluster(Box<AddCluster>),
    /// Add an Azure Event Hubs namespace
    AddEventhub(Box<AddEventhub>),
    /// Remove a cluster (and the secrets kaf stored for it in the OS keychain)
    RemoveCluster { name: String },
    /// Import clusters from Confluent Cloud, rpk or client.properties
    #[command(subcommand)]
    Import(Box<ImportCmd>),
    /// Open the config in $EDITOR and validate it before saving
    Edit,
    /// Look for a Schema Registry next to a cluster's brokers
    DetectSr(DetectSr),
    /// Print the config with secrets redacted
    View,
}

#[derive(Args)]
#[command(args_conflicts_with_subcommands = true)]
pub struct AddCmd {
    #[command(subcommand)]
    provider: Option<AddProvider>,
    #[command(flatten)]
    common: AddCommon,
}

#[derive(Args)]
pub struct DetectSr {
    /// Cluster to probe [default: the selected cluster]
    name: Option<String>,
    /// Registry port to try, repeatable [default: 8081]
    #[arg(long = "port", value_name = "PORT")]
    ports: Vec<u16>,
    /// Write the detected URL into the config
    #[arg(long)]
    save: bool,
}

#[derive(Serialize)]
struct DetectedRow {
    cluster: String,
    url: String,
    /// none | required
    auth: &'static str,
    saved: bool,
}

#[derive(Args)]
pub struct AddCluster {
    name: String,
    /// Ignored; broker versions are negotiated (kaf 0.2 compatibility)
    #[arg(long, hide = true)]
    broker_version: Option<String>,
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
pub struct AddEventhub {
    name: String,
    /// Connection string from Shared access policies (Endpoint=sb://...)
    #[arg(long, value_name = "CONNSTRING")]
    eh_connstring: String,
    /// Schema Registry URL
    #[arg(long)]
    schema_registry: Option<String>,
    #[command(flatten)]
    common: AddCommon,
}

#[derive(Serialize)]
struct ClusterRow {
    name: String,
    current: bool,
    brokers: Vec<String>,
    security_protocol: String,
    sasl_mechanism: Option<String>,
    provider: Option<String>,
}

impl ConfigCmd {
    /// Commands that may create a config file that doesn't exist yet.
    pub fn creates_config(&self) -> bool {
        matches!(
            self,
            Self::Add(_)
                | Self::AddCluster(_)
                | Self::AddEventhub(_)
                | Self::Import(_)
                | Self::Edit
        )
    }
}

pub async fn run(ctx: &mut Ctx, cmd: ConfigCmd) -> anyhow::Result<()> {
    match cmd {
        ConfigCmd::GetClusters => get_clusters(ctx),
        ConfigCmd::SelectCluster => select_cluster(ctx),
        ConfigCmd::CurrentContext => {
            if ctx.config.current_cluster.is_empty() {
                bail!("no current cluster set; run `kaf config use-cluster NAME`");
            }
            println!("{}", ctx.config.current_cluster);
            Ok(())
        }
        ConfigCmd::UseCluster { name } => {
            ctx.config.use_cluster(&name)?;
            ctx.config.save(&ctx.config_path)?;
            eprintln!("Switched to cluster {name:?}.");
            Ok(())
        }
        ConfigCmd::Add(a) => match a.provider {
            Some(p) => add::provider(ctx, p).await,
            None => wizard::run(ctx, &a.common).await,
        },
        ConfigCmd::AddCluster(a) => {
            let a = *a;
            let brokers =
                ctx.overrides.brokers.clone().ok_or_else(|| {
                    anyhow::anyhow!("--brokers is required, e.g. -b localhost:9092")
                })?;
            let mut cluster = Cluster {
                name: a.name.clone(),
                brokers,
                schema_registry_url: a.schema_registry.unwrap_or_default(),
                ..Default::default()
            };
            a.auth.apply(&mut cluster);
            add::add(ctx, cluster, &a.common, &[], a.use_it).await
        }
        ConfigCmd::AddEventhub(a) => {
            let mut cluster = onboarding::eventhubs(&a.name, &a.eh_connstring)?;
            cluster.schema_registry_url = a.schema_registry.unwrap_or_default();
            add::add(ctx, cluster, &a.common, &[], false).await
        }
        ConfigCmd::RemoveCluster { name } => {
            // Confirm before anything changes: the keychain secrets may be the
            // only copy of a password (-y/--yes, alias --noconfirm, skips).
            let Some(existing) = ctx.config.cluster(&name) else {
                bail!("cluster {name:?} not found in config; run `kaf config get-clusters`");
            };
            let question = remove_question(&name, existing);
            if !crate::confirm::confirm(&question, ctx.yes)? {
                eprintln!("Cancelled; nothing was removed.");
                return Ok(());
            }
            let removed = ctx.config.remove_cluster(&name)?;
            ctx.config.save(&ctx.config_path)?;
            eprintln!("Removed cluster {name:?}.");
            remove_keyring_secrets(ctx, &removed);
            Ok(())
        }
        ConfigCmd::Import(c) => add::import(ctx, *c).await,
        ConfigCmd::Edit => edit(ctx),
        ConfigCmd::DetectSr(a) => detect_sr(ctx, a).await,
        ConfigCmd::View => {
            let mut c = ctx.config.clone();
            for cl in &mut c.clusters {
                if let Some(v) = &mut cl.via {
                    *v = kaf_core::via::redact_via(v);
                }
                cl.schema_registry_url = kaf_core::config::redact_url_list(&cl.schema_registry_url);
                if let Some(s) = &mut cl.sasl {
                    s.token_url = kaf_core::config::redact_url_text(&s.token_url);
                    for v in [&mut s.password, &mut s.client_secret, &mut s.token] {
                        redact(v);
                    }
                }
                if let Some(Credentials { password, .. }) = &mut cl.schema_registry_credentials {
                    redact(password);
                }
                if let Some(sr) = cl.schema_registry.as_mut() {
                    sr.token_url = sr
                        .token_url
                        .as_deref()
                        .map(kaf_core::config::redact_url_text);
                    for v in [&mut sr.token, &mut sr.client_secret].into_iter().flatten() {
                        redact(v);
                    }
                }
            }
            print!("{}", serde_yaml_ng::to_string(&c)?);
            Ok(())
        }
    }
}

/// Commands may contain inline credentials. Only show named references.
fn redact(v: &mut String) {
    if !v.is_empty() && (v.starts_with("cmd:") || !secret::is_reference(v)) {
        *v = "REDACTED".into();
    }
}

/// The confirmation question of `remove-cluster`; names the keychain entries
/// that go with the cluster.
fn remove_question(name: &str, cluster: &Cluster) -> String {
    let refs = onboarding::owned_keyring_refs(cluster);
    if refs.is_empty() {
        format!("Remove cluster {name:?} from the config?")
    } else {
        format!(
            "Remove cluster {name:?} and delete {} secret{} stored for it in the OS keychain?",
            refs.len(),
            if refs.len() == 1 { "" } else { "s" }
        )
    }
}

fn remove_keyring_secrets(ctx: &Ctx, removed: &Cluster) {
    for r in onboarding::owned_keyring_refs(removed) {
        match secret::keyring_delete(&r) {
            Ok(true) => eprintln!("Deleted {} from the OS keychain.", r.reference()),
            Ok(false) => {}
            Err(e) => add::warn(ctx, &format!("could not delete {}: {e}", r.reference())),
        }
    }
}

fn get_clusters(ctx: &Ctx) -> anyhow::Result<()> {
    let rows: Vec<ClusterRow> = ctx
        .config
        .clusters
        .iter()
        .map(|c| ClusterRow {
            name: c.name.clone(),
            current: c.name == ctx.config.current_cluster,
            brokers: c.brokers.clone(),
            security_protocol: if c.security_protocol.is_empty() {
                "-".into()
            } else {
                c.security_protocol.clone()
            },
            sasl_mechanism: c.sasl.as_ref().map(|s| {
                if s.mechanism.is_empty() {
                    "PLAIN".into()
                } else {
                    s.mechanism.clone()
                }
            }),
            provider: c.provider.clone(),
        })
        .collect();
    let mut t = Table::new(vec![
        Column::left("CURRENT"),
        Column::left("NAME"),
        Column::left("BROKERS").priority(3),
        Column::left("AUTH").priority(1),
        Column::left("PROVIDER").priority(2),
    ]);
    for r in &rows {
        let style = if r.current {
            Style::Accent
        } else {
            Style::Normal
        };
        t.row(vec![
            Cell::text(if r.current { "*" } else { "" }).style(style),
            Cell::text(r.name.clone()).style(style),
            Cell::text(r.brokers.join(",")),
            Cell::text(match &r.sasl_mechanism {
                Some(m) => format!("{} {m}", r.security_protocol),
                None => r.security_protocol.clone(),
            }),
            Cell::text(r.provider.clone().unwrap_or_else(|| "-".into())),
        ]);
    }
    ctx.out.list(&rows, t, |r| r.name.clone())?;
    Ok(())
}

/// `kaf config detect-sr`: the same probe as when adding a cluster, for an
/// existing one. The URL goes to stdout, diagnostics to stderr.
async fn detect_sr(ctx: &mut Ctx, a: DetectSr) -> anyhow::Result<()> {
    let name = a
        .name
        .or_else(|| ctx.overrides.cluster.clone())
        .or_else(|| Some(ctx.config.current_cluster.clone()).filter(|c| !c.is_empty()))
        .context("no cluster selected; pass NAME or run `kaf config use-cluster NAME`")?;
    let Some(existing) = ctx.config.cluster(&name) else {
        bail!("cluster {name:?} not found in config; run `kaf config get-clusters`");
    };
    let mut probe = existing.clone();
    if !probe.schema_registry_url.is_empty() {
        eprintln!(
            "Currently configured: {}",
            kaf_core::config::redact_url_list(&probe.schema_registry_url)
        );
        probe.schema_registry_url.clear();
    }
    if let Some(why) = sr_probe::skip_reason(&probe) {
        bail!("not probing {name:?}: {why}");
    }
    let mut opts = add::probe_options();
    if !a.ports.is_empty() {
        opts.ports = a.ports;
    }
    let Some(found) = sr_probe::detect(&probe, &opts).await else {
        let tried = sr_probe::candidates(&probe, &[], &opts.ports).join(", ");
        bail!(
            "no Schema Registry found for {name:?} (tried {tried}); if it runs elsewhere set schema-registry-url with `kaf config edit`, or try another port with --port"
        );
    };
    add::report_detected(ctx, &found, "Found");
    let saved = a.save;
    if saved {
        let mut updated = existing.clone();
        found.apply(&mut updated);
        ctx.config.upsert_cluster(updated);
        ctx.config.save(&ctx.config_path)?;
        eprintln!("Saved to cluster {name:?}.");
    } else {
        eprintln!("Not saved; add --save to write it to the config.");
    }
    let row = DetectedRow {
        cluster: name,
        url: kaf_core::config::redact_url_text(&found.url),
        auth: match found.auth {
            sr_probe::DetectedAuth::None => "none",
            sr_probe::DetectedAuth::Required => "required",
        },
        saved,
    };
    ctx.out.object(&row, |w| writeln!(w, "{}", row.url))?;
    Ok(())
}

/// kaf 0.2's picker (alias `ls`, as in 0.2). Not interactive in pipes or with
/// -o: then it lists clusters like `get-clusters`.
fn select_cluster(ctx: &mut Ctx) -> anyhow::Result<()> {
    let interactive = std::io::stdin().is_terminal()
        && std::io::stdout().is_terminal()
        && ctx.out.format.is_none();
    if !interactive {
        return get_clusters(ctx);
    }
    if ctx.config.clusters.is_empty() {
        bail!("no clusters configured; add one with `kaf config add`");
    }
    let names: Vec<String> = ctx.config.clusters.iter().map(|c| c.name.clone()).collect();
    let start = names
        .iter()
        .position(|n| *n == ctx.config.current_cluster)
        .unwrap_or(0);
    let picked = inquire::Select::new("Select cluster", names)
        .with_starting_cursor(start)
        .with_page_size(10)
        .with_help_message("type to filter, ↑↓ to move, enter to select, esc to cancel")
        .prompt();
    match picked {
        Ok(name) => {
            ctx.config.use_cluster(&name)?;
            ctx.config.save(&ctx.config_path)?;
            eprintln!("Switched to cluster {name:?}.");
            Ok(())
        }
        Err(
            inquire::InquireError::OperationCanceled | inquire::InquireError::OperationInterrupted,
        ) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

const NEW_CONFIG: &str = "\
# kaf config. Run `kaf config add` for a guided setup.
# current-cluster: local
clusters: []
#  - name: local
#    brokers: [localhost:9092]
";

/// Edits a private copy of the config and replaces the file only once the
/// result parses and every cluster entry is valid. The edited text is kept as
/// written (comments included).
fn edit(ctx: &mut Ctx) -> anyhow::Result<()> {
    if !std::io::stdin().is_terminal() {
        bail!(
            "`kaf config edit` needs a terminal; edit {} directly",
            ctx.config_path.path.display()
        );
    }
    let path = ctx.config_path.path.clone();
    let original = match std::fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => NEW_CONFIG.to_string(),
        Err(e) => return Err(e).with_context(|| format!("cannot read {}", path.display())),
    };
    let dir = path
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .unwrap_or(std::path::Path::new("."));
    std::fs::create_dir_all(dir).with_context(|| format!("cannot create {}", dir.display()))?;
    // NamedTempFile is created with mode 0600 in the config's directory, so
    // the final rename is atomic and keeps the file private (audit S5).
    let mut tmp = tempfile::Builder::new()
        .prefix(".config.edit.")
        .suffix(".yaml")
        .tempfile_in(dir)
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
        let status = editor_command(&editor, tmp.path())
            .status()
            .with_context(|| format!("cannot start editor {editor:?}; set $EDITOR"))?;
        if !status.success() {
            bail!("editor {editor:?} exited with {status}; config unchanged");
        }
        let text = std::fs::read_to_string(tmp.path())?;
        if text == original {
            eprintln!("No changes.");
            return Ok(());
        }
        match check_config(&text) {
            Ok(config) => {
                tmp.persist(&path)
                    .with_context(|| format!("cannot write {}", path.display()))?;
                ctx.config = config;
                eprintln!("Saved {}.", path.display());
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
                    bail!("config unchanged");
                }
            }
        }
    }
}

fn editor_command(editor: &str, file: &std::path::Path) -> std::process::Command {
    // $EDITOR may contain arguments ("code --wait").
    #[cfg(unix)]
    {
        let mut c = std::process::Command::new("sh");
        c.arg("-c")
            .arg(format!("{editor} \"$1\""))
            .arg("sh")
            .arg(file);
        c
    }
    #[cfg(not(unix))]
    {
        let mut c = std::process::Command::new(editor);
        c.arg(file);
        c
    }
}

/// Parses config text and validates every cluster without resolving secrets.
fn check_config(text: &str) -> anyhow::Result<Config> {
    let config = Config::parse(text).context("invalid YAML")?;
    let mut seen = std::collections::BTreeSet::new();
    for c in &config.clusters {
        if c.name.is_empty() {
            bail!("a cluster has no name");
        }
        if !seen.insert(c.name.as_str()) {
            bail!("cluster {:?} is defined twice", c.name);
        }
        Profile {
            name: Some(c.name.clone()),
            cluster: c.clone(),
        }
        .validate()?;
    }
    if !config.current_cluster.is_empty() && config.cluster(&config.current_cluster).is_none() {
        bail!(
            "current-cluster {:?} is not one of the clusters",
            config.current_cluster
        );
    }
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn edited_config_is_validated() {
        check_config("clusters: [{name: a, brokers: [x:1]}]\ncurrent-cluster: a\n").unwrap();
        check_config(NEW_CONFIG).unwrap();
        for bad in [
            "clusters: [",
            "clusters: [{name: a, brokers: []}]",
            "clusters: [{name: a, brokers: [x:1]}, {name: a, brokers: [y:1]}]",
            "current-cluster: b\nclusters: [{name: a, brokers: [x:1]}]",
            "clusters: [{name: a, brokers: [x:1], security-protocol: SASL_SSL}]",
        ] {
            assert!(check_config(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn remove_question_mentions_keychain_secrets() {
        let mut c = Cluster {
            name: "prod".into(),
            ..Default::default()
        };
        assert_eq!(
            remove_question("prod", &c),
            "Remove cluster \"prod\" from the config?"
        );
        c.sasl = Some(kaf_core::config::Sasl {
            password: "keyring:kaf/prod/sasl".into(),
            ..Default::default()
        });
        let q = remove_question("prod", &c);
        assert!(q.contains("delete 1 secret stored"), "{q}");
    }

    #[test]
    fn redaction_keeps_references() {
        for (v, want) in [
            ("pw", "REDACTED"),
            ("cmd:echo pw", "REDACTED"),
            ("env:PW", "env:PW"),
            ("keyring:kaf/a/sasl", "keyring:kaf/a/sasl"),
            ("", ""),
        ] {
            let mut s = v.to_string();
            redact(&mut s);
            assert_eq!(s, want);
        }
    }
}
