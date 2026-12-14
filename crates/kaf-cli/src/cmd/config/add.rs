//! Adding clusters: provider commands, imports and the connectivity check
//! (RFC 0002 "Onboarding").

use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use clap::{Args, Subcommand, ValueEnum};
use kaf_core::config::Cluster;
use kaf_core::onboarding::{
    self, AddError, AddFailure, AddOptions, AddReport, AuthInput, CheckError, ConfluentInput,
    ConfluentOverrides, ImportEntry, ImportFailure, Imported, MskAuth, MskInput, RedpandaInput,
    SecretStore, Skip, Stored,
};
use kaf_core::sr_probe::{Detected, DetectedAuth, ProbeOptions};

use crate::Ctx;
use crate::output::Style;

/// Flags shared by every command that adds clusters.
#[derive(Args, Clone, Default)]
pub struct AddCommon {
    /// Skip the connectivity check after adding
    #[arg(long)]
    pub no_check: bool,
    /// Where to keep secrets: the OS keychain when available (auto), only the keychain, or inline in the config file (mode 0600)
    #[arg(long, value_enum, env = "KAF_SECRET_STORE", default_value_t = StoreArg::Auto)]
    pub secret_store: StoreArg,
    /// Replace an existing cluster with the same name
    #[arg(long)]
    pub force: bool,
    /// Don't look for a Schema Registry next to the brokers when none is given
    #[arg(long)]
    pub no_sr_probe: bool,
}

impl AddCommon {
    fn options(&self, select: bool) -> AddOptions {
        AddOptions {
            force: self.force,
            select,
            secret_store: self.secret_store.into(),
            probe: (!self.no_sr_probe).then(probe_options),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, ValueEnum)]
pub enum StoreArg {
    #[default]
    Auto,
    Keyring,
    Inline,
}

impl From<StoreArg> for SecretStore {
    fn from(s: StoreArg) -> Self {
        match s {
            StoreArg::Auto => Self::Auto,
            StoreArg::Keyring => Self::Keyring,
            StoreArg::Inline => Self::Inline,
        }
    }
}

/// Explicit authentication settings (`add-cluster`, `add generic`).
#[derive(Args, Clone, Default)]
pub struct AuthArgs {
    /// PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL [default: derived from the other flags]
    #[arg(long, value_name = "PROTOCOL")]
    pub security_protocol: Option<String>,
    /// PLAIN, SCRAM-SHA-256, SCRAM-SHA-512, OAUTHBEARER or AWS_MSK_IAM
    #[arg(long, value_name = "MECHANISM")]
    pub sasl_mechanism: Option<String>,
    /// SASL username
    #[arg(long)]
    pub username: Option<String>,
    /// SASL password, or a reference: env:NAME, cmd:COMMAND, keyring:SERVICE/ACCOUNT
    #[arg(long)]
    pub password: Option<String>,
    /// OAUTHBEARER static token (or a secret reference)
    #[arg(long)]
    pub token: Option<String>,
    /// OAUTHBEARER client ID (client credentials grant)
    #[arg(long)]
    pub client_id: Option<String>,
    /// OAUTHBEARER client secret (or a secret reference)
    #[arg(long)]
    pub client_secret: Option<String>,
    /// OAUTHBEARER token endpoint (https://...)
    #[arg(long, value_name = "URL")]
    pub token_url: Option<String>,
    /// OAUTHBEARER audience for the token request
    #[arg(
        long,
        value_name = "AUDIENCE",
        requires_all = ["client_id", "client_secret", "token_url"]
    )]
    pub oauth_audience: Option<String>,
    /// OAUTHBEARER scopes
    #[arg(long, value_delimiter = ',')]
    pub scopes: Vec<String>,
    /// CA certificate (PEM) to verify brokers [default: OS trust store]
    #[arg(long, value_name = "PATH")]
    pub ca_file: Option<String>,
    /// Client certificate (PEM) for mutual TLS; works together with SASL
    #[arg(long, value_name = "PATH")]
    pub client_cert: Option<String>,
    /// Client private key (PEM) for mutual TLS
    #[arg(long, value_name = "PATH")]
    pub client_key: Option<String>,
    /// Do not verify broker certificates (insecure)
    #[arg(long)]
    pub insecure: bool,
    /// AWS profile for AWS_MSK_IAM [default: default credential chain]
    #[arg(long, value_name = "PROFILE")]
    pub aws_profile: Option<String>,
    /// AWS region for AWS_MSK_IAM [default: from the broker hostname]
    #[arg(long, value_name = "REGION")]
    pub aws_region: Option<String>,
}

impl AuthArgs {
    /// Applies the flags to a cluster entry.
    pub fn apply(self, c: &mut Cluster) {
        AuthInput {
            security_protocol: self.security_protocol,
            sasl_mechanism: self.sasl_mechanism,
            username: self.username,
            password: self.password,
            token: self.token,
            client_id: self.client_id,
            client_secret: self.client_secret,
            token_url: self.token_url,
            audience: self.oauth_audience,
            scopes: self.scopes,
            ca_file: self.ca_file,
            client_cert: self.client_cert,
            client_key: self.client_key,
            insecure: self.insecure,
            aws_profile: self.aws_profile,
            aws_region: self.aws_region,
        }
        .apply(c);
    }
}

#[derive(Subcommand)]
pub enum AddProvider {
    /// Confluent Cloud (SASL_SSL, PLAIN with an API key)
    Confluent(ConfluentArgs),
    /// Redpanda Cloud (SASL_SSL, SCRAM)
    Redpanda(RedpandaArgs),
    /// Amazon MSK (IAM, SCRAM or mutual TLS)
    Msk(MskArgs),
    /// Azure Event Hubs (Kafka endpoint)
    #[command(name = "eventhubs", visible_alias = "eventhub")]
    EventHubs(EventHubsArgs),
    /// Any Kafka-compatible cluster with explicit auth settings
    Generic(GenericArgs),
    /// A Kafka cluster discovered in Kubernetes, reached through a built-in tunnel
    K8s(Box<crate::cmd::k8s::AddArgs>),
}

#[derive(Args)]
pub struct ConfluentArgs {
    pub name: String,
    /// Bootstrap server, e.g. pkc-abc12.eu-central-1.aws.confluent.cloud:9092
    #[arg(long, value_delimiter = ',', value_name = "HOST:PORT")]
    pub bootstrap: Vec<String>,
    /// Cluster API key
    #[arg(long)]
    pub api_key: Option<String>,
    /// Cluster API secret (or env:NAME / cmd:COMMAND)
    #[arg(long)]
    pub api_secret: Option<String>,
    /// Schema Registry URL
    #[arg(long, value_name = "URL")]
    pub sr_url: Option<String>,
    /// Schema Registry API key
    #[arg(long)]
    pub sr_api_key: Option<String>,
    /// Schema Registry API secret
    #[arg(long)]
    pub sr_api_secret: Option<String>,
    /// Read settings from a client.properties file (Confluent Cloud console → Clients); flags override it
    #[arg(long, value_name = "FILE")]
    pub from: Option<PathBuf>,
    #[command(flatten)]
    pub common: AddCommon,
}

#[derive(Args)]
pub struct RedpandaArgs {
    pub name: String,
    /// Seed broker, e.g. seed-abc.byoc.prd.cloud.redpanda.com:9092
    #[arg(long, value_delimiter = ',', value_name = "HOST:PORT", required = true)]
    pub bootstrap: Vec<String>,
    /// SASL user
    #[arg(long)]
    pub user: String,
    /// SASL password (or env:NAME / cmd:COMMAND)
    #[arg(long)]
    pub password: String,
    /// SCRAM-SHA-256 or SCRAM-SHA-512 [default: SCRAM-SHA-256]
    #[arg(long)]
    pub mechanism: Option<String>,
    /// Schema Registry URL (uses the same credentials)
    #[arg(long, value_name = "URL")]
    pub sr_url: Option<String>,
    #[command(flatten)]
    pub common: AddCommon,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
pub enum MskAuthArg {
    Iam,
    Scram,
    Tls,
}

#[derive(Args)]
pub struct MskArgs {
    pub name: String,
    /// Bootstrap brokers, e.g. b-1.orders.abc123.c2.kafka.eu-west-1.amazonaws.com:9098
    #[arg(long, value_delimiter = ',', value_name = "HOST:PORT")]
    pub bootstrap: Vec<String>,
    /// Resolve the bootstrap brokers from the cluster ARN (not implemented yet)
    #[arg(long, value_name = "ARN", conflicts_with = "bootstrap")]
    pub cluster_arn: Option<String>,
    /// Authentication mode
    #[arg(long, value_enum, default_value_t = MskAuthArg::Iam)]
    pub auth: MskAuthArg,
    /// AWS profile for IAM [default: default credential chain]
    #[arg(long)]
    pub profile: Option<String>,
    /// AWS region for IAM [default: from the broker hostname]
    #[arg(long)]
    pub region: Option<String>,
    /// SCRAM user (--auth scram)
    #[arg(long)]
    pub user: Option<String>,
    /// SCRAM password (--auth scram)
    #[arg(long)]
    pub password: Option<String>,
    /// CA certificate (PEM) [default: OS trust store] (--auth tls)
    #[arg(long, value_name = "PATH")]
    pub ca_file: Option<String>,
    /// Client certificate (PEM) (--auth tls)
    #[arg(long, value_name = "PATH")]
    pub client_cert: Option<String>,
    /// Client private key (PEM) (--auth tls)
    #[arg(long, value_name = "PATH")]
    pub client_key: Option<String>,
    #[command(flatten)]
    pub common: AddCommon,
}

#[derive(Args)]
pub struct EventHubsArgs {
    pub name: String,
    /// Connection string from Shared access policies (Endpoint=sb://...)
    #[arg(long, visible_alias = "eh-connstring", value_name = "CONNSTRING")]
    pub connection_string: String,
    /// Schema Registry URL
    #[arg(long, value_name = "URL")]
    pub schema_registry: Option<String>,
    #[command(flatten)]
    pub common: AddCommon,
}

#[derive(Args)]
pub struct GenericArgs {
    pub name: String,
    /// Bootstrap brokers
    #[arg(long, value_delimiter = ',', value_name = "HOST:PORT", required = true)]
    pub bootstrap: Vec<String>,
    /// Schema Registry URL
    #[arg(long, value_name = "URL")]
    pub schema_registry: Option<String>,
    #[command(flatten)]
    pub auth: AuthArgs,
    #[command(flatten)]
    pub common: AddCommon,
}

pub async fn provider(ctx: &mut Ctx, p: AddProvider) -> anyhow::Result<()> {
    let (cluster, common, warnings) = match p {
        AddProvider::K8s(a) => return crate::cmd::k8s::add(ctx, *a).await,
        AddProvider::Confluent(a) => {
            let (c, w) = confluent(&a)?;
            (c, a.common, w)
        }
        AddProvider::Redpanda(a) => {
            let c = onboarding::redpanda(
                &a.name,
                RedpandaInput {
                    bootstrap: a.bootstrap,
                    user: a.user,
                    password: a.password,
                    mechanism: a.mechanism,
                    sr_url: a.sr_url,
                },
            )?;
            (c, a.common, vec![])
        }
        AddProvider::Msk(a) => msk(a)?,
        AddProvider::EventHubs(a) => {
            let mut c = onboarding::eventhubs(&a.name, &a.connection_string)?;
            c.schema_registry_url = a.schema_registry.unwrap_or_default();
            (c, a.common, vec![])
        }
        AddProvider::Generic(a) => {
            let mut c = Cluster {
                name: a.name,
                provider: Some("generic".into()),
                brokers: a.bootstrap,
                schema_registry_url: a.schema_registry.unwrap_or_default(),
                ..Default::default()
            };
            a.auth.apply(&mut c);
            (c, a.common, vec![])
        }
    };
    add(ctx, cluster, &common, &warnings, true).await
}

fn confluent(a: &ConfluentArgs) -> anyhow::Result<(Cluster, Vec<String>)> {
    let Some(path) = &a.from else {
        let input = ConfluentInput {
            bootstrap: a.bootstrap.clone(),
            api_key: a.api_key.clone().unwrap_or_default(),
            api_secret: a.api_secret.clone().unwrap_or_default(),
            sr_url: a.sr_url.clone(),
            sr_api_key: a.sr_api_key.clone(),
            sr_api_secret: a.sr_api_secret.clone(),
        };
        return Ok((onboarding::confluent(&a.name, input)?, vec![]));
    };
    let text = read_file(path)?;
    let Imported { cluster, warnings } = onboarding::confluent_from_properties(
        &a.name,
        &text,
        ConfluentOverrides {
            bootstrap: a.bootstrap.clone(),
            api_key: a.api_key.clone(),
            api_secret: a.api_secret.clone(),
            sr_url: a.sr_url.clone(),
            sr_api_key: a.sr_api_key.clone(),
            sr_api_secret: a.sr_api_secret.clone(),
        },
    )?;
    Ok((cluster, warnings))
}

fn msk(a: MskArgs) -> anyhow::Result<(Cluster, AddCommon, Vec<String>)> {
    if let Some(arn) = &a.cluster_arn {
        bail!(
            "--cluster-arn is not implemented yet; look up the brokers with \
             `aws kafka get-bootstrap-brokers --cluster-arn {arn}` and pass them with --bootstrap"
        );
    }
    if a.bootstrap.is_empty() {
        bail!(
            "--bootstrap is required, e.g. --bootstrap b-1.orders.abc123.c2.kafka.eu-west-1.amazonaws.com:9098"
        );
    }
    let tls_hint = "--auth tls needs --client-cert and --client-key";
    let auth = match a.auth {
        MskAuthArg::Iam => MskAuth::Iam,
        MskAuthArg::Scram => MskAuth::Scram {
            user: a.user.unwrap_or_default(),
            password: a.password.unwrap_or_default(),
        },
        MskAuthArg::Tls => MskAuth::Tls {
            ca_file: a.ca_file,
            cert_file: a.client_cert.context(tls_hint)?,
            key_file: a.client_key.context(tls_hint)?,
        },
    };
    let warnings = onboarding::msk_port_hint(&auth, &a.bootstrap)
        .into_iter()
        .collect();
    let c = onboarding::msk(
        &a.name,
        MskInput {
            bootstrap: a.bootstrap,
            auth,
            profile: a.profile,
            region: a.region,
        },
    )?;
    Ok((c, a.common, warnings))
}

pub fn read_file(path: &Path) -> anyhow::Result<String> {
    std::fs::read_to_string(path).with_context(|| format!("cannot read {}", path.display()))
}

/// Validates, stores secrets, saves and checks a new cluster entry.
/// `select`: make it the current cluster (onboarding flows always do).
pub async fn add(
    ctx: &mut Ctx,
    cluster: Cluster,
    common: &AddCommon,
    warnings: &[String],
    select: bool,
) -> anyhow::Result<()> {
    let name = cluster.name.clone();
    let added = onboarding::add(
        &mut ctx.config,
        &ctx.config_path,
        cluster,
        warnings.to_vec(),
        &common.options(select),
    )
    .await;
    let added = match added {
        Ok(added) => added,
        Err(failure) => {
            let AddFailure { report, error } = *failure;
            render(ctx, &name, &report);
            return Err(add_error(error));
        }
    };
    render(ctx, &name, &added.report);
    if !common.no_check {
        check(ctx, &added.cluster).await;
    }
    Ok(())
}

/// The CLI's error for a failed add or import: the cause itself, so its
/// message and exit code stay those of the failing step.
fn add_error(error: AddError) -> anyhow::Error {
    match error {
        AddError::Exists(name) => anyhow::anyhow!(
            "cluster {name:?} already exists; use --force to replace it, or `kaf config remove-cluster {name}`"
        ),
        AddError::Onboarding(e) => e.into(),
        AddError::Invalid(e) => e.into(),
        AddError::Config(e) => e.into(),
        AddError::NothingImported => anyhow::anyhow!("nothing imported"),
    }
}

/// The stderr lines of an add, in the order things happened.
fn render(ctx: &Ctx, name: &str, report: &AddReport) {
    for w in &report.warnings {
        warn(ctx, w);
    }
    if let Some(found) = &report.detected {
        report_detected(ctx, found, "Detected");
    }
    if let Some(stored) = &report.stored {
        report_stored(ctx, stored);
    }
    if let Some(saved) = report.saved {
        let verb = if saved.replaced { "Replaced" } else { "Added" };
        if saved.current {
            eprintln!("{verb} cluster {name:?} and made it current.");
        } else {
            eprintln!("{verb} cluster {name:?}.");
        }
    }
}

/// Probe settings; `KAF_SR_PROBE_PORTS=18081,8081` overrides the registry ports
/// (for setups that publish the registry on another port, and for tests).
pub fn probe_options() -> ProbeOptions {
    let mut opts = ProbeOptions::default();
    if let Ok(v) = std::env::var("KAF_SR_PROBE_PORTS") {
        let ports: Vec<u16> = v.split(',').filter_map(|p| p.trim().parse().ok()).collect();
        if !ports.is_empty() {
            opts.ports = ports;
        }
    }
    opts
}

/// One-line description of a detection result; `verb` is "Detected" or "Found".
pub fn report_detected(ctx: &Ctx, found: &Detected, verb: &str) {
    match found.auth {
        DetectedAuth::None => eprintln!(
            "{} {verb} Schema Registry at {}{}",
            ctx.out.paint("✓", Style::Good),
            found.url,
            if verb == "Detected" {
                " (--no-sr-probe skips this check)."
            } else {
                "."
            }
        ),
        DetectedAuth::Required => warn(
            ctx,
            &format!(
                "{verb} Schema Registry at {}, but it requires credentials kaf doesn't have; set schema-registry-credentials with `kaf config edit`.",
                found.url
            ),
        ),
    }
}

pub fn warn(ctx: &Ctx, msg: &str) {
    eprintln!("{} {msg}", ctx.out.paint("warning:", Style::Warn));
}

fn report_stored(ctx: &Ctx, s: &Stored) {
    match s {
        Stored::Keyring(n) => eprintln!(
            "Stored {n} secret{} in the OS keychain.",
            if *n == 1 { "" } else { "s" }
        ),
        Stored::InlineFallback(reason) => warn(
            ctx,
            &format!(
                "{reason}\n  Secrets were saved in the config file instead (readable only by you)."
            ),
        ),
        Stored::Nothing | Stored::Inline => {}
    }
}

/// Connects and reads metadata, printing one status line. Failures don't fail
/// the command: the entry is kept, and `kaf doctor` explains the details.
pub async fn check(ctx: &Ctx, cluster: &Cluster) {
    let name = &cluster.name;
    // Through the cluster's via tunnel, if any (RFC 0007).
    let checked = onboarding::check(
        &ctx.config,
        cluster,
        onboarding::CHECK_TIMEOUT,
        |profile| async move { ctx.connect_profile(&profile).await },
    )
    .await;
    let secs = checked.elapsed.as_secs_f64();
    let plural = |n: usize| if n == 1 { "" } else { "s" };
    match checked.result {
        Ok(c) => eprintln!(
            "{} Connected in {secs:.1}s: {} broker{}, {} topic{}",
            ctx.out.paint("✓", Style::Good),
            c.brokers,
            plural(c.brokers),
            c.topics,
            plural(c.topics),
        ),
        Err(e) => {
            let message = match e {
                CheckError::Connect(e) => crate::exit::chain_message(&e),
                CheckError::Kafka(e) => crate::exit::chain_message(&e.into()),
                e @ CheckError::TimedOut(_) => e.to_string(),
            };
            eprintln!(
                "{} Could not connect to {name:?}: {message}\n  The cluster was saved. Run `kaf doctor -c {name}` for a step-by-step diagnosis, or `kaf config edit` to fix the settings.",
                ctx.out.paint("✗", Style::Bad),
            );
        }
    }
}

#[derive(Subcommand)]
pub enum ImportCmd {
    /// Confluent Cloud CLI config (~/.ccloud/config) as cluster "ccloud"
    Ccloud {
        /// Config file [default: ~/.ccloud/config]
        #[arg(long, value_name = "PATH")]
        file: Option<PathBuf>,
        #[command(flatten)]
        common: AddCommon,
    },
    /// rpk profiles (rpk.yaml); all profiles unless PROFILE is given
    Rpk {
        profile: Option<String>,
        /// rpk.yaml [default: rpk's config directory]
        #[arg(long, value_name = "PATH")]
        file: Option<PathBuf>,
        /// Cluster name [default: the profile name]; needs PROFILE
        #[arg(long, requires = "profile")]
        name: Option<String>,
        #[command(flatten)]
        common: AddCommon,
    },
    /// A Kafka client.properties file (Java or librdkafka keys)
    Properties {
        file: PathBuf,
        /// Cluster name [default: the file name without extension]
        #[arg(long)]
        name: Option<String>,
        #[command(flatten)]
        common: AddCommon,
    },
}

pub async fn import(ctx: &mut Ctx, cmd: ImportCmd) -> anyhow::Result<()> {
    match cmd {
        ImportCmd::Ccloud { file, common } => {
            let path = file
                .or_else(onboarding::ccloud_config_path)
                .context("cannot determine the home directory; use --file")?;
            let text = read_file(&path).context(
                "no Confluent Cloud config found; pass --file, or use `kaf config add confluent NAME --from client.properties`",
            )?;
            eprintln!("Importing Confluent Cloud config {}", path.display());
            let imported = onboarding::import_ccloud(&text)?;
            upsert(ctx, vec![imported], &common, false, |existing| {
                // kaf 0.2 wrote this entry without a provider (audit S7).
                existing
                    .provider
                    .as_deref()
                    .is_none_or(|p| p == "confluent")
            })
            .await
        }
        ImportCmd::Rpk {
            profile,
            file,
            name,
            common,
        } => {
            let path = file
                .or_else(onboarding::rpk_config_path)
                .context("cannot determine the config directory; use --file")?;
            let text = read_file(&path).context(
                "no rpk config found; create a profile with `rpk profile create` or `rpk cloud login`, or pass --file",
            )?;
            eprintln!("Importing rpk profiles from {}", path.display());
            let mut imported =
                onboarding::import_rpk_with(&text, profile.as_deref(), &ctx.config.providers)?;
            if let (Some(n), [one]) = (name, imported.as_mut_slice()) {
                one.cluster.name = n;
            }
            upsert(ctx, imported, &common, false, |existing| {
                existing.provider.as_deref() == Some("redpanda")
            })
            .await
        }
        ImportCmd::Properties { file, name, common } => {
            let name = match name {
                Some(n) => n,
                None => file
                    .file_stem()
                    .map(|s| s.to_string_lossy().into_owned())
                    .filter(|s| !s.is_empty())
                    .context("cannot derive a cluster name from the file name; use --name")?,
            };
            let text = read_file(&file)?;
            let Imported { cluster, warnings } =
                onboarding::from_properties(&name, &onboarding::parse_properties(&text))?;
            add(ctx, cluster, &common, &warnings, true).await
        }
    }
}

/// Imports are idempotent: an entry of the same name is updated when
/// `same_source` says it came from the same import (audit S7). Other entries
/// with that name are left alone unless --force. `select`: make the entries
/// current (the last one wins).
pub async fn upsert(
    ctx: &mut Ctx,
    imported: Vec<Imported>,
    common: &AddCommon,
    select: bool,
    same_source: impl Fn(&Cluster) -> bool,
) -> anyhow::Result<()> {
    let result = onboarding::import(
        &mut ctx.config,
        &ctx.config_path,
        imported,
        same_source,
        &common.options(select),
    )
    .await;
    let added = match result {
        Ok(report) => {
            render_import(ctx, report.entries);
            report.added
        }
        Err(failure) => {
            let ImportFailure { report, error } = *failure;
            render_import(ctx, report.entries);
            return Err(add_error(error));
        }
    };
    if !common.no_check {
        for c in &added {
            check(ctx, c).await;
        }
    }
    Ok(())
}

fn render_import(ctx: &Ctx, entries: Vec<ImportEntry>) {
    for e in entries {
        let name = &e.name;
        match e.skipped {
            Some(Skip::Exists) => warn(
                ctx,
                &format!(
                    "skipped {name:?}: a different cluster with that name exists; use --force to replace it, or --name"
                ),
            ),
            Some(Skip::Invalid(err)) => warn(
                ctx,
                &format!(
                    "skipped {name:?}: {}",
                    crate::exit::chain_message(&add_error(err))
                ),
            ),
            None => {
                render(ctx, name, &e.report);
                if let Some(applied) = e.applied {
                    eprintln!(
                        "{} cluster {name:?}.",
                        if applied.replaced { "Updated" } else { "Added" }
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[derive(Parser)]
    struct TestCli {
        #[command(flatten)]
        auth: AuthArgs,
    }

    #[test]
    fn oauth_audience_flag_sets_the_sasl_audience() {
        let cli = TestCli::try_parse_from([
            "test",
            "--client-id",
            "cid",
            "--client-secret",
            "secret",
            "--token-url",
            "https://idp/token",
            "--security-protocol",
            "SASL_SSL",
            "--oauth-audience",
            "cloudv2-production.redpanda.cloud",
        ])
        .unwrap();
        let mut c = Cluster::default();
        cli.auth.apply(&mut c);
        let sasl = c.sasl.unwrap();
        assert_eq!(sasl.mechanism, "OAUTHBEARER");
        assert_eq!(sasl.audience, "cloudv2-production.redpanda.cloud");
        assert_eq!(c.security_protocol, "SASL_SSL");
    }

    #[test]
    fn oauth_audience_requires_client_credentials() {
        let err = match TestCli::try_parse_from(["test", "--oauth-audience", "aud.example"]) {
            Err(err) => err.to_string(),
            Ok(_) => panic!("--oauth-audience without client credentials must be rejected"),
        };
        assert!(err.contains("--client-id"), "{err}");
        assert!(err.contains("--client-secret"), "{err}");
        assert!(err.contains("--token-url"), "{err}");
    }

    #[test]
    fn oauth_audience_with_client_credentials_reaches_the_profile() {
        let cli = TestCli::try_parse_from([
            "test",
            "--client-id",
            "cid",
            "--client-secret",
            "secret",
            "--token-url",
            "https://idp/token",
            "--security-protocol",
            "SASL_SSL",
            "--oauth-audience",
            "cloudv2-production.redpanda.cloud",
        ])
        .unwrap();
        let mut c = Cluster {
            brokers: vec!["b:9092".into()],
            ..Default::default()
        };
        cli.auth.apply(&mut c);
        let spec = kaf_core::profile::Profile {
            name: Some("c".into()),
            cluster: c,
            providers: Vec::new(),
        }
        .connect_spec()
        .unwrap();
        let Some(kaf_core::client::SaslSpec::OAuthBearerOidc(o)) = spec.sasl else {
            panic!("expected client credentials");
        };
        assert_eq!(
            o.audience.as_deref(),
            Some("cloudv2-production.redpanda.cloud")
        );
    }
}
