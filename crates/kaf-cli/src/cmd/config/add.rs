//! Adding clusters: provider commands, imports and the connectivity check
//! (RFC 0002 "Onboarding").

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use anyhow::{Context, bail};
use clap::{Args, Subcommand, ValueEnum};
use kaf_core::config::{Aws, Cluster, Sasl, Tls};
use kaf_core::onboarding::{
    self, ConfluentInput, Imported, MskAuth, MskInput, RedpandaInput, SecretStore, Stored,
};
use kaf_core::profile::Profile;
use kaf_core::sr_probe::{self, Detected, DetectedAuth, ProbeOptions};

use crate::Ctx;
use crate::output::Style;

/// How long the post-add connectivity check may take.
const CHECK_TIMEOUT: Duration = Duration::from_secs(10);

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
        let tls = Tls {
            cafile: self.ca_file.unwrap_or_default(),
            clientfile: self.client_cert.unwrap_or_default(),
            clientkeyfile: self.client_key.unwrap_or_default(),
            insecure: self.insecure,
            ..Default::default()
        };
        if !tls.cafile.is_empty()
            || !tls.clientfile.is_empty()
            || !tls.clientkeyfile.is_empty()
            || tls.insecure
        {
            c.tls = Some(tls);
        }
        let aws = self.aws_profile.is_some() || self.aws_region.is_some();
        let oauth = self.client_id.is_some() || self.token_url.is_some() || self.token.is_some();
        let mechanism = match self.sasl_mechanism {
            Some(m) => Some(m.to_ascii_uppercase()),
            None if oauth => Some("OAUTHBEARER".into()),
            None if self.username.is_some() => Some("PLAIN".into()),
            None if aws => Some("AWS_MSK_IAM".into()),
            None => None,
        };
        if let Some(mechanism) = mechanism {
            c.sasl = Some(Sasl {
                mechanism,
                username: self.username.unwrap_or_default(),
                password: self.password.unwrap_or_default(),
                token: self.token.unwrap_or_default(),
                client_id: self.client_id.unwrap_or_default(),
                client_secret: self.client_secret.unwrap_or_default(),
                token_url: self.token_url.unwrap_or_default(),
                scopes: self.scopes,
                ..Default::default()
            });
        }
        if aws {
            c.aws = Some(Aws {
                profile: self.aws_profile,
                region: self.aws_region,
                ..Default::default()
            });
        }
        let msk_iam = c
            .sasl
            .as_ref()
            .is_some_and(|s| s.mechanism == "AWS_MSK_IAM");
        c.security_protocol = match self.security_protocol {
            Some(p) => p.to_ascii_uppercase(),
            // Written explicitly (RFC 0002), with the same inference as for
            // configs without it; MSK IAM only exists over TLS.
            None => match (c.sasl.is_some(), c.tls.is_some()) {
                (true, _) if msk_iam => "SASL_SSL",
                (true, true) => "SASL_SSL",
                (true, false) => "SASL_PLAINTEXT",
                (false, true) => "SSL",
                (false, false) => "",
            }
            .into(),
        };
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
    let Imported {
        cluster: mut c,
        warnings,
    } = onboarding::from_properties(&a.name, &onboarding::parse_properties(&text))?;
    // Flags override the file (e.g. to fill in {{ CLUSTER_API_KEY }}).
    c.provider = Some("confluent".into());
    if !a.bootstrap.is_empty() {
        c.brokers = a.bootstrap.clone();
    }
    if a.api_key.is_some() || a.api_secret.is_some() {
        let s = c.sasl.get_or_insert_with(|| Sasl {
            mechanism: "PLAIN".into(),
            ..Default::default()
        });
        if let Some(k) = &a.api_key {
            s.username = k.clone();
        }
        if let Some(v) = &a.api_secret {
            s.password = v.clone();
        }
        if c.security_protocol.is_empty() || c.security_protocol == "PLAINTEXT" {
            c.security_protocol = "SASL_SSL".into();
        }
    }
    if let Some(u) = &a.sr_url {
        c.schema_registry_url = u.clone();
    }
    if a.sr_api_key.is_some() || a.sr_api_secret.is_some() {
        let sr = c
            .schema_registry_credentials
            .get_or_insert_with(Default::default);
        if let Some(k) = &a.sr_api_key {
            sr.username = k.clone();
        }
        if let Some(v) = &a.sr_api_secret {
            sr.password = v.clone();
        }
    }
    Ok((c, warnings))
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
    mut cluster: Cluster,
    common: &AddCommon,
    warnings: &[String],
    select: bool,
) -> anyhow::Result<()> {
    let name = cluster.name.clone();
    if ctx.config.cluster(&name).is_some() && !common.force {
        bail!(
            "cluster {name:?} already exists; use --force to replace it, or `kaf config remove-cluster {name}`"
        );
    }
    onboarding::check_placeholders(&cluster, "")?;
    validate(&cluster)?;
    for w in warnings {
        warn(ctx, w);
    }
    detect_registry(ctx, &mut cluster, common).await;
    let stored = onboarding::store_secrets(&mut cluster, common.secret_store.into())?;
    report_stored(ctx, &stored);
    let replaced = ctx.config.upsert_cluster(cluster.clone());
    if select || ctx.config.current_cluster.is_empty() {
        ctx.config.use_cluster(&name)?;
    }
    ctx.config.save(&ctx.config_path)?;
    let verb = if replaced { "Replaced" } else { "Added" };
    if ctx.config.current_cluster == name {
        eprintln!("{verb} cluster {name:?} and made it current.");
    } else {
        eprintln!("{verb} cluster {name:?}.");
    }
    if !common.no_check {
        check(ctx, &cluster).await;
    }
    Ok(())
}

/// Looks for a Schema Registry when the cluster has none and uses what it
/// finds, saying so on stderr (RFC 0005). Never fails the command.
async fn detect_registry(ctx: &Ctx, cluster: &mut Cluster, common: &AddCommon) {
    if common.no_sr_probe || sr_probe::skip_reason(cluster).is_some() {
        return;
    }
    if let Some(found) = sr_probe::detect(cluster, &probe_options()).await {
        report_detected(ctx, &found, "Detected");
        found.apply(cluster);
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
        DetectedAuth::KafkaCredentials => eprintln!(
            "{} {verb} Schema Registry at {}, using the cluster's SASL user as its login.",
            ctx.out.paint("✓", Style::Good),
            found.url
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

pub fn validate(c: &Cluster) -> anyhow::Result<()> {
    Profile {
        name: Some(c.name.clone()),
        cluster: c.clone(),
    }
    .validate()?;
    Ok(())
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
    let start = Instant::now();
    let result = tokio::time::timeout(CHECK_TIMEOUT, async {
        let profile = Profile {
            name: Some(name.clone()),
            cluster: cluster.clone(),
        };
        // Through the cluster's via tunnel, if any (RFC 0007).
        let client = ctx.connect_profile(&profile).await?;
        let info = client.describe_cluster().await?;
        let topics = client.list_topics(false).await?;
        anyhow::Ok((info.brokers.len(), topics.len()))
    })
    .await
    .unwrap_or_else(|_| {
        Err(anyhow::anyhow!(
            "timed out after {}s",
            CHECK_TIMEOUT.as_secs()
        ))
    });
    let secs = start.elapsed().as_secs_f64();
    let plural = |n: usize| if n == 1 { "" } else { "s" };
    match result {
        Ok((brokers, topics)) => eprintln!(
            "{} Connected in {secs:.1}s: {brokers} broker{}, {topics} topic{}",
            ctx.out.paint("✓", Style::Good),
            plural(brokers),
            plural(topics),
        ),
        Err(e) => eprintln!(
            "{} Could not connect to {name:?}: {e:#}\n  The cluster was saved. Run `kaf doctor -c {name}` for a step-by-step diagnosis, or `kaf config edit` to fix the settings.",
            ctx.out.paint("✗", Style::Bad),
        ),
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
            upsert(ctx, vec![imported], &common, |existing| {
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
            let mut imported = onboarding::import_rpk(&text, profile.as_deref())?;
            if let (Some(n), [one]) = (name, imported.as_mut_slice()) {
                one.cluster.name = n;
            }
            upsert(ctx, imported, &common, |existing| {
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
/// with that name are left alone unless --force.
async fn upsert(
    ctx: &mut Ctx,
    imported: Vec<Imported>,
    common: &AddCommon,
    same_source: impl Fn(&Cluster) -> bool,
) -> anyhow::Result<()> {
    let mut added = Vec::new();
    for Imported {
        mut cluster,
        warnings,
    } in imported
    {
        let name = cluster.name.clone();
        if let Some(existing) = ctx.config.cluster(&name)
            && !same_source(existing)
            && !common.force
        {
            warn(
                ctx,
                &format!(
                    "skipped {name:?}: a different cluster with that name exists; use --force to replace it, or --name"
                ),
            );
            continue;
        }
        let checked = onboarding::check_placeholders(&cluster, "")
            .map_err(anyhow::Error::from)
            .and_then(|()| validate(&cluster));
        if let Err(e) = checked {
            warn(ctx, &format!("skipped {name:?}: {e:#}"));
            continue;
        }
        for w in &warnings {
            warn(ctx, w);
        }
        detect_registry(ctx, &mut cluster, common).await;
        let stored = onboarding::store_secrets(&mut cluster, common.secret_store.into())?;
        report_stored(ctx, &stored);
        let replaced = ctx.config.upsert_cluster(cluster.clone());
        if ctx.config.current_cluster.is_empty() {
            ctx.config.use_cluster(&name)?;
        }
        eprintln!(
            "{} cluster {name:?}.",
            if replaced { "Updated" } else { "Added" }
        );
        added.push(cluster);
    }
    if added.is_empty() {
        bail!("nothing imported");
    }
    ctx.config.save(&ctx.config_path)?;
    if !common.no_check {
        for c in &added {
            check(ctx, c).await;
        }
    }
    Ok(())
}
