//! `kaf`: Kafka CLI inspired by kubectl & docker.

mod cmd;
mod compat;
mod confirm;
mod exit;
mod help;
mod output;
mod plugin;
mod record_out;

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

use clap::{CommandFactory, FromArgMatches, Parser, Subcommand};
use kaf_core::config::{Config, ConfigPath};
use kaf_core::profile::{Overrides, Profile};
use kaf_core::via::{Route, Routes};

use crate::output::{ColorChoice, Format, Out};

/// musl's allocator makes every per-record allocation several times slower
/// than glibc's; the static release binaries are musl builds.
#[cfg(target_env = "musl")]
#[global_allocator]
static ALLOC: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[derive(Parser)]
#[command(
    name = "kaf",
    version,
    about = "Kafka CLI inspired by kubectl & docker",
    propagate_version = true
)]
struct Cli {
    /// Config file [default: ~/.kaf/config]
    #[arg(
        long,
        global = true,
        env = "KAF_CONFIG",
        hide_env_values = true,
        value_name = "PATH"
    )]
    config: Option<PathBuf>,

    /// Use this cluster from the config for one invocation
    #[arg(
        short = 'c',
        long,
        global = true,
        env = "KAF_CLUSTER",
        value_name = "NAME"
    )]
    cluster: Option<String>,

    /// Bootstrap brokers, overriding the selected cluster's
    #[arg(
        short = 'b',
        long,
        global = true,
        env = "KAF_BROKERS",
        hide_env_values = true,
        value_delimiter = ',',
        value_name = "HOST:PORT"
    )]
    brokers: Option<Vec<String>>,

    /// Schema Registry URL, overriding the selected cluster's
    #[arg(
        long,
        global = true,
        env = "KAF_SCHEMA_REGISTRY",
        hide_env_values = true,
        value_name = "URL"
    )]
    schema_registry: Option<String>,

    /// Output format [default: table]
    #[arg(short = 'o', long, global = true, value_enum)]
    output: Option<Format>,

    /// Omit the header row of tables
    #[arg(long, global = true)]
    no_headers: bool,

    /// Select and order table columns, e.g. name,partitions (see -o wide for all)
    #[arg(long, global = true, value_delimiter = ',', value_name = "NAMES")]
    columns: Vec<String>,

    /// Sort tables by a column; prefix with - for descending
    #[arg(long, global = true, value_name = "COLUMN", allow_hyphen_values = true)]
    sort: Option<String>,

    /// When to use colors
    #[arg(long, global = true, value_enum, default_value_t = ColorChoice::Auto)]
    color: ColorChoice,

    /// Tunnel broker connections: k8s://[context]/[namespace], ssh://[user@]host[:port],
    /// socks5://host:port, or direct (overrides the cluster's via)
    #[arg(
        long,
        global = true,
        env = "KAF_VIA",
        hide_env_values = true,
        value_name = "URL"
    )]
    via: Option<String>,

    /// Kube context for Kubernetes discovery (`kubectl kaf`) [default: current context]
    #[arg(long, global = true, env = "KAF_KUBE_CONTEXT", value_name = "NAME")]
    kube_context: Option<String>,

    /// Kubernetes namespace for discovery (`kubectl kaf`) [default: the context's namespace]
    #[arg(long, global = true, env = "KAF_KUBE_NAMESPACE", value_name = "NAME")]
    kube_namespace: Option<String>,

    /// Skip confirmation prompts
    #[arg(short = 'y', long, global = true, alias = "noconfirm")]
    yes: bool,

    /// Debug logging to stderr; twice (-vv) for protocol traces
    #[arg(short = 'v', long, global = true, action = clap::ArgAction::Count)]
    verbose: u8,

    /// Use the local record cache: auto (interactive reads, query, group peek), on, off
    #[arg(
        long,
        global = true,
        env = "KAF_CACHE",
        value_name = "MODE",
        default_value = "auto",
        value_parser = clap::value_parser!(kaf_core::cache::CacheMode)
    )]
    cache: kaf_core::cache::CacheMode,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Manage kaf configuration and clusters
    #[command(subcommand)]
    Config(cmd::config::ConfigCmd),
    /// Manage clusters: list, discover, import, add, edit, sync
    #[command(alias = "cluster")]
    Clusters(cmd::clusters::ClustersArgs),
    /// Set up cluster providers (Kubernetes contexts)
    #[command(subcommand, alias = "providers")]
    Provider(cmd::provider::ProviderCmd),
    /// List brokers
    Nodes,
    /// Inspect brokers
    #[command(subcommand)]
    Node(cmd::cluster::NodeCmd),
    /// List topics
    Topics(cmd::topic::ListArgs),
    /// Create, describe and manage topics
    #[command(subcommand)]
    Topic(cmd::topic::TopicCmd),
    /// Diagnose connectivity to the cluster step by step
    Doctor(cmd::doctor::DoctorArgs),
    /// List consumer groups
    Groups(cmd::group::ListArgs),
    /// Inspect and manage consumer groups
    #[command(subcommand)]
    Group(cmd::group::GroupCmd),
    /// Read records from a topic
    Consume(cmd::consume::ConsumeArgs),
    /// Write records to a topic from stdin
    Produce(cmd::produce::ProduceArgs),
    /// Find records by key (reads only the key's partition)
    Query(cmd::consume::QueryArgs),
    /// MCP server for AI agents (Claude, Cursor, VS Code, ...)
    #[cfg(feature = "mcp")]
    Mcp(cmd::mcp::McpArgs),
    /// Discover Kafka clusters in Kubernetes
    #[command(subcommand)]
    K8s(cmd::k8s::K8sCmd),
    /// List Schema Registry subjects
    Schemas(cmd::schema::SchemasArgs),
    /// Browse and manage the Schema Registry
    Schema(cmd::schema::SchemaArgs),
    /// Interactive terminal UI
    #[cfg(feature = "tui")]
    Ui(cmd::ui::UiArgs),
    /// Open the desktop app (installed separately)
    Desktop(cmd::desktop::DesktopArgs),
    /// Inspect and manage the local record cache
    #[command(subcommand)]
    Cache(cmd::cache::CacheCmd),
    /// Generate shell completions (also of cluster, topic and group names)
    Completion {
        #[arg(value_enum)]
        shell: clap_complete::Shell,
    },
    /// Man pages and completion scripts for release archives
    #[command(hide = true, subcommand)]
    Generate(cmd::generate::GenerateCmd),
}

/// The command tree with examples, argument help and completers (help.rs).
fn command() -> clap::Command {
    help::polish(Cli::command())
}

/// Everything a command needs.
pub struct Ctx {
    pub config_path: ConfigPath,
    pub config: Config,
    pub overrides: Overrides,
    pub out: Out,
    /// `-y/--yes`: skip confirmation prompts.
    pub yes: bool,
    /// `--kube-context` / `--kube-namespace`: where Kubernetes discovery looks.
    pub kube_context: Option<String>,
    pub kube_namespace: Option<String>,
    /// `--cache`: whether reads go through the record cache (RFC 0010).
    pub cache_mode: kaf_core::cache::CacheMode,
    /// Started tunnels (RFC 0007), one per `via`; they live as long as the command.
    pub routes: Routes,
}

impl Ctx {
    pub fn profile(&self) -> anyhow::Result<Profile> {
        Ok(Profile::select(&self.config, &self.overrides)?)
    }

    /// The record cache for the selected cluster when this read should use
    /// it: `--cache` and the cluster's `cache:` setting decide, `auto_default`
    /// is the caller's answer for `--cache auto` (RFC 0010).
    pub fn record_cache(
        &self,
        auto_default: bool,
    ) -> anyhow::Result<Option<kaf_core::cache::RecordCache>> {
        let profile = self.profile()?;
        let settings = kaf_core::cache::CacheSettings::resolve(&self.config, &profile.cluster)
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        Ok(settings
            .enabled(self.cache_mode, auto_default)
            .then(|| settings.open())
            .flatten())
    }

    pub async fn connect(&self) -> anyhow::Result<kaf_core::client::Client> {
        self.connect_profile(&self.profile()?).await
    }

    /// The tunnel of `profile`'s `via`, started on first use and shared by
    /// everything in this command (Kafka connections and Schema Registry).
    /// Starting does no network I/O; the first connection (or
    /// [`Route::ready`]) loads the kubeconfig.
    pub fn route(&self, profile: &Profile) -> anyhow::Result<Option<Arc<Route>>> {
        let Some(via) = profile.via()? else {
            return Ok(None);
        };
        self.routes.get(&via).map(Some).map_err(|e| {
            anyhow::anyhow!(
                "cannot set up via {via} for {}: {e}",
                profile.display_name()
            )
        })
    }

    /// The Schema Registry client of the selected cluster, through its
    /// tunnel if it has one; `None` when no registry is configured.
    pub fn registry(&self) -> anyhow::Result<Option<Arc<kaf_core::codec::RegistryClient>>> {
        let profile = self.profile()?;
        let route = self.route(&profile)?;
        let Some(mut cfg) = profile.schema_registry_config_via(route.as_deref())? else {
            return Ok(None);
        };
        // A stalled registry is retried; say so instead of looking hung.
        if std::io::IsTerminal::is_terminal(&std::io::stderr()) {
            cfg.on_retry = Some(kaf_core::codec::RetryNotice(Arc::new(|m| {
                eprintln!("note: {m}");
            })));
        }
        let client = kaf_core::codec::RegistryClient::new(cfg).map_err(|e| {
            anyhow::anyhow!(
                "invalid schema registry config of {}: {e}",
                profile.display_name()
            )
        })?;
        Ok(Some(Arc::new(client)))
    }

    /// Connects to `profile`, through its `via` tunnel if it has one.
    pub async fn connect_profile(
        &self,
        profile: &Profile,
    ) -> anyhow::Result<kaf_core::client::Client> {
        let mut spec = profile.connect_spec()?;
        let route = self.route(profile)?;
        if let Some(r) = &route {
            r.ready().await.map_err(|e| {
                anyhow::anyhow!(
                    "cannot set up via {} for {}: {e}",
                    kaf_core::via::redact_via(profile.cluster.via.as_deref().unwrap_or_default()),
                    profile.display_name()
                )
            })?;
        }
        spec.proxy = route.as_ref().and_then(|r| r.proxy());
        let result = kaf_core::client::Client::connect(&spec).await;
        let path = route
            .as_ref()
            .map(|r| format!(" through {}", r.description()))
            .unwrap_or_default();
        let tunnel_error = route.as_ref().and_then(|r| r.last_error());
        result.map_err(|e| {
            let mut msg = format!(
                "cannot connect to {} ({}){path}: {e}",
                profile.display_name(),
                spec.bootstrap.join(",")
            );
            if let Some(t) = tunnel_error {
                msg.push_str(&format!("; tunnel: {t}"));
            }
            let doctor = match &profile.name {
                Some(name) => format!("kaf doctor -c {name}"),
                None => "kaf doctor".to_string(),
            };
            msg.push_str(&format!("\nhint: run `{doctor}` to find the failing step"));
            crate::exit::with_message(e, msg)
        })
    }
}

fn main() -> ExitCode {
    // `COMPLETE=SHELL kaf -- ...`: shell completion request; answers and exits.
    cmd::completion::handle_env(command);
    let plugin = plugin::invoked_as_plugin();
    let matches = if plugin {
        // `kubectl kaf ...`: kubectl's spelling of the kube flags, and usage
        // that shows how the user typed it.
        let cmd = command().bin_name("kubectl kaf");
        let args = compat::rewrite_args(plugin::rewrite_args(&cmd, std::env::args_os()));
        cmd.get_matches_from(args)
    } else {
        command().get_matches_from(compat::rewrite_args(std::env::args_os()))
    };
    let cli = Cli::from_arg_matches(&matches).unwrap_or_else(|e| e.exit());
    // The app handles its own config, logging and runtime, including for --synthetic.
    let result = if let Command::Desktop(args) = cli.command {
        cmd::desktop::run(args, &matches, plugin).map(|code| std::process::exit(code))
    } else {
        init_logging(cli.verbose);
        run(cli, plugin)
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            if e.downcast_ref::<std::io::Error>()
                .is_some_and(|io| io.kind() == std::io::ErrorKind::BrokenPipe)
            {
                return ExitCode::SUCCESS;
            }
            let color = std::io::IsTerminal::is_terminal(&std::io::stderr())
                && std::env::var_os("NO_COLOR").is_none();
            let label = if color {
                "\x1b[1;31merror:\x1b[0m"
            } else {
                "error:"
            };
            eprintln!("{label} {}", exit::chain_message(&e));
            ExitCode::from(exit::code(&e))
        }
    }
}

/// `-v` (debug) / `-vv` (trace) or `KAF_LOG` (an `EnvFilter` directive such as
/// `kaf_codec=debug`) turn on logging to stderr; stdout stays data.
fn init_logging(verbose: u8) {
    let directive = match (std::env::var("KAF_LOG").ok(), verbose) {
        (Some(d), _) if !d.is_empty() => d,
        (_, 0) => return,
        (_, 1) => "warn,krafka=debug,kaf=debug,kaf_core=debug,kaf_client=debug,kaf_codec=debug,kaf_k8s=debug,kaf_tunnel=debug".into(),
        _ => "trace".into(),
    };
    let Ok(filter) = tracing_subscriber::EnvFilter::try_new(&directive) else {
        eprintln!("warning: ignoring invalid KAF_LOG filter {directive:?}");
        return;
    };
    // A second subscriber (none expected) is not an error worth reporting.
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(
            std::io::IsTerminal::is_terminal(&std::io::stderr())
                && std::env::var_os("NO_COLOR").is_none(),
        )
        .try_init();
}

/// Commands that talk to the selected cluster (the `kubectl kaf` plugin
/// discovers one for these).
fn needs_cluster(c: &Command) -> bool {
    match c {
        Command::Config(_)
        | Command::Clusters(_)
        | Command::Provider(_)
        | Command::K8s(_)
        | Command::Completion { .. }
        | Command::Generate(_) => false,
        Command::Cache(c) => c.needs_cluster(),
        #[cfg(feature = "mcp")]
        Command::Mcp(_) => false,
        _ => true,
    }
}

/// Commands that may create a config file given with --config that doesn't exist yet.
fn creates_config(c: &Command) -> bool {
    match c {
        Command::Config(c) => c.creates_config(),
        Command::Clusters(c) => c.creates_config(),
        Command::Provider(c) => c.creates_config(),
        _ => false,
    }
}

fn run(cli: Cli, plugin: bool) -> anyhow::Result<()> {
    match cli.command {
        Command::Completion { shell } => {
            use std::io::Write;
            let script = cmd::completion::registration(&shell.to_string())?;
            std::io::stdout().write_all(&script)?;
            return Ok(());
        }
        Command::Generate(g) => return cmd::generate::run(g, command()),
        _ => {}
    }
    let config_path = ConfigPath::resolve(cli.config)?;
    let config = match Config::load(&config_path) {
        // Adding the first cluster creates an explicit --config file (audit S6).
        Err(kaf_core::config::ConfigError::NotFound { .. }) if creates_config(&cli.command) => {
            Config::default()
        }
        other => other?,
    };
    if let Some(mode) = config_path.loose_permissions()
        && config.has_inline_secrets()
    {
        eprintln!(
            "warning: {} has inline secrets and is readable by other users (mode {mode:o}); run: chmod 600 {}",
            config_path.path.display(),
            config_path.path.display()
        );
    }
    let mut ctx = Ctx {
        config_path,
        config,
        overrides: Overrides {
            cluster: cli.cluster,
            brokers: cli.brokers,
            via: cli.via,
            schema_registry: cli.schema_registry,
        },
        out: Out::new(cli.output, cli.no_headers, cli.color).with_arrange(cli.columns, cli.sort),
        yes: cli.yes,
        cache_mode: cli.cache,
        kube_context: cli.kube_context.clone(),
        kube_namespace: cli.kube_namespace.clone(),
        routes: Default::default(),
    };
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    if plugin && needs_cluster(&cli.command) {
        rt.block_on(plugin::use_discovered(
            &mut ctx,
            cli.kube_context.as_deref(),
            cli.kube_namespace.as_deref(),
        ))?;
    }
    // The TUI runs its own multi-threaded runtime.
    #[cfg(feature = "tui")]
    if let Command::Ui(args) = cli.command {
        return cmd::ui::run(&ctx, args);
    }
    let result = rt.block_on(async {
        match cli.command {
            Command::Config(c) => cmd::config::run(&mut ctx, c).await,
            Command::Clusters(c) => cmd::clusters::run(&mut ctx, c).await,
            Command::Provider(c) => cmd::provider::run(&mut ctx, c).await,
            Command::K8s(c) => cmd::k8s::run(&ctx, c).await,
            Command::Nodes => cmd::cluster::nodes(&ctx).await,
            Command::Node(c) => cmd::cluster::run(&ctx, c).await,
            Command::Topics(a) => cmd::topic::list(&ctx, a).await,
            Command::Topic(c) => cmd::topic::run(&ctx, c).await,
            Command::Doctor(a) => cmd::doctor::run(&ctx, a).await,
            Command::Groups(a) => cmd::group::list(&ctx, a).await,
            Command::Group(c) => cmd::group::run(&ctx, c).await,
            Command::Cache(c) => cmd::cache::run(&ctx, c).await,
            Command::Consume(a) => cmd::consume::consume(&ctx, a).await,
            Command::Produce(a) => cmd::produce::produce(&ctx, a).await,
            Command::Query(a) => cmd::consume::query(&ctx, a).await,
            #[cfg(feature = "mcp")]
            Command::Mcp(a) => cmd::mcp::run(&ctx, a).await,
            Command::Schemas(a) => cmd::schema::list(&ctx, a).await,
            Command::Schema(a) => cmd::schema::run(&ctx, a).await,
            Command::Desktop(_) | Command::Completion { .. } | Command::Generate(_) => {
                unreachable!()
            }
            #[cfg(feature = "tui")]
            Command::Ui(_) => unreachable!(),
        }
    });
    result.map_err(|e| with_tunnel_error(&ctx, e))
}

/// The Kafka and Schema Registry clients only see a generic SOCKS5 failure
/// when the tunnel cannot reach something; say why (RFC 0007).
fn with_tunnel_error(ctx: &Ctx, e: anyhow::Error) -> anyhow::Error {
    let msg = exit::chain_message(&e);
    if msg.contains("tunnel: ") {
        return e;
    }
    match ctx.routes.last_error() {
        Some(t) => crate::exit::with_message(e, format!("{msg}; tunnel: {t}")),
        None => e,
    }
}
