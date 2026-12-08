//! `kaf`: Kafka CLI inspired by kubectl & docker.

mod cmd;
mod confirm;
mod output;
mod record_out;

use std::path::PathBuf;
use std::process::ExitCode;

use clap::{CommandFactory, Parser, Subcommand};
use kaf_core::config::{Config, ConfigPath};
use kaf_core::profile::{Overrides, Profile};

use crate::output::{ColorChoice, Format, Out};

#[derive(Parser)]
#[command(
    name = "kaf",
    version,
    about = "Kafka CLI inspired by kubectl & docker",
    propagate_version = true
)]
struct Cli {
    /// Config file [default: ~/.kaf/config]
    #[arg(long, global = true, env = "KAF_CONFIG", value_name = "PATH")]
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
        value_delimiter = ',',
        value_name = "HOST:PORT"
    )]
    brokers: Option<Vec<String>>,

    /// Schema Registry URL, overriding the selected cluster's
    #[arg(long, global = true, env = "KAF_SCHEMA_REGISTRY", value_name = "URL")]
    schema_registry: Option<String>,

    /// Output format [default: table]
    #[arg(short = 'o', long, global = true, value_enum)]
    output: Option<Format>,

    /// Omit the header row of tables
    #[arg(long, global = true)]
    no_headers: bool,

    /// When to use colors
    #[arg(long, global = true, value_enum, default_value_t = ColorChoice::Auto)]
    color: ColorChoice,

    /// Tunnel broker connections: k8s://[context]/[namespace], ssh://[user@]host[:port],
    /// socks5://host:port, or direct (overrides the cluster's via)
    #[arg(long, global = true, env = "KAF_VIA", value_name = "URL")]
    via: Option<String>,

    /// Skip confirmation prompts
    #[arg(short = 'y', long, global = true, alias = "noconfirm")]
    yes: bool,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Manage kaf configuration and clusters
    #[command(subcommand)]
    Config(cmd::config::ConfigCmd),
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
    /// Generate shell completions
    Completion {
        #[arg(value_enum)]
        shell: clap_complete::Shell,
    },
}

/// Everything a command needs.
pub struct Ctx {
    pub config_path: ConfigPath,
    pub config: Config,
    pub overrides: Overrides,
    pub out: Out,
    /// `-y/--yes`: skip confirmation prompts.
    pub yes: bool,
    /// Started tunnels (RFC 0007); they live as long as the command.
    pub routes: std::sync::Mutex<Vec<kaf_core::via::Route>>,
}

impl Ctx {
    pub fn profile(&self) -> anyhow::Result<Profile> {
        Ok(Profile::select(&self.config, &self.overrides)?)
    }

    pub async fn connect(&self) -> anyhow::Result<kaf_core::client::Client> {
        self.connect_profile(&self.profile()?).await
    }

    /// Connects to `profile`, through its `via` tunnel if it has one.
    pub async fn connect_profile(
        &self,
        profile: &Profile,
    ) -> anyhow::Result<kaf_core::client::Client> {
        let mut spec = profile.connect_spec()?;
        let route = match profile.via()? {
            Some(via) => Some(kaf_core::via::start(&via).await.map_err(|e| {
                anyhow::anyhow!(
                    "cannot set up via {via} for {}: {e}",
                    profile.display_name()
                )
            })?),
            None => None,
        };
        spec.proxy = route.as_ref().and_then(kaf_core::via::Route::proxy);
        let result = kaf_core::client::Client::connect(&spec).await;
        let path = route
            .as_ref()
            .map(|r| format!(" through {}", r.description()))
            .unwrap_or_default();
        let tunnel_error = route.as_ref().and_then(kaf_core::via::Route::last_error);
        if let Some(r) = route
            && let Ok(mut routes) = self.routes.lock()
        {
            routes.push(r);
        }
        result.map_err(|e| {
            let mut msg = format!(
                "cannot connect to {} ({}){path}: {e}",
                profile.display_name(),
                spec.bootstrap.join(",")
            );
            if let Some(t) = tunnel_error {
                msg.push_str(&format!("; tunnel: {t}"));
            }
            anyhow::anyhow!(msg)
        })
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(cli) {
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
            eprintln!("{label} {e:#}");
            ExitCode::FAILURE
        }
    }
}

fn run(cli: Cli) -> anyhow::Result<()> {
    if let Command::Completion { shell } = cli.command {
        clap_complete::generate(shell, &mut Cli::command(), "kaf", &mut std::io::stdout());
        return Ok(());
    }
    let config_path = ConfigPath::resolve(cli.config)?;
    let config = match Config::load(&config_path) {
        // Adding the first cluster creates an explicit --config file (audit S6).
        Err(kaf_core::config::ConfigError::NotFound { .. }) if matches!(&cli.command, Command::Config(c) if c.creates_config()) => {
            Config::default()
        }
        other => other?,
    };
    let mut ctx = Ctx {
        config_path,
        config,
        overrides: Overrides {
            cluster: cli.cluster,
            brokers: cli.brokers,
            via: cli.via,
            schema_registry: cli.schema_registry,
        },
        out: Out::new(cli.output, cli.no_headers, cli.color),
        yes: cli.yes,
        routes: Default::default(),
    };
    // The TUI runs its own multi-threaded runtime.
    #[cfg(feature = "tui")]
    if let Command::Ui(args) = cli.command {
        return cmd::ui::run(&ctx, args);
    }
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    rt.block_on(async {
        match cli.command {
            Command::Config(c) => cmd::config::run(&mut ctx, c).await,
            Command::K8s(c) => cmd::k8s::run(&ctx, c).await,
            Command::Nodes => cmd::cluster::nodes(&ctx).await,
            Command::Node(c) => cmd::cluster::run(&ctx, c).await,
            Command::Topics(a) => cmd::topic::list(&ctx, a).await,
            Command::Topic(c) => cmd::topic::run(&ctx, c).await,
            Command::Doctor(a) => cmd::doctor::run(&ctx, a).await,
            Command::Groups(a) => cmd::group::list(&ctx, a).await,
            Command::Group(c) => cmd::group::run(&ctx, c).await,
            Command::Consume(a) => cmd::consume::consume(&ctx, a).await,
            Command::Produce(a) => cmd::produce::produce(&ctx, a).await,
            Command::Query(a) => cmd::consume::query(&ctx, a).await,
            #[cfg(feature = "mcp")]
            Command::Mcp(a) => cmd::mcp::run(&ctx, a).await,
            Command::Schemas(a) => cmd::schema::list(&ctx, a).await,
            Command::Schema(a) => cmd::schema::run(&ctx, a).await,
            Command::Completion { .. } => unreachable!(),
            #[cfg(feature = "tui")]
            Command::Ui(_) => unreachable!(),
        }
    })
}
