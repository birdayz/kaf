//! `kaf mcp`: MCP server for AI agents (RFC 0004).

use std::io::IsTerminal;
use std::path::PathBuf;

use anyhow::Context as _;
use clap::{Args, Subcommand, ValueEnum};
use kaf_mcp::install::{self, Change, Launch, McpClient};
use kaf_mcp::{KafServer, Options, Selection, Tier};

use crate::Ctx;
use crate::output::{Cell, Column, Style, Table};

#[derive(Args)]
#[command(args_conflicts_with_subcommands = true)]
pub struct McpArgs {
    #[command(subcommand)]
    cmd: Option<McpCmd>,
    #[command(flatten)]
    serve: ServeArgs,
}

#[derive(Subcommand)]
enum McpCmd {
    /// Add kaf to an MCP client's config (or print the snippet)
    Install(InstallArgs),
    /// List the tools an agent would see with these flags
    Tools(ServeArgs),
}

#[derive(Args, Clone, Default)]
struct ServeArgs {
    /// Enable write tools: produce, create topic, alter config, reset offsets
    #[arg(long)]
    allow_write: bool,
    /// Enable write and admin tools: deletions (implies --allow-write)
    #[arg(long)]
    allow_admin: bool,
    /// Expose these clusters (tools take a cluster argument); -c picks the default
    #[arg(
        long,
        value_delimiter = ',',
        value_name = "NAME,...",
        conflicts_with = "all_clusters"
    )]
    clusters: Vec<String>,
    /// Expose every cluster in the config
    #[arg(long)]
    all_clusters: bool,
    /// Append one JSON line per mutating tool call to FILE
    #[arg(long, value_name = "FILE")]
    audit_log: Option<PathBuf>,
}

#[derive(Args)]
struct InstallArgs {
    /// The MCP client to configure
    #[arg(value_enum)]
    client: ClientArg,
    /// Only print the config snippet; change nothing
    #[arg(long)]
    print: bool,
    /// Server name in the client's config
    #[arg(long, default_value = "kaf")]
    name: String,
    /// Command the client runs [default: this kaf binary]
    #[arg(long, value_name = "PATH")]
    command: Option<String>,
    /// Config file to edit instead of the client's user config
    #[arg(long, value_name = "PATH")]
    file: Option<PathBuf>,
    #[command(flatten)]
    serve: ServeArgs,
}

#[derive(Clone, Copy, ValueEnum)]
enum ClientArg {
    ClaudeCode,
    ClaudeDesktop,
    Cursor,
    Vscode,
}

impl From<ClientArg> for McpClient {
    fn from(c: ClientArg) -> Self {
        match c {
            ClientArg::ClaudeCode => McpClient::ClaudeCode,
            ClientArg::ClaudeDesktop => McpClient::ClaudeDesktop,
            ClientArg::Cursor => McpClient::Cursor,
            ClientArg::Vscode => McpClient::Vscode,
        }
    }
}

pub async fn run(ctx: &Ctx, args: McpArgs) -> anyhow::Result<()> {
    match args.cmd {
        None => serve(ctx, args.serve).await,
        Some(McpCmd::Install(a)) => install(ctx, a),
        Some(McpCmd::Tools(a)) => tools(ctx, a),
    }
}

fn server(ctx: &Ctx, a: ServeArgs) -> anyhow::Result<KafServer> {
    let sel = Selection {
        cluster: ctx.overrides.cluster.clone(),
        brokers: ctx.overrides.brokers.clone(),
        clusters: a.clusters,
        all_clusters: a.all_clusters,
        via: ctx.overrides.via.clone(),
        schema_registry: ctx.overrides.schema_registry.clone(),
    };
    let opts = Options {
        tier: Some(Tier::from_flags(a.allow_write, a.allow_admin)),
        audit_log: a.audit_log,
    };
    Ok(KafServer::new(&ctx.config, &sel, opts)?)
}

async fn serve(ctx: &Ctx, a: ServeArgs) -> anyhow::Result<()> {
    let server = server(ctx, a)?;
    if std::io::stdin().is_terminal() {
        eprintln!(
            "kaf mcp speaks the Model Context Protocol on stdin/stdout; MCP clients start it.\n\
             Serving {} ({} tier). Set up a client with `kaf mcp install <client>`.\n\
             Press Ctrl-D to quit.",
            server.scope().names().join(", "),
            server.tier()
        );
    }
    kaf_mcp::serve_stdio(server).await?;
    Ok(())
}

fn tools(ctx: &Ctx, a: ServeArgs) -> anyhow::Result<()> {
    let server = server(ctx, a)?;
    let rows = kaf_mcp::tool_infos(server.tier());
    let mut t = Table::new(vec![
        Column::left("NAME"),
        Column::left("TIER"),
        Column::left("EFFECT"),
        Column::left("DESCRIPTION"),
    ]);
    for i in &rows {
        let (effect, style) = if i.read_only {
            ("read-only", Style::Good)
        } else if i.destructive {
            ("destructive", Style::Bad)
        } else {
            ("write", Style::Warn)
        };
        t.row(vec![
            Cell::text(i.name),
            Cell::text(i.tier.as_str()).style(if i.tier == Tier::Read {
                Style::Muted
            } else {
                Style::Normal
            }),
            Cell::text(effect).style(style),
            Cell::text(i.description),
        ]);
    }
    if ctx.out.tty && ctx.out.format.is_none() {
        eprintln!(
            "{} tools for {} ({} tier)",
            rows.len(),
            server.scope().names().join(", "),
            server.tier()
        );
    }
    ctx.out.list(&rows, t, |r| r.name.to_string())?;
    Ok(())
}

fn install(ctx: &Ctx, a: InstallArgs) -> anyhow::Result<()> {
    let client: McpClient = a.client.into();
    // Fail closed before anything is printed or written: the launch args end up
    // in client config files, `--print` output and `claude mcp add-json` argv.
    reject_inline_credentials(ctx)?;
    // Validate the flags now rather than when the client first starts kaf.
    server(
        ctx,
        ServeArgs {
            audit_log: None,
            ..a.serve.clone()
        },
    )?;
    let launch = Launch {
        command: match a.command {
            Some(c) => c,
            None => std::env::current_exe()
                .ok()
                .and_then(|p| p.to_str().map(str::to_string))
                .unwrap_or_else(|| "kaf".into()),
        },
        args: launch_args(ctx, &a.serve)?,
    };

    if a.print {
        let doc = install::snippet(client, &a.name, &launch);
        println!("{}", serde_json::to_string_pretty(&doc)?);
        if client == McpClient::ClaudeCode && std::io::stderr().is_terminal() {
            eprintln!(
                "This is the format of a project's .mcp.json. To add kaf for your user, run:\n  {}",
                shell_join(&install::claude_code_command(&a.name, &launch))
            );
        }
        return Ok(());
    }

    let Some(path) = a.file.clone().or_else(|| client.config_path()) else {
        // Claude Code: register through its own CLI.
        let cmd = install::claude_code_command(&a.name, &launch);
        let status = std::process::Command::new(&cmd[0])
            .args(&cmd[1..])
            .stdout(std::process::Stdio::null())
            .status();
        return match status {
            Ok(s) if s.success() => {
                eprintln!("Added {} to Claude Code (user scope).", a.name);
                Ok(())
            }
            Ok(s) => anyhow::bail!(
                "`claude mcp add-json` failed ({s}); if {:?} already exists, remove it with \
                 `claude mcp remove --scope user {}` and retry",
                a.name,
                a.name
            ),
            Err(e) => anyhow::bail!(
                "cannot run `claude` ({e}); install Claude Code, or run this yourself:\n  {}",
                shell_join(&cmd)
            ),
        };
    };
    let change = install::install_file(&path, client, &a.name, &launch)?;
    match change {
        Change::Unchanged => eprintln!("{} is already set up in {}.", a.name, path.display()),
        Change::Added | Change::Updated => {
            let verb = if change == Change::Added {
                "Added"
            } else {
                "Updated"
            };
            eprintln!(
                "{verb} {} in {}. Restart {} to load it.",
                a.name,
                path.display(),
                client.product()
            );
        }
    }
    Ok(())
}

/// Arguments the client passes to `kaf`: the same scope and tier as given here.
fn launch_args(ctx: &Ctx, a: &ServeArgs) -> anyhow::Result<Vec<String>> {
    let absolute = |p: &std::path::Path| -> anyhow::Result<String> {
        let abs =
            std::path::absolute(p).with_context(|| format!("cannot resolve {}", p.display()))?;
        Ok(abs.to_string_lossy().into_owned())
    };
    let mut args = vec!["mcp".to_string()];
    if ctx.config_path.explicit {
        args.extend(["--config".into(), absolute(&ctx.config_path.path)?]);
    }
    if let Some(c) = &ctx.overrides.cluster {
        args.extend(["-c".into(), c.clone()]);
    }
    if let Some(b) = &ctx.overrides.brokers {
        args.extend(["-b".into(), b.join(",")]);
    }
    if let Some(v) = &ctx.overrides.via {
        args.extend(["--via".into(), v.clone()]);
    }
    if let Some(u) = &ctx.overrides.schema_registry {
        args.extend(["--schema-registry".into(), u.clone()]);
    }
    if !a.clusters.is_empty() {
        args.extend(["--clusters".into(), a.clusters.join(",")]);
    }
    if a.all_clusters {
        args.push("--all-clusters".into());
    }
    if a.allow_admin {
        args.push("--allow-admin".into());
    } else if a.allow_write {
        args.push("--allow-write".into());
    }
    if let Some(p) = &a.audit_log {
        args.extend(["--audit-log".into(), absolute(p)?]);
    }
    Ok(args)
}

/// Refuses `--via` / `--schema-registry` values (flags or `KAF_VIA` /
/// `KAF_SCHEMA_REGISTRY`) that embed credentials. Messages never echo the value.
fn reject_inline_credentials(ctx: &Ctx) -> anyhow::Result<()> {
    for (flag, env, value) in [
        ("--via", "KAF_VIA", ctx.overrides.via.as_deref()),
        (
            "--schema-registry",
            "KAF_SCHEMA_REGISTRY",
            ctx.overrides.schema_registry.as_deref(),
        ),
    ] {
        if value.is_some_and(has_inline_credentials) {
            anyhow::bail!(
                "{flag} (or {env}) contains inline credentials; `kaf mcp install` will not write \
                 them into a client config or print them. Put the credentials in the cluster's \
                 config (`kaf config add` / `kaf config edit`, using env:/keyring: references) \
                 and select it with -c, or drop the credentials from the URL"
            );
        }
    }
    Ok(())
}

/// Registry URLs may be comma-separated. Do not copy query strings or
/// fragments into launchers: any parameter can carry a token. SOCKS5 allows
/// delimiters (including '/' and ',') inside the password, unlike HTTP URLs.
fn has_inline_credentials(v: &str) -> bool {
    let v = v.trim();
    if let Some((scheme, rest)) = v.split_once("://") {
        if scheme.eq_ignore_ascii_case("ssh") {
            return rest
                .rsplit_once('@')
                .is_some_and(|(user, _)| user.contains(':'));
        }
        if scheme.eq_ignore_ascii_case("socks5") || scheme.eq_ignore_ascii_case("socks5h") {
            return rest.contains('@');
        }
    }
    v.split(',').any(|url| {
        let authority = url.split_once("://").map_or(url, |(_, rest)| rest);
        url.contains(['?', '#']) || authority.split('/').next().is_some_and(|a| a.contains('@'))
    })
}

/// Quotes arguments for a POSIX shell, for commands users copy.
fn shell_join(args: &[String]) -> String {
    args.iter()
        .map(|a| {
            let plain = !a.is_empty()
                && a.chars()
                    .all(|c| c.is_ascii_alphanumeric() || "-_./:=,@".contains(c));
            if plain {
                a.clone()
            } else {
                format!("'{}'", a.replace('\'', r"'\''"))
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_inline_credentials() {
        for v in [
            "socks5://bob:hunter2@proxy:1080",
            "socks5h://bob:@proxy:1080",
            "socks5://bob:foo/bar@proxy:1080",
            "https://sr,https://u:pw@other",
            "ssh://bob:pw@host",
            "https://user:pw@sr:8081",
            "https://token@sr:8081",
            "https://sr:8081/?api_key=abc",
            "http://sr/x?a=1&password=z",
        ] {
            assert!(has_inline_credentials(v), "{v}");
        }
        for v in [
            "socks5://proxy:1080",
            "ssh://bob@host:22",
            "ssh://host",
            "k8s://ctx/ns",
            "direct",
            "http://sr:8081",
            "https://sr/path@x",
        ] {
            assert!(!has_inline_credentials(v), "{v}");
        }
    }

    #[test]
    fn shell_quoting() {
        let s = shell_join(&["claude".into(), "{\"a\": 1}".into(), "it's".into()]);
        assert_eq!(s, r#"claude '{"a": 1}' 'it'\''s'"#);
    }
}
