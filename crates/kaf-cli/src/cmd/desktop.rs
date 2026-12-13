//! Launch the separate desktop app without linking a graphics stack into kaf (RFC 0003).

use std::env;
use std::ffi::OsString;
use std::path::PathBuf;
use std::process::Command;

use anyhow::{Context, bail};
use clap::parser::ValueSource;
use clap::{ArgMatches, Args, CommandFactory};

#[derive(Args)]
#[command(disable_help_flag = true, disable_version_flag = true)]
pub struct DesktopArgs {
    /// Desktop options (run `kaf desktop --help` to list them)
    #[arg(
        trailing_var_arg = true,
        allow_hyphen_values = true,
        value_name = "OPTION"
    )]
    options: Vec<OsString>,
}

pub fn run(args: DesktopArgs, matches: &ArgMatches, plugin: bool) -> anyhow::Result<i32> {
    if plugin {
        bail!(
            "the desktop app cannot discover Kubernetes clusters; use `kaf desktop -c NAME` with a saved cluster"
        );
    }

    // Until the first app-specific option clap consumes global flags, even
    // after 'desktop'. Forward those too. Never copy env secrets onto argv.
    let mut argv = Vec::new();
    for option in crate::Cli::command()
        .get_arguments()
        .filter(|a| a.is_global_set())
    {
        let name = option.get_id().as_str();
        let Some(source) = matches.value_source(name) else {
            continue;
        };
        match name {
            "config" | "cluster" | "via" if source == ValueSource::CommandLine => {
                if let Some(value) = matches.get_raw(name).and_then(|mut values| values.next()) {
                    let mut arg = OsString::from(format!("--{name}="));
                    arg.push(value);
                    argv.push(arg);
                }
            }
            "brokers" | "schema_registry" | "kube_context" | "kube_namespace" => {
                let flag = name.replace('_', "-");
                let env = name.to_ascii_uppercase();
                bail!(
                    "kaf desktop does not support --{flag} or KAF_{env}; use a saved cluster with -c NAME instead"
                );
            }
            _ if source == ValueSource::CommandLine => {
                bail!(
                    "kaf desktop does not support --{}; run `kaf desktop --help` for options",
                    name.replace('_', "-")
                );
            }
            _ => {}
        }
    }
    let app = executable()?;
    let mut cmd = Command::new(&app);
    cmd.args(argv).args(args.options);

    #[cfg(target_os = "linux")]
    if app.file_name().is_some_and(|s| s == "kaf-desktop")
        && env::var_os("APPIMAGE_EXTRACT_AND_RUN").is_none()
        && !env::var_os("PATH").is_some_and(|paths| {
            env::split_paths(&paths).any(|p| p.is_absolute() && p.join("fusermount").is_file())
        })
    {
        // Match the installer menu entry on systems without FUSE.
        cmd.env("APPIMAGE_EXTRACT_AND_RUN", "1");
    }

    let context = || format!("cannot start {}", app.display());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // Keep stdin, stdout, stderr, signals and the exact exit status.
        Err(cmd.exec()).with_context(context)
    }
    #[cfg(not(unix))]
    {
        Ok(cmd.status().with_context(context)?.code().unwrap_or(1))
    }
}

fn executable() -> anyhow::Result<PathBuf> {
    // Pick a companion of this installation, not an arbitrary executable in
    // the working directory or on PATH. The source build keeps its Cargo name.
    let exe = env::current_exe().context("cannot locate the running kaf executable")?;
    let dir = exe
        .parent()
        .filter(|p| p.is_absolute())
        .context("cannot locate the kaf installation directory")?;
    let siblings = ["kaf-desktop", "kaf-app-gpui"]
        .into_iter()
        .map(|name| dir.join(name).with_extension(env::consts::EXE_EXTENSION));
    #[cfg(target_os = "macos")]
    let siblings = siblings.chain(
        std::iter::once(dir.to_owned())
            .chain(
                dirs::home_dir()
                    .filter(|p| p.is_absolute())
                    .map(|p| p.join("Applications")),
            )
            .chain([PathBuf::from("/Applications")])
            .map(|p| p.join("Kaf.app/Contents/MacOS/kaf-desktop")),
    );
    for path in siblings {
        // Do not silently fall back if an installation exists but is broken.
        match path.symlink_metadata() {
            Ok(_) => return Ok(path),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e).with_context(|| format!("cannot check {}", path.display())),
        }
    }
    bail!(
        "desktop app not found; kaf-desktop is missing from {}\n\
         hint: from a kaf 2 checkout, run `cargo build --locked --release -p kaf -p kaf-app-gpui`, then `./target/release/kaf desktop`",
        dir.display()
    )
}
