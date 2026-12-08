//! `kaf generate`: man pages and shell completion scripts for release
//! archives and packages (hidden; driven by `cargo run -p xtask`).

use std::path::{Path, PathBuf};

use anyhow::Context;
use clap::{Args, Subcommand};

#[derive(Subcommand)]
pub enum GenerateCmd {
    /// Write one man page per command (kaf.1, kaf-topic.1, ...) into DIR
    Man(DirArgs),
    /// Write the completion script of every shell into DIR
    Completions(DirArgs),
}

#[derive(Args)]
pub struct DirArgs {
    /// Output directory (created if missing)
    pub dir: PathBuf,
}

pub fn run(cmd: GenerateCmd, root: clap::Command) -> anyhow::Result<()> {
    match cmd {
        GenerateCmd::Man(a) => man(&a.dir, root),
        GenerateCmd::Completions(a) => completions(&a.dir),
    }
}

fn man(dir: &Path, root: clap::Command) -> anyhow::Result<()> {
    std::fs::create_dir_all(dir).with_context(|| format!("cannot create {}", dir.display()))?;
    let root = root.name("kaf").bin_name("kaf");
    clap_mangen::generate_to(root, dir)
        .with_context(|| format!("cannot write to {}", dir.display()))
}

/// Script file name per shell, as the shells' package conventions expect it.
pub const COMPLETION_FILES: &[(&str, &str)] = &[
    ("bash", "kaf.bash"),
    ("zsh", "_kaf"),
    ("fish", "kaf.fish"),
    ("powershell", "_kaf.ps1"),
    ("elvish", "kaf.elv"),
];

fn completions(dir: &Path) -> anyhow::Result<()> {
    std::fs::create_dir_all(dir).with_context(|| format!("cannot create {}", dir.display()))?;
    for (shell, file) in COMPLETION_FILES {
        let script = super::completion::registration(shell)?;
        std::fs::write(dir.join(file), script)
            .with_context(|| format!("cannot write {}", dir.join(file).display()))?;
    }
    Ok(())
}
