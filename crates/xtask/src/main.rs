//! Release tooling (`cargo run -p xtask -- <command>`), see docs/releasing.md.
//!
//! - `assets`: man pages and shell completions from a built `kaf`.
//! - `package`: the release archive of one platform.
//! - `render`: SHA256SUMS and the Homebrew / AUR package files of a release
//!   (CLI and, when built, the desktop app).
//! - `changelog`: the CHANGELOG.md section of a version (GitHub release notes).

mod archive;
mod changelog;
mod render;

use std::path::PathBuf;
use std::process::Command;

use anyhow::{Context, bail};

const USAGE: &str = "\
usage: cargo run -p xtask -- <command>

  assets    --kaf PATH --out DIR
  package   --tag vX.Y.Z --target TRIPLE --bin PATH [--assets DIR] --out DIR
  render    --tag vX.Y.Z --dist DIR --out DIR [--repo DIR] [--placeholder]
            (--placeholder: zero checksums for missing artifacts, to check the templates)
  changelog --version X.Y.Z [--file CHANGELOG.md]
";

fn main() -> anyhow::Result<()> {
    let mut args = std::env::args().skip(1);
    let Some(cmd) = args.next() else {
        bail!("{USAGE}");
    };
    let flags = Flags::parse(args)?;
    match cmd.as_str() {
        "assets" => assets(&flags.path("kaf")?, &flags.path("out")?),
        "package" => {
            let target = flags.str("target")?;
            let bin = flags.path("bin")?;
            let out = flags.path("out")?;
            let assets_dir = match flags.opt_path("assets") {
                Some(d) => d,
                None => {
                    let d = out.join(format!("assets-{target}"));
                    assets(&bin, &d)?;
                    d
                }
            };
            let archive = archive::package(&archive::Package {
                tag: flags.str("tag")?,
                target,
                bin,
                assets: assets_dir,
                license: PathBuf::from("LICENSE"),
                readme: PathBuf::from("README.md"),
                out,
            })?;
            println!("{}", archive.display());
            Ok(())
        }
        "render" => render::run(&render::Options {
            tag: flags.str("tag")?,
            dist: flags.path("dist")?,
            out: flags.path("out")?,
            repo: flags.opt_path("repo").unwrap_or_else(|| PathBuf::from(".")),
            placeholder: flags.opt("placeholder").is_some(),
        }),
        "changelog" => {
            let file = flags
                .opt_path("file")
                .unwrap_or_else(|| PathBuf::from("CHANGELOG.md"));
            let text = std::fs::read_to_string(&file)
                .with_context(|| format!("cannot read {}", file.display()))?;
            print!("{}", changelog::section(&text, &flags.str("version")?)?);
            Ok(())
        }
        "-h" | "--help" | "help" => {
            print!("{USAGE}");
            Ok(())
        }
        other => bail!("unknown command {other:?}\n\n{USAGE}"),
    }
}

/// Runs `kaf generate man|completions` of a built binary into `out`.
fn assets(kaf: &std::path::Path, out: &std::path::Path) -> anyhow::Result<()> {
    for (what, dir) in [("man", "man"), ("completions", "completions")] {
        let status = Command::new(kaf)
            .args(["generate", what])
            .arg(out.join(dir))
            .status()
            .with_context(|| format!("cannot run {}", kaf.display()))?;
        if !status.success() {
            bail!("{} generate {what} failed ({status})", kaf.display());
        }
    }
    Ok(())
}

/// `--name value` pairs.
struct Flags(Vec<(String, String)>);

impl Flags {
    fn parse(args: impl Iterator<Item = String>) -> anyhow::Result<Self> {
        let mut args = args;
        let mut out = Vec::new();
        while let Some(a) = args.next() {
            let Some(name) = a.strip_prefix("--") else {
                bail!("unexpected argument {a:?}\n\n{USAGE}");
            };
            // Switches without a value.
            if name == "placeholder" {
                out.push((name.to_owned(), "true".to_owned()));
                continue;
            }
            let value = args
                .next()
                .with_context(|| format!("--{name} needs a value"))?;
            out.push((name.to_owned(), value));
        }
        Ok(Self(out))
    }

    fn opt(&self, name: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    }

    fn str(&self, name: &str) -> anyhow::Result<String> {
        self.opt(name)
            .map(str::to_owned)
            .with_context(|| format!("--{name} is required\n\n{USAGE}"))
    }

    fn path(&self, name: &str) -> anyhow::Result<PathBuf> {
        self.str(name).map(PathBuf::from)
    }

    fn opt_path(&self, name: &str) -> Option<PathBuf> {
        self.opt(name).map(PathBuf::from)
    }
}
