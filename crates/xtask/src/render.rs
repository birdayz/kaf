//! SHA256SUMS and the package-manager files of a release, from the artifacts
//! the build jobs produced and the templates in packaging/.
//!
//! Always: the four CLI archives. Optional (present only when the desktop app
//! was built): the AppImage and the macOS dmg. Their package files (AUR
//! `kaf-desktop-bin`, the Homebrew cask) are rendered only then.

use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{Context, bail};

use crate::archive::{archive_name, sha256_file};

const KREW: &str = include_str!("../../../packaging/krew/kaf.yaml");
const HOMEBREW: &str = include_str!("../../../packaging/homebrew/kaf.rb.in");
const CASK: &str = include_str!("../../../packaging/homebrew/kaf-desktop.rb.in");
const AUR_BIN: &str = include_str!("../../../packaging/aur/kaf-bin.PKGBUILD.in");
const AUR_DESKTOP: &str = include_str!("../../../packaging/aur/kaf-desktop-bin.PKGBUILD.in");

/// The brand icon the desktop packages use, and the desktop entry (repo paths).
const ICON: &str = "assets/brand/icon-256.png";
const DESKTOP_ENTRY: &str = "packaging/desktop/kaf-desktop.desktop";

/// Checksum used for missing files with `--placeholder` (template checks in CI).
const PLACEHOLDER_SUM: &str = "0000000000000000000000000000000000000000000000000000000000000000";

pub struct Options {
    pub tag: String,
    pub dist: PathBuf,
    pub out: PathBuf,
    /// Repository checkout (for the icon and the desktop entry).
    pub repo: PathBuf,
    /// Render with zero checksums for missing artifacts instead of failing.
    pub placeholder: bool,
}

/// One release artifact: the key of its `@SHA256_<KEY>@` placeholder and its file name.
struct Artifact {
    key: &'static str,
    name: String,
    required: bool,
}

fn artifacts(tag: &str) -> anyhow::Result<Vec<Artifact>> {
    let archive = |key, target| -> anyhow::Result<Artifact> {
        Ok(Artifact {
            key,
            name: archive_name(tag, target)?,
            required: true,
        })
    };
    let optional = |key, name: String| Artifact {
        key,
        name,
        required: false,
    };
    Ok(vec![
        archive("LINUX_AMD64", "x86_64-unknown-linux-musl")?,
        archive("LINUX_ARM64", "aarch64-unknown-linux-musl")?,
        archive("DARWIN_UNIVERSAL", "universal-apple-darwin")?,
        archive("WINDOWS_AMD64", "x86_64-pc-windows-msvc")?,
        optional(
            "DESKTOP_APPIMAGE",
            format!("kaf-desktop_{tag}_linux_amd64.AppImage"),
        ),
        optional(
            "DESKTOP_DMG",
            format!("kaf-desktop_{tag}_darwin_universal.dmg"),
        ),
        optional("DESKTOP_ENTRY", format!("kaf-desktop_{tag}.desktop")),
        optional("DESKTOP_ICON", format!("kaf-desktop_{tag}.png")),
    ])
}

pub fn run(o: &Options) -> anyhow::Result<()> {
    fs::create_dir_all(&o.out)?;
    // --placeholder checks the templates without any artifacts: dist may not exist.
    fs::create_dir_all(&o.dist)?;
    let has_desktop = o.dist.join(&artifacts(&o.tag)?[4].name).exists()
        || o.dist.join(&artifacts(&o.tag)?[5].name).exists();
    // The desktop entry and icon travel with the desktop app: the AUR package
    // and the install script download them next to the AppImage.
    if has_desktop || o.placeholder {
        for (src, name) in [
            (DESKTOP_ENTRY, format!("kaf-desktop_{}.desktop", o.tag)),
            (ICON, format!("kaf-desktop_{}.png", o.tag)),
        ] {
            let from = o.repo.join(src);
            fs::copy(&from, o.dist.join(&name)).with_context(|| {
                format!("cannot copy {} into {}", from.display(), o.dist.display())
            })?;
        }
    }

    let mut sums = Vec::new(); // (key, name, sum)
    for a in artifacts(&o.tag)? {
        let path = o.dist.join(&a.name);
        if !path.exists() && !a.required && !o.placeholder {
            continue;
        }
        let sum = match sha256_file(&path) {
            Ok(s) => s,
            Err(_) if o.placeholder => PLACEHOLDER_SUM.to_owned(),
            Err(e) => {
                return Err(e)
                    .with_context(|| format!("release artifact {} is missing", path.display()));
            }
        };
        sums.push((a.key, a.name, sum));
    }
    let mut text = String::new();
    for (_, name, sum) in &sums {
        text.push_str(&format!("{sum}  {name}\n"));
    }
    fs::write(o.out.join("SHA256SUMS"), &text)?;

    let hashes: Vec<(&str, &str)> = sums.iter().map(|(k, _, s)| (*k, s.as_str())).collect();
    let has = |key: &str| hashes.iter().any(|(k, _)| *k == key);
    write(&o.out, "kaf.yaml", krew_manifest(&o.tag, &sums)?)?;
    write(&o.out, "kaf.rb", fill(HOMEBREW, &o.tag, &hashes)?)?;
    write(&o.out, "kaf-bin.PKGBUILD", fill(AUR_BIN, &o.tag, &hashes)?)?;
    if has("DESKTOP_APPIMAGE") {
        write(
            &o.out,
            "kaf-desktop-bin.PKGBUILD",
            fill(AUR_DESKTOP, &o.tag, &hashes)?,
        )?;
    }
    if has("DESKTOP_DMG") {
        write(&o.out, "kaf-desktop.rb", fill(CASK, &o.tag, &hashes)?)?;
    }
    Ok(())
}

/// Render the bot's template for manual installation and the first index PR.
/// Match whole release URLs so a typo cannot give an archive the wrong hash.
fn krew_manifest(tag: &str, sums: &[(&str, String, String)]) -> anyhow::Result<String> {
    let mut manifest = KREW.replace("{{ .TagName }}", tag);
    for (_, name, sum) in sums {
        let url = format!("https://github.com/birdayz/kaf/releases/download/{tag}/{name}");
        let directive = format!(r#"{{{{addURIAndSha "{url}" .TagName | indent 6 }}}}"#);
        manifest = manifest.replace(&directive, &format!("uri: {url}\n      sha256: \"{sum}\""));
    }
    if manifest.contains("{{") {
        bail!("unresolved Krew directive; check the archive URLs in packaging/krew/kaf.yaml");
    }
    Ok(manifest)
}

fn write(dir: &Path, name: &str, text: String) -> anyhow::Result<()> {
    fs::write(dir.join(name), text).with_context(|| format!("cannot write {name}"))
}

/// Replaces `@TAG@`, `@VERSION@`, `@PKGVER@` (AUR: no `-` allowed) and the
/// `@SHA256_<KEY>@` placeholders; any leftover placeholder is an error.
pub fn fill(template: &str, tag: &str, hashes: &[(&str, &str)]) -> anyhow::Result<String> {
    let Some(version) = tag.strip_prefix('v') else {
        bail!("tag {tag:?} must look like v1.0.0");
    };
    let mut text = template
        .replace("@TAG@", tag)
        .replace("@VERSION@", version)
        .replace("@PKGVER@", &version.replace('-', "_"));
    for (key, sum) in hashes {
        text = text.replace(&format!("@SHA256_{key}@"), sum);
    }
    if let Some(p) = leftover_placeholder(&text) {
        bail!("unreplaced placeholder {p}");
    }
    Ok(text)
}

/// The first `@UPPER_CASE@` left in `text`.
fn leftover_placeholder(text: &str) -> Option<&str> {
    let mut rest = text;
    while let Some(i) = rest.find('@') {
        let after = &rest[i + 1..];
        let j = after.find('@')?;
        let name = &after[..j];
        if !name.is_empty()
            && name
                .chars()
                .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
        {
            return Some(&rest[i..i + j + 2]);
        }
        rest = &after[j..];
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    fn all_hashes(tag: &str) -> Vec<(&'static str, &'static str)> {
        artifacts(tag)
            .unwrap()
            .into_iter()
            .map(|a| (a.key, "ab12"))
            .collect()
    }

    fn repo_root() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
    }

    #[test]
    fn placeholder_render_from_clean_checkout_creates_dist() {
        // CI: render --dist dist --placeholder before any artifact (or dist/) exists.
        let dir = tempfile::tempdir().unwrap();
        let o = Options {
            tag: "v0.0.0-ci".into(),
            dist: dir.path().join("dist"),
            out: dir.path().join("out"),
            repo: repo_root(),
            placeholder: true,
        };
        run(&o).unwrap();
        assert!(o.dist.join("kaf-desktop_v0.0.0-ci.desktop").exists());
        assert!(o.out.join("kaf-desktop-bin.PKGBUILD").exists());
    }

    #[test]
    fn templates_fill_completely() {
        let hashes = all_hashes("v1.0.0");
        for tpl in [HOMEBREW, CASK, AUR_BIN, AUR_DESKTOP] {
            let out = fill(tpl, "v1.0.0", &hashes).unwrap();
            assert!(out.contains("1.0.0"));
            assert!(!out.contains("@TAG@") && !out.contains("@VERSION@"));
        }
        let brew = fill(HOMEBREW, "v1.0.0", &hashes).unwrap();
        assert!(brew.contains("kaf_v1.0.0_darwin_universal.tar.gz"));
        assert!(brew.contains("kaf_v1.0.0_linux_arm64.tar.gz"));
        let cask = fill(CASK, "v1.0.0", &hashes).unwrap();
        assert!(cask.contains("kaf-desktop_v1.0.0_darwin_universal.dmg"));
        let aur = fill(AUR_DESKTOP, "v1.0.0", &hashes).unwrap();
        assert!(aur.contains("kaf-desktop_${_tag}_linux_amd64.AppImage"));
    }

    #[test]
    fn prerelease_versions_are_valid_for_pkgbuild() {
        let out = fill(AUR_BIN, "v1.0.0-rc.1", &all_hashes("v1.0.0-rc.1")).unwrap();
        assert!(out.contains("pkgver=1.0.0_rc.1"), "{out}");
    }

    #[test]
    fn leftover_placeholders_and_bad_tags_fail() {
        assert!(fill("@SHA256_NOPE@", "v1.0.0", &[]).is_err());
        assert!(fill("x", "1.0.0", &[]).is_err());
    }

    #[test]
    fn artifact_names_match_the_templates_and_installers() {
        // The names the AUR/Homebrew templates and packaging/install.sh download.
        let names: Vec<String> = artifacts("v1.0.0")
            .unwrap()
            .into_iter()
            .map(|a| a.name)
            .collect();
        for want in [
            "kaf_v1.0.0_linux_amd64.tar.gz",
            "kaf_v1.0.0_linux_arm64.tar.gz",
            "kaf_v1.0.0_darwin_universal.tar.gz",
            "kaf_v1.0.0_windows_amd64.zip",
            "kaf-desktop_v1.0.0_linux_amd64.AppImage",
            "kaf-desktop_v1.0.0_darwin_universal.dmg",
            "kaf-desktop_v1.0.0.desktop",
            "kaf-desktop_v1.0.0.png",
        ] {
            assert!(names.iter().any(|n| n == want), "{want} in {names:?}");
        }
        let installer = fs::read_to_string(repo_root().join("packaging/install.sh")).unwrap();
        for part in [
            "kaf_${tag}_${os}_${arch}.tar.gz",
            "kaf-desktop_${tag}_linux_amd64.AppImage",
        ] {
            assert!(installer.contains(part), "install.sh lacks {part}");
        }
    }

    #[test]
    fn render_with_and_without_desktop() {
        let dir = tempfile::tempdir().unwrap();
        let dist = dir.path().join("dist");
        fs::create_dir_all(&dist).unwrap();
        for a in artifacts("v1.0.0")
            .unwrap()
            .into_iter()
            .filter(|a| a.required)
        {
            fs::write(dist.join(&a.name), a.name.as_bytes()).unwrap();
        }
        let mut o = Options {
            tag: "v1.0.0".into(),
            dist: dist.clone(),
            out: dir.path().join("out"),
            repo: repo_root(),
            placeholder: false,
        };
        run(&o).unwrap();
        let sums = fs::read_to_string(o.out.join("SHA256SUMS")).unwrap();
        assert_eq!(sums.lines().count(), 4, "{sums}");
        let manifest = fs::read_to_string(o.out.join("kaf.yaml")).unwrap();
        assert!(manifest.contains(r#"version: "v1.0.0""#));
        assert_eq!(manifest.matches("sha256: ").count(), 5);
        for line in sums.lines() {
            let (digest, name) = line.split_once("  ").unwrap();
            let entry = format!("/v1.0.0/{name}\n      sha256: \"{digest}\"");
            let platforms = if name.contains("darwin_universal") {
                2
            } else {
                1
            };
            assert_eq!(manifest.matches(&entry).count(), platforms, "{name}");
        }
        assert!(krew_manifest("v1.0.0", &[]).is_err());
        assert!(o.out.join("kaf.rb").exists() && o.out.join("kaf-bin.PKGBUILD").exists());
        assert!(!o.out.join("kaf-desktop-bin.PKGBUILD").exists());
        assert!(!o.out.join("kaf-desktop.rb").exists());

        // With the desktop artifacts: four more lines (2 + entry + icon), both package files.
        // The plugin still installs just the CLI.
        for n in [
            "kaf-desktop_v1.0.0_linux_amd64.AppImage",
            "kaf-desktop_v1.0.0_darwin_universal.dmg",
        ] {
            fs::write(dist.join(n), n.as_bytes()).unwrap();
        }
        o.out = dir.path().join("out2");
        run(&o).unwrap();
        let sums = fs::read_to_string(o.out.join("SHA256SUMS")).unwrap();
        assert_eq!(sums.lines().count(), 8, "{sums}");
        assert_eq!(
            fs::read_to_string(o.out.join("kaf.yaml")).unwrap(),
            manifest
        );
        assert!(o.out.join("kaf-desktop-bin.PKGBUILD").exists());
        assert!(o.out.join("kaf-desktop.rb").exists());
        assert!(dist.join("kaf-desktop_v1.0.0.png").exists());
    }

    #[test]
    fn missing_required_artifact_fails_unless_placeholder() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir_all(dir.path().join("dist")).unwrap();
        let mut o = Options {
            tag: "v0.0.0-ci".into(),
            dist: dir.path().join("dist"),
            out: dir.path().join("out"),
            repo: repo_root(),
            placeholder: false,
        };
        assert!(run(&o).is_err());
        o.placeholder = true;
        run(&o).unwrap();
        assert!(o.out.join("kaf-desktop-bin.PKGBUILD").exists());
        assert!(o.out.join("kaf-desktop.rb").exists());
    }
}
