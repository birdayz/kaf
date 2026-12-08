//! SHA256SUMS and the package-manager files of a release, from the archives
//! the build jobs produced and the templates in packaging/.

use std::fs;
use std::path::Path;

use anyhow::{Context, bail};

use crate::archive::{archive_name, sha256_file};

const HOMEBREW: &str = include_str!("../../../packaging/homebrew/kaf.rb.in");
const AUR: &str = include_str!("../../../packaging/aur/PKGBUILD.in");

/// Targets every release has; the placeholder of each is `@SHA256_<KEY>@`.
const ARCHIVES: &[(&str, &str)] = &[
    ("LINUX_AMD64", "x86_64-unknown-linux-musl"),
    ("LINUX_ARM64", "aarch64-unknown-linux-musl"),
    ("DARWIN_UNIVERSAL", "universal-apple-darwin"),
    ("WINDOWS_AMD64", "x86_64-pc-windows-msvc"),
];

pub fn run(tag: &str, dist: &Path, out: &Path) -> anyhow::Result<()> {
    fs::create_dir_all(out)?;
    let mut sums = Vec::new();
    for (key, target) in ARCHIVES {
        let name = archive_name(tag, target)?;
        let path = dist.join(&name);
        let sum = sha256_file(&path)
            .with_context(|| format!("release archive {} is missing", path.display()))?;
        sums.push((*key, name, sum));
    }
    let mut text = String::new();
    for (_, name, sum) in &sums {
        text.push_str(&format!("{sum}  {name}\n"));
    }
    fs::write(out.join("SHA256SUMS"), &text)?;
    let hashes: Vec<(&str, &str)> = sums.iter().map(|(k, _, s)| (*k, s.as_str())).collect();
    fs::write(out.join("kaf.rb"), fill(HOMEBREW, tag, &hashes)?)?;
    fs::write(out.join("PKGBUILD"), fill(AUR, tag, &hashes)?)?;
    Ok(())
}

/// Replaces `@TAG@`, `@VERSION@`, `@PKGVER@` (AUR: no `-` allowed) and the
/// `@SHA256_<KEY>@` placeholders; any leftover placeholder is an error.
pub fn fill(template: &str, tag: &str, hashes: &[(&str, &str)]) -> anyhow::Result<String> {
    let Some(version) = tag.strip_prefix('v') else {
        bail!("tag {tag:?} must look like v2.0.0");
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

    #[test]
    fn templates_fill_completely() {
        let hashes: Vec<(&str, &str)> = ARCHIVES.iter().map(|(k, _)| (*k, "ab12")).collect();
        for tpl in [HOMEBREW, AUR] {
            let out = fill(tpl, "v2.0.0", &hashes).unwrap();
            assert!(out.contains("2.0.0"));
            assert!(!out.contains("@TAG@") && !out.contains("@VERSION@"));
        }
        let brew = fill(HOMEBREW, "v2.0.0", &hashes).unwrap();
        assert!(brew.contains("kaf_v2.0.0_darwin_universal.tar.gz"));
        assert!(brew.contains("kaf_v2.0.0_linux_arm64.tar.gz"));
    }

    #[test]
    fn prerelease_versions_are_valid_for_pkgbuild() {
        let hashes: Vec<(&str, &str)> = ARCHIVES.iter().map(|(k, _)| (*k, "ab12")).collect();
        let out = fill(AUR, "v2.0.0-rc.1", &hashes).unwrap();
        assert!(out.contains("pkgver=2.0.0_rc.1"), "{out}");
    }

    #[test]
    fn leftover_placeholders_and_bad_tags_fail() {
        assert!(fill("@SHA256_NOPE@", "v1.0.0", &[]).is_err());
        assert!(fill("x", "1.0.0", &[]).is_err());
    }
}
