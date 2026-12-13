//! Release archives: `kaf_<tag>_<os>_<arch>.tar.gz` (`.zip` on Windows).
//!
//! The names and the flat layout (`kaf` and `LICENSE` at the top level) are
//! what the Krew manifest, the Homebrew formula, the AUR package and the
//! install scripts expect. Man pages and completion scripts ride along in
//! `man/` and `completions/`.

use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, bail};
use flate2::Compression;
use flate2::write::GzEncoder;
use sha2::{Digest, Sha256};

pub struct Package {
    pub tag: String,
    /// Rust target triple, or `universal-apple-darwin` for the lipo'd macOS binary.
    pub target: String,
    pub bin: PathBuf,
    /// Directory with `man/` and `completions/`.
    pub assets: PathBuf,
    pub license: PathBuf,
    pub readme: PathBuf,
    pub out: PathBuf,
}

/// `(os, arch)` in the archive name, and whether it is a zip.
pub fn platform(target: &str) -> anyhow::Result<(&'static str, &'static str, bool)> {
    Ok(match target {
        "x86_64-unknown-linux-musl" => ("linux", "amd64", false),
        "aarch64-unknown-linux-musl" => ("linux", "arm64", false),
        "universal-apple-darwin" => ("darwin", "universal", false),
        "x86_64-apple-darwin" => ("darwin", "amd64", false),
        "aarch64-apple-darwin" => ("darwin", "arm64", false),
        "x86_64-pc-windows-msvc" => ("windows", "amd64", true),
        other => bail!("no release archive is defined for target {other}"),
    })
}

pub fn archive_name(tag: &str, target: &str) -> anyhow::Result<String> {
    let (os, arch, zip) = platform(target)?;
    Ok(format!(
        "kaf_{tag}_{os}_{arch}.{}",
        if zip { "zip" } else { "tar.gz" }
    ))
}

/// The files of an archive: (name inside the archive, path on disk, executable).
fn entries(p: &Package) -> anyhow::Result<Vec<(String, PathBuf, bool)>> {
    let exe = if p.target.contains("windows") {
        "kaf.exe"
    } else {
        "kaf"
    };
    let mut files = vec![
        (exe.to_owned(), p.bin.clone(), true),
        ("LICENSE".to_owned(), p.license.clone(), false),
        ("README.md".to_owned(), p.readme.clone(), false),
    ];
    for dir in ["man", "completions"] {
        let mut names: Vec<_> = fs::read_dir(p.assets.join(dir))
            .with_context(|| format!("no {dir}/ in {}; run `xtask assets`", p.assets.display()))?
            .collect::<Result<_, _>>()?;
        names.sort_by_key(|e| e.file_name());
        if names.is_empty() {
            bail!("{}/{dir} is empty", p.assets.display());
        }
        for e in names {
            files.push((
                format!("{dir}/{}", e.file_name().to_string_lossy()),
                e.path(),
                false,
            ));
        }
    }
    Ok(files)
}

/// Writes the archive and its `.sha256` next to it; returns the archive path.
pub fn package(p: &Package) -> anyhow::Result<PathBuf> {
    fs::create_dir_all(&p.out)?;
    let name = archive_name(&p.tag, &p.target)?;
    let path = p.out.join(&name);
    let files = entries(p)?;
    if platform(&p.target)?.2 {
        write_zip(&path, &files, &p.tag)?;
    } else {
        write_tar_gz(&path, &files, &p.tag)?;
    }
    let sum = sha256_file(&path)?;
    fs::write(
        p.out.join(format!("{name}.sha256")),
        format!("{sum}  {name}\n"),
    )?;
    Ok(path)
}

/// The archive doesn't ship the docs tree. Resolve the README's guide links
/// against this release, not whatever version happens to be on master.
fn entry_bytes(name: &str, src: &Path, tag: &str) -> anyhow::Result<Vec<u8>> {
    let data = fs::read(src).with_context(|| format!("cannot read {}", src.display()))?;
    if name != "README.md" {
        return Ok(data);
    }
    let repo = env!("CARGO_PKG_REPOSITORY");
    let docs = format!("{repo}/blob/{tag}/docs/");
    let raw = format!("{repo}/raw/{tag}");
    Ok(String::from_utf8(data)?
        .replace("href=\"docs/", &format!("href=\"{docs}"))
        .replace(
            "](docs/gui-spikes/img/",
            &format!("]({raw}/docs/gui-spikes/img/"),
        )
        .replace("](docs/", &format!("]({docs}"))
        .replace("src=\"docs/", &format!("src=\"{raw}/docs/"))
        .replace("src=\"assets/brand/", &format!("src=\"{raw}/assets/brand/"))
        .replace(
            "srcset=\"assets/brand/",
            &format!("srcset=\"{raw}/assets/brand/"),
        )
        .into_bytes())
}

fn write_tar_gz(path: &Path, files: &[(String, PathBuf, bool)], tag: &str) -> anyhow::Result<()> {
    let gz = GzEncoder::new(File::create(path)?, Compression::best());
    let mut tar = tar::Builder::new(gz);
    for (name, src, exec) in files {
        let data = entry_bytes(name, src, tag)?;
        let mut h = tar::Header::new_gnu();
        h.set_size(data.len() as u64);
        h.set_mode(if *exec { 0o755 } else { 0o644 });
        h.set_mtime(0);
        h.set_uid(0);
        h.set_gid(0);
        tar.append_data(&mut h, name, data.as_slice())?;
    }
    tar.into_inner()?.finish()?.flush()?;
    Ok(())
}

fn write_zip(path: &Path, files: &[(String, PathBuf, bool)], tag: &str) -> anyhow::Result<()> {
    let mut zip = zip::ZipWriter::new(File::create(path)?);
    for (name, src, exec) in files {
        let opts = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Deflated)
            .unix_permissions(if *exec { 0o755 } else { 0o644 });
        zip.start_file(name, opts)?;
        zip.write_all(&entry_bytes(name, src, tag)?)?;
    }
    zip.finish()?;
    Ok(())
}

pub fn sha256_file(path: &Path) -> anyhow::Result<String> {
    use std::io::Read;
    let mut hasher = Sha256::new();
    let mut file = File::open(path)?;
    let mut buf = vec![0u8; 64 * 1024];
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
    }
    Ok(hasher
        .finalize()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check_guide_links(mut readme: impl std::io::Read) {
        let mut text = String::new();
        readme.read_to_string(&mut text).unwrap();
        let guide = "https://github.com/birdayz/kaf/blob/v2.0.0/docs/user-guide.md";
        assert!(text.contains(&format!("href=\"{guide}\"")));
        assert!(text.contains(&format!("]({guide}#add-a-cluster)")));
        assert!(text.contains("/blob/v2.0.0/docs/gui-spikes/gpui.md#run-it"));
        assert!(text.contains("/raw/v2.0.0/docs/gui-spikes/img/gpui-messages-chips-dark.png"));
        assert!(text.contains("/raw/v2.0.0/assets/brand/wordmark-on-dark.svg"));
        for path in [
            "assets/brand/wordmark-on-light.svg",
            "docs/img/kaf-demo.gif",
            "docs/img/tui-messages.png",
        ] {
            assert!(text.contains(&format!(
                "src=\"https://github.com/birdayz/kaf/raw/v2.0.0/{path}\""
            )));
        }
        assert!(!text.contains("](docs/"));
        assert!(!text.contains("src=\"docs/"));
        assert!(!text.contains("src=\"assets/brand/"));
    }

    fn fixture(dir: &Path) -> Package {
        for (d, f) in [("man", "kaf.1"), ("completions", "kaf.bash")] {
            fs::create_dir_all(dir.join("assets").join(d)).unwrap();
            fs::write(dir.join("assets").join(d).join(f), "x").unwrap();
        }
        fs::write(dir.join("kaf"), "binary").unwrap();
        fs::write(dir.join("LICENSE"), "license").unwrap();
        fs::write(dir.join("README.md"), include_str!("../../../README.md")).unwrap();
        Package {
            tag: "v2.0.0".into(),
            target: "x86_64-unknown-linux-musl".into(),
            bin: dir.join("kaf"),
            assets: dir.join("assets"),
            license: dir.join("LICENSE"),
            readme: dir.join("README.md"),
            out: dir.join("out"),
        }
    }

    #[test]
    fn names_match_what_krew_expects() {
        assert_eq!(
            archive_name("v2.0.0", "x86_64-unknown-linux-musl").unwrap(),
            "kaf_v2.0.0_linux_amd64.tar.gz"
        );
        assert_eq!(
            archive_name("v2.0.0", "aarch64-unknown-linux-musl").unwrap(),
            "kaf_v2.0.0_linux_arm64.tar.gz"
        );
        assert_eq!(
            archive_name("v2.0.0", "x86_64-pc-windows-msvc").unwrap(),
            "kaf_v2.0.0_windows_amd64.zip"
        );
        assert_eq!(
            archive_name("v2.0.0", "universal-apple-darwin").unwrap(),
            "kaf_v2.0.0_darwin_universal.tar.gz"
        );
        assert!(archive_name("v2.0.0", "riscv64gc-unknown-linux-gnu").is_err());
    }

    #[test]
    fn tarball_is_flat_with_binary_license_man_and_completions() {
        let dir = tempfile::tempdir().unwrap();
        let p = fixture(dir.path());
        let path = package(&p).unwrap();
        let gz = flate2::read::GzDecoder::new(File::open(&path).unwrap());
        let mut names = Vec::new();
        let mut modes = Vec::new();
        for e in tar::Archive::new(gz).entries().unwrap() {
            let e = e.unwrap();
            names.push(e.path().unwrap().to_string_lossy().into_owned());
            modes.push(e.header().mode().unwrap());
            if e.path().unwrap() == Path::new("README.md") {
                check_guide_links(e);
            }
        }
        assert_eq!(
            names,
            [
                "kaf",
                "LICENSE",
                "README.md",
                "man/kaf.1",
                "completions/kaf.bash"
            ]
        );
        assert_eq!(modes[0], 0o755);
        let sum = fs::read_to_string(format!("{}.sha256", path.display())).unwrap();
        assert_eq!(
            sum,
            format!(
                "{}  kaf_v2.0.0_linux_amd64.tar.gz\n",
                sha256_file(&path).unwrap()
            )
        );
    }

    #[test]
    fn windows_archive_is_a_zip_with_kaf_exe() {
        let dir = tempfile::tempdir().unwrap();
        let mut p = fixture(dir.path());
        p.target = "x86_64-pc-windows-msvc".into();
        let path = package(&p).unwrap();
        let mut z = zip::ZipArchive::new(File::open(path).unwrap()).unwrap();
        let names: Vec<_> = (0..z.len())
            .map(|i| z.by_index(i).unwrap().name().unwrap().into_owned())
            .collect();
        assert_eq!(names[0], "kaf.exe");
        assert!(names.contains(&"LICENSE".to_owned()));
        check_guide_links(z.by_name("README.md").unwrap());
    }

    #[test]
    fn missing_assets_are_an_error() {
        let dir = tempfile::tempdir().unwrap();
        let mut p = fixture(dir.path());
        p.assets = dir.path().join("nope");
        assert!(package(&p).is_err());
    }
}
