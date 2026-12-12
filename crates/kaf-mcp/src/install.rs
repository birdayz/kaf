//! `kaf mcp install <client>`: the MCP client config snippet for kaf, printed
//! or merged into the client's config file (RFC 0004).

use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::str::FromStr;

use serde_json::{Map, Value, json};

/// MCP clients kaf can configure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum McpClient {
    ClaudeCode,
    ClaudeDesktop,
    Cursor,
    Vscode,
}

impl McpClient {
    pub const ALL: [McpClient; 4] = [
        Self::ClaudeCode,
        Self::ClaudeDesktop,
        Self::Cursor,
        Self::Vscode,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::ClaudeCode => "claude-code",
            Self::ClaudeDesktop => "claude-desktop",
            Self::Cursor => "cursor",
            Self::Vscode => "vscode",
        }
    }

    /// Human name, for messages.
    pub fn product(self) -> &'static str {
        match self {
            Self::ClaudeCode => "Claude Code",
            Self::ClaudeDesktop => "Claude Desktop",
            Self::Cursor => "Cursor",
            Self::Vscode => "VS Code",
        }
    }

    /// Key of the server map in the client's config file.
    fn servers_key(self) -> &'static str {
        match self {
            Self::Vscode => "servers",
            _ => "mcpServers",
        }
    }

    /// User-level config file. `None` for Claude Code, which is configured
    /// with its own CLI (`claude mcp add-json`).
    pub fn config_path(self) -> Option<PathBuf> {
        match self {
            Self::ClaudeCode => None,
            // ~/.config on Linux, ~/Library/Application Support on macOS,
            // %APPDATA% on Windows.
            Self::ClaudeDesktop => {
                dirs::config_dir().map(|d| d.join("Claude").join("claude_desktop_config.json"))
            }
            Self::Cursor => dirs::home_dir().map(|d| d.join(".cursor").join("mcp.json")),
            Self::Vscode => {
                dirs::config_dir().map(|d| d.join("Code").join("User").join("mcp.json"))
            }
        }
    }
}

impl fmt::Display for McpClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl FromStr for McpClient {
    type Err = InstallError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|c| c.name() == s.to_ascii_lowercase())
            .ok_or_else(|| InstallError::UnknownClient(s.to_string()))
    }
}

#[derive(Debug, thiserror::Error)]
pub enum InstallError {
    #[error("unknown MCP client {0:?}; use claude-code, claude-desktop, cursor or vscode")]
    UnknownClient(String),
    #[error("{path} is not valid JSON ({source}); add the snippet from --print by hand")]
    InvalidJson {
        path: PathBuf,
        source: serde_json::Error,
    },
    #[error("{path}: expected {what}; add the snippet from --print by hand")]
    UnexpectedShape { path: PathBuf, what: String },
    #[error("cannot read {path}: {source}")]
    Read {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("cannot write {path}: {source}")]
    Write {
        path: PathBuf,
        source: std::io::Error,
    },
}

/// How the client launches kaf.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Launch {
    pub command: String,
    pub args: Vec<String>,
}

/// The server entry for `client`.
pub fn server_entry(client: McpClient, launch: &Launch) -> Value {
    match client {
        McpClient::Vscode | McpClient::ClaudeCode => json!({
            "type": "stdio",
            "command": launch.command,
            "args": launch.args,
        }),
        McpClient::ClaudeDesktop | McpClient::Cursor => json!({
            "command": launch.command,
            "args": launch.args,
        }),
    }
}

/// A complete config document with only kaf in it (what `--print` shows).
/// For Claude Code this is the project-scoped `.mcp.json` format.
pub fn snippet(client: McpClient, name: &str, launch: &Launch) -> Value {
    let mut servers = Map::new();
    servers.insert(name.to_string(), server_entry(client, launch));
    let mut doc = Map::new();
    doc.insert(client.servers_key().to_string(), Value::Object(servers));
    Value::Object(doc)
}

/// The `claude` command that registers kaf with Claude Code (user scope).
pub fn claude_code_command(name: &str, launch: &Launch) -> Vec<String> {
    vec![
        "claude".into(),
        "mcp".into(),
        "add-json".into(),
        "--scope".into(),
        "user".into(),
        name.into(),
        server_entry(McpClient::ClaudeCode, launch).to_string(),
    ]
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Change {
    Added,
    Updated,
    Unchanged,
}

/// Merges kaf's entry into an existing config document (or a new one),
/// keeping every other key and server as it was.
pub fn merge(
    path: &Path,
    existing: Option<&str>,
    client: McpClient,
    name: &str,
    launch: &Launch,
) -> Result<(String, Change), InstallError> {
    let mut doc = match existing.map(str::trim) {
        None | Some("") => Value::Object(Map::new()),
        Some(text) => serde_json::from_str(text).map_err(|source| InstallError::InvalidJson {
            path: path.to_path_buf(),
            source,
        })?,
    };
    let shape = |what: &str| InstallError::UnexpectedShape {
        path: path.to_path_buf(),
        what: what.to_string(),
    };
    let root = doc.as_object_mut().ok_or_else(|| shape("a JSON object"))?;
    let key = client.servers_key();
    let servers = root
        .entry(key)
        .or_insert_with(|| Value::Object(Map::new()))
        .as_object_mut()
        .ok_or_else(|| shape(&format!("\"{key}\" to be an object")))?;
    let entry = server_entry(client, launch);
    let (entry, change) = match servers.get(name) {
        None => (entry, Change::Added),
        Some(old) => {
            // Keep what the user added to kaf's entry (env, disabled,
            // autoApprove, ...); only the launch command is ours.
            let merged = match (old, &entry) {
                (Value::Object(o), Value::Object(e)) => {
                    let mut m = o.clone();
                    for (k, v) in e {
                        m.insert(k.clone(), v.clone());
                    }
                    Value::Object(m)
                }
                _ => entry,
            };
            let change = if merged == *old {
                Change::Unchanged
            } else {
                Change::Updated
            };
            (merged, change)
        }
    };
    servers.insert(name.to_string(), entry);
    let mut text =
        serde_json::to_string_pretty(&doc).map_err(|source| InstallError::InvalidJson {
            path: path.to_path_buf(),
            source,
        })?;
    text.push('\n');
    Ok((text, change))
}

/// Reads `path` (missing = empty), merges kaf in and writes it back
/// atomically, keeping a `.bak` copy of a previous file.
///
/// Fails closed on a dangling symlink (the config is not replaced by a
/// regular file). A symlinked config stays a symlink: the real file is
/// updated, and its `.bak` sits next to it.
pub fn install_file(
    path: &Path,
    client: McpClient,
    name: &str,
    launch: &Launch,
) -> Result<Change, InstallError> {
    let write_err = |source| InstallError::Write {
        path: path.to_path_buf(),
        source,
    };
    if fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_symlink())
        && fs::metadata(path).is_err()
    {
        return Err(write_err(std::io::Error::other(
            "it is a symlink to a missing file; create the target or remove the link",
        )));
    }
    let existing = match fs::read_to_string(path) {
        Ok(t) => Some(t),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(source) => {
            return Err(InstallError::Read {
                path: path.to_path_buf(),
                source,
            });
        }
    };
    let (text, change) = merge(path, existing.as_deref(), client, name, launch)?;
    if change == Change::Unchanged {
        return Ok(change);
    }
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir).map_err(write_err)?;
    }
    let target = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let original = fs::metadata(&target).ok();
    if let Some(old) = &existing {
        // Not fs::copy: that would follow a .bak symlink and overwrite its
        // target. The rename replaces the .bak entry itself.
        let linked = fs::symlink_metadata(path).is_ok_and(|m| m.file_type().is_symlink());
        let bak = backup_path(if linked { &target } else { path });
        atomic_write(&bak, old.as_bytes(), original.as_ref()).map_err(write_err)?;
    }
    atomic_write(&target, text.as_bytes(), original.as_ref()).map_err(write_err)?;
    Ok(change)
}

/// Attempts at finding an unused temp name.
const TEMP_ATTEMPTS: u32 = 16;

/// Replaces `dest` with `bytes` atomically: the content goes to a
/// fresh sibling created with `create_new` (never an existing file or symlink),
/// gets the permissions of `original` (0600 on Unix when there is none) before
/// any data is written, and is renamed over `dest`. The temp file is removed on
/// every error path. Client configs often hold other servers' tokens, so the
/// content is never readable by others, not even briefly.
fn atomic_write(dest: &Path, bytes: &[u8], original: Option<&fs::Metadata>) -> std::io::Result<()> {
    use std::io::Write;
    use std::sync::atomic::{AtomicU32, Ordering};
    static COUNTER: AtomicU32 = AtomicU32::new(0);

    let file_name = dest
        .file_name()
        .ok_or_else(|| std::io::Error::other("not a file path"))?
        .to_string_lossy()
        .into_owned();
    let mut last = None;
    for _ in 0..TEMP_ATTEMPTS {
        let nanos = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.subsec_nanos());
        let tmp = dest.with_file_name(format!(
            ".{file_name}.kaf-tmp-{}-{}-{nanos:x}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let mut file = match options.open(&tmp) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                last = Some(e);
                continue;
            }
            Err(e) => return Err(e),
        };
        let written = (|| {
            if let Some(m) = original {
                file.set_permissions(m.permissions())?;
            }
            file.write_all(bytes)?;
            file.sync_all()
        })();
        drop(file);
        let result = written.and_then(|()| fs::rename(&tmp, dest));
        if result.is_err() {
            let _ = fs::remove_file(&tmp);
        }
        return result;
    }
    Err(last.unwrap_or_else(|| std::io::Error::other("no unused temporary file name")))
}

pub fn backup_path(path: &Path) -> PathBuf {
    let mut s = path.as_os_str().to_owned();
    s.push(".bak");
    PathBuf::from(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn launch() -> Launch {
        Launch {
            command: "/usr/bin/kaf".into(),
            args: vec!["mcp".into(), "-c".into(), "prod".into()],
        }
    }

    #[test]
    fn snippets_per_client() {
        insta::assert_json_snapshot!(
            McpClient::ALL
                .iter()
                .map(|c| (c.name(), snippet(*c, "kaf", &launch())))
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn parse_client_names() {
        for c in McpClient::ALL {
            assert_eq!(c.name().parse::<McpClient>().unwrap(), c);
        }
        assert!("emacs".parse::<McpClient>().is_err());
    }

    #[test]
    fn merge_keeps_other_servers_and_key_order() {
        let p = Path::new("x.json");
        let existing = r#"{"zeta": 1, "mcpServers": {"other": {"command": "x"}}, "alpha": true}"#;
        let (text, change) = merge(p, Some(existing), McpClient::Cursor, "kaf", &launch()).unwrap();
        assert_eq!(change, Change::Added);
        let v: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(v["mcpServers"]["other"]["command"], "x");
        assert_eq!(v["mcpServers"]["kaf"]["args"][2], "prod");
        let keys: Vec<&String> = v.as_object().unwrap().keys().collect();
        assert_eq!(keys, ["zeta", "mcpServers", "alpha"]);

        let (again, change) = merge(p, Some(&text), McpClient::Cursor, "kaf", &launch()).unwrap();
        assert_eq!(change, Change::Unchanged);
        assert_eq!(again, text);

        let other = Launch {
            args: vec!["mcp".into()],
            ..launch()
        };
        let (_, change) = merge(p, Some(&text), McpClient::Cursor, "kaf", &other).unwrap();
        assert_eq!(change, Change::Updated);
    }

    #[test]
    fn merge_rejects_what_it_cannot_edit_safely() {
        let p = Path::new("x.json");
        // VS Code allows comments; we don't rewrite such files.
        let e = merge(p, Some("{ // c\n }"), McpClient::Vscode, "kaf", &launch());
        assert!(matches!(e, Err(InstallError::InvalidJson { .. })));
        let e = merge(p, Some("[]"), McpClient::Vscode, "kaf", &launch());
        assert!(matches!(e, Err(InstallError::UnexpectedShape { .. })));
        let e = merge(
            p,
            Some(r#"{"servers": 3}"#),
            McpClient::Vscode,
            "kaf",
            &launch(),
        );
        assert!(matches!(e, Err(InstallError::UnexpectedShape { .. })));
    }

    #[test]
    fn install_file_writes_and_backs_up() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sub").join("mcp.json");
        assert_eq!(
            install_file(&path, McpClient::Vscode, "kaf", &launch()).unwrap(),
            Change::Added
        );
        assert!(!backup_path(&path).exists());
        assert_eq!(
            install_file(&path, McpClient::Vscode, "kaf", &launch()).unwrap(),
            Change::Unchanged
        );
        let other = Launch {
            args: vec!["mcp".into()],
            ..launch()
        };
        assert_eq!(
            install_file(&path, McpClient::Vscode, "kaf", &other).unwrap(),
            Change::Updated
        );
        let backup = fs::read_to_string(backup_path(&path)).unwrap();
        assert!(backup.contains("prod"));
        let now: Value = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
        assert_eq!(now["servers"]["kaf"]["args"], json!(["mcp"]));
    }

    #[test]
    fn claude_code_uses_its_cli() {
        let cmd = claude_code_command("kaf", &launch());
        assert_eq!(
            cmd[..6],
            ["claude", "mcp", "add-json", "--scope", "user", "kaf"]
        );
        let entry: Value = serde_json::from_str(&cmd[6]).unwrap();
        assert_eq!(entry["type"], "stdio");
        assert!(McpClient::ClaudeCode.config_path().is_none());
    }

    #[test]
    fn reinstall_keeps_user_keys_of_the_kaf_entry() {
        let p = Path::new("x.json");
        let existing = r#"{"mcpServers": {"kaf": {"command": "/old/kaf", "args": ["mcp"], "env": {"KAF_CONFIG": "/c"}, "disabled": false}}}"#;
        let (text, change) = merge(p, Some(existing), McpClient::Cursor, "kaf", &launch()).unwrap();
        assert_eq!(change, Change::Updated);
        let v: Value = serde_json::from_str(&text).unwrap();
        let e = &v["mcpServers"]["kaf"];
        assert_eq!(e["command"], "/usr/bin/kaf");
        assert_eq!(e["args"][2], "prod");
        assert_eq!(e["env"]["KAF_CONFIG"], "/c");
        assert_eq!(e["disabled"], false);
        // Extra keys alone don't count as a change.
        let (_, change) = merge(p, Some(&text), McpClient::Cursor, "kaf", &launch()).unwrap();
        assert_eq!(change, Change::Unchanged);
    }

    #[cfg(unix)]
    #[test]
    fn install_keeps_private_permissions_and_symlinks() {
        use std::os::unix::fs::{PermissionsExt, symlink};
        let mode = |p: &Path| fs::metadata(p).unwrap().permissions().mode() & 0o777;
        let dir = tempfile::tempdir().unwrap();

        // A private config stays private.
        let path = dir.path().join("claude.json");
        fs::write(&path, r#"{"mcpServers": {"x": {"env": {"TOKEN": "t"}}}}"#).unwrap();
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(
            install_file(&path, McpClient::ClaudeDesktop, "kaf", &launch()).unwrap(),
            Change::Added
        );
        assert_eq!(mode(&path), 0o600);
        assert_eq!(mode(&backup_path(&path)), 0o600);
        assert!(fs::read_to_string(&path).unwrap().contains("TOKEN"));

        // A new file is private, too.
        let fresh = dir.path().join("sub").join("mcp.json");
        install_file(&fresh, McpClient::Cursor, "kaf", &launch()).unwrap();
        assert_eq!(mode(&fresh), 0o600);

        // A symlink stays a symlink; the real file is updated.
        let real = dir.path().join("dotfiles.json");
        fs::write(&real, "{}").unwrap();
        fs::set_permissions(&real, fs::Permissions::from_mode(0o640)).unwrap();
        let link = dir.path().join("link.json");
        symlink(&real, &link).unwrap();
        install_file(&link, McpClient::Vscode, "kaf", &launch()).unwrap();
        assert!(
            fs::symlink_metadata(&link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert!(fs::read_to_string(&real).unwrap().contains("\"kaf\""));
        assert_eq!(mode(&real), 0o640);
    }

    fn leftovers(dir: &Path) -> Vec<String> {
        fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|n| n.contains("kaf-tmp"))
            .collect()
    }

    #[test]
    fn atomic_write_cleans_up_when_it_fails() {
        let dir = tempfile::tempdir().unwrap();
        // Renaming a file over a directory fails: no temp file may remain.
        let dest = dir.path().join("config.json");
        fs::create_dir(&dest).unwrap();
        assert!(atomic_write(&dest, b"{}", None).is_err());
        assert!(
            leftovers(dir.path()).is_empty(),
            "{:?}",
            leftovers(dir.path())
        );
        // A missing parent directory fails without creating anything.
        assert!(atomic_write(&dir.path().join("nope").join("c.json"), b"{}", None).is_err());
        // Success leaves only the destination.
        let ok = dir.path().join("ok.json");
        atomic_write(&ok, b"{}", None).unwrap();
        atomic_write(&ok, b"[]", None).unwrap();
        assert_eq!(fs::read_to_string(&ok).unwrap(), "[]");
        assert!(leftovers(dir.path()).is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn install_does_not_follow_planted_symlinks() {
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let victim = dir.path().join("victim.txt");
        fs::write(&victim, "precious").unwrap();

        // A .bak symlink is replaced, not followed.
        let path = dir.path().join("mcp.json");
        fs::write(&path, r#"{"mcpServers": {}}"#).unwrap();
        symlink(&victim, backup_path(&path)).unwrap();
        install_file(&path, McpClient::Cursor, "kaf", &launch()).unwrap();
        assert_eq!(fs::read_to_string(&victim).unwrap(), "precious");
        let bak = backup_path(&path);
        assert!(!fs::symlink_metadata(&bak).unwrap().file_type().is_symlink());
        assert_eq!(fs::read_to_string(&bak).unwrap(), r#"{"mcpServers": {}}"#);

        // The old predictable temp name is not used at all.
        let path2 = dir.path().join("other.json");
        symlink(&victim, dir.path().join("other.json.kaf-tmp")).unwrap();
        install_file(&path2, McpClient::Cursor, "kaf", &launch()).unwrap();
        assert_eq!(fs::read_to_string(&victim).unwrap(), "precious");
        assert!(path2.exists());
        assert!(
            leftovers(dir.path())
                .iter()
                .all(|n| n == "other.json.kaf-tmp")
        );

        // A dangling config symlink is an error and stays as it is.
        let missing = dir.path().join("missing.json");
        let link = dir.path().join("dangling.json");
        symlink(&missing, &link).unwrap();
        let e = install_file(&link, McpClient::Cursor, "kaf", &launch()).unwrap_err();
        assert!(matches!(e, InstallError::Write { .. }), "{e}");
        assert!(
            fs::symlink_metadata(&link)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert!(!missing.exists());
    }
}
