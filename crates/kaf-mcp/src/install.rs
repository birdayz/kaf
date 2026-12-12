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
pub fn install_file(
    path: &Path,
    client: McpClient,
    name: &str,
    launch: &Launch,
) -> Result<Change, InstallError> {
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
    let write_err = |source| InstallError::Write {
        path: path.to_path_buf(),
        source,
    };
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir).map_err(write_err)?;
    }
    if existing.is_some() {
        fs::copy(path, backup_path(path)).map_err(write_err)?;
    }
    // A symlinked config (e.g. into a dotfiles repo) stays a symlink: the
    // temp file is written next to, and renamed over, the real file.
    let target = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    let tmp = target.with_extension("json.kaf-tmp");
    write_like(&tmp, text.as_bytes(), fs::metadata(&target).ok().as_ref()).map_err(write_err)?;
    if let Err(e) = fs::rename(&tmp, &target) {
        let _ = fs::remove_file(&tmp);
        return Err(write_err(e));
    }
    Ok(change)
}

/// Writes `bytes` to `path` with the permissions of the file it will replace
/// (`original`). Client configs often hold other servers' tokens, so a new
/// file is private (0600 on Unix) and the secret never sits in a file that is
/// readable by others, not even briefly.
fn write_like(path: &Path, bytes: &[u8], original: Option<&fs::Metadata>) -> std::io::Result<()> {
    use std::io::Write;
    let mut options = fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        options.mode(original.map_or(0o600, |m| m.permissions().mode() & 0o7777));
    }
    let mut file = options.open(path)?;
    // The creation mode is subject to the umask and ignored for a leftover
    // temp file; set it explicitly.
    if let Some(m) = original {
        file.set_permissions(m.permissions())?;
    } else {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            file.set_permissions(fs::Permissions::from_mode(0o600))?;
        }
    }
    file.write_all(bytes)?;
    file.sync_all()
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
}
