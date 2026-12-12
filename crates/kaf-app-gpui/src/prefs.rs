//! Small app state: the user's theme choice, and the OS color-scheme preference.
//!
//! gpui reports "no preference" (XDG color-scheme = default) as Light, so the
//! OS is only followed when it explicitly says dark or light; otherwise kaf
//! starts in dark (its primary look). The user's own choice (toggle button,
//! Ctrl+Shift+L, palette) wins and is stored in \`~/.config/kaf/app.json\`.

use std::path::PathBuf;
use std::process::Command;

use crate::theme::Mode;

#[derive(Default, Debug, Clone, PartialEq, Eq)]
pub struct Prefs {
    pub theme: Option<Mode>,
}

fn path() -> Option<PathBuf> {
    let base = std::env::var_os("KAF_APP_STATE")
        .map(PathBuf::from)
        .or_else(|| {
            let dir = std::env::var_os("XDG_CONFIG_HOME")
                .map(PathBuf::from)
                .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".config")))?;
            Some(dir.join("kaf").join("app.json"))
        })?;
    Some(base)
}

pub fn load() -> Prefs {
    let Some(p) = path() else {
        return Prefs::default();
    };
    let Ok(text) = std::fs::read_to_string(p) else {
        return Prefs::default();
    };
    let v: serde_json::Value = serde_json::from_str(&text).unwrap_or_default();
    Prefs {
        theme: match v.pointer("/ui/theme").and_then(|t| t.as_str()) {
            Some("dark") => Some(Mode::Dark),
            Some("light") => Some(Mode::Light),
            _ => None,
        },
    }
}

pub fn save_theme(mode: Mode) {
    let Some(p) = path() else { return };
    let mut v: serde_json::Value = std::fs::read_to_string(&p)
        .ok()
        .and_then(|t| serde_json::from_str(&t).ok())
        .unwrap_or_else(|| serde_json::json!({}));
    set_theme(&mut v, mode);
    if let Some(dir) = p.parent() {
        let _ = std::fs::create_dir_all(dir);
    }
    let _ = std::fs::write(p, serde_json::to_string_pretty(&v).unwrap_or_default());
}

/// Sets `ui.theme`, replacing any non-object file root or `ui` value: indexing
/// a JSON value that is neither an object nor null would panic.
fn set_theme(v: &mut serde_json::Value, mode: Mode) {
    if !v.is_object() {
        *v = serde_json::json!({});
    }
    if !v["ui"].is_object() {
        v["ui"] = serde_json::json!({});
    }
    v["ui"]["theme"] = serde_json::Value::String(match mode {
        Mode::Dark => "dark".into(),
        Mode::Light => "light".into(),
    });
}

/// The OS's *explicit* color-scheme preference, if any: the XDG settings portal
/// (0 = none, 1 = dark, 2 = light), then GNOME's gsettings key.
pub fn os_scheme() -> Option<Mode> {
    if let Ok(o) = Command::new("gdbus")
        .args([
            "call",
            "--session",
            "--timeout",
            "1",
            "--dest",
            "org.freedesktop.portal.Desktop",
            "--object-path",
            "/org/freedesktop/portal/desktop",
            "--method",
            "org.freedesktop.portal.Settings.Read",
            "org.freedesktop.appearance",
            "color-scheme",
        ])
        .output()
        && o.status.success()
    {
        return parse_portal(&String::from_utf8_lossy(&o.stdout));
    }
    let o = Command::new("gsettings")
        .args(["get", "org.gnome.desktop.interface", "color-scheme"])
        .output()
        .ok()?;
    o.status
        .success()
        .then(|| parse_gsettings(&String::from_utf8_lossy(&o.stdout)))
        .flatten()
}

pub fn parse_portal(s: &str) -> Option<Mode> {
    // "(<<uint32 1>>,)"
    match s
        .rsplit("uint32")
        .next()?
        .trim()
        .chars()
        .find(char::is_ascii_digit)?
    {
        '1' => Some(Mode::Dark),
        '2' => Some(Mode::Light),
        _ => None,
    }
}

pub fn parse_gsettings(s: &str) -> Option<Mode> {
    match s.trim().trim_matches('\'') {
        "prefer-dark" => Some(Mode::Dark),
        "prefer-light" => Some(Mode::Light),
        _ => None,
    }
}

/// Startup theme: flag > saved choice > explicit OS preference > dark.
pub fn startup_theme(forced: Option<Mode>) -> Mode {
    forced
        .or_else(|| load().theme)
        .or_else(os_scheme)
        .unwrap_or(Mode::Dark)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_os_preferences() {
        assert_eq!(parse_portal("(<<uint32 1>>,)\n"), Some(Mode::Dark));
        assert_eq!(parse_portal("(<<uint32 2>>,)"), Some(Mode::Light));
        assert_eq!(parse_portal("(<<uint32 0>>,)"), None);
        assert_eq!(parse_gsettings("'prefer-dark'\n"), Some(Mode::Dark));
        assert_eq!(parse_gsettings("'default'\n"), None);
    }

    #[test]
    fn set_theme_survives_non_object_files() {
        for text in [
            "[]",
            "\"x\"",
            "7",
            "null",
            r#"{"ui": "dark"}"#,
            r#"{"ui": []}"#,
            r#"{"ui": {"theme": 3}}"#,
        ] {
            let mut v: serde_json::Value = serde_json::from_str(text).unwrap();
            set_theme(&mut v, Mode::Light);
            assert_eq!(
                v.pointer("/ui/theme").and_then(|t| t.as_str()),
                Some("light"),
                "{text}"
            );
        }
        let mut v = serde_json::json!({"ui": {"x": 1}, "other": true});
        set_theme(&mut v, Mode::Dark);
        assert_eq!(v["ui"]["x"], 1);
        assert_eq!(v["other"], true);
        assert_eq!(v["ui"]["theme"], "dark");
    }
}
