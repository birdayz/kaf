//! Terminal capability detection: color depth and background (dark/light).
//!
//! Detection never blocks for long and never fails loudly: anything unknown
//! falls back to the safe default (16 colors, dark background).

use std::time::Duration;

use crate::color::{ColorDepth, Rgb};
use crate::tokens::ThemeKind;

/// Color depth from the process environment.
pub fn color_depth() -> ColorDepth {
    color_depth_from(|k| std::env::var(k).ok())
}

/// Color depth from environment variables, in order of authority:
/// `NO_COLOR` (no-color.org), `TERM=dumb`, `COLORTERM`, well-known
/// truecolor terminals, `TERM`.
pub fn color_depth_from(get: impl Fn(&str) -> Option<String>) -> ColorDepth {
    let set = |k: &str| get(k).filter(|v| !v.is_empty());
    if set("NO_COLOR").is_some() {
        return ColorDepth::None;
    }
    let term = set("TERM").unwrap_or_default();
    if term == "dumb" {
        return ColorDepth::None;
    }
    if set("COLORTERM").is_some_and(|ct| matches!(ct.as_str(), "truecolor" | "24bit")) {
        return ColorDepth::TrueColor;
    }
    if ["truecolor", "24bit", "direct"]
        .iter()
        .any(|t| term.contains(t))
    {
        return ColorDepth::TrueColor;
    }
    let program = set("TERM_PROGRAM").unwrap_or_default();
    if matches!(
        program.as_str(),
        "iTerm.app" | "WezTerm" | "vscode" | "ghostty" | "Hyper"
    ) || set("WT_SESSION").is_some()
    {
        return ColorDepth::TrueColor;
    }
    if term.contains("256") || program == "Apple_Terminal" {
        return ColorDepth::Ansi256;
    }
    ColorDepth::Ansi16
}

/// Dark or light background: asks the terminal (OSC 11), then falls back to
/// `COLORFGBG`, then to dark.
pub fn background(timeout: Duration) -> ThemeKind {
    if let Some(rgb) = query_background(timeout) {
        return if rgb.is_light() {
            ThemeKind::Light
        } else {
            ThemeKind::Dark
        };
    }
    std::env::var("COLORFGBG")
        .ok()
        .and_then(|v| theme_from_colorfgbg(&v))
        .unwrap_or(ThemeKind::Dark)
}

/// `COLORFGBG` (set by rxvt, Konsole and others) is `fg;bg` or `fg;default;bg`
/// in ANSI color numbers.
pub fn theme_from_colorfgbg(v: &str) -> Option<ThemeKind> {
    let bg: u8 = v.rsplit(';').next()?.trim().parse().ok()?;
    Some(match bg {
        7 | 9..=15 => ThemeKind::Light,
        0..=6 | 8 => ThemeKind::Dark,
        _ => return None,
    })
}

/// Queries the terminal's background color with OSC 11. A DA1 query is sent
/// right after it: every terminal answers DA1, so we stop as soon as that
/// answer arrives instead of waiting for the timeout on terminals that ignore
/// OSC 11. Must be called before the TUI takes over the terminal.
#[cfg(unix)]
pub fn query_background(timeout: Duration) -> Option<Rgb> {
    unix::query(timeout)
}

#[cfg(not(unix))]
pub fn query_background(_timeout: Duration) -> Option<Rgb> {
    None
}

/// Extracts the color from an OSC 11 reply such as
/// `ESC ] 11 ; rgb:1e1e/2020/2a2a BEL` (ST-terminated replies work too).
pub fn parse_osc11(buf: &[u8]) -> Option<Rgb> {
    const PREFIX: &[u8] = b"\x1b]11;";
    let start = find(buf, PREFIX)? + PREFIX.len();
    let rest = &buf[start..];
    let end = rest.iter().position(|&b| b == 0x07 || b == 0x1b)?;
    let body = std::str::from_utf8(&rest[..end]).ok()?;
    let body = body
        .strip_prefix("rgb:")
        .or_else(|| body.strip_prefix("rgba:"))?;
    let mut parts = body.split('/').map(component);
    Some(Rgb(parts.next()??, parts.next()??, parts.next()??))
}

/// Whether `buf` contains a complete DA1 reply (`ESC [ ? ... c`).
pub fn has_da1_reply(buf: &[u8]) -> bool {
    let mut from = 0;
    while let Some(i) = find(&buf[from..], b"\x1b[?") {
        let rest = &buf[from + i + 3..];
        match rest
            .iter()
            .position(|b| !(b.is_ascii_digit() || *b == b';'))
        {
            Some(p) if rest[p] == b'c' => return true,
            _ => from += i + 3,
        }
    }
    false
}

/// Scales a 1–4 digit hex component to 8 bits.
fn component(s: &str) -> Option<u8> {
    if s.is_empty() || s.len() > 4 {
        return None;
    }
    let v = u32::from_str_radix(s, 16).ok()?;
    let max = (1u32 << (4 * s.len())) - 1;
    Some(((v * 255 + max / 2) / max) as u8)
}

fn find(hay: &[u8], needle: &[u8]) -> Option<usize> {
    hay.windows(needle.len()).position(|w| w == needle)
}

#[cfg(unix)]
mod unix {
    use std::fs::{File, OpenOptions};
    use std::io::{Read, Write};
    use std::time::{Duration, Instant};

    use rustix::event::{PollFd, PollFlags, Timespec, poll};
    use rustix::termios::{OptionalActions, Termios, isatty, tcgetattr, tcsetattr};

    use super::{has_da1_reply, parse_osc11};
    use crate::color::Rgb;

    /// Restores the original terminal mode, also on early return.
    struct Restore<'a> {
        tty: &'a File,
        original: Termios,
    }

    impl Drop for Restore<'_> {
        fn drop(&mut self) {
            let _ = tcsetattr(self.tty, OptionalActions::Now, &self.original);
        }
    }

    pub(super) fn query(timeout: Duration) -> Option<Rgb> {
        let tty = OpenOptions::new()
            .read(true)
            .write(true)
            .open("/dev/tty")
            .ok()?;
        if !isatty(&tty) {
            return None;
        }
        let original = tcgetattr(&tty).ok()?;
        let mut raw = original.clone();
        raw.make_raw();
        tcsetattr(&tty, OptionalActions::Now, &raw).ok()?;
        let _restore = Restore {
            tty: &tty,
            original,
        };

        (&tty).write_all(b"\x1b]11;?\x1b\\\x1b[c").ok()?;
        (&tty).flush().ok()?;

        let deadline = Instant::now() + timeout;
        let mut buf = Vec::with_capacity(64);
        let mut chunk = [0u8; 64];
        while !has_da1_reply(&buf) {
            // Expired: still parse what arrived (audit F62).
            let Some(remaining) = deadline.checked_duration_since(Instant::now()) else {
                break;
            };
            let ts = Timespec::try_from(remaining).ok()?;
            let mut fds = [PollFd::new(&tty, PollFlags::IN)];
            match poll(&mut fds, Some(&ts)) {
                Ok(0) => break,
                Ok(_) => {}
                Err(rustix::io::Errno::INTR) => continue,
                Err(_) => return None,
            }
            let n = (&tty).read(&mut chunk).ok()?;
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
        }
        parse_osc11(&buf)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env<'a>(vars: &'a [(&'a str, &'a str)]) -> impl Fn(&str) -> Option<String> + 'a {
        move |k| {
            vars.iter()
                .find(|(n, _)| *n == k)
                .map(|(_, v)| v.to_string())
        }
    }

    #[test]
    fn depth() {
        use ColorDepth::*;
        assert_eq!(color_depth_from(env(&[])), Ansi16);
        assert_eq!(
            color_depth_from(env(&[("NO_COLOR", "1"), ("COLORTERM", "truecolor")])),
            None
        );
        assert_eq!(
            color_depth_from(env(&[("NO_COLOR", ""), ("COLORTERM", "truecolor")])),
            TrueColor,
            "empty NO_COLOR is ignored (no-color.org)"
        );
        assert_eq!(color_depth_from(env(&[("TERM", "dumb")])), None);
        assert_eq!(
            color_depth_from(env(&[("TERM", "xterm-256color")])),
            Ansi256
        );
        assert_eq!(
            color_depth_from(env(&[("TERM", "xterm-256color"), ("COLORTERM", "24bit")])),
            TrueColor
        );
        assert_eq!(
            color_depth_from(env(&[("TERM", "xterm-direct")])),
            TrueColor
        );
        assert_eq!(
            color_depth_from(env(&[("TERM_PROGRAM", "WezTerm")])),
            TrueColor
        );
        assert_eq!(color_depth_from(env(&[("TERM", "linux")])), Ansi16);
    }

    #[test]
    fn colorfgbg() {
        assert_eq!(theme_from_colorfgbg("15;0"), Some(ThemeKind::Dark));
        assert_eq!(theme_from_colorfgbg("0;15"), Some(ThemeKind::Light));
        assert_eq!(theme_from_colorfgbg("0;default;7"), Some(ThemeKind::Light));
        assert_eq!(theme_from_colorfgbg("garbage"), Option::None);
    }

    #[test]
    fn osc11_replies() {
        assert_eq!(
            parse_osc11(b"\x1b]11;rgb:ffff/ffff/ffff\x07"),
            Some(Rgb(255, 255, 255))
        );
        assert_eq!(
            parse_osc11(b"\x1b]11;rgb:1e1e/2020/2a2a\x1b\\\x1b[?62;22c"),
            Some(Rgb(0x1e, 0x20, 0x2a))
        );
        assert_eq!(
            parse_osc11(b"\x1b]11;rgb:f/0/80\x07"),
            Some(Rgb(255, 0, 128))
        );
        assert_eq!(
            parse_osc11(b"\x1b]11;rgba:0000/0000/0000/ffff\x07"),
            Some(Rgb(0, 0, 0))
        );
        assert_eq!(parse_osc11(b"\x1b[?62;22c"), Option::None);
        assert_eq!(parse_osc11(b"\x1b]11;rgb:zz/00/00\x07"), Option::None);
        assert_eq!(
            parse_osc11(b"\x1b]11;rgb:ff/ff"),
            Option::None,
            "incomplete"
        );
    }

    #[test]
    fn da1() {
        assert!(has_da1_reply(b"\x1b[?62;22c"));
        assert!(has_da1_reply(b"\x1b]11;rgb:0/0/0\x07\x1b[?1;2c"));
        assert!(!has_da1_reply(b"\x1b[?62;22"));
        assert!(!has_da1_reply(b"\x1b[?62;22u"));
    }
}
