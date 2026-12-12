//! Confirmation of destructive operations (RFC 0001 "Safe by default").
//!
//! On a terminal the user is asked; `-y/--yes` skips the question. Without a
//! terminal on stdin nothing destructive runs unless `-y` is given.

use std::io::{self, BufRead, IsTerminal, Write};

/// Asks `question` (e.g. "Delete 3 topics?") unless `yes` is set. Returns
/// `Ok(false)` when the user declines, and an error when no terminal is
/// available to ask.
pub fn confirm(question: &str, yes: bool) -> anyhow::Result<bool> {
    if yes {
        return Ok(true);
    }
    if let Some(why) = refusal(io::stdin().is_terminal(), io::stderr().is_terminal()) {
        anyhow::bail!("{why}");
    }
    let mut err = io::stderr().lock();
    write!(err, "{question} [y/N] ")?;
    err.flush()?;
    let mut answer = String::new();
    io::stdin().lock().read_line(&mut answer)?;
    Ok(is_yes(&answer))
}

/// Why no question can be asked, if so. The prompt is read from stdin and
/// written to stderr, so either one not being a terminal rules it out. Not every
/// command has `--dry-run`, so the only advice given is `-y/--yes`.
fn refusal(stdin_tty: bool, stderr_tty: bool) -> Option<String> {
    let what = match (stdin_tty, stderr_tty) {
        (true, true) => return None,
        (false, true) => "stdin is not a terminal",
        (true, false) => "stderr is not a terminal (the question is printed there)",
        (false, false) => "stdin and stderr are not terminals",
    };
    Some(format!(
        "refusing to continue without confirmation: {what}. Pass -y/--yes to confirm without asking"
    ))
}

fn is_yes(answer: &str) -> bool {
    matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes")
}

#[cfg(test)]
mod tests {
    #[test]
    fn answers() {
        assert!(super::is_yes("y\n"));
        assert!(super::is_yes(" YES "));
        assert!(!super::is_yes("\n"));
        assert!(!super::is_yes("no"));
    }

    #[test]
    fn refusal_names_the_stream_and_only_advertises_yes() {
        assert!(super::refusal(true, true).is_none());
        let m = super::refusal(false, true).unwrap();
        assert!(
            m.contains("stdin is not a terminal") && !m.contains("stderr"),
            "{m}"
        );
        let m = super::refusal(true, false).unwrap();
        assert!(m.contains("stderr is not a terminal"), "{m}");
        let m = super::refusal(false, false).unwrap();
        assert!(m.contains("stdin and stderr"), "{m}");
        for m in [(false, true), (true, false), (false, false)] {
            let m = super::refusal(m.0, m.1).unwrap();
            assert!(m.contains("-y/--yes") && !m.contains("--dry-run"), "{m}");
        }
    }

    #[test]
    fn yes_flag_skips_the_question() {
        assert!(super::confirm("Delete?", true).unwrap());
    }
}
