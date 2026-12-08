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
    if !io::stdin().is_terminal() || !io::stderr().is_terminal() {
        anyhow::bail!(
            "refusing to continue without confirmation: stdin is not a terminal. \
             Pass -y/--yes to confirm, or --dry-run to preview"
        );
    }
    let mut err = io::stderr().lock();
    write!(err, "{question} [y/N] ")?;
    err.flush()?;
    let mut answer = String::new();
    io::stdin().lock().read_line(&mut answer)?;
    Ok(is_yes(&answer))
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
    fn yes_flag_skips_the_question() {
        assert!(super::confirm("Delete?", true).unwrap());
    }
}
