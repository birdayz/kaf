//! The notes of one version from a Keep-a-Changelog style CHANGELOG.md.

use anyhow::bail;

/// The text under `## [VERSION] ...` up to the next `## ` heading, trimmed.
pub fn section(changelog: &str, version: &str) -> anyhow::Result<String> {
    let mut found = false;
    let mut out = String::new();
    for line in changelog.lines() {
        if let Some(h) = line.strip_prefix("## ") {
            if found {
                break;
            }
            let h = h.trim_start_matches('[');
            if h.split(|c: char| c == ']' || c.is_whitespace()).next() == Some(version) {
                found = true;
            }
            continue;
        }
        if found {
            out.push_str(line);
            out.push('\n');
        }
    }
    if !found {
        bail!("CHANGELOG.md has no section for {version}; add `## [{version}] - DATE`");
    }
    let notes = out.trim();
    if notes.is_empty() {
        bail!("the CHANGELOG.md section of {version} is empty");
    }
    Ok(format!("{notes}\n"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const LOG: &str = "# Changelog\n\n## [Unreleased]\n\n- next\n\n## [1.0.0] - 2027-01-01\n\n### Added\n- a\n\n## [0.2.14]\n- old\n";

    #[test]
    fn extracts_one_section() {
        assert_eq!(section(LOG, "1.0.0").unwrap(), "### Added\n- a\n");
        assert_eq!(section(LOG, "0.2.14").unwrap(), "- old\n");
        assert_eq!(section(LOG, "Unreleased").unwrap(), "- next\n");
    }

    #[test]
    fn missing_or_empty_is_an_error() {
        assert!(section(LOG, "3.0.0").is_err());
        assert!(section("## [1.0.0]\n\n## [0.9.0]\n- x\n", "1.0.0").is_err());
    }
}
