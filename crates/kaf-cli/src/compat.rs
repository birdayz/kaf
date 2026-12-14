//! kaf 0.2 spellings that clap cannot express directly (tests/fixtures/compat-0.2.md).

use std::ffi::OsString;

use clap::ValueEnum;

use crate::output::Format;

/// `kaf group commit G -o OFFSET`: kaf 0.2 used `-o` as the short form of
/// `--offset` there, while kaf 1.0 reserves `-o` globally for `--output`.
/// A value that is not an output format (`5`, `latest`, `-1h`, ...) can only
/// be an offset, so `-o V` / `-oV` become `--offset V`; `-o json` stays the
/// output format.
pub fn rewrite_args(args: impl IntoIterator<Item = OsString>) -> Vec<OsString> {
    let args: Vec<OsString> = args.into_iter().collect();
    let Some(commit) = args
        .windows(2)
        .position(|w| w[0] == "group" && w[1] == "commit")
        .map(|i| i + 2)
    else {
        return args;
    };
    let is_format = |v: &str| Format::from_str(v, true).is_ok();
    let mut out: Vec<OsString> = args[..commit].to_vec();
    let mut rest = args[commit..].iter();
    while let Some(a) = rest.next() {
        let Some(s) = a.to_str() else {
            out.push(a.clone());
            continue;
        };
        if s == "--" {
            out.push(a.clone());
            out.extend(rest.by_ref().cloned());
        } else if s == "-o" {
            match rest.next() {
                Some(v) if v.to_str().is_some_and(|v| !is_format(v)) => {
                    out.push("--offset".into());
                    out.push(v.clone());
                }
                Some(v) => {
                    out.push(a.clone());
                    out.push(v.clone());
                }
                None => out.push(a.clone()),
            }
        } else if let Some(v) = s
            .strip_prefix("-o")
            .filter(|v| !v.is_empty() && !v.starts_with('-'))
        {
            let v = v.strip_prefix('=').unwrap_or(v);
            if is_format(v) {
                out.push(a.clone());
            } else {
                out.push(format!("--offset={v}").into());
            }
        } else {
            out.push(a.clone());
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rw(args: &[&str]) -> Vec<String> {
        rewrite_args(args.iter().map(OsString::from))
            .into_iter()
            .map(|a| a.to_string_lossy().into_owned())
            .collect()
    }

    #[test]
    fn short_offset_of_group_commit() {
        assert_eq!(
            rw(&[
                "kaf", "group", "commit", "g", "-t", "t", "-o", "5", "-p", "0"
            ]),
            [
                "kaf", "group", "commit", "g", "-t", "t", "--offset", "5", "-p", "0"
            ]
        );
        assert_eq!(
            rw(&["kaf", "-c", "x", "group", "commit", "g", "-olatest"]),
            ["kaf", "-c", "x", "group", "commit", "g", "--offset=latest"]
        );
        assert_eq!(
            rw(&["kaf", "group", "commit", "g", "-o", "-1h"]),
            ["kaf", "group", "commit", "g", "--offset", "-1h"]
        );
    }

    #[test]
    fn output_formats_and_other_commands_are_untouched() {
        assert_eq!(
            rw(&["kaf", "group", "commit", "g", "-o", "json"]),
            ["kaf", "group", "commit", "g", "-o", "json"]
        );
        assert_eq!(
            rw(&["kaf", "topics", "-o", "5"]),
            ["kaf", "topics", "-o", "5"]
        );
        assert_eq!(
            rw(&["kaf", "group", "commit", "g", "--", "-o", "5"]),
            ["kaf", "group", "commit", "g", "--", "-o", "5"]
        );
    }
}
