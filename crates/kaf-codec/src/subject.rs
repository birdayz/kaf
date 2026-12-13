//! Subjects, schema contexts and version selectors.
//!
//! Contexts partition subjects and schema IDs. A subject in a non-default context is
//! written qualified, `:.ctx:subject`; the default context `.` is shown unqualified.

use std::fmt;
use std::str::FromStr;

/// The default schema context.
pub const DEFAULT_CONTEXT: &str = ".";

/// Normalizes a context name: `""`/`.` → `.`, `billing` → `.billing`.
pub fn normalize_context(context: &str) -> String {
    let c = context.trim();
    let c = c.strip_prefix(':').unwrap_or(c);
    let c = c.strip_suffix(':').unwrap_or(c);
    if c.is_empty() || c == "." {
        DEFAULT_CONTEXT.to_string()
    } else if c.starts_with('.') {
        c.to_string()
    } else {
        format!(".{c}")
    }
}

/// A subject in a context.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Subject {
    /// Normalized context, `.` for the default context.
    pub context: String,
    /// Subject name without the context qualifier. Empty for the context itself
    /// (used for context-level config and mode).
    pub name: String,
}

impl Subject {
    pub(crate) fn split_qualified(s: &str) -> Option<(&str, &str)> {
        s.strip_prefix(":.")?.split_once(':')
    }

    /// Parses `subject` or `:.ctx:subject`. Unqualified subjects land in
    /// `default_context` (or the default context).
    pub fn parse(s: &str, default_context: Option<&str>) -> Self {
        if let Some((ctx, name)) = Self::split_qualified(s) {
            return Self {
                // Keep the original qualifier until validation. Normalizing
                // here turns :..:orders into default-context orders even for
                // callers that validate the parsed Subject before sending it.
                context: format!(".{ctx}"),
                name: name.to_string(),
            };
        }
        Self {
            context: normalize_context(default_context.unwrap_or(DEFAULT_CONTEXT)),
            name: s.to_string(),
        }
    }

    /// Parse a concrete subject, as distinct from the pseudo-subject that
    /// addresses a context's settings.
    pub fn parse_checked(s: &str, default_context: Option<&str>) -> Result<Self, String> {
        let subject = Self::parse(s, default_context);
        subject.validate()?;
        Ok(subject)
    }

    /// A concrete name must survive being sent as a registry path segment
    /// and parsed again. Dropping an outer default qualifier, for example,
    /// must not turn a local name into a different context's subject.
    pub fn validate(&self) -> Result<(), String> {
        self.validate_target(false)
    }

    pub(crate) fn validate_target(&self, allow_context_root: bool) -> Result<(), String> {
        // Only one canonical context qualifier is allowed, including for
        // named owners. The empty suffix of the explicit default (:.:)
        // normalizes to a dot, while an extra dot or padding is lossy.
        let canonical = self
            .context
            .strip_prefix('.')
            .is_some_and(|raw| normalize_context(raw) == self.context);
        if !canonical
            || (!allow_context_root && self.name.is_empty())
            || matches!(self.name.as_str(), "." | "..")
            || Self::split_qualified(&self.name).is_some()
            || Self::parse(&self.qualified(), None) != *self
        {
            return Err(
                "invalid or ambiguous subject; use a subject name or :.context:name".into(),
            );
        }
        Ok(())
    }

    /// The subject in the default context.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            context: DEFAULT_CONTEXT.to_string(),
            name: name.into(),
        }
    }

    pub fn in_context(name: impl Into<String>, context: &str) -> Self {
        Self {
            context: normalize_context(context),
            name: name.into(),
        }
    }

    /// The context-level pseudo subject (`:.ctx:`).
    pub fn context_root(context: &str) -> Self {
        Self::in_context("", context)
    }

    pub fn is_default_context(&self) -> bool {
        self.context == DEFAULT_CONTEXT
    }

    /// The name as used in registry paths: `:.ctx:name`, or `name` in the
    /// default context.
    pub fn qualified(&self) -> String {
        if self.is_default_context() {
            self.name.clone()
        } else {
            format!(":{}:{}", self.context, self.name)
        }
    }
}

impl fmt::Display for Subject {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.qualified())
    }
}

/// Which version of a subject.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Default)]
pub enum Version {
    #[default]
    Latest,
    Number(i32),
}

impl Version {
    pub fn as_path(&self) -> String {
        match self {
            Version::Latest => "latest".into(),
            Version::Number(n) => n.to_string(),
        }
    }
}

impl fmt::Display for Version {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.as_path())
    }
}

impl FromStr for Version {
    type Err = String;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "latest" | "-1" => Ok(Version::Latest),
            n => match n.parse::<i32>() {
                Ok(v) if v > 0 => Ok(Version::Number(v)),
                _ => Err(format!(
                    "invalid version {s:?}: expected a positive number or \"latest\""
                )),
            },
        }
    }
}

/// `SUBJECT`, `SUBJECT@VERSION` or `SUBJECT@latest`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubjectVersion {
    pub subject: Subject,
    pub version: Version,
}

impl SubjectVersion {
    pub fn parse(s: &str, default_context: Option<&str>) -> Result<Self, String> {
        // Only split at the last '@' when the tail looks like a version, so subjects
        // containing '@' keep working.
        if let Some((name, v)) = s.rsplit_once('@')
            && (v == "latest" || v == "-1" || v.chars().all(|c| c.is_ascii_digit()))
            && !v.is_empty()
        {
            if name.is_empty() {
                return Err(format!("missing subject name in {s:?}"));
            }
            return Ok(Self {
                subject: Subject::parse_checked(name, default_context)?,
                version: v.parse()?,
            });
        }
        if s.is_empty() {
            return Err("subject must not be empty".into());
        }
        Ok(Self {
            subject: Subject::parse_checked(s, default_context)?,
            version: Version::Latest,
        })
    }
}

impl fmt::Display for SubjectVersion {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}@{}", self.subject, self.version)
    }
}

/// Shell-style glob matching with `*` and `?` (used for subject filters).
pub fn glob_match(pattern: &str, text: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let t: Vec<char> = text.chars().collect();
    let (mut pi, mut ti) = (0, 0);
    let mut star: Option<(usize, usize)> = None;
    while ti < t.len() {
        if pi < p.len() && (p[pi] == '?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == '*' {
            star = Some((pi, ti));
            pi += 1;
        } else if let Some((sp, st)) = star {
            pi = sp + 1;
            ti = st + 1;
            star = Some((sp, st + 1));
        } else {
            return false;
        }
    }
    p[pi..].iter().all(|&c| c == '*')
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn contexts_normalize() {
        assert_eq!(normalize_context(""), ".");
        assert_eq!(normalize_context("."), ".");
        assert_eq!(normalize_context("billing"), ".billing");
        assert_eq!(normalize_context(".billing"), ".billing");
        assert_eq!(normalize_context(":.billing:"), ".billing");
    }

    #[test]
    fn qualified_subjects() {
        let s = Subject::parse(":.billing:orders-value", None);
        assert_eq!(s.context, ".billing");
        assert_eq!(s.name, "orders-value");
        assert_eq!(s.qualified(), ":.billing:orders-value");
        let d = Subject::parse("orders-value", None);
        assert!(d.is_default_context());
        assert_eq!(d.to_string(), "orders-value");
        let c = Subject::parse("orders-value", Some("billing"));
        assert_eq!(c.to_string(), ":.billing:orders-value");
        let explicit_default = Subject::parse(":.:orders", Some("billing"));
        assert_eq!(explicit_default.to_string(), "orders");
        assert_eq!(Subject::context_root("billing").qualified(), ":.billing:");
    }

    #[test]
    fn concrete_subjects_round_trip_before_version_selection() {
        for bad in [
            ":..:orders",
            ":..billing:orders",
            ":. billing:orders",
            ":.billing :orders",
            ":.src::.other:orders",
            ":.src::.:orders",
            ":.::.other:orders",
            ":.::.:orders",
            ":.src:",
            ":.src:.",
            ":.src:..",
            ".",
            "..",
        ] {
            let unchecked = Subject::parse(bad, Some(".profile"));
            assert!(unchecked.validate().is_err(), "{bad}");
            for suffix in ["", "@2", "@latest"] {
                assert!(
                    SubjectVersion::parse(&format!("{bad}{suffix}"), Some(".profile")).is_err()
                );
            }
        }
        for (name, context) in [
            (":.:orders", "."),
            (":.src:orders", ".src"),
            (":.src.team:orders", ".src.team"),
            ("orders", ".profile"),
        ] {
            let parsed = SubjectVersion::parse(&format!("{name}@2"), Some(".profile")).unwrap();
            assert_eq!(parsed.subject, Subject::in_context("orders", context));
        }
    }

    #[test]
    fn subject_versions() {
        let sv = SubjectVersion::parse("orders-value@3", None).unwrap();
        assert_eq!(sv.version, Version::Number(3));
        assert_eq!(sv.subject.name, "orders-value");
        let l = SubjectVersion::parse("orders-value@latest", None).unwrap();
        assert_eq!(l.version, Version::Latest);
        let plain = SubjectVersion::parse("user@example.com", None).unwrap();
        assert_eq!(plain.subject.name, "user@example.com");
        assert_eq!(plain.version, Version::Latest);
        assert!(SubjectVersion::parse("orders@0", None).is_err());
        assert!(SubjectVersion::parse("@3", None).is_err());
        assert!(SubjectVersion::parse("", None).is_err());
        let q = SubjectVersion::parse(":.ctx:s@2", None).unwrap();
        assert_eq!(
            (q.subject.context.as_str(), q.version),
            (".ctx", Version::Number(2))
        );
    }

    #[test]
    fn globs() {
        assert!(glob_match("*", "anything"));
        assert!(glob_match("orders-*", "orders-value"));
        assert!(glob_match("*-value", "orders-value"));
        assert!(glob_match("o?ders*", "orders-key"));
        assert!(!glob_match("orders-*", "payments-value"));
        assert!(glob_match("a*b*c", "aXbYc"));
        assert!(!glob_match("a*b*c", "aXbY"));
        assert!(glob_match("", ""));
        assert!(!glob_match("", "x"));
    }
}
