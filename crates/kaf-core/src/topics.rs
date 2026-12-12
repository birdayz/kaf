//! Topic operations shared by all front ends: argument parsing for config
//! changes, topic name patterns for deletion, and the truncate (DeleteRecords)
//! plan/apply split (RFC 0001 "plan and apply").

use std::collections::BTreeSet;

use kaf_client::{Client, ConfigChange, TopicSummary};
use serde::Serialize;

#[derive(Debug, thiserror::Error)]
pub enum TopicOpError {
    /// Invalid user input, caught before any request.
    #[error("{0}")]
    Invalid(String),
    #[error("{}", not_found_message(.0))]
    NotFound(Vec<String>),
    #[error(transparent)]
    Client(#[from] kaf_client::Error),
}

fn not_found_message(names: &[String]) -> String {
    match names {
        [one] => format!("topic {one} not found"),
        many => format!("topics not found: {}", many.join(", ")),
    }
}

type Result<T, E = TopicOpError> = std::result::Result<T, E>;

fn invalid(msg: impl Into<String>) -> TopicOpError {
    TopicOpError::Invalid(msg.into())
}

// ---------------------------------------------------------------------------
// Config arguments
// ---------------------------------------------------------------------------

/// Parses one `KEY=VALUE` argument, splitting on the first `=` only, so
/// values may contain `=` and `,` (`--config` of `topic create`).
pub fn parse_config_pair(arg: &str) -> Result<(String, String)> {
    match arg.split_once('=') {
        Some((k, v)) if is_config_name(k) => Ok((k.to_string(), v.to_string())),
        Some((k, _)) => Err(invalid(format!(
            "invalid config name {k:?} in {arg:?}; names look like retention.ms"
        ))),
        None => Err(invalid(format!(
            "expected KEY=VALUE, got {arg:?} (e.g. retention.ms=86400000)"
        ))),
    }
}

/// Parses `topic set-config` arguments (kaf 0.2 audit T3).
///
/// Each argument is `k=v` or the kaf 0.2 comma form `k1=v1,k2=v2`; several
/// arguments may be given. Every pair is split on its first `=`. A comma
/// starts a new pair only if the text after it begins with a config name
/// followed by `=` (`[A-Za-z0-9._-]+=`); otherwise the comma belongs to the
/// value. So `cleanup.policy=compact,delete` sets one key. A value that
/// itself contains `,name=` cannot be expressed here; use
/// `kaf topic add-config T KEY VALUE`, which takes the value verbatim.
pub fn parse_set_config_args(args: &[String]) -> Result<Vec<(String, String)>> {
    let mut pairs: Vec<(String, String)> = Vec::new();
    for arg in args {
        if arg.is_empty() {
            return Err(invalid("empty config argument; expected KEY=VALUE"));
        }
        let mut current: Option<(String, String)> = None;
        for segment in arg.split(',') {
            let starts_pair = segment
                .split_once('=')
                .is_some_and(|(k, _)| is_config_name(k));
            match (&mut current, starts_pair) {
                (Some((_, v)), false) => {
                    v.push(',');
                    v.push_str(segment);
                }
                (cur, true) => {
                    if let Some(done) = cur.take() {
                        pairs.push(done);
                    }
                    *cur = Some(parse_config_pair(segment)?);
                }
                (None, false) => {
                    // Reuse the specific message (missing '=' or bad name).
                    return Err(parse_config_pair(segment)
                        .err()
                        .unwrap_or_else(|| invalid(format!("expected KEY=VALUE, got {arg:?}"))));
                }
            }
        }
        pairs.extend(current);
    }
    if pairs.is_empty() {
        return Err(invalid("no configs given; expected KEY=VALUE"));
    }
    reject_duplicates(pairs.iter().map(|(k, _)| k.as_str()))?;
    Ok(pairs)
}

/// Parses `topic rm-config` arguments: names separated by commas and/or given
/// as several arguments.
pub fn parse_config_names(args: &[String]) -> Result<Vec<String>> {
    let names: Vec<String> = args
        .iter()
        .flat_map(|a| a.split(','))
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    if names.is_empty() {
        return Err(invalid(
            "no config names given, e.g. retention.ms,cleanup.policy",
        ));
    }
    if let Some(bad) = names.iter().find(|n| !is_config_name(n)) {
        return Err(invalid(format!("invalid config name {bad:?}")));
    }
    reject_duplicates(names.iter().map(String::as_str))?;
    Ok(names)
}

/// SET changes for `pairs`.
pub fn set_changes(pairs: Vec<(String, String)>) -> Vec<ConfigChange> {
    pairs
        .into_iter()
        .map(|(name, value)| ConfigChange::Set { name, value })
        .collect()
}

/// DELETE changes for `names`.
pub fn delete_changes(names: Vec<String>) -> Vec<ConfigChange> {
    names
        .into_iter()
        .map(|name| ConfigChange::Delete { name })
        .collect()
}

fn is_config_name(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn reject_duplicates<'a>(names: impl Iterator<Item = &'a str>) -> Result<()> {
    let mut seen = BTreeSet::new();
    for n in names {
        if !seen.insert(n) {
            return Err(invalid(format!("config {n} is given more than once")));
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Topic name patterns
// ---------------------------------------------------------------------------

/// Whether `pattern` contains glob metacharacters (`*`, `?`).
pub fn is_glob(pattern: &str) -> bool {
    pattern.contains(['*', '?'])
}

/// Glob match: `*` matches any run of characters, `?` exactly one.
pub fn glob_match(pattern: &str, name: &str) -> bool {
    let p: Vec<char> = pattern.chars().collect();
    let n: Vec<char> = name.chars().collect();
    let (mut pi, mut ni) = (0, 0);
    // Position after the last '*' in the pattern, and where it matched in name.
    let mut star: Option<(usize, usize)> = None;
    while ni < n.len() {
        match p.get(pi) {
            Some('*') => {
                star = Some((pi + 1, ni));
                pi += 1;
            }
            Some(&c) if c == '?' || c == n[ni] => {
                pi += 1;
                ni += 1;
            }
            _ => match star {
                Some((sp, sn)) => {
                    pi = sp;
                    ni = sn + 1;
                    star = Some((sp, sn + 1));
                }
                None => return false,
            },
        }
    }
    p[pi..].iter().all(|&c| c == '*')
}

/// Resolves names and globs against the cluster's topics, ordered by name
/// without duplicates. Literal names must exist; a glob must match at least
/// one topic. Globs never match internal topics (`__consumer_offsets`); name
/// those explicitly.
pub fn resolve_topics(all: &[TopicSummary], patterns: &[String]) -> Result<Vec<TopicSummary>> {
    if patterns.is_empty() {
        return Err(invalid("no topics given"));
    }
    let mut chosen = BTreeSet::new();
    let mut missing = Vec::new();
    for pat in patterns {
        let before = chosen.len();
        if is_glob(pat) {
            let matched: Vec<&str> = all
                .iter()
                .filter(|t| !t.is_internal && glob_match(pat, &t.name))
                .map(|t| t.name.as_str())
                .collect();
            let none = matched.is_empty();
            chosen.extend(matched);
            if none {
                if all.iter().any(|t| glob_match(pat, &t.name)) {
                    missing.push(format!(
                        "{pat} (matches only internal topics; name them explicitly)"
                    ));
                } else {
                    missing.push(format!("{pat} (no match)"));
                }
            }
        } else if all.iter().any(|t| &t.name == pat) {
            chosen.insert(pat.as_str());
        } else {
            missing.push(pat.clone());
        }
    }
    if !missing.is_empty() {
        return Err(TopicOpError::NotFound(missing));
    }
    Ok(all
        .iter()
        .filter(|t| chosen.contains(t.name.as_str()))
        .cloned()
        .collect())
}

// ---------------------------------------------------------------------------
// Truncate (DeleteRecords)
// ---------------------------------------------------------------------------

/// Where `topic truncate` cuts each partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", content = "value", rename_all = "snake_case")]
pub enum TruncateBefore {
    /// Delete everything up to the high watermark.
    End,
    /// Delete records with offsets below this one (in partitions ending
    /// below it, everything).
    Offset(i64),
    /// Delete records older than this time (milliseconds since the epoch).
    Timestamp(i64),
}

impl TruncateBefore {
    /// Parses `--before`: `end`/`latest`/`newest` (everything), a plain
    /// non-negative integer (an offset), an RFC 3339 time
    /// (`2026-12-08T09:00:00Z`), a local date/time, or a relative time
    /// (`-1h`, `-30m`, `-7d`); see [`crate::time::parse_timestamp`].
    /// Integers are always offsets, never epoch timestamps.
    pub fn parse(s: &str, now_ms: i64) -> Result<Self> {
        let s = s.trim();
        match s {
            "end" | "latest" | "newest" => return Ok(Self::End),
            _ => {}
        }
        if let Ok(n) = s.parse::<i64>() {
            return if n >= 0 {
                Ok(Self::Offset(n))
            } else {
                Err(invalid(format!(
                    "offset must not be negative, got {n}; for a relative time add a unit (e.g. -1h)"
                )))
            };
        }
        crate::time::parse_timestamp(s, now_ms)
            .map(Self::Timestamp)
            .map_err(|e| invalid(format!("{e}; --before also takes an offset or \"end\"")))
    }
}

/// Milliseconds since the Unix epoch, now.
pub use crate::time::now_ms;

/// What `topic truncate` will do, computed before asking for confirmation.
#[derive(Clone, Debug, Serialize)]
pub struct TruncatePlan {
    pub topic: String,
    pub before: TruncateBefore,
    pub partitions: Vec<TruncatePartition>,
}

impl TruncatePlan {
    /// Approximate records that will be deleted.
    pub fn records_deleted(&self) -> i64 {
        self.partitions.iter().map(|p| p.records_deleted).sum()
    }

    /// Partitions where something will be deleted.
    pub fn effective(&self) -> impl Iterator<Item = &TruncatePartition> {
        self.partitions.iter().filter(|p| p.records_deleted > 0)
    }
}

#[derive(Clone, Debug, Serialize)]
pub struct TruncatePartition {
    pub partition: i32,
    pub low_watermark: i64,
    pub high_watermark: i64,
    /// New log start offset after truncation.
    pub delete_before: i64,
    /// Approximate number of records deleted (`delete_before - low_watermark`).
    pub records_deleted: i64,
}

/// Result of truncating one partition.
#[derive(Clone, Debug, Serialize)]
pub struct TruncateOutcome {
    pub partition: i32,
    /// New low watermark, on success.
    pub low_watermark: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Computes where each partition of `topic` would be cut. `partitions` limits
/// the plan to these partitions (all when empty).
pub async fn plan_truncate(
    client: &Client,
    topic: &str,
    partitions: &[i32],
    before: TruncateBefore,
) -> Result<TruncatePlan> {
    let all: Vec<i32> = client
        .describe_partitions(topic)
        .await?
        .iter()
        .map(|p| p.partition)
        .collect();
    let chosen: Vec<i32> = if partitions.is_empty() {
        all.clone()
    } else {
        if let Some(bad) = partitions.iter().find(|p| !all.contains(p)) {
            return Err(invalid(format!(
                "topic {topic} has no partition {bad} (partitions 0..{})",
                all.len().saturating_sub(1)
            )));
        }
        partitions
            .iter()
            .copied()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    };
    let marks = client.watermarks(topic, &chosen).await?;
    let targets = match before {
        TruncateBefore::Timestamp(ts) => {
            Some(client.offsets_for_timestamp(topic, &chosen, ts).await?)
        }
        _ => None,
    };
    let mut out = Vec::with_capacity(chosen.len());
    for p in chosen {
        let w = match marks.get(&p) {
            Some(Ok(w)) => *w,
            Some(Err(e)) => {
                return Err(invalid(format!("cannot read offsets of {topic}/{p}: {e}")));
            }
            None => return Err(invalid(format!("no offsets for {topic}/{p}"))),
        };
        let target = match before {
            TruncateBefore::End => w.high,
            // Every record of a partition that ends below `o` has an offset
            // below `o`, so the whole partition is deleted.
            TruncateBefore::Offset(o) => o.min(w.high),
            TruncateBefore::Timestamp(_) => match targets.as_ref().and_then(|t| t.get(&p)) {
                Some(Ok(o)) => *o,
                Some(Err(e)) => {
                    return Err(invalid(format!(
                        "cannot look up the timestamp in {topic}/{p}: {e}"
                    )));
                }
                None => w.high,
            },
        };
        let delete_before = target.max(w.low);
        out.push(TruncatePartition {
            partition: p,
            low_watermark: w.low,
            high_watermark: w.high,
            delete_before,
            records_deleted: delete_before - w.low,
        });
    }
    Ok(TruncatePlan {
        topic: topic.to_string(),
        before,
        partitions: out,
    })
}

/// Executes a plan: DeleteRecords for every partition where something is
/// deleted.
pub async fn apply_truncate(client: &Client, plan: &TruncatePlan) -> Result<Vec<TruncateOutcome>> {
    let targets: Vec<(i32, i64)> = plan
        .effective()
        .map(|p| (p.partition, p.delete_before))
        .collect();
    if targets.is_empty() {
        return Ok(Vec::new());
    }
    Ok(client
        .delete_records(&plan.topic, &targets)
        .await?
        .into_iter()
        .map(|(partition, r)| match r {
            Ok(low) => TruncateOutcome {
                partition,
                low_watermark: Some(low),
                error: None,
            },
            Err(e) => TruncateOutcome {
                partition,
                low_watermark: None,
                error: Some(e.to_string()),
            },
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| x.to_string()).collect()
    }

    fn pairs(v: &[(&str, &str)]) -> Vec<(String, String)> {
        v.iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn set_config_comma_form_and_repeated_args() {
        // kaf 0.2 form
        assert_eq!(
            parse_set_config_args(&s(&["retention.ms=1000,segment.bytes=2048"])).unwrap(),
            pairs(&[("retention.ms", "1000"), ("segment.bytes", "2048")])
        );
        // repeated args
        assert_eq!(
            parse_set_config_args(&s(&["retention.ms=1000", "segment.bytes=2048"])).unwrap(),
            pairs(&[("retention.ms", "1000"), ("segment.bytes", "2048")])
        );
    }

    #[test]
    fn set_config_values_with_commas_and_equals() {
        // audit T3: impossible in kaf 0.2
        assert_eq!(
            parse_set_config_args(&s(&["cleanup.policy=compact,delete"])).unwrap(),
            pairs(&[("cleanup.policy", "compact,delete")])
        );
        assert_eq!(
            parse_set_config_args(&s(&["a.b=x=y,c=d", "e=f,g h"])).unwrap(),
            pairs(&[("a.b", "x=y"), ("c", "d"), ("e", "f,g h")])
        );
        assert_eq!(
            parse_set_config_args(&s(&["k="])).unwrap(),
            pairs(&[("k", "")])
        );
    }

    #[test]
    fn set_config_rejects_malformed() {
        // audit T3: kaf 0.2 dropped these silently
        for bad in [
            &["retention.ms"][..],
            &["=1"],
            &[""],
            &["a=1", "a=2"],
            &["bad key=1"],
        ] {
            assert!(parse_set_config_args(&s(bad)).is_err(), "{bad:?}");
        }
        assert!(parse_set_config_args(&[]).is_err());
    }

    #[test]
    fn config_names() {
        assert_eq!(
            parse_config_names(&s(&["a.b,c", "d"])).unwrap(),
            s(&["a.b", "c", "d"])
        );
        assert!(parse_config_names(&s(&[","])).is_err());
        assert!(parse_config_names(&s(&["a,a"])).is_err());
    }

    #[test]
    fn globs() {
        assert!(glob_match("tmp-*", "tmp-1"));
        assert!(glob_match("tmp-*", "tmp-"));
        assert!(!glob_match("tmp-*", "xtmp-1"));
        assert!(glob_match("*-v?", "orders-v2"));
        assert!(!glob_match("*-v?", "orders-v10"));
        assert!(glob_match("a*b*c", "aXXbYYc"));
        assert!(!glob_match("a*b*c", "aXXbYY"));
        assert!(glob_match("*", ""));
        assert!(glob_match("exact", "exact"));
    }

    fn topic(name: &str, internal: bool) -> TopicSummary {
        TopicSummary {
            name: name.into(),
            partitions: 1,
            replication_factor: 1,
            uneven_replication: false,
            is_internal: internal,
        }
    }

    #[test]
    fn resolve_names_and_globs() {
        let all = vec![
            topic("__consumer_offsets", true),
            topic("orders", false),
            topic("tmp-a", false),
            topic("tmp-b", false),
        ];
        let names = |r: Vec<TopicSummary>| r.into_iter().map(|t| t.name).collect::<Vec<_>>();
        assert_eq!(
            names(resolve_topics(&all, &s(&["tmp-*", "tmp-a"])).unwrap()),
            s(&["tmp-a", "tmp-b"])
        );
        assert_eq!(names(resolve_topics(&all, &s(&["*"])).unwrap()).len(), 3);
        assert_eq!(
            names(resolve_topics(&all, &s(&["__consumer_offsets"])).unwrap()),
            s(&["__consumer_offsets"])
        );
        // A glob that only internal topics match is an error, not "0 topics".
        match resolve_topics(&all, &s(&["__*"])) {
            Err(TopicOpError::NotFound(m)) => assert_eq!(
                m,
                s(&["__* (matches only internal topics; name them explicitly)"])
            ),
            other => panic!("{other:?}"),
        }
        // Overlapping globs are fine.
        assert_eq!(
            names(resolve_topics(&all, &s(&["tmp-a", "tmp-*"])).unwrap()),
            s(&["tmp-a", "tmp-b"])
        );
        match resolve_topics(&all, &s(&["orders", "nope", "x*"])) {
            Err(TopicOpError::NotFound(m)) => assert_eq!(m, s(&["nope", "x* (no match)"])),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn truncate_before_parsing() {
        let now = 1_000_000_000_000;
        assert_eq!(
            TruncateBefore::parse("end", now).unwrap(),
            TruncateBefore::End
        );
        assert_eq!(
            TruncateBefore::parse("42", now).unwrap(),
            TruncateBefore::Offset(42)
        );
        assert_eq!(
            TruncateBefore::parse("-1h", now).unwrap(),
            TruncateBefore::Timestamp(now - 3_600_000)
        );
        assert_eq!(
            TruncateBefore::parse("2026-12-08T09:15:03.123Z", now).unwrap(),
            TruncateBefore::Timestamp(1_796_721_303_123)
        );
        assert_eq!(
            TruncateBefore::parse("2026-12-08T10:15:03+01:00", now).unwrap(),
            TruncateBefore::Timestamp(1_796_721_303_000)
        );
        assert_eq!(
            TruncateBefore::parse("1970-01-01T00:00:00Z", now).unwrap(),
            TruncateBefore::Timestamp(0)
        );
        for bad in ["-5", "yesterday", "-1y", "2026-13-01T00:00:00Z"] {
            assert!(TruncateBefore::parse(bad, now).is_err(), "{bad}");
        }
    }
}
