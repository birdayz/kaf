//! Offset targets for `group commit --offset`: where to move a committed offset.

use std::fmt;
use std::str::FromStr;

use serde::{Serialize, Serializer};

use crate::time;
use crate::{Error, Result};

/// Where to move a group's committed offset on one partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OffsetTarget {
    /// The log start offset (`earliest`, kaf 0.2 `oldest`).
    Earliest,
    /// The end offset, i.e. the high watermark (`latest`, kaf 0.2 `newest`).
    Latest,
    /// An absolute offset.
    Exact(i64),
    /// The first offset whose record timestamp is at or after these
    /// milliseconds since the Unix epoch; the end offset when there is none
    /// (audit G3).
    Timestamp(i64),
    /// Relative to the current committed offset (`+N` / `-N`).
    Shift(i64),
}

impl OffsetTarget {
    /// Parses a target, resolving relative times (`-1h`) against `now_ms`.
    ///
    /// Accepted: `earliest`/`oldest`, `latest`/`newest`, an offset (`42`),
    /// a shift (`+10`, `-10`), an RFC 3339 timestamp
    /// (`2026-01-02T15:04:05Z`, `2026-01-02T15:04:05.123+02:00`), a local
    /// date or date-time, or a relative time (`-1h`, `-15m`, `-1d12h`); see
    /// [`time::parse_timestamp`], the one parser all kaf commands share.
    pub fn parse_at(s: &str, now_ms: i64) -> Result<Self> {
        let s = s.trim();
        match s.to_ascii_lowercase().as_str() {
            "earliest" | "oldest" | "beginning" | "start" => return Ok(Self::Earliest),
            "latest" | "newest" | "end" => return Ok(Self::Latest),
            _ => {}
        }
        if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) {
            return s
                .parse()
                .map(Self::Exact)
                .map_err(|_| invalid(s, "offset out of range"));
        }
        if let Some(rest) = s.strip_prefix('+').or_else(|| s.strip_prefix('-'))
            && !rest.is_empty()
            && rest.bytes().all(|b| b.is_ascii_digit())
        {
            let n: i64 = rest.parse().map_err(|_| invalid(s, "shift out of range"))?;
            return Ok(Self::Shift(if s.starts_with('-') { -n } else { n }));
        }
        time::parse_timestamp(s, now_ms)
            .map(Self::Timestamp)
            .map_err(|e| {
                invalid(
                    s,
                    &format!(
                        "expected earliest, latest, an offset (42), a shift (+10, -10) or a time ({})",
                        e.hint
                    ),
                )
            })
    }
}

impl FromStr for OffsetTarget {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse_at(s, time::now_ms())
    }
}

impl fmt::Display for OffsetTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Earliest => f.write_str("earliest"),
            Self::Latest => f.write_str("latest"),
            Self::Exact(o) => write!(f, "{o}"),
            Self::Timestamp(ms) => f.write_str(&time::format_utc(*ms)),
            Self::Shift(n) => write!(f, "{n:+}"),
        }
    }
}

impl Serialize for OffsetTarget {
    fn serialize<S: Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.collect_str(self)
    }
}

fn invalid(s: &str, why: &str) -> Error {
    Error::Config(format!("invalid offset {s:?}: {why}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_767_366_245_000; // 2026-01-02T15:04:05Z

    fn p(s: &str) -> OffsetTarget {
        OffsetTarget::parse_at(s, NOW).unwrap()
    }

    #[test]
    fn keywords_kaf_02_and_kafka_spellings() {
        for s in ["earliest", "oldest", "EARLIEST"] {
            assert_eq!(p(s), OffsetTarget::Earliest);
        }
        for s in ["latest", "newest"] {
            assert_eq!(p(s), OffsetTarget::Latest);
        }
    }

    #[test]
    fn offsets_and_shifts() {
        assert_eq!(p("0"), OffsetTarget::Exact(0));
        assert_eq!(p("42"), OffsetTarget::Exact(42));
        assert_eq!(p("+10"), OffsetTarget::Shift(10));
        assert_eq!(p("-10"), OffsetTarget::Shift(-10));
        assert!(OffsetTarget::parse_at("99999999999999999999", NOW).is_err());
    }

    #[test]
    fn times_use_the_shared_parser() {
        assert_eq!(p("-1h"), OffsetTarget::Timestamp(NOW - 3_600_000));
        assert_eq!(p("-1h30m"), OffsetTarget::Timestamp(NOW - 5_400_000));
        assert_eq!(p("2026-01-02T15:04:05Z"), OffsetTarget::Timestamp(NOW));
        assert_eq!(p("2026-01-02T17:04:05+02:00"), OffsetTarget::Timestamp(NOW));
        assert_eq!(p("now"), OffsetTarget::Timestamp(NOW));
        for bad in ["yesterday", "", "-1x", "2025-13-01"] {
            assert!(OffsetTarget::parse_at(bad, NOW).is_err(), "{bad}");
        }
    }

    #[test]
    fn display_round_trips() {
        for s in [
            "earliest",
            "latest",
            "42",
            "+3",
            "-3",
            "2026-01-02T15:04:05.000Z",
        ] {
            assert_eq!(p(s).to_string(), s);
        }
    }
}
