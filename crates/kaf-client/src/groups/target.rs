//! Offset targets for `group commit --offset`: where to move a committed offset.

use std::fmt;
use std::str::FromStr;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Serialize, Serializer};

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
    /// (`2026-01-02T15:04:05Z`, `2026-01-02T15:04:05.123+02:00`), a date
    /// (`2026-01-02`, midnight UTC) or a relative time in the past (`-1h`,
    /// `-15m`, `-1d12h`; units `ms`, `s`, `m`, `h`, `d`, `w`).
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
        if let Some(rest) = s.strip_prefix('+').or_else(|| s.strip_prefix('-')) {
            let negative = s.starts_with('-');
            if !rest.is_empty() && rest.bytes().all(|b| b.is_ascii_digit()) {
                let n: i64 = rest.parse().map_err(|_| invalid(s, "shift out of range"))?;
                return Ok(Self::Shift(if negative { -n } else { n }));
            }
            if negative && let Some(ms) = parse_duration_ms(rest) {
                return Ok(Self::Timestamp(now_ms.saturating_sub(ms)));
            }
        }
        if let Some(ms) = parse_rfc3339_ms(s) {
            return Ok(Self::Timestamp(ms));
        }
        Err(invalid(
            s,
            "expected earliest, latest, an offset (42), a shift (+10, -10), \
             an RFC 3339 time (2026-01-02T15:04:05Z) or a relative time (-1h, -30m, -2d)",
        ))
    }
}

impl FromStr for OffsetTarget {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self> {
        Self::parse_at(s, now_ms())
    }
}

impl fmt::Display for OffsetTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Earliest => f.write_str("earliest"),
            Self::Latest => f.write_str("latest"),
            Self::Exact(o) => write!(f, "{o}"),
            Self::Timestamp(ms) => f.write_str(&format_rfc3339_ms(*ms)),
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

/// Milliseconds since the Unix epoch.
pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or(0)
}

/// `1h30m`, `15m`, `2d`, `500ms` → milliseconds.
fn parse_duration_ms(s: &str) -> Option<i64> {
    let mut total: i64 = 0;
    let mut rest = s;
    if rest.is_empty() {
        return None;
    }
    while !rest.is_empty() {
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            return None;
        }
        let n: i64 = rest[..digits].parse().ok()?;
        rest = &rest[digits..];
        let unit_len = rest.bytes().take_while(u8::is_ascii_alphabetic).count();
        let factor = match &rest[..unit_len] {
            "ms" => 1,
            "s" => 1_000,
            "m" => 60_000,
            "h" => 3_600_000,
            "d" => 86_400_000,
            "w" => 604_800_000,
            _ => return None,
        };
        rest = &rest[unit_len..];
        total = total.checked_add(n.checked_mul(factor)?)?;
    }
    Some(total)
}

/// Parses RFC 3339 (`2026-01-02T15:04:05.123+02:00`, `T` or space) or a bare
/// date (midnight UTC). A time without a zone is rejected: it would be ambiguous.
fn parse_rfc3339_ms(s: &str) -> Option<i64> {
    let b = s.as_bytes();
    let num = |r: std::ops::Range<usize>| -> Option<i64> {
        let part = s.get(r)?;
        (!part.is_empty() && part.bytes().all(|c| c.is_ascii_digit()))
            .then(|| part.parse().ok())
            .flatten()
    };
    if b.len() < 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let (year, month, day) = (num(0..4)?, num(5..7)?, num(8..10)?);
    if !(1..=12).contains(&month) || day < 1 || day > days_in_month(year, month) {
        return None;
    }
    let days = days_from_civil(year, month, day);
    if b.len() == 10 {
        return Some(days * 86_400_000);
    }
    if !matches!(b[10], b'T' | b't' | b' ') || b.len() < 19 || b[13] != b':' || b[16] != b':' {
        return None;
    }
    let (hour, minute, second) = (num(11..13)?, num(14..16)?, num(17..19)?);
    if hour > 23 || minute > 59 || second > 60 {
        return None;
    }
    let mut i = 19;
    let mut millis = 0;
    if b.get(i) == Some(&b'.') {
        let frac = b[i + 1..].iter().take_while(|c| c.is_ascii_digit()).count();
        if frac == 0 {
            return None;
        }
        // Milliseconds precision: pad or cut to three digits.
        let digits: String = s[i + 1..i + 1 + frac]
            .chars()
            .chain("000".chars())
            .take(3)
            .collect();
        millis = digits.parse().ok()?;
        i += 1 + frac;
    }
    let offset_min = match s.get(i..)? {
        "Z" | "z" => 0,
        tz if tz.len() == 6
            && matches!(tz.as_bytes()[0], b'+' | b'-')
            && tz.as_bytes()[3] == b':' =>
        {
            let h = num(i + 1..i + 3)?;
            let m = num(i + 4..i + 6)?;
            if h > 23 || m > 59 {
                return None;
            }
            let sign = if tz.starts_with('-') { -1 } else { 1 };
            sign * (h * 60 + m)
        }
        _ => return None,
    };
    let secs = days * 86_400 + hour * 3_600 + minute * 60 + second - offset_min * 60;
    Some(secs * 1_000 + millis)
}

fn is_leap(y: i64) -> bool {
    (y % 4 == 0 && y % 100 != 0) || y % 400 == 0
}

fn days_in_month(y: i64, m: i64) -> i64 {
    match m {
        2 if is_leap(y) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

/// Days since 1970-01-01 (Howard Hinnant's `days_from_civil`).
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// Inverse of [`days_from_civil`].
fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (
        if m <= 2 {
            yoe + era * 400 + 1
        } else {
            yoe + era * 400
        },
        m,
        d,
    )
}

/// UTC RFC 3339 with milliseconds, e.g. `2026-01-02T15:04:05.123Z`.
pub fn format_rfc3339_ms(ms: i64) -> String {
    let secs = ms.div_euclid(1_000);
    let millis = ms.rem_euclid(1_000);
    let (y, m, d) = civil_from_days(secs.div_euclid(86_400));
    let sod = secs.rem_euclid(86_400);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{millis:03}Z",
        sod / 3_600,
        sod / 60 % 60,
        sod % 60
    )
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
    fn relative_times() {
        assert_eq!(p("-1h"), OffsetTarget::Timestamp(NOW - 3_600_000));
        assert_eq!(p("-15m"), OffsetTarget::Timestamp(NOW - 900_000));
        assert_eq!(p("-1d12h"), OffsetTarget::Timestamp(NOW - 129_600_000));
        assert_eq!(p("-500ms"), OffsetTarget::Timestamp(NOW - 500));
        assert!(OffsetTarget::parse_at("-1x", NOW).is_err());
        assert!(
            OffsetTarget::parse_at("+1h", NOW).is_err(),
            "future times are not allowed"
        );
    }

    #[test]
    fn rfc3339() {
        assert_eq!(p("2026-01-02T15:04:05Z"), OffsetTarget::Timestamp(NOW));
        assert_eq!(p("2026-01-02T17:04:05+02:00"), OffsetTarget::Timestamp(NOW));
        assert_eq!(p("2026-01-02 10:04:05-05:00"), OffsetTarget::Timestamp(NOW));
        assert_eq!(
            p("2026-01-02T15:04:05.12Z"),
            OffsetTarget::Timestamp(NOW + 120)
        );
        assert_eq!(
            p("2026-01-02T15:04:05.123456Z"),
            OffsetTarget::Timestamp(NOW + 123)
        );
        assert_eq!(p("1970-01-01"), OffsetTarget::Timestamp(0));
        assert_eq!(p("2024-02-29"), OffsetTarget::Timestamp(1_709_164_800_000));
        for bad in [
            "2026-01-02T15:04:05",
            "2026-13-01",
            "2025-02-29",
            "2026-01-02T25:00:00Z",
            "yesterday",
            "",
        ] {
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
        assert_eq!(format_rfc3339_ms(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(format_rfc3339_ms(-1), "1969-12-31T23:59:59.999Z");
        for ms in [0, NOW, 951_782_400_000, 4_102_444_800_123] {
            assert_eq!(parse_rfc3339_ms(&format_rfc3339_ms(ms)), Some(ms));
        }
    }
}
