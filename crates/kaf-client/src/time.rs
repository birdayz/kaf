//! Points in time as users type them and as kaf prints them. One parser for
//! every command that takes a time (consume --offset, produce --timestamp,
//! topic truncate --before, group commit; audit C11, P7).

use std::time::Duration;

use jiff::Timestamp;
use jiff::civil::{Date, DateTime};
use jiff::tz::TimeZone;

/// A time that could not be parsed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid time {input:?}: {hint}")]
pub struct TimeError {
    pub input: String,
    pub hint: String,
}

/// Current time in milliseconds since the epoch.
pub fn now_ms() -> i64 {
    Timestamp::now().as_millisecond()
}

/// Parses a duration like `15m`, `1h30m`, `2d`, `500ms`, `1w`.
pub fn parse_duration(s: &str) -> Option<Duration> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    let mut total = Duration::ZERO;
    let mut rest = s;
    while !rest.is_empty() {
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        if digits == 0 {
            return None;
        }
        let n: u64 = rest[..digits].parse().ok()?;
        rest = &rest[digits..];
        let unit_len = rest.bytes().take_while(u8::is_ascii_alphabetic).count();
        let unit = &rest[..unit_len];
        rest = &rest[unit_len..];
        let ms_per = match unit {
            "ms" => 1,
            "s" => 1_000,
            "m" | "min" => 60_000,
            "h" => 3_600_000,
            "d" => 86_400_000,
            "w" => 7 * 86_400_000,
            _ => return None,
        };
        total = total.checked_add(Duration::from_millis(n.checked_mul(ms_per)?))?;
    }
    Some(total)
}

/// Parses a point in time: RFC 3339 (`2026-12-08T09:15:03Z`), a local date or
/// date-time without offset (`2026-12-08`, `2026-12-08T09:15`), epoch
/// milliseconds (`1765185303123`), `now`, or a time relative to now
/// (`-1h`, `-15m`, `+30s`). Returns milliseconds since the epoch.
pub fn parse_timestamp(s: &str, now_ms: i64) -> Result<i64, TimeError> {
    let input = s.trim();
    let err = |hint: &str| TimeError {
        input: s.to_string(),
        hint: hint.to_string(),
    };
    if input.eq_ignore_ascii_case("now") {
        return Ok(now_ms);
    }
    if let Some(rel) = input.strip_prefix('-').or_else(|| input.strip_prefix('+')) {
        if let Some(d) = parse_duration(rel) {
            let ms = i64::try_from(d.as_millis()).map_err(|_| err("duration too large"))?;
            let at = if input.starts_with('-') {
                now_ms.checked_sub(ms)
            } else {
                now_ms.checked_add(ms)
            };
            return at.ok_or_else(|| err("time out of range"));
        }
        if input.starts_with('-') && rel.bytes().all(|b| b.is_ascii_digit()) {
            return Err(err("negative epoch milliseconds are not supported"));
        }
    }
    if !input.is_empty() && input.bytes().all(|b| b.is_ascii_digit()) {
        return input.parse().map_err(|_| err("number out of range"));
    }
    if let Ok(ts) = input.parse::<Timestamp>() {
        return Ok(ts.as_millisecond());
    }
    let local = TimeZone::system();
    if let Ok(dt) = input.parse::<DateTime>()
        && let Ok(z) = dt.to_zoned_datetime(local.clone())
    {
        return Ok(z.timestamp().as_millisecond());
    }
    if let Ok(d) = input.parse::<Date>()
        && let Ok(z) = d.to_zoned_datetime(local)
    {
        return Ok(z.timestamp().as_millisecond());
    }
    Err(err(
        "expected RFC 3339 (2026-12-08T09:15:00Z), a local date/time (2026-12-08 or 2026-12-08T09:15), epoch milliseconds, \"now\", or a relative time (-1h, -15m, +30s)",
    ))
}

/// UTC RFC 3339 with milliseconds: `2026-12-08T09:15:03.123Z` (RFC 0009).
pub fn format_utc(ms: i64) -> String {
    match Timestamp::from_millisecond(ms) {
        Ok(ts) => ts.strftime("%Y-%m-%dT%H:%M:%S%.3fZ").to_string(),
        Err(_) => ms.to_string(),
    }
}

/// Go's `time.Time` JSON encoding in the local zone (RFC 3339 with trailing
/// fractional zeros trimmed, `Z` for UTC), as kaf 0.2 wrote timestamps in
/// `json` and `json-each-row`: `2025-07-04T12:53:46.841+02:00`.
pub fn format_go_local(ms: i64) -> String {
    format_go(ms, &TimeZone::system())
}

fn format_go(ms: i64, tz: &TimeZone) -> String {
    let Ok(ts) = Timestamp::from_millisecond(ms) else {
        return ms.to_string();
    };
    let z = ts.to_zoned_datetime(tz.clone());
    let mut s = z.strftime("%Y-%m-%dT%H:%M:%S").to_string();
    let millis = ms.rem_euclid(1000);
    if millis != 0 {
        let frac = format!("{millis:03}");
        s.push('.');
        s.push_str(frac.trim_end_matches('0'));
    }
    if z.offset().seconds() == 0 {
        s.push('Z');
    } else {
        s.push_str(&z.strftime("%:z").to_string());
    }
    s
}

/// Local time for humans: `2026-12-08 10:15:03.123`.
pub fn format_local_human(ms: i64) -> String {
    match Timestamp::from_millisecond(ms) {
        Ok(ts) => ts
            .to_zoned_datetime(TimeZone::system())
            .strftime("%Y-%m-%d %H:%M:%S%.3f")
            .to_string(),
        Err(_) => ms.to_string(),
    }
}

/// `3s ago`, `5m ago`, `2h ago`, `4d ago`; `in 5m` for the future.
pub fn format_relative(ms: i64, now_ms: i64) -> String {
    // Extreme record timestamps must not overflow.
    let diff = now_ms.saturating_sub(ms);
    let (secs, future) = if diff >= 0 {
        (diff / 1000, false)
    } else {
        (diff.saturating_neg() / 1000, true)
    };
    let s = match secs {
        0..60 => format!("{secs}s"),
        60..3600 => format!("{}m", secs / 60),
        3600..86_400 => format!("{}h", secs / 3600),
        _ => format!("{}d", secs / 86_400),
    };
    if future {
        format!("in {s}")
    } else {
        format!("{s} ago")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_765_185_303_123; // 2025-12-08T09:15:03.123Z

    #[test]
    fn durations() {
        assert_eq!(parse_duration("15m"), Some(Duration::from_secs(900)));
        assert_eq!(parse_duration("1h30m"), Some(Duration::from_secs(5400)));
        assert_eq!(parse_duration("500ms"), Some(Duration::from_millis(500)));
        assert_eq!(parse_duration("2d"), Some(Duration::from_secs(172_800)));
        assert_eq!(parse_duration("h"), None);
        assert_eq!(parse_duration("5x"), None);
        assert_eq!(parse_duration(""), None);
    }

    #[test]
    fn timestamps() {
        assert_eq!(parse_timestamp("now", NOW).unwrap(), NOW);
        assert_eq!(parse_timestamp("-1h", NOW).unwrap(), NOW - 3_600_000);
        assert_eq!(parse_timestamp("+30s", NOW).unwrap(), NOW + 30_000);
        assert_eq!(
            parse_timestamp("1700000000000", NOW).unwrap(),
            1_700_000_000_000
        );
        assert_eq!(
            parse_timestamp("2025-12-08T09:15:03.123Z", NOW).unwrap(),
            NOW
        );
        assert_eq!(
            parse_timestamp("2025-12-08T10:15:03.123+01:00", NOW).unwrap(),
            NOW
        );
        assert!(parse_timestamp("2025-12-08", NOW).is_ok());
        // audit P7: invalid input is an error, never "now".
        for bad in ["yesterday", "", "-1x", "2025-13-01"] {
            assert!(parse_timestamp(bad, NOW).is_err(), "{bad}");
        }
    }

    #[test]
    fn relative_times_that_overflow_are_errors_not_panics() {
        // F53: ~292 million years in ms fits i64, but not added to now.
        assert!(parse_timestamp("+106751991167d", NOW).is_err());
        assert!(parse_timestamp("-106751991167d", i64::MIN + 1).is_err());
        assert_eq!(parse_timestamp("+1ms", i64::MAX - 1).unwrap(), i64::MAX);
        assert!(parse_timestamp("+2ms", i64::MAX - 1).is_err());
        assert!(parse_timestamp("-2ms", i64::MIN + 1).is_err());
        // Summing many huge terms must not panic either.
        let huge = "18446744073709551615ms".repeat(1100);
        assert_eq!(parse_duration(&huge), None);
    }

    #[test]
    fn format_relative_survives_extreme_timestamps() {
        assert!(format_relative(i64::MIN, i64::MAX).ends_with("ago"));
        assert!(format_relative(i64::MAX, i64::MIN).starts_with("in "));
        assert!(format_relative(i64::MAX, 0).starts_with("in "));
    }

    #[test]
    fn formats() {
        assert_eq!(format_utc(NOW), "2025-12-08T09:15:03.123Z");
        let utc = TimeZone::UTC;
        assert_eq!(format_go(NOW, &utc), "2025-12-08T09:15:03.123Z");
        assert_eq!(format_go(NOW - 123 + 800, &utc), "2025-12-08T09:15:03.8Z");
        assert_eq!(format_go(NOW - 123, &utc), "2025-12-08T09:15:03Z");
        let cest = TimeZone::fixed(jiff::tz::offset(2));
        assert_eq!(
            format_go(1_751_626_426_841, &cest),
            "2025-07-04T12:53:46.841+02:00"
        );
        assert_eq!(format_relative(NOW - 5_000, NOW), "5s ago");
        assert_eq!(format_relative(NOW - 7_200_000, NOW), "2h ago");
        assert_eq!(format_relative(NOW + 60_000, NOW), "in 1m");
    }
}
