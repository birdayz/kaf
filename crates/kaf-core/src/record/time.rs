//! Timestamps and start offsets as users type them (audit C11, P7).

use std::time::Duration;

use jiff::Timestamp;
use jiff::civil::{Date, DateTime};
use jiff::tz::TimeZone;

use super::{RecordError, StartOffset};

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
        total += Duration::from_millis(n.checked_mul(ms_per)?);
    }
    Some(total)
}

/// Parses a point in time: RFC 3339 (`2026-12-08T09:15:03Z`), a local date or
/// date-time without offset (`2026-12-08`, `2026-12-08T09:15`), epoch
/// milliseconds (`1765185303123`), `now`, or a time relative to now
/// (`-1h`, `-15m`, `+30s`). Returns milliseconds since the epoch.
pub fn parse_timestamp(s: &str, now_ms: i64) -> Result<i64, RecordError> {
    let input = s.trim();
    let err = |hint: &str| RecordError::Timestamp {
        input: s.to_string(),
        hint: hint.to_string(),
    };
    if input.eq_ignore_ascii_case("now") {
        return Ok(now_ms);
    }
    if let Some(rel) = input.strip_prefix('-').or_else(|| input.strip_prefix('+')) {
        if let Some(d) = parse_duration(rel) {
            let ms = i64::try_from(d.as_millis()).map_err(|_| err("duration too large"))?;
            return Ok(if input.starts_with('-') {
                now_ms - ms
            } else {
                now_ms + ms
            });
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

/// Parses `consume --offset`: `oldest`/`earliest`, `newest`/`latest`, an
/// offset (`42`), a timestamp (`2026-12-08T09:00:00Z`, `@1765185303123`
/// for epoch milliseconds) or a relative time (`-1h`).
///
/// kaf 0.2 passed integers straight to sarama, so `-1` and `-2` meant
/// newest and oldest; those keep working.
pub fn parse_start_offset(s: &str, now_ms: i64) -> Result<StartOffset, RecordError> {
    let input = s.trim();
    let err = |hint: String| RecordError::Offset {
        input: s.to_string(),
        hint,
    };
    match input.to_ascii_lowercase().as_str() {
        "oldest" | "earliest" | "beginning" | "start" | "-2" => return Ok(StartOffset::Earliest),
        "newest" | "latest" | "end" | "-1" => return Ok(StartOffset::Latest),
        _ => {}
    }
    if let Some(ms) = input.strip_prefix('@') {
        return ms
            .parse()
            .map(StartOffset::Timestamp)
            .map_err(|_| err("expected epoch milliseconds after @".into()));
    }
    if !input.is_empty() && input.bytes().all(|b| b.is_ascii_digit()) {
        return input
            .parse()
            .map(StartOffset::Offset)
            .map_err(|_| err("offset out of range".into()));
    }
    if let Some(n) = input.strip_prefix('-')
        && !n.is_empty()
        && n.bytes().all(|b| b.is_ascii_digit())
    {
        return Err(err(format!(
            "negative offsets are not supported; for the last {n} records of each partition use -n {n}"
        )));
    }
    match parse_timestamp(input, now_ms) {
        Ok(ms) => Ok(StartOffset::Timestamp(ms)),
        Err(_) => Err(err(
            "expected oldest, newest, an offset (42), a timestamp (2026-12-08T09:00:00Z, @1765185303123) or a relative time (-1h, -15m)".into(),
        )),
    }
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
    let diff = now_ms - ms;
    let (secs, future) = if diff >= 0 {
        (diff / 1000, false)
    } else {
        (-diff / 1000, true)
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
    fn start_offsets() {
        let p = |s| parse_start_offset(s, NOW).unwrap();
        assert_eq!(p("oldest"), StartOffset::Earliest);
        assert_eq!(p("earliest"), StartOffset::Earliest);
        assert_eq!(p("-2"), StartOffset::Earliest);
        assert_eq!(p("newest"), StartOffset::Latest);
        assert_eq!(p("-1"), StartOffset::Latest);
        assert_eq!(p("42"), StartOffset::Offset(42));
        assert_eq!(p("-1h"), StartOffset::Timestamp(NOW - 3_600_000));
        assert_eq!(
            p("@1700000000000"),
            StartOffset::Timestamp(1_700_000_000_000)
        );
        assert_eq!(p("2025-12-08T09:15:03.123Z"), StartOffset::Timestamp(NOW));
        let e = parse_start_offset("-5", NOW).unwrap_err().to_string();
        assert!(e.contains("-n 5"), "{e}");
        assert!(parse_start_offset("soon", NOW).is_err());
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
