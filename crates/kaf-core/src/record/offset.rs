//! `consume --offset`.

use super::{RecordError, StartOffset};
use crate::time::parse_timestamp;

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

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_765_185_303_123; // 2025-12-08T09:15:03.123Z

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
}
