//! Calendar helpers for logical types (no time zone database needed: everything
//! is UTC or zone-less, as Avro defines it).

/// Days since 1970-01-01 for a proleptic Gregorian date (H. Hinnant's algorithm).
pub(crate) fn days_from_civil(y: i64, m: u32, d: u32) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = i64::from(m);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + i64::from(d) - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// (year, month, day) for days since 1970-01-01.
pub(crate) fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

pub(crate) fn format_date(days: i64) -> String {
    let (y, m, d) = civil_from_days(days);
    format!("{y:04}-{m:02}-{d:02}")
}

pub(crate) fn parse_date(s: &str) -> Option<i64> {
    let (y, rest) = split_year(s)?;
    let b = rest.as_bytes();
    if b.len() != 6 || b[0] != b'-' || b[3] != b'-' {
        return None;
    }
    let m: u32 = rest.get(1..3)?.parse().ok()?;
    let d: u32 = rest.get(4..6)?.parse().ok()?;
    valid_ymd(y, m, d).then(|| days_from_civil(y, m, d))
}

/// Units per second for millis/micros/nanos.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Unit {
    Millis,
    Micros,
    Nanos,
}

impl Unit {
    fn per_second(self) -> i64 {
        match self {
            Unit::Millis => 1_000,
            Unit::Micros => 1_000_000,
            Unit::Nanos => 1_000_000_000,
        }
    }
    fn digits(self) -> usize {
        match self {
            Unit::Millis => 3,
            Unit::Micros => 6,
            Unit::Nanos => 9,
        }
    }
}

/// RFC 3339 timestamp; `utc` appends `Z` (Avro local timestamps have no zone).
pub(crate) fn format_timestamp(v: i64, unit: Unit, utc: bool) -> String {
    let per = unit.per_second();
    let secs = v.div_euclid(per);
    let frac = v.rem_euclid(per);
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400);
    format!(
        "{}T{:02}:{:02}:{:02}.{:0w$}{}",
        format_date(days),
        sod / 3600,
        sod % 3600 / 60,
        sod % 60,
        frac,
        if utc { "Z" } else { "" },
        w = unit.digits()
    )
}

/// Parses `YYYY-MM-DDTHH:MM:SS[.frac][Z|±HH:MM]` into units since the epoch.
/// A missing zone is read as UTC.
pub(crate) fn parse_timestamp(s: &str, unit: Unit) -> Option<i64> {
    let t = s.find(['T', 't', ' '])?;
    let days = parse_date(&s[..t])?;
    let rest = &s[t + 1..];
    let (time, offset_secs) = if let Some(r) = rest.strip_suffix(['Z', 'z']) {
        (r, 0)
    } else if let Some(p) = rest.rfind(['+', '-']).filter(|&p| p >= 8) {
        let (time, off) = rest.split_at(p);
        let sign = if off.starts_with('-') { -1 } else { 1 };
        let (h, m) = off[1..].split_once(':')?;
        let (h, m): (i64, i64) = (h.parse().ok()?, m.parse().ok()?);
        (time, sign * (h * 3600 + m * 60))
    } else {
        (rest, 0)
    };
    let in_day = parse_time(time, unit)?;
    let per = unit.per_second();
    (days.checked_mul(86_400)?.checked_sub(offset_secs)?)
        .checked_mul(per)?
        .checked_add(in_day)
}

/// `HH:MM:SS.fff` for a time of day.
pub(crate) fn format_time(v: i64, unit: Unit) -> String {
    let per = unit.per_second();
    let secs = v.div_euclid(per);
    format!(
        "{:02}:{:02}:{:02}.{:0w$}",
        secs / 3600,
        secs % 3600 / 60,
        secs % 60,
        v.rem_euclid(per),
        w = unit.digits()
    )
}

/// Parses `HH:MM[:SS[.frac]]` into units since midnight.
pub(crate) fn parse_time(s: &str, unit: Unit) -> Option<i64> {
    let mut parts = s.splitn(3, ':');
    let h: i64 = parts.next()?.parse().ok()?;
    let m: i64 = parts.next()?.parse().ok()?;
    let (sec, frac) = match parts.next() {
        Some(sf) => match sf.split_once('.') {
            Some((s, f)) => (s.parse::<i64>().ok()?, f),
            None => (sf.parse::<i64>().ok()?, ""),
        },
        None => (0, ""),
    };
    if !(0..24).contains(&h) || !(0..60).contains(&m) || !(0..61).contains(&sec) {
        return None;
    }
    if frac.len() > unit.digits() || !frac.chars().all(|c| c.is_ascii_digit()) {
        return None;
    }
    let frac_units: i64 = if frac.is_empty() {
        0
    } else {
        format!("{frac:0<w$}", w = unit.digits()).parse().ok()?
    };
    Some((h * 3600 + m * 60 + sec) * unit.per_second() + frac_units)
}

fn split_year(s: &str) -> Option<(i64, &str)> {
    // Years may be negative or longer than 4 digits; the month follows the last '-'
    // before the "MM-DD" tail.
    if s.len() < 10 || !s.is_ascii() {
        return None;
    }
    let (y, rest) = s.split_at(s.len() - 6);
    Some((y.parse().ok()?, rest))
}

fn valid_ymd(y: i64, m: u32, d: u32) -> bool {
    if !(1..=12).contains(&m) || d == 0 {
        return false;
    }
    let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    let days = [
        31,
        if leap { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    d <= days[(m - 1) as usize]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dates_round_trip() {
        for d in [-800_000, -1, 0, 1, 19_000, 20_000, 2_932_896] {
            assert_eq!(parse_date(&format_date(d)), Some(d), "{d}");
        }
        assert_eq!(format_date(0), "1970-01-01");
        assert_eq!(format_date(19_723), "2024-01-01");
        assert_eq!(parse_date("2024-02-29"), Some(19_782));
        assert_eq!(parse_date("2023-02-29"), None);
        assert_eq!(parse_date("2024-1-1"), None);
        // audit F16: a multi-byte char at the split point must not panic.
        assert_eq!(parse_date("1234€56789"), None);
    }

    #[test]
    fn timestamps() {
        assert_eq!(
            format_timestamp(0, Unit::Millis, true),
            "1970-01-01T00:00:00.000Z"
        );
        assert_eq!(
            format_timestamp(1_704_067_200_123, Unit::Millis, true),
            "2024-01-01T00:00:00.123Z"
        );
        assert_eq!(
            format_timestamp(-1, Unit::Millis, false),
            "1969-12-31T23:59:59.999"
        );
        for (v, unit) in [
            (1_704_067_200_123i64, Unit::Millis),
            (-5, Unit::Micros),
            (1_704_067_200_123_456_789, Unit::Nanos),
        ] {
            assert_eq!(
                parse_timestamp(&format_timestamp(v, unit, true), unit),
                Some(v)
            );
        }
        assert_eq!(
            parse_timestamp("2024-01-01T01:00:00+01:00", Unit::Millis),
            Some(1_704_067_200_000)
        );
        assert_eq!(
            parse_timestamp("2024-01-01T00:00:00.5Z", Unit::Millis),
            Some(1_704_067_200_500)
        );
        assert_eq!(parse_timestamp("nope", Unit::Millis), None);
    }

    #[test]
    fn times() {
        assert_eq!(format_time(3_723_004, Unit::Millis), "01:02:03.004");
        assert_eq!(parse_time("01:02:03.004", Unit::Millis), Some(3_723_004));
        assert_eq!(parse_time("01:02", Unit::Micros), Some(3_720_000_000));
        assert_eq!(parse_time("25:00", Unit::Millis), None);
        assert_eq!(parse_time("01:02:03.0001", Unit::Millis), None);
    }
}
