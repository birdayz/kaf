//! Human formatting: units, relative times, sparklines and bars
//! (RFC 0003 "Typography": human units with exact values on select).

use std::time::Duration;

use unicode_width::{UnicodeWidthChar, UnicodeWidthStr};

/// Compact count: `840`, `9.1k`, `402k`, `1.2M`, `88.0M`, `3.4B`.
pub fn count(n: u64) -> String {
    scaled(n as f64, 1000.0, &["", "k", "M", "B", "T"], "")
}

/// Compact rate (per second), same rules as [`count`].
pub fn rate(r: f64) -> String {
    if r > 0.0 && r < 1.0 {
        return format!("{r:.1}");
    }
    scaled(r.max(0.0), 1000.0, &["", "k", "M", "B", "T"], "")
}

/// Binary size: `512 B`, `3.4 GiB`, `800 MiB`.
pub fn bytes(n: u64) -> String {
    scaled(
        n as f64,
        1024.0,
        &["B", "KiB", "MiB", "GiB", "TiB", "PiB"],
        " ",
    )
}

fn scaled(mut v: f64, base: f64, units: &[&str], sep: &str) -> String {
    let mut i = 0;
    while v >= base && i + 1 < units.len() {
        v /= base;
        i += 1;
    }
    if i == 0 {
        return format!("{v:.0}{sep}{}", units[0]);
    }
    // Round first so 999.96k becomes 1.0M rather than "1000k".
    if (v * 10.0).round() / 10.0 >= base && i + 1 < units.len() {
        v /= base;
        i += 1;
    }
    if v < 100.0 {
        format!("{v:.1}{sep}{}", units[i])
    } else {
        format!("{v:.0}{sep}{}", units[i])
    }
}

/// Exact number with digit grouping: `1,204,332` (RFC 0009).
pub fn grouped(n: i64) -> String {
    let digits = n.unsigned_abs().to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3 + 1);
    if n < 0 {
        out.push('-');
    }
    for (i, c) in digits.chars().enumerate() {
        if i > 0 && (digits.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// `now`, `12s ago`, `3m ago`, `5h ago`, `2d ago`.
pub fn ago(d: Duration) -> String {
    let s = d.as_secs();
    match s {
        0..=1 => "now".into(),
        2..=59 => format!("{s}s ago"),
        60..=3599 => format!("{}m ago", s / 60),
        3600..=86_399 => format!("{}h ago", s / 3600),
        _ => format!("{}d ago", s / 86_400),
    }
}

/// Short latency: `<1 ms`, `12 ms`, `1.2 s`.
pub fn latency(d: Duration) -> String {
    let ms = d.as_millis();
    match ms {
        0 => "<1 ms".into(),
        1..=999 => format!("{ms} ms"),
        _ => format!("{:.1} s", d.as_secs_f64()),
    }
}

/// Seven levels: the tallest is `▇`, not `█`, so a full-height value leaves a
/// gap to the row below instead of merging with it (checked in foot).
const SPARK: [char; 7] = ['▁', '▂', '▃', '▄', '▅', '▆', '▇'];

/// The last `width` values as block characters, scaled to the window's
/// range so the trend is visible (btop-style): zero is always `▁`, the
/// window's minimum `▂`, its maximum `▇`, a steady non-zero series `▄`.
/// Left-padded with spaces when there are fewer values than `width`.
pub fn sparkline(values: &[f64], width: usize) -> String {
    let tail = &values[values.len().saturating_sub(width)..];
    let finite = || tail.iter().copied().filter(|v| v.is_finite() && *v > 0.0);
    let hi = finite().fold(0.0_f64, f64::max);
    let lo = finite().fold(f64::INFINITY, f64::min);
    let mut out = " ".repeat(width - tail.len());
    for &v in tail {
        let level = if hi <= 0.0 || !v.is_finite() || v <= 0.0 {
            0
        } else if hi - lo <= hi * 1e-9 {
            3
        } else {
            1 + ((v - lo) / (hi - lo) * 5.0).round().clamp(0.0, 5.0) as usize
        };
        out.push(SPARK[level]);
    }
    out
}

/// A horizontal bar of `width` cells with eighth-block resolution.
pub fn bar(fraction: f64, width: usize) -> String {
    const PARTS: [char; 8] = [' ', '▏', '▎', '▍', '▌', '▋', '▊', '▉'];
    let f = if fraction.is_finite() {
        fraction.clamp(0.0, 1.0)
    } else {
        0.0
    };
    let eighths = (f * (width * 8) as f64).round() as usize;
    let full = eighths / 8;
    let mut out = "█".repeat(full);
    if full < width {
        out.push(PARTS[eighths % 8]);
        out.push_str(&" ".repeat(width - full - 1));
    }
    out
}

/// Truncates to `width` display cells, ending with `…` when cut.
pub fn truncate(s: &str, width: usize) -> String {
    if s.width() <= width {
        return s.to_string();
    }
    if width == 0 {
        return String::new();
    }
    let mut out = String::new();
    let mut w = 0;
    for c in s.chars() {
        let cw = c.width().unwrap_or(0);
        if w + cw > width - 1 {
            break;
        }
        out.push(c);
        w += cw;
    }
    out.push('…');
    out
}

/// UTC wall clock from epoch milliseconds: `2026-12-08 09:15:03.123`.
pub fn utc(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let millis = ms.rem_euclid(1000);
    let days = secs.div_euclid(86_400);
    let tod = secs.rem_euclid(86_400);
    // Civil from days (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}.{millis:03}",
        tod / 3600,
        tod % 3600 / 60,
        tod % 60
    )
}

/// `1 broker`, `3 brokers`.
pub fn plural(n: usize, one: &str, many: &str) -> String {
    format!("{n} {}", if n == 1 { one } else { many })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_match_the_rfc_mock() {
        assert_eq!(count(0), "0");
        assert_eq!(count(840), "840");
        assert_eq!(count(9_100), "9.1k");
        assert_eq!(count(402_000), "402k");
        assert_eq!(count(1_204_332), "1.2M");
        assert_eq!(count(88_000_000), "88.0M");
        assert_eq!(count(999_960), "1.0M");
        assert_eq!(count(u64::MAX), "18446744T");
    }

    #[test]
    fn sizes() {
        assert_eq!(bytes(512), "512 B");
        assert_eq!(bytes(800 * 1024 * 1024), "800 MiB");
        assert_eq!(bytes(3_650_722_201), "3.4 GiB");
        assert_eq!(bytes(2 * 1024 * 1024 * 1024 - 1), "2.0 GiB");
        assert_eq!(bytes(1024 * 1024 - 1), "1.0 MiB");
    }

    #[test]
    fn rates() {
        assert_eq!(rate(0.0), "0");
        assert_eq!(rate(0.26), "0.3");
        assert_eq!(rate(840.4), "840");
        assert_eq!(rate(9_100.0), "9.1k");
    }

    #[test]
    fn grouping() {
        assert_eq!(grouped(0), "0");
        assert_eq!(grouped(999), "999");
        assert_eq!(grouped(1000), "1,000");
        assert_eq!(grouped(1_204_332), "1,204,332");
        assert_eq!(grouped(-9_120), "-9,120");
        assert_eq!(grouped(i64::MIN), "-9,223,372,036,854,775,808");
    }

    #[test]
    fn relative_times() {
        assert_eq!(ago(Duration::from_millis(500)), "now");
        assert_eq!(ago(Duration::from_secs(42)), "42s ago");
        assert_eq!(ago(Duration::from_secs(150)), "2m ago");
        assert_eq!(ago(Duration::from_secs(7300)), "2h ago");
        assert_eq!(ago(Duration::from_secs(200_000)), "2d ago");
        assert_eq!(latency(Duration::from_micros(300)), "<1 ms");
        assert_eq!(latency(Duration::from_millis(12)), "12 ms");
        assert_eq!(latency(Duration::from_millis(1234)), "1.2 s");
    }

    #[test]
    fn sparklines() {
        assert_eq!(sparkline(&[0.0, 1.0, 2.0, 4.0, 8.0], 5), "▁▂▃▄▇");
        assert_eq!(sparkline(&[1.0, 1.0], 4), "  ▄▄", "steady");
        assert_eq!(sparkline(&[0.0, 0.0], 2), "▁▁");
        assert_eq!(
            sparkline(&[5.0, 1.0, 2.0], 2),
            "▂▇",
            "only the window is scaled"
        );
        assert_eq!(sparkline(&[100.0, 110.0, 90.0], 3), "▅▇▂");
        assert_eq!(sparkline(&[f64::NAN, 1.0], 2), "▁▄");
    }

    #[test]
    fn bars() {
        assert_eq!(bar(0.0, 4), "    ");
        assert_eq!(bar(1.0, 4), "████");
        assert_eq!(bar(0.5, 4), "██  ");
        assert_eq!(bar(0.53, 4), "██▏ ");
        assert_eq!(bar(2.0, 3), "███");
        assert_eq!(bar(f64::NAN, 2), "  ");
        for f in [0.1, 0.33, 0.99] {
            assert_eq!(bar(f, 7).chars().count(), 7);
        }
    }

    #[test]
    fn utc_times() {
        assert_eq!(utc(0), "1970-01-01 00:00:00.000");
        assert_eq!(
            utc(1_796_716_800_000 + 3_723_456),
            "2026-12-08 09:02:03.456"
        );
        assert_eq!(utc(951_782_400_000), "2000-02-29 00:00:00.000");
        assert_eq!(utc(-1), "1969-12-31 23:59:59.999");
    }

    #[test]
    fn truncation() {
        assert_eq!(truncate("orders", 10), "orders");
        assert_eq!(truncate("orders.v2", 6), "order…");
        assert_eq!(truncate("注文トピック", 5), "注文…");
        assert_eq!(truncate("x", 0), "");
    }
}
