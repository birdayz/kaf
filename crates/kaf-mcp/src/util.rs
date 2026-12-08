//! Small helpers: glob filters, cursors, timestamps.

use std::time::{SystemTime, UNIX_EPOCH};

/// Name filter used by list tools. `*` and `?` are wildcards and the
/// pattern must match the whole name; without wildcards it is a
/// case-insensitive substring match (what agents usually mean by "filter").
pub fn matches_filter(filter: &str, name: &str) -> bool {
    if filter.contains(['*', '?']) {
        glob(filter.as_bytes(), name.as_bytes())
    } else {
        name.to_lowercase().contains(&filter.to_lowercase())
    }
}

fn glob(p: &[u8], s: &[u8]) -> bool {
    // Iterative wildcard matching with single-star backtracking: O(p*s).
    let (mut pi, mut si) = (0, 0);
    let mut star: Option<(usize, usize)> = None;
    while si < s.len() {
        match p.get(pi) {
            Some(b'*') => {
                star = Some((pi, si));
                pi += 1;
            }
            Some(&c) if c == b'?' || c == s[si] => {
                pi += 1;
                si += 1;
            }
            _ => match star {
                Some((sp, ss)) => {
                    pi = sp + 1;
                    si = ss + 1;
                    star = Some((sp, ss + 1));
                }
                None => return false,
            },
        }
    }
    p[pi..].iter().all(|&c| c == b'*')
}

/// One page of a name-sorted list. The cursor is the last name of the previous
/// page, so pages stay correct when items are added or removed in between.
pub struct Page<T> {
    pub items: Vec<T>,
    pub total: usize,
    pub next_cursor: Option<String>,
}

pub fn paginate<T>(
    sorted: Vec<T>,
    name: impl Fn(&T) -> &str,
    cursor: Option<&str>,
    limit: usize,
) -> Page<T> {
    let total = sorted.len();
    let mut items: Vec<T> = sorted
        .into_iter()
        .filter(|t| cursor.is_none_or(|c| name(t) > c))
        .collect();
    let next_cursor = if items.len() > limit {
        items.truncate(limit);
        items.last().map(|t| name(t).to_string())
    } else {
        None
    };
    Page {
        items,
        total,
        next_cursor,
    }
}

/// Clamps a requested limit to `1..=max`, with a default.
pub fn limit(requested: Option<u32>, default: u32, max: u32) -> usize {
    requested.unwrap_or(default).clamp(1, max) as usize
}

/// Current UTC time as RFC 3339 with milliseconds.
pub fn now_rfc3339() -> String {
    let d = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    rfc3339_from_millis(d.as_millis() as i64)
}

pub fn rfc3339_from_millis(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let millis = ms.rem_euclid(1000);
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400);
    let (y, m, d) = civil_from_days(days);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{millis:03}Z",
        sod / 3600,
        sod % 3600 / 60,
        sod % 60
    )
}

/// Howard Hinnant's days-to-civil algorithm.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let y = yoe + era * 400 + i64::from(m <= 2);
    (y, m, d)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters() {
        assert!(matches_filter("ord", "Orders"));
        assert!(!matches_filter("pay", "orders"));
        assert!(matches_filter("orders-*", "orders-eu"));
        assert!(!matches_filter("orders-*", "my-orders-eu"));
        assert!(matches_filter("*-dlq", "payments-dlq"));
        assert!(matches_filter("a?c", "abc"));
        assert!(!matches_filter("a?c", "abbc"));
        assert!(matches_filter("*a*b*", "xxaxxbxx"));
        assert!(matches_filter("*", ""));
    }

    #[test]
    fn pagination_by_name() {
        let names: Vec<String> = (0..5).map(|i| format!("t{i}")).collect();
        let p = paginate(names.clone(), |s| s, None, 2);
        assert_eq!(p.items, ["t0", "t1"]);
        assert_eq!(p.total, 5);
        assert_eq!(p.next_cursor.as_deref(), Some("t1"));
        let p = paginate(names.clone(), |s| s, Some("t1"), 2);
        assert_eq!(p.items, ["t2", "t3"]);
        let p = paginate(names, |s| s, Some("t3"), 2);
        assert_eq!(p.items, ["t4"]);
        assert_eq!(p.next_cursor, None);
    }

    #[test]
    fn limits() {
        assert_eq!(limit(None, 100, 1000), 100);
        assert_eq!(limit(Some(0), 100, 1000), 1);
        assert_eq!(limit(Some(5000), 100, 1000), 1000);
    }

    #[test]
    fn timestamps() {
        assert_eq!(rfc3339_from_millis(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(
            rfc3339_from_millis(1_795_000_000_123),
            "2026-11-18T11:06:40.123Z"
        );
        assert_eq!(
            rfc3339_from_millis(951_782_400_000),
            "2000-02-29T00:00:00.000Z"
        );
    }
}
