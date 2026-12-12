//! Small helpers: glob filters, cursors, timestamps.

/// Name filter used by list tools. `*` and `?` are wildcards and the
/// pattern must match the whole name; without wildcards it is a
/// case-insensitive substring match (what agents usually mean by "filter").
pub fn matches_filter(filter: &str, name: &str) -> bool {
    if kaf_core::topics::is_glob(filter) {
        kaf_core::topics::glob_match(filter, name)
    } else {
        name.to_lowercase().contains(&filter.to_lowercase())
    }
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
    kaf_core::time::format_utc(kaf_core::time::now_ms())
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
    fn times() {
        assert!(now_rfc3339().ends_with('Z'));
    }
}
