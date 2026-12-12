//! Human-readable units shared by every front end (RFC 0009), so the CLI, TUI
//! and MCP render the same size identically (review F9).

const BINARY: [&str; 7] = ["B", "KiB", "MiB", "GiB", "TiB", "PiB", "EiB"];

/// Binary size: `512 B`, `1.5 KiB`, `3.4 GiB`, `800 MiB`.
///
/// One decimal below 100 of a unit, none from 100 up. Rounds before choosing the
/// unit, so 1023.96 KiB is `1.0 MiB`, never `1024.0 KiB`.
pub fn binary_size(n: u64) -> String {
    scaled(n as f64, 1024.0, &BINARY, " ")
}

/// [`binary_size`] for signed counters (Kafka sizes are `i64`); negatives keep a `-`.
pub fn binary_size_signed(n: i64) -> String {
    let s = binary_size(n.unsigned_abs());
    if n < 0 { format!("-{s}") } else { s }
}

/// Scale `v` by `base` through `units` (shared with the TUI's decimal counts).
pub fn scaled(mut v: f64, base: f64, units: &[&str], sep: &str) -> String {
    if units.is_empty() {
        return format!("{v:.0}");
    }
    let mut i = 0;
    while v >= base && i + 1 < units.len() {
        v /= base;
        i += 1;
    }
    if i == 0 {
        return format!("{v:.0}{sep}{}", units[0]);
    }
    // Round first so 999.96k becomes 1.0M rather than "1000k".
    if v.round() >= base && i + 1 < units.len() {
        v /= base;
        i += 1;
    }
    if v < 100.0 {
        format!("{v:.1}{sep}{}", units[i])
    } else {
        format!("{v:.0}{sep}{}", units[i])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_sizes() {
        assert_eq!(binary_size(0), "0 B");
        assert_eq!(binary_size(512), "512 B");
        assert_eq!(binary_size(1023), "1023 B");
        assert_eq!(binary_size(1536), "1.5 KiB");
        assert_eq!(binary_size(800 * 1024 * 1024), "800 MiB");
        assert_eq!(binary_size(3_650_722_201), "3.4 GiB");
        assert_eq!(binary_size(u64::MAX), "16.0 EiB");
    }

    #[test]
    fn rounds_at_unit_boundaries() {
        // Review F9: used to print "1024.0 KiB" in the CLI.
        assert_eq!(binary_size(1024 * 1024 - 1), "1.0 MiB");
        assert_eq!(binary_size(1024 * 1024 - 100), "1.0 MiB");
        assert_eq!(binary_size(2 * 1024 * 1024 * 1024 - 1), "2.0 GiB");
    }

    #[test]
    fn signed_sizes() {
        assert_eq!(binary_size_signed(-1), "-1 B");
        assert_eq!(binary_size_signed(-1536), "-1.5 KiB");
        assert_eq!(binary_size_signed(i64::MIN), "-8.0 EiB");
        assert_eq!(binary_size_signed(1536), binary_size(1536));
    }
}
