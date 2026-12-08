//! OSC 8 hyperlinks and cloud console URLs (RFC 0003 "Rendering").
//!
//! Views record link regions while rendering; [`apply`] then wraps the cells
//! of each region in OSC 8 sequences. ratatui measures a cell by its symbol,
//! so the wrapped cells carry a forced width of 1.

use std::num::NonZeroU16;

use ratatui::buffer::{Buffer, CellDiffOption};
use ratatui::layout::Rect;
use unicode_width::UnicodeWidthStr;

/// Wraps every single-width cell of each region in a hyperlink to its URL.
pub fn apply(buf: &mut Buffer, links: &[(Rect, String)]) {
    let area = buf.area;
    for (rect, url) in links {
        // Only plain URLs: nothing that could end the sequence early.
        if url.chars().any(|c| c.is_control()) {
            continue;
        }
        for y in rect.top()..rect.bottom().min(area.bottom()) {
            for x in rect.left()..rect.right().min(area.right()) {
                let cell = &mut buf[(x, y)];
                let sym = cell.symbol().to_string();
                if sym.is_empty() || sym.width() != 1 {
                    continue;
                }
                cell.set_symbol(&format!("\x1b]8;;{url}\x1b\\{sym}\x1b]8;;\x1b\\"));
                cell.set_diff_option(CellDiffOption::ForcedWidth(NonZeroU16::MIN));
            }
        }
    }
}

/// Where this cluster is managed, when it can be derived from the provider
/// and bootstrap address. Provider-level: deep links need account IDs kaf
/// does not know.
pub fn console_url(provider: Option<&str>, brokers: &[String]) -> Option<String> {
    let first = brokers.first()?.to_ascii_lowercase();
    let host = first.rsplit_once(':').map_or(first.as_str(), |(h, _)| h);
    match provider? {
        "confluent" => Some("https://confluent.cloud/".into()),
        "redpanda" if host.ends_with("redpanda.com") => Some("https://cloud.redpanda.com/".into()),
        "msk" => {
            // b-1.name.abc123.c3.kafka.eu-west-1.amazonaws.com
            let region = host
                .strip_suffix(".amazonaws.com")?
                .rsplit('.')
                .next()?
                .to_string();
            let ok = region.contains('-')
                && region
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-');
            ok.then(|| {
                format!(
                    "https://{region}.console.aws.amazon.com/msk/home?region={region}#/clusters"
                )
            })
        }
        "eventhubs" => {
            Some("https://portal.azure.com/#browse/Microsoft.EventHub%2Fnamespaces".into())
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use ratatui::style::Style;

    use super::*;

    #[test]
    fn links_wrap_cells_with_forced_width() {
        let mut buf = Buffer::empty(Rect::new(0, 0, 10, 1));
        buf.set_string(0, 0, "abc  日", Style::new());
        apply(
            &mut buf,
            &[(Rect::new(1, 0, 6, 1), "https://x.test/a".into())],
        );
        assert_eq!(buf[(0, 0)].symbol(), "a");
        assert_eq!(
            buf[(1, 0)].symbol(),
            "\x1b]8;;https://x.test/a\x1b\\b\x1b]8;;\x1b\\"
        );
        assert_eq!(
            buf[(2, 0)].diff_option,
            CellDiffOption::ForcedWidth(NonZeroU16::MIN)
        );
        assert_eq!(buf[(5, 0)].symbol(), "日", "wide characters are left alone");
        assert!(
            buf[(4, 0)].symbol().contains("]8;;"),
            "blanks inside the region link too"
        );
    }

    #[test]
    fn console_urls_are_derived_not_invented() {
        let b = |s: &str| vec![s.to_string()];
        assert_eq!(
            console_url(Some("confluent"), &b("pkc-1.eu.aws.confluent.cloud:9092")).as_deref(),
            Some("https://confluent.cloud/")
        );
        assert_eq!(
            console_url(
                Some("msk"),
                &b("b-1.x.abc.c3.kafka.eu-west-1.amazonaws.com:9098")
            )
            .as_deref(),
            Some("https://eu-west-1.console.aws.amazon.com/msk/home?region=eu-west-1#/clusters")
        );
        assert_eq!(
            console_url(
                Some("redpanda"),
                &b("seed-1.x.fmc.prd.cloud.redpanda.com:9092")
            )
            .as_deref(),
            Some("https://cloud.redpanda.com/")
        );
        assert_eq!(
            console_url(Some("redpanda"), &b("localhost:19092")),
            None,
            "self-hosted redpanda has no cloud console"
        );
        assert_eq!(console_url(Some("local"), &b("localhost:9092")), None);
        assert_eq!(console_url(None, &b("x:1")), None);
    }
}
