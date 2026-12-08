//! Fuzzy matching for filters and the command palette (nucleo).

use nucleo_matcher::pattern::{CaseMatching, Normalization, Pattern};
use nucleo_matcher::{Config, Matcher, Utf32Str};

/// A match: index into the searched items, score, and the matched character
/// positions (for highlighting).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Match {
    pub index: usize,
    pub score: u32,
    pub positions: Vec<u32>,
}

pub struct Fuzzy {
    matcher: Matcher,
}

impl Default for Fuzzy {
    fn default() -> Self {
        Self {
            matcher: Matcher::new(Config::DEFAULT),
        }
    }
}

impl Fuzzy {
    /// Items matching `query`, best first (ties keep the input order). An
    /// empty query matches everything in order. Smart case: a query with
    /// uppercase letters is case-sensitive.
    pub fn filter<'a>(
        &mut self,
        query: &str,
        items: impl IntoIterator<Item = &'a str>,
    ) -> Vec<Match> {
        let query = query.trim();
        if query.is_empty() {
            return items
                .into_iter()
                .enumerate()
                .map(|(index, _)| Match {
                    index,
                    score: 0,
                    positions: Vec::new(),
                })
                .collect();
        }
        let pattern = Pattern::parse(query, CaseMatching::Smart, Normalization::Smart);
        let mut buf = Vec::new();
        let mut out: Vec<Match> = items
            .into_iter()
            .enumerate()
            .filter_map(|(index, item)| {
                let mut positions = Vec::new();
                let hay = Utf32Str::new(item, &mut buf);
                let score = pattern.indices(hay, &mut self.matcher, &mut positions)?;
                positions.sort_unstable();
                positions.dedup();
                Some(Match {
                    index,
                    score,
                    positions,
                })
            })
            .collect();
        out.sort_by(|a, b| b.score.cmp(&a.score).then(a.index.cmp(&b.index)));
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranks_and_highlights() {
        let items = ["payments", "orders", "orders.dlq", "audit.log"];
        let m = Fuzzy::default().filter("ord", items);
        let names: Vec<_> = m.iter().map(|m| items[m.index]).collect();
        assert_eq!(names, ["orders", "orders.dlq"]);
        assert_eq!(m[0].positions, vec![0, 1, 2]);
    }

    #[test]
    fn fuzzy_and_smart_case() {
        let items = ["audit.log", "Audit"];
        assert_eq!(Fuzzy::default().filter("adlg", items).len(), 1);
        assert_eq!(Fuzzy::default().filter("Aud", items).len(), 1);
        assert_eq!(Fuzzy::default().filter("aud", items).len(), 2);
    }

    #[test]
    fn empty_query_keeps_everything_in_order() {
        let m = Fuzzy::default().filter("  ", ["b", "a"]);
        assert_eq!(m.iter().map(|m| m.index).collect::<Vec<_>>(), [0, 1]);
    }
}
