//! Folding for pretty-printed JSON: which lines open a container, where it
//! closes, and the lines visible with some containers collapsed.

use std::collections::BTreeSet;

use ratatui::style::Style;
use ratatui::text::{Line, Span};

/// Pretty JSON lines plus fold structure.
#[derive(Clone, Debug)]
pub struct Foldable {
    lines: Vec<Line<'static>>,
    /// For each line that opens a container: the line that closes it.
    close: Vec<Option<usize>>,
}

/// A visible line: index into the full document and the line to draw.
pub struct Visible {
    pub index: usize,
    pub foldable: bool,
    pub folded: bool,
    pub line: Line<'static>,
}

fn text_of(l: &Line<'_>) -> String {
    l.spans.iter().map(|s| s.content.as_ref()).collect()
}

fn indent_of(s: &str) -> usize {
    s.len() - s.trim_start().len()
}

impl Foldable {
    pub fn new(lines: Vec<Line<'static>>) -> Self {
        let texts: Vec<String> = lines.iter().map(text_of).collect();
        let mut close = vec![None; lines.len()];
        // An opening line ends with { or [ (empty containers stay inline); it
        // closes at the next line with the same indent starting with } or ].
        let mut stack: Vec<usize> = Vec::new();
        for (i, t) in texts.iter().enumerate() {
            let trimmed = t.trim();
            if (trimmed.starts_with('}') || trimmed.starts_with(']'))
                && let Some(open) = stack.pop()
            {
                close[open] = Some(i);
            }
            if trimmed.ends_with('{') || trimmed.ends_with('[') {
                stack.push(i);
            }
            let _ = indent_of(t);
        }
        Self { lines, close }
    }

    pub fn len(&self) -> usize {
        self.lines.len()
    }

    pub fn is_empty(&self) -> bool {
        self.lines.is_empty()
    }

    pub fn is_foldable(&self, i: usize) -> bool {
        self.close.get(i).is_some_and(Option::is_some)
    }

    /// Every foldable line except the root, for "fold all".
    pub fn nested(&self) -> BTreeSet<usize> {
        (1..self.lines.len())
            .filter(|i| self.is_foldable(*i))
            .collect()
    }

    /// Every foldable line (including the root).
    pub fn all(&self) -> BTreeSet<usize> {
        (0..self.lines.len())
            .filter(|i| self.is_foldable(*i))
            .collect()
    }

    /// The lines to draw with `collapsed` containers folded to `{ … }`.
    pub fn visible(&self, collapsed: &BTreeSet<usize>, dim: Style) -> Vec<Visible> {
        let mut out = Vec::new();
        let mut i = 0;
        while i < self.lines.len() {
            let foldable = self.is_foldable(i);
            match (foldable, self.close[i]) {
                (true, Some(end)) if collapsed.contains(&i) => {
                    let mut line = self.lines[i].clone();
                    line.spans.push(Span::styled(" … ", dim));
                    // The closing bracket and trailing comma of the end line.
                    let tail = text_of(&self.lines[end]).trim().to_string();
                    let style = self.lines[end].spans.last().map_or(dim, |s| s.style);
                    line.spans.push(Span::styled(tail, style));
                    out.push(Visible {
                        index: i,
                        foldable,
                        folded: true,
                        line,
                    });
                    i = end + 1;
                }
                _ => {
                    out.push(Visible {
                        index: i,
                        foldable,
                        folded: false,
                        line: self.lines[i].clone(),
                    });
                    i += 1;
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn doc() -> Foldable {
        let src = [
            "{",
            "  \"a\": 1,",
            "  \"b\": {",
            "    \"c\": [",
            "      1",
            "    ],",
            "    \"d\": {}",
            "  },",
            "  \"e\": []",
            "}",
        ];
        Foldable::new(src.iter().map(|s| Line::raw(s.to_string())).collect())
    }

    fn texts(v: &[Visible]) -> Vec<String> {
        v.iter().map(|v| text_of(&v.line)).collect()
    }

    #[test]
    fn finds_containers_and_their_ends() {
        let d = doc();
        assert!(d.is_foldable(0) && d.is_foldable(2) && d.is_foldable(3));
        assert!(
            !d.is_foldable(1) && !d.is_foldable(6) && !d.is_foldable(8),
            "empty containers stay inline"
        );
        assert_eq!(d.close[3], Some(5));
        assert_eq!(d.close[2], Some(7));
        assert_eq!(d.close[0], Some(9));
        assert_eq!(d.nested(), BTreeSet::from([2, 3]));
    }

    #[test]
    fn folding_hides_the_body_and_keeps_the_closer() {
        let d = doc();
        let v = d.visible(&BTreeSet::from([2]), Style::new());
        assert_eq!(
            texts(&v),
            ["{", "  \"a\": 1,", "  \"b\": { … },", "  \"e\": []", "}"]
        );
        assert!(v[2].folded && v[2].foldable);
        let v = d.visible(&BTreeSet::from([0]), Style::new());
        assert_eq!(texts(&v), ["{ … }"]);
        let v = d.visible(&BTreeSet::from([3]), Style::new());
        assert_eq!(v.len(), 8);
        assert_eq!(text_of(&v[3].line), "    \"c\": [ … ],");
    }

    #[test]
    fn unfolded_is_the_whole_document() {
        let d = doc();
        assert_eq!(d.visible(&BTreeSet::new(), Style::new()).len(), 10);
        assert_eq!(d.all().len(), 3);
    }
}
