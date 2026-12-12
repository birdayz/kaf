//! JSON syntax highlighting for value previews and a foldable pretty tree for
//! the detail pane.

use std::collections::HashSet;
use std::ops::Range;

use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Tok {
    Key,
    Str,
    Num,
    Bool,
    Null,
    Punct,
}

/// Lexes (possibly truncated) JSON text into highlight spans. Never fails:
/// unknown bytes are left unstyled.
pub fn highlight(text: &str) -> Vec<(Range<usize>, Tok)> {
    let b = text.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        match c {
            b'"' => {
                let start = i;
                i += 1;
                while i < b.len() && b[i] != b'"' {
                    if b[i] == b'\\' {
                        i += 1;
                    }
                    i += 1;
                }
                i = (i + 1).min(b.len());
                let mut j = i;
                while j < b.len() && b[j] == b' ' {
                    j += 1;
                }
                let kind = if j < b.len() && b[j] == b':' {
                    Tok::Key
                } else {
                    Tok::Str
                };
                out.push((start..i, kind));
            }
            b'-' | b'0'..=b'9' => {
                let start = i;
                while i < b.len() && matches!(b[i], b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')
                {
                    i += 1;
                }
                out.push((start..i, Tok::Num));
            }
            b't' if b[i..].starts_with(b"true") => {
                out.push((i..i + 4, Tok::Bool));
                i += 4;
            }
            b'f' if b[i..].starts_with(b"false") => {
                out.push((i..i + 5, Tok::Bool));
                i += 5;
            }
            b'n' if b[i..].starts_with(b"null") => {
                out.push((i..i + 4, Tok::Null));
                i += 4;
            }
            b'{' | b'}' | b'[' | b']' | b':' | b',' => {
                out.push((i..i + 1, Tok::Punct));
                i += 1;
            }
            _ => i += 1,
        }
    }
    // Truncated text may end inside a multi-byte char; ranges must be char boundaries.
    for (r, _) in &mut out {
        while r.end > r.start && !text.is_char_boundary(r.end) {
            r.end -= 1;
        }
    }
    out
}

/// One rendered line of the pretty tree.
#[derive(Clone, Debug)]
pub struct Line {
    pub depth: usize,
    pub text: String,
    pub spans: Vec<(Range<usize>, Tok)>,
    /// Container that starts on this line: (node id, folded).
    pub fold: Option<(u32, bool)>,
    /// Muted suffix for folded containers ("3 keys").
    pub summary: Option<String>,
}

struct Builder<'a> {
    folded: &'a HashSet<u32>,
    next_id: u32,
    lines: Vec<Line>,
}

impl Builder<'_> {
    fn push(&mut self, depth: usize, key: Option<&str>) -> Line {
        let mut line = Line {
            depth,
            text: String::new(),
            spans: Vec::new(),
            fold: None,
            summary: None,
        };
        if let Some(k) = key {
            let quoted = serde_json::to_string(k).unwrap_or_default();
            line.spans.push((0..quoted.len(), Tok::Key));
            line.text.push_str(&quoted);
            line.spans
                .push((line.text.len()..line.text.len() + 1, Tok::Punct));
            line.text.push_str(": ");
        }
        line
    }

    fn tok(line: &mut Line, s: &str, t: Tok) {
        let start = line.text.len();
        line.text.push_str(s);
        line.spans.push((start..line.text.len(), t));
    }

    fn value(&mut self, v: &Value, key: Option<&str>, depth: usize, comma: bool) {
        let mut line = self.push(depth, key);
        match v {
            Value::Object(_) | Value::Array(_) => {
                let (open, close, n, unit) = match v {
                    Value::Object(m) => ("{", "}", m.len(), "key"),
                    Value::Array(a) => ("[", "]", a.len(), "item"),
                    _ => unreachable!(),
                };
                if n == 0 {
                    Self::tok(&mut line, &format!("{open}{close}"), Tok::Punct);
                    if comma {
                        Self::tok(&mut line, ",", Tok::Punct);
                    }
                    self.lines.push(line);
                    return;
                }
                // Only non-empty containers take an id, matching `count_containers`
                // and `default_folds`; empty ones are never foldable.
                let id = self.next_id;
                self.next_id += 1;
                let folded = self.folded.contains(&id);
                line.fold = Some((id, folded));
                if folded {
                    Self::tok(&mut line, &format!("{open} … {close}"), Tok::Punct);
                    if comma {
                        Self::tok(&mut line, ",", Tok::Punct);
                    }
                    line.summary = Some(format!("{n} {unit}{}", if n == 1 { "" } else { "s" }));
                    self.lines.push(line);
                    // Keep ids stable whether or not children are visible.
                    self.next_id += count_containers(v) - 1;
                    return;
                }
                Self::tok(&mut line, open, Tok::Punct);
                self.lines.push(line);
                match v {
                    Value::Object(m) => {
                        for (i, (k, child)) in m.iter().enumerate() {
                            self.value(child, Some(k), depth + 1, i + 1 < n);
                        }
                    }
                    Value::Array(a) => {
                        for (i, child) in a.iter().enumerate() {
                            self.value(child, None, depth + 1, i + 1 < n);
                        }
                    }
                    _ => {}
                }
                let mut end = self.push(depth, None);
                Self::tok(&mut end, close, Tok::Punct);
                if comma {
                    Self::tok(&mut end, ",", Tok::Punct);
                }
                self.lines.push(end);
            }
            scalar => {
                let (s, t) = match scalar {
                    Value::String(_) => (scalar.to_string(), Tok::Str),
                    Value::Number(_) => (scalar.to_string(), Tok::Num),
                    Value::Bool(_) => (scalar.to_string(), Tok::Bool),
                    _ => ("null".to_string(), Tok::Null),
                };
                Self::tok(&mut line, &s, t);
                if comma {
                    Self::tok(&mut line, ",", Tok::Punct);
                }
                self.lines.push(line);
            }
        }
    }
}

/// Number of containers (objects/arrays, non-empty) in `v`, including itself.
pub fn count_containers(v: &Value) -> u32 {
    match v {
        Value::Object(m) if !m.is_empty() => 1 + m.values().map(count_containers).sum::<u32>(),
        Value::Array(a) if !a.is_empty() => 1 + a.iter().map(count_containers).sum::<u32>(),
        _ => 0,
    }
}

pub fn tree(v: &Value, folded: &HashSet<u32>) -> Vec<Line> {
    let mut b = Builder {
        folded,
        next_id: 0,
        lines: Vec::new(),
    };
    b.value(v, None, 0, false);
    b.lines
}

/// Default folding: containers nested deeper than `depth`.
pub fn default_folds(v: &Value, depth: usize) -> HashSet<u32> {
    fn walk(v: &Value, d: usize, max: usize, id: &mut u32, out: &mut HashSet<u32>) {
        let children: Vec<&Value> = match v {
            Value::Object(m) if !m.is_empty() => m.values().collect(),
            Value::Array(a) if !a.is_empty() => a.iter().collect(),
            _ => return,
        };
        if d >= max {
            out.insert(*id);
        }
        *id += 1;
        for c in children {
            walk(c, d + 1, max, id, out);
        }
    }
    let mut out = HashSet::new();
    walk(v, 0, depth, &mut 0, &mut out);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn highlights_keys_and_values() {
        let s = r#"{"a": 1, "b": "x", "c": true, "d": null}"#;
        let h = highlight(s);
        let kinds: Vec<Tok> = h
            .iter()
            .filter(|(_, t)| *t != Tok::Punct)
            .map(|(_, t)| *t)
            .collect();
        assert_eq!(
            kinds,
            [
                Tok::Key,
                Tok::Num,
                Tok::Key,
                Tok::Str,
                Tok::Key,
                Tok::Bool,
                Tok::Key,
                Tok::Null
            ]
        );
    }

    #[test]
    fn folding_keeps_ids_stable() {
        let v: Value = serde_json::from_str(r#"{"a": {"b": [1, 2]}, "c": {"d": 1}}"#).unwrap();
        let open = tree(&v, &HashSet::new());
        let ids: Vec<u32> = open.iter().filter_map(|l| l.fold.map(|f| f.0)).collect();
        assert_eq!(ids, [0, 1, 2, 3]);
        let folded = tree(&v, &HashSet::from([1]));
        let ids: Vec<u32> = folded.iter().filter_map(|l| l.fold.map(|f| f.0)).collect();
        assert_eq!(ids, [0, 1, 3]);
        assert_eq!(folded[1].summary.as_deref(), Some("1 key"));
    }

    fn fold_ids(lines: &[Line]) -> Vec<(u32, bool)> {
        lines.iter().filter_map(|l| l.fold).collect()
    }

    #[test]
    fn empty_containers_take_no_id() {
        let v: Value = serde_json::from_str(r#"{"a": [], "b": {"x": {"y": 1}}, "e": {}}"#).unwrap();
        assert_eq!(count_containers(&v), 3);
        let open = tree(&v, &HashSet::new());
        assert_eq!(
            fold_ids(&open),
            [(0, false), (1, false), (2, false)],
            "root, b, x"
        );
        // Depth 2 folds "x" (the third container), not "b".
        let folds = default_folds(&v, 2);
        assert_eq!(folds, HashSet::from([2]));
        let t = tree(&v, &folds);
        assert_eq!(fold_ids(&t), [(0, false), (1, false), (2, true)]);
    }

    #[test]
    fn folding_a_subtree_with_empties_keeps_later_ids() {
        let v: Value =
            serde_json::from_str(r#"{"a": {"e": [], "f": {"g": 1}, "h": {}}, "c": {"d": 1}}"#)
                .unwrap();
        let open = tree(&v, &HashSet::new());
        assert_eq!(
            fold_ids(&open),
            [(0, false), (1, false), (2, false), (3, false)]
        );
        // Folding "a" must not renumber "c".
        let t = tree(&v, &HashSet::from([1]));
        assert_eq!(fold_ids(&t), [(0, false), (1, true), (3, false)]);
    }
}
