//! JSON syntax highlighting that keeps the original key order and number
//! text (no parse/re-serialize round trip).

use ratatui::style::Style;
use ratatui::text::{Line, Span};

use crate::theme::Styles;

#[derive(Debug, PartialEq)]
enum Tok<'a> {
    Open(char),
    Close(char),
    Colon,
    Comma,
    Str(&'a str),
    Num(&'a str),
    Lit(&'a str),
}

fn tokenize(src: &str) -> Option<Vec<Tok<'_>>> {
    let b = src.as_bytes();
    let mut i = 0;
    let mut out = Vec::new();
    let mut depth: Vec<u8> = Vec::new();
    while i < b.len() {
        match b[i] {
            b' ' | b'\n' | b'\r' | b'\t' => i += 1,
            c @ (b'{' | b'[') => {
                depth.push(c);
                out.push(Tok::Open(c as char));
                i += 1;
            }
            c @ (b'}' | b']') => {
                let open = depth.pop()?;
                if (open, c) != (b'{', b'}') && (open, c) != (b'[', b']') {
                    return None;
                }
                out.push(Tok::Close(c as char));
                i += 1;
            }
            b':' => {
                out.push(Tok::Colon);
                i += 1;
            }
            b',' => {
                out.push(Tok::Comma);
                i += 1;
            }
            b'"' => {
                let start = i;
                i += 1;
                loop {
                    match b.get(i)? {
                        b'\\' => i += 2,
                        b'"' => break,
                        _ => i += 1,
                    }
                }
                i += 1;
                out.push(Tok::Str(&src[start..i]));
            }
            b'-' | b'0'..=b'9' => {
                let start = i;
                while i < b.len() && matches!(b[i], b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9')
                {
                    i += 1;
                }
                out.push(Tok::Num(&src[start..i]));
            }
            _ => {
                let lit = ["true", "false", "null"]
                    .into_iter()
                    .find(|l| src[i..].starts_with(l))?;
                out.push(Tok::Lit(lit));
                i += lit.len();
            }
        }
    }
    (depth.is_empty() && matches!(out.first(), Some(Tok::Open(_)))).then_some(out)
}

/// Whether `src` looks like a JSON object or array.
pub fn is_json(src: &str) -> bool {
    tokenize(src).is_some()
}

/// One line of compact, highlighted JSON (table previews), or `None` if
/// `src` is not a JSON object/array.
pub fn compact(src: &str, s: &Styles) -> Option<Line<'static>> {
    let toks = tokenize(src)?;
    let mut spans = Vec::new();
    for (i, t) in toks.iter().enumerate() {
        let next_is_colon = matches!(toks.get(i + 1), Some(Tok::Colon));
        spans.push(span(t, next_is_colon, s, true));
    }
    Some(Line::from(spans))
}

/// Pretty, indented, highlighted JSON, or `None` if not JSON.
pub fn pretty(src: &str, s: &Styles) -> Option<Vec<Line<'static>>> {
    let toks = tokenize(src)?;
    let mut lines = Vec::new();
    let mut cur: Vec<Span<'static>> = Vec::new();
    let mut indent = 0usize;
    let pad = |n: usize| Span::raw("  ".repeat(n));
    let mut i = 0;
    while i < toks.len() {
        let t = &toks[i];
        match t {
            Tok::Open(c) => {
                cur.push(Span::styled(c.to_string(), s.json_punct()));
                // Empty container stays on one line.
                if let Some(Tok::Close(cl)) = toks.get(i + 1) {
                    cur.push(Span::styled(cl.to_string(), s.json_punct()));
                    i += 2;
                    continue;
                }
                indent += 1;
                lines.push(Line::from(std::mem::take(&mut cur)));
                cur.push(pad(indent));
            }
            Tok::Close(c) => {
                indent = indent.saturating_sub(1);
                if !cur.iter().all(|sp| sp.content.trim().is_empty()) {
                    lines.push(Line::from(std::mem::take(&mut cur)));
                }
                cur = vec![pad(indent), Span::styled(c.to_string(), s.json_punct())];
            }
            Tok::Comma => {
                cur.push(Span::styled(",", s.json_punct()));
                lines.push(Line::from(std::mem::take(&mut cur)));
                cur.push(pad(indent));
            }
            Tok::Colon => cur.push(Span::styled(": ", s.json_punct())),
            other => {
                let next_is_colon = matches!(toks.get(i + 1), Some(Tok::Colon));
                cur.push(span(other, next_is_colon, s, false));
            }
        }
        i += 1;
    }
    if !cur.is_empty() {
        lines.push(Line::from(cur));
    }
    Some(lines)
}

fn span(t: &Tok<'_>, is_key: bool, s: &Styles, compact: bool) -> Span<'static> {
    let (text, style): (String, Style) = match t {
        Tok::Open(c) | Tok::Close(c) => (c.to_string(), s.json_punct()),
        Tok::Colon => (if compact { ":" } else { ": " }.into(), s.json_punct()),
        Tok::Comma => (",".into(), s.json_punct()),
        Tok::Str(v) if is_key => ((*v).into(), s.json_key()),
        Tok::Str(v) => ((*v).into(), s.json_string()),
        Tok::Num(v) => ((*v).into(), s.json_number()),
        Tok::Lit("null") => ("null".into(), s.json_null()),
        Tok::Lit(v) => ((*v).into(), s.json_bool()),
    };
    Span::styled(text, style)
}

#[cfg(test)]
mod tests {
    use kaf_design::{ColorDepth, ThemeKind};

    use super::*;

    fn s() -> Styles {
        Styles::new(ThemeKind::Dark, ColorDepth::TrueColor)
    }

    fn text(lines: &[Line<'_>]) -> Vec<String> {
        lines.iter().map(|l| l.to_string()).collect()
    }

    #[test]
    fn pretty_keeps_order_and_numbers() {
        let src = r#"{"z":1.50,"a":[1,2],"e":{},"n":null,"s":"x\"y"}"#;
        let out = pretty(src, &s()).unwrap();
        assert_eq!(
            text(&out),
            [
                "{",
                "  \"z\": 1.50,",
                "  \"a\": [",
                "    1,",
                "    2",
                "  ],",
                "  \"e\": {},",
                "  \"n\": null,",
                "  \"s\": \"x\\\"y\"",
                "}",
            ]
        );
    }

    #[test]
    fn compact_and_rejects() {
        let l = compact(r#"{ "a" : true }"#, &s()).unwrap();
        assert_eq!(l.to_string(), r#"{"a":true}"#);
        assert!(compact("hello", &s()).is_none());
        assert!(compact(r#"{"a":1"#, &s()).is_none());
        assert!(compact(r#"{"a":1]"#, &s()).is_none());
        assert!(compact("42", &s()).is_none(), "scalars render as text");
        assert!(is_json("[]"));
    }

    #[test]
    fn keys_and_values_are_styled_differently() {
        let l = compact(r#"{"k":"v"}"#, &s()).unwrap();
        assert_ne!(l.spans[1].style, l.spans[3].style);
    }
}
