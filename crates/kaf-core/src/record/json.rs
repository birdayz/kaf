//! Exact JSON handling: validation and lexical minification that never
//! re-parses numbers, so `12345678901234567890.10` survives byte for byte.

use serde_json::value::RawValue;

/// If `bytes` is one JSON document, returns it with insignificant whitespace
/// removed.
pub fn parse_compact(bytes: &[u8]) -> Option<Box<RawValue>> {
    let text = std::str::from_utf8(bytes).ok()?;
    // Cheap rejection before a full parse: JSON documents start with one of
    // these (after whitespace).
    let first = text.trim_start().as_bytes().first()?;
    if !matches!(
        first,
        b'{' | b'[' | b'"' | b'-' | b'0'..=b'9' | b't' | b'f' | b'n'
    ) {
        return None;
    }
    let raw: &RawValue = serde_json::from_str(text).ok()?;
    match minified(raw.get()) {
        // Machine-written JSON is usually compact already: one validation, one copy.
        None => Some(raw.to_owned()),
        Some(compact) => RawValue::from_string(compact).ok(),
    }
}

/// Removes whitespace outside strings. `text` must be valid JSON.
pub fn minify(text: &str) -> String {
    minified(text).unwrap_or_else(|| text.to_owned())
}

/// `text` without whitespace outside strings, or `None` if it has none.
fn minified(text: &str) -> Option<String> {
    let b = text.as_bytes();
    let mut i = text_whitespace_from(b, 0)?;
    let mut out = String::with_capacity(b.len());
    let mut copied = 0;
    loop {
        // b[i] is whitespace outside a string; non-ASCII bytes never match,
        // so the slices below split on character boundaries.
        out.push_str(&text[copied..i]);
        let mut next = i + 1;
        while next < b.len() && is_ws(b[next]) {
            next += 1;
        }
        copied = next;
        match text_whitespace_from(b, next) {
            Some(n) => i = n,
            None => break,
        }
    }
    out.push_str(&text[copied..]);
    Some(out)
}

fn is_ws(c: u8) -> bool {
    matches!(c, b' ' | b'\t' | b'\n' | b'\r')
}

/// Index of the first whitespace byte at or after `from` that is outside a
/// string (`from` must be outside a string).
fn text_whitespace_from(b: &[u8], from: usize) -> Option<usize> {
    let mut i = from;
    while i < b.len() {
        match b[i] {
            b'"' => {
                i += 1;
                while i < b.len() {
                    match b[i] {
                        b'\\' => i += 2,
                        b'"' => break,
                        _ => i += 1,
                    }
                }
            }
            c if is_ws(c) => return Some(i),
            _ => {}
        }
        i += 1;
    }
    None
}

/// A lexical JSON token, for renderers (pretty printing, highlighting).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Token<'a> {
    BeginObject,
    EndObject,
    BeginArray,
    EndArray,
    Colon,
    Comma,
    /// An object key, quotes included.
    Key(&'a str),
    /// A string value, quotes included.
    String(&'a str),
    Number(&'a str),
    /// `true` or `false`.
    Bool(&'a str),
    Null,
}

/// Tokenizes valid compact or pretty JSON. Invalid input yields a best-effort
/// token stream; callers validate first.
pub fn tokens(text: &str) -> Vec<Token<'_>> {
    let b = text.as_bytes();
    let mut out = Vec::new();
    // Whether the next string is an object key, per nesting level.
    let mut stack: Vec<bool> = Vec::new();
    let mut expect_key = false;
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'{' => {
                out.push(Token::BeginObject);
                stack.push(true);
                expect_key = true;
                i += 1;
            }
            b'}' => {
                out.push(Token::EndObject);
                stack.pop();
                expect_key = false;
                i += 1;
            }
            b'[' => {
                out.push(Token::BeginArray);
                stack.push(false);
                expect_key = false;
                i += 1;
            }
            b']' => {
                out.push(Token::EndArray);
                stack.pop();
                expect_key = false;
                i += 1;
            }
            b':' => {
                out.push(Token::Colon);
                expect_key = false;
                i += 1;
            }
            b',' => {
                out.push(Token::Comma);
                expect_key = stack.last().copied().unwrap_or(false);
                i += 1;
            }
            b'"' => {
                let start = i;
                i += 1;
                while i < b.len() {
                    match b[i] {
                        b'\\' => i += 2,
                        b'"' => {
                            i += 1;
                            break;
                        }
                        _ => i += 1,
                    }
                }
                let s = &text[start..i.min(b.len())];
                out.push(if expect_key {
                    Token::Key(s)
                } else {
                    Token::String(s)
                });
                expect_key = false;
            }
            b' ' | b'\t' | b'\n' | b'\r' => i += 1,
            _ => {
                let start = i;
                while i < b.len()
                    && !matches!(
                        b[i],
                        b',' | b']' | b'}' | b':' | b' ' | b'\t' | b'\n' | b'\r'
                    )
                {
                    i += 1;
                }
                let s = &text[start..i];
                out.push(match s {
                    "null" => Token::Null,
                    "true" | "false" => Token::Bool(s),
                    _ => Token::Number(s),
                });
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn minify_keeps_strings_and_numbers_exact() {
        assert_eq!(
            minify("{ \"a b\" : [1 , 2.50e10, \"x \\\" y\"] }\n"),
            r#"{"a b":[1,2.50e10,"x \" y"]}"#
        );
        let big = parse_compact(b"12345678901234567890123.000").unwrap();
        assert_eq!(big.get(), "12345678901234567890123.000");
    }

    #[test]
    fn minify_edge_cases() {
        assert_eq!(minify(r#"{"a":1}"#), r#"{"a":1}"#);
        assert_eq!(minify(" \t[ ] \r\n"), "[]");
        // Escaped backslash before the closing quote, then whitespace.
        assert_eq!(minify(r#"[ "a\\" , "b c\" " ]"#), r#"["a\\","b c\" "]"#);
        // Non-ASCII text next to whitespace.
        assert_eq!(minify("{ \"é\" : \"ü ö\" }"), "{\"é\":\"ü ö\"}");
        let pretty = parse_compact(b"{\n  \"a\": [1, 2],\n  \"b\": \"x y\"\n}\n").unwrap();
        assert_eq!(pretty.get(), r#"{"a":[1,2],"b":"x y"}"#);
    }

    #[test]
    fn rejects_non_json() {
        for s in [&b"hello"[..], b"", b"  ", b"{", b"1 2", &[0xff, 0xfe]] {
            assert!(parse_compact(s).is_none(), "{s:?}");
        }
        assert!(parse_compact(b" true ").is_some());
    }

    #[test]
    fn tokenizes_keys_and_values() {
        let t = tokens(r#"{"a":[1,"s",null],"b":{"c":true}}"#);
        assert_eq!(
            t,
            vec![
                Token::BeginObject,
                Token::Key("\"a\""),
                Token::Colon,
                Token::BeginArray,
                Token::Number("1"),
                Token::Comma,
                Token::String("\"s\""),
                Token::Comma,
                Token::Null,
                Token::EndArray,
                Token::Comma,
                Token::Key("\"b\""),
                Token::Colon,
                Token::BeginObject,
                Token::Key("\"c\""),
                Token::Colon,
                Token::Bool("true"),
                Token::EndObject,
                Token::EndObject,
            ]
        );
    }
}
