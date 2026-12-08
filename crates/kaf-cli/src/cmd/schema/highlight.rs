//! Syntax highlighting for schema text on a terminal (JSON for Avro/JSON Schema,
//! .proto for Protobuf). Only used when colors are on.

use crate::output::{Out, Style};

/// Highlights JSON text token by token; invalid JSON is still tokenized.
pub fn json(out: &Out, text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut s = String::with_capacity(text.len() * 2);
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        match c {
            '"' => {
                let start = i;
                i += 1;
                while i < chars.len() && chars[i] != '"' {
                    if chars[i] == '\\' {
                        i += 1;
                    }
                    i += 1;
                }
                i = (i + 1).min(chars.len());
                let tok: String = chars[start..i].iter().collect();
                // A string followed by ':' is a key.
                let mut j = i;
                while j < chars.len() && chars[j].is_whitespace() {
                    j += 1;
                }
                let style = if chars.get(j) == Some(&':') {
                    Style::Accent
                } else {
                    Style::Good
                };
                s.push_str(&out.paint(&tok, style));
                continue;
            }
            '-' | '0'..='9' => {
                let start = i;
                while i < chars.len() && matches!(chars[i], '-' | '+' | '.' | 'e' | 'E' | '0'..='9')
                {
                    i += 1;
                }
                let tok: String = chars[start..i].iter().collect();
                s.push_str(&out.paint(&tok, Style::Warn));
                continue;
            }
            't' | 'f' | 'n' => {
                let rest: String = chars[i..chars.len().min(i + 5)].iter().collect();
                if let Some(word) = ["true", "false", "null"]
                    .into_iter()
                    .find(|w| rest.starts_with(w))
                {
                    s.push_str(&out.paint(word, Style::Strong));
                    i += word.len();
                    continue;
                }
                s.push(c);
            }
            '{' | '}' | '[' | ']' | ',' | ':' => {
                s.push_str(&out.paint(&c.to_string(), Style::Muted))
            }
            _ => s.push(c),
        }
        i += 1;
    }
    s
}

const PROTO_KEYWORDS: &[&str] = &[
    "syntax",
    "edition",
    "package",
    "import",
    "public",
    "weak",
    "option",
    "message",
    "enum",
    "service",
    "rpc",
    "returns",
    "stream",
    "repeated",
    "optional",
    "required",
    "map",
    "oneof",
    "reserved",
    "extend",
    "extensions",
    "to",
    "max",
    "group",
];
const PROTO_TYPES: &[&str] = &[
    "double", "float", "int32", "int64", "uint32", "uint64", "sint32", "sint64", "fixed32",
    "fixed64", "sfixed32", "sfixed64", "bool", "string", "bytes",
];

/// Highlights .proto source: keywords, scalar types, strings, numbers, comments.
pub fn proto(out: &Out, text: &str) -> String {
    let chars: Vec<char> = text.chars().collect();
    let mut s = String::with_capacity(text.len() * 2);
    let mut i = 0;
    while i < chars.len() {
        let c = chars[i];
        if c == '/' && chars.get(i + 1) == Some(&'/') {
            let start = i;
            while i < chars.len() && chars[i] != '\n' {
                i += 1;
            }
            s.push_str(&out.paint(&chars[start..i].iter().collect::<String>(), Style::Muted));
            continue;
        }
        if c == '/' && chars.get(i + 1) == Some(&'*') {
            let start = i;
            i += 2;
            while i + 1 < chars.len() && !(chars[i] == '*' && chars[i + 1] == '/') {
                i += 1;
            }
            i = (i + 2).min(chars.len());
            s.push_str(&out.paint(&chars[start..i].iter().collect::<String>(), Style::Muted));
            continue;
        }
        if c == '"' || c == '\'' {
            let start = i;
            i += 1;
            while i < chars.len() && chars[i] != c {
                if chars[i] == '\\' {
                    i += 1;
                }
                i += 1;
            }
            i = (i + 1).min(chars.len());
            s.push_str(&out.paint(&chars[start..i].iter().collect::<String>(), Style::Good));
            continue;
        }
        if c.is_ascii_alphabetic() || c == '_' {
            let start = i;
            while i < chars.len()
                && (chars[i].is_ascii_alphanumeric() || chars[i] == '_' || chars[i] == '.')
            {
                i += 1;
            }
            let word: String = chars[start..i].iter().collect();
            let style = if PROTO_KEYWORDS.contains(&word.as_str()) {
                Style::Accent
            } else if PROTO_TYPES.contains(&word.as_str()) {
                Style::Strong
            } else {
                Style::Normal
            };
            s.push_str(&out.paint(&word, style));
            continue;
        }
        if c.is_ascii_digit() {
            let start = i;
            while i < chars.len() && (chars[i].is_ascii_alphanumeric() || chars[i] == '.') {
                i += 1;
            }
            s.push_str(&out.paint(&chars[start..i].iter().collect::<String>(), Style::Warn));
            continue;
        }
        s.push(c);
        i += 1;
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    fn out(color: bool) -> Out {
        Out {
            format: None,
            no_headers: false,
            color,
            tty: true,
            width: None,
            arrange: Default::default(),
        }
    }

    #[test]
    fn highlighting_preserves_text() {
        let j = r#"{"a": [1, -2.5e3, true, null, "x\"y"], "b": {}}"#;
        assert_eq!(json(&out(false), j), j);
        let colored = json(&out(true), j);
        assert!(colored.contains("\x1b[36m\"a\"\x1b[0m"), "{colored}");
        let strip = |s: &str| {
            let mut o = String::new();
            let mut it = s.chars().peekable();
            while let Some(c) = it.next() {
                if c == '\x1b' {
                    for d in it.by_ref() {
                        if d == 'm' {
                            break;
                        }
                    }
                } else {
                    o.push(c);
                }
            }
            o
        };
        assert_eq!(strip(&colored), j);
        let p = "syntax = \"proto3\";\n// c\nmessage M { repeated int64 id = 1; }\n/* x */";
        assert_eq!(proto(&out(false), p), p);
        assert_eq!(strip(&proto(&out(true), p)), p);
    }
}
