//! Rendering records (RFC 0009 "Records"): rich on a terminal, exact and
//! line-oriented in pipes.

use std::io::{self, Write};

use kaf_core::record::decode::Decoded;
use kaf_core::record::format::{DecodedRecord, to_json_each_row, to_json_v02, to_jsonl};
use kaf_core::record::json::{self, Token};
use kaf_core::record::{Header, TimestampType, b64_encode, hex_encode};
use kaf_core::time::{format_local_human, format_relative, now_ms};

use crate::output::{Format, Out, Style};

/// How each record is printed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecordFormat {
    Pretty,
    Value,
    Jsonl,
    JsonEachRow,
    /// kaf 0.2 `-o json`.
    Json,
    Raw,
    Hex,
    Base64,
    /// kcat-style `--format`.
    Template(Vec<Piece>),
}

impl RecordFormat {
    /// From `-o`; `None` picks pretty on a terminal and value in pipes.
    pub fn from_output(f: Option<Format>, tty: bool) -> anyhow::Result<Self> {
        Ok(match f {
            None => {
                if tty {
                    Self::Pretty
                } else {
                    Self::Value
                }
            }
            Some(Format::Pretty) => Self::Pretty,
            Some(Format::Value) => Self::Value,
            Some(Format::Jsonl) => Self::Jsonl,
            Some(Format::JsonEachRow) => Self::JsonEachRow,
            Some(Format::Json) => Self::Json,
            Some(Format::Raw) => Self::Raw,
            Some(Format::Hex) => Self::Hex,
            Some(Format::Base64) => Self::Base64,
            Some(other) => anyhow::bail!(
                "-o {} is not a record format; use pretty, value, jsonl, json-each-row, json, raw, hex or base64",
                other.name()
            ),
        })
    }

    /// Whether keys/values go through the decode hook (JSON, Schema
    /// Registry). Byte-oriented formats print what is on the wire.
    pub fn decodes(&self) -> bool {
        !matches!(
            self,
            Self::Raw | Self::Hex | Self::Base64 | Self::Template(_)
        )
    }
}

/// A piece of a kcat-style `--format` string.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Piece {
    Lit(Vec<u8>),
    Topic,
    Partition,
    Offset,
    Key,
    Value,
    Timestamp,
    Headers,
    KeyLen,
    ValueLen,
}

/// Parses `%t %p %o %k %s %T %h %K %S %%` and `\n \t \r \0 \\`.
pub fn parse_template(s: &str) -> anyhow::Result<Vec<Piece>> {
    let mut out = Vec::new();
    let mut lit = Vec::new();
    let mut chars = s.chars();
    let flush = |lit: &mut Vec<u8>, out: &mut Vec<Piece>| {
        if !lit.is_empty() {
            out.push(Piece::Lit(std::mem::take(lit)));
        }
    };
    while let Some(c) = chars.next() {
        match c {
            '%' => {
                let piece = match chars.next() {
                    Some('t') => Piece::Topic,
                    Some('p') => Piece::Partition,
                    Some('o') => Piece::Offset,
                    Some('k') => Piece::Key,
                    Some('s') => Piece::Value,
                    Some('T') => Piece::Timestamp,
                    Some('h') => Piece::Headers,
                    Some('K') => Piece::KeyLen,
                    Some('S') => Piece::ValueLen,
                    Some('%') => {
                        lit.push(b'%');
                        continue;
                    }
                    other => anyhow::bail!(
                        "--format: unknown placeholder %{}; use %t %p %o %k %s %T %h %K %S or %%",
                        other.map(String::from).unwrap_or_default()
                    ),
                };
                flush(&mut lit, &mut out);
                out.push(piece);
            }
            '\\' => match chars.next() {
                Some('n') => lit.push(b'\n'),
                Some('t') => lit.push(b'\t'),
                Some('r') => lit.push(b'\r'),
                Some('0') => lit.push(0),
                Some('\\') => lit.push(b'\\'),
                Some(o) => {
                    lit.push(b'\\');
                    let mut b = [0; 4];
                    lit.extend_from_slice(o.encode_utf8(&mut b).as_bytes());
                }
                None => lit.push(b'\\'),
            },
            c => {
                let mut b = [0; 4];
                lit.extend_from_slice(c.encode_utf8(&mut b).as_bytes());
            }
        }
    }
    flush(&mut lit, &mut out);
    Ok(out)
}

/// Parses `--delimiter` with the same escapes.
pub fn parse_delimiter(s: &str) -> Vec<u8> {
    match parse_template(&s.replace('%', "%%")) {
        Ok(pieces) => pieces
            .into_iter()
            .flat_map(|p| match p {
                Piece::Lit(b) => b,
                _ => Vec::new(),
            })
            .collect(),
        Err(_) => s.as_bytes().to_vec(),
    }
}

pub struct RecordWriter<'a> {
    pub format: RecordFormat,
    /// Record terminator for value/raw/hex/base64.
    pub delimiter: Vec<u8>,
    /// `--exact` for jsonl.
    pub exact: bool,
    out: &'a Out,
    now: i64,
}

impl<'a> RecordWriter<'a> {
    pub fn new(format: RecordFormat, delimiter: Vec<u8>, exact: bool, out: &'a Out) -> Self {
        Self {
            format,
            delimiter,
            exact,
            out,
            now: now_ms(),
        }
    }

    pub fn write(&self, w: &mut impl Write, d: &DecodedRecord) -> io::Result<()> {
        let r = &d.record;
        match &self.format {
            RecordFormat::Pretty => return self.pretty(w, d),
            RecordFormat::Jsonl => writeln!(w, "{}", to_jsonl(d, self.exact))?,
            RecordFormat::JsonEachRow => writeln!(w, "{}", to_json_each_row(d))?,
            RecordFormat::Json => writeln!(w, "{}", to_json_v02(d))?,
            RecordFormat::Value => {
                match (r.value.as_deref(), &d.value) {
                    (None, _) => {}
                    (Some(_), Some(dec)) => w.write_all(dec.json.get().as_bytes())?,
                    (Some(v), None) => w.write_all(v)?,
                }
                w.write_all(&self.delimiter)?;
            }
            RecordFormat::Raw => {
                w.write_all(r.value.as_deref().unwrap_or_default())?;
                w.write_all(&self.delimiter)?;
            }
            RecordFormat::Hex => {
                w.write_all(hex_encode(r.value.as_deref().unwrap_or_default()).as_bytes())?;
                w.write_all(&self.delimiter)?;
            }
            RecordFormat::Base64 => {
                w.write_all(b64_encode(r.value.as_deref().unwrap_or_default()).as_bytes())?;
                w.write_all(&self.delimiter)?;
            }
            RecordFormat::Template(pieces) => {
                for p in pieces {
                    match p {
                        Piece::Lit(b) => w.write_all(b)?,
                        Piece::Topic => w.write_all(r.topic.as_bytes())?,
                        Piece::Partition => write!(w, "{}", r.partition)?,
                        Piece::Offset => write!(w, "{}", r.offset)?,
                        Piece::Key => w.write_all(r.key.as_deref().unwrap_or_default())?,
                        Piece::Value => w.write_all(r.value.as_deref().unwrap_or_default())?,
                        Piece::Timestamp => write!(w, "{}", r.timestamp)?,
                        Piece::Headers => {
                            for (i, h) in r.headers.iter().enumerate() {
                                if i > 0 {
                                    w.write_all(b",")?;
                                }
                                w.write_all(h.key.as_bytes())?;
                                w.write_all(b"=")?;
                                w.write_all(h.value.as_deref().unwrap_or_default())?;
                            }
                        }
                        Piece::KeyLen => write!(w, "{}", len(r.key.as_deref()))?,
                        Piece::ValueLen => write!(w, "{}", len(r.value.as_deref()))?,
                    }
                }
            }
        }
        Ok(())
    }

    fn paint(&self, s: &str, style: Style) -> String {
        self.out.paint(s, style)
    }

    /// `orders/3@1042 · 2026-12-08 10:15:03.123 (2m ago) · key customer-42 · 2 headers`,
    /// the headers, the value, and a blank line.
    fn pretty(&self, w: &mut impl Write, d: &DecodedRecord) -> io::Result<()> {
        let r = &d.record;
        let sep = self.paint(" · ", Style::Muted);
        let mut meta = vec![
            self.paint(
                &format!("{}/{}@{}", r.topic, r.partition, r.offset),
                Style::Muted,
            ),
            self.paint(
                &format!(
                    "{} ({}{})",
                    format_local_human(r.timestamp),
                    format_relative(r.timestamp, self.now),
                    if r.timestamp_type == TimestampType::LogAppend {
                        ", log append"
                    } else {
                        ""
                    }
                ),
                Style::Muted,
            ),
        ];
        let key = match r.key.as_deref() {
            None => self.paint("∅", Style::Muted),
            Some(k) => self.paint(&inline(k, d.key.as_ref()), Style::Accent),
        };
        meta.push(format!("{}{key}", self.paint("key ", Style::Muted)));
        if !r.headers.is_empty() {
            let n = r.headers.len();
            meta.push(self.paint(
                &format!("{n} header{}", if n == 1 { "" } else { "s" }),
                Style::Muted,
            ));
        }
        for (dec, what) in [(&d.key, "key"), (&d.value, "value")] {
            if let Some(s) = dec.as_ref().and_then(|x| x.schema.as_ref()) {
                let mut chip = format!("{what}: {}", s.format);
                if let Some(subject) = &s.subject {
                    chip.push_str(&format!(" {subject}"));
                }
                if let Some(v) = s.version {
                    chip.push_str(&format!(" v{v}"));
                }
                if let Some(id) = s.id {
                    chip.push_str(&format!(" id {id}"));
                }
                meta.push(self.paint(&chip, Style::Muted));
            }
        }
        writeln!(w, "{}", meta.join(&sep))?;
        for h in &r.headers {
            self.header(w, h)?;
        }
        match r.value.as_deref() {
            None => {
                let marker = if r.key.is_some() {
                    "∅ null (tombstone)"
                } else {
                    "∅ null"
                };
                writeln!(w, "{}", self.paint(marker, Style::Warn))?;
            }
            Some([]) if d.value.is_none() => {
                writeln!(w, "{}", self.paint("(empty)", Style::Muted))?
            }
            Some(v) => match (&d.value, std::str::from_utf8(v)) {
                (Some(dec), _) => self.pretty_json(w, dec.json.get())?,
                // Control characters (other than whitespace) could drive the
                // terminal; show such values as a hex dump.
                (None, Ok(text)) if !has_control(text) => {
                    w.write_all(text.as_bytes())?;
                    if !text.ends_with('\n') {
                        writeln!(w)?;
                    }
                }
                (None, _) => self.hexdump(w, v)?,
            },
        }
        writeln!(w)
    }

    fn header(&self, w: &mut impl Write, h: &Header) -> io::Result<()> {
        let value = match h.value.as_deref() {
            None => self.paint("∅", Style::Muted),
            Some(v) => inline(v, None),
        };
        writeln!(
            w,
            "  {} {value}",
            self.paint(
                &format!("{}:", inline(h.key.as_bytes(), None)),
                Style::Muted
            )
        )
    }

    /// Pretty JSON, two-space indent, highlighted when colors are on.
    fn pretty_json(&self, w: &mut impl Write, text: &str) -> io::Result<()> {
        let mut s = String::with_capacity(text.len() * 2);
        let mut depth = 0usize;
        let tokens = json::tokens(text);
        let indent = |s: &mut String, depth: usize| {
            s.push('\n');
            for _ in 0..depth {
                s.push_str("  ");
            }
        };
        let mut i = 0;
        while i < tokens.len() {
            let t = tokens[i];
            let next_closes = matches!(tokens.get(i + 1), Some(Token::EndObject | Token::EndArray));
            match t {
                Token::BeginObject | Token::BeginArray => {
                    s.push(if t == Token::BeginObject { '{' } else { '[' });
                    if next_closes {
                        // Empty container: `{}` / `[]` on one line.
                        s.push(if t == Token::BeginObject { '}' } else { ']' });
                        i += 2;
                        continue;
                    }
                    depth += 1;
                    indent(&mut s, depth);
                }
                Token::EndObject | Token::EndArray => {
                    depth = depth.saturating_sub(1);
                    indent(&mut s, depth);
                    s.push(if t == Token::EndObject { '}' } else { ']' });
                }
                Token::Comma => {
                    s.push(',');
                    indent(&mut s, depth);
                }
                Token::Colon => s.push_str(": "),
                Token::Key(k) => s.push_str(&self.paint(k, Style::Accent)),
                Token::String(v) => s.push_str(&self.paint(v, Style::Good)),
                Token::Number(v) => s.push_str(&self.paint(v, Style::Warn)),
                Token::Bool(v) => s.push_str(&self.paint(v, Style::Strong)),
                Token::Null => s.push_str(&self.paint("null", Style::Muted)),
            }
            i += 1;
        }
        writeln!(w, "{s}")
    }

    /// `00000000  7b 22 61 22 3a 31 7d 00  ff  |{"a":1}..|`
    fn hexdump(&self, w: &mut impl Write, b: &[u8]) -> io::Result<()> {
        for (n, chunk) in b.chunks(16).enumerate() {
            let mut hex = String::with_capacity(50);
            for i in 0..16 {
                if i == 8 {
                    hex.push(' ');
                }
                match chunk.get(i) {
                    Some(x) => hex.push_str(&format!("{x:02x} ")),
                    None => hex.push_str("   "),
                }
            }
            let ascii: String = chunk
                .iter()
                .map(|&c| {
                    if c.is_ascii_graphic() || c == b' ' {
                        c as char
                    } else {
                        '.'
                    }
                })
                .collect();
            writeln!(
                w,
                "{}  {hex} {}",
                self.paint(&format!("{:08x}", n * 16), Style::Muted),
                self.paint(&format!("|{ascii}|"), Style::Muted)
            )?;
        }
        Ok(())
    }
}

/// A key or header value on one line: compact JSON, text, `""` for empty,
/// `0x…` for binary.
fn inline(b: &[u8], decoded: Option<&Decoded>) -> String {
    if let Some(d) = decoded {
        return d.json.get().to_string();
    }
    match std::str::from_utf8(b) {
        Ok("") => "\"\"".to_string(),
        Ok(s) if !s.contains(['\n', '\r', '\t']) && !has_control(s) => s.to_string(),
        Ok(s) => format!("{s:?}"),
        Err(_) => format!("0x{}", hex_encode(b)),
    }
}

fn has_control(s: &str) -> bool {
    s.chars()
        .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
}

fn len(b: Option<&[u8]>) -> i64 {
    b.map_or(-1, |b| b.len() as i64)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::output::ColorChoice;
    use kaf_core::record::{Bytes, Record};

    fn out() -> Out {
        Out::new(None, false, ColorChoice::Never)
    }

    fn rec(value: Option<&'static [u8]>) -> DecodedRecord {
        DecodedRecord::plain(Record {
            topic: "t".into(),
            partition: 1,
            offset: 5,
            timestamp: 1_700_000_000_000,
            timestamp_type: TimestampType::Create,
            headers: vec![Header::new("h", Some(Bytes::from_static(b"v")))],
            key: Some(Bytes::from_static(b"k")),
            value: value.map(Bytes::from_static),
        })
    }

    fn render(f: RecordFormat, d: &DecodedRecord) -> String {
        let o = out();
        let w = RecordWriter::new(f, b"\n".to_vec(), false, &o);
        let mut buf = Vec::new();
        w.write(&mut buf, d).unwrap();
        String::from_utf8_lossy(&buf).into_owned()
    }

    #[test]
    fn kcat_template() {
        let p = parse_template("%t %p %o %k=%s %K/%S %h\\n%%").unwrap();
        assert_eq!(
            render(RecordFormat::Template(p), &rec(Some(b"v1"))),
            "t 1 5 k=v1 1/2 h=v\n%"
        );
        assert!(parse_template("%x").is_err());
        assert_eq!(parse_delimiter("\\0"), vec![0]);
        assert_eq!(parse_delimiter("--"), b"--".to_vec());
    }

    #[test]
    fn pretty_escapes_header_keys() {
        let mut d = rec(Some(b"v"));
        d.record.headers = vec![Header::new(
            "\x1b]52;c;AAAA\x07",
            Some(Bytes::from_static(b"v")),
        )];
        let s = render(RecordFormat::Pretty, &d);
        assert!(!s.contains('\x1b') && !s.contains('\x07'), "{s:?}");
    }

    #[test]
    fn byte_formats() {
        let d = rec(Some(&[0xde, 0xad, 0xbe, 0xef]));
        assert_eq!(render(RecordFormat::Hex, &d), "deadbeef\n");
        assert_eq!(render(RecordFormat::Base64, &d), "3q2+7w==\n");
        assert_eq!(render(RecordFormat::Value, &rec(None)), "\n");
    }

    #[test]
    fn pretty_shows_decoded_header_framed_values_even_without_body_bytes() {
        for (format, value, expected) in [
            ("protobuf", serde_json::json!({"n":0}), r#""n": 0"#),
            ("avro", serde_json::json!(""), r#""""#),
            ("avro", serde_json::Value::Null, "null"),
        ] {
            let mut d = rec(Some(b""));
            let id = if format == "protobuf" {
                &[0, 0, 0, 0, 7, 0][..]
            } else {
                &[0, 0, 0, 0, 7]
            };
            d.record.headers = vec![Header::new(
                "__value_schema_id",
                Some(Bytes::copy_from_slice(id)),
            )];
            d.value = Some(Decoded::from_value(
                &value,
                Some(kaf_core::record::decode::SchemaInfo {
                    format: format.into(),
                    id: Some(7),
                    source: Some("header".into()),
                    ..Default::default()
                }),
            ));
            let s = render(RecordFormat::Pretty, &d);
            assert!(s.contains(expected) && !s.contains("(empty)"), "{s}");
        }
    }

    #[test]
    fn pretty_shows_metadata_json_and_markers() {
        let s = render(RecordFormat::Pretty, &rec(Some(br#"{"a":[1,{}],"b":"x"}"#)));
        // Not decoded: plain text, shown as-is.
        assert!(s.starts_with("t/1@5 · "), "{s}");
        assert!(s.contains("key k · 1 header"), "{s}");
        assert!(s.contains("  h: v\n"), "{s}");
        let o = out();
        let w = RecordWriter::new(RecordFormat::Pretty, vec![], false, &o);
        let mut buf = Vec::new();
        w.pretty_json(&mut buf, r#"{"a":[1,{}],"b":"x"}"#).unwrap();
        assert_eq!(
            String::from_utf8(buf).unwrap(),
            "{\n  \"a\": [\n    1,\n    {}\n  ],\n  \"b\": \"x\"\n}\n"
        );
        assert!(render(RecordFormat::Pretty, &rec(None)).contains("∅ null (tombstone)"));
        assert!(render(RecordFormat::Pretty, &rec(Some(b""))).contains("(empty)"));
        let bin = render(RecordFormat::Pretty, &rec(Some(&[0, 1, b'a'])));
        assert!(bin.contains("00000000  00 01 61"), "{bin}");
        assert!(bin.contains("|..a|"), "{bin}");
    }
}
