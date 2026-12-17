//! Desktop record buffer and filters. Unlike the TUI ring, this stores batches
//! by arena so the UI can append a whole batch without copying payloads (RFC 0003).

use std::sync::Arc;
use std::time::{Duration, Instant};

/// Sentinel length for a null key/value.
pub const NULL: u32 = u32::MAX;

use kaf_core::client::Header;
/// Keep the entire writer identity for safe replay, not just the visible label.
pub use kaf_core::record::decode::SchemaInfo as Chip;

pub trait ChipLabel {
    fn short(&self) -> String;
    fn subject_version(&self) -> Option<String>;
}

impl ChipLabel for Chip {
    fn short(&self) -> String {
        match self.id {
            Some(id) => format!("{} #{id}", self.format),
            None if self.guid.is_some() => format!("{} GUID", self.format),
            None => self.format.clone(),
        }
    }

    fn subject_version(&self) -> Option<String> {
        let s = self.subject.as_ref()?;
        Some(match self.version {
            Some(v) => format!("{s} v{v}"),
            None => s.clone(),
        })
    }
}

/// Metadata of one record; bytes live in the batch's arena.
#[derive(Clone, Debug)]
pub struct RecMeta {
    pub timestamp: i64,
    pub offset: i64,
    pub partition: i32,
    pub key_off: u32,
    pub key_len: u32,
    pub val_off: u32,
    pub val_len: u32,
    /// Exact bytes: null, empty and binary ID headers are distinct (audit C7).
    pub headers: Option<Box<[Header]>>,
    pub key_chip: Option<Arc<Chip>>,
    pub value_chip: Option<Arc<Chip>>,
    pub unresolved: bool,
}

/// Records as produced by a source: one arena plus metadata. Moved into the
/// store as is (no copy on the UI thread).
pub struct Batch {
    pub arena: Vec<u8>,
    pub recs: Vec<RecMeta>,
    /// Real-stream headers and writer metadata, charged on the worker.
    pub extra_bytes: usize,
}

impl Batch {
    pub fn with_capacity(records: usize, bytes: usize) -> Self {
        Self {
            arena: Vec::with_capacity(bytes),
            recs: Vec::with_capacity(records),
            extra_bytes: 0,
        }
    }

    pub fn push(
        &mut self,
        timestamp: i64,
        partition: i32,
        offset: i64,
        key: Option<&[u8]>,
        value: Option<&[u8]>,
        headers: Option<Box<[Header]>>,
    ) -> &mut RecMeta {
        let mut put = |b: Option<&[u8]>| match b {
            None => (0, NULL),
            Some(b) => {
                let off = self.arena.len() as u32;
                self.arena.extend_from_slice(b);
                (off, b.len() as u32)
            }
        };
        let (key_off, key_len) = put(key);
        let (val_off, val_len) = put(value);
        self.recs.push(RecMeta {
            timestamp,
            offset,
            partition,
            key_off,
            key_len,
            val_off,
            val_len,
            headers,
            key_chip: None,
            value_chip: None,
            unresolved: false,
        });
        self.recs.last_mut().expect("just pushed")
    }
}

struct Chunk {
    arena: Arc<Vec<u8>>,
    first: usize,
}

#[derive(Default)]
pub struct Store {
    recs: Vec<RecMeta>,
    /// Chunk index per record would cost 4 bytes each; chunks are found by
    /// binary search on `first` instead.
    chunks: Vec<Chunk>,
    pub bytes: usize,
    pub chips: usize,
}

pub struct RecRef<'a> {
    pub meta: &'a RecMeta,
    pub key: Option<&'a [u8]>,
    pub value: Option<&'a [u8]>,
}

impl Store {
    pub fn len(&self) -> usize {
        self.recs.len()
    }

    pub fn append(&mut self, batch: Batch) {
        if batch.recs.is_empty() {
            return;
        }
        self.bytes += batch.arena.capacity() + batch.extra_bytes;
        self.chips += batch
            .recs
            .iter()
            .filter(|r| r.key_chip.is_some() || r.value_chip.is_some())
            .count();
        self.chunks.push(Chunk {
            arena: Arc::new(batch.arena),
            first: self.recs.len(),
        });
        self.recs.extend(batch.recs);
    }

    pub fn get(&self, ix: usize) -> Option<RecRef<'_>> {
        let meta = self.recs.get(ix)?;
        let ci = self.chunks.partition_point(|c| c.first <= ix) - 1;
        let arena = &self.chunks[ci].arena;
        let slice = |off: u32, len: u32| {
            (len != NULL).then(|| &arena[off as usize..off as usize + len as usize])
        };
        Some(RecRef {
            meta,
            key: slice(meta.key_off, meta.key_len),
            value: slice(meta.val_off, meta.val_len),
        })
    }

    /// Approximate heap use of the buffer.
    pub fn heap_bytes(&self) -> usize {
        self.bytes + self.recs.capacity() * std::mem::size_of::<RecMeta>()
    }
}

/// What a filter term checks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Field {
    /// Key or value (bare text).
    Any,
    Key,
    Value,
    /// A header by name; with a value, the exact value bytes.
    Header(String, Option<Vec<u8>>),
}

/// One filter term: `[-]FIELD(:|=|~)TEXT`, a header `h:NAME[=VALUE]`, or bare
/// text. `:` contains (smart case), `=` equals, `~` is a regex.
#[derive(Clone, Debug)]
pub struct Term {
    /// The term as typed, for its chip.
    pub text: String,
    pub field: Field,
    pub negated: bool,
    /// `None` for headers and exact matches.
    re: Option<regex::bytes::Regex>,
    exact: Option<Vec<u8>>,
}

impl Term {
    pub fn parse(input: &str) -> Result<Self, String> {
        let text = input.trim();
        let (negated, body) = match text.strip_prefix('-') {
            Some(rest) if !rest.is_empty() => (true, rest),
            _ => (false, text),
        };
        let unquote = |s: &str| {
            s.strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                .unwrap_or(s)
                .to_string()
        };
        let named = body.find([':', '=', '~']).and_then(|i| {
            let field = match &body[..i] {
                "k" | "key" => Field::Key,
                "v" | "value" => Field::Value,
                "h" | "header" => Field::Header(String::new(), None),
                _ => return None,
            };
            Some((field, &body[i..i + 1], unquote(&body[i + 1..])))
        });
        let (field, op, arg) = named.unwrap_or((Field::Any, ":", unquote(body)));
        if arg.is_empty() {
            return Err(format!("{text}: nothing to match"));
        }
        let mut term = Self {
            text: text.to_string(),
            field,
            negated,
            re: None,
            exact: None,
        };
        match (&term.field, op) {
            (Field::Header(..), ":") => {
                let (name, value) = match arg.split_once('=') {
                    Some((n, v)) => (n.to_string(), Some(v.as_bytes().to_vec())),
                    None => (arg, None),
                };
                if name.is_empty() {
                    return Err(format!(
                        "{text}: header name missing (h:NAME or h:NAME=VALUE)"
                    ));
                }
                term.field = Field::Header(name, value);
            }
            (Field::Header(..), _) => return Err(format!("{text}: use h:NAME or h:NAME=VALUE")),
            (_, "=") => term.exact = Some(arg.into_bytes()),
            (_, "~") => {
                term.re = Some(regex::bytes::Regex::new(&arg).map_err(|e| format!("{text}: {e}"))?);
            }
            _ => {
                term.re = Some(
                    regex::bytes::RegexBuilder::new(&regex::escape(&arg))
                        .case_insensitive(!arg.chars().any(char::is_uppercase))
                        .build()
                        .expect("escaped literal"),
                );
            }
        }
        Ok(term)
    }

    /// Splits typed input into terms on spaces outside double quotes.
    pub fn parse_all(input: &str) -> Result<Vec<Self>, String> {
        let mut words = Vec::new();
        let mut word = String::new();
        let mut quoted = false;
        for c in input.chars() {
            if c == '"' {
                quoted = !quoted;
            }
            if c.is_whitespace() && !quoted {
                if !word.is_empty() {
                    words.push(std::mem::take(&mut word));
                }
            } else {
                word.push(c);
            }
        }
        if !word.is_empty() {
            words.push(word);
        }
        words.iter().map(|w| Self::parse(w)).collect()
    }

    fn matches(&self, r: &RecRef<'_>) -> bool {
        let hit = |b: Option<&[u8]>| {
            b.is_some_and(|b| match (&self.re, &self.exact) {
                (Some(re), _) => re.is_match(b),
                (None, Some(x)) => b == x.as_slice(),
                (None, None) => false,
            })
        };
        let hit = match &self.field {
            Field::Any => hit(r.key) || hit(r.value),
            Field::Key => hit(r.key),
            Field::Value => hit(r.value),
            // audit C4: a header term matches any header with that name.
            Field::Header(name, value) => r.meta.headers.as_deref().is_some_and(|hs| {
                hs.iter().any(|h| {
                    h.key == *name
                        && value
                            .as_deref()
                            .is_none_or(|v| h.value.as_deref() == Some(v))
                })
            }),
        };
        hit != self.negated
    }
}

/// Incremental filter: every term must match. Runs within a time budget per
/// frame so the UI never blocks on 1M records.
pub struct Filter {
    terms: Vec<Term>,
    /// Positive key/value text terms, for highlighting values.
    highlight: Option<regex::bytes::Regex>,
    pub scanned: usize,
    pub matches: Vec<u32>,
}

impl Filter {
    pub fn new(terms: Vec<Term>) -> Self {
        let patterns: Vec<String> = terms
            .iter()
            .filter(|t| !t.negated && matches!(t.field, Field::Any | Field::Value))
            .filter_map(|t| t.re.as_ref().map(|re| re.as_str().to_string()))
            .collect();
        let highlight = (!patterns.is_empty())
            .then(|| regex::bytes::Regex::new(&format!("(?:{})", patterns.join(")|(?:"))).ok())
            .flatten();
        Self {
            terms,
            highlight,
            scanned: 0,
            matches: Vec::new(),
        }
    }

    pub fn is_active(&self) -> bool {
        !self.terms.is_empty()
    }

    /// What to highlight in values.
    pub fn regex(&self) -> Option<&regex::bytes::Regex> {
        self.highlight.as_ref()
    }

    /// Scans more records; returns true when it caught up with the store.
    pub fn advance(&mut self, store: &Store, budget: Duration) -> bool {
        if self.terms.is_empty() {
            self.scanned = store.len();
            return true;
        }
        let deadline = Instant::now() + budget;
        while self.scanned < store.len() {
            let end = (self.scanned + 4096).min(store.len());
            for ix in self.scanned..end {
                let r = store.get(ix).expect("in range");
                if self.terms.iter().all(|t| t.matches(&r)) {
                    self.matches.push(ix as u32);
                }
            }
            self.scanned = end;
            if Instant::now() >= deadline {
                break;
            }
        }
        self.scanned == store.len()
    }
}

/// Fuzzy match (subsequence, bonuses for word starts and runs). Returns a score
/// and the matched characters' byte offsets (char boundaries). Matching is per
/// Unicode character with simple case folding, so `ünï`, `ÜNÏ` and `主题` work.
pub fn fuzzy(needle: &str, hay: &str) -> Option<(i32, Vec<usize>)> {
    if needle.is_empty() {
        return Some((0, Vec::new()));
    }
    let fold = |c: char| c.to_lowercase().next().unwrap_or(c);
    let mut positions = Vec::with_capacity(needle.len());
    let mut score = 0i32;
    let mut chars = hay.char_indices().enumerate();
    let mut before: Option<char> = None;
    let mut prev: Option<usize> = None;
    for nc in needle.chars() {
        let nc = fold(nc);
        let mut found = None;
        for (ci, (bi, hc)) in chars.by_ref() {
            let prior = before.replace(hc);
            if fold(hc) == nc {
                found = Some((ci, bi, prior));
                break;
            }
        }
        let (ci, bi, prior) = found?;
        let word_start = prior.is_none_or(|c| matches!(c, '.' | '-' | '_' | '/' | ' '));
        score += 1;
        if word_start {
            score += 8;
        }
        match prev {
            Some(p) if p + 1 == ci => score += 5,
            Some(p) => score -= ((ci - p) as i32).min(6),
            None => {}
        }
        prev = Some(ci);
        positions.push(bi);
    }
    if positions.first() == Some(&0) {
        score += 6;
    }
    score -= (hay.len() as i32) / 8;
    Some((score, positions))
}

/// Human count: 950, 12.3k, 1.2M. Exact below 10 000; scaling and rounding are
/// shared with the TUI (`999_999` is `1.0M`, never `1000.0k`).
pub fn human_count(n: u64) -> String {
    if n < 10_000 {
        return n.to_string();
    }
    kaf_core::units::scaled(n as f64, 1000.0, &["", "k", "M", "B", "T"], "")
}

/// Binary size, formatted by the shared `kaf_core::units` like the CLI and TUI.
pub fn human_bytes(n: u64) -> String {
    kaf_core::units::binary_size(n)
}

#[cfg(test)]
mod tests {
    use super::*;
    use kaf_core::client::Bytes;

    #[test]
    fn store_roundtrip_and_filter() {
        let mut s = Store::default();
        let mut b = Batch::with_capacity(2, 64);
        b.push(1, 0, 0, Some(b"k1"), Some(b"hello"), None);
        b.push(2, 1, 0, None, Some(b"World"), None);
        s.append(b);
        let mut b = Batch::with_capacity(1, 64);
        b.push(3, 0, 1, Some(b"k3"), None, None);
        s.append(b);
        assert_eq!(s.get(1).unwrap().value, Some(&b"World"[..]));
        assert_eq!(s.get(2).unwrap().key, Some(&b"k3"[..]));
        assert!(s.get(2).unwrap().value.is_none());
        let run = |q: &str| {
            let mut f = Filter::new(Term::parse_all(q).unwrap());
            assert!(f.advance(&s, Duration::from_secs(1)));
            f.matches
        };
        assert_eq!(run("world"), [1]);
        assert_eq!(run("World"), [1]);
        assert!(run("WORLD").is_empty());
        assert_eq!(run("k:k"), [0, 2]);
        assert_eq!(run("-k:k1"), [1, 2]);
        assert!(run("key=k").is_empty());
        assert_eq!(run("key=k3"), [2]);
        assert_eq!(run("v~^h.l+o$"), [0]);
        assert_eq!(run("value:o k:k"), [0]);
        // No terms: everything is visible, nothing is a match list.
        assert!(run("").is_empty());
    }

    #[test]
    fn filter_terms() {
        let mut s = Store::default();
        let mut b = Batch::with_capacity(3, 64);
        let h = |k: &str, v: &str| {
            Header::new(k.to_string(), Some(Bytes::copy_from_slice(v.as_bytes())))
        };
        b.push(
            1,
            0,
            0,
            None,
            Some(b"a"),
            Some(vec![h("source", "checkout"), h("x", "")].into()),
        );
        b.push(
            2,
            0,
            1,
            None,
            Some(b"b"),
            Some(vec![h("source", "backoffice")].into()),
        );
        b.push(3, 0, 2, None, Some(b"two words"), None);
        s.append(b);
        let run = |q: &str| {
            let mut f = Filter::new(Term::parse_all(q).unwrap());
            f.advance(&s, Duration::from_secs(1));
            f.matches
        };
        assert_eq!(run("h:source"), [0, 1]);
        assert_eq!(run("h:source=checkout"), [0]);
        assert_eq!(run("-h:source"), [2]);
        assert_eq!(run(r#"v:"two words""#), [2]);
        assert_eq!(run("two words"), [2]);
        for bad in ["h:", "h:=x", "v~(", "key:", "h~x"] {
            assert!(Term::parse(bad).is_err(), "{bad}");
        }
        // Unknown prefixes are plain text, not fields.
        assert_eq!(Term::parse("url:http").unwrap().field, Field::Any);
        assert!(Term::parse("-v:x").unwrap().negated);
        assert!(
            Filter::new(Term::parse_all("v:a -v:b k~c").unwrap())
                .regex()
                .is_some()
        );
        assert!(
            Filter::new(Term::parse_all("-v:b h:x").unwrap())
                .regex()
                .is_none()
        );
    }

    #[test]
    fn fuzzy_prefers_word_starts() {
        let (a, _) = fuzzy("oc", "orders.created").unwrap();
        let (b, _) = fuzzy("oc", "toccata").unwrap();
        assert!(a > b);
        assert!(fuzzy("xyz", "orders").is_none());
    }

    #[test]
    fn fuzzy_matches_non_ascii_text() {
        let hay = "qa-g-ünï-主题";
        for needle in ["ünï", "ÜNÏ", "qa-g-ün", "主题", "题", "g-ü主"] {
            assert!(fuzzy(needle, hay).is_some(), "{needle} should match {hay}");
        }
        assert!(fuzzy("ünx", hay).is_none());
        // Positions are char boundaries of the matched characters.
        let (_, pos) = fuzzy("ï主", hay).unwrap();
        assert_eq!(pos.len(), 2);
        for p in pos {
            assert!(hay.is_char_boundary(p));
        }
        assert_eq!(&hay[fuzzy("题", hay).unwrap().1[0]..][..3], "题");
        // ASCII behaviour is unchanged: word-start and run bonuses.
        assert!(fuzzy("oc", "orders.created").unwrap().0 > fuzzy("oc", "toccata").unwrap().0);
        // Case folding of non-ASCII capitals.
        assert!(fuzzy("äö", "ÄÖ").is_some());
    }

    #[test]
    fn humanizes() {
        assert_eq!(human_count(1_234_567), "1.2M");
        assert_eq!(human_count(12_345), "12.3k");
        assert_eq!(human_bytes(3 * 1024 * 1024), "3.0 MiB");
        assert_eq!(human_bytes(1024 * 1024 - 1), "1.0 MiB");
        assert_eq!(human_count(9_999), "9999");
        assert_eq!(human_count(999_999), "1.0M");
    }
}
