//! Searching cached records in place (RFC 0010: value search at >= 1 GB/s).
//!
//! Substring searches run `memchr::memmem` over whole segment windows and only
//! parse the frames that contain a hit; regexes and predicates look at one
//! frame at a time.

use std::sync::Arc;

use memchr::memmem::Finder;

use crate::frame::FrameView;

/// What part of a record a [`Matcher`] looks at.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Field {
    Key,
    Value,
    KeyOrValue,
}

type Predicate = dyn Fn(&FrameView<'_>) -> bool + Send + Sync;

#[derive(Clone)]
enum Kind {
    Substring {
        needle: Arc<[u8]>,
        finder: Arc<Finder<'static>>,
    },
    Regex(regex::bytes::Regex),
    Predicate(Arc<Predicate>),
}

/// A match condition over cached records.
#[derive(Clone)]
pub struct Matcher {
    kind: Kind,
    field: Field,
}

impl std::fmt::Debug for Matcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kind = match &self.kind {
            Kind::Substring { .. } => "substring",
            Kind::Regex(_) => "regex",
            Kind::Predicate(_) => "predicate",
        };
        write!(f, "Matcher({kind}, {:?})", self.field)
    }
}

impl Matcher {
    /// Records whose `field` contains `needle` (an empty needle matches every
    /// record that has the field).
    pub fn substring(needle: &[u8], field: Field) -> Self {
        Self {
            kind: Kind::Substring {
                needle: needle.into(),
                finder: Arc::new(Finder::new(needle).into_owned()),
            },
            field,
        }
    }

    pub fn regex(re: regex::bytes::Regex, field: Field) -> Self {
        Self {
            kind: Kind::Regex(re),
            field,
        }
    }

    /// Any condition over the whole frame (decoded-value filters, headers, ...).
    pub fn predicate(f: impl Fn(&FrameView<'_>) -> bool + Send + Sync + 'static) -> Self {
        Self {
            kind: Kind::Predicate(Arc::new(f)),
            field: Field::KeyOrValue,
        }
    }

    pub fn matches(&self, f: &FrameView<'_>) -> bool {
        let test = |b: Option<&[u8]>| -> bool {
            let Some(b) = b else { return false };
            match &self.kind {
                Kind::Substring { finder, .. } => finder.find(b).is_some(),
                Kind::Regex(re) => re.is_match(b),
                Kind::Predicate(_) => false,
            }
        };
        match (&self.kind, self.field) {
            (Kind::Predicate(p), _) => p(f),
            (_, Field::Key) => test(f.key()),
            (_, Field::Value) => test(f.value()),
            (_, Field::KeyOrValue) => test(f.key()) || test(f.value()),
        }
    }

    /// The substring finder, when the memmem prefilter applies.
    pub(crate) fn prefilter(&self) -> Option<(&Finder<'static>, usize, Field)> {
        match &self.kind {
            Kind::Substring { needle, finder } if !needle.is_empty() => {
                Some((finder, needle.len(), self.field))
            }
            _ => None,
        }
    }
}

/// Offsets of matching records among the frames of `data[start..end]`
/// (frame-aligned) whose offset is in `lo..hi`, appended to `out`. Returns
/// `true` when it stopped at a frame at or past `hi`.
pub(crate) fn scan_window(
    data: &[u8],
    start: usize,
    end: usize,
    lo: i64,
    hi: i64,
    m: &Matcher,
    out: &mut Vec<i64>,
) -> bool {
    let end = end.min(data.len());
    if let Some((finder, n, field)) = m.prefilter() {
        return scan_substring(data, start, end, lo, hi, finder, n, field, out);
    }
    let mut pos = start;
    while pos < end {
        let Some(f) = FrameView::parse(data, pos) else {
            return true;
        };
        if f.offset() >= hi {
            return true;
        }
        if f.offset() >= lo && m.matches(&f) {
            out.push(f.offset());
        }
        pos += f.frame_len();
    }
    false
}

#[allow(clippy::too_many_arguments)]
fn scan_substring(
    data: &[u8],
    start: usize,
    end: usize,
    lo: i64,
    hi: i64,
    finder: &Finder<'static>,
    n: usize,
    field: Field,
    out: &mut Vec<i64>,
) -> bool {
    let hay = &data[start..end];
    let mut cursor = start;
    let mut from = 0usize;
    let mut last = i64::MIN;
    while from < hay.len() {
        let Some(i) = finder.find(&hay[from..]) else {
            return false;
        };
        let hit = start + from + i;
        from += i + 1;
        // The frame containing the hit.
        let (f, fpos) = loop {
            let Some(f) = FrameView::parse(data, cursor) else {
                return true;
            };
            let fend = cursor + f.frame_len();
            if fend <= hit {
                cursor = fend;
                if cursor >= end {
                    return false;
                }
                continue;
            }
            break (f, cursor);
        };
        if f.offset() >= hi {
            return true;
        }
        if f.offset() < lo || f.offset() == last {
            continue;
        }
        let inside = |span: Option<(usize, usize)>| {
            span.is_some_and(|(s, e)| hit >= fpos + 4 + s && hit + n <= fpos + 4 + e)
        };
        let ok = match field {
            Field::Key => inside(f.key_span()),
            Field::Value => inside(f.value_span()),
            Field::KeyOrValue => inside(f.key_span()) || inside(f.value_span()),
        };
        if ok {
            out.push(f.offset());
            last = f.offset();
            // Nothing else in this frame can add a match: resume after it.
            from = from.max(cursor + f.frame_len() - start);
        }
    }
    false
}
