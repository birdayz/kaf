//! Record filters for `consume`/`query`: key, headers, value regex.

use regex::bytes::Regex;

use super::{Record, RecordError};

/// A `--header` filter: `key:value` matches a header with that key and
/// value; `key` alone matches when the header is present.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeaderFilter {
    pub key: String,
    pub value: Option<Vec<u8>>,
}

impl HeaderFilter {
    pub fn parse(s: &str) -> Result<Self, RecordError> {
        let (key, value) = match s.split_once(':') {
            Some((k, v)) => (k, Some(v.as_bytes().to_vec())),
            None => (s, None),
        };
        if key.is_empty() {
            return Err(RecordError::Invalid(format!(
                "invalid header filter {s:?}: expected key:value or key"
            )));
        }
        Ok(Self {
            key: key.to_string(),
            value,
        })
    }

    fn matches(&self, r: &Record) -> bool {
        r.headers.iter().any(|h| {
            h.key == self.key
                && match &self.value {
                    None => true,
                    Some(v) => h.value.as_deref() == Some(v.as_slice()),
                }
        })
    }
}

/// All filters of one consume. A record passes when it passes every filter.
#[derive(Clone, Debug, Default)]
pub struct RecordFilter {
    /// Exact key bytes.
    pub key: Option<Vec<u8>>,
    /// Every filter must match some header (audit C4: kaf 0.2 required every
    /// *header* to match a filter, so records with extra headers never did).
    pub headers: Vec<HeaderFilter>,
    /// Regex over the value bytes or its decoded form.
    pub grep: Option<Regex>,
}

impl RecordFilter {
    pub fn is_empty(&self) -> bool {
        self.key.is_none() && self.headers.is_empty() && self.grep.is_none()
    }

    pub fn grep(pattern: &str) -> Result<Regex, RecordError> {
        Regex::new(pattern).map_err(|e| RecordError::Invalid(format!("invalid --grep regex: {e}")))
    }

    /// Whether `r` passes. `decoded_value` is the value's decoded text (e.g.
    /// JSON from Avro) for `--grep`, if a decoder produced one.
    pub fn matches(&self, r: &Record, decoded_value: Option<&str>) -> bool {
        if let Some(k) = &self.key
            && r.key.as_deref() != Some(k.as_slice())
        {
            return false;
        }
        if !self.headers.iter().all(|f| f.matches(r)) {
            return false;
        }
        if let Some(re) = &self.grep {
            let raw = r.value.as_deref().is_some_and(|v| re.is_match(v));
            let decoded = decoded_value.is_some_and(|d| re.is_match(d.as_bytes()));
            if !raw && !decoded {
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::record::{Bytes, Header, TimestampType};

    fn rec(headers: Vec<Header>) -> Record {
        Record {
            topic: "t".into(),
            partition: 0,
            offset: 0,
            timestamp: 0,
            timestamp_type: TimestampType::Create,
            headers,
            key: Some(Bytes::from_static(b"k")),
            value: Some(Bytes::from_static(b"hello world")),
        }
    }

    fn h(k: &str, v: &str) -> Header {
        Header::new(k, Some(Bytes::copy_from_slice(v.as_bytes())))
    }

    #[test]
    fn header_filters_fixed_semantics() {
        let f = RecordFilter {
            headers: vec![HeaderFilter::parse("type:order").unwrap()],
            ..Default::default()
        };
        // audit C4: extra headers don't prevent a match.
        assert!(f.matches(&rec(vec![h("type", "order"), h("trace", "x")]), None));
        assert!(!f.matches(&rec(vec![h("type", "refund")]), None));
        assert!(!f.matches(&rec(vec![]), None));
        let both = RecordFilter {
            headers: vec![
                HeaderFilter::parse("a:1").unwrap(),
                HeaderFilter::parse("b").unwrap(),
            ],
            ..Default::default()
        };
        assert!(both.matches(&rec(vec![h("b", ""), h("a", "1")]), None));
        assert!(!both.matches(&rec(vec![h("a", "1")]), None));
        assert!(HeaderFilter::parse(":x").is_err());
        assert_eq!(
            HeaderFilter::parse("k:v:w").unwrap().value.as_deref(),
            Some(&b"v:w"[..])
        );
    }

    #[test]
    fn key_and_grep() {
        let r = rec(vec![]);
        let key = |k: &str| RecordFilter {
            key: Some(k.as_bytes().to_vec()),
            ..Default::default()
        };
        assert!(key("k").matches(&r, None));
        assert!(!key("x").matches(&r, None));
        let grep = |p: &str| RecordFilter {
            grep: Some(RecordFilter::grep(p).unwrap()),
            ..Default::default()
        };
        assert!(grep("wor.d").matches(&r, None));
        assert!(!grep("^world").matches(&r, None));
        assert!(grep("decoded").matches(&r, Some("{\"decoded\":1}")));
        assert!(RecordFilter::grep("(").is_err());
    }
}
