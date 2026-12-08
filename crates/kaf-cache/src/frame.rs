//! The record frame (RFC 0010 "Segment format").
//!
//! ```text
//! frame := len:u32 | offset:i64 | timestamp:i64 | ts_type:u8 | leader_epoch:i32
//!          | producer_id:i64 | flags:u8
//!          | key_len:i32 (-1 = null) | key | value_len:i32 (-1 = null) | value
//!          | header_count:u16 | (hkey_len:u16 | hkey | hval_len:i32 | hval)*
//!          | crc:u32
//! ```
//!
//! Integers are little-endian. `len` counts every byte after itself, including
//! the trailing CRC-32 of the body (everything between `len` and `crc`). The
//! CRC is not in the RFC's first draft: it makes torn writes and bit rot
//! detectable per record (checked by point reads, skipped by scans).

use crate::error::{Error, Result};

const FIXED: usize = 8 + 8 + 1 + 4 + 8 + 1;
const MIN_BODY: usize = FIXED + 4 + 4 + 2 + 4;

/// Frame flag: the record is a transaction control record.
pub const FLAG_CONTROL: u8 = 1;
/// Frame flag: the record is part of a transaction.
pub const FLAG_TRANSACTIONAL: u8 = 2;

/// Who set a record's timestamp.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum TimestampKind {
    #[default]
    Create,
    LogAppend,
}

/// A header to store.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NewHeader<'a> {
    pub key: &'a [u8],
    pub value: Option<&'a [u8]>,
}

/// A record to append to the cache.
#[derive(Clone, Copy, Debug)]
pub struct NewRecord<'a> {
    pub offset: i64,
    pub timestamp: i64,
    pub timestamp_kind: TimestampKind,
    /// `-1` when unknown.
    pub leader_epoch: i32,
    /// `-1` when unknown.
    pub producer_id: i64,
    pub flags: u8,
    pub key: Option<&'a [u8]>,
    pub value: Option<&'a [u8]>,
    pub headers: &'a [NewHeader<'a>],
}

impl<'a> NewRecord<'a> {
    /// A record with the common defaults (create time, no epoch, no headers).
    pub fn new(
        offset: i64,
        timestamp: i64,
        key: Option<&'a [u8]>,
        value: Option<&'a [u8]>,
    ) -> Self {
        Self {
            offset,
            timestamp,
            timestamp_kind: TimestampKind::Create,
            leader_epoch: -1,
            producer_id: -1,
            flags: 0,
            key,
            value,
            headers: &[],
        }
    }

    /// Appends the encoded frame to `out`; returns its length.
    pub fn encode(&self, out: &mut Vec<u8>) -> Result<usize> {
        if self.headers.len() > usize::from(u16::MAX) {
            return Err(Error::Invalid(format!(
                "record {} has {} headers; at most 65535 can be cached",
                self.offset,
                self.headers.len()
            )));
        }
        let key_len = self.key.map_or(0, <[u8]>::len);
        let value_len = self.value.map_or(0, <[u8]>::len);
        let headers_len: usize = self
            .headers
            .iter()
            .map(|h| 2 + h.key.len() + 4 + h.value.map_or(0, <[u8]>::len))
            .sum();
        let body = FIXED + 4 + key_len + 4 + value_len + 2 + headers_len;
        let len = u32::try_from(body + 4)
            .ok()
            .filter(|&l| l < i32::MAX as u32)
            .ok_or_else(|| {
                Error::Invalid(format!("record {} is too large to cache", self.offset))
            })?;
        let start = out.len();
        out.reserve(body + 8);
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(&self.offset.to_le_bytes());
        out.extend_from_slice(&self.timestamp.to_le_bytes());
        out.push(match self.timestamp_kind {
            TimestampKind::Create => 0,
            TimestampKind::LogAppend => 1,
        });
        out.extend_from_slice(&self.leader_epoch.to_le_bytes());
        out.extend_from_slice(&self.producer_id.to_le_bytes());
        out.push(self.flags);
        push_bytes(out, self.key);
        push_bytes(out, self.value);
        for h in self.headers {
            let hk = u16::try_from(h.key.len()).map_err(|_| {
                Error::Invalid(format!(
                    "record {} has a header key over 64 KiB",
                    self.offset
                ))
            })?;
            let _ = hk;
        }
        out.extend_from_slice(&(self.headers.len() as u16).to_le_bytes());
        for h in self.headers {
            out.extend_from_slice(&(h.key.len() as u16).to_le_bytes());
            out.extend_from_slice(h.key);
            push_bytes(out, h.value);
        }
        let crc = crc32fast::hash(&out[start + 4..]);
        out.extend_from_slice(&crc.to_le_bytes());
        Ok(out.len() - start)
    }
}

fn push_bytes(out: &mut Vec<u8>, b: Option<&[u8]>) {
    match b {
        // Lengths were checked against i32 in `encode`; header values are
        // bounded by the frame length check too.
        Some(b) => {
            out.extend_from_slice(&(b.len() as i32).to_le_bytes());
            out.extend_from_slice(b);
        }
        None => out.extend_from_slice(&(-1i32).to_le_bytes()),
    }
}

/// Where the variable parts of a validated frame are; lets an owning handle
/// rebuild a [`FrameView`] without parsing again.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Layout {
    len: usize,
    key: Option<(usize, usize)>,
    value: Option<(usize, usize)>,
    headers_at: usize,
}

/// A validated, borrowed view of one frame in a segment.
#[derive(Clone, Copy, Debug)]
pub struct FrameView<'a> {
    /// Bytes after `len`, including the CRC.
    body: &'a [u8],
    key: Option<(usize, usize)>,
    value: Option<(usize, usize)>,
    headers_at: usize,
}

impl<'a> FrameView<'a> {
    /// Parses the frame starting at `pos` of `data`; `None` when it does not
    /// fit or its lengths are inconsistent.
    pub fn parse(data: &'a [u8], pos: usize) -> Option<Self> {
        let len_end = pos.checked_add(4)?;
        let len = u32::from_le_bytes(data.get(pos..len_end)?.try_into().ok()?) as usize;
        if len < MIN_BODY {
            return None;
        }
        let body = data.get(len_end..len_end.checked_add(len)?)?;
        let payload = len - 4;
        let (key, mut at) = field(body, FIXED, payload)?;
        let (value, next) = field(body, at, payload)?;
        at = next;
        if at + 2 > payload {
            return None;
        }
        Some(Self {
            body,
            key,
            value,
            headers_at: at,
        })
    }

    pub(crate) fn layout(&self) -> Layout {
        Layout {
            len: self.body.len(),
            key: self.key,
            value: self.value,
            headers_at: self.headers_at,
        }
    }

    /// Rebuilds the view of a frame at `pos` that was validated earlier against
    /// the same `data`.
    pub(crate) fn from_layout(data: &'a [u8], pos: usize, l: Layout) -> Self {
        Self {
            body: &data[pos + 4..pos + 4 + l.len],
            key: l.key,
            value: l.value,
            headers_at: l.headers_at,
        }
    }

    /// Total bytes of the frame including the length prefix.
    pub fn frame_len(&self) -> usize {
        self.body.len() + 4
    }

    pub fn offset(&self) -> i64 {
        i64::from_le_bytes(array(self.body, 0))
    }

    pub fn timestamp(&self) -> i64 {
        i64::from_le_bytes(array(self.body, 8))
    }

    pub fn timestamp_kind(&self) -> TimestampKind {
        if self.body[16] == 1 {
            TimestampKind::LogAppend
        } else {
            TimestampKind::Create
        }
    }

    /// `-1` when the record had no leader epoch.
    pub fn leader_epoch(&self) -> i32 {
        i32::from_le_bytes(array(self.body, 17))
    }

    pub fn producer_id(&self) -> i64 {
        i64::from_le_bytes(array(self.body, 21))
    }

    pub fn flags(&self) -> u8 {
        self.body[29]
    }

    pub fn is_control(&self) -> bool {
        self.flags() & FLAG_CONTROL != 0
    }

    pub fn key(&self) -> Option<&'a [u8]> {
        self.key.map(|(s, e)| &self.body[s..e])
    }

    pub fn value(&self) -> Option<&'a [u8]> {
        self.value.map(|(s, e)| &self.body[s..e])
    }

    /// Byte range of the key within the frame body (offset math for scans).
    pub(crate) fn key_span(&self) -> Option<(usize, usize)> {
        self.key
    }

    pub(crate) fn value_span(&self) -> Option<(usize, usize)> {
        self.value
    }

    /// Headers in wire order. Stops early on a malformed header block (only
    /// possible with a corrupt frame; point reads verify the CRC).
    pub fn headers(&self) -> HeaderIter<'a> {
        let payload = self.body.len() - 4;
        let count = u16::from_le_bytes(array(self.body, self.headers_at));
        HeaderIter {
            body: &self.body[..payload],
            at: self.headers_at + 2,
            left: count,
        }
    }

    pub fn header_count(&self) -> usize {
        usize::from(u16::from_le_bytes(array(self.body, self.headers_at)))
    }

    /// Whether the stored CRC matches the body.
    pub fn verify(&self) -> bool {
        let n = self.body.len() - 4;
        let stored = u32::from_le_bytes(array(self.body, n));
        crc32fast::hash(&self.body[..n]) == stored
    }
}

fn array<const N: usize>(b: &[u8], at: usize) -> [u8; N] {
    let mut out = [0u8; N];
    out.copy_from_slice(&b[at..at + N]);
    out
}

/// Parses `len:i32 | bytes` at `at`; returns the span (body-relative) and the
/// position after it.
#[allow(clippy::type_complexity)]
fn field(body: &[u8], at: usize, payload: usize) -> Option<(Option<(usize, usize)>, usize)> {
    let lenb = body.get(at..at + 4)?;
    let n = i32::from_le_bytes(lenb.try_into().ok()?);
    let start = at + 4;
    if n < 0 {
        return (n == -1).then_some((None, start));
    }
    let end = start.checked_add(n as usize)?;
    (end <= payload).then_some((Some((start, end)), end))
}

/// One header of a frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeaderRef<'a> {
    pub key: &'a [u8],
    pub value: Option<&'a [u8]>,
}

#[derive(Clone, Debug)]
pub struct HeaderIter<'a> {
    body: &'a [u8],
    at: usize,
    left: u16,
}

impl<'a> Iterator for HeaderIter<'a> {
    type Item = HeaderRef<'a>;

    fn next(&mut self) -> Option<HeaderRef<'a>> {
        if self.left == 0 {
            return None;
        }
        self.left -= 1;
        let klen = usize::from(u16::from_le_bytes(
            self.body.get(self.at..self.at + 2)?.try_into().ok()?,
        ));
        let kstart = self.at + 2;
        let key = self.body.get(kstart..kstart + klen)?;
        let (span, next) = field(self.body, kstart + klen, self.body.len())?;
        self.at = next;
        Some(HeaderRef {
            key,
            value: span.map(|(s, e)| &self.body[s..e]),
        })
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_with_nulls_and_headers() {
        let headers = [
            NewHeader {
                key: b"a",
                value: Some(b"1"),
            },
            NewHeader {
                key: b"a",
                value: None,
            },
            NewHeader {
                key: b"",
                value: Some(b""),
            },
        ];
        let rec = NewRecord {
            offset: 1 << 40,
            timestamp: -5,
            timestamp_kind: TimestampKind::LogAppend,
            leader_epoch: 7,
            producer_id: 99,
            flags: FLAG_TRANSACTIONAL,
            key: None,
            value: Some(b""),
            headers: &headers,
        };
        let mut buf = vec![0xAA; 3];
        let n = rec.encode(&mut buf).unwrap();
        let f = FrameView::parse(&buf, 3).unwrap();
        assert_eq!(f.frame_len(), n);
        assert_eq!(f.offset(), 1 << 40);
        assert_eq!(f.timestamp(), -5);
        assert_eq!(f.timestamp_kind(), TimestampKind::LogAppend);
        assert_eq!(f.leader_epoch(), 7);
        assert_eq!(f.producer_id(), 99);
        assert_eq!(f.flags(), FLAG_TRANSACTIONAL);
        assert_eq!(f.key(), None);
        assert_eq!(f.value(), Some(&b""[..]));
        let got: Vec<_> = f.headers().collect();
        assert_eq!(got.len(), 3);
        assert_eq!(got[1].value, None);
        assert_eq!(got[2].value, Some(&b""[..]));
        assert!(f.verify());
    }

    #[test]
    fn truncated_or_corrupt_frames_are_rejected() {
        let rec = NewRecord::new(5, 1, Some(b"k"), Some(b"value"));
        let mut buf = Vec::new();
        rec.encode(&mut buf).unwrap();
        for cut in 0..buf.len() {
            assert!(FrameView::parse(&buf[..cut], 0).is_none(), "cut {cut}");
        }
        let mut bad = buf.clone();
        let last = bad.len() - 6;
        bad[last] ^= 0xFF;
        let f = FrameView::parse(&bad, 0);
        assert!(f.is_none_or(|f| !f.verify()));
    }
}
