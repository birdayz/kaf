//! Segment files and their sparse indexes (RFC 0010 "Segment format").
//!
//! A segment `<base>.seg` holds frames in ascending offset order. Next to it:
//!
//! - `.oix`: sparse offset index, fixed 8-byte entries
//!   `(offset - base: u32, file position: u32)`, one per ~4 KiB of data.
//! - `.tix`: sparse timestamp index, 16-byte entries
//!   `(max timestamp so far: i64, offset: i64)`, written with every `.oix` entry.
//! - `.kix`: key index. An 8-byte header (`KIX1`, flags, 3 pad bytes) and
//!   8-byte entries `(key hash: u32, offset - base: u32)`. Appended unsorted
//!   while the segment is the write target; sorted by hash (flag bit 0) when
//!   the segment is sealed. Flag bit 1 means "incomplete" (offsets too far
//!   apart for 32-bit relative offsets): readers scan instead.
//!
//! Index entries are advisory: readers verify against the frames, so a stale
//! or torn index costs time, never correctness.

use std::fs::{File, Metadata, OpenOptions};
use std::io;
use std::path::Path;

use crate::error::{Error, IoContext, Result};
use crate::frame::FrameView;
use crate::mmap::Map;

/// Segments roll after this many bytes.
pub const SEGMENT_BYTES: u64 = 64 << 20;
/// One sparse index entry per this many data bytes.
pub const INDEX_INTERVAL: u64 = 4096;

pub(crate) const KIX_MAGIC: &[u8; 4] = b"KIX1";
pub(crate) const KIX_HEADER: usize = 8;
pub(crate) const KIX_SORTED: u8 = 1;
pub(crate) const KIX_INCOMPLETE: u8 = 2;

pub(crate) fn file_name(base: i64, ext: &str) -> String {
    format!("{base:020}.{ext}")
}

pub(crate) fn key_hash(key: &[u8]) -> u32 {
    // FNV-1a, folded. Stable across versions and platforms (it is persisted).
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in key {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0000_0100_0000_01b3);
    }
    ((h >> 32) ^ h) as u32
}

/// Identity of a file (not of its path): changes when the file is unlinked and
/// recreated under the same name, which `SegWriter::create` does when it
/// replaces a segment of the same base (audit/review F7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct FileId {
    #[cfg(unix)]
    dev: u64,
    #[cfg(unix)]
    ino: u64,
    #[cfg(not(unix))]
    created: Option<std::time::SystemTime>,
}

impl FileId {
    pub(crate) fn of(m: &Metadata) -> Self {
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            Self {
                dev: m.dev(),
                ino: m.ino(),
            }
        }
        #[cfg(not(unix))]
        {
            Self {
                created: m.created().ok(),
            }
        }
    }
}

/// The identity of the data file of segment `base`, if it exists.
pub(crate) fn segment_id(dir: &Path, base: i64) -> Option<FileId> {
    std::fs::metadata(dir.join(file_name(base, "seg")))
        .ok()
        .map(|m| FileId::of(&m))
}

/// The mapped files of one segment.
#[derive(Debug)]
pub(crate) struct Maps {
    pub base: i64,
    /// Identity of the mapped data file (taken from the open handle, so it
    /// always describes the very file that is mapped).
    pub id: Option<FileId>,
    pub data: Map,
    pub oix: Map,
    pub tix: Map,
    pub kix: Map,
}

fn open_map(dir: &Path, base: i64, ext: &str, required: bool) -> Result<Map> {
    let path = dir.join(file_name(base, ext));
    match File::open(&path) {
        Ok(f) => Map::open(&f).at(&path),
        Err(e) if !required && e.kind() == io::ErrorKind::NotFound => Ok(Map::empty()),
        Err(e) => Err(e).at(&path),
    }
}

fn open_data(dir: &Path, base: i64) -> Result<(Map, Option<FileId>)> {
    let path = dir.join(file_name(base, "seg"));
    let f = File::open(&path).at(&path)?;
    let id = f.metadata().ok().map(|m| FileId::of(&m));
    Ok((Map::open(&f).at(&path)?, id))
}

impl Maps {
    /// Opens the files of segment `base`. The indexes are opened **before**
    /// the data: writers append data first, so the data map always covers
    /// everything the index maps point at. An index entry that points past
    /// the data (a truncated or emptied data file) is an error, never a
    /// silently shorter segment.
    pub(crate) fn open(dir: &Path, base: i64) -> Result<Self> {
        let oix = open_map(dir, base, "oix", false)?;
        let tix = open_map(dir, base, "tix", false)?;
        let kix = open_map(dir, base, "kix", false)?;
        let (data, id) = open_data(dir, base)?;
        let m = Self {
            base,
            id,
            data,
            oix,
            tix,
            kix,
        };
        if let Some(n) = m.oix_len().checked_sub(1)
            && m.oix_entry(n).1 >= m.data.len()
        {
            return Err(Error::Corrupt(format!(
                "{}: the index points past the end of the data ({} bytes)",
                dir.join(file_name(base, "seg")).display(),
                m.data.len()
            )));
        }
        Ok(m)
    }

    fn oix_len(&self) -> usize {
        self.oix.len() / 8
    }

    fn oix_entry(&self, i: usize) -> (i64, usize) {
        let b = &self.oix.as_slice()[i * 8..i * 8 + 8];
        let rel = u32::from_le_bytes([b[0], b[1], b[2], b[3]]);
        let pos = u32::from_le_bytes([b[4], b[5], b[6], b[7]]);
        (self.base + i64::from(rel), pos as usize)
    }

    /// File position of the last index entry at or before `target` (0 if none).
    pub(crate) fn seek_pos(&self, target: i64) -> usize {
        let (mut lo, mut hi) = (0, self.oix_len());
        while lo < hi {
            let mid = (lo + hi) / 2;
            if self.oix_entry(mid).0 <= target {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo == 0 { 0 } else { self.oix_entry(lo - 1).1 }
    }

    /// A lower bound for the offset of the first record at or after file
    /// position `pos` (a frame boundary or the start of a torn frame): one past
    /// the last frame that ends at or before `pos`, at least `floor`.
    pub(crate) fn next_offset_before(&self, pos: usize, floor: i64) -> i64 {
        let (mut lo, mut hi) = (0, self.oix_len());
        while lo < hi {
            let mid = (lo + hi) / 2;
            if self.oix_entry(mid).1 <= pos {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        let (mut at, mut next) = if lo == 0 {
            (0, floor)
        } else {
            let (off, p) = self.oix_entry(lo - 1);
            (p, off)
        };
        let data = self.data.as_slice();
        while at < pos {
            let Some(f) = FrameView::parse(data, at) else {
                break;
            };
            next = f.offset() + 1;
            at += f.frame_len();
        }
        next.max(floor)
    }

    /// Frames starting at file position `pos`, stopping at the first frame
    /// whose offset is `>= limit` or that does not parse.
    pub(crate) fn frames(&self, pos: usize, limit: i64) -> Frames<'_> {
        Frames {
            data: self.data.as_slice(),
            pos,
            limit,
        }
    }

    /// The frame of the first record with offset `>= target` and `< limit`.
    pub(crate) fn first_at_or_after(
        &self,
        target: i64,
        limit: i64,
    ) -> Option<(usize, FrameView<'_>)> {
        self.frames(self.seek_pos(target), limit)
            .find(|(_, f)| f.offset() >= target)
    }

    /// The frame with exactly offset `target`.
    pub(crate) fn find(&self, target: i64) -> Option<(usize, FrameView<'_>)> {
        self.first_at_or_after(target, target.saturating_add(1))
    }

    fn tix_len(&self) -> usize {
        self.tix.len() / 16
    }

    fn tix_entry(&self, i: usize) -> (i64, i64) {
        let b = &self.tix.as_slice()[i * 16..i * 16 + 16];
        let ts = i64::from_le_bytes(b[..8].try_into().unwrap_or([0; 8]));
        let off = i64::from_le_bytes(b[8..].try_into().unwrap_or([0; 8]));
        (ts, off)
    }

    /// A lower bound for the position of the first record with timestamp
    /// `>= ts`: the timestamp index entry just before the first one whose
    /// running maximum reaches `ts`.
    pub(crate) fn time_hint_pos(&self, ts: i64) -> usize {
        let n = self.tix_len();
        let (mut lo, mut hi) = (0, n);
        while lo < hi {
            let mid = (lo + hi) / 2;
            if self.tix_entry(mid).0 < ts {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        if lo == 0 {
            0
        } else {
            self.seek_pos(self.tix_entry(lo - 1).1)
        }
    }

    pub(crate) fn kix_flags(&self) -> Option<u8> {
        let b = self.kix.as_slice();
        (b.len() >= KIX_HEADER && &b[..4] == KIX_MAGIC).then(|| b[4])
    }

    /// Offsets whose key hashes to `hash`, ascending. `None` when the key
    /// index cannot answer (missing or incomplete): scan frames instead.
    pub(crate) fn key_candidates(&self, hash: u32) -> Option<Vec<i64>> {
        let flags = self.kix_flags()?;
        if flags & KIX_INCOMPLETE != 0 {
            return None;
        }
        let b = &self.kix.as_slice()[KIX_HEADER..];
        let n = b.len() / 8;
        let entry = |i: usize| -> (u32, u32) {
            let e = &b[i * 8..i * 8 + 8];
            (
                u32::from_le_bytes([e[0], e[1], e[2], e[3]]),
                u32::from_le_bytes([e[4], e[5], e[6], e[7]]),
            )
        };
        let mut out = Vec::new();
        if flags & KIX_SORTED != 0 {
            let (mut lo, mut hi) = (0, n);
            while lo < hi {
                let mid = (lo + hi) / 2;
                if entry(mid).0 < hash {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            let mut i = lo;
            while i < n && entry(i).0 == hash {
                out.push(self.base + i64::from(entry(i).1));
                i += 1;
            }
        } else {
            for i in 0..n {
                let (h, rel) = entry(i);
                if h == hash {
                    out.push(self.base + i64::from(rel));
                }
            }
        }
        out.sort_unstable();
        out.dedup();
        Some(out)
    }
}

/// Iterator over the frames of a segment.
pub(crate) struct Frames<'a> {
    data: &'a [u8],
    pos: usize,
    limit: i64,
}

impl Frames<'_> {
    /// Where iteration stopped: the end of the data, a frame at or past the
    /// limit, or a frame that does not parse.
    pub(crate) fn pos(&self) -> usize {
        self.pos
    }
}

impl<'a> Iterator for Frames<'a> {
    type Item = (usize, FrameView<'a>);

    fn next(&mut self) -> Option<Self::Item> {
        let f = FrameView::parse(self.data, self.pos)?;
        if f.offset() >= self.limit {
            return None;
        }
        let at = self.pos;
        self.pos += f.frame_len();
        Some((at, f))
    }
}

/// Opens `path` for appending, creating it with mode 0600.
pub(crate) fn open_append(path: &Path, create_new: bool) -> io::Result<File> {
    let mut o = OpenOptions::new();
    o.append(true);
    if create_new {
        o.create_new(true);
    } else {
        o.create(true);
    }
    set_private(&mut o);
    o.open(path)
}

#[cfg(unix)]
pub(crate) fn set_private(o: &mut OpenOptions) {
    use std::os::unix::fs::OpenOptionsExt;
    o.mode(0o600);
}

#[cfg(not(unix))]
pub(crate) fn set_private(_: &mut OpenOptions) {}
