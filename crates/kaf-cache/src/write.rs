//! Appending to a segment (RFC 0010 "Write-through append").
//!
//! The data file and its indexes are written with plain appends; nothing a
//! reader may rely on is published until the partition's `extents.idx` is
//! atomically replaced (see `partition.rs`). A crash in between leaves
//! unreferenced bytes at the end of a segment (or a whole unreferenced
//! segment), which later writers detect and avoid (`resume` returns `None`) or
//! overwrite by starting a fresh segment.

use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};

use crate::error::{Error, IoContext, Result};
use crate::frame::{FrameView, NewRecord};
use crate::segment::{
    INDEX_INTERVAL, KIX_HEADER, KIX_MAGIC, KIX_SORTED, Maps, file_name, key_hash, open_append,
    set_private,
};

const FLUSH_BYTES: usize = 4 << 20;

pub(crate) struct SegWriter {
    dir: PathBuf,
    pub(crate) base: i64,
    data: File,
    oix: File,
    tix: File,
    kix: File,
    /// Bytes of the data file already written.
    len: u64,
    buf: Vec<u8>,
    oix_buf: Vec<u8>,
    tix_buf: Vec<u8>,
    kix_buf: Vec<u8>,
    since_index: u64,
    indexed_any: bool,
    max_ts: i64,
    /// Offset of the last record written; `None` for an empty segment.
    pub(crate) last_offset: Option<i64>,
    /// Bytes written to the data file by this writer (for budget accounting).
    pub(crate) written: u64,
}

fn open_path(dir: &Path, base: i64, ext: &str, create_new: bool) -> Result<(File, PathBuf)> {
    let path = dir.join(file_name(base, ext));
    let f = open_append(&path, create_new).at(&path)?;
    Ok((f, path))
}

impl SegWriter {
    /// Creates segment `base`, replacing unreferenced leftovers with that base.
    pub(crate) fn create(dir: &Path, base: i64) -> Result<Self> {
        for ext in ["seg", "oix", "tix", "kix"] {
            let p = dir.join(file_name(base, ext));
            match fs::remove_file(&p) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e).at(&p),
            }
        }
        let (data, _) = open_path(dir, base, "seg", true)?;
        let (oix, _) = open_path(dir, base, "oix", true)?;
        let (tix, _) = open_path(dir, base, "tix", true)?;
        let (mut kix, kpath) = open_path(dir, base, "kix", true)?;
        let mut header = [0u8; KIX_HEADER];
        header[..4].copy_from_slice(KIX_MAGIC);
        kix.write_all(&header).at(&kpath)?;
        Ok(Self {
            dir: dir.to_path_buf(),
            base,
            data,
            oix,
            tix,
            kix,
            len: 0,
            buf: Vec::new(),
            oix_buf: Vec::new(),
            tix_buf: Vec::new(),
            kix_buf: Vec::new(),
            since_index: 0,
            indexed_any: false,
            max_ts: i64::MIN,
            last_offset: None,
            written: 0,
        })
    }

    /// Reopens segment `base` for appending if its files are intact (every
    /// byte of the data file belongs to a valid frame, indexes are whole,
    /// key index not sealed); `None` means "do not append here".
    pub(crate) fn resume(dir: &Path, base: i64) -> Result<Option<Self>> {
        let maps = match Maps::open(dir, base) {
            Ok(m) => m,
            Err(_) => return Ok(None),
        };
        let data_len = maps.data.len();
        let kix = maps.kix.as_slice();
        let healthy_indexes = maps.oix.len().is_multiple_of(8)
            && maps.tix.len().is_multiple_of(16)
            && kix.len() >= KIX_HEADER
            && (kix.len() - KIX_HEADER).is_multiple_of(8)
            && maps.kix_flags().is_some_and(|f| f & KIX_SORTED == 0);
        if !healthy_indexes {
            return Ok(None);
        }
        let start = maps.seek_pos(i64::MAX);
        let mut pos = start;
        let mut last_offset = None;
        let mut max_ts = if maps.tix.len() >= 16 {
            let n = maps.tix.len() / 16;
            let e = &maps.tix.as_slice()[(n - 1) * 16..(n - 1) * 16 + 8];
            i64::from_le_bytes(e.try_into().unwrap_or([0; 8]))
        } else {
            i64::MIN
        };
        let mut prev = i64::MIN;
        while let Some(f) = FrameView::parse(maps.data.as_slice(), pos) {
            if f.offset() <= prev {
                return Ok(None);
            }
            prev = f.offset();
            max_ts = max_ts.max(f.timestamp());
            last_offset = Some(f.offset());
            pos += f.frame_len();
        }
        if pos != data_len {
            return Ok(None);
        }
        let indexed_any = maps.oix.len() >= 8;
        let since_index = if indexed_any { (pos - start) as u64 } else { 0 };
        drop(maps);
        let (data, _) = open_path(dir, base, "seg", false)?;
        let (oix, _) = open_path(dir, base, "oix", false)?;
        let (tix, _) = open_path(dir, base, "tix", false)?;
        let (kix, _) = open_path(dir, base, "kix", false)?;
        Ok(Some(Self {
            dir: dir.to_path_buf(),
            base,
            data,
            oix,
            tix,
            kix,
            len: data_len as u64,
            buf: Vec::new(),
            oix_buf: Vec::new(),
            tix_buf: Vec::new(),
            kix_buf: Vec::new(),
            since_index,
            indexed_any,
            max_ts,
            last_offset,
            written: 0,
        }))
    }

    /// Whether the next record, at `offset`, should go to a new segment.
    pub(crate) fn should_roll(&self, offset: i64, limit: u64) -> bool {
        self.len + self.buf.len() as u64 >= limit || u32::try_from(offset - self.base).is_err()
    }

    pub(crate) fn push(&mut self, rec: &NewRecord<'_>) -> Result<()> {
        let rel = u32::try_from(rec.offset - self.base).map_err(|_| {
            Error::Invalid(format!("offset {} out of range for segment", rec.offset))
        })?;
        if self.last_offset.is_some_and(|l| rec.offset <= l) {
            return Err(Error::Invalid(format!(
                "records must be appended in ascending offset order (got {} after {:?})",
                rec.offset, self.last_offset
            )));
        }
        let pos = self.len + self.buf.len() as u64;
        let n = rec.encode(&mut self.buf)? as u64;
        self.max_ts = self.max_ts.max(rec.timestamp);
        if (!self.indexed_any || self.since_index >= INDEX_INTERVAL)
            && let Ok(pos32) = u32::try_from(pos)
        {
            self.oix_buf.extend_from_slice(&rel.to_le_bytes());
            self.oix_buf.extend_from_slice(&pos32.to_le_bytes());
            self.tix_buf.extend_from_slice(&self.max_ts.to_le_bytes());
            self.tix_buf.extend_from_slice(&rec.offset.to_le_bytes());
            self.since_index = 0;
            self.indexed_any = true;
        }
        self.since_index += n;
        if let Some(k) = rec.key {
            self.kix_buf.extend_from_slice(&key_hash(k).to_le_bytes());
            self.kix_buf.extend_from_slice(&rel.to_le_bytes());
        }
        self.last_offset = Some(rec.offset);
        if self.buf.len() >= FLUSH_BYTES {
            self.flush()?;
        }
        Ok(())
    }

    /// Writes buffered data, then the indexes (data first: an index entry
    /// never points past the end of the data file).
    pub(crate) fn flush(&mut self) -> Result<()> {
        let dir = self.dir.clone();
        let p = |ext: &str| dir.join(file_name(self.base, ext));
        if !self.buf.is_empty() {
            self.data.write_all(&self.buf).at(&p("seg"))?;
            self.len += self.buf.len() as u64;
            self.written += self.buf.len() as u64;
            self.buf.clear();
        }
        if !self.oix_buf.is_empty() {
            self.oix.write_all(&self.oix_buf).at(&p("oix"))?;
            self.oix_buf.clear();
        }
        if !self.tix_buf.is_empty() {
            self.tix.write_all(&self.tix_buf).at(&p("tix"))?;
            self.tix_buf.clear();
        }
        if !self.kix_buf.is_empty() {
            self.kix.write_all(&self.kix_buf).at(&p("kix"))?;
            self.written += self.kix_buf.len() as u64;
            self.kix_buf.clear();
        }
        Ok(())
    }

    /// Flushes and replaces the key index with a sorted copy (atomic rename).
    pub(crate) fn seal(mut self) -> Result<()> {
        self.flush()?;
        let path = self.dir.join(file_name(self.base, "kix"));
        let raw = fs::read(&path).at(&path)?;
        if raw.len() < KIX_HEADER {
            return Ok(());
        }
        let mut entries: Vec<(u32, u32)> = raw[KIX_HEADER..]
            .as_chunks::<8>()
            .0
            .iter()
            .map(|e| {
                (
                    u32::from_le_bytes([e[0], e[1], e[2], e[3]]),
                    u32::from_le_bytes([e[4], e[5], e[6], e[7]]),
                )
            })
            .collect();
        entries.sort_unstable();
        let mut out = Vec::with_capacity(KIX_HEADER + entries.len() * 8);
        out.extend_from_slice(KIX_MAGIC);
        out.push(KIX_SORTED);
        out.extend_from_slice(&[0, 0, 0]);
        for (h, r) in entries {
            out.extend_from_slice(&h.to_le_bytes());
            out.extend_from_slice(&r.to_le_bytes());
        }
        write_atomic(&path, &out)
    }
}

/// Writes `bytes` to `path` through a temporary file and a rename.
pub(crate) fn write_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    let tmp = path.with_extension(format!("tmp{}", std::process::id()));
    let mut opts = fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    set_private(&mut opts);
    let mut f = opts.open(&tmp).at(&tmp)?;
    f.write_all(bytes).at(&tmp)?;
    drop(f);
    fs::rename(&tmp, path).at(path)
}
