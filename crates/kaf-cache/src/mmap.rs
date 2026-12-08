//! The only module of kaf that uses `unsafe` (RFC 0010 "Access layer").
//!
//! `Map` is a read-only memory map of a cache file exposed as a plain `&[u8]`.
//!
//! # Safety argument
//!
//! Mapping a file is unsafe because another party may change the file under
//! the map: truncating it (reads past the new end raise SIGBUS) or rewriting
//! bytes that are being read (a data race). The cache protocol rules both out:
//!
//! - Cache files are **append-only**. Bytes that have been written are never
//!   modified in place. Indexes that need rewriting (`.kix` sealing,
//!   `extents.idx`) are written to a temporary file and **renamed** over the
//!   old one, so an existing map keeps seeing the old inode unchanged.
//! - Files are **never truncated**. A segment with a torn or stale tail (crash
//!   recovery, divergence) is abandoned and left in place; new data goes to a
//!   new segment. Eviction **unlinks** files, which leaves existing maps valid.
//! - Readers only look at byte ranges that were fully written before the
//!   extents file that vouches for them was published (write data, then
//!   indexes, then rename `extents.idx`). They never read the unpublished tail
//!   that a concurrent writer is appending to; reads past the mapped length are
//!   bounds-checked against the slice and trigger a remap instead.
//!
//! The one thing this cannot defend against is a third party (the user,
//! another program) truncating cache files by hand while kaf runs. Cache files
//! are private (mode 0600, in a 0700 directory), documented as such, and
//! `kaf cache clear` is the supported way to remove them.
#![allow(unsafe_code)]

use std::fs::File;
use std::io;

use memmap2::Mmap;

/// A read-only mapping of a file's length at the time of mapping.
#[derive(Debug)]
pub(crate) struct Map {
    // `None` for an empty file (mapping zero bytes is an error on most OSes).
    inner: Option<Mmap>,
}

impl Map {
    pub(crate) fn empty() -> Self {
        Self { inner: None }
    }

    pub(crate) fn open(file: &File) -> io::Result<Self> {
        let len = file.metadata()?.len();
        if len == 0 {
            return Ok(Self::empty());
        }
        // SAFETY: see the module documentation. The file is append-only and
        // never truncated while kaf uses it, and the mapping is read-only.
        let map = unsafe { Mmap::map(file)? };
        Ok(Self { inner: Some(map) })
    }

    pub(crate) fn as_slice(&self) -> &[u8] {
        self.inner.as_deref().unwrap_or(&[])
    }

    pub(crate) fn len(&self) -> usize {
        self.as_slice().len()
    }
}
