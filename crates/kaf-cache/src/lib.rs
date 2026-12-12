//! kaf's disk-backed record cache (RFC 0010).
//!
//! Append-only segment files with sparse offset/timestamp indexes and a key
//! index, read through `mmap` so the OS page cache does the caching. See
//! `docs/rfc/0010-record-cache.md` and the module docs of `partition` for the
//! concurrency and crash-safety protocol.

mod cache;
mod error;
mod extents;
mod frame;
mod mmap;
mod partition;
mod scan;
mod segment;
mod write;

pub use cache::{DEFAULT_BUDGET, EvictionReport, Isolation, RecordCache, TopicMeta, TopicUsage};
pub use error::{Error, Result};
pub use extents::{Extent, Extents, NewestEpoch};
pub use frame::{
    FLAG_CONTROL, FLAG_TRANSACTIONAL, FrameView, HeaderRef, NewHeader, NewRecord, TimestampKind,
};
pub use partition::{
    AppendStats, KeyMatches, Matches, Missing, PartitionCache, RangeIter, RecordRef,
};
pub use scan::{Field, Matcher};
pub use segment::{INDEX_INTERVAL, SEGMENT_BYTES};
