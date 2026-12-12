//! The record cache as the front ends use it (RFC 0010).
//!
//! `kaf-cache` is the storage engine; this module adds Kafka: cache-first
//! reads that fetch what is missing ([`CachedTopic`]), windows over a topic,
//! cache-first search with streamed matches, and the settings that decide
//! whether the cache is used at all.

mod search;
mod settings;
mod stream;
mod topic;
mod view;
mod window;

pub use search::{Direction, SearchEvent, SearchPattern, SearchProgress, SearchSpec};
pub use settings::{CacheMode, CacheSettings, cache_for_cluster, default_dir, parse_size};
pub use stream::{RecordSource, cached_consume, cached_ranges};
pub use topic::{
    CacheStats, CachedTopic, FETCH_CHUNK, LiveWriter, StatsSnapshot, WarmProgress, divergence,
};
pub use view::{RowCache, ViewMode, ViewWindow, WindowLoad};
pub use window::MergeCursor;

pub use kaf_cache::{Field, RecordCache, TopicUsage};

/// Helpers for tests that need to seed a cache directly.
#[doc(hidden)]
pub mod testing {
    pub use super::topic::append_records as append;
}
