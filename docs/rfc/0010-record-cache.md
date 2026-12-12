# RFC 0010: Record cache and huge datasets

- Status: Implemented (see "Implementation notes" for what differs from this draft)
- Created: 2026-12-08
- Depends on: RFC 0003 (browse model), RFC 0009

## Summary

Browsing, seeking and searching records must stay snappy on topics with hundreds of
millions of records, thousands of partitions and gigabytes of data. kaf gets a local,
**disk-backed record cache keyed by cluster / topic / partition / offset**, built
like Kafka's own log: append-only segment files with sparse offset and timestamp
indexes, read through `mmap` so the **OS page cache** does the caching. Hot ranges
are served from memory without kaf holding them; cold ranges are a page fault away;
missing ranges are fetched from Kafka in large chunks and written through.

Every front end benefits: the TUI and app scroll and jump anywhere instantly, "find
next match" and key lookups avoid refetching, `kaf consume`/`query`/`group peek`
can serve repeated reads locally, and the MCP server answers `get_record` and
nearby reads without broker round trips.

## Goals

- Scrolling anywhere in a 100M-record topic: visible rows in < 16 ms when cached,
  < 200 ms when fetched (local broker).
- Seek by offset or timestamp to any position: < 50 ms cached.
- Key lookup (`query`, TUI find by key) on a cached partition: < 10 ms; value search
  (substring/regex) over cached data at ≥ 1 GB/s per core.
- Memory use independent of topic size: the process holds windows and indexes, not
  records. 100M cached records must not mean 100M records in RAM.
- Correct: never shows a record that differs from what Kafka holds at that offset in
  the same log lineage; stale cases are detected or clearly marked.

## Non-goals

- A general Kafka replica, offline mode beyond "show what's cached" (possible later).
- Caching across machines or sharing caches between users.

## Storage layout

```
$XDG_CACHE_HOME/kaf/records/                     (macOS: ~/Library/Caches/kaf, Windows: %LOCALAPPDATA%)
  <cluster-id>/                                  Kafka cluster ID (not the config name)
    <topic-id>/                                  topic UUID; a recreated topic gets a new dir
      meta.json                                  topic name, partition count, created, last access
      <partition>/
        extents.idx                              cached offset ranges [start, end) + leader epochs
        <base-offset>.seg                        record data, append-only
        <base-offset>.oix                        sparse offset index (relative offset → file position)
        <base-offset>.tix                        sparse timestamp index (max timestamp → offset)
        <base-offset>.kix                        key index (key hash → offsets), built on write
```

- Directories `0700`, files `0600`. The cache holds message data: treat it like the
  data itself (see Security).
- Clusters without a topic ID (Kafka < 2.8) fall back to `<name>@<creation-probe>`
  plus validation (below).

### Segment format

Records are stored **decompressed** in kaf's own frame format so they can be
scanned in place (search) and addressed without decompressing whole batches:

```
frame := len:u32 | offset:i64 | timestamp:i64 | ts_type:u8 | leader_epoch:i32
         | producer_id:i64 | flags:u8 (control, transactional)
         | key_len:i32 (-1 = null) | key | value_len:i32 (-1 = null) | value
         | header_count:u16 | (hkey_len:u16 | hkey | hval_len:i32 | hval)*
```

Segments roll at 64 MiB. Indexes are fixed-width arrays (binary search on mmap).
Gaps (compacted-away offsets) are naturally represented by absent offsets inside an
extent. Optional segment compression (zstd, per 1 MiB block) for cold segments is a
later optimization; the default favors scan speed.

### Extents

Kafka offsets in a partition are immutable *within a log lineage*. kaf only writes
contiguous fetched ranges, recorded as extents `[start, end)` with the leader epoch
range observed. A read for offsets inside an extent is a cache hit; anything else is
fetched (whole missing sub-ranges, rounded up to fetch-size boundaries) and the new
extent merged.

## Correctness

| Situation | Handling |
|-----------|----------|
| Topic deleted and recreated | new topic ID → new directory; old one evicted |
| Retention / DeleteRecords moved the log start | cached records below log start are still shown when requested explicitly, marked "deleted from broker"; default views start at log start |
| Compaction removed records | cache may hold records since compacted away; views over compacted topics re-validate extents older than the topic's `min.compaction.lag.ms` on access and mark records not present on the broker |
| Unclean leader election / log truncation (offsets reused with different data) | every extent stores leader epochs; on first access per session, kaf validates the newest cached epoch with `OffsetForLeaderEpoch` (as Kafka consumers do, KIP-101/320) and drops extents past the divergence point |
| Transactions | frames keep producer ID and control flags; aborted transaction ranges from fetch responses are stored per extent, so `read_committed` views are computed locally |
| Different isolation levels | stored data is read_uncommitted plus abort markers; both views are derived from it |
| Partition count grows | new partitions get new directories; existing ones unaffected |
| Cluster ID changes (cluster rebuilt) | different directory |

Any validation failure falls back to fetching; the cache never fails a read that
Kafka could serve.

## Size budget and eviction

- Global budget (default 2 GiB, `cache.max-size` in config, `KAF_CACHE_MAX`), plus
  optional per-cluster budgets. Eviction by whole segment, least recently accessed
  first (access time tracked in an in-memory table, persisted lazily).
- `kaf cache ls` (usage per cluster/topic), `kaf cache clear [-c CLUSTER] [TOPIC]`,
  `kaf cache warm TOPIC [--from …] [--partitions …]` (prefetch a range for fast
  offline browsing).

## Concurrency

Several kaf processes (TUI, CLI, MCP, app) may share the cache. Per-partition
advisory file lock for writers; readers are lock-free (append-only segments, indexes
and `extents.idx` replaced atomically by rename). A reader that loses a race simply
re-reads the extents file.

## Access layer (`kaf-cache` crate)

```rust
let cache = RecordCache::open(cache_dir, budget)?;               // shared, cheap clone
let part = cache.partition(&cluster_id, topic_id, partition)?;   // PartitionCache
part.get(offset) -> Option<RecordRef<'_>>                        // zero-copy view into mmap
part.range(start..end) -> impl Iterator<Item = RecordRef<'_>>
part.missing(start..end) -> Vec<Range<i64>>                      // what to fetch
part.append(batch_from_fetch)                                    // write-through
part.seek_time(ts) -> Option<i64>
part.find_key(key) -> impl Iterator<Item = i64>
part.scan(range, &Matcher) -> impl Iterator<Item = i64>          // memchr / regex over values
```

`kaf-core` adds a **cached reader** on top: `CachedTopic::window(position, n)`
returns n records around a position (offset per partition, or a time-ordered merged
view across partitions via k-way merge on timestamp indexes), fetching missing
ranges with read-ahead, and emitting updates as live data arrives.

## Front-end integration

- **TUI / app browse model** (`kaf-core::browse`): the record table becomes a
  virtual window over `CachedTopic`; the in-memory `RecordBuffer` only holds the
  decoded rows around the viewport (decoded values via an in-memory LRU, since
  Schema Registry decoding is CPU-bound). Scrollbar positions map to offsets (per
  partition) or time (merged view). Search ("find next/previous", filters) runs
  cache-first, then fetches ahead in large parallel chunks per partition, streaming
  matches and progress.
- **CLI**: `consume`/`query`/`group peek` read through the cache when enabled
  (`--cache auto|on|off`; default `auto` = on for interactive TTY sessions and
  `query`, off for unbounded `-f` pipelines to avoid filling the cache); never
  changes output. `query -k` uses the key index.
- **MCP**: `get_record`, `consume` near cached positions served locally; results
  say `"source": "cache" | "broker"`. A plain read or a read that completes
  even one broker data fetch reports `"broker"`, including a mix of cached and
  fresh batches. A cache-backed read with no completed data fetch reports
  `"cache"`: metadata requests and fetches cancelled at the deadline do not count.

## Security

- Opt-out per cluster (`cache: false`) and globally; clusters marked `read-only`
  are cached normally; clusters with `cache: false` never touch disk.
- Default **on** only for interactive browsing (TUI/app); CLI default per `--cache
  auto` above. `kaf config add` asks once whether to cache data for a cluster on
  managed clouds (default yes for local/dev, asked for others).
- Files are owner-only; `kaf cache clear` removes all data for a cluster; removing a
  cluster from the config offers to clear its cache.
- Encryption at rest is out of scope (use disk encryption); documented.

## Huge datasets beyond records

The same bar applies elsewhere; these are verified by scale tests:

- 10k+ topics: `kaf topics`, TUI topic list, MCP `list_topics` (metadata only,
  pagination, no per-topic describe fan-out unless requested).
- Topics with 1000+ partitions: describe, watermarks, lag (batched ListOffsets per
  leader), partition tables virtualized in TUI/app.
- 5k+ consumer groups and groups with 10k+ partitions: list with lag computed in
  batches with bounded concurrency; streaming output.
- Large records (up to `max.message.bytes`, e.g. 10 MB): previews truncated, detail
  view lazy, no quadratic rendering.

How this is implemented (and verified by `tests/scale`, numbers in
`docs/performance.md` "Scale"):

- **Watermarks in lists.** `Client::topic_watermark_sums` puts the partitions of many
  topics into a few large ListOffsets requests (the engine splits them per leader),
  at most four in flight. The TUI topic list fetches watermarks for every topic up to
  500 topics; above that only for the rows in view ±100 (the whole list when the
  filter leaves ≤ 300). The view tells the session which topics those are
  (`Request::Marks`) and the list refetches when the set gains a topic, so scrolling
  fills in records and throughput within one poll without a fan-out storm. (This
  replaces the earlier "no watermarks above 2000 topics" cut-off.)
- **Group lists.** `topic lag`/`topic describe` fetch each group's own commits instead
  of naming every partition of the topic for every group; the TUI polls group lists
  above 500 groups every 30 s instead of 5 s.
- **MCP.** `list_topics`, `list_groups`, `list_schemas`, `describe_topic` (partitions) and
  `describe_group` (partition offsets) are paginated (`limit`/`cursor`); lists nested in
  a response are capped (100 groups by lag, 100 members) with totals over everything.
  `get_record` takes `max_value_bytes`. Responses stay under the 1 MiB cap.
- **Views.** The topic list builds only the visible rows (like the message list). Other
  lists build all rows; a frame of 5000 groups / 13 000 group offsets is measured in a
  test and must stay under a second even in a debug build.

## Testing

- Unit/property tests: frame codec, indexes, extent merging, eviction, concurrent
  readers/writers (multiple processes), crash safety (kill during append → no
  corrupt reads).
- Correctness tests against real brokers: topic recreation, DeleteRecords, compaction,
  transactions (read_committed view from cache equals broker), simulated truncation
  (validation via OffsetForLeaderEpoch with a fake epoch history).
- Scale benchmarks (local broker, low priority): 50M-record topic, 1000-partition
  topic, 10k topics, 5k groups; numbers recorded in docs/performance.md.

## Open questions

1. Default budget (2 GiB) and default-on scope.
2. Cache decoded (Schema Registry) values on disk too, or memory only (proposed)?
3. Offline browsing mode (no broker) for cached data: 2.x?

## Implementation notes

What was built, and where it departs from the draft above (each departure has a
reason; the code references this section).

**Crates.** `kaf-cache` (storage engine, no Kafka), `kaf-core::cache`
(`CachedTopic`, windows, search, `ViewWindow`, `RecordSource`, settings),
`kaf-client` additions (`topic_identity`, `cluster_id`, `epoch_end_offsets`,
`next_batch_with_epochs`, `positions`, `plan_consume`/`open_stream`). The only `unsafe`
is in `kaf-cache/src/mmap.rs` (one `Mmap::map` call with a written safety
argument). The workspace's `unsafe_code = "forbid"` cannot be lowered per
module, so `kaf-cache` declares its own lints (`unsafe_code = "deny"`, same
clippy set) instead of `workspace = true`.

**Segment format.** As specified, plus a CRC-32 trailer per frame (point reads
verify it, scans skip it) so a torn or rotted record is a cache miss instead of
wrong data. `.oix` entries are `(rel offset u32, position u32)`; `.tix` entries
`(running max timestamp, offset)`; the key index stores `(hash32, rel offset)`,
appended unsorted while a segment is written and sorted (atomic rename) when it
rolls. Hits are always verified against the frame, so index collisions or stale
entries cost time, never correctness.

**Crash safety without truncation.** Files are never truncated or modified in
place (that is what makes `mmap` safe): writers append data, then indexes, and
publish by atomically replacing `extents.idx`. Bytes beyond what the extents
vouch for are ignored. A writer only appends to a segment whose every byte is a
valid frame and whose last record lies inside the extent it continues;
otherwise it starts a new segment whose base is the **start of the range being
written** (so a stale record from an abandoned tail can never shadow it) and
removes unreferenced segments inside that range. A range fetched without any
record gets an empty segment at its start when an older segment still holds
records there (after `forget`, a truncation or an eviction), and offsets after
the range that a replaced segment used to serve are uncovered **before** the
replacement so a failed write cannot leave them pointing at the wrong file.
Surviving indexes still mark segment boundaries until repaired or evicted.
A reader checks that the extents file did not change while it listed segments
and their identities. After four inconsistent snapshots it fetches from the
broker instead of trusting mismatched files. A reader's `Seg` is bound to one data file
(device/inode): a segment replaced under the same base is remapped, never served
from the old map, and live segments are remapped when a data or index file has
grown (key and time lookups included; a torn map tail is rescanned from the last
frame boundary). A covered segment that cannot be opened is skipped, never the
end of the range: `RangeIter::unavailable()`, `Matches::unavailable()`,
`try_find_key` and `try_seek_time` report what could not be read, including
coverage lost to a concurrent eviction since planning. `CachedTopic::read`, the
cached stream, search and time seeks forget those ranges (best effort) and fetch
them from the broker, which also writes them back; a covered record is never
skipped. A data file shorter than its index (emptied or truncated) is
unavailable, not an empty segment; indexes are mapped before the data, so the
data map always covers what the indexes reference. Tested by killing writer
processes (`SIGKILL`) at random points.

**Isolation levels (deviation).** The Kafka client library behind `kaf-client`
does not expose aborted-transaction ranges, control batches or producer IDs, so
"store read_uncommitted plus abort markers and derive both views" is not
possible. Instead the cache keeps one store per isolation level
(`<partition>/` and `<partition>/committed/`), each holding exactly what a
consumer at that level returned, with its own extents. Frames keep the
`producer_id`/flags fields (written as unknown) for a later change.

**Validation.** Per session and partition, before the first read, the newest
cached leader epoch is checked with `OffsetForLeaderEpoch`; extents from the
divergence point (or from the first offset of an epoch the broker no longer
knows) are dropped. Failures to validate keep the cache (the broker may not
support the API), as the cache never fails a read. Tested against a real
broker with a fake epoch history.

**Compaction (deviation).** Instead of re-validating and marking records "not
on the broker", a topic with `cleanup.policy=compact` forgets its coverage at
the first access of each session and refetches. That keeps views identical to
the broker at the cost of cross-session reuse for compacted topics; diffing an
extent against the broker is future work.

**Topics without a topic ID (Kafka < 2.8; deviation).** Not cached (no
`<name>@<probe>` directories): without an ID a recreated topic cannot be told
apart safely.

**Eviction.** LRU by whole segment. Access times live in memory
(`Seg::last_access`), are merged into a per-store `access.json` when a handle
is dropped, and fall back to the segment's mtime. Eviction runs after writes
(at most every `min(max(budget/16, 1 MiB), 64 MiB)` written), brings the cache
to 90% of the budget, forgets the evicted segment's coverage up to the next
segment (including a known-empty tail, which an older segment could otherwise
answer for) and unlinks its files; stores locked by a writer are skipped.

**Settings.** (MCP and the TUI take them from the config they were started with, so
`--config` is honored; `KAF_CACHE=off` disables the cache there.) `cache.max-size` (bytes or `2GiB`) and `cache.dir` in the config,
`cache: false` per cluster, env `KAF_CACHE_MAX`, `KAF_CACHE_DIR`, `KAF_CACHE`, and the
global `--cache auto|on|off`. `auto` is on for `query`, `group peek` and `consume`
to a terminal, off for `consume` into a pipe and for `-f`. A cluster with
`cache: false` never touches the disk. Per-cluster budgets and the `kaf config
add` prompt are not implemented.

**Front ends.**

- CLI: `consume`/`query`/`group peek` read through `RecordSource` (cache-first,
  missing ranges fetched in chunks and written through). A cached read gives each
  partition a batch in turn (2000 cached records or 8192 offsets fetched), like a
  consumer's polls interleave them; `query -k` answers cached
  ranges from the key index. `kaf cache ls|clear|warm`.
- MCP: `consume` and `get_record` go through the cache and report
  `"source": "cache" | "broker"`.
- Browse model: `kaf_core::cache::ViewWindow` is the virtual window: stateless
  loads around a record, the start/end, a time or a rank fraction (`WindowLoad`
  with the rank of its first row and the topic's size), find next/previous over
  the whole topic, merged-by-time or single partition, and a decoded-row LRU
  (`RowCache`). The merged view reads about `n / partitions` records per
  partition (doubling a partition's list only when the merge runs dry).
- TUI message browser (`kaf-tui`, `msgs.rs` is its session half): the UI holds
  only a viewport buffer (two windows of 240 rows), never the topic. Near the
  buffer's edges it asks the session to recentre the window on the selected
  record; `g`/`G`, the seek prompt (`oldest`, `newest`, `1234`, `P:1234`, a time) and
  the scrollbar (click or drag; the thumb is the viewport's rank among all
  records) jump anywhere. The live tail is a separate stream (on its own
  connection: it long-polls, and sharing the window's connection made every
  window load wait for it in 500 ms steps) written through to the cache.
  `/` + `n`/`N` find a match in the buffer at once and otherwise search the whole
  topic from the selected record: cache-first, uncached ranges fetched in
  rounds over all partitions at once, progress in the status line, `esc`
  cancels, wrapping around once. Find compares raw key/value bytes,
  case-insensitively (schema-encoded binary values are not searched by their
  decoded text). The merged order is by (timestamp, partition, offset); with
  non-monotonic timestamps or very uneven partitions the "next" match can
  differ from the strict next one by the skew within one search round. The
  demo still streams into a plain buffer.
- Scrollbar position in the merged view positions every partition at the same
  fraction of its own offsets, so the thumb and the rank agree exactly; for
  partitions that fill unevenly the window lands near, not at, that point in
  time.
- Search (`CachedTopic::search`): cached ranges are scanned in place (key
  index, `memmem` with a window prefilter, regex or predicate), uncached ranges are
  fetched in 50k-offset chunks and matched on the fly; matches and progress stream out
  per partition, 4 partitions at a time.

**Open issues.** See the report in the change that introduced this section:
compacted topics refetch per session; `read_committed` is a separate store; no
per-cluster budgets; no offline mode; whole-topic find searches bytes, not decoded text.
