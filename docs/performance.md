# Performance

## Scale

How kaf behaves on huge clusters (RFC 0010 "Huge datasets beyond records"):
10 000 topics, a 1000- and a 2000-partition topic, 5000 consumer groups, a group over
13 000 partitions, 1 000 000-record and 10 MB-record topics, 5000 schema subjects.

### Fixture

```sh
tests/scale/setup.sh setup    [kafka|redpanda|HOST:PORT]   # ~2 min + broker topic creation (~25 topics/s)
tests/scale/setup.sh schemas  [REGISTRY_URL]               # 5000 subjects (default :18081)
tests/scale/setup.sh members  [kafka|redpanda]             # foreground: 20 live group members
tests/scale/setup.sh teardown [kafka|redpanda] [REGISTRY_URL]
```

Sizes are environment variables (`SCALE_TOPICS`, `SCALE_GROUPS`, `SCALE_MILLION`,
`SCALE_P1000`, `SCALE_P2000`, `SCALE_MEMBERS`, `SCALE_SUBJECTS`). Everything is named
`scale-*`; the tool is `crates/kaf-client/examples/scale_fixture.rs`. Disk: about 1 GB on
the broker. CreateTopics returns before the broker has built every log, so `setup` waits
until all topics show up in metadata.

Redpanda note: the shared Redpanda used for development refuses new partitions
("FD limit") beyond a few hundred, so the full fixture only runs on Kafka there; on
Redpanda the registry (5000 subjects) and the read paths were exercised on what fits.

### Method

Debug build (`cargo build`, i.e. slower than a release build for CPU-bound parts),
Apache Kafka 4.1 in Docker on the same machine (a single broker, so no
per-leader fan-out benefit; round trips are ~0 ms, so request-count fixes are
understated). Wall time and peak RSS of one `kaf` process, stdout to a pipe. The user was
gaming at the same time: treat numbers as ±30%.

### Results

| Command (fixture) | Before | After |
|---|---|---|
| `topics` (10 132 topics), table / json / jsonl / name / tsv / yaml | 0.7–0.9 s, 68 MB | unchanged |
| `topics 'scale-t-0001*'` | 0.7 s | unchanged |
| `topic describe` 1000 partitions | 16.0 s, 1096 MB | 2.3 s, 98 MB |
| `topic describe` 2000 partitions | 28.6 s, 2128 MB | 2.2 s, 99 MB |
| `topic lag` 1000 partitions, 5000 groups | 17.9 s, 1096 MB | 2.0 s, 97 MB |
| `topic describe` small topic (lists groups) | 2.95 s | 1.9 s |
| `groups` (5037) / `groups --lag` | 0.7 s / 3.1 s, 125 MB | unchanged |
| `group describe` (13 000 partitions) | 1.0 s, 89 MB | unchanged |
| `group commit` 2000 partitions (plan + apply) | 0.3 s | unchanged |
| `group commit` / `delete-offsets`, 5000 topics | 1.8 s / 1.7 s | 0.6 s / 0.3 s (1 metadata request instead of 5000) |
| `topic partition-check` 2000 partitions | 7.1 s | 2.6 s |
| `topic partition-check` 1000 partitions | 1.5 s | 0.8 s |
| `consume -l 5` on 6 partitions | never finished, 100 % CPU | 0.17 s |
| `consume` 1M records (value / json / jsonl) | 13.7 / 26.3 / 28.9 s, 72 MB | unchanged (streams, RSS flat) |
| `consume --grep` over 1M records | 14.1 s | unchanged |
| `query -k` (1 partition / all) | 2.3 s / 13.5 s | unchanged |
| `consume` 10 MB record (value / json / pretty / raw) | 0.2–1.0 s, < 110 MB | unchanged |
| `produce` 1M stdin lines | 19 s, 58 MB | unchanged |
| `produce -n 1000000` (one line repeated) | 11.7 s, 852 MB | 12.6 s, 63 MB |
| `schemas` / `schema ls` (5045 subjects), all formats | 1.0–1.2 s, 48 MB | unchanged |
| `doctor` | 0.6 s | unchanged |
| completion of topic names, 10k topics | – | 0.63 s cold, 23 ms cached (30 s TTL) |

MCP (same fixture): `list_topics` 0.3–0.6 s, 25 KB per default page; `list_groups` 0.04 s;
`describe_topic` 2000 partitions 2.1 s (300 KB → 31 KB per page of 200);
`describe_group` over 13 000 partitions failed with "result is 1.8 MB, over the 1 MiB
limit" and now answers in 0.7 s with 200 offsets per page (32 KB) and totals; `consume`
of 500 records 0.06 s; `get_record` of a 10 MB value is refused with a hint (use
`max_value_bytes`).

TUI (headless, `cargo test -p kaf-tui`): one frame of 20 000 topics ~ the visible rows
only; 5000 groups 42 ms, 5000 subjects 9 ms, 2000 partitions 20 ms, 13 000 group offsets
82 ms (debug build; each is asserted < 1 s). The topic list asks for watermarks of the
visible rows only above 500 topics (`Request::Marks`).

### What was fixed

- **Per-group partition lists** in `topic lag`/`topic describe`/MCP: every group was asked
  for all partitions of the topic (5000 × 2000 entries encoded and decoded).
  Now each group is asked for what it has committed.
- **O(P²) end-of-stream check** per poll in `RecordStream` (assignment cloned and searched
  per partition): `partition-check`, `consume` of wide topics.
- **`consume -l N` with several partitions never finished**: finishing a partition left its
  fetched records buffered, which filled the engine's buffer cap and stopped fetching
  for all partitions. The buffer is now dropped when a partition finishes.
- **One metadata request** to validate the topics of a commit/reset/delete-offsets plan
  (was one per topic: 5000 round trips on a remote cluster).
- **`produce -n`** expanded the whole repeat into memory.
- **TUI**: topic watermarks above 2000 topics were skipped entirely; now batched
  ListOffsets for the visible rows. Topic rows are virtualized. Group lists above 500
  groups poll every 30 s.
- **MCP**: `describe_group`/`describe_topic` paginate and cap nested lists.

### Not measured / open

- Release-build numbers, remote (high-latency) clusters, and multi-broker leader
  batching were not measured; the single local broker hides per-leader fan-out effects.
- Redpanda could not take the wide topics (see above).
- Timeouts: the 30 s default request timeout was enough for 10k topics / 5k groups on the
  local broker; slower brokers were not tried.
- `consume` of a record over 1 MB prints it whole by design (`-o raw` is a straight copy);
  only the TUI and MCP truncate previews.

## Record cache

Measured with `crates/kaf-core/examples/cache_scale.rs` (release build) against the
local single-broker Kafka 4.1 (`localhost:9092`) on the dev machine while it was in
use for other things (so treat as ballpark). Topic: 24,000,000 records over 12
partitions, key `user-N` (100k distinct), ~75-byte JSON values (1.87 GB on the broker,
`retention.ms=-1`). Produced at ~450–520k records/s. Deleted afterwards, with the cache.

| What (RFC 0010 goal)                                  | Result                                              |
|-------------------------------------------------------|-----------------------------------------------------|
| Cold window: 40 rows at a random offset, fetched (<200 ms) | p50 4.6 ms, p95 6.2 ms (2048-offset chunk, local broker) |
| Warm everything (12 parallel streams)                 | 24.0M records in 24 s ≈ 983k records/s              |
| Cache size                                            | 2.78 GiB, 125 B/record (frame overhead ~50 B + key/value + indexes) |
| Warm window: 40 rows at a random offset (<16 ms)      | p50 0.20 ms, p99 0.42 ms, max 0.61 ms               |
| Merged (time-ordered) jump to a random time (<50 ms)  | p50 18 ms, p99 33 ms (12 partitions, timestamp indexes) |
| Scrollbar jump, merged                                | p50 20 ms, p99 34 ms                                |
| Merged scroll by 20 rows                              | p50 4.3 ms, p99 5.7 ms                              |
| Key lookup via key index, all 12 partitions (<10 ms per partition) | p50 19 ms, p95 22 ms total (≈1.6 ms per partition; 240 hits per key) |
| Value search, substring (≥1 GB/s per core)            | 9.4 GB/s on one core (memmem window prefilter)      |
| Value search, regex                                   | 2.3 GB/s on one core                                |
| Value search, substring, 12 partitions in parallel    | 22 GB/s (2.78 GB in 0.12 s; data in the page cache)  |
| Process memory (RSS) after warming and browsing       | 85 MiB (includes mapped pages touched; the record data is the OS page cache's, not the heap's) |

Notes and caveats:

- All "warm" numbers are with the cache files in the OS page cache (they had just been
  written). Reading after a reboot is limited by the disk; not measured.
- Jump/scroll times of the *merged* view are dominated by reading n records from each of
  the 12 partitions (it merges per-partition lists); a single-partition window is the
  0.2 ms row.
- The cold number is for a local broker; remote clusters add their round trip.
- The TUI itself was not measured at this size: its message browser keeps decoded rows in a
  100k-row buffer (see RFC 0010 "Implementation notes"), so its memory is bounded by that
  capacity, not by the topic, but it is not a viewport-sized window yet.
- The correctness tests against real brokers (recreate, DeleteRecords, transactions,
  simulated truncation via a fake epoch history, compaction, windows, search) are in
  `crates/kaf-core/tests/cache_live.rs`; the storage engine's randomized model tests,
  multi-process and SIGKILL tests are in `crates/kaf-cache/tests/`.
