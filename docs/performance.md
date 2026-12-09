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

### TUI message browser at 24M records

`crates/kaf-tui/examples/tui_scale.rs` drives the real `App` and a real `Session`
against the local broker and renders into a 200×50 ratatui buffer (no terminal, no
GPU). Topic: 24M records over 12 partitions (as above), release build, cache empty
("cold": every window is fetched) or fully pre-warmed (2.8 GB, "warm").

| Measure | Cold cache | Warm cache |
|---|---|---|
| Open the browser: first rows on screen | 12 ms | 10 ms |
| Frame (render only), idle / scrolling | p50 0.36 / 0.45 ms, p99 0.4 / 0.64 ms | p50 0.36 / 0.48 ms, p99 0.57 / 0.78 ms |
| Key press → handled + rendered (400 `k` presses at 30/s) | p50 0.45 ms, max 0.74 ms | p50 0.49 ms, max 1.3 ms |
| Window requests / stalls while holding `k` for 400 rows | 4 / 0 | 4 / 0 |
| Jump to oldest / `P:OFFSET` / time / newest | 35 / 42 / 11 / 4 ms | 8 / 11 / 8 / 4 ms |
| Scrollbar click anywhere (rank jump) | p50 38 ms, max 41 ms | p50 7 ms, max 8 ms |
| Find next of a rare needle (1 in 1M) across the topic, from the selection | 470–780 ms | 70–106 ms |
| Worst frame while a find ran | 5 ms | 0.9 ms |
| Memory (RSS): start → open → after the whole run | 8 → 18 → 251 MiB | 82 → 84 → 86 MiB |
| Rows held by the UI | 240 (480 cap) | 240 |

Notes: the cold RSS growth comes from the page cache pages mapped while find scanned
and from write-through buffers; it is file-backed memory, not heap. Cold find speed is
fetch-bound (12 partitions fetched in parallel in rounds). The first version of this
screen had 4–22 s cold jumps: the live tail long-polling shared a broker connection
with the window's fetches (500 ms steps) and the scrollbar bisected on time with
broker round trips; the tail now has its own connection and the scrollbar positions
partitions by offset fraction. Other limits: the topic had 12 partitions, a single local
broker, 75-byte values; decoding went through the JSON decoder only (no Schema
Registry), where decoded rows are LRU-cached (4096) to avoid repeat work.

## Startup, throughput and footprint

RFC 0001 principle 6: startup under 20 ms, `kaf topics` on a local broker under 100 ms, one
static binary. This page has the measurements (before and after the perf work), what changed,
and how to reproduce them.

### Summary

| | before | after |
|---|---|---|
| `kaf --version` | 2.9 ms | 2.9 ms (static musl build: 3.7 ms) |
| `kaf topics` (local broker, 20 topics) | **110 ms** | **6 ms** |
| `kaf topic describe` / `kaf groups` | 9.7 / 6.7 ms | 9.6 / 6.3 ms |
| consume 1M small records, `-o value` | 709k rec/s | 1.04M rec/s |
| produce 100k x 10 KB records | 6.0k rec/s (60 MB/s) | 51k rec/s (510 MB/s) |
| release binary (stripped) | 47.4 MB | 32.5 MB (static musl: 33.3 MB) |
| peak RSS, consuming | 18 MB | 17 MB (static musl: 31 MB) |

### Method

- Machine: AMD Ryzen 9 3900X, Linux 7.2, **shared and busy** (load average 8 to 10 while
  measuring; the user was gaming). Absolute numbers are therefore pessimistic and noisy; all
  tables compare binaries measured back to back, as the median of 40 runs (startup), 5 runs
  (consume) or 3 runs (produce).
- Broker: Apache Kafka 4.1.1 in Docker on `localhost`, a private single-node instance with 20
  topics (the shared development broker has 10k topics from parallel test runs, which would
  measure the broker). One partition, `acks=all`, no compression.
- Data: `small`: 1,000,000 JSON lines of ~97 bytes; `large`: 100,000 lines of 10 KB (base64).
- "before": release build of `rust-rewrite` at 4b5fd0f (glibc). "after": this branch, glibc build
  (same code as the musl one except the allocator) and the static musl build that releases ship.
- kcat 1.7.1 is the `edenhill/kcat` Docker image on the host network, writing to /dev/null through
  the container's stdout, so it carries Docker's pipe overhead; treat its numbers as an upper
  bound on kcat's time.
- Startup includes the ~1 ms it takes the harness to fork and exec.

### Startup (median ms, 40 runs)

| command | before | after | after, static musl |
|---|---|---|---|
| `kaf --version` | 2.9 | 2.9 | 3.7 |
| `kaf --help` | 3.0 | 3.1 | 3.3 |
| `kaf config get-clusters` (no network) | 3.5 | 3.2 | 3.7 |
| `kaf topics` | 109.6 | 6.4 | 6.1 |
| `kaf topic describe T` | 9.7 | 9.6 | 9.0 |
| `kaf groups` | 6.7 | 6.3 | 5.7 |

Startup was never the problem: no config parsing, secret resolution, TLS setup or runtime work
happens before the command needs it (`strace` of `kaf --version`: ld.so, one `/proc/self/maps`
read from Rust's stack guard setup, nothing else). Most of the 3 ms is the kernel mapping a
32 MB position-independent binary and applying its relocations.

**`kaf topics` took 110 ms because of a 100 ms sleep.** krafka's metadata writer spaces fetches
by a 100 ms backoff. `Kafka::connect` already fetches every topic, and `AdminClient::list_topics`
forces a second fetch, which waits out the backoff. The fix reuses connect's fetch when it is less
than a second old (`vendor/krafka`, one additive method, see `vendor/krafka/PATCHES.md`;
`kaf-client` uses it unless the client itself changed topics, so reads see own writes).

That sleep had hidden a real race: a controller commits `CreateTopics`, `DeleteTopics` and
`CreatePartitions` before the brokers have applied them, so `kaf topic create T && kaf topics`
missed T in 8 to 20 % of runs once the sleep was gone (measured: 25 runs, 2 and 5 misses).
`create_topic_and_wait` (added meanwhile for the same reason) covers creation; `delete_topics` and
`create_partitions` now wait (up to 3 s, polling every 10 ms) until the brokers' metadata shows
the change. 0 misses in 140 create/delete runs on two brokers; tests
`new_client_lists_a_just_created_topic`, `new_client_does_not_list_a_just_deleted_topic` and
`list_after_create_sees_the_new_topic`.

### Throughput

Consume, to /dev/null, wall time, median of 5. Records/s and MB/s from the data set sizes
(1M records = 96.8 MB; 100k records = 1000 MB).

| data | format | before | after | after, static musl | kcat |
|---|---|---|---|---|---|
| small | `-o value` | 1.41 s, 709k/s, 69 MB/s | 0.96 s, 1.04M/s, 101 MB/s | 1.15 s, 870k/s, 84 MB/s | 7.5 s, 133k/s, 13 MB/s |
| small | `-o jsonl` | 2.07 s, 483k/s, 47 MB/s | 1.61 s, 621k/s, 60 MB/s | 1.88 s, 532k/s, 51 MB/s | |
| small | `-o raw` | 0.44 s, 2.27M/s, 220 MB/s | 0.41 s, 2.44M/s, 236 MB/s | 0.44 s | |
| large | `-o value` | 1.91 s, 52k/s, 524 MB/s | 1.77 s, 56k/s, 565 MB/s | 1.92 s, 52k/s, 521 MB/s | 8.6 s, 11.6k/s, 116 MB/s |
| large | `-o jsonl` | 2.49 s, 40k/s, 402 MB/s | 2.47 s, 40k/s, 405 MB/s | 2.54 s, 39k/s, 394 MB/s | |
| large | `-o raw` | 1.78 s, 56k/s, 562 MB/s | 1.79 s | 1.72 s | |

With large records kaf waits for the broker and Docker's loopback (CPU time is ~1 s of the ~1.8 s);
the small-record numbers are CPU bound. Without `-o raw` kaf parses JSON values (validation, compact
form) and, for `jsonl`, builds the record object; `-o raw` shows the transport ceiling.

Produce (stdin to the broker, `acks=all` with idempotence, 1 partition), wall time, median of 3
(kcat: 4 runs; its large-record time varied between 5.6 and 12.7 s with the machine's load):

| data | before | after | after, static musl | kcat |
|---|---|---|---|---|
| small (1M records) | 2.86 s, 350k/s, 34 MB/s | 1.67 s, 600k/s, 58 MB/s | 1.96 s, 510k/s, 49 MB/s | 2.35 s, 425k/s, 41 MB/s |
| large (100k records) | 16.5 s, 6.0k/s, 60 MB/s | 1.96 s, 51k/s, 510 MB/s | 2.13 s, 47k/s, 470 MB/s | 9.4 s, 10.6k/s, 106 MB/s |

What changed:

- **Producer batch size 16 KiB to 512 KiB.** 16 KiB is Java's default and fits 150-byte records,
  but a 10 KB record then is a batch and a request of its own (one `Produce` round trip per
  1.6 records). 512 KiB stays under the brokers' default `message.max.bytes` of ~1 MiB.
- **JSON detection of record values** (`record::json::parse_compact`, run on every key and value
  by `-o value` and `-o jsonl`). It validated, minified character by character and validated the
  result again. Now it validates once, scans bytes for whitespace outside strings, and copies the
  validated text when there is none (the usual case for machine-written JSON). 617 ns to 293 ns
  for a 100-byte record; decoding a record 1.06 us to 0.62 us (`cargo bench -p kaf-core`).
- The decode hook no longer allocates two boxed futures per key and value when no decoder needs
  the network (`ValueDecoder::needs_prepare`).
- **Static musl builds use mimalloc.** The release binaries are static musl builds, and musl's
  allocator doubles consume CPU time (`-o jsonl` of the small set: 3.2 s CPU with musl's malloc,
  1.9 s with mimalloc, 1.6 s with glibc). `mimalloc` is a dependency of `kaf` for
  `target_env = "musl"` only; it compiles with the same `musl-gcc` that ring needs. Its cost
  is memory, see below.

Already fine and left alone: output is written through a `BufWriter` (flushed per fetched
batch), records are not re-serialized for `-o value|raw`, and the consume pipeline streams
(peak RSS does not grow with the topic size).

### Memory (peak RSS, MB)

| | before | after | after, static musl |
|---|---|---|---|
| `kaf --version` | 11.0 | 11.4 | 14.9 |
| `kaf topics` | 14.6 | 14.1 | 21.2 |
| consume 1M small, `-o value` | 18.3 | 17.4 | 30.7 |
| consume 100k large, `-o value` | 17.4 | 16.4 | 22.6 |
| produce 1M small | 20.3 | 17.4 | 51.0 |
| produce 100k large | 63.0 | 61.4 | 87.2 |

The producer buffers up to 32 MiB (krafka's `buffer_memory`). mimalloc keeps freed pages around
per thread: about +10 to +30 MB for twice the speed on musl. If that matters more than speed
for a deployment, drop the `global_allocator` in `crates/kaf-cli/src/main.rs`.

### Binary size

Stripped x86_64 Linux binary with all features (`aws`, `keyring`, `mcp`, `tui`):

| step | size |
|---|---|
| before (glibc, `opt-level=3`, thin LTO) | 47.4 MB |
| no aws-lc-rs (see below) | 44.4 MB |
| `panic = "abort"` (no unwind tables, landing pads); measured, **not shipped**, see below | 38.1 MB |
| dependencies at `opt-level = "s"`, whole workspace at 3 (tried) | 29.8 MB, but 8 % slower `-o value`, 40 % slower `-o jsonl` |
| dependencies at `"s"`, the record path at 3, with `panic = "abort"` | 32.5 MB, no measurable slowdown |
| **same, panics unwind (shipped)** | about 38.8 MB (32.5 + the measured 6.3 MB of unwind tables) |
| static musl build (same profile, `strip` run by hand) | 33.3 MB |

Where the bytes are (symbol sizes of an unstripped build, attributed to the first path segment;
LTO inlining blurs the lines, `kaf-*` includes what was inlined into it): `core`/`alloc`/`std`/`hashbrown`
generics 5.1 MB, kaf crates 3.8, krafka 3.3 (generated protocol structs), codecs (Avro, protobuf,
JSON Schema, MiniJinja, YAML) 2.2, AWS SDK 1.4, HTTP stack (hyper, h2, reqwest, tower) 1.2,
serde 0.9, tokio and futures 0.9, D-Bus keyring (zbus) 0.8, TLS (rustls, ring) 0.6, MCP 0.6,
kube + k8s-openapi 0.5, clap 0.2. `.text` is 29.8 MB of the 32.5 MB; `.rodata` 2.4 MB. gpui is
not part of kaf.

- **ring and aws-lc-rs.** Everything in kaf uses rustls on ring, except that krafka's `aws-msk`
  feature turns on aws-config's `default-https-client`, which is rustls on **aws-lc-rs** (1.6 MB
  of C and assembly, a second crypto stack next to ring). kaf only uses the SDK's
  credential chain, so `kaf-client`'s `aws` feature no longer enables `krafka/aws-msk` and gives
  the SDK an HTTP client on ring (`aws-smithy-http-client` with `rustls-ring`). `cargo tree -i
  aws-lc-rs` is now empty. Unverified: an actual SSO or STS call over the new client (the SDK
  config builds in a unit test; there is no AWS account here).
- **panic = "abort" was reverted (2026-12-08).** It saved 6.3 MB, but a panic hit by one odd record
  or response would end a long-running `kaf mcp` session (the client sees a disconnect) or the
  TUI instead of failing one request or task. Robustness wins; release builds unwind.
- Left alone: duplicate versions of small crates (`cargo tree -d`: rand x3, base64 x2, sha2 x2, ...,
  about 0.3 MB in total), reqwest (the Schema Registry client), kube (Kubernetes discovery and
  tunnels), zbus (the keyring). Each is behind a cargo feature or used by a core feature; making
  `kube` and the registry client lazy would need feature flags per subsystem, which is a product
  decision more than a perf one. A `--no-default-features` build (no aws, keyring, mcp, tui) is the
  small variant.
- `strip = true` does **not** strip symbols from the musl build with this toolchain (rustc 1.99
  links with lld and only passes `--strip-debug`): cargo's output is 45.7 MB and `strip` makes it
  33.3 MB. Release packaging should run `strip` (or `-C link-arg=-s`) for the musl targets.

### Reproducing

```sh
cargo build --release -p kaf                               # glibc
CC_x86_64_unknown_linux_musl=musl-gcc cargo build --release --target x86_64-unknown-linux-musl -p kaf

# start a broker (docker compose up -d kafka), then, at low priority:
KAF=target/release/kaf
nice -n 19 ionice -c3 scripts/bench.py startup    --kaf $KAF --topic some-topic
nice -n 19 ionice -c3 scripts/bench.py throughput --kaf $KAF            # --small/--large/--no-kcat
nice -n 19 ionice -c3 scripts/bench.py memory     --kaf $KAF --topic some-topic
scripts/bench.py size --kaf $KAF

cargo bench -p kaf-core                                    # criterion: record hot paths
cargo build --profile release-sym -p kaf                   # release with symbols, for perf(1) and nm
```

`just bench startup|throughput|memory|size` runs the same scripts at low priority.
`scripts/bench.py throughput` needs the `edenhill/kcat:1.7.1` image for the kcat rows (`--no-kcat`
skips them) and creates and deletes topics prefixed `perf-bench-`. Point `--brokers` (or `KAF_BROKERS`)
at a quiet private broker; on a shared one the topic count and other clients dominate `kaf topics`.

Profiling a run: `perf record -F 1999 target/release-sym/kaf consume T --offset oldest -o value`;
for the small set, JSON validation (serde_json) is the top item, then krafka's record batch
decoding, then allocation.
